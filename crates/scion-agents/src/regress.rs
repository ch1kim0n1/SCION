//! Identify regressions and propose safe reverts.
//!
//! [`find_regression`] takes a ref's first-parent history (oldest first) and a check, and
//! locates the first failing revision after the last passing one by bisection. Each probe runs
//! the check several times on a fresh checkout: a revision that both passes and fails is
//! *flaky*, and a range whose failure is flaky is reported as such instead of blaming a change.
//! [`last_passing`] reads the last revision with a recorded pass from a [`CiStore`] so
//! bisection can start from known-good history.
//!
//! [`propose_revert`] builds a compensating change: a changeset on top of the bad one that
//! restores each path it touched to its parent's entry, rebased on the server onto the current
//! tip. The server's three-way merge keeps later unrelated edits; when a later edit interacts
//! with the reverted lines the rebase conflicts and the revert needs a human. [`land_revert`]
//! lands it only after the policy checks pass on the exact rebased revision, through the
//! ordinary Land path, so shared history is only ever extended.

use crate::ci::{CheckConfig, CiStore, Outcome};
use crate::ops::Repo;
use futures::future::BoxFuture;
use scion_core::{ErrorCode, ErrorPayload, ObjectId, Result};
use scion_proto::convert::{DELTA_OP_DELETE, DELTA_OP_PUT};
use scion_proto::v1;

/// A check run against one revision.
pub type Checker<'a> = &'a (dyn Fn(ObjectId) -> BoxFuture<'static, Outcome> + Send + Sync);

/// What repeated runs of a check on one revision showed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Probe {
    /// Every run passed.
    Pass,
    /// Every run failed (or timed out).
    Fail,
    /// Runs disagreed.
    Flaky,
}

/// The answer of [`find_regression`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Regression {
    /// The tip passes: nothing to find.
    None,
    /// A reproducible failure introduced by `first_failing`.
    Found {
        /// Newest revision that passes.
        last_passing: ObjectId,
        /// Oldest revision that fails; the culprit.
        first_failing: ObjectId,
        /// Every probe: `(revision, outcomes)`.
        probes: Vec<(ObjectId, Vec<Outcome>)>,
    },
    /// The failure does not reproduce reliably at `revision`; no change is blamed.
    Flaky {
        /// Where runs disagreed.
        revision: ObjectId,
        /// Its outcomes.
        outcomes: Vec<Outcome>,
    },
    /// Even the oldest revision fails; the culprit is outside the range.
    OutOfRange,
}

async fn probe(
    check: Checker<'_>,
    rev: ObjectId,
    runs: usize,
    log: &mut Vec<(ObjectId, Vec<Outcome>)>,
) -> (Probe, Vec<Outcome>) {
    let mut outs = Vec::with_capacity(runs);
    for _ in 0..runs.max(1) {
        outs.push(check(rev).await);
    }
    log.push((rev, outs.clone()));
    let passes = outs.iter().filter(|o| **o == Outcome::Passed).count();
    let p = if passes == outs.len() {
        Probe::Pass
    } else if passes == 0 {
        Probe::Fail
    } else {
        Probe::Flaky
    };
    (p, outs)
}

/// Bisect `history` (oldest first) for the change that made `check` fail, running it `runs`
/// times per probed revision. `known_good` is an index already known to pass (from
/// [`last_passing`]); without it the oldest revision is probed.
pub async fn find_regression(
    history: &[ObjectId],
    check: Checker<'_>,
    runs: usize,
    known_good: Option<usize>,
) -> Regression {
    let Some(&tip) = history.last() else {
        return Regression::None;
    };
    let mut probes = Vec::new();
    match probe(check, tip, runs, &mut probes).await {
        (Probe::Pass, _) => return Regression::None,
        (Probe::Flaky, outcomes) => {
            return Regression::Flaky {
                revision: tip,
                outcomes,
            };
        }
        (Probe::Fail, _) => {}
    }
    let mut lo = match known_good {
        Some(i) if i < history.len() - 1 => i,
        _ => match probe(check, history[0], runs, &mut probes).await {
            (Probe::Pass, _) => 0,
            (Probe::Flaky, outcomes) => {
                return Regression::Flaky {
                    revision: history[0],
                    outcomes,
                };
            }
            (Probe::Fail, _) => return Regression::OutOfRange,
        },
    };
    let mut hi = history.len() - 1;
    while hi - lo > 1 {
        let mid = lo + (hi - lo) / 2;
        match probe(check, history[mid], runs, &mut probes).await {
            (Probe::Pass, _) => lo = mid,
            (Probe::Fail, _) => hi = mid,
            (Probe::Flaky, outcomes) => {
                return Regression::Flaky {
                    revision: history[mid],
                    outcomes,
                };
            }
        }
    }
    Regression::Found {
        last_passing: history[lo],
        first_failing: history[hi],
        probes,
    }
}

/// Index of the newest revision in `history` with a recorded pass of `check` (under its
/// current configuration) in `ci`.
pub fn last_passing(
    ci: &CiStore,
    repo: &str,
    history: &[ObjectId],
    check: &CheckConfig,
) -> Option<usize> {
    history.iter().rposition(|r| {
        ci.deployable(repo, &r.to_text(), std::slice::from_ref(check))
            .deployable
    })
}

/// The answer of [`propose_revert`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RevertProposal {
    /// A compensating change, rebased onto the current tip.
    Ready {
        /// The reverted change.
        reverted: ObjectId,
        /// The revert, as a descendant of the tip it was rebased onto.
        revert: ObjectId,
        /// The tip it is based on.
        onto: ObjectId,
        /// Paths it restores.
        paths: Vec<String>,
    },
    /// Later edits interact with the reverted lines; a human must decide.
    NeedsReview {
        /// The reverted change.
        reverted: ObjectId,
        /// Conflicting paths.
        conflicts: Vec<String>,
        /// Explanation.
        reason: String,
    },
}

/// Build a revert of `bad` and rebase it onto the tip of `ref_name`.
pub async fn propose_revert(repo: &Repo, bad: &ObjectId, ref_name: &str) -> Result<RevertProposal> {
    let parent = repo.parent(bad).await?;
    let items = repo.diff(&parent, bad).await?;
    let mut paths = Vec::new();
    let delta: Vec<v1::DeltaEntryMsg> = items
        .iter()
        .map(|d| {
            paths.push(String::from_utf8_lossy(&d.path).into_owned());
            match &d.old_entry {
                Some(e) => v1::DeltaEntryMsg {
                    path: d.path.clone(),
                    op: DELTA_OP_PUT,
                    mode: e.mode,
                    id: e.id.clone(),
                    size: e.size,
                },
                None => v1::DeltaEntryMsg {
                    path: d.path.clone(),
                    op: DELTA_OP_DELETE,
                    mode: 0,
                    id: Vec::new(),
                    size: 0,
                },
            }
        })
        .collect();
    let revert = repo
        .create(
            bad,
            delta,
            "Scion regression bot <bot@scion.invalid>",
            &format!(
                "Revert {bad}\n\nCompensating change proposed after a reproducible regression."
            ),
        )
        .await?;
    let (tip, _) = repo.resolve_ref(ref_name).await?;
    match repo.rebase(&revert, &tip).await {
        Ok(rebased) => Ok(RevertProposal::Ready {
            reverted: *bad,
            revert: rebased,
            onto: tip,
            paths,
        }),
        Err(e) if e.code == ErrorCode::MergeConflict => {
            let conflicts = match &e.payload {
                ErrorPayload::MergeConflict(r) => r
                    .conflicts
                    .iter()
                    .map(|c| String::from_utf8_lossy(&c.path).into_owned())
                    .collect(),
                _ => Vec::new(),
            };
            Ok(RevertProposal::NeedsReview {
                reverted: *bad,
                conflicts,
                reason: format!(
                    "later changes on {ref_name} interact with {bad}; reverting it automatically \
                     could drop their intent"
                ),
            })
        }
        Err(e) => Err(e),
    }
}

/// The answer of [`land_revert`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RevertLanding {
    /// Checks passed and the revert landed: `(new tip, ref version)`.
    Landed(ObjectId, u64),
    /// The checks did not pass on the revert; nothing landed.
    ChecksFailed(Outcome),
}

/// Run `check` on the rebased revert and land it on `ref_name` only if it passes.
pub async fn land_revert(
    repo: &Repo,
    revert: &ObjectId,
    ref_name: &str,
    check: Checker<'_>,
) -> Result<RevertLanding> {
    let o = check(*revert).await;
    if o != Outcome::Passed {
        return Ok(RevertLanding::ChecksFailed(o));
    }
    let (tip, v) = repo.land(ref_name, revert).await?;
    Ok(RevertLanding::Landed(tip, v))
}
