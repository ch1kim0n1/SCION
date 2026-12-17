//! Repair merge conflicts with bounded retries and escalation.
//!
//! [`land_with_repair`] lands a change; when Land fails with MERGE_CONFLICT it:
//!
//! 1. checks the change out in a fresh working copy and rebases it onto the current tip; the
//!    base (the member's parent), ours (the rebased result so far) and theirs (the member)
//!    of every conflicted path are preserved in the [`ConflictInput`]s;
//! 2. asks a [`Resolver`] for each conflicted file; a resolver that cannot tell what both
//!    sides intended answers [`Resolution::Ambiguous`] and the repair stops;
//! 3. commits the resolution (continuing the rebase), runs the policy checks on that exact
//!    candidate and submits it through the ordinary Land, so server-side gates apply;
//! 4. if the target moved and conflicts again, repeats from 1 against the new tip, at most
//!    `max_attempts` times.
//!
//! Anything it cannot finish ends in an [`Escalation`] carrying the conflicts, the diff of the
//! last candidate and the check evidence, for a human to review. The ref is only ever moved
//! by Land; nothing is force-written.

use crate::ci::Outcome;
use crate::ops::Repo;
use crate::regress::Checker;
use futures::future::BoxFuture;
use scion_core::{ErrorCode, ObjectId, Result};
use scion_object::RepoPath;
use scion_wc::{WcOptions, WorkingCopy};

/// One conflicted file, with all three sides preserved.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConflictInput {
    /// Repository path.
    pub path: String,
    /// Common ancestor content (absent when the file did not exist).
    pub base: Option<Vec<u8>>,
    /// The target side (current tip).
    pub ours: Option<Vec<u8>>,
    /// The change being landed.
    pub theirs: Option<Vec<u8>>,
    /// The change's message: its stated intent.
    pub intent: String,
}

/// A resolver's answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Resolution {
    /// The merged content (`None` deletes the file).
    Resolved(Option<Vec<u8>>),
    /// Intent is unclear; a human must decide.
    Ambiguous(String),
}

/// Resolves one conflicted file.
pub trait Resolver: Send + Sync {
    /// Resolve `c`.
    fn resolve<'a>(&'a self, c: &'a ConflictInput) -> BoxFuture<'a, Resolution>;
}

/// Resolves conflicts where both sides only appended to the common base: the result keeps
/// the base, then the target's additions, then the change's. Anything else is ambiguous.
pub struct AppendResolver;

impl Resolver for AppendResolver {
    fn resolve<'a>(&'a self, c: &'a ConflictInput) -> BoxFuture<'a, Resolution> {
        Box::pin(async move {
            let base = c.base.clone().unwrap_or_default();
            match (&c.ours, &c.theirs) {
                (Some(o), Some(t)) if o.starts_with(&base) && t.starts_with(&base) => {
                    let mut out = o.clone();
                    out.extend_from_slice(&t[base.len()..]);
                    Resolution::Resolved(Some(out))
                }
                _ => Resolution::Ambiguous(format!(
                    "{}: both sides changed existing content; intent unclear",
                    c.path
                )),
            }
        })
    }
}

/// Why a repair stopped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Escalation {
    /// Explanation.
    pub reason: String,
    /// Repair attempts made.
    pub attempts: u32,
    /// The conflicts of the last attempt, with base, ours and theirs.
    pub conflicts: Vec<ConflictInput>,
    /// The last candidate, if one was built.
    pub candidate: Option<ObjectId>,
    /// Paths the candidate changes relative to the tip it was built on, with old and new ids.
    pub diff: Vec<String>,
    /// Check outcome on the candidate, if checks ran.
    pub checks: Option<Outcome>,
}

/// How [`land_with_repair`] ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RepairOutcome {
    /// Landed: `(result, ref version, repair attempts used)`.
    Landed {
        /// New tip.
        result: ObjectId,
        /// Ref version.
        version: u64,
        /// Repairs needed (0 when the first land succeeded).
        repairs: u32,
    },
    /// Needs a human.
    Escalated(Escalation),
}

/// The three sides of the paused step: base is the member's parent, ours the rebased
/// result so far (the working copy's base), theirs the member being replayed.
async fn sides(repo: &Repo, wc: &WorkingCopy) -> Result<[Option<ObjectId>; 3]> {
    use scion_wc::state::PendingOperation;
    let member = match &wc.state().pending {
        Some(PendingOperation::Rebase {
            current,
            remaining_stack,
            ..
        }) => current.or_else(|| remaining_stack.first().copied()),
        _ => None,
    };
    Ok(match member {
        Some(m) => [Some(repo.parent(&m).await?), Some(wc.state().base), Some(m)],
        None => [None, None, None],
    })
}

async fn read_at(repo: &Repo, at: Option<ObjectId>, path: &str) -> Result<Option<Vec<u8>>> {
    match at {
        Some(c) => repo.read(&c, path).await,
        None => Ok(None),
    }
}

/// Rebase `head` onto `tip` in a fresh working copy and resolve every conflict with
/// `resolver`: `Ok(Ok((candidate, conflicts)))`, or `Ok(Err(escalation))` on ambiguity.
async fn repair_in_workspace(
    repo: &Repo,
    head: &ObjectId,
    tip: &ObjectId,
    intent: &str,
    resolver: &dyn Resolver,
    attempts: u32,
) -> Result<std::result::Result<(ObjectId, Vec<ConflictInput>), Escalation>> {
    let io = |e: std::io::Error| scion_core::ScionError::unavailable("repair", e.to_string());
    let scratch = tempfile::tempdir().map_err(io)?;
    let root = scratch.path().join("wc");
    let mut wc = WorkingCopy::checkout(
        repo.client.clone(),
        &root,
        &head.to_text(),
        Vec::new(),
        WcOptions::default(),
    )
    .await?;
    let mut pending = wc.rebase(&tip.to_text()).await?.conflicts;
    let mut conflicts = Vec::new();
    while !pending.is_empty() {
        let [b, o, t] = sides(repo, &wc).await?;
        for path in &pending {
            let p = RepoPath::parse(path.as_bytes())?;
            let input = ConflictInput {
                path: path.clone(),
                base: read_at(repo, b, path).await?,
                ours: read_at(repo, o, path).await?,
                theirs: read_at(repo, t, path).await?,
                intent: intent.to_owned(),
            };
            let res = resolver.resolve(&input).await;
            conflicts.push(input);
            match res {
                Resolution::Resolved(Some(bytes)) => {
                    std::fs::write(root.join(path), bytes).map_err(io)?
                }
                Resolution::Resolved(None) => {
                    let _ = std::fs::remove_file(root.join(path));
                }
                Resolution::Ambiguous(why) => {
                    let _ = wc.rebase_abort().await;
                    return Ok(Err(Escalation {
                        reason: format!("ambiguous intent: {why}"),
                        attempts,
                        conflicts,
                        candidate: None,
                        diff: Vec::new(),
                        checks: None,
                    }));
                }
            }
            wc.resolve(&p, false)?;
        }
        // Continuing the rebase may stop again at the next stack member.
        wc.commit(b"", b"", None).await?;
        pending = match &wc.state().pending {
            Some(scion_wc::state::PendingOperation::Rebase { conflicts, .. }) => conflicts
                .iter()
                .map(|c| String::from_utf8_lossy(c).into_owned())
                .collect(),
            _ => Vec::new(),
        };
    }
    Ok(Ok((wc.state().base, conflicts)))
}

/// Land `head` on `ref_name`, repairing conflicts up to `max_attempts` times.
///
/// Every round rebases onto the current tip, runs `check` on that exact candidate and
/// lands it. On a gated ref the server accepts only evidence for the landed tree; on an
/// ungated ref Land may still rebase the candidate cleanly onto a newer tip.
pub async fn land_with_repair(
    repo: &Repo,
    ref_name: &str,
    head: ObjectId,
    intent: &str,
    resolver: &dyn Resolver,
    check: Checker<'_>,
    max_attempts: u32,
) -> Result<RepairOutcome> {
    let mut head = head;
    let mut repairs = 0;
    let mut rounds = 0;
    let mut last = Escalation {
        reason: String::new(),
        attempts: 0,
        conflicts: Vec::new(),
        candidate: None,
        diff: Vec::new(),
        checks: None,
    };
    loop {
        rounds += 1;
        if rounds > 3 * max_attempts + 3 {
            last.reason = format!("{ref_name} kept moving; gave up after {rounds} rounds");
            last.attempts = repairs;
            return Ok(RepairOutcome::Escalated(last));
        }
        let (tip, _) = repo.resolve_ref(ref_name).await?;
        let mut conflicts = Vec::new();
        let candidate = match repo.rebase(&head, &tip).await {
            Ok(c) => c,
            Err(e) if e.code == ErrorCode::MergeConflict => {
                if repairs >= max_attempts {
                    last.reason = format!(
                        "{ref_name} still conflicts after {repairs} repair attempt(s); attempts exhausted"
                    );
                    last.attempts = repairs;
                    return Ok(RepairOutcome::Escalated(last));
                }
                repairs += 1;
                match repair_in_workspace(repo, &head, &tip, intent, resolver, repairs).await? {
                    Ok((c, cf)) => {
                        conflicts = cf;
                        c
                    }
                    Err(esc) => return Ok(RepairOutcome::Escalated(esc)),
                }
            }
            Err(e) => return Err(e),
        };
        let diff: Vec<String> = repo
            .diff(&tip, &candidate)
            .await?
            .into_iter()
            .map(|d| String::from_utf8_lossy(&d.path).into_owned())
            .collect();
        let outcome = check(candidate).await;
        last = Escalation {
            reason: String::new(),
            attempts: repairs,
            conflicts,
            candidate: Some(candidate),
            diff,
            checks: Some(outcome),
        };
        if outcome != Outcome::Passed {
            last.reason = format!("checks did not pass on the candidate ({outcome:?})");
            return Ok(RepairOutcome::Escalated(last));
        }
        // A lost response is retried with the same candidate: Land returns the recorded
        // result instead of landing twice.
        let mut landed = repo.land(ref_name, &candidate).await;
        for _ in 0..5 {
            match &landed {
                Err(e) if e.retryable() => landed = repo.land(ref_name, &candidate).await,
                _ => break,
            }
        }
        match landed {
            Ok((result, version)) => {
                return Ok(RepairOutcome::Landed {
                    result,
                    version,
                    repairs,
                });
            }
            // The tip moved: conflicts again, or the checked tree is no longer the result.
            Err(e) if e.code == ErrorCode::MergeConflict => {}
            Err(e)
                if e.code == ErrorCode::PermissionDenied
                    && matches!(&e.payload, scion_core::ErrorPayload::Subcode(s) if s == "land_gate") =>
                {}
            Err(e) => return Err(e),
        }
        head = candidate;
    }
}
