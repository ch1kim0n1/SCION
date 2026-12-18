//! `scion review`: the review surface over a ref's land gate (T12).
//!
//! Approvals are recorded against the change's content (so they survive a pure rebase and
//! lapse on any edit); checks against the tree of the named revision. The status always
//! comes from the server's own gate evaluation, the same one Land runs.

use super::args::ReviewArgs;
use super::ctx::{Ctx, Reply};
use super::error::CliResult;
use super::util::resolve;
use crate::output::views::{ReviewApproval, ReviewCheck, ReviewData};
use scion_core::ObjectId;
use scion_proto::{error_from_status, v1};
use std::fmt::Write as _;

pub(crate) async fn review(ctx: &mut Ctx<'_>, a: &ReviewArgs) -> CliResult<Reply> {
    let root = ctx.find_root();
    let client = ctx.client(root.as_deref()).await?;
    let head = resolve(&client, &a.rev).await?;
    let recorded = if let Some(check) = &a.check {
        if !a.passed && !a.failed {
            return Err(super::error::usage("--check needs --passed or --failed"));
        }
        let signature = match (&a.sign_key, &a.repo) {
            (Some(path), Some(repo)) => {
                let text = std::fs::read_to_string(path)
                    .map_err(|e| super::error::usage(format!("reading {}: {e}", path.display())))?;
                let seed = hex::decode(text.trim())
                    .ok()
                    .and_then(|b| <[u8; 32]>::try_from(b.as_slice()).ok())
                    .ok_or_else(|| super::error::usage("--sign-key must hold 64 hex characters"))?;
                let msg = scion_core::attest::check_attestation(
                    repo,
                    &a.ref_name,
                    &head.to_text(),
                    check,
                    a.passed,
                    &a.detail,
                );
                scion_auth::attest::sign(&seed, &msg).to_vec()
            }
            _ => Vec::new(),
        };
        client
            .write()
            .record_check(v1::RecordCheckRequest {
                r#ref: a.ref_name.clone(),
                revision: head.as_bytes().to_vec(),
                check: check.clone(),
                passed: a.passed,
                detail: a.detail.clone(),
                signature,
            })
            .await
            .map_err(|s| error_from_status(&s))?;
        "check"
    } else if a.approve || a.request_changes {
        client
            .write()
            .record_approval(v1::RecordApprovalRequest {
                r#ref: a.ref_name.clone(),
                head: head.as_bytes().to_vec(),
                approve: a.approve,
                comment: a.comment.clone(),
            })
            .await
            .map_err(|s| error_from_status(&s))?;
        if a.approve {
            "approve"
        } else {
            "request-changes"
        }
    } else {
        ""
    };
    let g = client
        .write()
        .get_land_gate(v1::GetLandGateRequest {
            r#ref: a.ref_name.clone(),
            head: head.as_bytes().to_vec(),
        })
        .await
        .map_err(|s| error_from_status(&s))?
        .into_inner();
    let tree = ObjectId::from_bytes(&g.tree)
        .map(|t| t.to_text())
        .unwrap_or_default();
    let data = ReviewData {
        ref_name: a.ref_name.clone(),
        head: head.to_text(),
        recorded: recorded.to_owned(),
        gated: g.gated,
        satisfied: g.satisfied,
        tree,
        checks: g
            .checks
            .into_iter()
            .map(|c| ReviewCheck {
                check: c.check,
                state: c.state,
                reporter: c.reporter,
                detail: c.detail,
            })
            .collect(),
        approvals: g
            .approvals
            .into_iter()
            .map(|x| ReviewApproval {
                approver: x.approver,
                approve: x.approve,
                comment: x.comment,
                counted: x.counted,
            })
            .collect(),
        required_approvals: g.required_approvals,
        problems: g.problems,
    };
    let mut h = String::new();
    if !recorded.is_empty() {
        let _ = writeln!(h, "recorded {recorded}");
    }
    let short: String = data.head.chars().take(14).collect();
    if !data.gated {
        let _ = writeln!(h, "{} is not gated; {short} can land", data.ref_name);
        return Reply::new("review", data, h);
    }
    let _ = writeln!(
        h,
        "{short} on {}: {}",
        data.ref_name,
        if data.satisfied {
            "ready to land"
        } else {
            "blocked"
        }
    );
    for c in &data.checks {
        let by = if c.reporter.is_empty() {
            String::new()
        } else {
            format!(" by {}", c.reporter)
        };
        let _ = writeln!(h, "  check {:<20} {}{by}", c.check, c.state);
    }
    let counted = data
        .approvals
        .iter()
        .filter(|x| x.approve && x.counted)
        .count();
    let _ = writeln!(h, "  approvals {counted}/{}", data.required_approvals);
    for x in &data.approvals {
        let verdict = if x.approve {
            "approved"
        } else {
            "requested changes"
        };
        let note = if x.counted { "" } else { " (not counted)" };
        let _ = writeln!(h, "    {} {verdict}{note} {}", x.approver, x.comment);
    }
    for p in &data.problems {
        let _ = writeln!(h, "  - {p}");
    }
    Reply::new("review", data, h)
}
