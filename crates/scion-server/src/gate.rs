//! Landing gates for protected refs (implementation-defined; acl.toml `required_checks`,
//! `check_reporters`, `required_approvals`, `approvers`).
//!
//! Evidence is stored as append-only logs in the `derived` table, so both storage backends
//! hold it without a schema change:
//!
//! - `gate.check` v1, keyed by `(subject, check name, index)`: a check result is bound to the
//!   exact content that was tested. The subject is the root tree, or, for a check whose inputs
//!   the policy declares (`check_inputs`), a digest of the content at exactly those paths. A
//!   land whose rebased result has another subject (the ref moved underneath it and changed
//!   what the check reads) finds no evidence and is refused as stale; a land elsewhere in the
//!   tree leaves input-scoped evidence valid.
//! - `gate.approval` v1, keyed by `(content key, index)`: an approval is bound to the stack's
//!   deltas and the approver's identity. A conflict-free rebase keeps the deltas, any edit
//!   changes them.
//!
//! Each log is appended by inserting at the next free index (`ON CONFLICT DO NOTHING` plus a
//! strong read-back), so concurrent appends never overwrite each other. Evaluation re-checks
//! every reporter and approver against the *current* policy, takes the latest record per
//! principal, ignores authors approving their own content, and writes the decision (actor,
//! revision, outcome) to the audit log. Refs without a gate keep their existing behavior.

use crate::app::AppContext;
use async_trait::async_trait;
use bytes::Bytes;
use scion_core::{ErrorCode, ErrorPayload, ObjectId, Principal, Result, ScionError};
use scion_history::{ChangesetRecord, History, LandGate};
use scion_object::{DeltaOp, RefName, RepoPath};
use scion_policy::{LandGateRule, Policy};
use scion_store::{AuditRow, Consistency, DerivedKey, DerivedRow};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Subcode of PERMISSION_DENIED when a land is refused by its gate.
pub const SUBCODE_LAND_GATE: &str = "land_gate";
/// Most records per evidence log.
pub const MAX_EVIDENCE: u32 = 256;

const CHECK_TYPE: &str = "gate.check";
const APPROVAL_TYPE: &str = "gate.approval";

/// One check record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckRecord {
    /// Reporter principal id string.
    pub reporter: String,
    /// Check name.
    pub check: String,
    /// Passed?
    pub passed: bool,
    /// Detail (a run URL).
    pub detail: String,
    /// The revision the reporter named.
    pub revision: String,
    /// Hex Ed25519 attestation signature (empty when the gate requires none).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub signature: String,
}

/// One approval record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalRecord {
    /// Approver principal id string.
    pub approver: String,
    /// Approve (true) or request changes (false).
    pub approve: bool,
    /// Comment.
    pub comment: String,
    /// The head the approver looked at.
    pub head: String,
}

/// State of one required check.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckState {
    /// Check name.
    pub check: String,
    /// `passed`, `failed` or `missing`.
    pub state: &'static str,
    /// Reporter of the counted record.
    pub reporter: String,
    /// Its detail.
    pub detail: String,
}

/// State of one approver's latest record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApprovalState {
    /// Approver.
    pub approver: String,
    /// Approve or request changes.
    pub approve: bool,
    /// Comment.
    pub comment: String,
    /// Whether it counts (not an author, still allowed to approve).
    pub counted: bool,
}

/// A gate evaluation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Evaluation {
    /// Whether the ref has a gate.
    pub gated: bool,
    /// Required check states.
    pub checks: Vec<CheckState>,
    /// Latest approval per approver.
    pub approvals: Vec<ApprovalState>,
    /// Approvals required.
    pub required_approvals: u32,
    /// Unmet requirements, human-readable.
    pub problems: Vec<String>,
}

impl Evaluation {
    /// Whether the land may proceed.
    pub fn satisfied(&self) -> bool {
        self.problems.is_empty()
    }
}

/// The content key of a stack: BLAKE3 over every member's delta, oldest first.
pub fn content_key(stack: &[ChangesetRecord]) -> [u8; 32] {
    let mut h = blake3::Hasher::new();
    h.update(b"scion-gate-content-v1");
    for m in stack {
        h.update(&(m.changeset.delta.len() as u64).to_be_bytes());
        for e in &m.changeset.delta {
            let p = e.path.as_bytes();
            h.update(&(p.len() as u64).to_be_bytes());
            h.update(p);
            match &e.op {
                DeltaOp::Put { mode, id, size } => {
                    h.update(&[1, *mode as u8]);
                    h.update(id.as_bytes());
                    h.update(&size.to_be_bytes());
                }
                DeltaOp::Delete => {
                    h.update(&[2]);
                }
            }
        }
    }
    *h.finalize().as_bytes()
}

fn key(subject: &[u8], extra: &[u8], idx: u32) -> Bytes {
    let mut k = Vec::with_capacity(subject.len() + extra.len() + 6);
    k.extend_from_slice(&(subject.len() as u16).to_be_bytes());
    k.extend_from_slice(subject);
    k.extend_from_slice(extra);
    k.extend_from_slice(&idx.to_be_bytes());
    Bytes::from(k)
}

async fn append(
    ctx: &AppContext,
    ty: &str,
    subject: &[u8],
    extra: &[u8],
    value: Vec<u8>,
) -> Result<u32> {
    let meta = ctx.history.meta();
    let value = Bytes::from(value);
    for idx in 0..MAX_EVIDENCE {
        let k = DerivedKey {
            ty: ty.to_owned(),
            version: 1,
            key: key(subject, extra, idx),
        };
        if meta.get_derived(&k, Consistency::Strong).await?.is_some() {
            continue;
        }
        meta.put_derived(vec![DerivedRow {
            key: k.clone(),
            value: Some(value.clone()),
            storage_key: None,
            source_object: None,
            at: ctx.clock.now(),
        }])
        .await?;
        let got = meta.get_derived(&k, Consistency::Strong).await?;
        if got.and_then(|r| r.value).as_ref() == Some(&value) {
            return Ok(idx);
        }
        // Lost the race for this slot; try the next one.
    }
    Err(ScionError::new(
        ErrorCode::TooLarge,
        format!("more than {MAX_EVIDENCE} evidence records for one subject"),
    ))
}

async fn read_all<T: for<'de> Deserialize<'de>>(
    ctx: &AppContext,
    ty: &str,
    subject: &[u8],
    extra: &[u8],
) -> Result<Vec<T>> {
    let meta = ctx.history.meta();
    let mut out = Vec::new();
    for idx in 0..MAX_EVIDENCE {
        let k = DerivedKey {
            ty: ty.to_owned(),
            version: 1,
            key: key(subject, extra, idx),
        };
        let Some(row) = meta.get_derived(&k, Consistency::Strong).await? else {
            break;
        };
        if let Some(v) = row.value
            && let Ok(r) = serde_json::from_slice(&v)
        {
            out.push(r);
        }
    }
    Ok(out)
}

fn check_extra(check: &str) -> Vec<u8> {
    let mut v = (check.len() as u16).to_be_bytes().to_vec();
    v.extend_from_slice(check.as_bytes());
    v
}

/// Evidence subject of `check` for content `tree`: the root tree id, or, when the policy
/// declares the check's inputs, a digest of exactly those inputs (each path with its entry's
/// mode and content id, or absence). Content addressing makes equal digests mean identical
/// inputs, so the result of a hermetic check carries over to any tree with the same inputs.
pub async fn check_subject(
    history: &History,
    rule: &LandGateRule,
    check: &str,
    tree: &ObjectId,
) -> Result<Vec<u8>> {
    let Some(paths) = rule.check_inputs.get(check) else {
        return Ok(tree.as_bytes().to_vec());
    };
    let mut h = blake3::Hasher::new();
    h.update(b"scion.gate.inputs.v1\0");
    for p in paths {
        h.update(&(p.len() as u32).to_be_bytes());
        h.update(p.as_bytes());
        let rp = RepoPath::parse(p.as_bytes())?;
        match history.lookup(tree, &rp).await? {
            Some(e) => {
                h.update(&[1, e.mode as u8]);
                h.update(e.id.as_bytes());
            }
            None => {
                h.update(&[0]);
            }
        }
    }
    Ok(h.finalize().as_bytes().to_vec())
}

fn subject_text(subject: &[u8]) -> String {
    match ObjectId::from_bytes(subject) {
        Ok(id) => format!("tree {id}"),
        Err(_) => format!("inputs {}", hex::encode(subject)),
    }
}

fn principal(s: &str) -> Option<Principal> {
    Principal::parse(s).ok()
}

/// The attestation bytes of `c` for ref `r` in this server's repository.
fn attestation(ctx: &AppContext, r: &RefName, c: &CheckRecord) -> Vec<u8> {
    scion_core::attest::check_attestation(
        &ctx.config.server.repo,
        r.as_str(),
        &c.revision,
        &c.check,
        c.passed,
        &c.detail,
    )
}

/// Does `c` carry a valid signature by its reporter's key in `rule`? True when the rule
/// requires no signatures.
fn attested(ctx: &AppContext, rule: &LandGateRule, r: &RefName, c: &CheckRecord) -> bool {
    if rule.reporter_keys.is_empty() {
        return true;
    }
    let (Some(key), Ok(sig)) = (
        rule.reporter_keys.get(&c.reporter),
        hex::decode(&c.signature),
    ) else {
        return false;
    };
    scion_auth::attest::verify(key, &attestation(ctx, r, c), &sig)
}

/// Record a check result for `revision`: bound to its root tree, or to the content of the
/// check's declared inputs (see [`check_subject`]). Returns the subject and log index.
/// When the gate lists `reporter_keys`, `signature` must be the reporter's valid
/// attestation signature (PERMISSION_DENIED otherwise).
#[allow(clippy::too_many_arguments)]
pub async fn record_check(
    ctx: &AppContext,
    who: &Principal,
    r: &RefName,
    revision: &ObjectId,
    check: &str,
    passed: bool,
    detail: &str,
    signature: &[u8],
) -> Result<(Vec<u8>, u32)> {
    let policy = ctx.policy.current();
    let Some(rule) = policy.land_gate(r) else {
        return Err(ScionError::invalid(
            SUBCODE_LAND_GATE,
            format!("ref {} has no land gate", r.as_str()),
        ));
    };
    if !policy.can_report_checks(who, r) {
        return Err(ScionError::permission_denied(format!(
            "{who} may not report checks for {}",
            r.as_str()
        )));
    }
    if check.is_empty() || check.len() > 255 || detail.len() > 4096 {
        return Err(ScionError::invalid(
            SUBCODE_LAND_GATE,
            "check name must be 1..=255 bytes and detail at most 4096",
        ));
    }
    let tree = ctx.history.changeset(revision).await?.changeset.root_tree;
    let rec = CheckRecord {
        reporter: who.id_string(),
        check: check.to_owned(),
        passed,
        detail: detail.to_owned(),
        revision: revision.to_text(),
        signature: hex::encode(signature),
    };
    if !attested(ctx, &rule, r, &rec) {
        return Err(ScionError::permission_denied(format!(
            "{who}: the gate of {} requires a check result signed by the reporter's key \
             (reporter_keys); the signature is missing or invalid",
            r.as_str()
        )));
    }
    let value =
        serde_json::to_vec(&rec).map_err(|e| ScionError::invalid("encode", e.to_string()))?;
    let subject = check_subject(&ctx.history, &rule, check, &tree).await?;
    let idx = append(ctx, CHECK_TYPE, &subject, &check_extra(check), value).await?;
    audit(
        ctx,
        who,
        "gate_check",
        r,
        format!(
            "revision={} tree={tree} subject={} check={check} passed={passed}",
            revision.to_text(),
            hex::encode(&subject)
        ),
    )
    .await?;
    Ok((subject, idx))
}

/// Resolve the stack of `head` on `r` and its content key.
async fn stack_of(
    ctx: &AppContext,
    r: &RefName,
    head: &ObjectId,
) -> Result<(Vec<ChangesetRecord>, [u8; 32])> {
    let tip = ctx
        .history
        .meta()
        .get_ref(r)
        .await?
        .ok_or_else(|| ScionError::new(ErrorCode::NotFound, format!("ref {}", r.as_str())))?
        .target;
    let stack = ctx.history.land_stack(head, &tip).await?;
    let k = content_key(&stack);
    Ok((stack, k))
}

/// Record an approval (or request for changes) of the stack ending at `head`.
pub async fn record_approval(
    ctx: &AppContext,
    who: &Principal,
    r: &RefName,
    head: &ObjectId,
    approve: bool,
    comment: &str,
) -> Result<([u8; 32], u32)> {
    let policy = ctx.policy.current();
    if policy.land_gate(r).is_none() {
        return Err(ScionError::invalid(
            SUBCODE_LAND_GATE,
            format!("ref {} has no land gate", r.as_str()),
        ));
    }
    if !policy.can_approve(who, r) {
        return Err(ScionError::permission_denied(format!(
            "{who} may not approve lands onto {}",
            r.as_str()
        )));
    }
    if comment.len() > 4096 {
        return Err(ScionError::invalid(SUBCODE_LAND_GATE, "comment too long"));
    }
    let (stack, ck) = stack_of(ctx, r, head).await?;
    if stack.is_empty() {
        return Err(ScionError::invalid(
            SUBCODE_LAND_GATE,
            "nothing to approve: head is already on the ref",
        ));
    }
    let rec = ApprovalRecord {
        approver: who.id_string(),
        approve,
        comment: comment.to_owned(),
        head: head.to_text(),
    };
    let value =
        serde_json::to_vec(&rec).map_err(|e| ScionError::invalid("encode", e.to_string()))?;
    let idx = append(ctx, APPROVAL_TYPE, &ck, &[], value).await?;
    audit(
        ctx,
        who,
        if approve {
            "gate_approve"
        } else {
            "gate_request_changes"
        },
        r,
        format!("head={} content={}", head.to_text(), hex::encode(ck)),
    )
    .await?;
    Ok((ck, idx))
}

/// Evaluate the gate of `r` for landing content `stack` with result tree `tree`.
pub async fn evaluate(
    ctx: &AppContext,
    history: &History,
    policy: &Policy,
    r: &RefName,
    stack: &[ChangesetRecord],
    tree: &ObjectId,
) -> Result<Evaluation> {
    let Some(rule) = policy.land_gate(r) else {
        return Ok(Evaluation::default());
    };
    let mut ev = Evaluation {
        gated: true,
        required_approvals: rule.required_approvals,
        ..Evaluation::default()
    };
    for check in &rule.required_checks {
        let subject = check_subject(history, &rule, check, tree).await?;
        let on = subject_text(&subject);
        let recs: Vec<CheckRecord> =
            read_all(ctx, CHECK_TYPE, &subject, &check_extra(check)).await?;
        let latest = recs.into_iter().rev().find(|c| {
            principal(&c.reporter).is_some_and(|p| policy.can_report_checks(&p, r))
                && attested(ctx, &rule, r, c)
        });
        let st = match latest {
            Some(c) => CheckState {
                check: check.clone(),
                state: if c.passed { "passed" } else { "failed" },
                reporter: c.reporter,
                detail: c.detail,
            },
            None => CheckState {
                check: check.clone(),
                state: "missing",
                reporter: String::new(),
                detail: String::new(),
            },
        };
        match st.state {
            "passed" => {}
            "failed" => ev.problems.push(format!("check {check} failed on {on}")),
            _ => ev.problems.push(format!(
                "check {check} has no result from an authorized reporter for {on} \
                 (missing, or stale after a rebase)"
            )),
        }
        ev.checks.push(st);
    }
    if rule.required_approvals > 0 {
        let ck = content_key(stack);
        let recs: Vec<ApprovalRecord> = read_all(ctx, APPROVAL_TYPE, &ck, &[]).await?;
        let mut latest: BTreeMap<String, ApprovalRecord> = BTreeMap::new();
        for a in recs {
            latest.insert(a.approver.clone(), a);
        }
        let authors: Vec<&str> = stack.iter().map(|m| m.created_by.as_str()).collect();
        let mut count = 0;
        for (who, a) in latest {
            let allowed = principal(&who).is_some_and(|p| policy.can_approve(&p, r));
            let counted = allowed && !authors.contains(&who.as_str());
            if counted && a.approve {
                count += 1;
            }
            if counted && !a.approve {
                ev.problems.push(format!("{who} requested changes"));
            }
            ev.approvals.push(ApprovalState {
                approver: who,
                approve: a.approve,
                comment: a.comment,
                counted,
            });
        }
        if count < rule.required_approvals {
            ev.problems.push(format!(
                "{count} of {} required approvals of this content",
                rule.required_approvals
            ));
        }
    }
    Ok(ev)
}

/// Evaluate the gate as if `head` landed as a fast-forward.
pub async fn evaluate_head(
    ctx: &AppContext,
    r: &RefName,
    head: &ObjectId,
) -> Result<(Evaluation, ObjectId, [u8; 32])> {
    let policy = ctx.policy.current();
    let (stack, ck) = stack_of(ctx, r, head).await?;
    let tree = ctx.history.changeset(head).await?.changeset.root_tree;
    let ev = evaluate(ctx, &ctx.history, &policy, r, &stack, &tree).await?;
    Ok((ev, tree, ck))
}

async fn audit(
    ctx: &AppContext,
    who: &Principal,
    action: &str,
    r: &RefName,
    detail: String,
) -> Result<()> {
    ctx.history
        .meta()
        .append_audit(AuditRow {
            at: ctx.clock.now(),
            actor: who.id_string(),
            action: action.to_owned(),
            target: r.as_str().to_owned(),
            reason: String::new(),
            detail,
        })
        .await
}

/// The [`LandGate`] handed to History for one land attempt.
pub struct PolicyLandGate {
    pub(crate) ctx: Arc<AppContext>,
    pub(crate) policy: Arc<Policy>,
    pub(crate) who: Principal,
    pub(crate) head: ObjectId,
}

#[async_trait]
impl LandGate for PolicyLandGate {
    async fn check(
        &self,
        history: &History,
        r: &RefName,
        tip: &ObjectId,
        stack: &[ChangesetRecord],
        result: &ObjectId,
    ) -> Result<()> {
        let tree = history.changeset(result).await?.changeset.root_tree;
        let ev = evaluate(&self.ctx, history, &self.policy, r, stack, &tree).await?;
        let decision = if ev.satisfied() { "allow" } else { "deny" };
        audit(
            &self.ctx,
            &self.who,
            "land_gate",
            r,
            format!(
                "decision={decision} head={} tip={} result={} tree={tree} problems={:?}",
                self.head.to_text(),
                tip.to_text(),
                result.to_text(),
                ev.problems
            ),
        )
        .await?;
        if ev.satisfied() {
            return Ok(());
        }
        Err(ScionError::new(
            ErrorCode::PermissionDenied,
            format!(
                "land onto {} refused by its gate: {}",
                r.as_str(),
                ev.problems.join("; ")
            ),
        )
        .with_payload(ErrorPayload::Subcode(SUBCODE_LAND_GATE.to_owned())))
    }
}
