//! Group-commit Land: one ref CAS publishes a batch of independent lands.
//!
//! On durable storage, lock-free Land ([`History::land_with`]) serializes on the target ref:
//! the window from the strong ref read to the CAS covers the stack walk, the `landed`
//! reads, one rebase per member and the gate. Concurrent attempts that lose the CAS throw
//! their rebases away and back off. Throughput is about `1 / window` and falls as contention
//! rises (BENCHMARKS.md).
//!
//! [`LandBatcher`] runs one combiner task per ref in this process. Each request is queued
//! with owned snapshots of its authorizer and gate. The combiner drains up to `max_batch`
//! requests and handles them in a single round:
//!
//! 1. It reads the ref once: `(tip, v)`.
//! 2. For each request, in arrival order, it applies the same checks as a single Land:
//!    `update` permission, stack detection against `tip`, `landed` rows (an idempotent
//!    retry, ALREADY_LANDED, or a duplicate change id inside the batch), `write` on every
//!    delta path, chained rebases onto the batch's running result, and the gate on that
//!    request's own result. A request that fails any check gets its error, and its rebases
//!    are discarded. The batch continues from the previous result, so failures are isolated.
//! 3. One `cas_ref(Version(v))` publishes the result together with every accepted request's
//!    `landed` rows. Visibility is atomic: all accepted requests appear, or none do.
//! 4. If another writer (another server) moved the ref, the round retries with full-jitter
//!    backoff, up to `max_attempts` times. A request that already failed keeps its error.
//!
//! What changes for callers:
//! - The reported `target` is the batch's final tip, which contains the change.
//! - The ref advances once per batch, not once per change.
//! - The `ref_log` principal lists the distinct principals of the batch.
//! - The policy is snapshotted when a request is queued, not re-read on every attempt.
//!
//! These are deliberate deviations from SPEC 8.4. They apply only when `land.batch_max` is
//! above 1.

use crate::history::History;
use crate::hooks::{
    EagerHook, LandAttemptOutcome, LandAuthorizer, LandAuthorizerSource, LandGate, WriteAuthorizer,
};
use crate::land::full_jitter;
use crate::refs::ref_not_found;
use crate::types::{ChangesetRecord, CreateRequest, Created, LandRequest, LandResult};
use futures::future::try_join_all;
use parking_lot::Mutex;
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;
use scion_core::{ErrorCode, ErrorPayload, ObjectId, Principal, Result, ScionError, subcode};
use scion_object::RefName;
use scion_store::{CasOutcome, LandedEntry, ObjectRepo, RefCas, RefExpect, Staging};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

struct Item {
    req: LandRequest,
    who: Principal,
    az: Arc<dyn LandAuthorizer>,
    gate: Option<Arc<dyn LandGate>>,
    reply: oneshot::Sender<Result<LandResult>>,
}

/// Builds the eager-derivation hook for a staged object facade: it must read and write
/// through `ObjectRepo`, so that a member's derived rows see the staged members before it.
pub type EagerFactory = Arc<dyn Fn(ObjectRepo) -> Arc<dyn EagerHook> + Send + Sync>;

/// Per-process group-commit front end for [`History`] lands.
pub struct LandBatcher {
    history: Arc<History>,
    eager_for: EagerFactory,
    max_batch: usize,
    queues: Mutex<HashMap<RefName, mpsc::UnboundedSender<Item>>>,
}

impl LandBatcher {
    /// A batcher publishing up to `max_batch` lands per ref CAS.
    pub fn new(history: Arc<History>, eager_for: EagerFactory, max_batch: usize) -> Arc<Self> {
        Arc::new(LandBatcher {
            history,
            eager_for,
            max_batch: max_batch.max(1),
            queues: Mutex::new(HashMap::new()),
        })
    }

    /// [`History::create_changeset`] with every write staged and published by one flush:
    /// one strong existence and redaction read, one object insert and one changeset
    /// transaction, instead of a transaction per tree, Meta and history node. A failure before
    /// the flush writes nothing; the flush's writes are idempotent, so a retry is safe.
    pub async fn create_changeset(
        &self,
        req: CreateRequest,
        who: &Principal,
        authz: &dyn WriteAuthorizer,
    ) -> Result<Created> {
        let h = &self.history;
        let (staging, storage) = Staging::new(h.objects.storage());
        let mut repo_cfg = h.objects.config().clone();
        repo_cfg.defer_existence_check = true;
        let repo = ObjectRepo::new(storage, repo_cfg).with_clock(h.clock.clone());
        let sh = h.over(repo.clone(), (self.eager_for)(repo));
        let created = sh.create_changeset(req, who, authz).await?;
        staging.flush().await?;
        Ok(created)
    }

    /// Land through the ref's combiner. Semantics as documented on the module.
    pub async fn land(
        &self,
        req: LandRequest,
        who: &Principal,
        authz: &dyn LandAuthorizerSource,
    ) -> Result<LandResult> {
        let (tx, rx) = oneshot::channel();
        let mut item = Item {
            who: who.clone(),
            az: authz.current(),
            gate: authz.gate(),
            req,
            reply: tx,
        };
        let name = item.req.ref_name.clone();
        loop {
            let sender = {
                let mut q = self.queues.lock();
                match q.get(&name) {
                    Some(s) if !s.is_closed() => s.clone(),
                    _ => {
                        let (s, r) = mpsc::unbounded_channel();
                        tokio::spawn(combiner(
                            self.history.clone(),
                            self.eager_for.clone(),
                            r,
                            self.max_batch,
                        ));
                        q.insert(name.clone(), s.clone());
                        s
                    }
                }
            };
            match sender.send(item) {
                Ok(()) => break,
                // The combiner exited between lookup and send: replace it.
                Err(mpsc::error::SendError(back)) => item = back,
            }
        }
        rx.await.unwrap_or_else(|_| {
            Err(ScionError::unavailable(
                subcode::STORE_UNAVAILABLE,
                "the land combiner stopped before answering",
            ))
        })
    }
}

async fn combiner(
    history: Arc<History>,
    eager_for: EagerFactory,
    mut rx: mpsc::UnboundedReceiver<Item>,
    max: usize,
) {
    while let Some(first) = rx.recv().await {
        let mut batch = vec![first];
        while batch.len() < max {
            match rx.try_recv() {
                Ok(i) => batch.push(i),
                Err(_) => break,
            }
        }
        run_batch(&history, &eager_for, batch).await;
    }
}

/// One accepted request of a round.
struct Accepted {
    idx: usize,
    recorded: Vec<LandedEntry>,
    rows: Vec<LandedEntry>,
}

enum Prepared {
    /// Everything already landed: the recorded result at the current tip.
    Idempotent(Vec<LandedEntry>),
    /// Rebased onto the running result.
    Rebased(Accepted, ObjectId),
}

/// Order-independent half of a request: permission, stack, `landed` rows. Runs for every
/// request of a round concurrently.
async fn resolve(
    h: &History,
    item: &Item,
    tip: &ObjectId,
) -> Result<(Vec<LandedEntry>, Vec<ChangesetRecord>)> {
    let name = &item.req.ref_name;
    if !item.az.can_update(name) {
        return Err(ScionError::permission_denied(format!(
            "update on ref {} denied",
            name.as_str()
        )));
    }
    let stack = h.land_stack(&item.req.head, tip).await?;
    let meta = h.meta();
    let rows = try_join_all(
        stack
            .iter()
            .map(|m| meta.get_landed(name, &m.changeset.change_id)),
    )
    .await?;
    let mut recorded = Vec::new();
    let mut pending = Vec::new();
    let mut seen = BTreeSet::new();
    for (m, row) in stack.into_iter().zip(rows) {
        let cid = m.changeset.change_id;
        match row {
            Some(l) if l.source == m.id => recorded.push(LandedEntry {
                change_id: l.change_id,
                source: l.source,
                result: l.result,
            }),
            Some(l) => {
                return Err(ScionError::new(
                    ErrorCode::AlreadyLanded,
                    format!(
                        "change {} already landed on {} from {}",
                        cid.to_hex(),
                        name.as_str(),
                        l.source
                    ),
                )
                .with_payload(ErrorPayload::AlreadyLanded {
                    source: l.source,
                    result: l.result,
                    version: l.version,
                }));
            }
            None => {
                if !seen.insert(cid) {
                    return Err(ScionError::invalid(
                        subcode::DUPLICATE,
                        format!("change {} appears twice in the stack", cid.to_hex()),
                    ));
                }
                pending.push(m);
            }
        }
    }
    // Warm the stage while every request resolves concurrently, so the serial rebases read
    // from memory: each pending member's base trees along its delta paths, its Put blob rows
    // and its Meta.
    if let Some(p) = pending.first().and_then(|m| m.changeset.parents.first()) {
        let base = h.changeset(p).await?;
        let root = base.changeset.root_tree;
        let paths = pending
            .iter()
            .flat_map(|m| m.changeset.delta.iter().map(|e| &e.path));
        try_join_all(paths.map(|path| h.lookup(&root, path))).await?;
    }
    let blobs: Vec<ObjectId> = pending
        .iter()
        .flat_map(|m| m.changeset.delta.iter())
        .filter_map(|e| match &e.op {
            scion_object::DeltaOp::Put { id, .. } => Some(*id),
            scion_object::DeltaOp::Delete => None,
        })
        .collect();
    h.objects().stat_many(&blobs).await?;
    try_join_all(
        pending
            .iter()
            .map(|m| h.objects().get_meta(&m.changeset.meta)),
    )
    .await?;
    Ok((recorded, pending))
}

/// Order-dependent half: duplicates inside the batch, `write` permission, chained rebases
/// onto the running result, and the gate on this request's own result.
async fn apply(
    h: &History,
    item: &Item,
    idx: usize,
    onto: &ObjectId,
    in_batch: &BTreeMap<scion_core::ChangeId, ObjectId>,
    recorded: Vec<LandedEntry>,
    pending: Vec<ChangesetRecord>,
) -> Result<Prepared> {
    let name = &item.req.ref_name;
    if pending.is_empty() {
        return Ok(Prepared::Idempotent(recorded));
    }
    for m in &pending {
        let cid = m.changeset.change_id;
        if let Some(src) = in_batch.get(&cid) {
            return Err(if *src == m.id {
                ScionError::unavailable(
                    subcode::LAND_CONTENTION,
                    "the same change is landing in this batch; retry",
                )
            } else {
                ScionError::new(
                    ErrorCode::AlreadyLanded,
                    format!("change {} is landing from {src}", cid.to_hex()),
                )
            });
        }
        if m.changeset
            .delta
            .iter()
            .any(|e| !item.az.can_write(&e.path))
        {
            return Err(ScionError::permission_denied(format!(
                "write denied on a path changed by stack member {}",
                m.id
            )));
        }
    }
    let mut cur = *onto;
    let mut rows = Vec::with_capacity(pending.len());
    for m in &pending {
        let result = match h.rebase(&m.id, &cur, &item.who).await {
            Ok(r) => r,
            Err(e) if e.code == ErrorCode::EmptyChange && item.req.allow_empty => cur,
            Err(e) => return Err(e),
        };
        rows.push(LandedEntry {
            change_id: m.changeset.change_id,
            source: m.id,
            result,
        });
        cur = result;
    }
    if let Some(gate) = &item.gate {
        gate.check(h, name, onto, &pending, &cur).await?;
    }
    Ok(Prepared::Rebased(
        Accepted {
            idx,
            recorded,
            rows,
        },
        cur,
    ))
}

async fn run_batch(h: &History, eager_for: &EagerFactory, batch: Vec<Item>) {
    let Some(first) = batch.first() else { return };
    let name = first.req.ref_name.clone();
    let cfg = &h.cfg.land;
    let mut rng = ChaCha8Rng::seed_from_u64(cfg.rng_seed.unwrap_or(0) ^ batch.len() as u64);
    let mut replies: Vec<Option<Result<LandResult>>> = batch.iter().map(|_| None).collect();
    let started = tokio::time::Instant::now();
    let mut attempts = 0u32;
    let mut was_idempotent: BTreeSet<usize> = BTreeSet::new();
    for attempt in 1..=cfg.max_attempts.max(1) {
        attempts = attempt;
        let row = match h.meta().get_ref(&name).await {
            Ok(Some(r)) => r,
            Ok(None) => {
                let e = ref_not_found(&name);
                fill(&mut replies, |_| Err(e.clone()));
                break;
            }
            Err(e) => {
                fill(&mut replies, |_| Err(e.clone()));
                break;
            }
        };
        let (tip, version) = (row.target, row.version);
        let t_round = std::time::Instant::now();
        // Every write of this round goes to the stage; reads see it. One flush publishes the
        // chain's objects and changesets before the CAS.
        let (staging, storage) = Staging::new(h.objects.storage());
        let mut repo_cfg = h.objects.config().clone();
        repo_cfg.defer_existence_check = true;
        let repo = ObjectRepo::new(storage, repo_cfg).with_clock(h.clock.clone());
        let sh = h.over(repo.clone(), eager_for(repo));
        let open: Vec<usize> = (0..batch.len()).filter(|i| replies[*i].is_none()).collect();
        let resolved =
            futures::future::join_all(open.iter().map(|i| resolve(&sh, &batch[*i], &tip))).await;
        let t_resolve = t_round.elapsed();
        let mut onto = tip;
        let mut accepted: Vec<Accepted> = Vec::new();
        let mut idempotent: Vec<(usize, Vec<LandedEntry>)> = Vec::new();
        let mut in_batch: BTreeMap<scion_core::ChangeId, ObjectId> = BTreeMap::new();
        for (idx, r) in open.into_iter().zip(resolved) {
            let prepared = match r {
                Ok((recorded, pending)) => {
                    apply(&sh, &batch[idx], idx, &onto, &in_batch, recorded, pending).await
                }
                Err(e) => Err(e),
            };
            match prepared {
                Ok(Prepared::Idempotent(rec)) => idempotent.push((idx, rec)),
                Ok(Prepared::Rebased(a, result)) => {
                    for r in &a.rows {
                        in_batch.insert(r.change_id, r.source);
                    }
                    onto = result;
                    accepted.push(a);
                }
                Err(e) => replies[idx] = Some(Err(e)),
            }
        }
        for (idx, rec) in idempotent {
            was_idempotent.insert(idx);
            replies[idx] = Some(Ok(LandResult {
                target: tip,
                version,
                landed: rec,
            }));
        }
        if accepted.is_empty() {
            break;
        }
        let t_apply = t_round.elapsed() - t_resolve;
        let t_flush = std::time::Instant::now();
        let staged = staging.staged_changesets();
        if let Err(e) = staging.flush().await {
            for a in &accepted {
                replies[a.idx] = Some(Err(e.clone()));
            }
            break;
        }
        tracing::debug!(
            staged,
            resolve_ms = t_resolve.as_millis() as u64,
            apply_ms = t_apply.as_millis() as u64,
            flush_ms = t_flush.elapsed().as_millis() as u64,
            "land batch flushed"
        );
        let mut principals: Vec<String> = accepted
            .iter()
            .map(|a| batch[a.idx].who.id_string())
            .collect();
        principals.sort();
        principals.dedup();
        let landed: Vec<LandedEntry> = accepted.iter().flat_map(|a| a.rows.clone()).collect();
        let outcome = h
            .meta()
            .cas_ref(RefCas {
                name: name.clone(),
                expect: RefExpect::Version(version),
                new_target: Some(onto),
                principal: principals.join(","),
                at: h.clock.now(),
                landed,
                audit: None,
            })
            .await;
        tracing::debug!(
            n = accepted.len(),
            round_ms = t_round.elapsed().as_millis() as u64,
            resolve_ms = t_resolve.as_millis() as u64,
            "land batch round"
        );
        match outcome {
            Ok(CasOutcome::Committed(Some(row))) => {
                for a in accepted {
                    let mut landed = a.recorded;
                    landed.extend(a.rows);
                    replies[a.idx] = Some(Ok(LandResult {
                        target: row.target,
                        version: row.version,
                        landed,
                    }));
                }
                break;
            }
            Ok(CasOutcome::Committed(None)) => {
                let e = ScionError::unavailable(
                    subcode::STORE_UNAVAILABLE,
                    "unexpected cas_ref outcome: land committed a deletion",
                );
                fill(&mut replies, |_| Err(e.clone()));
                break;
            }
            Ok(CasOutcome::VersionMismatch { .. } | CasOutcome::LandedConflict { .. }) => {
                tracing::debug!(
                    attempt,
                    n = accepted.len(),
                    "land batch lost the CAS; retrying"
                );
                h.land_observer.attempt(
                    &name,
                    attempt,
                    &LandAttemptOutcome::CasMismatch,
                    started.elapsed(),
                );
                let delay = full_jitter(&mut rng, cfg.backoff_base, cfg.backoff_max, attempt);
                tokio::time::sleep(delay).await;
            }
            Err(e) => {
                // The CAS may or may not have committed: callers retry, and Land is
                // idempotent per change id.
                fill(&mut replies, |_| Err(e.clone()));
                break;
            }
        }
    }
    let contention = ScionError::unavailable(
        subcode::LAND_CONTENTION,
        format!(
            "land batch onto {} lost the ref CAS too often",
            name.as_str()
        ),
    );
    let elapsed = started.elapsed();
    for (i, (item, reply)) in batch.into_iter().zip(replies).enumerate() {
        let reply = reply.unwrap_or_else(|| Err(contention.clone()));
        let outcome = match &reply {
            Ok(_) if was_idempotent.contains(&i) => LandAttemptOutcome::Idempotent,
            Ok(_) => LandAttemptOutcome::Committed,
            Err(e) => LandAttemptOutcome::Failed(e.code),
        };
        h.land_observer.attempt(&name, attempts, &outcome, elapsed);
        let _ = item.reply.send(reply);
    }
}

fn fill(replies: &mut [Option<Result<LandResult>>], f: impl Fn(usize) -> Result<LandResult>) {
    for (i, r) in replies.iter_mut().enumerate() {
        if r.is_none() {
            *r = Some(f(i));
        }
    }
}
