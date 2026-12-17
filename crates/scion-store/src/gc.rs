//! Safe garbage collection of orphan object bytes (SPEC 5.3, Appendix A; T16).
//!
//! SPEC 5.3 writes bytes to object storage before inserting the `objects` row, so bytes
//! without a row are either orphans (an upload that died) or an upload in flight. This
//! collector reclaims only the former:
//!
//! 1. **Mark.** A pass lists the live key area and records each key with no row as a
//!    candidate, with the time it was first seen. Any row counts, live or redacted, because
//!    redaction keeps its own bytes.
//! 2. **Sweep.** A later pass deletes a candidate only if it is still rowless (strong read)
//!    and was first seen at least `grace` ago. It keeps a copy of the bytes, deletes them,
//!    then reads the row again. If a row appeared meanwhile (a stalled upload finished), it
//!    puts the bytes back.
//! 3. **Uploads.** `ObjectRepo` defends from its side too. An upload that took longer than
//!    `upload_recheck_after` between writing bytes and inserting the row checks that its
//!    bytes still exist, and re-writes them if not. `grace` must be at least six times that
//!    bound, so a sweep can only touch an upload that stalled far longer.
//!
//! The candidate set ([`GcState`]) is serializable. The caller persists it between passes,
//! for example as a JSON file. With `dry_run`, nothing is deleted and the report lists what
//! would be. Only keys in the live area that parse back to their own id are considered.
//! Foreign keys and the quarantine area are never touched.

use crate::repo::ObjectRepo;
use crate::types::{Area, Consistency};
use scion_core::{ErrorCode, ObjectId, Result, ScionError};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Candidates carried between passes: live key -> first seen rowless (ms since epoch).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcState {
    /// Candidate keys.
    pub candidates: BTreeMap<String, u64>,
}

/// What one pass did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GcReport {
    /// Live-area keys examined.
    pub scanned: usize,
    /// Keys newly recorded as candidates.
    pub marked: Vec<String>,
    /// Keys deleted (or, with `dry_run`, that would be).
    pub deleted: Vec<String>,
    /// Candidates whose row appeared before the sweep; dropped from the candidate set.
    pub adopted: Vec<String>,
    /// Keys deleted and then restored because a row appeared during the sweep.
    pub restored: Vec<String>,
    /// Bytes reclaimed (stored size).
    pub bytes: u64,
}

fn ms(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn id_of(objects: &ObjectRepo, prefix: &str, key: &str) -> Option<ObjectId> {
    let rest = key.strip_prefix(prefix)?;
    let id = crate::fsck::id_from_live_key(rest)?;
    (objects.key(&id, Area::Live) == key).then_some(id)
}

async fn has_row(objects: &ObjectRepo, id: &ObjectId) -> Result<bool> {
    Ok(objects
        .storage()
        .meta
        .get_objects(&[*id], Consistency::Strong)
        .await?
        .pop()
        .flatten()
        .is_some())
}

/// One mark-and-sweep pass at `now`.
pub async fn collect_orphans(
    objects: &ObjectRepo,
    state: &mut GcState,
    now: SystemTime,
    grace: Duration,
    dry_run: bool,
) -> Result<GcReport> {
    let floor = objects.config().upload_recheck_after * 6;
    if grace < floor {
        return Err(ScionError::new(
            ErrorCode::InvalidArgument,
            format!("gc grace {grace:?} is below 6 x upload_recheck_after ({floor:?})"),
        ));
    }
    let storage = objects.storage();
    let prefix = format!(
        "{}/r/{}/",
        objects.config().prefix,
        storage.meta.repo_id().0
    );
    let keys = storage.blobs.list(&prefix).await?;
    let mut ids = Vec::new();
    let mut keyed = Vec::new();
    for key in keys {
        if let Some(id) = id_of(objects, &prefix, &key) {
            ids.push(id);
            keyed.push(key);
        }
    }
    let mut report = GcReport {
        scanned: keyed.len(),
        ..GcReport::default()
    };
    let mut rows = Vec::with_capacity(ids.len());
    for chunk in ids.chunks(500) {
        rows.extend(storage.meta.get_objects(chunk, Consistency::Strong).await?);
    }
    let now_ms = ms(now);
    let grace_ms = grace.as_millis() as u64;
    let mut next = BTreeMap::new();
    for ((key, id), row) in keyed.into_iter().zip(ids).zip(rows) {
        if row.is_some() {
            if state.candidates.contains_key(&key) {
                report.adopted.push(key);
            }
            continue;
        }
        let Some(&first) = state.candidates.get(&key) else {
            report.marked.push(key.clone());
            next.insert(key, now_ms);
            continue;
        };
        if now_ms.saturating_sub(first) < grace_ms {
            next.insert(key, first);
            continue;
        }
        if dry_run {
            report.deleted.push(key.clone());
            next.insert(key, first);
            continue;
        }
        let Some(bytes) = storage.blobs.get(&key).await? else {
            continue;
        };
        if has_row(objects, &id).await? {
            report.adopted.push(key);
            continue;
        }
        storage.blobs.delete(&key).await?;
        if has_row(objects, &id).await? {
            // A stalled upload inserted its row while we deleted: give the bytes back.
            storage.blobs.put(&key, bytes).await?;
            report.restored.push(key);
            continue;
        }
        report.bytes += bytes.len() as u64;
        report.deleted.push(key);
    }
    state.candidates = next;
    Ok(report)
}
