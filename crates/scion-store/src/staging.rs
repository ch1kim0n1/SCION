//! Write staging: a [`Storage`] whose object, changeset and derived writes are buffered in
//! memory and visible to its own reads, then written to the base storage in bulk by
//! [`Staging::flush`].
//!
//! Group-commit Land builds a chain of rebased changesets through a staged `History`, so each
//! member costs no metadata round trip of its own. The flush keeps SPEC 5.3 order:
//! 1. object bytes;
//! 2. object rows;
//! 3. derived rows;
//! 4. changesets, parents before children (one transaction where the backend supports it).
//!
//! A crash in between leaves only unreferenced objects or a prefix of the chain. Nothing is
//! reachable until the caller's ref CAS.
//!
//! Every other call (refs, landed, leases, redaction, audit, uploads) goes straight to the
//! base store.

use crate::blob::BlobStore;
use crate::meta::MetaStore;
use crate::storage::Storage;
use crate::types::*;
use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use scion_core::{ChangeId, ObjectId, Result, ScionError};
use scion_object::RefName;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

#[derive(Default)]
struct Staged {
    objects: HashMap<ObjectId, ObjectRow>,
    object_order: Vec<ObjectId>,
    changesets: Vec<ChangesetBundle>,
    changeset_index: HashMap<ObjectId, usize>,
    derived: HashMap<DerivedKey, DerivedRow>,
    /// Base rows already read by this stage. Object and changeset rows are immutable apart
    /// from redaction state, and a stage lives for one land round, so it reuses them.
    base_objects: HashMap<ObjectId, ObjectRow>,
    base_changesets: HashMap<ObjectId, ChangesetRow>,
}

/// Metadata half of a [`Staging`].
pub struct StagingMeta {
    inner: Arc<dyn MetaStore>,
    staged: Mutex<Staged>,
}

/// Object-storage half of a [`Staging`].
pub struct StagingBlobs {
    inner: Arc<dyn BlobStore>,
    staged: Mutex<BTreeMap<String, Bytes>>,
}

/// A staging layer over a base [`Storage`].
pub struct Staging {
    meta: Arc<StagingMeta>,
    blobs: Arc<StagingBlobs>,
}

impl Staging {
    /// A new, empty staging layer over `base`, and the [`Storage`] that reads and writes
    /// through it (same counters and fault registry as `base`).
    pub fn new(base: &Storage) -> (Self, Storage) {
        let meta = Arc::new(StagingMeta {
            inner: base.meta.clone(),
            staged: Mutex::new(Staged::default()),
        });
        let blobs = Arc::new(StagingBlobs {
            inner: base.blobs.clone(),
            staged: Mutex::new(BTreeMap::new()),
        });
        let storage = Storage {
            meta: meta.clone(),
            blobs: blobs.clone(),
            counters: base.counters.clone(),
            faults: base.faults.clone(),
        };
        (Staging { meta, blobs }, storage)
    }

    /// Number of staged changesets.
    pub fn staged_changesets(&self) -> usize {
        self.meta.staged.lock().changesets.len()
    }

    /// Write everything staged to the base storage, in SPEC 5.3 order, and empty the stage.
    ///
    /// One strong read of every staged object row comes first: objects that already exist
    /// keep their row, and a quarantined or purged one fails the flush with REDACTED before
    /// anything is written, so staged bytes never re-introduce redacted content (SPEC 13.6).
    pub async fn flush(&self) -> Result<()> {
        let ids: Vec<ObjectId> = self.meta.staged.lock().object_order.clone();
        let mut live = HashSet::new();
        if !ids.is_empty() {
            let rows = self
                .meta
                .inner
                .get_objects(&ids, Consistency::Strong)
                .await?;
            for (id, row) in ids.iter().zip(rows) {
                match row.map(|r| r.state) {
                    Some(ObjectState::Live) => {
                        live.insert(*id);
                    }
                    Some(_) => return Err(ScionError::redacted(id)),
                    None => {}
                }
            }
        }
        let blobs: Vec<(String, Bytes)> = std::mem::take(&mut *self.blobs.staged.lock())
            .into_iter()
            .collect();
        futures::future::try_join_all(
            blobs
                .iter()
                .map(|(k, b)| self.blobs.inner.put(k, b.clone())),
        )
        .await?;
        let staged = std::mem::take(&mut *self.meta.staged.lock());
        let Staged {
            mut objects,
            object_order,
            changesets,
            derived,
            ..
        } = staged;
        let rows: Vec<ObjectRow> = object_order
            .iter()
            .filter(|id| !live.contains(id))
            .filter_map(|id| objects.remove(id))
            .collect();
        if !rows.is_empty() {
            self.meta.inner.insert_objects(rows).await?;
        }
        if !derived.is_empty() {
            self.meta
                .inner
                .put_derived(derived.into_values().collect())
                .await?;
        }
        if !changesets.is_empty() {
            self.meta.inner.commit_changesets(changesets).await?;
        }
        Ok(())
    }
}

impl StagingMeta {
    fn stage_object(&self, row: ObjectRow) -> InsertOutcome {
        let mut s = self.staged.lock();
        if s.objects.contains_key(&row.id) {
            return InsertOutcome::AlreadyExists;
        }
        s.object_order.push(row.id);
        s.objects.insert(row.id, row);
        InsertOutcome::Inserted
    }

    fn staged_paths(&self, id: &ObjectId) -> Vec<ObjectPathRow> {
        let s = self.staged.lock();
        s.changesets
            .iter()
            .flat_map(|b| b.object_paths.iter())
            .filter(|p| p.object == *id)
            .cloned()
            .collect()
    }
}

#[async_trait]
impl MetaStore for StagingMeta {
    fn repo_id(&self) -> RepoId {
        self.inner.repo_id()
    }
    async fn ping(&self) -> Result<()> {
        self.inner.ping().await
    }
    async fn get_objects(
        &self,
        ids: &[ObjectId],
        c: Consistency,
    ) -> Result<Vec<Option<ObjectRow>>> {
        let mut out: Vec<Option<ObjectRow>> = {
            let s = self.staged.lock();
            ids.iter()
                .map(|i| s.objects.get(i).or_else(|| s.base_objects.get(i)).cloned())
                .collect()
        };
        let missing: Vec<ObjectId> = ids
            .iter()
            .zip(&out)
            .filter(|(_, o)| o.is_none())
            .map(|(i, _)| *i)
            .collect();
        if !missing.is_empty() {
            let mut base = self.inner.get_objects(&missing, c).await?.into_iter();
            let mut s = self.staged.lock();
            for o in out.iter_mut().filter(|o| o.is_none()) {
                *o = base.next().flatten();
                if let Some(row) = o {
                    s.base_objects.insert(row.id, row.clone());
                }
            }
        }
        Ok(out)
    }
    async fn insert_object(&self, row: ObjectRow) -> Result<InsertOutcome> {
        Ok(self.stage_object(row))
    }
    async fn insert_objects(&self, rows: Vec<ObjectRow>) -> Result<Vec<InsertOutcome>> {
        Ok(rows.into_iter().map(|r| self.stage_object(r)).collect())
    }
    async fn record_upload(&self, id: &ObjectId, principal: &str, at: SystemTime) -> Result<()> {
        self.inner.record_upload(id, principal, at).await
    }
    async fn record_uploads(
        &self,
        ids: &[ObjectId],
        principal: &str,
        at: SystemTime,
    ) -> Result<()> {
        self.inner.record_uploads(ids, principal, at).await
    }
    async fn has_upload(&self, id: &ObjectId, principal: &str) -> Result<bool> {
        self.inner.has_upload(id, principal).await
    }
    async fn has_uploads(&self, ids: &[ObjectId], principal: &str) -> Result<Vec<bool>> {
        self.inner.has_uploads(ids, principal).await
    }
    async fn object_paths(&self, id: &ObjectId, limit: usize) -> Result<Vec<ObjectPathRow>> {
        let mut out = self.staged_paths(id);
        out.extend(self.inner.object_paths(id, limit).await?);
        out.truncate(limit);
        Ok(out)
    }
    async fn object_paths_many(
        &self,
        ids: &[ObjectId],
        limit: usize,
    ) -> Result<Vec<Vec<ObjectPathRow>>> {
        let base = self.inner.object_paths_many(ids, limit).await?;
        Ok(ids
            .iter()
            .zip(base)
            .map(|(id, b)| {
                let mut out = self.staged_paths(id);
                out.extend(b);
                out.truncate(limit);
                out
            })
            .collect())
    }
    async fn get_changesets(
        &self,
        ids: &[ObjectId],
        c: Consistency,
    ) -> Result<Vec<Option<ChangesetRow>>> {
        let mut out: Vec<Option<ChangesetRow>> = {
            let s = self.staged.lock();
            ids.iter()
                .map(|i| {
                    s.changeset_index
                        .get(i)
                        .map(|&k| s.changesets[k].row.clone())
                        .or_else(|| s.base_changesets.get(i).cloned())
                })
                .collect()
        };
        let missing: Vec<ObjectId> = ids
            .iter()
            .zip(&out)
            .filter(|(_, o)| o.is_none())
            .map(|(i, _)| *i)
            .collect();
        if !missing.is_empty() {
            let mut base = self.inner.get_changesets(&missing, c).await?.into_iter();
            let mut s = self.staged.lock();
            for o in out.iter_mut().filter(|o| o.is_none()) {
                *o = base.next().flatten();
                if let Some(row) = o {
                    s.base_changesets.insert(row.id, row.clone());
                }
            }
        }
        Ok(out)
    }
    async fn changesets_by_prefix(&self, hex_prefix: &str, limit: usize) -> Result<Vec<ObjectId>> {
        self.inner.changesets_by_prefix(hex_prefix, limit).await
    }
    async fn children(&self, parent: &ObjectId) -> Result<Vec<ObjectId>> {
        let mut out = self.inner.children(parent).await?;
        let s = self.staged.lock();
        for b in &s.changesets {
            if b.parents.contains(parent) && !out.contains(&b.row.id) {
                out.push(b.row.id);
            }
        }
        Ok(out)
    }
    async fn has_root_changeset(&self) -> Result<bool> {
        self.inner.has_root_changeset().await
    }
    async fn commit_changeset(&self, b: ChangesetBundle) -> Result<InsertOutcome> {
        let mut s = self.staged.lock();
        if s.changeset_index.contains_key(&b.row.id) {
            return Ok(InsertOutcome::AlreadyExists);
        }
        let k = s.changesets.len();
        s.changeset_index.insert(b.row.id, k);
        s.changesets.push(b);
        Ok(InsertOutcome::Inserted)
    }
    async fn get_ref(&self, name: &RefName) -> Result<Option<RefRow>> {
        self.inner.get_ref(name).await
    }
    async fn list_refs(&self) -> Result<Vec<RefRow>> {
        self.inner.list_refs().await
    }
    async fn cas_ref(&self, cas: RefCas) -> Result<CasOutcome> {
        self.inner.cas_ref(cas).await
    }
    async fn ref_log(
        &self,
        name: &RefName,
        from_version: u64,
        limit: usize,
    ) -> Result<Vec<RefLogRow>> {
        self.inner.ref_log(name, from_version, limit).await
    }
    async fn get_landed(&self, name: &RefName, change_id: &ChangeId) -> Result<Option<LandedRow>> {
        self.inner.get_landed(name, change_id).await
    }
    async fn get_derived(&self, k: &DerivedKey, c: Consistency) -> Result<Option<DerivedRow>> {
        {
            let s = self.staged.lock();
            if let Some(r) = s.derived.get(k) {
                return Ok(Some(r.clone()));
            }
            if let Some(r) = s
                .changesets
                .iter()
                .rev()
                .flat_map(|b| b.derived.iter())
                .find(|r| r.key == *k)
            {
                return Ok(Some(r.clone()));
            }
        }
        self.inner.get_derived(k, c).await
    }
    async fn put_derived(&self, rows: Vec<DerivedRow>) -> Result<()> {
        let mut s = self.staged.lock();
        for r in rows {
            s.derived.entry(r.key.clone()).or_insert(r);
        }
        Ok(())
    }
    async fn delete_derived_by_source(&self, types: &[String], source: &ObjectId) -> Result<u64> {
        self.inner.delete_derived_by_source(types, source).await
    }
    async fn try_lease(
        &self,
        k: &DerivedKey,
        holder: &str,
        ttl: Duration,
        now: SystemTime,
    ) -> Result<bool> {
        self.inner.try_lease(k, holder, ttl, now).await
    }
    async fn release_lease(&self, k: &DerivedKey, holder: &str) -> Result<()> {
        self.inner.release_lease(k, holder).await
    }
    async fn redact(&self, t: RedactTxn) -> Result<u64> {
        self.inner.redact(t).await
    }
    async fn unredact(&self, ids: &[ObjectId], audit: AuditRow) -> Result<u64> {
        self.inner.unredact(ids, audit).await
    }
    async fn mark_purged(&self, ids: &[ObjectId], audit: AuditRow) -> Result<()> {
        self.inner.mark_purged(ids, audit).await
    }
    async fn redaction_epoch(&self) -> Result<u64> {
        self.inner.redaction_epoch().await
    }
    async fn list_redactions(&self, since_epoch: u64) -> Result<(Vec<RedactionRow>, u64)> {
        self.inner.list_redactions(since_epoch).await
    }
    async fn due_purges(&self, now: SystemTime, limit: usize) -> Result<Vec<ObjectId>> {
        self.inner.due_purges(now, limit).await
    }
    async fn append_audit(&self, row: AuditRow) -> Result<()> {
        self.inner.append_audit(row).await
    }
    async fn audit_log(&self, limit: usize) -> Result<Vec<AuditRow>> {
        self.inner.audit_log(limit).await
    }
    async fn audit_chain(&self, after_seq: u64, limit: usize) -> Result<Vec<crate::ChainedAudit>> {
        self.inner.audit_chain(after_seq, limit).await
    }
}

#[async_trait]
impl BlobStore for StagingBlobs {
    async fn put(&self, key: &str, bytes: Bytes) -> Result<()> {
        self.staged.lock().insert(key.to_owned(), bytes);
        Ok(())
    }
    async fn get(&self, key: &str) -> Result<Option<Bytes>> {
        if let Some(b) = self.staged.lock().get(key) {
            return Ok(Some(b.clone()));
        }
        self.inner.get(key).await
    }
    async fn copy(&self, from: &str, to: &str) -> Result<()> {
        let staged = self.staged.lock().get(from).cloned();
        match staged {
            Some(b) => {
                self.staged.lock().insert(to.to_owned(), b);
                Ok(())
            }
            None => self.inner.copy(from, to).await,
        }
    }
    async fn delete(&self, key: &str) -> Result<()> {
        self.staged.lock().remove(key);
        self.inner.delete(key).await
    }
    async fn exists(&self, key: &str) -> Result<bool> {
        if self.staged.lock().contains_key(key) {
            return Ok(true);
        }
        self.inner.exists(key).await
    }
    async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let mut out = self.inner.list(prefix).await?;
        out.extend(
            self.staged
                .lock()
                .keys()
                .filter(|k| k.starts_with(prefix))
                .cloned(),
        );
        out.sort();
        out.dedup();
        Ok(out)
    }
}
