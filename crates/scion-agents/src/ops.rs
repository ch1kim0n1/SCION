//! Thin helpers over the `scion.v1` write and query APIs used by the agent workflows.

use futures::StreamExt;
use scion_core::{ErrorCode, Kind, ObjectId, Result, ScionError};
use scion_proto::convert::{DELTA_OP_DELETE, DELTA_OP_PUT};
use scion_proto::{ScionClient, error_from_status, v1};
use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

/// A file change for [`Repo::commit`]: `Some(bytes)` puts the file, `None` deletes it.
pub type FileChange = (String, Option<Vec<u8>>);

/// A Scion repository reached through one authenticated client.
#[derive(Clone)]
pub struct Repo {
    /// The client.
    pub client: ScionClient,
}

fn st(s: tonic::Status) -> ScionError {
    error_from_status(&s)
}

fn oid(b: &[u8]) -> Result<ObjectId> {
    ObjectId::from_bytes(b)
}

/// A random 16-byte change id.
pub fn new_change_id() -> Vec<u8> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let mut h = blake3::Hasher::new();
    h.update(&now.to_le_bytes());
    h.update(&std::process::id().to_le_bytes());
    h.update(&rand::random::<u128>().to_le_bytes());
    h.finalize().as_bytes()[..16].to_vec()
}

fn meta(author: &str, message: &str) -> v1::MetaFields {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    v1::MetaFields {
        author: author.as_bytes().to_vec(),
        author_time: Some(v1::Timestamp {
            seconds: secs,
            tz_offset_minutes: 0,
        }),
        committer: None,
        committer_time: None,
        message: message.as_bytes().to_vec(),
        extensions: Vec::new(),
    }
}

impl Repo {
    /// Wrap `client`.
    pub fn new(client: ScionClient) -> Self {
        Repo { client }
    }

    /// The ref's `(target, version)`.
    pub async fn resolve_ref(&self, name: &str) -> Result<(ObjectId, u64)> {
        let r = self
            .client
            .objects()
            .resolve_ref(v1::ResolveRefRequest {
                name: name.into(),
                at_version: None,
            })
            .await
            .map_err(st)?
            .into_inner();
        Ok((oid(&r.target)?, r.version))
    }

    /// Upload raw blobs (idempotent).
    pub async fn upload(&self, blobs: &[&[u8]]) -> Result<()> {
        if blobs.is_empty() {
            return Ok(());
        }
        let items: Vec<v1::UploadItem> = blobs
            .iter()
            .map(|b| v1::UploadItem {
                id: ObjectId::hash_blob(b).as_bytes().to_vec(),
                kind: u32::from(Kind::Blob.byte()),
                data: b.to_vec(),
            })
            .collect();
        let resp = self
            .client
            .write()
            .upload_objects(futures::stream::iter(items))
            .await
            .map_err(st)?
            .into_inner();
        for r in resp.results {
            if r.status != v1::ItemStatus::Ok as i32 {
                return Err(ScionError::new(
                    ErrorCode::parse(&r.error_code).unwrap_or(ErrorCode::Unavailable),
                    format!("upload failed: {}", r.message),
                ));
            }
        }
        Ok(())
    }

    /// Create a changeset on `parent` applying `changes`, with a fresh change id.
    pub async fn commit(
        &self,
        parent: &ObjectId,
        changes: &[FileChange],
        author: &str,
        message: &str,
    ) -> Result<ObjectId> {
        let blobs: Vec<&[u8]> = changes.iter().filter_map(|(_, c)| c.as_deref()).collect();
        self.upload(&blobs).await?;
        let mut delta: Vec<v1::DeltaEntryMsg> = changes
            .iter()
            .map(|(p, c)| match c {
                Some(c) => v1::DeltaEntryMsg {
                    path: p.as_bytes().to_vec(),
                    op: DELTA_OP_PUT,
                    mode: 1,
                    id: ObjectId::hash_blob(c).as_bytes().to_vec(),
                    size: c.len() as u64,
                },
                None => v1::DeltaEntryMsg {
                    path: p.as_bytes().to_vec(),
                    op: DELTA_OP_DELETE,
                    mode: 0,
                    id: Vec::new(),
                    size: 0,
                },
            })
            .collect();
        delta.sort_by(|a, b| a.path.cmp(&b.path));
        self.create(parent, delta, author, message).await
    }

    /// `CreateChangeset` with a ready delta (blobs must exist).
    pub async fn create(
        &self,
        parent: &ObjectId,
        delta: Vec<v1::DeltaEntryMsg>,
        author: &str,
        message: &str,
    ) -> Result<ObjectId> {
        let r = self
            .client
            .write()
            .create_changeset(v1::CreateChangesetRequest {
                parents: vec![parent.as_bytes().to_vec()],
                delta,
                meta_fields: Some(meta(author, message)),
                change_id: new_change_id(),
                expected_root_tree: None,
                import_mode: false,
            })
            .await
            .map_err(st)?
            .into_inner();
        oid(&r.changeset_id)
    }

    /// Rebase `c` onto `onto` on the server (MERGE_CONFLICT when the three-way merge fails).
    pub async fn rebase(&self, c: &ObjectId, onto: &ObjectId) -> Result<ObjectId> {
        let r = self
            .client
            .write()
            .rebase(v1::RebaseRequest {
                changeset: c.as_bytes().to_vec(),
                onto: onto.as_bytes().to_vec(),
            })
            .await
            .map_err(st)?
            .into_inner();
        oid(&r.changeset_id)
    }

    /// Land `head` on `r`, returning `(result, version)`.
    pub async fn land(&self, r: &str, head: &ObjectId) -> Result<(ObjectId, u64)> {
        let resp = self
            .client
            .write()
            .land(v1::LandRequest {
                r#ref: r.into(),
                head: head.as_bytes().to_vec(),
                allow_empty: false,
            })
            .await
            .map_err(st)?
            .into_inner();
        Ok((oid(&resp.target)?, resp.version))
    }

    /// Bytes of `path` at changeset `at`; `None` when absent.
    pub async fn read(&self, at: &ObjectId, path: &str) -> Result<Option<Vec<u8>>> {
        let res = self
            .client
            .query()
            .read_path(v1::ReadPathRequest {
                changeset: at.as_bytes().to_vec(),
                path: path.as_bytes().to_vec(),
            })
            .await;
        let mut stream = match res {
            Ok(s) => s.into_inner(),
            Err(s) => {
                let e = st(s);
                return if e.code == ErrorCode::NotFound {
                    Ok(None)
                } else {
                    Err(e)
                };
            }
        };
        let mut out = Vec::new();
        while let Some(chunk) = stream.next().await {
            match chunk {
                Ok(c) => out.extend_from_slice(&c.data),
                Err(s) => {
                    let e = st(s);
                    return if e.code == ErrorCode::NotFound {
                        Ok(None)
                    } else {
                        Err(e)
                    };
                }
            }
        }
        Ok(Some(out))
    }

    /// Paths that differ between `a` and `b`, with their old and new entries.
    pub async fn diff(&self, a: &ObjectId, b: &ObjectId) -> Result<Vec<v1::DiffItem>> {
        let mut s = self
            .client
            .query()
            .diff(v1::DiffRequest {
                a: a.as_bytes().to_vec(),
                b: b.as_bytes().to_vec(),
                paths: Vec::new(),
                include_content_hunks: false,
            })
            .await
            .map_err(st)?
            .into_inner();
        let mut out = Vec::new();
        while let Some(i) = s.next().await {
            out.push(i.map_err(st)?);
        }
        Ok(out)
    }

    /// Resolve a revision expression (SPEC 11.8: ids, refs, `~n`, `^k`).
    pub async fn resolve(&self, rev: &str) -> Result<ObjectId> {
        let r = self
            .client
            .query()
            .resolve(v1::ResolveRequest {
                revision: rev.into(),
            })
            .await
            .map_err(st)?
            .into_inner();
        oid(&r.changeset)
    }

    /// The first parent of `c`.
    pub async fn parent(&self, c: &ObjectId) -> Result<ObjectId> {
        self.resolve(&format!("{}~1", c.to_text())).await
    }

    /// Every regular file under the whole tree of `at`, read in full.
    pub async fn snapshot(&self, at: &ObjectId) -> Result<BTreeMap<String, Vec<u8>>> {
        let mut out = BTreeMap::new();
        let mut dirs = vec![String::new()];
        while let Some(dir) = dirs.pop() {
            let r = self
                .client
                .query()
                .list_tree(v1::ListTreeRequest {
                    changeset: at.as_bytes().to_vec(),
                    path: dir.as_bytes().to_vec(),
                })
                .await
                .map_err(st)?
                .into_inner();
            for e in r.entries {
                let name = String::from_utf8_lossy(&e.name).into_owned();
                let path = if dir.is_empty() {
                    name
                } else {
                    format!("{dir}/{name}")
                };
                match e.entry.map(|x| x.mode) {
                    Some(4) => dirs.push(path),
                    Some(_) => {
                        if let Some(b) = self.read(at, &path).await? {
                            out.insert(path, b);
                        }
                    }
                    None => {}
                }
            }
        }
        Ok(out)
    }

    /// Whether `a` is an ancestor of (or equal to) `b`.
    pub async fn is_ancestor(&self, a: &ObjectId, b: &ObjectId) -> Result<bool> {
        Ok(self
            .client
            .query()
            .is_ancestor(v1::IsAncestorRequest {
                a: a.as_bytes().to_vec(),
                b: b.as_bytes().to_vec(),
            })
            .await
            .map_err(st)?
            .into_inner()
            .result)
    }
}
