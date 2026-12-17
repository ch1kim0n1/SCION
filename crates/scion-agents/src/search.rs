//! Permission-aware code search (T13).
//!
//! [`Index::build`] walks one revision with an indexer identity that can read everything to
//! be searched. It keeps, per file, the content id, the ids of every directory tree on its
//! path, and a trigram posting list. [`Index::search`] answers a literal query for a subject
//! (by the subject's token):
//!
//! 1. it intersects trigram postings, then verifies candidates against the content;
//! 2. before anything about a hit leaves the index (path, line, snippet or count), it asks
//!    the server's CheckAccess, for that subject, about the file's content id **and every
//!    directory on its path**. A hit is returned only when all are readable. A readable
//!    blob under an unreadable directory would leak the path name.
//!
//! The check runs at query time against the live policy and redactions, so revoking access
//! or redacting a blob hides it at once without reindexing. Denied hits are dropped before
//! the result count and limit are applied, so the count leaks nothing either.

use crate::ops::Repo;
use scion_core::{ObjectId, Result, ScionError};
use scion_proto::{ScionClient, v1};
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// One indexed file.
#[derive(Clone, Debug)]
struct Doc {
    path: String,
    blob: ObjectId,
    /// Trees from the root down to the file's directory.
    trees: Vec<ObjectId>,
    content: Vec<u8>,
}

/// A search hit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hit {
    /// Repository path.
    pub path: String,
    /// 1-based line number.
    pub line: usize,
    /// The matching line (lossy UTF-8, at most 240 bytes).
    pub text: String,
}

/// Results of one query.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Results {
    /// Hits in path then line order, at most `limit`.
    pub hits: Vec<Hit>,
    /// Matching lines the subject may see (before `limit`).
    pub total: usize,
}

/// An in-memory index of one revision.
pub struct Index {
    /// The indexed revision.
    pub revision: ObjectId,
    docs: Vec<Doc>,
    trigrams: HashMap<[u8; 3], BTreeSet<usize>>,
    /// Files skipped as too large or binary.
    pub skipped: Vec<String>,
}

const MAX_FILE: usize = 1 << 20;

fn trigrams(b: &[u8]) -> impl Iterator<Item = [u8; 3]> + '_ {
    b.windows(3).map(|w| [w[0], w[1], w[2]])
}

impl Index {
    /// Index every regular text file of `at` (files over 1 MiB or containing NUL are
    /// skipped and listed).
    pub async fn build(indexer: &Repo, at: &ObjectId) -> Result<Index> {
        let mut docs = Vec::new();
        let mut skipped = Vec::new();
        let mut dirs: Vec<(String, Vec<ObjectId>)> = vec![(String::new(), Vec::new())];
        while let Some((dir, chain)) = dirs.pop() {
            let r = indexer
                .client
                .query()
                .list_tree(v1::ListTreeRequest {
                    changeset: at.as_bytes().to_vec(),
                    path: dir.as_bytes().to_vec(),
                })
                .await
                .map_err(|s| scion_proto::error_from_status(&s))?
                .into_inner();
            let mut chain = chain;
            chain.push(ObjectId::from_bytes(&r.tree_id)?);
            for e in r.entries {
                let name = String::from_utf8_lossy(&e.name).into_owned();
                let path = if dir.is_empty() {
                    name
                } else {
                    format!("{dir}/{name}")
                };
                let Some(info) = e.entry else { continue };
                if info.mode == 4 {
                    dirs.push((path, chain.clone()));
                    continue;
                }
                if info.size as usize > MAX_FILE {
                    skipped.push(path);
                    continue;
                }
                let Some(content) = indexer.read(at, &path).await? else {
                    continue;
                };
                if content.contains(&0) {
                    skipped.push(path);
                    continue;
                }
                docs.push(Doc {
                    path,
                    blob: ObjectId::from_bytes(&info.id)?,
                    trees: chain.clone(),
                    content,
                });
            }
        }
        docs.sort_by(|a, b| a.path.cmp(&b.path));
        let mut tri: HashMap<[u8; 3], BTreeSet<usize>> = HashMap::new();
        for (i, d) in docs.iter().enumerate() {
            for t in trigrams(&d.content) {
                tri.entry(t).or_default().insert(i);
            }
        }
        skipped.sort();
        Ok(Index {
            revision: *at,
            docs,
            trigrams: tri,
            skipped,
        })
    }

    /// Indexed file count.
    pub fn len(&self) -> usize {
        self.docs.len()
    }

    /// No files indexed.
    pub fn is_empty(&self) -> bool {
        self.docs.is_empty()
    }

    fn candidates(&self, q: &[u8]) -> Vec<usize> {
        if q.len() < 3 {
            return (0..self.docs.len()).collect();
        }
        let mut sets: Vec<&BTreeSet<usize>> = Vec::new();
        for t in trigrams(q) {
            match self.trigrams.get(&t) {
                Some(s) => sets.push(s),
                None => return Vec::new(),
            }
        }
        sets.sort_by_key(|s| s.len());
        let mut out: BTreeSet<usize> = sets[0].clone();
        for s in &sets[1..] {
            out = out.intersection(s).copied().collect();
        }
        out.into_iter().collect()
    }

    /// Search for literal `query` as the subject holding `subject_token`. `checker` is any
    /// authenticated client; the server evaluates access for the subject, not the caller.
    pub async fn search(
        &self,
        checker: &ScionClient,
        subject_token: &str,
        query: &str,
        limit: usize,
    ) -> Result<Results> {
        let q = query.as_bytes();
        if q.is_empty() {
            return Ok(Results::default());
        }
        let matching: Vec<usize> = self
            .candidates(q)
            .into_iter()
            .filter(|&i| self.docs[i].content.windows(q.len()).any(|w| w == q))
            .collect();
        if matching.is_empty() {
            return Ok(Results::default());
        }
        // One CheckAccess for every distinct object the hits depend on.
        let mut ids: BTreeMap<ObjectId, usize> = BTreeMap::new();
        for &i in &matching {
            let d = &self.docs[i];
            for id in d.trees.iter().chain([&d.blob]) {
                let n = ids.len();
                ids.entry(*id).or_insert(n);
            }
        }
        let order: Vec<ObjectId> = {
            let mut v: Vec<(usize, ObjectId)> = ids.iter().map(|(id, i)| (*i, *id)).collect();
            v.sort();
            v.into_iter().map(|(_, id)| id).collect()
        };
        let resp = checker
            .auth()
            .check_access(v1::CheckAccessRequest {
                subject_token: subject_token.to_owned(),
                object_ids: order.iter().map(|id| id.as_bytes().to_vec()).collect(),
            })
            .await
            .map_err(|s| scion_proto::error_from_status(&s))?
            .into_inner();
        if resp.allowed.len() != order.len() {
            return Err(ScionError::unavailable(
                "search",
                "CheckAccess answered for a different number of objects",
            ));
        }
        let allowed = |id: &ObjectId| ids.get(id).is_some_and(|&i| resp.allowed[i]);
        let mut out = Results::default();
        for &i in &matching {
            let d = &self.docs[i];
            if !(allowed(&d.blob) && d.trees.iter().all(allowed)) {
                continue;
            }
            for (n, line) in d.content.split(|c| *c == b'\n').enumerate() {
                if line.windows(q.len()).any(|w| w == q) {
                    out.total += 1;
                    if out.hits.len() < limit {
                        let cut = &line[..line.len().min(240)];
                        out.hits.push(Hit {
                            path: d.path.clone(),
                            line: n + 1,
                            text: String::from_utf8_lossy(cut).into_owned(),
                        });
                    }
                }
            }
        }
        Ok(out)
    }
}
