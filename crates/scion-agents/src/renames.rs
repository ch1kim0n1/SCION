//! Rename and copy detection between two revisions (T15).
//!
//! Scion records content, not renames: a move is a delete plus an add. [`detect`] recovers
//! them from a diff the way review tools need:
//!
//! - an added file whose content equals a deleted file is an exact rename (similarity 100);
//! - otherwise added and deleted files are paired greedily by line similarity, best first,
//!   when it reaches `threshold` percent;
//! - a deleted file is renamed at most once; further matches of the same source, and matches
//!   of a modified file's old content, are copies.
//!
//! Similarity is `common / max(len_a, len_b)`, where `common` counts the bytes of lines both
//! sides share (as a multiset). Ties break by path, so the result is deterministic. Work is
//! bounded: files larger than `max_size` only match exactly, and past `max_pairs`
//! candidate comparisons the rest stay unpaired and `truncated` is set.

use crate::ops::Repo;
use scion_core::{ObjectId, Result};
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// What a pair is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum PairKind {
    /// The source no longer exists.
    Rename,
    /// The source still exists (it was modified, or already renamed elsewhere).
    Copy,
}

/// One detected rename or copy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pair {
    /// Source path (in the old revision).
    pub from: String,
    /// Destination path (in the new revision).
    pub to: String,
    /// Rename or copy.
    pub kind: PairKind,
    /// 0..=100.
    pub similarity: u8,
}

/// Tuning.
#[derive(Clone, Copy, Debug)]
pub struct Options {
    /// Minimum similarity percent for an inexact pair.
    pub threshold: u8,
    /// Detect copies from modified and already-renamed sources.
    pub copies: bool,
    /// Files above this size match only exactly.
    pub max_size: u64,
    /// Upper bound on inexact comparisons.
    pub max_pairs: usize,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            threshold: 50,
            copies: true,
            max_size: 1 << 20,
            max_pairs: 10_000,
        }
    }
}

/// The diff with renames and copies recovered.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Detection {
    /// Renames and copies, ordered by destination.
    pub pairs: Vec<Pair>,
    /// Added paths not explained by a pair.
    pub added: Vec<String>,
    /// Deleted paths not renamed.
    pub deleted: Vec<String>,
    /// Paths changed in place.
    pub modified: Vec<String>,
    /// The comparison budget ran out.
    pub truncated: bool,
}

/// One side of a candidate: path, content id and content (None when too large to compare).
pub type Side = (String, ObjectId, Option<Vec<u8>>);

fn line_counts(b: &[u8]) -> HashMap<&[u8], (usize, usize)> {
    let mut m: HashMap<&[u8], (usize, usize)> = HashMap::new();
    for l in b.split_inclusive(|c| *c == b'\n') {
        let e = m.entry(l).or_insert((0, l.len()));
        e.0 += 1;
    }
    m
}

/// Line similarity in percent.
pub fn similarity(a: &[u8], b: &[u8]) -> u8 {
    let max = a.len().max(b.len());
    if max == 0 {
        return 100;
    }
    let (ca, cb) = (line_counts(a), line_counts(b));
    let common: usize = ca
        .iter()
        .filter_map(|(l, (na, len))| cb.get(l).map(|(nb, _)| na.min(nb) * len))
        .sum();
    (common * 100 / max) as u8
}

/// Pair `added` with `deleted` (renames) and, with `opts.copies`, with `modified` old
/// contents (copies). Pure: contents are given.
pub fn pair(
    deleted: &[Side],
    modified: &[Side],
    added: &[Side],
    opts: Options,
) -> (Vec<Pair>, BTreeSet<String>, BTreeSet<String>, bool) {
    let mut pairs = Vec::new();
    let mut used_dst: BTreeSet<String> = BTreeSet::new();
    let mut renamed: BTreeSet<String> = BTreeSet::new();
    // Exact matches by content id, sources in path order.
    let mut by_id: BTreeMap<ObjectId, Vec<(&str, bool)>> = BTreeMap::new();
    for (p, id, _) in deleted {
        by_id.entry(*id).or_default().push((p, true));
    }
    if opts.copies {
        for (p, id, _) in modified {
            by_id.entry(*id).or_default().push((p, false));
        }
    }
    for (to, id, _) in added {
        let Some(srcs) = by_id.get(id) else { continue };
        let rename = srcs
            .iter()
            .find(|(p, del)| *del && !renamed.contains(*p))
            .map(|(p, _)| *p);
        let (from, kind) = match rename {
            Some(p) => (p, PairKind::Rename),
            None if opts.copies => (srcs[0].0, PairKind::Copy),
            None => continue,
        };
        if kind == PairKind::Rename {
            renamed.insert(from.to_owned());
        }
        used_dst.insert(to.clone());
        pairs.push(Pair {
            from: from.to_owned(),
            to: to.clone(),
            kind,
            similarity: 100,
        });
    }
    // Inexact candidates.
    let mut cands: Vec<(u8, &str, &str, bool)> = Vec::new();
    let mut budget = opts.max_pairs;
    let mut truncated = false;
    let sources = deleted
        .iter()
        .map(|s| (s, true))
        .chain(modified.iter().filter(|_| opts.copies).map(|s| (s, false)));
    let sources: Vec<_> = sources.collect();
    'outer: for (to, _, tb) in added.iter().filter(|(p, _, _)| !used_dst.contains(p)) {
        let Some(tb) = tb else { continue };
        for ((from, _, fb), del) in &sources {
            let Some(fb) = fb else { continue };
            // Cheap bound: similarity can't exceed min/max length ratio.
            let (lo, hi) = (fb.len().min(tb.len()), fb.len().max(tb.len()).max(1));
            if lo * 100 / hi < usize::from(opts.threshold) {
                continue;
            }
            if budget == 0 {
                truncated = true;
                break 'outer;
            }
            budget -= 1;
            let s = similarity(fb, tb);
            if s >= opts.threshold {
                cands.push((s, from, to, *del));
            }
        }
    }
    cands.sort_by(|a, b| b.0.cmp(&a.0).then(a.2.cmp(b.2)).then(a.1.cmp(b.1)));
    for (s, from, to, del) in cands {
        if used_dst.contains(to) {
            continue;
        }
        let kind = if del && !renamed.contains(from) {
            renamed.insert(from.to_owned());
            PairKind::Rename
        } else if opts.copies {
            PairKind::Copy
        } else {
            continue;
        };
        used_dst.insert(to.to_owned());
        pairs.push(Pair {
            from: from.to_owned(),
            to: to.to_owned(),
            kind,
            similarity: s,
        });
    }
    pairs.sort_by(|a, b| a.to.cmp(&b.to));
    (pairs, used_dst, renamed, truncated)
}

/// Detect renames and copies in the diff from `a` to `b`.
pub async fn detect(repo: &Repo, a: &ObjectId, b: &ObjectId, opts: Options) -> Result<Detection> {
    let items = repo.diff(a, b).await?;
    let (mut deleted, mut modified, mut added) = (Vec::new(), Vec::new(), Vec::new());
    for it in items {
        let path = String::from_utf8_lossy(&it.path).into_owned();
        let id_size = |e: &Option<scion_proto::v1::EntryInfo>| {
            e.as_ref()
                .and_then(|e| ObjectId::from_bytes(&e.id).ok().map(|id| (id, e.size)))
        };
        let (old, new) = (id_size(&it.old_entry), id_size(&it.new_entry));
        match (old, new) {
            (Some((id, size)), None) => deleted.push((path, id, size, a)),
            (None, Some((id, size))) => added.push((path, id, size, b)),
            (Some((id, size)), Some(_)) => modified.push((path, id, size, a)),
            (None, None) => {}
        }
    }
    async fn load(
        repo: &Repo,
        v: Vec<(String, ObjectId, u64, &ObjectId)>,
        max: u64,
    ) -> Result<Vec<Side>> {
        let mut out = Vec::with_capacity(v.len());
        for (p, id, size, at) in v {
            let body = if size <= max {
                repo.read(at, &p).await?
            } else {
                None
            };
            out.push((p, id, body));
        }
        Ok(out)
    }
    let modified_paths: Vec<String> = modified.iter().map(|m| m.0.clone()).collect();
    let deleted = load(repo, deleted, opts.max_size).await?;
    let added = load(repo, added, opts.max_size).await?;
    let modified = if opts.copies {
        load(repo, modified, opts.max_size).await?
    } else {
        Vec::new()
    };
    let (pairs, used, renamed, truncated) = pair(&deleted, &modified, &added, opts);
    Ok(Detection {
        pairs,
        added: added
            .into_iter()
            .map(|a| a.0)
            .filter(|p| !used.contains(p))
            .collect(),
        deleted: deleted
            .into_iter()
            .map(|d| d.0)
            .filter(|p| !renamed.contains(p))
            .collect(),
        modified: modified_paths,
        truncated,
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use scion_core::Kind;

    fn side(p: &str, body: &str) -> Side {
        (
            p.into(),
            ObjectId::hash_blob(body.as_bytes()),
            Some(body.as_bytes().to_vec()),
        )
    }

    fn big(n: usize, tag: &str) -> String {
        (0..n).map(|i| format!("line {i}\n")).collect::<String>() + tag
    }

    #[test]
    fn exact_inexact_copies_and_thresholds() {
        let a = big(20, "");
        let edited = big(20, "one more line\n");
        let deleted = vec![side("old/a.rs", &a), side("old/gone.rs", "unrelated\n")];
        let modified = vec![side("lib.rs", &big(30, "x\n"))];
        let added = vec![
            side("new/a.rs", &a),                     // exact rename
            side("new/a2.rs", &a),                    // exact second match: copy
            side("new/b.rs", &edited), // only similar to old/a.rs, already renamed: copy
            side("new/lib_copy.rs", &big(30, "y\n")), // copy of modified lib.rs
            side("fresh.rs", "brand new\n"), // unrelated
        ];
        let (pairs, _, renamed, truncated) = pair(&deleted, &modified, &added, Options::default());
        assert!(!truncated);
        let got: Vec<(&str, &str, PairKind)> = pairs
            .iter()
            .map(|p| (p.from.as_str(), p.to.as_str(), p.kind))
            .collect();
        assert_eq!(
            got,
            [
                ("old/a.rs", "new/a.rs", PairKind::Rename),
                ("old/a.rs", "new/a2.rs", PairKind::Copy),
                ("old/a.rs", "new/b.rs", PairKind::Copy),
                ("lib.rs", "new/lib_copy.rs", PairKind::Copy),
            ]
        );
        assert!(renamed.contains("old/a.rs") && !renamed.contains("old/gone.rs"));
        // Without copies only the rename remains.
        let (pairs, ..) = pair(
            &deleted,
            &modified,
            &added,
            Options {
                copies: false,
                ..Options::default()
            },
        );
        assert_eq!(pairs.len(), 1);
        // A high threshold drops the inexact match.
        let (pairs, ..) = pair(
            &[side("x", &a)],
            &[],
            &[side("y", &edited)],
            Options {
                threshold: 99,
                ..Options::default()
            },
        );
        assert!(pairs.is_empty());
        let (pairs, ..) = pair(
            &[side("x", &a)],
            &[],
            &[side("y", &edited)],
            Options::default(),
        );
        assert_eq!(pairs[0].kind, PairKind::Rename);
        assert!(pairs[0].similarity >= 90 && pairs[0].similarity < 100);
    }

    #[test]
    fn budget_and_size_limits() {
        let a = big(10, "");
        let deleted: Vec<Side> = (0..5)
            .map(|i| side(&format!("d{i}"), &big(10, &format!("{i}\n"))))
            .collect();
        let added: Vec<Side> = (0..5)
            .map(|i| side(&format!("a{i}"), &big(10, &format!("z{i}\n"))))
            .collect();
        let (_, _, _, truncated) = pair(
            &deleted,
            &[],
            &added,
            Options {
                max_pairs: 3,
                ..Options::default()
            },
        );
        assert!(truncated);
        // Too large to compare (no content): exact still matches, inexact does not.
        let id = ObjectId::hash_blob(a.as_bytes());
        let (pairs, ..) = pair(
            &[
                ("big".into(), id, None),
                ("big2".into(), ObjectId::new(Kind::Blob, [1; 32]), None),
            ],
            &[],
            &[
                ("moved".into(), id, None),
                ("other".into(), ObjectId::new(Kind::Blob, [2; 32]), None),
            ],
            Options::default(),
        );
        assert_eq!(pairs.len(), 1);
        assert_eq!(
            (pairs[0].from.as_str(), pairs[0].to.as_str()),
            ("big", "moved")
        );
        assert_eq!(similarity(b"", b""), 100);
        assert_eq!(similarity(b"a\n", b"b\n"), 0);
    }
}
