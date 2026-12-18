//! Deterministic structural conflict resolution (M4).
//!
//! [`StructuralResolver`] resolves a conflicted file only when the three versions show what
//! each side intended, region by region of the line merge ([`scion_merge::merge_regions`]):
//!
//! 1. **Both sides made the same change** (also after whitespace normalization), or one side
//!    only reformatted the region: take the side with the substantive change.
//! 2. **Disjoint edits** inside one region (line-diff3 conflicts on adjacent edits, with no
//!    unchanged line between them): apply both, in base order.
//! 3. **Insertions at the same point** (both appended to a list, a module table, a
//!    changelog): keep both. When one insertion extends the other, take the longer one. When
//!    each insertion is sorted and fits between its sorted neighbours, merge them in sorted
//!    order (import blocks, sorted lists); otherwise ours, then theirs.
//!
//! Anything else (both sides rewrote the same lines, delete against modify, two different new
//! files at one path, binary content) is [`Resolution::Ambiguous`] with the reason, for the
//! caller to escalate or hand to a model-backed resolver. Every resolution is still checked
//! and landed through the ordinary gates by [`crate::repair`].

use crate::repair::{ConflictInput, Resolution, Resolver};
use futures::future::BoxFuture;
use scion_merge::{MergeRegion, RegionEdit, is_binary, merge_regions};

/// Which rule resolved a region (reported for measurement).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Rule {
    /// Identical content on both sides.
    Identical,
    /// One side changed only whitespace.
    Whitespace,
    /// Disjoint edits in one region.
    Disjoint,
    /// Both sides inserted at the same point; one insertion contains the other.
    InsertSuperset,
    /// Both sides inserted at the same point; merged in sorted order.
    InsertSorted,
    /// Both sides inserted at the same point; ours, then theirs.
    InsertBoth,
    /// One side deleted the file, the other left it unchanged.
    DeleteUnchanged,
}

/// The outcome of [`resolve_file`]: the merged content (`None` deletes the file) and the rules
/// used, or why the conflict is ambiguous.
pub type Resolved = Result<(Option<Vec<u8>>, Vec<Rule>), String>;

/// Deterministic resolver; see the module docs.
#[derive(Clone, Copy, Debug, Default)]
pub struct StructuralResolver;

impl Resolver for StructuralResolver {
    fn resolve<'a>(&'a self, c: &'a ConflictInput) -> BoxFuture<'a, Resolution> {
        Box::pin(async move {
            match resolve_file(
                &c.path,
                c.base.as_deref(),
                c.ours.as_deref(),
                c.theirs.as_deref(),
            ) {
                Ok((content, _)) => Resolution::Resolved(content),
                Err(why) => Resolution::Ambiguous(format!("{}: {why}", c.path)),
            }
        })
    }
}

fn norm(lines: &[Vec<u8>]) -> Vec<u8> {
    lines
        .iter()
        .flat_map(|l| l.iter().copied().filter(|b| !b.is_ascii_whitespace()))
        .collect()
}

fn trimmed(l: &[u8]) -> &[u8] {
    l.trim_ascii()
}

fn sorted(lines: &[Vec<u8>]) -> bool {
    lines.windows(2).all(|w| trimmed(&w[0]) <= trimmed(&w[1]))
}

/// Resolve one file. `base`, `ours` and `theirs` are `None` when the file is absent there.
pub fn resolve_file(
    _path: &str,
    base: Option<&[u8]>,
    ours: Option<&[u8]>,
    theirs: Option<&[u8]>,
) -> Resolved {
    if ours == theirs {
        return Ok((ours.map(<[u8]>::to_vec), vec![Rule::Identical]));
    }
    let (b, o, t) = match (base, ours, theirs) {
        (Some(b), Some(o), Some(t)) => (b, o, t),
        (Some(b), None, Some(t)) if t == b => return Ok((None, vec![Rule::DeleteUnchanged])),
        (Some(b), Some(o), None) if o == b => return Ok((None, vec![Rule::DeleteUnchanged])),
        (Some(_), None, Some(_)) | (Some(_), Some(_), None) => {
            return Err("one side deleted the file, the other modified it".into());
        }
        (None, Some(_), Some(_)) => {
            return Err("both sides added different files at this path".into());
        }
        _ => return Err("unsupported presence combination".into()),
    };
    if is_binary(b) || is_binary(o) || is_binary(t) {
        return Err("binary content".into());
    }
    let regions = merge_regions(b, o, t);
    let mut out: Vec<u8> = Vec::with_capacity(o.len().max(t.len()));
    let mut rules = Vec::new();
    for (i, r) in regions.iter().enumerate() {
        match r {
            MergeRegion::Clean(lines) => {
                for l in lines {
                    out.extend_from_slice(l);
                }
            }
            MergeRegion::Conflict {
                base,
                ours,
                theirs,
                ours_edits,
                theirs_edits,
            } => {
                let prev = i
                    .checked_sub(1)
                    .and_then(|j| match &regions[j] {
                        MergeRegion::Clean(l) => l.last().cloned(),
                        MergeRegion::Conflict { .. } => None,
                    })
                    .or_else(|| out_last_line(&out));
                let next = match regions.get(i + 1) {
                    Some(MergeRegion::Clean(l)) => l.first().cloned(),
                    _ => None,
                };
                let (lines, rule) = resolve_region(
                    base,
                    ours,
                    theirs,
                    ours_edits,
                    theirs_edits,
                    prev.as_deref(),
                    next.as_deref(),
                )?;
                rules.push(rule);
                for l in lines {
                    out.extend_from_slice(&l);
                }
            }
        }
    }
    Ok((Some(out), rules))
}

fn out_last_line(out: &[u8]) -> Option<Vec<u8>> {
    let body = out.strip_suffix(b"\n").unwrap_or(out);
    let start = body.iter().rposition(|b| *b == b'\n').map_or(0, |p| p + 1);
    (!out.is_empty()).then(|| out[start..].to_vec())
}

#[allow(clippy::too_many_arguments)]
fn resolve_region(
    base: &[Vec<u8>],
    ours: &[Vec<u8>],
    theirs: &[Vec<u8>],
    oe: &[RegionEdit],
    te: &[RegionEdit],
    prev: Option<&[u8]>,
    next: Option<&[u8]>,
) -> Result<(Vec<Vec<u8>>, Rule), String> {
    let (nb, no, nt) = (norm(base), norm(ours), norm(theirs));
    if no == nt {
        return Ok((ours.to_vec(), Rule::Whitespace));
    }
    if no == nb {
        return Ok((theirs.to_vec(), Rule::Whitespace));
    }
    if nt == nb {
        return Ok((ours.to_vec(), Rule::Whitespace));
    }
    // Pair every edit with its side, in base order; ours first at equal positions.
    let mut all: Vec<(bool, &RegionEdit)> = oe
        .iter()
        .map(|e| (true, e))
        .chain(te.iter().map(|e| (false, e)))
        .collect();
    all.sort_by_key(|(ours, e)| (e.base.start, e.base.end, !*ours));
    let mut lines: Vec<Vec<u8>> = Vec::new();
    let mut pos = 0usize;
    let mut rule = Rule::Disjoint;
    let mut i = 0;
    while i < all.len() {
        let (_, e) = all[i];
        if e.base.start < pos {
            return Err("both sides changed the same lines".into());
        }
        lines.extend(base[pos..e.base.start].iter().cloned());
        let same_point = all
            .get(i + 1)
            .filter(|(s, f)| *s != all[i].0 && f.base.is_empty() && e.base.is_empty())
            .filter(|(_, f)| f.base.start == e.base.start);
        if let Some((_, f)) = same_point {
            let (merged, r) = merge_insertions(&e.lines, &f.lines, prev, next);
            lines.extend(merged);
            rule = r;
            i += 2;
        } else {
            // An insertion strictly inside the other side's replaced range is an overlap too.
            if let Some((s2, f)) = all.get(i + 1)
                && *s2 != all[i].0
                && f.base.start < e.base.end
            {
                return Err("both sides changed the same lines".into());
            }
            lines.extend(e.lines.iter().cloned());
            i += 1;
        }
        pos = e.base.end;
    }
    lines.extend(base[pos.min(base.len())..].iter().cloned());
    Ok((lines, rule))
}

/// Two insertions at the same point: ours `a`, theirs `b`.
fn merge_insertions(
    a: &[Vec<u8>],
    b: &[Vec<u8>],
    prev: Option<&[u8]>,
    next: Option<&[u8]>,
) -> (Vec<Vec<u8>>, Rule) {
    if a.starts_with(b) || a.ends_with(b) {
        return (a.to_vec(), Rule::InsertSuperset);
    }
    if b.starts_with(a) || b.ends_with(a) {
        return (b.to_vec(), Rule::InsertSuperset);
    }
    let fits = |lo: Option<&[u8]>, hi: Option<&[u8]>, xs: &[Vec<u8>]| {
        let first = xs.iter().map(|l| trimmed(l)).min();
        let last = xs.iter().map(|l| trimmed(l)).max();
        lo.is_none_or(|p| first.is_none_or(|f| trimmed(p) <= f))
            && hi.is_none_or(|n| last.is_none_or(|l| l <= trimmed(n)))
    };
    let both: Vec<Vec<u8>> = a.iter().chain(b).cloned().collect();
    // Sorted context on at least one side, both insertions sorted and inside it.
    if (prev.is_some() || next.is_some()) && sorted(a) && sorted(b) && fits(prev, next, &both) {
        let mut m = both;
        m.sort_by(|x, y| trimmed(x).cmp(trimmed(y)));
        m.dedup();
        return (m, Rule::InsertSorted);
    }
    (both, Rule::InsertBoth)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn r(b: &str, o: &str, t: &str) -> Resolved {
        resolve_file(
            "f.txt",
            Some(b.as_bytes()),
            Some(o.as_bytes()),
            Some(t.as_bytes()),
        )
    }

    fn text(x: Resolved) -> String {
        match x {
            Ok((Some(v), _)) => String::from_utf8(v).unwrap_or_default(),
            Ok((None, _)) => "<deleted>".into(),
            Err(e) => format!("<ambiguous: {e}>"),
        }
    }

    #[test]
    fn adjacent_line_edits_apply_both() {
        assert_eq!(text(r("a\nb\nc\n", "A\nb\nc\n", "a\nB\nc\n")), "A\nB\nc\n");
    }

    #[test]
    fn appends_at_the_same_point_keep_both_in_order() {
        assert_eq!(
            text(r("x\ny\n", "x\ny\nours\n", "x\ny\ntheirs\n")),
            "x\ny\nours\ntheirs\n"
        );
    }

    #[test]
    fn sorted_imports_merge_sorted() {
        let b = "use a;\nuse m;\nfn f() {}\n";
        let o = "use a;\nuse k;\nuse m;\nfn f() {}\n";
        let t = "use a;\nuse c;\nuse m;\nfn f() {}\n";
        assert_eq!(
            text(r(b, o, t)),
            "use a;\nuse c;\nuse k;\nuse m;\nfn f() {}\n"
        );
    }

    #[test]
    fn one_insertion_extending_the_other_is_taken_once() {
        assert_eq!(text(r("a\n", "a\nx\n", "a\nx\ny\n")), "a\nx\ny\n");
    }

    #[test]
    fn whitespace_only_side_yields_to_the_substantive_change() {
        assert_eq!(text(r("f(a, b)\n", "f(a,b)\n", "g(a, b)\n")), "g(a, b)\n");
    }

    #[test]
    fn same_line_rewritten_differently_is_ambiguous() {
        assert!(r("a\nb\nc\n", "a\nX\nc\n", "a\nY\nc\n").is_err());
    }

    #[test]
    fn delete_against_modify_is_ambiguous() {
        assert!(resolve_file("f", Some(b"a\n"), None, Some(b"b\n")).is_err());
        assert_eq!(
            resolve_file("f", Some(b"a\n"), None, Some(b"a\n")).map(|x| x.0),
            Ok(None)
        );
    }

    #[test]
    fn add_add_different_is_ambiguous() {
        assert!(resolve_file("f", None, Some(b"a\n"), Some(b"b\n")).is_err());
    }

    #[test]
    fn replacement_overlapping_an_insertion_inside_it_is_ambiguous() {
        // Ours replaces lines 1-3, theirs inserts between 2 and 3.
        assert!(r("a\nb\nc\nd\n", "a\nZ\nd\n", "a\nb\nNEW\nc\nd\n").is_err());
    }
}
