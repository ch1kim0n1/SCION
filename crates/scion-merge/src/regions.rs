//! An advisory, region-by-region view of a three-way merge for conflict resolvers.
//!
//! This is not part of `line-diff3-v1`: [`merge3`](crate::merge3) alone defines merge results.
//! [`merge_regions`] exposes the same regions with each side's edits, so a resolver can decide
//! a conflicting region from what each side actually changed.

use crate::merge3::{Outcome, Piece, analyze};
use crate::split::split_lines;
use std::ops::Range;

/// One side's edit inside a conflicting region.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegionEdit {
    /// Replaced base lines, relative to the region's first base line (empty: an insertion).
    pub base: Range<usize>,
    /// Replacement lines (each with its line ending).
    pub lines: Vec<Vec<u8>>,
}

/// A region of the merge output.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MergeRegion {
    /// Lines both sides agree on (unchanged, or changed by one side or identically by both).
    Clean(Vec<Vec<u8>>),
    /// Both sides changed this base range differently.
    Conflict {
        /// The region's base lines.
        base: Vec<Vec<u8>>,
        /// The region as ours has it.
        ours: Vec<Vec<u8>>,
        /// The region as theirs has it.
        theirs: Vec<Vec<u8>>,
        /// Ours' edits, in base order.
        ours_edits: Vec<RegionEdit>,
        /// Theirs' edits, in base order.
        theirs_edits: Vec<RegionEdit>,
    },
}

fn owned(lines: &[&[u8]]) -> Vec<Vec<u8>> {
    lines.iter().map(|l| l.to_vec()).collect()
}

/// The regions of `merge3(base, ours, theirs)` in output order.
pub fn merge_regions(base: &[u8], ours: &[u8], theirs: &[u8]) -> Vec<MergeRegion> {
    let o = split_lines(ours);
    let t = split_lines(theirs);
    let a = analyze(base, ours, theirs);
    let edits = |side: &[&[u8]], hs: &[crate::Hunk], start: usize| -> Vec<RegionEdit> {
        hs.iter()
            .map(|h| RegionEdit {
                base: h.base.start - start..h.base.end - start,
                lines: owned(side.get(h.new.clone()).unwrap_or(&[])),
            })
            .collect()
    };
    let mut out = Vec::new();
    let mut region = a.regions.iter();
    a.assemble(|p| match p {
        Piece::Lines(lines) => match out.last_mut() {
            Some(MergeRegion::Clean(prev)) => prev.extend(owned(lines)),
            _ => out.push(MergeRegion::Clean(owned(lines))),
        },
        Piece::Conflict { base, ours, theirs } => {
            // Advance to this conflict's region for its hunks.
            let hunks = region.by_ref().find_map(|r| match &r.outcome {
                Outcome::Conflict {
                    ours_hunks,
                    theirs_hunks,
                    ..
                } => Some((r.base.start, ours_hunks, theirs_hunks)),
                Outcome::Resolved(_) => None,
            });
            let (start, oh, th) = match hunks {
                Some(x) => x,
                None => return,
            };
            out.push(MergeRegion::Conflict {
                base: owned(base),
                ours: owned(ours),
                theirs: owned(theirs),
                ours_edits: edits(&o, oh, start),
                theirs_edits: edits(&t, th, start),
            });
        }
    });
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adjacent_edits_are_one_conflict_with_both_edit_sets() {
        let r = merge_regions(b"a\nb\nc\n", b"A\nb\nc\n", b"a\nB\nc\n");
        assert_eq!(r.len(), 2);
        match &r[0] {
            MergeRegion::Conflict {
                ours_edits,
                theirs_edits,
                ..
            } => {
                assert_eq!(ours_edits[0].base, 0..1);
                assert_eq!(theirs_edits[0].base, 1..2);
            }
            other => panic!("expected a conflict, got {other:?}"),
        }
        assert_eq!(r[1], MergeRegion::Clean(vec![b"c\n".to_vec()]));
    }

    #[test]
    fn clean_merge_is_one_clean_region() {
        let r = merge_regions(b"a\nb\nc\n", b"A\nb\nc\n", b"a\nb\nC\n");
        let text: Vec<u8> = r
            .iter()
            .flat_map(|x| match x {
                MergeRegion::Clean(l) => l.concat(),
                MergeRegion::Conflict { .. } => Vec::new(),
            })
            .collect();
        assert_eq!(text, b"A\nb\nC\n");
    }
}
