//! Measure [`StructuralResolver`] on real merge conflicts mined from git history (M4).
//!
//! ```text
//! conflict_corpus --repo <git dir> [--repo <git dir> ...] [--max-merges N] [--json FILE]
//!                 [--markdown FILE] [--samples N]
//! ```
//!
//! For every two-parent merge commit (newest first, up to `--max-merges` per repository), the
//! files changed on both sides since the merge base are merged with `line-diff3-v1`. Each file
//! that conflicts is one corpus entry: base, ours (first parent), theirs (second parent) and
//! the human resolution (the merge commit's content). The resolver's answer is scored against
//! the human resolution:
//!
//! - `correct`: byte-identical, or identical after normalizing whitespace;
//! - `wrong`: resolved, but different from what the human committed;
//! - `escalated`: answered ambiguous.
//!
//! Humans sometimes change more in a merge commit than the conflict needs (an "evil merge");
//! such entries count as `wrong` even when the resolver's answer is a valid merge, so the
//! correct rate is a lower bound. Needs the `git` binary.

use anyhow::{Context, Result, bail};
use scion_agents::resolve::{Rule, resolve_file};
use scion_merge::{Merge3, merge3};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::Path;
use std::process::Command;

fn take(args: &mut Vec<String>, name: &str) -> Option<String> {
    let i = args.iter().position(|a| a == name)?;
    args.remove(i);
    (i < args.len()).then(|| args.remove(i))
}

fn git(repo: &Path, args: &[&str]) -> Result<Vec<u8>> {
    let out = Command::new("git")
        .arg("-C")
        .arg(repo)
        .args(args)
        .output()
        .context("run git")?;
    if !out.status.success() {
        bail!(
            "git {}: {}",
            args.join(" "),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(out.stdout)
}

fn lines(b: &[u8]) -> Vec<String> {
    String::from_utf8_lossy(b)
        .lines()
        .filter(|l| !l.is_empty())
        .map(str::to_owned)
        .collect()
}

/// The file at `rev:path`, `None` when absent.
fn show(repo: &Path, rev: &str, path: &str) -> Option<Vec<u8>> {
    git(repo, &["cat-file", "blob", &format!("{rev}:{path}")]).ok()
}

fn changed(repo: &Path, a: &str, b: &str) -> Result<BTreeSet<String>> {
    Ok(
        lines(&git(repo, &["diff", "--no-renames", "--name-only", a, b])?)
            .into_iter()
            .collect(),
    )
}

fn ws_norm(b: &[u8]) -> Vec<u8> {
    b.iter()
        .copied()
        .filter(|c| !c.is_ascii_whitespace())
        .collect()
}

#[derive(Default, Serialize)]
struct Tally {
    merges_scanned: usize,
    merges_with_conflicts: usize,
    conflicts: usize,
    correct_exact: usize,
    correct_whitespace: usize,
    wrong: usize,
    escalated: usize,
    rules: BTreeMap<String, usize>,
    escalation_reasons: BTreeMap<String, usize>,
}

impl Tally {
    fn add(&mut self, o: &Tally) {
        self.merges_scanned += o.merges_scanned;
        self.merges_with_conflicts += o.merges_with_conflicts;
        self.conflicts += o.conflicts;
        self.correct_exact += o.correct_exact;
        self.correct_whitespace += o.correct_whitespace;
        self.wrong += o.wrong;
        self.escalated += o.escalated;
        for (k, v) in &o.rules {
            *self.rules.entry(k.clone()).or_default() += v;
        }
        for (k, v) in &o.escalation_reasons {
            *self.escalation_reasons.entry(k.clone()).or_default() += v;
        }
    }
    fn correct(&self) -> usize {
        self.correct_exact + self.correct_whitespace
    }
}

#[derive(Serialize)]
struct Sample {
    repo: String,
    merge: String,
    path: String,
    verdict: String,
}

fn scan(repo: &Path, max_merges: usize, samples: &mut Vec<Sample>, keep: usize) -> Result<Tally> {
    let mut t = Tally::default();
    let merges = lines(&git(
        repo,
        &[
            "rev-list",
            "--merges",
            "--max-parents=2",
            "-n",
            &max_merges.to_string(),
            "HEAD",
        ],
    )?);
    let name = repo.display().to_string();
    for m in merges {
        t.merges_scanned += 1;
        let (p1, p2) = (format!("{m}^1"), format!("{m}^2"));
        let Ok(base) = git(repo, &["merge-base", &p1, &p2]) else {
            continue;
        };
        let base = String::from_utf8_lossy(&base).trim().to_owned();
        if base.is_empty() || base.contains('\n') {
            continue; // criss-cross merges have several bases; skip them
        }
        let both: Vec<String> = changed(repo, &base, &p1)?
            .intersection(&changed(repo, &base, &p2)?)
            .cloned()
            .collect();
        let mut any = false;
        for path in both {
            let (b, o, th) = (
                show(repo, &base, &path),
                show(repo, &p1, &path),
                show(repo, &p2, &path),
            );
            let conflicted = match (&b, &o, &th) {
                (Some(b), Some(o), Some(th)) => {
                    matches!(merge3(b, o, th), Merge3::Conflict(_))
                }
                (_, o, th) => o != th,
            };
            if !conflicted {
                continue;
            }
            any = true;
            t.conflicts += 1;
            let human = show(repo, &m, &path);
            let verdict = match resolve_file(&path, b.as_deref(), o.as_deref(), th.as_deref()) {
                Ok((got, rules)) => {
                    for r in &rules {
                        *t.rules.entry(format!("{r:?}")).or_default() += 1;
                    }
                    if rules.is_empty() {
                        *t.rules.entry(format!("{:?}", Rule::Identical)).or_default() += 1;
                    }
                    if got == human {
                        t.correct_exact += 1;
                        "correct".to_owned()
                    } else if got.as_deref().map(ws_norm) == human.as_deref().map(ws_norm) {
                        t.correct_whitespace += 1;
                        "correct-whitespace".to_owned()
                    } else {
                        t.wrong += 1;
                        "wrong".to_owned()
                    }
                }
                Err(why) => {
                    t.escalated += 1;
                    *t.escalation_reasons.entry(why.clone()).or_default() += 1;
                    format!("escalated: {why}")
                }
            };
            if samples.len() < keep && verdict.starts_with("wrong") {
                samples.push(Sample {
                    repo: name.clone(),
                    merge: m.clone(),
                    path,
                    verdict,
                });
            }
        }
        if any {
            t.merges_with_conflicts += 1;
        }
    }
    Ok(t)
}

fn main() -> Result<()> {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let mut repos = Vec::new();
    while let Some(r) = take(&mut args, "--repo") {
        repos.push(r);
    }
    let max_merges: usize = take(&mut args, "--max-merges").map_or(Ok(2000), |s| s.parse())?;
    let keep: usize = take(&mut args, "--samples").map_or(Ok(20), |s| s.parse())?;
    let json_out = take(&mut args, "--json");
    let md_out = take(&mut args, "--markdown");
    if repos.is_empty() || !args.is_empty() {
        bail!("usage: conflict_corpus --repo <dir> [...] (see the module docs)");
    }
    let mut total = Tally::default();
    let mut per_repo = BTreeMap::new();
    let mut samples = Vec::new();
    for r in &repos {
        let p = Path::new(r);
        let head = String::from_utf8_lossy(&git(p, &["rev-parse", "HEAD"])?)
            .trim()
            .to_owned();
        let t = scan(p, max_merges, &mut samples, keep)?;
        eprintln!(
            "{r} @ {head}: {} merges, {} conflicted files: {} correct, {} wrong, {} escalated",
            t.merges_scanned,
            t.conflicts,
            t.correct(),
            t.wrong,
            t.escalated
        );
        total.add(&t);
        per_repo.insert(format!("{r} @ {head}"), t);
    }
    let pct = |n: usize| 100.0 * n as f64 / total.conflicts.max(1) as f64;
    let resolved = total.correct() + total.wrong;
    let out = serde_json::json!({
        "command": std::env::args().collect::<Vec<_>>().join(" "),
        "total": &total,
        "correct_rate": pct(total.correct()) / 100.0,
        "precision": total.correct() as f64 / resolved.max(1) as f64,
        "per_repo": per_repo,
        "wrong_samples": samples,
    });
    let text = serde_json::to_string_pretty(&out)?;
    println!("{text}");
    if let Some(f) = json_out {
        std::fs::write(&f, &text)?;
    }
    if let Some(f) = md_out {
        let mut md = String::new();
        writeln!(
            md,
            "| Repository | Merges | Conflicted files | Correct | Wrong | Escalated |"
        )?;
        writeln!(md, "| --- | ---: | ---: | ---: | ---: | ---: |")?;
        for (r, t) in &per_repo {
            writeln!(
                md,
                "| {r} | {} | {} | {} | {} | {} |",
                t.merges_scanned,
                t.conflicts,
                t.correct(),
                t.wrong,
                t.escalated
            )?;
        }
        writeln!(
            md,
            "| **Total** | {} | {} | {} ({:.1}%) | {} ({:.1}%) | {} ({:.1}%) |",
            total.merges_scanned,
            total.conflicts,
            total.correct(),
            pct(total.correct()),
            total.wrong,
            pct(total.wrong),
            total.escalated,
            pct(total.escalated)
        )?;
        writeln!(
            md,
            "\nPrecision (correct among resolved): {:.1}%.",
            100.0 * total.correct() as f64 / resolved.max(1) as f64
        )?;
        std::fs::write(&f, md)?;
    }
    Ok(())
}
