//! Catch incompatible changes that merge cleanly.
//!
//! Two changes can each pass CI and merge without a textual conflict, yet break the build
//! together (one changes an API, the other adds a caller of the old one). [`integration_check`]
//! runs each change alone and then the combination, built by rebasing the changes onto each
//! other on the server, and reports the crates that failed and the changes that contributed.
//!
//! Checks only build what a change can affect: [`CrateGraph`] maps changed paths to the
//! owning Cargo package and adds every workspace package that depends on it, transitively.
//! A changed path that no package owns (the root manifest, the lock file, toolchain files,
//! build configuration) makes the impact uncertain and falls back to the whole workspace.

use crate::ci::{CheckConfig, Outcome, run_check};
use crate::ops::Repo;
use scion_core::{ObjectId, Result, ScionError};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::Duration;

/// Workspace packages and their path dependencies.
#[derive(Clone, Debug, Default)]
pub struct CrateGraph {
    /// Package name -> directory relative to the workspace root (`""` for a root package).
    pub dirs: BTreeMap<String, String>,
    /// Package name -> workspace packages it depends on (any dependency kind).
    pub deps: BTreeMap<String, BTreeSet<String>>,
}

#[derive(Deserialize)]
struct Meta {
    packages: Vec<Pkg>,
    workspace_root: String,
}

#[derive(Deserialize)]
struct Pkg {
    name: String,
    manifest_path: String,
    dependencies: Vec<Dep>,
}

#[derive(Deserialize)]
struct Dep {
    name: String,
    #[serde(default)]
    path: Option<String>,
}

/// What a set of changed paths affects.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Affected {
    /// Packages to build and test.
    pub crates: BTreeSet<String>,
    /// Package -> changed paths it owns (the packages changed directly).
    pub direct: BTreeMap<String, Vec<String>>,
    /// Why the whole workspace must be checked, when the impact is uncertain.
    pub fallback: Option<String>,
}

impl Affected {
    /// Cargo arguments selecting the affected packages, e.g. `["test", "--offline", "-p",
    /// "a"]`; `--workspace` on fallback.
    pub fn cargo_args(&self, sub: &str) -> Vec<String> {
        let mut v = vec![sub.to_owned(), "--offline".to_owned()];
        if self.fallback.is_some() {
            v.push("--workspace".into());
        } else {
            for c in &self.crates {
                v.push("-p".into());
                v.push(c.clone());
            }
        }
        v
    }
}

fn under(path: &str, dir: &str) -> bool {
    dir.is_empty()
        || path == dir
        || (path.len() > dir.len() && path.starts_with(dir) && path.as_bytes()[dir.len()] == b'/')
}

impl CrateGraph {
    /// Read `cargo metadata` of the workspace at `root`.
    pub async fn load(root: &Path) -> std::result::Result<Self, String> {
        let out = tokio::process::Command::new("cargo")
            .args([
                "metadata",
                "--format-version",
                "1",
                "--no-deps",
                "--offline",
            ])
            .current_dir(root)
            .output()
            .await
            .map_err(|e| format!("run cargo metadata: {e}"))?;
        if !out.status.success() {
            return Err(format!(
                "cargo metadata failed: {}",
                String::from_utf8_lossy(&out.stderr)
            ));
        }
        let m: Meta = serde_json::from_slice(&out.stdout)
            .map_err(|e| format!("parse cargo metadata: {e}"))?;
        let ws = Path::new(&m.workspace_root);
        let mut g = CrateGraph::default();
        for p in &m.packages {
            let dir = Path::new(&p.manifest_path)
                .parent()
                .and_then(|d| d.strip_prefix(ws).ok())
                .map(|d| d.to_string_lossy().into_owned())
                .unwrap_or_default();
            g.dirs.insert(p.name.clone(), dir);
        }
        for p in &m.packages {
            let deps = p
                .dependencies
                .iter()
                .filter(|d| d.path.is_some() && g.dirs.contains_key(&d.name))
                .map(|d| d.name.clone())
                .collect();
            g.deps.insert(p.name.clone(), deps);
        }
        Ok(g)
    }

    /// The package owning `path` (longest directory match).
    pub fn owner(&self, path: &str) -> Option<&str> {
        self.dirs
            .iter()
            .filter(|(_, d)| under(path, d))
            .max_by_key(|(_, d)| d.len())
            .map(|(n, _)| n.as_str())
    }

    /// `c` and every package it depends on, transitively.
    pub fn deps_closure(&self, c: &str) -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        let mut stack = vec![c.to_owned()];
        while let Some(x) = stack.pop() {
            if out.insert(x.clone()) {
                stack.extend(self.deps.get(&x).into_iter().flatten().cloned());
            }
        }
        out
    }

    /// Packages affected by `changed` paths.
    pub fn affected(&self, changed: &[String]) -> Affected {
        let mut a = Affected::default();
        for p in changed {
            match self.owner(p) {
                // A root package owns everything; treat root-level files as uncertain anyway.
                Some(c) if !self.dirs[c].is_empty() => {
                    a.direct.entry(c.to_owned()).or_default().push(p.clone());
                }
                _ => {
                    a.fallback.get_or_insert_with(|| {
                        format!("{p} is not inside a workspace package; checking everything")
                    });
                }
            }
        }
        // Reverse dependencies, transitively.
        let mut frontier: Vec<String> = a.direct.keys().cloned().collect();
        while let Some(c) = frontier.pop() {
            if a.crates.insert(c.clone()) {
                for (n, d) in &self.deps {
                    if d.contains(&c) {
                        frontier.push(n.clone());
                    }
                }
            }
        }
        if a.fallback.is_some() {
            a.crates = self.dirs.keys().cloned().collect();
        }
        a
    }

    /// Packages holding the primary location (`--> path:line:col` right after an `error`
    /// header) of each compiler error; notes such as "function defined here" are ignored.
    pub fn failing_crates(&self, log: &str) -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        let mut want = false;
        for l in log.lines() {
            if l.starts_with("error") {
                want = true;
            } else if let Some(loc) = l.trim_start().strip_prefix("--> ") {
                if want && let Some(c) = loc.split(':').next().and_then(|p| self.owner(p.trim())) {
                    out.insert(c.to_owned());
                }
                want = false;
            }
        }
        out
    }
}

/// Outcome of building one revision.
#[derive(Clone, Debug)]
pub struct BuildRun {
    /// Revision built.
    pub revision: ObjectId,
    /// What was selected.
    pub affected: Affected,
    /// How it ended.
    pub outcome: Outcome,
    /// Tail of the build log.
    pub log: String,
}

/// The answer of [`integration_check`].
#[derive(Clone, Debug)]
pub struct IntegrationReport {
    /// Each change on its own, in input order: `(label, run)`.
    pub alone: Vec<(String, BuildRun)>,
    /// The combination of every change (stacked on the base in input order).
    pub combined: BuildRun,
    /// Packages whose build failed in the combination.
    pub impacted: BTreeSet<String>,
    /// Labels of the changes that touched an impacted package or one of its dependencies.
    pub contributing: Vec<String>,
}

impl IntegrationReport {
    /// Whether every change passed alone but the combination failed.
    pub fn is_semantic_conflict(&self) -> bool {
        self.alone.iter().all(|(_, r)| r.outcome == Outcome::Passed)
            && self.combined.outcome != Outcome::Passed
    }
}

async fn changed_paths(repo: &Repo, base: &ObjectId, rev: &ObjectId) -> Result<Vec<String>> {
    Ok(repo
        .diff(base, rev)
        .await?
        .into_iter()
        .map(|d| String::from_utf8_lossy(&d.path).into_owned())
        .collect())
}

fn bad(msg: String) -> ScionError {
    ScionError::unavailable("integration_check", msg)
}

/// Check out `rev` into a scratch directory and run `cargo <sub>` over the packages affected
/// by `changed`.
pub async fn build(
    repo: &Repo,
    rev: &ObjectId,
    changed: &[String],
    sub: &str,
    timeout: Duration,
) -> Result<BuildRun> {
    let scratch = tempfile::tempdir().map_err(|e| bad(format!("scratch dir: {e}")))?;
    let root = scratch.path().join("wc");
    scion_wc::WorkingCopy::checkout(
        repo.client.clone(),
        &root,
        &rev.to_text(),
        Vec::new(),
        scion_wc::WcOptions::default(),
    )
    .await?;
    let graph = CrateGraph::load(&root).await.map_err(bad)?;
    let affected = graph.affected(changed);
    let mut cmd = vec!["cargo".to_owned()];
    cmd.extend(affected.cargo_args(sub));
    let mut cfg = CheckConfig {
        name: sub.into(),
        command: cmd,
        timeout_ms: timeout.as_millis() as u64,
        env: BTreeMap::new(),
    };
    cfg.env.insert(
        "CARGO_TARGET_DIR".into(),
        scratch.path().join("target").to_string_lossy().into_owned(),
    );
    let out = run_check(&cfg, &root).await;
    Ok(BuildRun {
        revision: *rev,
        affected,
        outcome: out.outcome,
        log: out.log,
    })
}

/// Build each change alone, then all of them stacked onto `base` (each rebased on the server
/// onto the previous result), and attribute a combined failure.
///
/// `changes` are `(label, changeset)`; each must be a descendant of `base`.
pub async fn integration_check(
    repo: &Repo,
    base: &ObjectId,
    changes: &[(String, ObjectId)],
    sub: &str,
    timeout: Duration,
) -> Result<IntegrationReport> {
    let mut alone = Vec::new();
    let mut touched: Vec<(String, Vec<String>)> = Vec::new();
    let mut all_changed = Vec::new();
    for (label, cs) in changes {
        let changed = changed_paths(repo, base, cs).await?;
        alone.push((
            label.clone(),
            build(repo, cs, &changed, sub, timeout).await?,
        ));
        all_changed.extend(changed.iter().cloned());
        touched.push((label.clone(), changed));
    }
    let mut onto = *base;
    for (_, cs) in changes {
        onto = repo.rebase(cs, &onto).await?;
    }
    let combined = build(repo, &onto, &all_changed, sub, timeout).await?;
    let mut impacted = BTreeSet::new();
    let mut contributing = Vec::new();
    if combined.outcome != Outcome::Passed {
        let scratch = tempfile::tempdir().map_err(|e| bad(format!("scratch dir: {e}")))?;
        let root = scratch.path().join("wc");
        scion_wc::WorkingCopy::checkout(
            repo.client.clone(),
            &root,
            &onto.to_text(),
            Vec::new(),
            scion_wc::WcOptions::default(),
        )
        .await?;
        let graph = CrateGraph::load(&root).await.map_err(bad)?;
        impacted = graph.failing_crates(&combined.log);
        if impacted.is_empty() {
            impacted = combined.affected.crates.clone();
        }
        let closure: BTreeSet<String> = impacted
            .iter()
            .flat_map(|c| graph.deps_closure(c))
            .collect();
        for (label, paths) in &touched {
            let hit = paths.iter().any(|p| match graph.owner(p) {
                Some(c) => closure.contains(c),
                None => true,
            });
            if hit {
                contributing.push(label.clone());
            }
        }
    }
    Ok(IntegrationReport {
        alone,
        combined,
        impacted,
        contributing,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn graph() -> CrateGraph {
        let mut g = CrateGraph::default();
        for (n, d) in [
            ("core", "crates/core"),
            ("app", "crates/app"),
            ("cli", "crates/cli"),
            ("x", "x"),
        ] {
            g.dirs.insert(n.into(), d.into());
        }
        g.deps.insert("core".into(), BTreeSet::new());
        g.deps.insert("app".into(), ["core".to_owned()].into());
        g.deps.insert("cli".into(), ["app".to_owned()].into());
        g.deps.insert("x".into(), BTreeSet::new());
        g
    }

    #[test]
    fn reverse_dependencies_are_affected() {
        let g = graph();
        let a = g.affected(&["crates/core/src/lib.rs".into()]);
        assert_eq!(
            a.crates,
            ["app", "cli", "core"]
                .iter()
                .map(|s| s.to_string())
                .collect()
        );
        assert_eq!(
            a.cargo_args("test")[2..],
            ["-p", "app", "-p", "cli", "-p", "core"]
        );
        let a = g.affected(&["x/src/main.rs".into()]);
        assert_eq!(a.crates.len(), 1);
        assert_eq!(g.owner("crates/corex/a"), None);
    }

    #[test]
    fn uncertain_paths_fall_back_to_the_workspace() {
        let g = graph();
        let a = g.affected(&["Cargo.lock".into(), "x/a.rs".into()]);
        assert!(a.fallback.is_some());
        assert_eq!(a.crates.len(), 4);
        assert_eq!(a.cargo_args("test"), ["test", "--offline", "--workspace"]);
    }

    #[test]
    fn compiler_locations_map_to_crates() {
        let g = graph();
        let log = "error[E0061]: this function takes 2 arguments\n  --> crates/cli/src/main.rs:3:5\n\
                   note: function defined here\n  --> crates/core/src/lib.rs:1:8\n";
        assert_eq!(g.failing_crates(log), ["cli".to_owned()].into());
    }
}
