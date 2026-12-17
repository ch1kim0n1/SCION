//! Isolated sparse workspaces for agent attempts.
//!
//! Every attempt is bound to an [`AttemptSpec`]: a base revision, a sparse scope, a service
//! identity and a [`Budget`]. A [`WorkerProvider`] turns it into a private directory, runs the
//! [`Agent`] there and returns an [`AttemptReport`]; [`LocalProvider`] is the provider for one
//! machine. Isolation holds on three levels:
//!
//! - **Files.** Each attempt gets its own fresh checkout directory; no two attempts share a
//!   working file, and nothing outside the attempt directory is read back.
//! - **Scope.** After the agent stops, every changed path must lie inside the attempt's sparse
//!   scope. A change outside it rejects the attempt; nothing is submitted.
//! - **Authority.** The checkout and the commit use the attempt's service identity, so the
//!   server's path policy refuses writes the identity may not make.
//!
//! Cancellation and timeouts stop the agent (dropping its future kills its processes). In
//! every case the provider first preserves what matters: in-scope work is committed as a
//! revision (never landed), and the report plus the changed files are written to the
//! diagnostics directory. Only then is the attempt directory removed.

use futures::future::BoxFuture;
use scion_object::RepoPath;
use scion_proto::ScionClient;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

/// Resource limits of one attempt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Budget {
    /// Wall-clock limit for the agent.
    pub timeout_ms: u64,
    /// Most changed files the attempt may submit.
    pub max_changed_files: usize,
    /// Most bytes of changed content the attempt may submit.
    pub max_changed_bytes: u64,
}

impl Default for Budget {
    fn default() -> Self {
        Budget {
            timeout_ms: 10 * 60 * 1000,
            max_changed_files: 1000,
            max_changed_bytes: 64 * 1024 * 1024,
        }
    }
}

/// What one attempt may do.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptSpec {
    /// Task id.
    pub task: String,
    /// Attempt number (the coordinator's lease attempt).
    pub attempt: u32,
    /// Base revision (changeset id text or ref).
    pub base: String,
    /// Sparse scope: repository paths the attempt may see and change.
    pub scope: Vec<String>,
    /// Service principal the attempt acts as.
    pub identity: String,
    /// Limits.
    pub budget: Budget,
    /// Commit message for the submission.
    pub message: String,
}

/// How an attempt ended.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum AttemptOutcome {
    /// The agent finished and its in-scope work was committed.
    Submitted {
        /// The submitted changeset.
        changeset: String,
    },
    /// The agent finished without changing anything.
    NoChanges,
    /// The work violated the scope or budget; nothing was submitted.
    Rejected {
        /// Why.
        reason: String,
    },
    /// The agent ran past its budget and was stopped.
    TimedOut,
    /// The attempt was cancelled.
    Cancelled,
    /// The agent or the workspace failed.
    Failed {
        /// Why.
        reason: String,
    },
}

/// The result of one attempt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptReport {
    /// The spec.
    pub spec: AttemptSpec,
    /// Outcome.
    pub outcome: AttemptOutcome,
    /// Changed repository paths found in the workspace.
    pub changed: Vec<String>,
    /// Changed paths outside the scope.
    pub out_of_scope: Vec<String>,
    /// In-scope work committed when the agent was stopped early (never landed).
    pub preserved: Option<String>,
    /// Where diagnostics were written.
    pub diagnostics: PathBuf,
    /// Agent wall-clock time.
    pub duration_ms: u64,
    /// Agent message (its error, when it failed).
    pub agent_log: String,
}

/// An agent editing files in a workspace.
pub trait Agent: Send + Sync {
    /// Do the work in `dir`. The future may be dropped at any point (cancellation, timeout).
    fn run<'a>(
        &'a self,
        dir: &'a Path,
        spec: &'a AttemptSpec,
    ) -> BoxFuture<'a, Result<String, String>>;
}

/// An agent that runs a program in the workspace (`SCION_TASK`, `SCION_ATTEMPT` and
/// `SCION_SCOPE` are set; the process is killed if the attempt stops early).
pub struct CommandAgent {
    /// Program and arguments.
    pub argv: Vec<String>,
}

impl Agent for CommandAgent {
    fn run<'a>(
        &'a self,
        dir: &'a Path,
        spec: &'a AttemptSpec,
    ) -> BoxFuture<'a, Result<String, String>> {
        Box::pin(async move {
            let (prog, args) = self.argv.split_first().ok_or("empty command")?;
            let out = tokio::process::Command::new(prog)
                .args(args)
                .current_dir(dir)
                .env("SCION_TASK", &spec.task)
                .env("SCION_ATTEMPT", spec.attempt.to_string())
                .env("SCION_SCOPE", spec.scope.join(":"))
                .kill_on_drop(true)
                .output()
                .await
                .map_err(|e| format!("spawn {prog}: {e}"))?;
            let log = format!(
                "{}{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            if out.status.success() {
                Ok(log)
            } else {
                Err(format!("exit {:?}: {log}", out.status.code()))
            }
        })
    }
}

/// Runs attempts somewhere: a local directory, a container, a remote machine.
pub trait WorkerProvider: Send + Sync {
    /// Run `spec` with `agent` until it finishes, times out or `cancel` fires.
    fn run_attempt(
        &self,
        spec: AttemptSpec,
        agent: Arc<dyn Agent>,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, AttemptReport>;
}

/// A connection factory: the client for a service identity.
pub type Connect =
    Arc<dyn Fn(&str) -> BoxFuture<'static, Result<ScionClient, String>> + Send + Sync>;

/// Runs attempts in private directories on this machine.
pub struct LocalProvider {
    /// Parent of the attempt directories.
    pub scratch: PathBuf,
    /// Parent of the retained diagnostics.
    pub diagnostics: PathBuf,
    /// Clients per identity.
    pub connect: Connect,
}

fn in_scope(scope: &[String], path: &str) -> bool {
    let p: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    scope.iter().any(|s| {
        let s: Vec<&str> = s.split('/').filter(|x| !x.is_empty()).collect();
        p.len() >= s.len() && p[..s.len()] == s[..]
    })
}

/// Regular files and symlinks under `root` (excluding `.scion`), as repository paths.
fn files_on_disk(root: &Path) -> Vec<String> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(d) = stack.pop() {
        let Ok(rd) = std::fs::read_dir(&d) else {
            continue;
        };
        for e in rd.flatten() {
            let p = e.path();
            if p.file_name().is_some_and(|n| n == ".scion") && d == root {
                continue;
            }
            match e.file_type() {
                Ok(t) if t.is_dir() => stack.push(p),
                Ok(_) => {
                    if let Ok(rel) = p.strip_prefix(root) {
                        out.push(rel.to_string_lossy().replace('\\', "/"));
                    }
                }
                Err(_) => {}
            }
        }
    }
    out.sort();
    out
}

impl LocalProvider {
    async fn attempt(
        &self,
        spec: &AttemptSpec,
        agent: Arc<dyn Agent>,
        cancel: CancellationToken,
        dir: &Path,
        diag: &Path,
    ) -> AttemptReport {
        let mut report = AttemptReport {
            spec: spec.clone(),
            outcome: AttemptOutcome::Failed {
                reason: "not started".into(),
            },
            changed: Vec::new(),
            out_of_scope: Vec::new(),
            preserved: None,
            diagnostics: diag.to_path_buf(),
            duration_ms: 0,
            agent_log: String::new(),
        };
        let client = match (self.connect)(&spec.identity).await {
            Ok(c) => c,
            Err(e) => {
                report.outcome = AttemptOutcome::Failed { reason: e };
                return report;
            }
        };
        let scope: Result<Vec<RepoPath>, _> = spec
            .scope
            .iter()
            .map(|s| RepoPath::parse(s.as_bytes()))
            .collect();
        let scope = match scope {
            Ok(s) if !s.is_empty() => s,
            _ => {
                report.outcome = AttemptOutcome::Failed {
                    reason: "scope must name at least one valid path".into(),
                };
                return report;
            }
        };
        let mut wc = match scion_wc::WorkingCopy::checkout(
            client.clone(),
            dir,
            &spec.base,
            scope,
            scion_wc::WcOptions::default(),
        )
        .await
        {
            Ok(w) => w,
            Err(e) => {
                report.outcome = AttemptOutcome::Failed {
                    reason: format!("checkout {}: {e}", spec.base),
                };
                return report;
            }
        };
        let before: std::collections::BTreeSet<String> = files_on_disk(dir).into_iter().collect();
        let started = Instant::now();
        let timeout = Duration::from_millis(spec.budget.timeout_ms.max(1));
        let stopped = tokio::select! {
            r = agent.run(dir, spec) => match r {
                Ok(log) => { report.agent_log = log; None }
                Err(e) => { report.agent_log = e.clone(); Some(AttemptOutcome::Failed { reason: e }) }
            },
            _ = tokio::time::sleep(timeout) => Some(AttemptOutcome::TimedOut),
            _ = cancel.cancelled() => Some(AttemptOutcome::Cancelled),
        };
        report.duration_ms = started.elapsed().as_millis() as u64;

        // What changed: the working copy's view plus any file the agent created anywhere in
        // the directory (status only looks inside the sparse scope).
        let status = match wc.status().await {
            Ok(s) => s,
            Err(e) => {
                report.outcome = AttemptOutcome::Failed {
                    reason: format!("status: {e}"),
                };
                return report;
            }
        };
        let mut changed: Vec<String> = status
            .modified
            .iter()
            .chain(&status.added)
            .chain(&status.deleted)
            .chain(&status.mode_changed)
            .map(|p| String::from_utf8_lossy(p.as_bytes()).into_owned())
            .collect();
        for f in files_on_disk(dir) {
            if !before.contains(&f) && !changed.contains(&f) {
                changed.push(f);
            }
        }
        changed.sort();
        changed.dedup();
        report.out_of_scope = changed
            .iter()
            .filter(|p| !in_scope(&spec.scope, p))
            .cloned()
            .collect();
        report.changed = changed;
        let bytes: u64 = report
            .changed
            .iter()
            .filter_map(|p| std::fs::metadata(dir.join(p)).ok())
            .map(|m| m.len())
            .sum();
        let violation = if !report.out_of_scope.is_empty() {
            Some(format!(
                "changed paths outside the scope {:?}: {:?}",
                spec.scope, report.out_of_scope
            ))
        } else if report.changed.len() > spec.budget.max_changed_files {
            Some(format!(
                "{} changed files exceed the budget of {}",
                report.changed.len(),
                spec.budget.max_changed_files
            ))
        } else if bytes > spec.budget.max_changed_bytes {
            Some(format!(
                "{bytes} changed bytes exceed the budget of {}",
                spec.budget.max_changed_bytes
            ))
        } else {
            None
        };
        // Keep a copy of the changed files whatever happens next.
        for p in &report.changed {
            let src = dir.join(p);
            let dst = diag.join("files").join(p);
            if let Some(parent) = dst.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            let _ = std::fs::copy(&src, &dst);
        }
        if let Some(reason) = violation {
            report.outcome = AttemptOutcome::Rejected { reason };
            return report;
        }
        let commit = if report.changed.is_empty() {
            None
        } else {
            let msg = match &stopped {
                None => spec.message.clone(),
                Some(_) => format!(
                    "WIP {} attempt {} (stopped early)\n\n{}",
                    spec.task, spec.attempt, spec.message
                ),
            };
            let author = format!("{} <{}@agents.scion.invalid>", spec.identity, spec.identity);
            Some(wc.commit(msg.as_bytes(), author.as_bytes(), None).await)
        };
        report.outcome = match (stopped, commit) {
            (None, None) => AttemptOutcome::NoChanges,
            (None, Some(Ok(cs))) => AttemptOutcome::Submitted {
                changeset: cs.to_text(),
            },
            (Some(o), Some(Ok(cs))) => {
                report.preserved = Some(cs.to_text());
                o
            }
            (Some(o), None) => o,
            (_, Some(Err(e))) => AttemptOutcome::Rejected {
                reason: format!("submission refused: {e}"),
            },
        };
        report
    }
}

impl WorkerProvider for LocalProvider {
    fn run_attempt(
        &self,
        spec: AttemptSpec,
        agent: Arc<dyn Agent>,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, AttemptReport> {
        Box::pin(async move {
            let name = format!(
                "{}-{}-{:016x}",
                spec.task.replace(['/', '\\'], "_"),
                spec.attempt,
                rand::random::<u64>()
            );
            let dir = self.scratch.join(&name);
            let diag = self.diagnostics.join(&name);
            let _ = std::fs::create_dir_all(&diag);
            let report = self.attempt(&spec, agent, cancel, &dir, &diag).await;
            if let Ok(json) = serde_json::to_vec_pretty(&report) {
                let _ = std::fs::write(diag.join("report.json"), json);
            }
            // Diagnostics and submissions are safe; remove the temporary checkout.
            let _ = std::fs::remove_dir_all(&dir);
            report
        })
    }
}
