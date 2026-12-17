//! CI against immutable revisions.
//!
//! A check is identified by `(repository, revision, check name, configuration hash)`: a
//! revision is an immutable changeset id, so a result recorded for that key never changes.
//! [`CiStore`] persists scheduling, leases and results in a [`Journal`]:
//!
//! - [`CiStore::schedule`] is idempotent per event id and per key, so replayed webhook or land
//!   events never create a second job.
//! - A worker leases a job with [`CiStore::next_job`]; a lease that expires (a crashed worker)
//!   makes the job available again with a larger token, and only the current lease may record
//!   the result. The first recorded result is final: one logical result per key.
//! - [`CiStore::deployable`] says whether a revision passed every required check under the
//!   *current* configuration: a missing, running, failed, timed-out or stale (recorded under
//!   another configuration) check blocks it.
//!
//! [`run_check`] runs one check's command in a directory with a timeout, killing it on expiry,
//! and keeps the tail of its combined output. [`CiWorker`] glues the pieces together with a
//! [`Materializer`] that produces a directory for a revision; [`ScionCheckout`] materializes
//! from a Scion server through a working copy.

use crate::AgentError;
use crate::journal::Journal;
use parking_lot::Mutex;
use scion_core::Clock;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant, UNIX_EPOCH};
use tokio::io::AsyncReadExt;

/// Bytes of combined output kept per result (the tail).
pub const LOG_LIMIT: usize = 64 * 1024;

/// How to run one check.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckConfig {
    /// Check name, e.g. `test`.
    pub name: String,
    /// Program and arguments, run in the revision's directory.
    pub command: Vec<String>,
    /// Wall-clock limit in milliseconds.
    pub timeout_ms: u64,
    /// Extra environment.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

impl CheckConfig {
    /// A check running `command` with `timeout`.
    pub fn new(name: &str, command: &[&str], timeout: Duration) -> Self {
        CheckConfig {
            name: name.into(),
            command: command.iter().map(|s| (*s).to_owned()).collect(),
            timeout_ms: timeout.as_millis() as u64,
            env: BTreeMap::new(),
        }
    }

    /// Stable hash of the configuration (BLAKE3 over its canonical JSON, first 16 hex).
    pub fn hash(&self) -> String {
        let json = serde_json::to_vec(self).unwrap_or_default();
        blake3::hash(&json).to_hex()[..16].to_owned()
    }
}

/// Why a check was scheduled.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Trigger {
    /// A candidate revision proposed for landing.
    Candidate,
    /// A change that landed on a protected ref.
    Landed,
}

/// Identity of one logical check result.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct CheckKey {
    /// Repository.
    pub repo: String,
    /// Immutable revision (changeset id text).
    pub revision: String,
    /// Check name.
    pub check: String,
    /// [`CheckConfig::hash`].
    pub config_hash: String,
}

/// How a check ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// Exit status 0.
    Passed,
    /// Non-zero exit status or killed by a signal.
    Failed,
    /// Killed at the timeout.
    TimedOut,
    /// Could not run (spawn or materialization failure).
    Error,
}

/// A recorded result.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckResult {
    /// What ran.
    pub key: CheckKey,
    /// How it ended.
    pub outcome: Outcome,
    /// Exit status when the process exited normally.
    pub exit_code: Option<i32>,
    /// Wall-clock duration.
    pub duration_ms: u64,
    /// Tail of combined stdout and stderr (at most [`LOG_LIMIT`] bytes).
    pub log: String,
    /// Worker that ran it.
    pub worker: String,
    /// Lease token of the run.
    pub token: u64,
}

/// A leased job.
#[derive(Clone, Debug)]
pub struct Job {
    /// The key.
    pub key: CheckKey,
    /// The configuration to run.
    pub config: CheckConfig,
    /// Lease token to present to [`CiStore::finish`].
    pub token: u64,
}

/// Why a revision is not deployable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Blocker {
    /// The check never ran for this revision under the current configuration.
    Missing,
    /// Scheduled or running.
    Running,
    /// Finished without passing.
    NotPassed(Outcome),
    /// Only results under other configurations exist.
    Stale {
        /// Hashes that have results.
        recorded: Vec<String>,
    },
}

/// The answer of [`CiStore::deployable`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Verdict {
    /// Whether every required check passed for the revision under its current configuration.
    pub deployable: bool,
    /// `(check name, blocker)` for each check that did not.
    pub blockers: Vec<(String, Blocker)>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "ev", rename_all = "snake_case")]
enum Event {
    Scheduled {
        event_id: String,
        trigger: Trigger,
        jobs: Vec<(CheckKey, CheckConfig)>,
    },
    Started {
        key: CheckKey,
        worker: String,
        token: u64,
        expires_ms: u64,
    },
    Finished {
        result: CheckResult,
    },
}

#[derive(Clone, Debug)]
struct JobState {
    config: CheckConfig,
    lease: Option<(u64, u64)>,
    result: Option<CheckResult>,
}

struct Inner {
    journal: Journal,
    events: BTreeSet<String>,
    jobs: BTreeMap<CheckKey, JobState>,
    order: Vec<CheckKey>,
    next_token: u64,
}

impl Inner {
    fn apply(&mut self, ev: Event) {
        match ev {
            Event::Scheduled { event_id, jobs, .. } => {
                self.events.insert(event_id);
                for (k, config) in jobs {
                    if !self.jobs.contains_key(&k) {
                        self.order.push(k.clone());
                        self.jobs.insert(
                            k,
                            JobState {
                                config,
                                lease: None,
                                result: None,
                            },
                        );
                    }
                }
            }
            Event::Started {
                key,
                token,
                expires_ms,
                ..
            } => {
                self.next_token = self.next_token.max(token + 1);
                if let Some(j) = self.jobs.get_mut(&key) {
                    j.lease = Some((token, expires_ms));
                }
            }
            Event::Finished { result } => {
                if let Some(j) = self.jobs.get_mut(&result.key)
                    && j.result.is_none()
                {
                    j.lease = None;
                    j.result = Some(result);
                }
            }
        }
    }

    fn record(&mut self, ev: Event) -> Result<(), AgentError> {
        self.journal.append(&ev)?;
        self.apply(ev);
        Ok(())
    }
}

/// Durable CI scheduling and results.
pub struct CiStore {
    inner: Mutex<Inner>,
    clock: Arc<dyn Clock>,
}

fn now_ms(c: &dyn Clock) -> u64 {
    c.now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

impl CiStore {
    /// Open (or create) the store journaled at `path`.
    pub fn open(path: &Path, clock: Arc<dyn Clock>) -> Result<Self, AgentError> {
        let (journal, events) = Journal::open::<Event>(path)?;
        let mut inner = Inner {
            journal,
            events: BTreeSet::new(),
            jobs: BTreeMap::new(),
            order: Vec::new(),
            next_token: 1,
        };
        for e in events {
            inner.apply(e);
        }
        Ok(CiStore {
            inner: Mutex::new(inner),
            clock,
        })
    }

    /// Schedule `checks` for `revision`. A repeated `event_id`, or a key that already exists,
    /// schedules nothing new. Returns the keys of the event's checks.
    pub fn schedule(
        &self,
        event_id: &str,
        repo: &str,
        revision: &str,
        trigger: Trigger,
        checks: &[CheckConfig],
    ) -> Result<Vec<CheckKey>, AgentError> {
        let keys: Vec<(CheckKey, CheckConfig)> = checks
            .iter()
            .map(|c| {
                (
                    CheckKey {
                        repo: repo.into(),
                        revision: revision.into(),
                        check: c.name.clone(),
                        config_hash: c.hash(),
                    },
                    c.clone(),
                )
            })
            .collect();
        let out = keys.iter().map(|(k, _)| k.clone()).collect();
        let mut g = self.inner.lock();
        if g.events.contains(event_id) {
            return Ok(out);
        }
        let jobs = keys
            .into_iter()
            .filter(|(k, _)| !g.jobs.contains_key(k))
            .collect();
        g.record(Event::Scheduled {
            event_id: event_id.into(),
            trigger,
            jobs,
        })?;
        Ok(out)
    }

    /// Lease the oldest job without a result and without a live lease.
    pub fn next_job(&self, worker: &str, ttl: Duration) -> Result<Option<Job>, AgentError> {
        let now = now_ms(&*self.clock);
        let mut g = self.inner.lock();
        let pick = g.order.iter().find(|k| {
            g.jobs
                .get(*k)
                .is_some_and(|j| j.result.is_none() && j.lease.is_none_or(|(_, exp)| exp <= now))
        });
        let Some(key) = pick.cloned() else {
            return Ok(None);
        };
        let token = g.next_token;
        let config = g.jobs[&key].config.clone();
        g.record(Event::Started {
            key: key.clone(),
            worker: worker.into(),
            token,
            expires_ms: now + ttl.as_millis() as u64,
        })?;
        Ok(Some(Job { key, config, token }))
    }

    /// Record a job's result. Returns `false` when a result already exists (the first one is
    /// final). A token that is not the job's current lease is rejected.
    pub fn finish(&self, result: CheckResult) -> Result<bool, AgentError> {
        let mut g = self.inner.lock();
        let Some(j) = g.jobs.get(&result.key) else {
            return Err(AgentError::UnknownTask(format!("{:?}", result.key)));
        };
        if j.result.is_some() {
            return Ok(false);
        }
        if j.lease.map(|(t, _)| t) != Some(result.token) {
            return Err(AgentError::StaleLease {
                task: result.key.check.clone(),
                presented: result.token,
                current: j.lease.map(|(t, _)| t),
            });
        }
        g.record(Event::Finished { result })?;
        Ok(true)
    }

    /// The recorded result of `key`.
    pub fn result(&self, key: &CheckKey) -> Option<CheckResult> {
        self.inner
            .lock()
            .jobs
            .get(key)
            .and_then(|j| j.result.clone())
    }

    /// Every result recorded for `revision` of `repo`.
    pub fn results(&self, repo: &str, revision: &str) -> Vec<CheckResult> {
        let g = self.inner.lock();
        g.order
            .iter()
            .filter(|k| k.repo == repo && k.revision == revision)
            .filter_map(|k| g.jobs.get(k).and_then(|j| j.result.clone()))
            .collect()
    }

    /// Jobs known (scheduled, running or finished).
    pub fn job_count(&self) -> usize {
        self.inner.lock().jobs.len()
    }

    /// Whether `revision` passed every check in `required` under its current configuration.
    pub fn deployable(&self, repo: &str, revision: &str, required: &[CheckConfig]) -> Verdict {
        let g = self.inner.lock();
        let mut blockers = Vec::new();
        for c in required {
            let key = CheckKey {
                repo: repo.into(),
                revision: revision.into(),
                check: c.name.clone(),
                config_hash: c.hash(),
            };
            match g.jobs.get(&key) {
                Some(JobState {
                    result: Some(r), ..
                }) if r.outcome == Outcome::Passed => {}
                Some(JobState {
                    result: Some(r), ..
                }) => blockers.push((c.name.clone(), Blocker::NotPassed(r.outcome))),
                Some(_) => blockers.push((c.name.clone(), Blocker::Running)),
                None => {
                    let recorded: Vec<String> = g
                        .jobs
                        .iter()
                        .filter(|(k, j)| {
                            k.repo == repo
                                && k.revision == revision
                                && k.check == c.name
                                && j.result.is_some()
                        })
                        .map(|(k, _)| k.config_hash.clone())
                        .collect();
                    blockers.push((
                        c.name.clone(),
                        if recorded.is_empty() {
                            Blocker::Missing
                        } else {
                            Blocker::Stale { recorded }
                        },
                    ));
                }
            }
        }
        Verdict {
            deployable: blockers.is_empty(),
            blockers,
        }
    }
}

/// What [`run_check`] observed.
#[derive(Clone, Debug)]
pub struct RunOutput {
    /// How it ended.
    pub outcome: Outcome,
    /// Exit status, when it exited.
    pub exit_code: Option<i32>,
    /// Duration.
    pub duration: Duration,
    /// Tail of combined output.
    pub log: String,
}

fn tail(mut v: Vec<u8>) -> String {
    if v.len() > LOG_LIMIT {
        v.drain(..v.len() - LOG_LIMIT);
    }
    String::from_utf8_lossy(&v).into_owned()
}

async fn pump<R: tokio::io::AsyncRead + Unpin>(r: Option<R>, out: Arc<Mutex<Vec<u8>>>) {
    let Some(mut r) = r else { return };
    let mut buf = [0u8; 8192];
    while let Ok(n) = r.read(&mut buf).await {
        if n == 0 {
            break;
        }
        out.lock().extend_from_slice(&buf[..n]);
    }
}

/// Run `cfg.command` in `dir`, killing it after `cfg.timeout_ms`.
pub async fn run_check(cfg: &CheckConfig, dir: &Path) -> RunOutput {
    let started = Instant::now();
    let Some((prog, args)) = cfg.command.split_first() else {
        return RunOutput {
            outcome: Outcome::Error,
            exit_code: None,
            duration: Duration::ZERO,
            log: "empty command".into(),
        };
    };
    let mut cmd = tokio::process::Command::new(prog);
    cmd.args(args)
        .current_dir(dir)
        .envs(&cfg.env)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    // Own process group, so a timeout kills grandchildren (shells, test runners) too.
    #[cfg(unix)]
    cmd.process_group(0);
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            return RunOutput {
                outcome: Outcome::Error,
                exit_code: None,
                duration: started.elapsed(),
                log: format!("spawn {prog}: {e}"),
            };
        }
    };
    let (mut so, mut se) = (child.stdout.take(), child.stderr.take());
    let out = Arc::new(Mutex::new(Vec::new()));
    let (a, b) = (
        tokio::spawn(pump(so.take(), out.clone())),
        tokio::spawn(pump(se.take(), out.clone())),
    );
    let waited =
        tokio::time::timeout(Duration::from_millis(cfg.timeout_ms.max(1)), child.wait()).await;
    let (outcome, exit_code) = match waited {
        Ok(Ok(s)) if s.success() => (Outcome::Passed, s.code()),
        Ok(Ok(s)) => (Outcome::Failed, s.code()),
        Ok(Err(e)) => {
            out.lock()
                .extend_from_slice(format!("\nwait failed: {e}").as_bytes());
            (Outcome::Error, None)
        }
        Err(_) => {
            #[cfg(unix)]
            if let Some(pid) = child.id() {
                let _ = tokio::process::Command::new("kill")
                    .args(["-KILL", &format!("-{pid}")])
                    .status()
                    .await;
            }
            let _ = child.kill().await;
            out.lock().extend_from_slice(
                format!("\nkilled after timeout of {} ms", cfg.timeout_ms).as_bytes(),
            );
            (Outcome::TimedOut, None)
        }
    };
    // Grandchildren may hold the pipes open after a kill: do not wait for them forever.
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        let _ = a.await;
        let _ = b.await;
    })
    .await;
    let log = tail(std::mem::take(&mut *out.lock()));
    RunOutput {
        outcome,
        exit_code,
        duration: started.elapsed(),
        log,
    }
}

/// Produces a directory holding a revision's files.
pub trait Materializer: Send + Sync {
    /// Materialize `revision` of `repo` under `dir` (an empty directory) and return the root
    /// to run checks in.
    fn materialize<'a>(
        &'a self,
        repo: &'a str,
        revision: &'a str,
        dir: &'a Path,
    ) -> futures::future::BoxFuture<'a, Result<PathBuf, String>>;
}

/// Materializes revisions by checking them out from a Scion server.
pub struct ScionCheckout {
    /// Client used for the checkout.
    pub client: scion_proto::ScionClient,
}

impl Materializer for ScionCheckout {
    fn materialize<'a>(
        &'a self,
        _repo: &'a str,
        revision: &'a str,
        dir: &'a Path,
    ) -> futures::future::BoxFuture<'a, Result<PathBuf, String>> {
        Box::pin(async move {
            let root = dir.join("wc");
            scion_wc::WorkingCopy::checkout(
                self.client.clone(),
                &root,
                revision,
                Vec::new(),
                scion_wc::WcOptions::default(),
            )
            .await
            .map_err(|e| format!("checkout {revision}: {e}"))?;
            Ok(root)
        })
    }
}

/// Runs leased CI jobs.
pub struct CiWorker<M: Materializer> {
    /// Worker id.
    pub id: String,
    /// The store.
    pub store: Arc<CiStore>,
    /// Revision materializer.
    pub materializer: M,
    /// Lease duration.
    pub lease: Duration,
}

impl<M: Materializer> CiWorker<M> {
    /// Run one job if any is available; returns its result.
    pub async fn run_once(&self) -> Result<Option<CheckResult>, AgentError> {
        let Some(job) = self.store.next_job(&self.id, self.lease)? else {
            return Ok(None);
        };
        let scratch = tempfile::tempdir().map_err(|e| AgentError::io("ci scratch dir", e))?;
        let out = match self
            .materializer
            .materialize(&job.key.repo, &job.key.revision, scratch.path())
            .await
        {
            Ok(root) => run_check(&job.config, &root).await,
            Err(e) => RunOutput {
                outcome: Outcome::Error,
                exit_code: None,
                duration: Duration::ZERO,
                log: e,
            },
        };
        let result = CheckResult {
            key: job.key.clone(),
            outcome: out.outcome,
            exit_code: out.exit_code,
            duration_ms: out.duration.as_millis() as u64,
            log: out.log,
            worker: self.id.clone(),
            token: job.token,
        };
        self.store.finish(result.clone())?;
        Ok(self.store.result(&job.key))
    }

    /// Run jobs until none is available.
    pub async fn drain(&self) -> Result<Vec<CheckResult>, AgentError> {
        let mut out = Vec::new();
        while let Some(r) = self.run_once().await? {
            out.push(r);
        }
        Ok(out)
    }
}
