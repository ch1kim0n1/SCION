//! Durable task ownership and dependency scheduling.
//!
//! A [`Coordinator`] owns a set of tasks. Each task has prerequisites and a declared [`Scope`]
//! (repository paths and symbols it intends to edit). Workers [`Coordinator::claim`] runnable
//! tasks and receive a [`Lease`] carrying a fencing token; they extend it with
//! [`Coordinator::heartbeat`] and finish with [`Coordinator::complete`] or
//! [`Coordinator::fail`]. A lease that is not extended expires; the task returns to the queue
//! and the next claim gets a new, larger token, so a late result from the earlier owner is
//! rejected with [`AgentError::StaleLease`].
//!
//! Scheduling rules:
//! - A task is ready when every prerequisite has succeeded.
//! - A ready task whose scope overlaps the scope of a running task is deferred: overlapping
//!   edits are serialized, independent ones run together. Every claim records a [`Decision`]
//!   naming the tasks it ran alongside and those it deferred, with the reason.
//! - When a task fails permanently or is cancelled, every task that transitively depends on
//!   it becomes [`TaskStatus::Blocked`].
//! - A submission whose graph has a cycle is rejected with the cycle spelled out.
//!
//! Every state change is first appended to the [`Journal`]; [`Coordinator::open`] replays it,
//! so a restarted coordinator resumes with the same tasks, leases and tokens.

use crate::AgentError;
use crate::journal::Journal;
use parking_lot::Mutex;
use scion_core::Clock;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

/// Repository paths and code symbols a task declares it will edit.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Scope {
    /// Repository paths (files or directories), `/`-separated, no leading slash. An empty
    /// string means the whole repository.
    #[serde(default)]
    pub paths: Vec<String>,
    /// Symbols, e.g. `scion_core::id::ObjectId::parse`.
    #[serde(default)]
    pub symbols: Vec<String>,
}

fn path_parts(p: &str) -> Vec<&str> {
    p.split('/').filter(|s| !s.is_empty()).collect()
}

/// Whether one path is a component-wise prefix of the other (`a/b` covers `a/b/c` but not
/// `a/bc`).
pub fn paths_overlap(a: &str, b: &str) -> bool {
    let (a, b) = (path_parts(a), path_parts(b));
    let n = a.len().min(b.len());
    a[..n] == b[..n]
}

impl Scope {
    /// A scope over `paths`.
    pub fn paths<I: IntoIterator<Item = S>, S: Into<String>>(paths: I) -> Self {
        Scope {
            paths: paths.into_iter().map(Into::into).collect(),
            symbols: Vec::new(),
        }
    }

    /// Add symbols.
    pub fn with_symbols<I: IntoIterator<Item = S>, S: Into<String>>(mut self, s: I) -> Self {
        self.symbols.extend(s.into_iter().map(Into::into));
        self
    }

    /// Why `self` and `other` overlap, or `None` when they are independent.
    pub fn overlap(&self, other: &Scope) -> Option<String> {
        for s in &self.symbols {
            if other.symbols.contains(s) {
                return Some(format!("both edit symbol {s}"));
            }
        }
        for a in &self.paths {
            for b in &other.paths {
                if paths_overlap(a, b) {
                    return Some(format!("paths {a:?} and {b:?} overlap"));
                }
            }
        }
        None
    }

    /// Whether `path` lies inside this scope (an empty path list allows nothing).
    pub fn contains_path(&self, path: &str) -> bool {
        let p = path_parts(path);
        self.paths.iter().any(|s| {
            let s = path_parts(s);
            p.len() >= s.len() && p[..s.len()] == s[..]
        })
    }
}

/// A task to schedule.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskSpec {
    /// Unique id.
    pub id: String,
    /// Human-readable title.
    #[serde(default)]
    pub title: String,
    /// Prerequisite task ids.
    #[serde(default)]
    pub deps: Vec<String>,
    /// What the task will edit.
    #[serde(default)]
    pub scope: Scope,
    /// Attempts before the task fails permanently (minimum 1).
    #[serde(default = "default_attempts")]
    pub max_attempts: u32,
    /// Ids of board decisions this task's plan relies on.
    #[serde(default)]
    pub decisions: Vec<String>,
    /// Opaque instructions for the worker.
    #[serde(default)]
    pub payload: Value,
}

fn default_attempts() -> u32 {
    3
}

impl TaskSpec {
    /// A task with defaults.
    pub fn new(id: impl Into<String>) -> Self {
        TaskSpec {
            id: id.into(),
            title: String::new(),
            deps: Vec::new(),
            scope: Scope::default(),
            max_attempts: default_attempts(),
            decisions: Vec::new(),
            payload: Value::Null,
        }
    }

    /// Set prerequisites.
    pub fn after<I: IntoIterator<Item = S>, S: Into<String>>(mut self, deps: I) -> Self {
        self.deps = deps.into_iter().map(Into::into).collect();
        self
    }

    /// Set the scope.
    pub fn scope(mut self, s: Scope) -> Self {
        self.scope = s;
        self
    }

    /// Set the attempt budget.
    pub fn attempts(mut self, n: u32) -> Self {
        self.max_attempts = n;
        self
    }

    /// Record board decisions the task relies on.
    pub fn relies_on<I: IntoIterator<Item = S>, S: Into<String>>(mut self, ids: I) -> Self {
        self.decisions = ids.into_iter().map(Into::into).collect();
        self
    }

    /// Set the payload.
    pub fn payload(mut self, v: Value) -> Self {
        self.payload = v;
        self
    }
}

/// Lifecycle state of a task.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    /// Waiting for prerequisites, a non-overlapping slot or a worker.
    Pending,
    /// Leased to a worker.
    Running,
    /// Completed.
    Succeeded,
    /// Failed after exhausting its attempts.
    Failed,
    /// A prerequisite failed or was cancelled.
    Blocked,
    /// Cancelled by an operator.
    Cancelled,
}

impl TaskStatus {
    fn as_str(self) -> &'static str {
        match self {
            TaskStatus::Pending => "pending",
            TaskStatus::Running => "running",
            TaskStatus::Succeeded => "succeeded",
            TaskStatus::Failed => "failed",
            TaskStatus::Blocked => "blocked",
            TaskStatus::Cancelled => "cancelled",
        }
    }

    /// Whether the task will not run again.
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            TaskStatus::Succeeded
                | TaskStatus::Failed
                | TaskStatus::Blocked
                | TaskStatus::Cancelled
        )
    }
}

/// Ownership of a running task.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lease {
    /// Worker id.
    pub worker: String,
    /// Fencing token: strictly increasing across every lease the coordinator grants.
    pub token: u64,
    /// Attempt number, from 1.
    pub attempt: u32,
    /// Expiry, milliseconds since the Unix epoch.
    pub expires_ms: u64,
}

/// A task and its state.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Task {
    /// What was submitted.
    pub spec: TaskSpec,
    /// Current state.
    pub status: TaskStatus,
    /// Current lease while running.
    pub lease: Option<Lease>,
    /// Attempts started.
    pub attempts: u32,
    /// Result of the successful attempt.
    pub result: Option<Value>,
    /// Token of the lease that completed the task.
    pub completed_token: Option<u64>,
    /// Last failure message.
    pub error: Option<String>,
    /// The failed or cancelled prerequisite when blocked.
    pub blocked_by: Option<String>,
    /// Times the task was replanned.
    pub generation: u32,
}

/// The answer to a successful claim.
#[derive(Clone, Debug, PartialEq)]
pub struct Claim {
    /// The task.
    pub task: TaskSpec,
    /// The lease to present on heartbeat, complete and fail.
    pub lease: Lease,
}

/// Result of [`Coordinator::complete`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Completion {
    /// This call completed the task.
    Completed,
    /// The same lease already completed it (a retried call after a lost response).
    AlreadyCompleted,
}

/// A recorded scheduling decision.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Decision {
    /// The claimed task.
    pub task: String,
    /// The worker it went to.
    pub worker: String,
    /// Tasks already running when it started (all independent of it).
    pub alongside: Vec<String>,
    /// Ready tasks passed over because they overlap a running task: `(task, reason)`.
    pub deferred: Vec<(String, String)>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "ev", rename_all = "snake_case")]
enum Event {
    Submitted {
        specs: Vec<TaskSpec>,
    },
    Claimed {
        task: String,
        lease: Lease,
        decision: Decision,
    },
    Heartbeat {
        task: String,
        token: u64,
        expires_ms: u64,
    },
    Completed {
        task: String,
        token: u64,
        result: Value,
    },
    Failed {
        task: String,
        token: u64,
        error: String,
        retry: bool,
    },
    Expired {
        task: String,
        token: u64,
    },
    Cancelled {
        task: String,
        reason: String,
    },
    Replanned {
        task: String,
        reason: String,
    },
}

struct Inner {
    journal: Journal,
    tasks: BTreeMap<String, Task>,
    /// Submission order (claim priority).
    order: Vec<String>,
    next_token: u64,
    decisions: Vec<Decision>,
}

/// A durable task coordinator.
pub struct Coordinator {
    inner: Mutex<Inner>,
    clock: Arc<dyn Clock>,
}

fn ms(clock: &dyn Clock) -> u64 {
    clock
        .now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn ttl_ms(d: Duration) -> u64 {
    d.as_millis().max(1) as u64
}

impl Inner {
    fn task(&self, id: &str) -> Result<&Task, AgentError> {
        self.tasks
            .get(id)
            .ok_or_else(|| AgentError::UnknownTask(id.to_owned()))
    }

    /// Validate a lease token for an operation on a running task.
    fn check_lease(&self, id: &str, token: u64) -> Result<&Task, AgentError> {
        let t = self.task(id)?;
        if t.status == TaskStatus::Cancelled {
            return Err(AgentError::Cancelled(id.to_owned()));
        }
        match &t.lease {
            Some(l) if l.token == token && t.status == TaskStatus::Running => Ok(t),
            l => Err(AgentError::StaleLease {
                task: id.to_owned(),
                presented: token,
                current: l.as_ref().map(|l| l.token),
            }),
        }
    }

    fn record(&mut self, ev: Event) -> Result<(), AgentError> {
        self.journal.append(&ev)?;
        self.apply(ev);
        Ok(())
    }

    /// Mark every transitive dependent of `root` that has not finished as blocked.
    fn block_dependents(&mut self, root: &str) {
        let mut frontier = vec![root.to_owned()];
        while let Some(cur) = frontier.pop() {
            let deps: Vec<String> = self
                .order
                .iter()
                .filter(|id| {
                    self.tasks
                        .get(*id)
                        .is_some_and(|t| t.spec.deps.contains(&cur) && !t.status.is_terminal())
                })
                .cloned()
                .collect();
            for d in deps {
                if let Some(t) = self.tasks.get_mut(&d) {
                    t.status = TaskStatus::Blocked;
                    t.blocked_by = Some(root.to_owned());
                    t.lease = None;
                }
                frontier.push(d);
            }
        }
    }

    fn apply(&mut self, ev: Event) {
        match ev {
            Event::Submitted { specs } => {
                for s in specs {
                    let blocked = s.deps.iter().find_map(|d| {
                        self.tasks.get(d).and_then(|t| match t.status {
                            TaskStatus::Failed | TaskStatus::Cancelled => Some(d.clone()),
                            TaskStatus::Blocked => t.blocked_by.clone(),
                            _ => None,
                        })
                    });
                    self.order.push(s.id.clone());
                    self.tasks.insert(
                        s.id.clone(),
                        Task {
                            spec: s,
                            status: if blocked.is_some() {
                                TaskStatus::Blocked
                            } else {
                                TaskStatus::Pending
                            },
                            lease: None,
                            attempts: 0,
                            result: None,
                            completed_token: None,
                            error: None,
                            blocked_by: blocked,
                            generation: 0,
                        },
                    );
                }
            }
            Event::Claimed {
                task,
                lease,
                decision,
            } => {
                self.next_token = self.next_token.max(lease.token + 1);
                if let Some(t) = self.tasks.get_mut(&task) {
                    t.status = TaskStatus::Running;
                    t.attempts = lease.attempt;
                    t.lease = Some(lease);
                }
                self.decisions.push(decision);
            }
            Event::Heartbeat {
                task,
                token,
                expires_ms,
            } => {
                if let Some(l) = self
                    .tasks
                    .get_mut(&task)
                    .and_then(|t| t.lease.as_mut())
                    .filter(|l| l.token == token)
                {
                    l.expires_ms = expires_ms;
                }
            }
            Event::Completed {
                task,
                token,
                result,
            } => {
                if let Some(t) = self.tasks.get_mut(&task) {
                    t.status = TaskStatus::Succeeded;
                    t.lease = None;
                    t.result = Some(result);
                    t.completed_token = Some(token);
                    t.error = None;
                }
            }
            Event::Failed {
                task,
                token: _,
                error,
                retry,
            } => {
                let mut permanent = false;
                if let Some(t) = self.tasks.get_mut(&task) {
                    t.lease = None;
                    t.error = Some(error);
                    if retry && t.attempts < t.spec.max_attempts.max(1) {
                        t.status = TaskStatus::Pending;
                    } else {
                        t.status = TaskStatus::Failed;
                        permanent = true;
                    }
                }
                if permanent {
                    self.block_dependents(&task);
                }
            }
            Event::Expired { task, token } => {
                let mut permanent = false;
                if let Some(t) = self.tasks.get_mut(&task)
                    && t.lease.as_ref().is_some_and(|l| l.token == token)
                {
                    t.lease = None;
                    t.error = Some(format!("lease {token} expired"));
                    if t.attempts < t.spec.max_attempts.max(1) {
                        t.status = TaskStatus::Pending;
                    } else {
                        t.status = TaskStatus::Failed;
                        permanent = true;
                    }
                }
                if permanent {
                    self.block_dependents(&task);
                }
            }
            Event::Cancelled { task, reason } => {
                if let Some(t) = self.tasks.get_mut(&task) {
                    t.status = TaskStatus::Cancelled;
                    t.lease = None;
                    t.error = Some(reason);
                }
                self.block_dependents(&task);
            }
            Event::Replanned { task, reason } => {
                if let Some(t) = self.tasks.get_mut(&task) {
                    t.status = TaskStatus::Pending;
                    t.lease = None;
                    t.result = None;
                    t.completed_token = None;
                    t.error = Some(reason);
                    t.attempts = 0;
                    t.generation += 1;
                }
            }
        }
    }

    /// Expire every lease that ran out before `now`.
    fn reap(&mut self, now: u64) -> Result<(), AgentError> {
        let expired: Vec<(String, u64)> = self
            .order
            .iter()
            .filter_map(|id| {
                let t = self.tasks.get(id)?;
                let l = t.lease.as_ref()?;
                (t.status == TaskStatus::Running && l.expires_ms <= now)
                    .then(|| (id.clone(), l.token))
            })
            .collect();
        for (task, token) in expired {
            self.record(Event::Expired { task, token })?;
        }
        Ok(())
    }

    fn running(&self) -> Vec<&Task> {
        self.order
            .iter()
            .filter_map(|id| self.tasks.get(id))
            .filter(|t| t.status == TaskStatus::Running)
            .collect()
    }

    fn ready(&self, t: &Task) -> bool {
        t.status == TaskStatus::Pending
            && t.spec.deps.iter().all(|d| {
                self.tasks
                    .get(d)
                    .is_some_and(|d| d.status == TaskStatus::Succeeded)
            })
    }

    /// Why `t` cannot start next to the running tasks, if it cannot.
    fn conflict(&self, t: &Task) -> Option<String> {
        self.running().into_iter().find_map(|r| {
            t.spec
                .scope
                .overlap(&r.spec.scope)
                .map(|why| format!("overlaps running task {}: {why}", r.spec.id))
        })
    }

    fn grant(
        &mut self,
        id: &str,
        worker: &str,
        now: u64,
        ttl: Duration,
        deferred: Vec<(String, String)>,
    ) -> Result<Claim, AgentError> {
        let t = self.task(id)?;
        let lease = Lease {
            worker: worker.to_owned(),
            token: self.next_token.max(1),
            attempt: t.attempts + 1,
            expires_ms: now + ttl_ms(ttl),
        };
        let decision = Decision {
            task: id.to_owned(),
            worker: worker.to_owned(),
            alongside: self.running().iter().map(|r| r.spec.id.clone()).collect(),
            deferred,
        };
        let spec = t.spec.clone();
        self.record(Event::Claimed {
            task: id.to_owned(),
            lease: lease.clone(),
            decision,
        })?;
        Ok(Claim { task: spec, lease })
    }
}

/// Find a cycle in `graph` (task -> deps), returning it with the first node repeated.
fn find_cycle(graph: &BTreeMap<&str, Vec<&str>>) -> Option<Vec<String>> {
    #[derive(Clone, Copy, PartialEq)]
    enum Mark {
        Visiting,
        Done,
    }
    fn visit<'a>(
        n: &'a str,
        graph: &BTreeMap<&'a str, Vec<&'a str>>,
        marks: &mut BTreeMap<&'a str, Mark>,
        stack: &mut Vec<&'a str>,
    ) -> Option<Vec<String>> {
        match marks.get(n) {
            Some(Mark::Done) => return None,
            Some(Mark::Visiting) => {
                let start = stack.iter().position(|s| *s == n).unwrap_or(0);
                let mut chain: Vec<String> = stack[start..].iter().map(|s| s.to_string()).collect();
                chain.push(n.to_owned());
                return Some(chain);
            }
            None => {}
        }
        marks.insert(n, Mark::Visiting);
        stack.push(n);
        for d in graph.get(n).into_iter().flatten() {
            if let Some(c) = visit(d, graph, marks, stack) {
                return Some(c);
            }
        }
        stack.pop();
        marks.insert(n, Mark::Done);
        None
    }
    let mut marks = BTreeMap::new();
    for n in graph.keys() {
        let mut stack = Vec::new();
        if let Some(c) = visit(n, graph, &mut marks, &mut stack) {
            return Some(c);
        }
    }
    None
}

impl Coordinator {
    /// Open (or create) the coordinator whose journal is `journal_path`, replaying its state.
    pub fn open(journal_path: &Path, clock: Arc<dyn Clock>) -> Result<Self, AgentError> {
        let (journal, events) = Journal::open::<Event>(journal_path)?;
        let mut inner = Inner {
            journal,
            tasks: BTreeMap::new(),
            order: Vec::new(),
            next_token: 1,
            decisions: Vec::new(),
        };
        for ev in events {
            inner.apply(ev);
        }
        Ok(Coordinator {
            inner: Mutex::new(inner),
            clock,
        })
    }

    /// Submit tasks atomically. Rejects duplicate ids, unknown prerequisites and cycles
    /// (with the chain); nothing is recorded when any check fails.
    pub fn submit(&self, specs: Vec<TaskSpec>) -> Result<(), AgentError> {
        let mut g = self.inner.lock();
        let mut ids: BTreeSet<&str> = BTreeSet::new();
        for s in &specs {
            if g.tasks.contains_key(&s.id) || !ids.insert(&s.id) {
                return Err(AgentError::DuplicateTask(s.id.clone()));
            }
        }
        for s in &specs {
            if let Some(d) = s
                .deps
                .iter()
                .find(|d| !ids.contains(d.as_str()) && !g.tasks.contains_key(*d))
            {
                return Err(AgentError::UnknownDependency {
                    task: s.id.clone(),
                    dep: d.clone(),
                });
            }
        }
        // Existing tasks cannot depend on new ones, so cycles can only run through new tasks.
        let graph: BTreeMap<&str, Vec<&str>> = specs
            .iter()
            .map(|s| {
                (
                    s.id.as_str(),
                    s.deps
                        .iter()
                        .map(String::as_str)
                        .filter(|d| ids.contains(d))
                        .collect(),
                )
            })
            .collect();
        if let Some(chain) = find_cycle(&graph) {
            return Err(AgentError::Cycle { chain });
        }
        g.record(Event::Submitted { specs })
    }

    /// Claim the first ready task (submission order) that does not overlap a running task.
    /// Expired leases are reaped first. `None` when nothing can start now.
    pub fn claim(&self, worker: &str, ttl: Duration) -> Result<Option<Claim>, AgentError> {
        let now = ms(&*self.clock);
        let mut g = self.inner.lock();
        g.reap(now)?;
        let mut deferred = Vec::new();
        let mut pick = None;
        for id in &g.order {
            let Some(t) = g.tasks.get(id) else { continue };
            if !g.ready(t) {
                continue;
            }
            match g.conflict(t) {
                Some(why) => deferred.push((id.clone(), why)),
                None => {
                    pick = Some(id.clone());
                    break;
                }
            }
        }
        match pick {
            Some(id) => g.grant(&id, worker, now, ttl, deferred).map(Some),
            None => Ok(None),
        }
    }

    /// Claim one specific task. Exactly one of several racing callers wins; the others get
    /// [`AgentError::BadState`] (already running) or a scheduling refusal.
    pub fn claim_task(&self, id: &str, worker: &str, ttl: Duration) -> Result<Claim, AgentError> {
        let now = ms(&*self.clock);
        let mut g = self.inner.lock();
        g.reap(now)?;
        let t = g.task(id)?;
        if !g.ready(t) {
            return Err(AgentError::BadState {
                task: id.to_owned(),
                status: if t.status == TaskStatus::Pending {
                    "waiting for prerequisites".to_owned()
                } else {
                    t.status.as_str().to_owned()
                },
            });
        }
        if let Some(why) = g.conflict(t) {
            return Err(AgentError::BadState {
                task: id.to_owned(),
                status: format!("deferred: {why}"),
            });
        }
        g.grant(id, worker, now, ttl, Vec::new())
    }

    /// Extend a lease. Fails when the lease is stale or the task was cancelled; the worker
    /// must then stop and discard its work.
    pub fn heartbeat(&self, id: &str, token: u64, ttl: Duration) -> Result<Lease, AgentError> {
        let now = ms(&*self.clock);
        let mut g = self.inner.lock();
        g.check_lease(id, token)?;
        let expires_ms = now + ttl_ms(ttl);
        g.record(Event::Heartbeat {
            task: id.to_owned(),
            token,
            expires_ms,
        })?;
        g.task(id)?
            .lease
            .clone()
            .ok_or_else(|| AgentError::UnknownTask(id.to_owned()))
    }

    /// Complete a task with `result`. Idempotent for the lease that completed it; any other
    /// token is stale and its result is rejected.
    pub fn complete(&self, id: &str, token: u64, result: Value) -> Result<Completion, AgentError> {
        let mut g = self.inner.lock();
        let t = g.task(id)?;
        if t.status == TaskStatus::Succeeded && t.completed_token == Some(token) {
            return Ok(Completion::AlreadyCompleted);
        }
        g.check_lease(id, token)?;
        g.record(Event::Completed {
            task: id.to_owned(),
            token,
            result,
        })?;
        Ok(Completion::Completed)
    }

    /// Report a failed attempt. With `retry` and attempts left the task is queued again;
    /// otherwise it fails and its dependents are blocked.
    pub fn fail(&self, id: &str, token: u64, error: &str, retry: bool) -> Result<(), AgentError> {
        let mut g = self.inner.lock();
        g.check_lease(id, token)?;
        g.record(Event::Failed {
            task: id.to_owned(),
            token,
            error: error.to_owned(),
            retry,
        })
    }

    /// Cancel a task that has not finished; its dependents become blocked and its lease is
    /// revoked.
    pub fn cancel(&self, id: &str, reason: &str) -> Result<(), AgentError> {
        let mut g = self.inner.lock();
        let t = g.task(id)?;
        if t.status.is_terminal() {
            return Err(AgentError::BadState {
                task: id.to_owned(),
                status: t.status.as_str().to_owned(),
            });
        }
        g.record(Event::Cancelled {
            task: id.to_owned(),
            reason: reason.to_owned(),
        })
    }

    /// Send a task back to planning: its lease (if any) is revoked, its result discarded and
    /// it becomes pending again. Cancelled, failed and blocked tasks are left alone.
    pub fn replan(&self, id: &str, reason: &str) -> Result<bool, AgentError> {
        let mut g = self.inner.lock();
        let t = g.task(id)?;
        if matches!(
            t.status,
            TaskStatus::Cancelled | TaskStatus::Failed | TaskStatus::Blocked
        ) {
            return Ok(false);
        }
        g.record(Event::Replanned {
            task: id.to_owned(),
            reason: reason.to_owned(),
        })?;
        Ok(true)
    }

    /// Replan every task that relies on decision `decision_id`; returns their ids.
    pub fn replan_for_decision(
        &self,
        decision_id: &str,
        reason: &str,
    ) -> Result<Vec<String>, AgentError> {
        let ids: Vec<String> = {
            let g = self.inner.lock();
            g.order
                .iter()
                .filter(|id| {
                    g.tasks
                        .get(*id)
                        .is_some_and(|t| t.spec.decisions.iter().any(|d| d == decision_id))
                })
                .cloned()
                .collect()
        };
        let mut out = Vec::new();
        for id in ids {
            if self.replan(&id, reason)? {
                out.push(id);
            }
        }
        Ok(out)
    }

    /// Expire leases that ran out (claims do this too).
    pub fn reap(&self) -> Result<(), AgentError> {
        let now = ms(&*self.clock);
        self.inner.lock().reap(now)
    }

    /// A snapshot of one task.
    pub fn task(&self, id: &str) -> Result<Task, AgentError> {
        self.inner.lock().task(id).cloned()
    }

    /// Every task in submission order.
    pub fn tasks(&self) -> Vec<Task> {
        let g = self.inner.lock();
        g.order
            .iter()
            .filter_map(|id| g.tasks.get(id).cloned())
            .collect()
    }

    /// Every scheduling decision, oldest first.
    pub fn decisions(&self) -> Vec<Decision> {
        self.inner.lock().decisions.clone()
    }

    /// Whether every task is terminal.
    pub fn is_settled(&self) -> bool {
        let g = self.inner.lock();
        g.tasks.values().all(|t| t.status.is_terminal())
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn overlap_is_component_wise() {
        assert!(paths_overlap("a/b", "a/b/c"));
        assert!(paths_overlap("", "x"));
        assert!(!paths_overlap("a/b", "a/bc"));
        let s = Scope::paths(["crates/x"]);
        assert!(s.contains_path("crates/x/src/lib.rs"));
        assert!(!s.contains_path("crates/xy/src/lib.rs"));
        assert!(!Scope::default().contains_path("a"));
    }

    #[test]
    fn cycle_chain_is_reported() {
        let mut g = BTreeMap::new();
        g.insert("a", vec!["b"]);
        g.insert("b", vec!["c"]);
        g.insert("c", vec!["a"]);
        let c = find_cycle(&g).unwrap();
        assert_eq!(c.first(), c.last());
        assert_eq!(c.len(), 4);
    }
}
