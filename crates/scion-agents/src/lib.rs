//! Multi-agent coordination over Scion.
//!
//! Scion's storage engine stays the source of truth for content and history; this crate is the
//! coordination layer that sits beside it:
//!
//! - [`journal`]: an fsynced append-only log that every durable component replays on start.
//! - [`coord`]: durable task ownership with leases, heartbeats, fencing tokens and
//!   cancellation, plus dependency- and overlap-aware scheduling.
//! - [`ci`]: CI checks keyed by immutable revision and configuration, and the deployable gate.
//! - [`affected`]: affected-package builds and combined-tree checks for clean merges that break.
//! - [`ops`]: helpers over the `scion.v1` write and query APIs.
//! - [`regress`]: regression bisection with flake detection and compensating reverts.
//! - [`renames`]: rename and copy detection between revisions.
//! - [`repair`]: merge-conflict repair with bounded retries and escalation.
//! - [`resolve`]: deterministic structural conflict resolution.
//! - [`search`]: permission-aware code search.
//! - [`workspace`]: isolated sparse workspaces with scope, identity and budget per attempt.
//! - [`board`]: ordered project and task messages with acknowledgements, and architectural
//!   decisions whose supersession triggers replanning.
#![warn(missing_docs)]

pub mod affected;
pub mod board;
pub mod ci;
pub mod coord;
pub mod journal;
pub mod ops;
pub mod regress;
pub mod renames;
pub mod repair;
pub mod resolve;
pub mod search;
pub mod workspace;

pub use board::{Board, Message, MessageKind, Post};
pub use coord::{
    Claim, Completion, Coordinator, Decision, Lease, Scope, Task, TaskSpec, TaskStatus,
};
pub use journal::Journal;

/// Errors of the coordination layer.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum AgentError {
    /// Filesystem failure while persisting or replaying state.
    #[error("{what}: {msg}")]
    Io {
        /// What was being done.
        what: &'static str,
        /// The OS error text.
        msg: String,
    },
    /// A complete journal record could not be decoded.
    #[error("corrupt journal: {0}")]
    Corrupt(String),
    /// No such task.
    #[error("unknown task {0}")]
    UnknownTask(String),
    /// A task with this id already exists.
    #[error("task {0} already exists")]
    DuplicateTask(String),
    /// A dependency names a task that does not exist.
    #[error("task {task} depends on unknown task {dep}")]
    UnknownDependency {
        /// The dependent task.
        task: String,
        /// The missing prerequisite.
        dep: String,
    },
    /// The submitted graph has a cycle; `chain` lists it, first element repeated last.
    #[error("dependency cycle: {}", chain.join(" -> "))]
    Cycle {
        /// The cycle, e.g. `[a, b, c, a]`.
        chain: Vec<String>,
    },
    /// The caller's lease is no longer the task's current lease (expired and reassigned,
    /// replanned or cancelled): its result must be discarded.
    #[error("stale lease on task {task}: presented token {presented}, current {current:?}")]
    StaleLease {
        /// The task.
        task: String,
        /// The token the caller holds.
        presented: u64,
        /// The current lease token, if any.
        current: Option<u64>,
    },
    /// The task was cancelled.
    #[error("task {0} was cancelled")]
    Cancelled(String),
    /// The operation needs a different task state.
    #[error("task {task} is {status}")]
    BadState {
        /// The task.
        task: String,
        /// Its current status.
        status: String,
    },
    /// A message board operation crossed repositories or named an unknown message.
    #[error("{0}")]
    Board(String),
}

impl AgentError {
    pub(crate) fn io(what: &'static str, e: std::io::Error) -> Self {
        AgentError::Io {
            what,
            msg: e.to_string(),
        }
    }
}
