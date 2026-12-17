//! Shared decisions and handoffs between agents.
//!
//! A [`Board`] holds messages per repository. Each message gets the next sequence number of
//! its repository, so every reader sees one total order. Workers acknowledge what they have
//! processed; after a reconnect [`Board::pending`] replays exactly the messages after the
//! worker's acknowledgement, so an action keyed by message sequence runs once.
//!
//! Architectural decisions are kept apart from transient updates: [`Board::decisions`] lists
//! the decisions still in force. Posting a decision that supersedes another retires the old
//! one and returns its id, which the caller hands to
//! [`crate::Coordinator::replan_for_decision`].
//!
//! Posts carry a client-chosen idempotency key: a retried post returns the original message
//! instead of appending a duplicate.

use crate::AgentError;
use crate::journal::Journal;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

/// What a message is.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MessageKind {
    /// Transient progress or status.
    Update,
    /// Work handed to another agent.
    Handoff {
        /// Receiving worker.
        to: String,
    },
    /// An architectural decision, durable until superseded.
    Decision {
        /// Stable decision id.
        id: String,
        /// The decision this one replaces.
        #[serde(default)]
        supersedes: Option<String>,
    },
}

/// One message.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    /// Repository the message belongs to.
    pub repo: String,
    /// Position in the repository's order, from 1.
    pub seq: u64,
    /// Task the message is about, if any.
    pub task: Option<String>,
    /// Posting agent or person.
    pub author: String,
    /// Revision the message refers to (a changeset id), if any.
    pub revision: Option<String>,
    /// Kind.
    pub kind: MessageKind,
    /// Text.
    pub body: String,
    /// Client idempotency key.
    pub key: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "ev", rename_all = "snake_case")]
enum Event {
    Posted {
        msg: Message,
    },
    Acked {
        repo: String,
        worker: String,
        seq: u64,
    },
}

#[derive(Default)]
struct Repo {
    messages: Vec<Message>,
    keys: BTreeMap<String, u64>,
    acks: BTreeMap<String, u64>,
    decisions: BTreeMap<String, u64>,
    superseded: BTreeSet<String>,
}

struct Inner {
    journal: Journal,
    repos: BTreeMap<String, Repo>,
}

impl Inner {
    fn apply(&mut self, ev: Event) {
        match ev {
            Event::Posted { msg } => {
                let r = self.repos.entry(msg.repo.clone()).or_default();
                r.keys.insert(msg.key.clone(), msg.seq);
                if let MessageKind::Decision { id, supersedes } = &msg.kind {
                    r.decisions.insert(id.clone(), msg.seq);
                    if let Some(old) = supersedes {
                        r.superseded.insert(old.clone());
                    }
                }
                r.messages.push(msg);
            }
            Event::Acked { repo, worker, seq } => {
                let a = self
                    .repos
                    .entry(repo)
                    .or_default()
                    .acks
                    .entry(worker)
                    .or_insert(0);
                *a = (*a).max(seq);
            }
        }
    }
}

/// Fields of a new message.
#[derive(Clone, Debug)]
pub struct Post {
    /// Repository.
    pub repo: String,
    /// Task, if any.
    pub task: Option<String>,
    /// Author.
    pub author: String,
    /// Revision, if any.
    pub revision: Option<String>,
    /// Kind.
    pub kind: MessageKind,
    /// Text.
    pub body: String,
    /// Idempotency key, unique per repository.
    pub key: String,
}

/// A durable message board.
pub struct Board {
    inner: Mutex<Inner>,
}

impl Board {
    /// Open (or create) the board stored at `path`.
    pub fn open(path: &Path) -> Result<Self, AgentError> {
        let (journal, events) = Journal::open::<Event>(path)?;
        let mut inner = Inner {
            journal,
            repos: BTreeMap::new(),
        };
        for e in events {
            inner.apply(e);
        }
        Ok(Board {
            inner: Mutex::new(inner),
        })
    }

    /// Post a message. Returns the stored message and, for a superseding decision, the id of
    /// the decision it retired. A repeated key returns the original message.
    pub fn post(&self, p: Post) -> Result<(Message, Option<String>), AgentError> {
        let mut g = self.inner.lock();
        let repo = g.repos.entry(p.repo.clone()).or_default();
        if let Some(seq) = repo.keys.get(&p.key) {
            let m = repo.messages[(*seq - 1) as usize].clone();
            return Ok((m, None));
        }
        let mut retired = None;
        if let MessageKind::Decision { id, supersedes } = &p.kind {
            if repo.decisions.contains_key(id) {
                return Err(AgentError::Board(format!(
                    "decision {id} already exists in {}",
                    p.repo
                )));
            }
            if let Some(old) = supersedes {
                if !repo.decisions.contains_key(old) {
                    return Err(AgentError::Board(format!(
                        "decision {old} does not exist in repository {}",
                        p.repo
                    )));
                }
                if repo.superseded.contains(old) {
                    return Err(AgentError::Board(format!(
                        "decision {old} was already superseded"
                    )));
                }
                retired = Some(old.clone());
            }
        }
        let msg = Message {
            seq: repo.messages.len() as u64 + 1,
            repo: p.repo,
            task: p.task,
            author: p.author,
            revision: p.revision,
            kind: p.kind,
            body: p.body,
            key: p.key,
        };
        let ev = Event::Posted { msg: msg.clone() };
        g.journal.append(&ev)?;
        g.apply(ev);
        Ok((msg, retired))
    }

    /// Record that `worker` processed every message of `repo` up to `seq`.
    pub fn ack(&self, repo: &str, worker: &str, seq: u64) -> Result<(), AgentError> {
        let mut g = self.inner.lock();
        let len = g.repos.get(repo).map_or(0, |r| r.messages.len() as u64);
        if seq > len {
            return Err(AgentError::Board(format!(
                "cannot acknowledge {seq}: {repo} has {len} messages"
            )));
        }
        let ev = Event::Acked {
            repo: repo.to_owned(),
            worker: worker.to_owned(),
            seq,
        };
        g.journal.append(&ev)?;
        g.apply(ev);
        Ok(())
    }

    /// Messages of `repo` that `worker` has not acknowledged, in order.
    pub fn pending(&self, repo: &str, worker: &str) -> Vec<Message> {
        let g = self.inner.lock();
        let Some(r) = g.repos.get(repo) else {
            return Vec::new();
        };
        let from = r.acks.get(worker).copied().unwrap_or(0) as usize;
        r.messages[from.min(r.messages.len())..].to_vec()
    }

    /// Every message of `repo` about `task`.
    pub fn for_task(&self, repo: &str, task: &str) -> Vec<Message> {
        let g = self.inner.lock();
        g.repos.get(repo).map_or_else(Vec::new, |r| {
            r.messages
                .iter()
                .filter(|m| m.task.as_deref() == Some(task))
                .cloned()
                .collect()
        })
    }

    /// Decisions of `repo` still in force, oldest first.
    pub fn decisions(&self, repo: &str) -> Vec<Message> {
        let g = self.inner.lock();
        g.repos.get(repo).map_or_else(Vec::new, |r| {
            r.messages
                .iter()
                .filter(|m| match &m.kind {
                    MessageKind::Decision { id, .. } => !r.superseded.contains(id),
                    _ => false,
                })
                .cloned()
                .collect()
        })
    }
}
