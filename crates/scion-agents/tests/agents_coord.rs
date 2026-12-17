//! Task ownership (T2), dependency scheduling (T3) and shared decisions (T11).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use scion_agents::board::Post;
use scion_agents::{
    AgentError, Board, Completion, Coordinator, MessageKind, Scope, TaskSpec, TaskStatus,
};
use scion_core::{Clock, ManualClock};
use serde_json::json;
use std::path::Path;
use std::sync::{Arc, Barrier};
use std::time::{Duration, SystemTime};

const TTL: Duration = Duration::from_secs(30);

fn clock() -> Arc<ManualClock> {
    ManualClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000))
}

fn open(dir: &Path, c: &Arc<ManualClock>) -> Coordinator {
    let c: Arc<dyn Clock> = c.clone();
    Coordinator::open(&dir.join("coord.jsonl"), c).unwrap()
}

// ---------------------------------------------------------------------------------------------
// T2: leases, fencing, cancellation, restart.

#[test]
fn racing_workers_get_exactly_one_lease() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let coord = Arc::new(open(dir.path(), &c));
    coord.submit(vec![TaskSpec::new("t")]).unwrap();
    let n = 32;
    let barrier = Arc::new(Barrier::new(n));
    let handles: Vec<_> = (0..n)
        .map(|i| {
            let (coord, barrier) = (coord.clone(), barrier.clone());
            std::thread::spawn(move || {
                barrier.wait();
                coord.claim_task("t", &format!("w{i}"), TTL)
            })
        })
        .collect();
    let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let winners: Vec<_> = results.iter().filter_map(|r| r.as_ref().ok()).collect();
    assert_eq!(winners.len(), 1, "exactly one lease wins");
    for r in results.iter().filter_map(|r| r.as_ref().err()) {
        assert!(matches!(r, AgentError::BadState { status, .. } if status == "running"));
    }
    let t = coord.task("t").unwrap();
    assert_eq!(t.lease.unwrap().worker, winners[0].lease.worker);
    // Generic claims race the same way: one task, many claimers, one winner.
    coord.submit(vec![TaskSpec::new("u")]).unwrap();
    let barrier = Arc::new(Barrier::new(n));
    let won: usize = (0..n)
        .map(|i| {
            let (coord, barrier) = (coord.clone(), barrier.clone());
            std::thread::spawn(move || {
                barrier.wait();
                coord.claim(&format!("g{i}"), TTL).unwrap().is_some()
            })
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|h| usize::from(h.join().unwrap()))
        .sum();
    assert_eq!(won, 1);
}

#[test]
fn stale_results_are_rejected_after_reassignment() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let coord = open(dir.path(), &c);
    coord.submit(vec![TaskSpec::new("t")]).unwrap();
    let a = coord.claim("a", TTL).unwrap().unwrap();
    // A heartbeats once, then goes silent past its lease.
    c.advance(Duration::from_secs(20));
    coord.heartbeat("t", a.lease.token, TTL).unwrap();
    c.advance(Duration::from_secs(31));
    let b = coord
        .claim("b", TTL)
        .unwrap()
        .expect("expired task is reassigned");
    assert_eq!(b.task.id, "t");
    assert!(b.lease.token > a.lease.token, "fencing tokens increase");
    assert_eq!(b.lease.attempt, 2);
    // A wakes up and tries to finish: rejected, and cannot extend either.
    let stale = coord.complete("t", a.lease.token, json!({"by": "a"}));
    assert!(
        matches!(stale, Err(AgentError::StaleLease { presented, current: Some(cur), .. })
        if presented == a.lease.token && cur == b.lease.token)
    );
    assert!(matches!(
        coord.heartbeat("t", a.lease.token, TTL),
        Err(AgentError::StaleLease { .. })
    ));
    assert!(matches!(
        coord.fail("t", a.lease.token, "x", true),
        Err(AgentError::StaleLease { .. })
    ));
    assert_eq!(
        coord
            .complete("t", b.lease.token, json!({"by": "b"}))
            .unwrap(),
        Completion::Completed
    );
    // B's retry after a lost response is idempotent; A stays rejected.
    assert_eq!(
        coord
            .complete("t", b.lease.token, json!({"by": "b"}))
            .unwrap(),
        Completion::AlreadyCompleted
    );
    assert!(coord.complete("t", a.lease.token, json!(null)).is_err());
    let t = coord.task("t").unwrap();
    assert_eq!(t.result, Some(json!({"by": "b"})));
    assert_eq!(t.completed_token, Some(b.lease.token));
}

#[test]
fn coordinator_restart_recovers_pending_work_without_duplicate_completion() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let (t1, t2);
    {
        let coord = open(dir.path(), &c);
        coord
            .submit(vec![
                TaskSpec::new("one").scope(Scope::paths(["a"])),
                TaskSpec::new("two").scope(Scope::paths(["b"])),
                TaskSpec::new("three").after(["one", "two"]),
            ])
            .unwrap();
        t1 = coord.claim("w1", TTL).unwrap().unwrap();
        t2 = coord.claim("w2", TTL).unwrap().unwrap();
        assert_eq!((t1.task.id.as_str(), t2.task.id.as_str()), ("one", "two"));
        // Crash: the coordinator is dropped mid-task without any shutdown step.
    }
    let coord = open(dir.path(), &c);
    // Leases survived the restart: w1 is still the owner and can finish.
    assert_eq!(coord.task("one").unwrap().status, TaskStatus::Running);
    coord.heartbeat("one", t1.lease.token, TTL).unwrap();
    assert_eq!(
        coord.complete("one", t1.lease.token, json!(1)).unwrap(),
        Completion::Completed
    );
    // w2 died with the coordinator; its lease runs out and the work is recovered.
    c.advance(Duration::from_secs(31));
    let again = coord.claim("w3", TTL).unwrap().unwrap();
    assert_eq!(again.task.id, "two");
    assert!(again.lease.token > t2.lease.token.max(t1.lease.token));
    drop(coord);
    // Second crash after w3 claimed: w3's completion lands exactly once.
    let coord = open(dir.path(), &c);
    assert_eq!(
        coord.complete("two", again.lease.token, json!(2)).unwrap(),
        Completion::Completed
    );
    assert!(coord.complete("two", t2.lease.token, json!("dup")).is_err());
    let three = coord.claim("w1", TTL).unwrap().unwrap();
    assert_eq!(three.task.id, "three");
    coord
        .complete("three", three.lease.token, json!(3))
        .unwrap();
    assert!(coord.is_settled());
    drop(coord);
    // Replaying the journal again yields the same final state: one result per task.
    let coord = open(dir.path(), &c);
    let results: Vec<_> = coord.tasks().into_iter().map(|t| t.result).collect();
    assert_eq!(
        results,
        vec![Some(json!(1)), Some(json!(2)), Some(json!(3))]
    );
    // New leases after recovery never reuse a token.
    coord.submit(vec![TaskSpec::new("four")]).unwrap();
    let four = coord.claim("w9", TTL).unwrap().unwrap();
    assert!(four.lease.token > three.lease.token);
}

#[test]
fn cancellation_revokes_the_lease_and_blocks_dependents() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let coord = open(dir.path(), &c);
    coord
        .submit(vec![TaskSpec::new("a"), TaskSpec::new("b").after(["a"])])
        .unwrap();
    let a = coord.claim("w", TTL).unwrap().unwrap();
    coord.cancel("a", "operator stop").unwrap();
    assert!(matches!(
        coord.heartbeat("a", a.lease.token, TTL),
        Err(AgentError::Cancelled(_))
    ));
    assert!(matches!(
        coord.complete("a", a.lease.token, json!(null)),
        Err(AgentError::Cancelled(_))
    ));
    let b = coord.task("b").unwrap();
    assert_eq!(b.status, TaskStatus::Blocked);
    assert_eq!(b.blocked_by.as_deref(), Some("a"));
    assert!(coord.claim("w", TTL).unwrap().is_none());
    assert!(coord.cancel("a", "again").is_err());
}

#[test]
fn retries_are_bounded() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let coord = open(dir.path(), &c);
    coord.submit(vec![TaskSpec::new("t").attempts(2)]).unwrap();
    let a = coord.claim("w", TTL).unwrap().unwrap();
    coord.fail("t", a.lease.token, "flaky", true).unwrap();
    assert_eq!(coord.task("t").unwrap().status, TaskStatus::Pending);
    let b = coord.claim("w", TTL).unwrap().unwrap();
    assert_eq!(b.lease.attempt, 2);
    coord.fail("t", b.lease.token, "flaky again", true).unwrap();
    let t = coord.task("t").unwrap();
    assert_eq!(t.status, TaskStatus::Failed);
    assert_eq!(t.error.as_deref(), Some("flaky again"));
}

// ---------------------------------------------------------------------------------------------
// T3: dependencies, overlap and recorded decisions.

#[test]
fn diamond_runs_independent_tasks_together_and_joins() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let coord = open(dir.path(), &c);
    coord
        .submit(vec![
            TaskSpec::new("base").scope(Scope::paths(["crates/core"])),
            TaskSpec::new("left")
                .after(["base"])
                .scope(Scope::paths(["crates/left"])),
            TaskSpec::new("right")
                .after(["base"])
                .scope(Scope::paths(["crates/right"])),
            TaskSpec::new("join")
                .after(["left", "right"])
                .scope(Scope::paths(["crates/app"])),
        ])
        .unwrap();
    let base = coord.claim("w1", TTL).unwrap().unwrap();
    assert_eq!(base.task.id, "base");
    assert!(
        coord.claim("w2", TTL).unwrap().is_none(),
        "nothing else is ready"
    );
    coord
        .complete("base", base.lease.token, json!(null))
        .unwrap();
    let l = coord.claim("w1", TTL).unwrap().unwrap();
    let r = coord.claim("w2", TTL).unwrap().unwrap();
    assert_eq!((l.task.id.as_str(), r.task.id.as_str()), ("left", "right"));
    assert!(
        coord.claim("w3", TTL).unwrap().is_none(),
        "join waits for both"
    );
    coord.complete("left", l.lease.token, json!(null)).unwrap();
    assert!(
        coord.claim("w3", TTL).unwrap().is_none(),
        "join still waits for right"
    );
    coord.complete("right", r.lease.token, json!(null)).unwrap();
    let j = coord.claim("w3", TTL).unwrap().unwrap();
    assert_eq!(j.task.id, "join");
    let d = coord.decisions();
    let right = d.iter().find(|d| d.task == "right").unwrap();
    assert_eq!(right.alongside, vec!["left".to_owned()], "ran concurrently");
    assert!(right.deferred.is_empty());
}

#[test]
fn tasks_targeting_the_same_function_are_serialized() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let coord = open(dir.path(), &c);
    let f = "scion_core::id::ObjectId::parse";
    coord
        .submit(vec![
            TaskSpec::new("fix-parse")
                .scope(Scope::paths(["crates/scion-core/src/id.rs"]).with_symbols([f])),
            TaskSpec::new("speed-up-parse")
                .scope(Scope::paths(["crates/scion-core/src/id.rs"]).with_symbols([f])),
            TaskSpec::new("docs").scope(Scope::paths(["docs"])),
        ])
        .unwrap();
    let a = coord.claim("w1", TTL).unwrap().unwrap();
    assert_eq!(a.task.id, "fix-parse");
    let b = coord.claim("w2", TTL).unwrap().unwrap();
    assert_eq!(b.task.id, "docs", "independent work proceeds");
    let d = coord.decisions().pop().unwrap();
    assert_eq!(d.deferred.len(), 1);
    assert_eq!(d.deferred[0].0, "speed-up-parse");
    assert!(d.deferred[0].1.contains("fix-parse"), "{}", d.deferred[0].1);
    assert!(d.deferred[0].1.contains(f), "{}", d.deferred[0].1);
    assert!(matches!(
        coord.claim_task("speed-up-parse", "w3", TTL),
        Err(AgentError::BadState { status, .. }) if status.starts_with("deferred")
    ));
    coord
        .complete("fix-parse", a.lease.token, json!(null))
        .unwrap();
    let c2 = coord.claim("w3", TTL).unwrap().unwrap();
    assert_eq!(c2.task.id, "speed-up-parse");
}

#[test]
fn cycles_are_rejected_with_the_chain() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let coord = open(dir.path(), &c);
    let err = coord
        .submit(vec![
            TaskSpec::new("a").after(["c"]),
            TaskSpec::new("b").after(["a"]),
            TaskSpec::new("c").after(["b"]),
            TaskSpec::new("d"),
        ])
        .unwrap_err();
    let AgentError::Cycle { chain } = &err else {
        panic!("{err:?}")
    };
    assert_eq!(chain.first(), chain.last());
    assert_eq!(chain.len(), 4);
    assert!(err.to_string().contains(" -> "), "{err}");
    assert!(coord.tasks().is_empty(), "nothing recorded");
    assert!(matches!(
        coord.submit(vec![TaskSpec::new("x").after(["nope"])]),
        Err(AgentError::UnknownDependency { .. })
    ));
    assert!(matches!(
        coord.submit(vec![TaskSpec::new("x"), TaskSpec::new("x")]),
        Err(AgentError::DuplicateTask(_))
    ));
}

#[test]
fn prerequisite_failure_blocks_downstream() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let coord = open(dir.path(), &c);
    coord
        .submit(vec![
            TaskSpec::new("a").attempts(1),
            TaskSpec::new("b").after(["a"]),
            TaskSpec::new("c").after(["a"]),
            TaskSpec::new("d").after(["b", "c"]),
            TaskSpec::new("e"),
        ])
        .unwrap();
    let a = coord.claim("w", TTL).unwrap().unwrap();
    coord
        .fail("a", a.lease.token, "compile error", true)
        .unwrap();
    for id in ["b", "c", "d"] {
        let t = coord.task(id).unwrap();
        assert_eq!(t.status, TaskStatus::Blocked, "{id}");
        assert_eq!(t.blocked_by.as_deref(), Some("a"));
    }
    // A task submitted later against a failed prerequisite starts blocked.
    coord.submit(vec![TaskSpec::new("f").after(["d"])]).unwrap();
    assert_eq!(coord.task("f").unwrap().status, TaskStatus::Blocked);
    let e = coord.claim("w", TTL).unwrap().unwrap();
    assert_eq!(e.task.id, "e", "unrelated work continues");
}

// ---------------------------------------------------------------------------------------------
// T11: messages, acknowledgements, decisions.

fn post(repo: &str, key: &str, kind: MessageKind, body: &str) -> Post {
    Post {
        repo: repo.into(),
        task: Some("t1".into()),
        author: "agent-a".into(),
        revision: Some("abc123".into()),
        kind,
        body: body.into(),
        key: key.into(),
    }
}

#[test]
fn reconnecting_worker_replays_missed_messages_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("board.jsonl");
    let mut actions: Vec<u64> = Vec::new();
    {
        let b = Board::open(&path).unwrap();
        for i in 1..=3 {
            b.post(post("r", &format!("k{i}"), MessageKind::Update, "progress"))
                .unwrap();
        }
        for m in b.pending("r", "w") {
            actions.push(m.seq);
            if m.seq == 2 {
                break; // the worker crashes before acknowledging message 2
            }
            b.ack("r", "w", m.seq).unwrap();
        }
        // A retried post (same key) is not appended twice.
        let (m, _) = b
            .post(post("r", "k3", MessageKind::Update, "progress"))
            .unwrap();
        assert_eq!(m.seq, 3);
        b.post(post(
            "r",
            "k4",
            MessageKind::Handoff { to: "w".into() },
            "take over",
        ))
        .unwrap();
    }
    let b = Board::open(&path).unwrap();
    // Replay after reconnect: 2 was handled but not acknowledged, so the worker dedupes on
    // seq (its action log) and acknowledges.
    for m in b.pending("r", "w") {
        if !actions.contains(&m.seq) {
            actions.push(m.seq);
        }
        b.ack("r", "w", m.seq).unwrap();
    }
    assert_eq!(actions, vec![1, 2, 3, 4]);
    assert!(b.pending("r", "w").is_empty());
    assert_eq!(b.pending("r", "other").len(), 4);
    assert!(b.ack("r", "w", 99).is_err());
    let m = &b.for_task("r", "t1")[0];
    assert_eq!(
        (m.author.as_str(), m.revision.as_deref()),
        ("agent-a", Some("abc123"))
    );
}

#[test]
fn repositories_are_isolated() {
    let dir = tempfile::tempdir().unwrap();
    let b = Board::open(&dir.path().join("board.jsonl")).unwrap();
    let dec = |id: &str, sup: Option<&str>| MessageKind::Decision {
        id: id.into(),
        supersedes: sup.map(Into::into),
    };
    b.post(post("alpha", "k1", dec("storage", None), "use crdb"))
        .unwrap();
    b.post(post("beta", "k1", MessageKind::Update, "hi"))
        .unwrap();
    assert_eq!(b.pending("alpha", "w").len(), 1);
    assert_eq!(b.pending("beta", "w")[0].seq, 1, "own sequence per repo");
    assert!(b.decisions("beta").is_empty());
    let cross = b.post(post("beta", "k2", dec("storage-v2", Some("storage")), "x"));
    assert!(matches!(cross, Err(AgentError::Board(_))), "{cross:?}");
}

#[test]
fn superseded_decision_triggers_replanning() {
    let dir = tempfile::tempdir().unwrap();
    let c = clock();
    let coord = open(dir.path(), &c);
    let board = Board::open(&dir.path().join("board.jsonl")).unwrap();
    let (d1, retired) = board
        .post(post(
            "r",
            "d1",
            MessageKind::Decision {
                id: "api-shape".into(),
                supersedes: None,
            },
            "return Result<T, E>",
        ))
        .unwrap();
    assert!(retired.is_none());
    assert!(matches!(d1.kind, MessageKind::Decision { .. }));
    coord
        .submit(vec![
            TaskSpec::new("done")
                .relies_on(["api-shape"])
                .scope(Scope::paths(["x"])),
            TaskSpec::new("running")
                .relies_on(["api-shape"])
                .scope(Scope::paths(["y"])),
            TaskSpec::new("unaffected").scope(Scope::paths(["z"])),
        ])
        .unwrap();
    let done = coord.claim("w1", TTL).unwrap().unwrap();
    coord
        .complete("done", done.lease.token, json!("v1"))
        .unwrap();
    let running = coord.claim("w2", TTL).unwrap().unwrap();
    assert_eq!(running.task.id, "running");
    let (_, retired) = board
        .post(post(
            "r",
            "d2",
            MessageKind::Decision {
                id: "api-shape-v2".into(),
                supersedes: Some("api-shape".into()),
            },
            "return Option<T>",
        ))
        .unwrap();
    let retired = retired.unwrap();
    assert_eq!(retired, "api-shape");
    let replanned = coord
        .replan_for_decision(&retired, "decision api-shape superseded")
        .unwrap();
    assert_eq!(replanned, vec!["done".to_owned(), "running".to_owned()]);
    let t = coord.task("done").unwrap();
    assert_eq!(
        (t.status, t.generation, t.result.clone()),
        (TaskStatus::Pending, 1, None)
    );
    // The in-flight worker learns on its next heartbeat that its plan is obsolete.
    assert!(matches!(
        coord.heartbeat("running", running.lease.token, TTL),
        Err(AgentError::StaleLease { .. })
    ));
    assert_eq!(coord.task("unaffected").unwrap().generation, 0);
    let active: Vec<_> = board
        .decisions("r")
        .into_iter()
        .map(|m| match m.kind {
            MessageKind::Decision { id, .. } => id,
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(active, vec!["api-shape-v2".to_owned()]);
}
