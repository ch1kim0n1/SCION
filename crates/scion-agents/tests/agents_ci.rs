//! T5: CI against immutable revisions.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod agents_support;

use agents_support::{clock, cluster, land_files, repo};
use scion_agents::AgentError;
use scion_agents::ci::{
    Blocker, CheckConfig, CheckResult, CiStore, CiWorker, Outcome, ScionCheckout, Trigger,
    run_check,
};
use scion_core::Clock;
use std::sync::Arc;
use std::time::Duration;

fn store(dir: &std::path::Path, c: &Arc<scion_core::ManualClock>) -> Arc<CiStore> {
    let c: Arc<dyn Clock> = c.clone();
    Arc::new(CiStore::open(&dir.join("ci.jsonl"), c).unwrap())
}

fn sh(name: &str, script: &str, timeout_ms: u64) -> CheckConfig {
    CheckConfig::new(
        name,
        &["/bin/sh", "-c", script],
        Duration::from_millis(timeout_ms),
    )
}

#[tokio::test]
async fn checks_run_against_a_checked_out_revision_and_gate_deploys() {
    let c = cluster().await;
    let r = repo(&c, "alice").await;
    let good = land_files(&r, &[("app/VERSION", "1\n"), ("app/ok", "yes\n")]).await;
    let bad = land_files(&r, &[("app/ok", "no\n")]).await;
    let dir = tempfile::tempdir().unwrap();
    let ck = clock();
    let ci = store(dir.path(), &ck);
    let checks = vec![
        sh("lint", "test -f app/VERSION", 30_000),
        sh("test", "grep -q yes app/ok && echo all good", 30_000),
    ];
    for (rev, trig) in [(&good, Trigger::Landed), (&bad, Trigger::Candidate)] {
        ci.schedule(&format!("ev-{rev}"), "mono", &rev.to_text(), trig, &checks)
            .unwrap();
    }
    let worker = CiWorker {
        id: "ci-1".into(),
        store: ci.clone(),
        materializer: ScionCheckout {
            client: r.client.clone(),
        },
        lease: Duration::from_secs(60),
    };
    let results = worker.drain().await.unwrap();
    assert_eq!(results.len(), 4);
    let v = ci.deployable("mono", &good.to_text(), &checks);
    assert!(v.deployable, "{v:?}");
    let t = ci
        .results("mono", &good.to_text())
        .into_iter()
        .find(|r| r.key.check == "test")
        .unwrap();
    assert_eq!((t.outcome, t.exit_code), (Outcome::Passed, Some(0)));
    assert!(t.log.contains("all good"), "{t:?}");
    let v = ci.deployable("mono", &bad.to_text(), &checks);
    assert!(!v.deployable);
    assert_eq!(
        v.blockers,
        vec![("test".to_owned(), Blocker::NotPassed(Outcome::Failed))]
    );
    // A revision nobody tested is not deployable either.
    let v = ci.deployable("mono", "c1deadbeef", &checks);
    assert_eq!(v.blockers.len(), 2);
    assert!(v.blockers.iter().all(|(_, b)| *b == Blocker::Missing));
}

#[tokio::test]
async fn duplicate_events_and_worker_restarts_yield_one_logical_result() {
    let dir = tempfile::tempdir().unwrap();
    let ck = clock();
    let checks = vec![sh("unit", "echo ran; exit 3", 10_000)];
    let job_a;
    {
        let ci = store(dir.path(), &ck);
        // The same land event delivered three times, plus a second event for the same key.
        for _ in 0..3 {
            ci.schedule("land-42", "mono", "c1aaaa", Trigger::Landed, &checks)
                .unwrap();
        }
        ci.schedule("webhook-7", "mono", "c1aaaa", Trigger::Candidate, &checks)
            .unwrap();
        assert_eq!(ci.job_count(), 1);
        job_a = ci
            .next_job("w-a", Duration::from_secs(30))
            .unwrap()
            .unwrap();
        assert!(
            ci.next_job("w-b", Duration::from_secs(30))
                .unwrap()
                .is_none()
        );
        // Worker A and the store process die here.
    }
    let ci = store(dir.path(), &ck);
    assert_eq!(ci.job_count(), 1);
    assert!(
        ci.next_job("w-b", Duration::from_secs(30))
            .unwrap()
            .is_none(),
        "A's lease survives the restart"
    );
    ck.advance(Duration::from_secs(31));
    let job_b = ci
        .next_job("w-b", Duration::from_secs(30))
        .unwrap()
        .unwrap();
    assert!(job_b.token > job_a.token);
    let wd = tempfile::tempdir().unwrap();
    let out = run_check(&job_b.config, wd.path()).await;
    let res = |token: u64, worker: &str| CheckResult {
        key: job_b.key.clone(),
        outcome: out.outcome,
        exit_code: out.exit_code,
        duration_ms: out.duration.as_millis() as u64,
        log: out.log.clone(),
        worker: worker.into(),
        token,
    };
    // A comes back late: rejected while B holds the lease.
    assert!(matches!(
        ci.finish(res(job_a.token, "w-a")),
        Err(AgentError::StaleLease { .. })
    ));
    assert!(ci.finish(res(job_b.token, "w-b")).unwrap());
    // A replayed finish is ignored; the first result is final.
    assert!(!ci.finish(res(job_b.token, "w-b")).unwrap());
    assert!(!ci.finish(res(job_a.token, "w-a")).unwrap());
    drop(ci);
    let ci = store(dir.path(), &ck);
    let all = ci.results("mono", "c1aaaa");
    assert_eq!(all.len(), 1);
    let r = &all[0];
    assert_eq!(
        (r.outcome, r.exit_code, r.worker.as_str()),
        (Outcome::Failed, Some(3), "w-b")
    );
    assert!(r.log.contains("ran"));
    assert!(
        ci.next_job("w-c", Duration::from_secs(30))
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn timeouts_kill_the_check_and_block_deploys() {
    let dir = tempfile::tempdir().unwrap();
    let ck = clock();
    let ci = store(dir.path(), &ck);
    let slow = sh("slow", "echo started; sleep 30", 300);
    ci.schedule(
        "e1",
        "mono",
        "c1bbbb",
        Trigger::Candidate,
        std::slice::from_ref(&slow),
    )
    .unwrap();
    let job = ci.next_job("w", Duration::from_secs(60)).unwrap().unwrap();
    let wd = tempfile::tempdir().unwrap();
    let started = std::time::Instant::now();
    let out = run_check(&job.config, wd.path()).await;
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "killed promptly"
    );
    assert_eq!(out.outcome, Outcome::TimedOut);
    assert!(out.log.contains("started") && out.log.contains("killed after timeout"));
    assert!(out.duration >= Duration::from_millis(300));
    ci.finish(CheckResult {
        key: job.key,
        outcome: out.outcome,
        exit_code: out.exit_code,
        duration_ms: out.duration.as_millis() as u64,
        log: out.log,
        worker: "w".into(),
        token: job.token,
    })
    .unwrap();
    let v = ci.deployable("mono", "c1bbbb", &[slow]);
    assert_eq!(
        v.blockers,
        vec![("slow".to_owned(), Blocker::NotPassed(Outcome::TimedOut))]
    );
}

#[tokio::test]
async fn stale_and_running_checks_block_deploys() {
    let dir = tempfile::tempdir().unwrap();
    let ck = clock();
    let ci = store(dir.path(), &ck);
    let v1 = sh("test", "true", 5_000);
    ci.schedule(
        "e1",
        "mono",
        "c1cccc",
        Trigger::Candidate,
        std::slice::from_ref(&v1),
    )
    .unwrap();
    let job = ci.next_job("w", Duration::from_secs(60)).unwrap().unwrap();
    // Running: not deployable yet.
    assert_eq!(
        ci.deployable("mono", "c1cccc", std::slice::from_ref(&v1))
            .blockers,
        vec![("test".to_owned(), Blocker::Running)]
    );
    let out = run_check(&job.config, std::path::Path::new("/")).await;
    ci.finish(CheckResult {
        key: job.key,
        outcome: out.outcome,
        exit_code: out.exit_code,
        duration_ms: 0,
        log: out.log,
        worker: "w".into(),
        token: job.token,
    })
    .unwrap();
    assert!(
        ci.deployable("mono", "c1cccc", std::slice::from_ref(&v1))
            .deployable
    );
    // The check's configuration changed: the old pass no longer counts.
    let v2 = sh("test", "true && echo stricter", 5_000);
    let v = ci.deployable("mono", "c1cccc", std::slice::from_ref(&v2));
    assert!(!v.deployable);
    assert!(
        matches!(&v.blockers[0].1, Blocker::Stale { recorded } if recorded == &vec![v1.hash()])
    );
    // Spawn failures are recorded as errors, not passes.
    let bad = CheckConfig::new("x", &["/nonexistent/binary"], Duration::from_secs(1));
    assert_eq!(
        run_check(&bad, std::path::Path::new("/")).await.outcome,
        Outcome::Error
    );
}
