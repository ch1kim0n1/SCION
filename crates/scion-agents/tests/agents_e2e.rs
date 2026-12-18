//! T10: end-to-end multi-agent validation under failure.
//!
//! Agents take tasks from the coordinator and edit in isolated sparse workspaces. Their
//! changes reach a gated `main` only through checks on the exact candidate. Failures are
//! injected along the way:
//!
//! - a worker crash: the lease expires, the task is reassigned, and the late completion is
//!   fenced off;
//! - a coordinator restart: it is reopened from its journal mid-run;
//! - overlapping scopes: the second task is deferred, and the reason is recorded;
//! - a concurrent human edit: the agent's change conflicts and is repaired;
//! - a lost Land response: it is retried without landing twice;
//! - a regression that the merge check misses: a later check catches it, bisection finds
//!   it and a checked revert lands.
//!
//! At the end every task has succeeded and every intended edit is on `main` exactly once.
//! The regression is gone, every advance of `main` passed the gate, and the audit log
//! shows it.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod agents_support;

use agents_support::{clock, cluster, repo};
use futures::FutureExt;
use futures::future::BoxFuture;
use scion_agents::ci::Outcome;
use scion_agents::ops::Repo;
use scion_agents::regress::{
    Regression, RevertLanding, RevertProposal, find_regression, land_revert, propose_revert,
};
use scion_agents::repair::{AppendResolver, RepairOutcome, land_with_repair};
use scion_agents::workspace::{
    Agent, AttemptOutcome, AttemptSpec, Budget, Connect, LocalProvider, WorkerProvider,
};
use scion_agents::{AgentError, Coordinator, Scope, TaskSpec, TaskStatus};
use scion_conformance::{TestCluster, Via};
use scion_core::{FaultAction, ObjectId, Principal};
use scion_proto::{ScionClient, v1};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

const ACL: &str = r#"version = 1

[groups]
eng = ["github:alice", "service:agent", "service:ci", "github:admin"]

[[paths]]
prefix = "/"
read = ["group:eng"]
write = ["github:alice", "github:admin"]

[[paths]]
prefix = "/svc"
write = ["service:agent", "github:alice", "github:admin"]

[[paths]]
prefix = "/shared"
write = ["service:agent", "github:alice", "github:admin"]

[refs."*"]
update = ["group:eng"]
force = ["github:admin"]

[refs.main]
update = ["group:eng"]
force = ["github:admin"]
required_checks = ["ci/build"]
check_reporters = ["service:ci"]

[admin]
refs = ["github:admin"]
"#;

const TTL: Duration = Duration::from_secs(60);

/// The merge check: no file may contain `BROKEN`. Records its verdict as `ci/build`.
fn ci_build(ci: ScionClient) -> impl Fn(ObjectId) -> BoxFuture<'static, Outcome> + Send + Sync {
    move |rev: ObjectId| {
        let ci = ci.clone();
        async move {
            let r = Repo::new(ci.clone());
            let mut ok = true;
            for p in ["svc/api", "svc/client", "svc/config", "shared/notes"] {
                if let Some(b) = r.read(&rev, p).await.unwrap() {
                    ok &= !String::from_utf8_lossy(&b).contains("BROKEN");
                }
            }
            ci.write()
                .record_check(v1::RecordCheckRequest {
                    r#ref: "main".into(),
                    revision: rev.as_bytes().to_vec(),
                    check: "ci/build".into(),
                    passed: ok,
                    detail: "e2e".into(),
                    signature: Vec::new(),
                })
                .await
                .unwrap();
            if ok { Outcome::Passed } else { Outcome::Failed }
        }
        .boxed()
    }
}

/// The nightly check, which the merge check does not run: the timeout must be positive.
fn nightly(r: Repo) -> impl Fn(ObjectId) -> BoxFuture<'static, Outcome> + Send + Sync {
    move |rev: ObjectId| {
        let r = r.clone();
        async move {
            let cfg = r
                .read(&rev, "svc/config")
                .await
                .unwrap()
                .unwrap_or_default();
            if String::from_utf8_lossy(&cfg).contains("timeout=0") {
                Outcome::Failed
            } else {
                Outcome::Passed
            }
        }
        .boxed()
    }
}

/// Appends `line` to each file in the task's payload `{"edits": [[path, line], ...]}`.
/// For task `docs-b`, a human first lands a competing append to the same file.
struct ScriptedAgent {
    alice: Repo,
    ci: ScionClient,
}

impl Agent for ScriptedAgent {
    fn run<'a>(
        &'a self,
        dir: &'a Path,
        spec: &'a AttemptSpec,
    ) -> BoxFuture<'a, Result<String, String>> {
        async move {
            if spec.task == "docs-b" {
                let check = ci_build(self.ci.clone());
                let (tip, _) = self.alice.resolve_ref("main").await.unwrap();
                let cur = self
                    .alice
                    .read(&tip, "shared/notes")
                    .await
                    .unwrap()
                    .unwrap();
                let mut next = cur;
                next.extend_from_slice(b"human: release notes\n");
                let cs = self
                    .alice
                    .commit(
                        &tip,
                        &[("shared/notes".into(), Some(next))],
                        "Alice <a@x>",
                        "notes",
                    )
                    .await
                    .unwrap();
                let out =
                    land_with_repair(&self.alice, "main", cs, "notes", &AppendResolver, &check, 3)
                        .await
                        .unwrap();
                assert!(matches!(out, RepairOutcome::Landed { .. }), "{out:?}");
            }
            let edits: Vec<(String, String)> = serde_json::from_str(&spec.message).unwrap();
            for (p, line) in edits {
                let f = dir.join(&p);
                let mut cur = std::fs::read_to_string(&f).unwrap_or_default();
                if p == "svc/config" {
                    cur = line.clone() + "\n";
                } else {
                    cur.push_str(&line);
                    cur.push('\n');
                }
                std::fs::write(&f, cur).map_err(|e| e.to_string())?;
            }
            Ok(format!("{} edited", spec.task))
        }
        .boxed()
    }
}

fn task(id: &str, paths: &[&str], edits: &[(&str, &str)]) -> TaskSpec {
    let edits: Vec<(String, String)> = edits
        .iter()
        .map(|(p, l)| ((*p).into(), (*l).into()))
        .collect();
    TaskSpec::new(id)
        .scope(Scope::paths(paths.iter().copied()))
        .attempts(3)
        .payload(serde_json::json!({ "edits": edits }))
}

/// Run one claim: an isolated attempt, then checks and a repaired land on gated `main`.
async fn work(
    coord: &Coordinator,
    claim: scion_agents::Claim,
    provider: &LocalProvider,
    agent: Arc<dyn Agent>,
    integrator: &Repo,
    check: &(dyn Fn(ObjectId) -> BoxFuture<'static, Outcome> + Send + Sync),
) -> RepairOutcome {
    let (tip, _) = integrator.resolve_ref("main").await.unwrap();
    let edits = claim.task.payload["edits"].to_string();
    let spec = AttemptSpec {
        task: claim.task.id.clone(),
        attempt: claim.lease.attempt,
        base: tip.to_text(),
        scope: claim.task.scope.paths.clone(),
        identity: "agent".into(),
        budget: Budget::default(),
        // The agent reads its edits from the message; the changeset message is the same.
        message: edits,
    };
    let report = provider
        .run_attempt(spec, agent, CancellationToken::new())
        .await;
    let AttemptOutcome::Submitted { changeset } = &report.outcome else {
        panic!(
            "{}: {:?} {}",
            claim.task.id, report.outcome, report.agent_log
        )
    };
    let cs = ObjectId::parse_text(changeset).unwrap();
    let out = land_with_repair(
        integrator,
        "main",
        cs,
        &claim.task.id,
        &AppendResolver,
        check,
        3,
    )
    .await
    .unwrap();
    let RepairOutcome::Landed { result, .. } = &out else {
        panic!("{}: {out:?}", claim.task.id)
    };
    coord
        .complete(
            &claim.task.id,
            claim.lease.token,
            serde_json::json!({ "landed": result.to_text() }),
        )
        .unwrap();
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn agents_deliver_under_failure_and_main_stays_correct() {
    let c: TestCluster = cluster().await;
    c.set_policy(ACL).unwrap();
    let alice = repo(&c, "alice").await;
    let agent_client = c
        .client(Via::Server, &Principal::Service("agent".into()))
        .await;
    let ci = c
        .client(Via::Server, &Principal::Service("ci".into()))
        .await;
    let integrator = Repo::new(agent_client.clone());
    let check = ci_build(ci.clone());

    // Seed main through the gate.
    let (root, _) = alice.resolve_ref("main").await.unwrap();
    let seed = alice
        .commit(
            &root,
            &[
                ("svc/api".into(), Some(b"api v1\n".to_vec())),
                ("svc/client".into(), Some(b"client v1\n".to_vec())),
                ("svc/config".into(), Some(b"timeout=30\n".to_vec())),
                ("shared/notes".into(), Some(b"notes:\n".to_vec())),
            ],
            "Alice <a@x>",
            "seed",
        )
        .await
        .unwrap();
    let RepairOutcome::Landed { result: seeded, .. } =
        land_with_repair(&alice, "main", seed, "seed", &AppendResolver, &check, 1)
            .await
            .unwrap()
    else {
        panic!("seed did not land")
    };

    // Plan.
    let dir = tempfile::tempdir().unwrap();
    let journal = dir.path().join("coord.jsonl");
    let clk = clock();
    let mut coord = Coordinator::open(&journal, clk.clone()).unwrap();
    coord
        .submit(vec![
            task(
                "client",
                &["svc/client"],
                &[("svc/client", "client v2: call /search")],
            )
            .after(["api"]),
            task(
                "docs-a",
                &["shared/notes"],
                &[("shared/notes", "agent: api v2")],
            ),
            task(
                "docs-b",
                &["shared/notes"],
                &[("shared/notes", "agent: client v2")],
            ),
            task("api", &["svc/api"], &[("svc/api", "api v2: add /search")]),
            task("tune", &["svc/config"], &[("svc/config", "timeout=0")]).after(["client"]),
        ])
        .unwrap();

    // Workspaces.
    let (scratch, diag) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let ac = agent_client.clone();
    let connect: Connect = Arc::new(move |id: &str| {
        let ok = id == "agent";
        let ac = ac.clone();
        async move {
            if ok {
                Ok(ac)
            } else {
                Err("unknown identity".into())
            }
        }
        .boxed()
    });
    let provider = LocalProvider {
        scratch: scratch.path().to_path_buf(),
        diagnostics: diag.path().to_path_buf(),
        connect,
    };
    let agent: Arc<dyn Agent> = Arc::new(ScriptedAgent {
        alice: alice.clone(),
        ci: ci.clone(),
    });

    // Failure 1: a worker claims `api` and crashes without a heartbeat.
    let crashed = coord.claim_task("api", "w-crash", TTL).unwrap();
    clk.advance(TTL + Duration::from_secs(1));
    coord.reap().unwrap();
    assert_eq!(coord.task("api").unwrap().status, TaskStatus::Pending);

    // Failure 2: the coordinator restarts and keeps its state.
    drop(coord);
    coord = Coordinator::open(&journal, clk.clone()).unwrap();
    assert_eq!(coord.task("api").unwrap().attempts, 1);

    // Overlap: with docs-a running, docs-b is not handed out and the reason is recorded.
    let docs_a = coord.claim_task("docs-a", "w1", TTL).unwrap();
    let mut handed = Vec::new();
    while let Some(cl) = coord.claim("w2", TTL).unwrap() {
        handed.push(cl);
    }
    let ids: Vec<&str> = handed.iter().map(|c| c.task.id.as_str()).collect();
    assert_eq!(ids, ["api"], "only api is ready and non-overlapping");
    assert!(
        coord
            .decisions()
            .iter()
            .flat_map(|d| d.deferred.clone())
            .any(|(t, why)| t == "docs-b" && why.contains("shared/notes")),
        "{:?}",
        coord.decisions()
    );
    let api = handed.pop().unwrap();
    assert!(
        api.lease.token > crashed.lease.token,
        "fencing token increases"
    );

    // The crashed worker's late completion is fenced off.
    let late = coord
        .complete("api", crashed.lease.token, serde_json::json!({}))
        .unwrap_err();
    assert!(matches!(late, AgentError::StaleLease { .. }), "{late:?}");

    // Run the two claims concurrently.
    let (a, b) = tokio::join!(
        work(&coord, api, &provider, agent.clone(), &integrator, &check),
        work(
            &coord,
            docs_a,
            &provider,
            agent.clone(),
            &integrator,
            &check
        ),
    );
    assert!(matches!(a, RepairOutcome::Landed { .. }));
    assert!(matches!(b, RepairOutcome::Landed { .. }));

    // docs-b runs while a human lands a competing append: the agent's change is repaired.
    let docs_b = coord.claim_task("docs-b", "w1", TTL).unwrap();
    let out = work(
        &coord,
        docs_b,
        &provider,
        agent.clone(),
        &integrator,
        &check,
    )
    .await;
    let RepairOutcome::Landed { repairs, .. } = out else {
        panic!()
    };
    assert_eq!(repairs, 1, "the conflict with the human edit was repaired");

    // Failure 3: the response to the `client` land is lost after the commit.
    let client = coord.claim("w2", TTL).unwrap().unwrap();
    assert_eq!(client.task.id, "client");
    c.storage.faults.arm(
        &scion_core::points::meta_after("cas_ref"),
        FaultAction::FailAfter,
        Some(1),
    );
    work(
        &coord,
        client,
        &provider,
        agent.clone(),
        &integrator,
        &check,
    )
    .await;
    c.storage.faults.disarm_all();

    // `tune` passes the merge check but breaks the nightly check.
    let tune = coord.claim("w1", TTL).unwrap().unwrap();
    assert_eq!(tune.task.id, "tune");
    work(&coord, tune, &provider, agent.clone(), &integrator, &check).await;
    assert!(coord.is_settled());
    assert!(
        coord
            .tasks()
            .iter()
            .all(|t| t.status == TaskStatus::Succeeded),
        "{:?}",
        coord.tasks()
    );

    // Failure 4: the nightly check fails on main. Bisect, revert under the gate.
    let night = nightly(alice.clone());
    let (tip, _) = alice.resolve_ref("main").await.unwrap();
    assert_eq!(night(tip).await, Outcome::Failed);
    let mut history = vec![tip];
    while *history.last().unwrap() != seeded {
        history.push(alice.parent(history.last().unwrap()).await.unwrap());
    }
    history.reverse();
    let Regression::Found { first_failing, .. } =
        find_regression(&history, &night, 1, Some(0)).await
    else {
        panic!("regression not found")
    };
    assert_eq!(
        alice
            .read(&first_failing, "svc/config")
            .await
            .unwrap()
            .unwrap(),
        b"timeout=0\n"
    );
    let RevertProposal::Ready { revert, .. } = propose_revert(&integrator, &first_failing, "main")
        .await
        .unwrap()
    else {
        panic!("revert needs review")
    };
    let RevertLanding::Landed(fixed, _) = land_revert(&integrator, &revert, "main", &check)
        .await
        .unwrap()
    else {
        panic!("revert checks failed")
    };
    assert_eq!(night(fixed).await, Outcome::Passed);

    // Final state: every edit exactly once, nothing lost.
    let read = |p: &'static str| {
        let alice = alice.clone();
        async move { String::from_utf8(alice.read(&fixed, p).await.unwrap().unwrap()).unwrap() }
    };
    assert_eq!(read("svc/api").await, "api v1\napi v2: add /search\n");
    assert_eq!(
        read("svc/client").await,
        "client v1\nclient v2: call /search\n"
    );
    assert_eq!(read("svc/config").await, "timeout=30\n");
    let notes = read("shared/notes").await;
    for l in ["agent: api v2", "agent: client v2", "human: release notes"] {
        assert_eq!(notes.matches(l).count(), 1, "{l} in {notes:?}");
    }
    // seed + api + docs-a + human + docs-b + client + tune + revert; the lost response
    // did not add a second `client` land.
    let mut n = 0;
    let mut at = fixed;
    while at != seeded {
        at = alice.parent(&at).await.unwrap();
        n += 1;
    }
    assert_eq!(n, 7, "main advanced once per change");

    // Every advance passed the gate, and the audit log says so.
    let audit = c.storage.meta.audit_log(10_000).await.unwrap();
    let allows = audit
        .iter()
        .filter(|a| a.action == "land_gate" && a.detail.contains("decision=allow"))
        .count();
    assert!(allows >= 8, "{allows} gate allows");
    // The concurrent lands race: the loser's candidate is rebased onto the winner, and the
    // gate refuses that unchecked tree. Every refusal is for missing evidence, never for a
    // failed check, and the loser then re-checks and lands.
    for a in audit
        .iter()
        .filter(|a| a.action == "land_gate" && a.detail.contains("decision=deny"))
    {
        assert!(a.detail.contains("missing, or stale"), "{}", a.detail);
    }
}
