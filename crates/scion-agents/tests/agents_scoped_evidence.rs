//! Input-scoped check evidence: a land elsewhere in the tree does not make a check stale.
//!
//! Experiment: `WRITERS` agents each change their own subsystem `svc/<i>` and land
//! concurrently on a gated `main`. Each candidate is checked before Land (`land_with_repair`).
//! With tree-bound evidence every land invalidates every other candidate's evidence; with
//! `check_inputs` declaring each check's subsystem, evidence survives unrelated lands. The
//! number of check executions per landed change is the measured cost.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod agents_support;

use agents_support::{cluster, repo};
use futures::FutureExt;
use futures::future::BoxFuture;
use scion_agents::ci::Outcome;
use scion_agents::ops::Repo;
use scion_agents::repair::{AppendResolver, RepairOutcome, land_with_repair};
use scion_conformance::{TestCluster, Via};
use scion_core::{ObjectId, Principal};
use scion_proto::v1;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const WRITERS: usize = 16;

fn acl() -> String {
    let mut s = String::from(
        r#"version = 1

[groups]
eng = ["github:alice", "service:agent", "service:ci", "github:admin"]

[[paths]]
prefix = "/"
read = ["group:eng"]
write = ["group:eng"]

[refs."*"]
update = ["group:eng"]
force = ["github:admin"]

[refs.main]
update = ["group:eng"]
required_checks = ["ci/svc"]
check_reporters = ["service:ci"]
"#,
    );
    s.push_str("\n[admin]\nrefs = [\"github:admin\"]\n");
    s
}

async fn seed(
    c: &TestCluster,
    r: &Repo,
    check: &(dyn Fn(ObjectId) -> BoxFuture<'static, Outcome> + Send + Sync),
) {
    let (root, _) = r.resolve_ref("main").await.unwrap();
    let mut files = vec![("docs/notes".to_owned(), Some(b"notes\n".to_vec()))];
    for i in 0..WRITERS {
        files.push((
            format!("svc/{i}/lib.rs"),
            Some(format!("v0 {i}\n").into_bytes()),
        ));
    }
    let cs = r.commit(&root, &files, "Seed <s@x>", "seed").await.unwrap();
    let out = land_with_repair(r, "main", cs, "seed", &AppendResolver, check, 1)
        .await
        .unwrap();
    assert!(matches!(out, RepairOutcome::Landed { .. }), "{out:?}");
    let _ = c;
}

/// Run the experiment; returns (check runs, landed changes).
async fn run(scoped: bool, reuse: bool) -> (usize, usize) {
    let c = cluster().await;
    let mut policy = acl();
    {
        // Per-subsystem checks: `ci/svc/<i>` reads only `svc/<i>`.
        let names: Vec<String> = (0..WRITERS).map(|i| format!("\"ci/svc/{i}\"")).collect();
        policy = policy.replace(
            "required_checks = [\"ci/svc\"]",
            &format!("required_checks = [{}]", names.join(", ")),
        );
        if scoped {
            let mut inputs = String::from("\n[refs.main.check_inputs]\n");
            for i in 0..WRITERS {
                inputs.push_str(&format!("\"ci/svc/{i}\" = [\"/svc/{i}\"]\n"));
            }
            policy = policy.replace("\n[admin]", &format!("{inputs}\n[admin]"));
        }
    }
    c.set_policy(&policy).unwrap();
    let ci_client = c
        .client(Via::Server, &Principal::Service("ci".into()))
        .await;
    let runs = Arc::new(AtomicUsize::new(0));
    let checks: Vec<String> = (0..WRITERS).map(|i| format!("ci/svc/{i}")).collect();
    // A CI that runs every required check on the candidate.
    let all = {
        let ci_client = ci_client.clone();
        let runs = runs.clone();
        let checks = checks.clone();
        Arc::new(move |rev: ObjectId| -> BoxFuture<'static, Outcome> {
            let ci_client = ci_client.clone();
            let runs = runs.clone();
            let checks = checks.clone();
            async move {
                // Evidence reuse: ask the gate which checks already hold for this exact
                // candidate and run only the rest.
                let valid: Vec<String> = if reuse {
                    ci_client
                        .write()
                        .get_land_gate(v1::GetLandGateRequest {
                            r#ref: "main".into(),
                            head: rev.as_bytes().to_vec(),
                        })
                        .await
                        .unwrap()
                        .into_inner()
                        .checks
                        .into_iter()
                        .filter(|c| c.state == "passed")
                        .map(|c| c.check)
                        .collect()
                } else {
                    Vec::new()
                };
                for name in checks.iter().filter(|n| !valid.contains(n)) {
                    runs.fetch_add(1, Ordering::SeqCst);
                    ci_client
                        .write()
                        .record_check(v1::RecordCheckRequest {
                            r#ref: "main".into(),
                            revision: rev.as_bytes().to_vec(),
                            check: name.clone(),
                            passed: true,
                            detail: String::new(),
                            signature: Vec::new(),
                        })
                        .await
                        .unwrap();
                }
                Outcome::Passed
            }
            .boxed()
        })
    };
    let alice = repo(&c, "alice").await;
    seed(&c, &alice, &*all).await;
    let seeded = runs.swap(0, Ordering::SeqCst);
    assert!(seeded >= 1);
    let agent = Repo::new(
        c.client(Via::Server, &Principal::Service("agent".into()))
            .await,
    );
    let (base, _) = agent.resolve_ref("main").await.unwrap();
    let mut heads = Vec::new();
    for i in 0..WRITERS {
        heads.push(
            agent
                .commit(
                    &base,
                    &[(
                        format!("svc/{i}/lib.rs"),
                        Some(format!("v1 {i}\n").into_bytes()),
                    )],
                    "Agent <a@x>",
                    &format!("change svc {i}"),
                )
                .await
                .unwrap(),
        );
    }
    let barrier = Arc::new(tokio::sync::Barrier::new(WRITERS));
    let tasks: Vec<_> = heads
        .into_iter()
        .map(|h| {
            let agent = agent.clone();
            let all = all.clone();
            let barrier = barrier.clone();
            tokio::spawn(async move {
                barrier.wait().await;
                land_with_repair(&agent, "main", h, "change", &AppendResolver, &*all, 200).await
            })
        })
        .collect();
    let mut landed = 0;
    for t in tasks {
        if let RepairOutcome::Landed { .. } = t.await.unwrap().unwrap() {
            landed += 1;
        }
    }
    // Final state: every change present.
    let (tip, _) = agent.resolve_ref("main").await.unwrap();
    for i in 0..WRITERS {
        assert_eq!(
            agent
                .read(&tip, &format!("svc/{i}/lib.rs"))
                .await
                .unwrap()
                .unwrap(),
            format!("v1 {i}\n").into_bytes()
        );
    }
    (runs.load(Ordering::SeqCst), landed)
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_evidence_removes_rechecks_caused_by_unrelated_lands() {
    let (tree_runs, a) = run(false, false).await;
    let (scoped_runs, b) = run(true, false).await;
    let (reuse_runs, c) = run(true, true).await;
    let (tree_reuse_runs, d) = run(false, true).await;
    assert_eq!((a, b, c, d), (WRITERS, WRITERS, WRITERS, WRITERS));
    eprintln!(
        "check executions for {WRITERS} concurrent disjoint changes: \
         tree-bound {tree_runs}, tree-bound+reuse {tree_reuse_runs}, input-bound {scoped_runs}, \
         input-bound+reuse {reuse_runs}"
    );
    assert!(scoped_runs < tree_runs, "{scoped_runs} vs {tree_runs}");
    // With input-scoped evidence and reuse, each change runs exactly its own check once:
    // nothing an unrelated land does can make it stale.
    assert_eq!(reuse_runs, WRITERS, "one check execution per change");
}

/// Reused evidence must never be wrong: any change to a declared input, to the declaration
/// itself, or to a check without declared inputs makes the old evidence stale.
#[tokio::test]
async fn scoped_evidence_is_invalidated_by_every_input_change() {
    let c = cluster().await;
    let policy = |inputs: &str| {
        format!(
            r#"version = 1

[groups]
eng = ["github:alice", "service:ci", "github:admin"]

[[paths]]
prefix = "/"
read = ["group:eng"]
write = ["group:eng"]

[refs."*"]
update = ["group:eng"]

[refs.main]
update = ["group:eng"]
required_checks = ["scoped", "whole"]
check_reporters = ["service:ci"]

[refs.main.check_inputs]
"scoped" = [{inputs}]

[admin]
refs = ["github:admin"]
"#
        )
    };
    c.set_policy(&policy(r#""/svc/a""#)).unwrap();
    let alice = repo(&c, "alice").await;
    let ci = c
        .client(Via::Server, &Principal::Service("ci".into()))
        .await;
    let record = |rev: ObjectId, check: &'static str| {
        let ci = ci.clone();
        async move {
            ci.write()
                .record_check(v1::RecordCheckRequest {
                    r#ref: "main".into(),
                    revision: rev.as_bytes().to_vec(),
                    check: check.into(),
                    passed: true,
                    detail: String::new(),
                    signature: Vec::new(),
                })
                .await
                .unwrap();
        }
    };
    let state = |rev: ObjectId| {
        let ci = ci.clone();
        async move {
            let g = ci
                .write()
                .get_land_gate(v1::GetLandGateRequest {
                    r#ref: "main".into(),
                    head: rev.as_bytes().to_vec(),
                })
                .await
                .unwrap()
                .into_inner();
            let s = |n: &str| {
                g.checks
                    .iter()
                    .find(|c| c.check == n)
                    .map(|c| c.state.clone())
                    .unwrap()
            };
            (s("scoped"), s("whole"))
        }
    };
    let (root, _) = alice.resolve_ref("main").await.unwrap();
    let file = |p: &str, b: &str| (p.to_owned(), Some(b.as_bytes().to_vec()));
    let base = alice
        .commit(
            &root,
            &[
                file("svc/a/lib.rs", "a\n"),
                file("svc/b/lib.rs", "b\n"),
                file("docs/x", "x\n"),
            ],
            "A <a@x>",
            "base",
        )
        .await
        .unwrap();
    record(base, "scoped").await;
    record(base, "whole").await;
    assert_eq!(state(base).await, ("passed".into(), "passed".into()));

    // Unrelated edits keep the scoped evidence and invalidate the whole-tree evidence.
    let other = alice
        .commit(
            &base,
            &[file("svc/b/lib.rs", "b2\n"), file("docs/x", "x2\n")],
            "A <a@x>",
            "b",
        )
        .await
        .unwrap();
    assert_eq!(state(other).await, ("passed".into(), "missing".into()));

    // Each kind of input change invalidates it.
    let edit = alice
        .commit(&base, &[file("svc/a/lib.rs", "a2\n")], "A <a@x>", "edit")
        .await
        .unwrap();
    let add = alice
        .commit(&base, &[file("svc/a/new.rs", "n\n")], "A <a@x>", "add")
        .await
        .unwrap();
    let del = alice
        .commit(&base, &[("svc/a/lib.rs".into(), None)], "A <a@x>", "delete")
        .await
        .unwrap();
    let exec = alice
        .create(
            &base,
            vec![v1::DeltaEntryMsg {
                path: b"svc/a/lib.rs".to_vec(),
                op: scion_proto::convert::DELTA_OP_PUT,
                mode: 2,
                id: ObjectId::hash_blob(b"a\n").as_bytes().to_vec(),
                size: 2,
            }],
            "A <a@x>",
            "chmod +x",
        )
        .await
        .unwrap();
    for (what, rev) in [
        ("edit", edit),
        ("add", add),
        ("delete", del),
        ("mode", exec),
    ] {
        assert_eq!(
            state(rev).await.0,
            "missing",
            "{what} must invalidate scoped evidence"
        );
    }
    // Restoring identical inputs makes the evidence valid again (content addressing).
    let back = alice
        .commit(&edit, &[file("svc/a/lib.rs", "a\n")], "A <a@x>", "revert")
        .await
        .unwrap();
    assert_eq!(state(back).await.0, "passed");

    // Changing the declaration invalidates evidence recorded under the old one.
    c.set_policy(&policy(r#""/svc/a", "/Cargo.lock""#)).unwrap();
    assert_eq!(state(base).await.0, "missing");
    c.set_policy(&policy(r#""/svc/a""#)).unwrap();
    assert_eq!(state(base).await.0, "passed");

    // Bad declarations are refused.
    for bad in [r#""/""#, r#""/svc/../x""#, r#""//x""#, ""] {
        assert!(c.set_policy(&policy(bad)).is_err(), "accepted {bad:?}");
    }
    let unknown = policy(r#""/svc/a""#).replace("\"scoped\" = [", "\"nope\" = [");
    assert!(c.set_policy(&unknown).is_err());
}
