//! Group-commit Land (`land.batch_max > 1`): failure isolation, atomic publication,
//! idempotent retries and gate enforcement per request.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod agents_support;

use agents_support::land_files;
use scion_agents::ops::Repo;
use scion_conformance::{Backend, ClusterOpts, TestCluster, Via};
use scion_core::ErrorCode;
use std::sync::Arc;

async fn batched() -> TestCluster {
    TestCluster::start(
        ClusterOpts::new(Backend::Memory)
            .with_daemon(false)
            .with_land_batch(32),
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn conflicting_requests_are_isolated_and_the_rest_land_atomically() {
    let c = batched().await;
    let r = Repo::new(c.client(Via::Server, &TestCluster::gh("alice")).await);
    let base = land_files(&r, &[("shared.txt", "v0\n")]).await;
    let (_, v0) = r.resolve_ref("main").await.unwrap();
    // 20 independent changes plus two that rewrite the same line differently.
    let mut heads = Vec::new();
    for i in 0..20 {
        let f = format!("f{i}.txt");
        heads.push(
            r.commit(
                &base,
                &[(f, Some(format!("{i}\n").into_bytes()))],
                "A <a@x>",
                "indep",
            )
            .await
            .unwrap(),
        );
    }
    for v in ["left", "right"] {
        heads.push(
            r.commit(
                &base,
                &[("shared.txt".into(), Some(format!("{v}\n").into_bytes()))],
                "A <a@x>",
                v,
            )
            .await
            .unwrap(),
        );
    }
    let barrier = Arc::new(tokio::sync::Barrier::new(heads.len()));
    let tasks: Vec<_> = heads
        .iter()
        .map(|h| {
            let (r, h, b) = (r.clone(), *h, barrier.clone());
            tokio::spawn(async move {
                b.wait().await;
                r.land("main", &h).await
            })
        })
        .collect();
    let mut ok = 0;
    let mut conflicts = 0;
    for t in tasks {
        match t.await.unwrap() {
            Ok(_) => ok += 1,
            Err(e) if e.code == ErrorCode::MergeConflict => conflicts += 1,
            Err(e) => panic!("{e}"),
        }
    }
    assert_eq!(
        (ok, conflicts),
        (21, 1),
        "exactly one of left/right conflicts"
    );
    let (tip, v) = r.resolve_ref("main").await.unwrap();
    assert!(v - v0 < 21, "lands were grouped: {} advances", v - v0);
    for i in 0..20 {
        assert_eq!(
            r.read(&tip, &format!("f{i}.txt")).await.unwrap().unwrap(),
            format!("{i}\n").into_bytes()
        );
    }
    let shared = r.read(&tip, "shared.txt").await.unwrap().unwrap();
    assert!(shared == b"left\n" || shared == b"right\n");
    // Retrying every land is idempotent: nothing moves.
    for h in &heads[..20] {
        r.land("main", h).await.unwrap();
    }
    assert_eq!(r.resolve_ref("main").await.unwrap(), (tip, v));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_gate_is_enforced_per_request_inside_a_batch() {
    let c = batched().await;
    c.set_policy(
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
required_checks = ["ci/a", "ci/b"]
check_reporters = ["service:ci"]

[refs.main.check_inputs]
"ci/a" = ["/a"]
"ci/b" = ["/b"]

[admin]
refs = ["github:admin"]
"#,
    )
    .unwrap();
    let r = Repo::new(c.client(Via::Server, &TestCluster::gh("alice")).await);
    let ci = c
        .client(Via::Server, &scion_core::Principal::Service("ci".into()))
        .await;
    let report = |rev: scion_core::ObjectId, check: &'static str| {
        let ci = ci.clone();
        async move {
            ci.write()
                .record_check(scion_proto::v1::RecordCheckRequest {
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
    let (root, _) = r.resolve_ref("main").await.unwrap();
    let file = |p: &str, b: &str| (p.to_owned(), Some(b.as_bytes().to_vec()));
    let seed = r
        .commit(
            &root,
            &[file("a/x", "a0\n"), file("b/x", "b0\n")],
            "A <a@x>",
            "seed",
        )
        .await
        .unwrap();
    report(seed, "ci/a").await;
    report(seed, "ci/b").await;
    r.land("main", &seed).await.unwrap();
    // `good` has evidence for its new /a content; `bad` changes /b without evidence.
    let good = r
        .commit(&seed, &[file("a/x", "a1\n")], "A <a@x>", "a")
        .await
        .unwrap();
    let bad = r
        .commit(&seed, &[file("b/x", "b1\n")], "A <a@x>", "b")
        .await
        .unwrap();
    report(good, "ci/a").await;
    let (g, b) = tokio::join!(r.land("main", &good), r.land("main", &bad));
    g.unwrap();
    let e = b.unwrap_err();
    assert_eq!(e.code, ErrorCode::PermissionDenied, "{e}");
    let (tip, _) = r.resolve_ref("main").await.unwrap();
    assert_eq!(r.read(&tip, "a/x").await.unwrap().unwrap(), b"a1\n");
    assert_eq!(r.read(&tip, "b/x").await.unwrap().unwrap(), b"b0\n");
}
