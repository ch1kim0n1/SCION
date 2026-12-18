//! T9: configurable review and CI gates on protected refs, exercised through the CLI `land`
//! command and the direct RPCs (Land, UpdateRef, RecordCheck, RecordApproval, GetLandGate).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod cli_support;

use cli_support::{Harness, scion};
use scion_conformance::{TestCluster, Via};
use scion_core::{ErrorCode, ErrorPayload, ObjectId, Principal};
use scion_proto::{ScionClient, error_from_status, v1};

const GATED_ACL: &str = r#"version = 1

[groups]
eng = ["github:alice", "github:bob", "github:dave", "service:ci", "service:agent", "group:admins"]
admins = ["github:admin"]

[[paths]]
prefix = "/"
read = ["group:eng"]
write = ["group:eng"]

[refs."*"]
update = ["group:eng"]
force = ["group:admins"]

[refs.main]
update = ["group:eng"]
force = ["group:admins"]
required_checks = ["ci/test", "ci/lint"]
check_reporters = ["service:ci"]
required_approvals = 1
approvers = ["github:bob", "github:alice", "github:dave"]

[admin]
redact = ["group:admins"]
purge = ["group:admins"]
refs = ["group:admins"]
"#;

fn svc(name: &str) -> Principal {
    Principal::Service(name.into())
}

async fn client(h: &Harness, who: &Principal) -> ScionClient {
    h.cluster.client(Via::Server, who).await
}

async fn report(
    c: &ScionClient,
    rev: &ObjectId,
    check: &str,
    passed: bool,
) -> Result<(), ErrorCode> {
    c.write()
        .record_check(v1::RecordCheckRequest {
            r#ref: "main".into(),
            revision: rev.as_bytes().to_vec(),
            check: check.into(),
            passed,
            detail: format!("https://ci.example/{check}"),
            signature: Vec::new(),
        })
        .await
        .map(|_| ())
        .map_err(|s| error_from_status(&s).code)
}

async fn approve(c: &ScionClient, head: &ObjectId, ok: bool) -> Result<(), ErrorCode> {
    c.write()
        .record_approval(v1::RecordApprovalRequest {
            r#ref: "main".into(),
            head: head.as_bytes().to_vec(),
            approve: ok,
            comment: if ok { "lgtm" } else { "please fix" }.into(),
        })
        .await
        .map(|_| ())
        .map_err(|s| error_from_status(&s).code)
}

async fn gate(c: &ScionClient, head: &ObjectId) -> v1::GetLandGateResponse {
    c.write()
        .get_land_gate(v1::GetLandGateRequest {
            r#ref: "main".into(),
            head: head.as_bytes().to_vec(),
        })
        .await
        .unwrap()
        .into_inner()
}

async fn land(
    c: &ScionClient,
    r: &str,
    head: &ObjectId,
) -> Result<v1::LandResponse, scion_core::ScionError> {
    c.write()
        .land(v1::LandRequest {
            r#ref: r.into(),
            head: head.as_bytes().to_vec(),
            allow_empty: false,
        })
        .await
        .map(|r| r.into_inner())
        .map_err(|s| error_from_status(&s))
}

fn is_gate_denial(e: &scion_core::ScionError) -> bool {
    e.code == ErrorCode::PermissionDenied
        && matches!(&e.payload, ErrorPayload::Subcode(s) if s == "land_gate")
}

#[tokio::test]
async fn cli_land_is_gated_until_checks_and_approval_exist() {
    let h = Harness::start(false).await;
    h.cluster.set_policy(GATED_ACL).unwrap();
    let env = h.env_as("alice");
    let wc = h.path("wc");
    let wcs = wc.to_str().unwrap();
    assert_eq!(scion(&env, &["checkout", "main", wcs]).await.code, 0);
    std::fs::write(wc.join("feature.txt"), b"v1\n").unwrap();
    let c = scion(&env, &["-C", wcs, "--json", "commit", "-m", "feature"]).await;
    assert_eq!(c.code, 0, "{}", c.stderr);
    let head = ObjectId::parse_text(c.json()["data"]["changeset"].as_str().unwrap()).unwrap();
    let main_before = h.main_head().await;

    // No evidence: the CLI land is refused server-side and main does not move.
    let l = scion(&env, &["-C", wcs, "land", "--ref", "main"]).await;
    assert_ne!(l.code, 0);
    assert!(l.stderr.contains("gate"), "{}", l.stderr);
    assert_eq!(h.main_head().await, main_before);

    let ci = client(&h, &svc("ci")).await;
    let alice = client(&h, &TestCluster::gh("alice")).await;
    let bob = client(&h, &TestCluster::gh("bob")).await;
    // Unauthorized evidence is rejected at the door.
    assert_eq!(
        report(&alice, &head, "ci/test", true).await,
        Err(ErrorCode::PermissionDenied)
    );
    assert_eq!(
        approve(&client(&h, &svc("agent")).await, &head, true).await,
        Err(ErrorCode::PermissionDenied)
    );
    report(&ci, &head, "ci/test", true).await.unwrap();
    report(&ci, &head, "ci/lint", false).await.unwrap();
    // The author approving their own content does not count.
    approve(&alice, &head, true).await.unwrap();
    let g = gate(&alice, &head).await;
    assert!(g.gated && !g.satisfied);
    assert_eq!(g.checks.len(), 2);
    assert!(
        g.problems.iter().any(|p| p.contains("ci/lint failed")),
        "{:?}",
        g.problems
    );
    assert!(
        g.problems.iter().any(|p| p.contains("0 of 1")),
        "{:?}",
        g.problems
    );
    assert!(
        !g.approvals
            .iter()
            .find(|a| a.approver == "github:alice")
            .unwrap()
            .counted
    );
    // A rerun passes (latest record wins) and a reviewer approves.
    report(&ci, &head, "ci/lint", true).await.unwrap();
    approve(&bob, &head, true).await.unwrap();
    let g = gate(&alice, &head).await;
    assert!(g.satisfied, "{:?}", g.problems);

    let l = scion(&env, &["-C", wcs, "land", "--ref", "main"]).await;
    assert_eq!(l.code, 0, "{}", l.stderr);
    assert_eq!(
        h.main_head().await,
        head,
        "landed as a fast-forward of the tested tree"
    );

    // The decisions are audited with actor, revision and outcome.
    let audit = h.cluster.servers[0]
        .ctx()
        .history
        .meta()
        .audit_log(100)
        .await
        .unwrap();
    let decisions: Vec<_> = audit.iter().filter(|a| a.action == "land_gate").collect();
    assert!(decisions.iter().any(|a| a.actor == "github:alice"
        && a.detail.contains("decision=deny")
        && a.detail.contains(&head.to_text())));
    assert!(decisions.iter().any(|a| a.actor == "github:alice"
        && a.detail.contains("decision=allow")
        && a.detail.contains(&head.to_text())));
    assert!(
        audit
            .iter()
            .any(|a| a.action == "gate_check" && a.actor == "service:ci")
    );
    assert!(
        audit
            .iter()
            .any(|a| a.action == "gate_approve" && a.actor == "github:bob")
    );
}

#[tokio::test]
async fn evidence_goes_stale_after_a_concurrent_rebase() {
    let h = Harness::start(false).await;
    h.cluster.set_policy(GATED_ACL).unwrap();
    let alice = client(&h, &TestCluster::gh("alice")).await;
    let bob = client(&h, &TestCluster::gh("bob")).await;
    let dave = client(&h, &TestCluster::gh("dave")).await;
    let ci = client(&h, &svc("ci")).await;
    let base = h.main_head().await;
    let mine = TestCluster::commit(&alice, &base, &[("a.txt", b"alice\n")], &[], 1).await;
    for check in ["ci/test", "ci/lint"] {
        report(&ci, &mine, check, true).await.unwrap();
    }
    approve(&bob, &mine, true).await.unwrap();
    assert!(gate(&alice, &mine).await.satisfied);

    // Someone else lands first (fully gated as well), moving main underneath alice.
    let other = TestCluster::commit(&bob, &base, &[("b.txt", b"bob\n")], &[], 2).await;
    for check in ["ci/test", "ci/lint"] {
        report(&ci, &other, check, true).await.unwrap();
    }
    approve(&dave, &other, true).await.unwrap();
    land(&bob, "main", &other).await.unwrap();

    // Alice's land would rebase onto the new main: a tree CI never saw. Refused as stale.
    let e = land(&alice, "main", &mine).await.unwrap_err();
    assert!(is_gate_denial(&e), "{e:?}");
    assert!(e.message.contains("stale"), "{}", e.message);
    assert_eq!(h.main_head().await, other);

    // Alice rebases; the approval is bound to content, so it carries over, but the checks
    // must run on the new tree.
    let rebased = ObjectId::from_bytes(
        &alice
            .write()
            .rebase(v1::RebaseRequest {
                changeset: mine.as_bytes().to_vec(),
                onto: other.as_bytes().to_vec(),
            })
            .await
            .unwrap()
            .into_inner()
            .changeset_id,
    )
    .unwrap();
    let g = gate(&alice, &rebased).await;
    assert_eq!(
        g.approvals
            .iter()
            .filter(|a| a.counted && a.approve)
            .count(),
        1
    );
    assert!(
        g.checks.iter().all(|c| c.state == "missing"),
        "{:?}",
        g.checks
    );
    for check in ["ci/test", "ci/lint"] {
        report(&ci, &rebased, check, true).await.unwrap();
    }
    land(&alice, "main", &rebased).await.unwrap();

    // An edit invalidates the approval.
    let tip = h.main_head().await;
    let v1c = TestCluster::commit(&alice, &tip, &[("c.txt", b"one\n")], &[], 3).await;
    approve(&bob, &v1c, true).await.unwrap();
    let v2c = TestCluster::commit(&alice, &tip, &[("c.txt", b"two\n")], &[], 3).await;
    let g = gate(&alice, &v2c).await;
    assert!(
        g.approvals.is_empty(),
        "approval of other content does not carry over"
    );
    // Requested changes block even with another approval.
    approve(&bob, &v2c, false).await.unwrap();
    approve(&dave, &v2c, true).await.unwrap();
    let g = gate(&alice, &v2c).await;
    assert!(
        g.problems.iter().any(|p| p.contains("requested changes")),
        "{:?}",
        g.problems
    );
}

#[tokio::test]
async fn revoked_reporters_and_bypasses_are_rejected_and_ungated_refs_are_unchanged() {
    let h = Harness::start(false).await;
    h.cluster.set_policy(GATED_ACL).unwrap();
    let alice = client(&h, &TestCluster::gh("alice")).await;
    let bob = client(&h, &TestCluster::gh("bob")).await;
    let ci = client(&h, &svc("ci")).await;
    let base = h.main_head().await;
    let cs = TestCluster::commit(&alice, &base, &[("x.txt", b"x\n")], &[], 1).await;
    for check in ["ci/test", "ci/lint"] {
        report(&ci, &cs, check, true).await.unwrap();
    }
    approve(&bob, &cs, true).await.unwrap();
    // The CI principal loses reporter rights: its earlier evidence no longer counts.
    h.cluster
        .set_policy(&GATED_ACL.replace(
            r#"check_reporters = ["service:ci"]"#,
            r#"check_reporters = ["service:agent"]"#,
        ))
        .unwrap();
    let e = land(&alice, "main", &cs).await.unwrap_err();
    assert!(is_gate_denial(&e), "{e:?}");
    h.cluster.set_policy(GATED_ACL).unwrap();

    // UpdateRef cannot bypass the gate: a fast-forward needs the same evidence, a
    // non-fast-forward is refused.
    let (_, v) = h.cluster.ref_head("main").await;
    let unvetted = TestCluster::commit(&alice, &base, &[("y.txt", b"y\n")], &[], 2).await;
    let e = error_from_status(
        &alice
            .refs()
            .update_ref(v1::UpdateRefRequest {
                name: "main".into(),
                expected_version: v,
                new_target: unvetted.as_bytes().to_vec(),
                allow_non_fast_forward: false,
            })
            .await
            .unwrap_err(),
    );
    assert!(is_gate_denial(&e), "{e:?}");
    // With full evidence the direct RPC path works too.
    let r = alice
        .refs()
        .update_ref(v1::UpdateRefRequest {
            name: "main".into(),
            expected_version: v,
            new_target: cs.as_bytes().to_vec(),
            allow_non_fast_forward: false,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(r.version, v + 1);
    let admin = client(&h, &TestCluster::gh("admin")).await;
    let e = error_from_status(
        &admin
            .refs()
            .update_ref(v1::UpdateRefRequest {
                name: "main".into(),
                expected_version: v + 1,
                new_target: base.as_bytes().to_vec(),
                allow_non_fast_forward: true,
            })
            .await
            .unwrap_err(),
    );
    assert!(is_gate_denial(&e), "{e:?}");

    // Refs without a gate keep their existing behavior.
    admin
        .refs()
        .create_ref(v1::CreateRefRequest {
            name: "dev".into(),
            target: base.as_bytes().to_vec(),
            reason: "test".into(),
        })
        .await
        .unwrap();
    let d = TestCluster::commit(&alice, &base, &[("d.txt", b"d\n")], &[], 4).await;
    land(&alice, "dev", &d).await.unwrap();
    let e = ci
        .write()
        .record_check(v1::RecordCheckRequest {
            r#ref: "dev".into(),
            revision: d.as_bytes().to_vec(),
            check: "ci/test".into(),
            passed: true,
            detail: String::new(),
            signature: Vec::new(),
        })
        .await
        .unwrap_err();
    assert_eq!(error_from_status(&e).code, ErrorCode::InvalidArgument);
    let g = alice
        .write()
        .get_land_gate(v1::GetLandGateRequest {
            r#ref: "dev".into(),
            head: d.as_bytes().to_vec(),
        })
        .await;
    // `d` is already on dev: nothing to evaluate, and no gate either way.
    assert!(g.map(|g| !g.into_inner().gated).unwrap_or(true));
}

/// T12: `scion review` shows the gate, records approvals and checks, and lands nothing.
#[tokio::test]
async fn review_command_reports_and_records_evidence() {
    let h = Harness::start(false).await;
    h.cluster.set_policy(GATED_ACL).unwrap();
    let alice_env = h.env_as("alice");
    let bob_env = h.env_as("bob");
    let mut ci_env = h.env_anon();
    ci_env
        .0
        .insert("SCION_TOKEN".into(), h.cluster.token_for(&svc("ci")));
    let wc = h.path("wc");
    let wcs = wc.to_str().unwrap();
    assert_eq!(scion(&alice_env, &["checkout", "main", wcs]).await.code, 0);
    std::fs::write(wc.join("review.txt"), b"v1\n").unwrap();
    let c = scion(
        &alice_env,
        &["-C", wcs, "--json", "commit", "-m", "review me"],
    )
    .await;
    assert_eq!(c.code, 0, "{}", c.stderr);
    let head = c.json()["data"]["changeset"].as_str().unwrap().to_owned();
    let main_before = h.main_head().await;

    let s = scion(&alice_env, &["--json", "review", &head]).await;
    assert_eq!(s.code, 0, "{}", s.stderr);
    let d = &s.json()["data"];
    assert_eq!(d["gated"], true);
    assert_eq!(d["satisfied"], false);
    assert_eq!(d["recorded"], "");
    assert_eq!(d["checks"][0]["state"], "missing");

    // Usage: a check needs a verdict; approve and check are exclusive.
    assert_eq!(
        scion(&ci_env, &["review", &head, "--check", "ci/test"])
            .await
            .code,
        2
    );
    assert_eq!(
        scion(
            &bob_env,
            &[
                "review",
                &head,
                "--approve",
                "--check",
                "ci/test",
                "--passed"
            ]
        )
        .await
        .code,
        2
    );
    // Policy still applies: alice cannot report checks.
    let r = scion(
        &alice_env,
        &["review", &head, "--check", "ci/test", "--passed"],
    )
    .await;
    assert_ne!(r.code, 0);

    for check in ["ci/test", "ci/lint"] {
        let r = scion(
            &ci_env,
            &[
                "review",
                &head,
                "--check",
                check,
                "--passed",
                "--detail",
                "https://ci/1",
            ],
        )
        .await;
        assert_eq!(r.code, 0, "{}", r.stderr);
    }
    let r = scion(
        &bob_env,
        &["review", &head, "--request-changes", "--comment", "nit"],
    )
    .await;
    assert_eq!(r.code, 0, "{}", r.stderr);
    assert!(r.text().contains("blocked"), "{}", r.text());
    assert!(r.text().contains("requested changes"), "{}", r.text());
    let r = scion(
        &bob_env,
        &["--json", "review", &head, "--approve", "--comment", "lgtm"],
    )
    .await;
    assert_eq!(r.code, 0, "{}", r.stderr);
    let d = &r.json()["data"];
    assert_eq!(d["recorded"], "approve");
    assert_eq!(d["satisfied"], true, "{d}");
    assert_eq!(d["checks"][0]["reporter"], "service:ci");
    assert_eq!(h.main_head().await, main_before, "review never lands");

    let l = scion(&alice_env, &["-C", wcs, "land", "--ref", "main"]).await;
    assert_eq!(l.code, 0, "{}", l.stderr);
    // An ungated ref reports as such.
    let r = scion(&alice_env, &["review", &head, "--ref", "dev"]).await;
    assert!(
        r.text().contains("not gated") || r.code != 0,
        "{}",
        r.text()
    );
}

/// Signed check attestations: with `reporter_keys` on the gate, an authorized reporter's
/// unsigned or forged result is refused, a result signed by `scion review --sign-key` counts,
/// and rotating the key in policy invalidates evidence signed with the old key.
#[tokio::test]
async fn signed_check_attestations_are_required_and_reverified() {
    use base64::Engine as _;
    let h = Harness::start(false).await;
    let seed = [42u8; 32];
    let key_file = h.path("ci.key");
    std::fs::write(&key_file, hex::encode(seed)).unwrap();
    // TOML tables must precede [admin]: append reporter_keys right after [refs.main].
    let with_keys = |key: [u8; 32]| {
        let b64 =
            base64::engine::general_purpose::STANDARD.encode(scion_auth::attest::public_key(&key));
        GATED_ACL.replace(
            "\n[admin]\n",
            &format!("\n[refs.main.reporter_keys]\n\"service:ci\" = \"{b64}\"\n\n[admin]\n"),
        )
    };
    h.cluster.set_policy(&with_keys(seed)).unwrap();

    let env = h.env_as("alice");
    let wc = h.path("wc");
    let wcs = wc.to_str().unwrap();
    assert_eq!(scion(&env, &["checkout", "main", wcs]).await.code, 0);
    std::fs::write(wc.join("signed.txt"), b"v1\n").unwrap();
    let c = scion(&env, &["-C", wcs, "--json", "commit", "-m", "signed"]).await;
    assert_eq!(c.code, 0, "{}", c.stderr);
    let head = ObjectId::parse_text(c.json()["data"]["changeset"].as_str().unwrap()).unwrap();

    let ci = client(&h, &svc("ci")).await;
    // Unsigned: refused even from an authorized reporter.
    assert_eq!(
        report(&ci, &head, "ci/test", true).await,
        Err(ErrorCode::PermissionDenied)
    );
    // Forged: signed by a different key.
    let forged = scion_auth::attest::sign(
        &[1u8; 32],
        &scion_core::attest::check_attestation(
            "test",
            "main",
            &head.to_text(),
            "ci/test",
            true,
            "",
        ),
    );
    let r = ci
        .write()
        .record_check(v1::RecordCheckRequest {
            r#ref: "main".into(),
            revision: head.as_bytes().to_vec(),
            check: "ci/test".into(),
            passed: true,
            detail: String::new(),
            signature: forged.to_vec(),
        })
        .await;
    assert_eq!(
        error_from_status(&r.unwrap_err()).code,
        ErrorCode::PermissionDenied
    );
    // A signature over different content (passed=false signed, passed=true sent) is refused.
    let flipped = scion_auth::attest::sign(
        &seed,
        &scion_core::attest::check_attestation(
            "test",
            "main",
            &head.to_text(),
            "ci/test",
            false,
            "",
        ),
    );
    let r = ci
        .write()
        .record_check(v1::RecordCheckRequest {
            r#ref: "main".into(),
            revision: head.as_bytes().to_vec(),
            check: "ci/test".into(),
            passed: true,
            detail: String::new(),
            signature: flipped.to_vec(),
        })
        .await;
    assert!(r.is_err());

    // The CI worker signs through the CLI.
    let mut ci_env = h.env_anon();
    ci_env
        .0
        .insert("SCION_TOKEN".into(), h.cluster.token_for(&svc("ci")));
    let ks = key_file.to_str().unwrap();
    for check in ["ci/test", "ci/lint"] {
        let o = scion(
            &ci_env,
            &[
                "review",
                &head.to_text(),
                "--check",
                check,
                "--passed",
                "--detail",
                "https://ci.example/run/1",
                "--sign-key",
                ks,
                "--repo",
                "test",
            ],
        )
        .await;
        assert_eq!(o.code, 0, "{}", o.stderr);
    }
    approve(&client(&h, &TestCluster::gh("bob")).await, &head, true)
        .await
        .unwrap();
    let alice = client(&h, &TestCluster::gh("alice")).await;
    let g = gate(&alice, &head).await;
    assert!(g.satisfied, "{:?}", g.problems);

    // Key rotation: evidence signed with the old key no longer counts.
    h.cluster.set_policy(&with_keys([9u8; 32])).unwrap();
    let g = gate(&alice, &head).await;
    assert!(!g.satisfied);
    assert!(
        g.problems
            .iter()
            .any(|p| p.contains("no result from an authorized reporter")),
        "{:?}",
        g.problems
    );
    assert!(
        land(&alice, "main", &head)
            .await
            .is_err_and(|e| is_gate_denial(&e))
    );
}
