//! T8: find regressions, separate flakes, and land compensating reverts.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod agents_support;

use agents_support::{clock, cluster, land_files, repo};
use futures::FutureExt;
use futures::future::BoxFuture;
use scion_agents::ci::{
    CheckConfig, CheckResult, CiStore, Materializer, Outcome, ScionCheckout, Trigger, run_check,
};
use scion_agents::ops::Repo;
use scion_agents::regress::{
    Regression, RevertLanding, RevertProposal, find_regression, land_revert, last_passing,
    propose_revert,
};
use scion_core::{Clock, ObjectId};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// A checker that checks out the revision and runs `script` in it.
fn checker(
    r: &Repo,
    script: &'static str,
) -> impl Fn(ObjectId) -> BoxFuture<'static, Outcome> + Send + Sync + use<> {
    let client = r.client.clone();
    move |rev: ObjectId| {
        let client = client.clone();
        async move {
            let m = ScionCheckout { client };
            let dir = tempfile::tempdir().unwrap();
            let root = m
                .materialize("mono", &rev.to_text(), dir.path())
                .await
                .unwrap();
            let cfg = CheckConfig::new("t", &["/bin/sh", "-c", script], Duration::from_secs(30));
            run_check(&cfg, &root).await.outcome
        }
        .boxed()
    }
}

#[tokio::test]
async fn bad_change_followed_by_good_one_is_reverted_without_losing_the_good_one() {
    let c = cluster().await;
    let r = repo(&c, "alice").await;
    let l0 = land_files(&r, &[("app/ok", "yes\n"), ("lib/b", "1\n")]).await;
    let l1 = land_files(&r, &[("lib/b", "2\n")]).await;
    let bad = land_files(&r, &[("app/ok", "no\n"), ("app/extra", "bad\n")]).await;
    let good = land_files(&r, &[("docs/readme", "later work\n"), ("lib/b", "3\n")]).await;
    let history = vec![l0, l1, bad, good];
    let check = checker(&r, "grep -q yes app/ok");

    // Known-good history from recorded CI results narrows the range.
    let dir = tempfile::tempdir().unwrap();
    let ck: Arc<dyn Clock> = clock();
    let ci = CiStore::open(&dir.path().join("ci.jsonl"), ck).unwrap();
    let cfg = CheckConfig::new("t", &["true"], Duration::from_secs(1));
    ci.schedule(
        "e",
        "mono",
        &l1.to_text(),
        Trigger::Landed,
        std::slice::from_ref(&cfg),
    )
    .unwrap();
    let job = ci.next_job("w", Duration::from_secs(60)).unwrap().unwrap();
    ci.finish(CheckResult {
        key: job.key,
        outcome: Outcome::Passed,
        exit_code: Some(0),
        duration_ms: 1,
        log: String::new(),
        worker: "w".into(),
        token: job.token,
    })
    .unwrap();
    let known = last_passing(&ci, "mono", &history, &cfg);
    assert_eq!(known, Some(1));

    let found = find_regression(&history, &check, 2, known).await;
    let Regression::Found {
        last_passing,
        first_failing,
        probes,
    } = found
    else {
        panic!("{found:?}")
    };
    assert_eq!((last_passing, first_failing), (l1, bad));
    assert!(probes.iter().all(|(_, o)| o.len() == 2), "each probe reran");

    let (tip_before, v_before) = r.resolve_ref("main").await.unwrap();
    assert_eq!(tip_before, good);
    let RevertProposal::Ready {
        revert,
        onto,
        paths,
        ..
    } = propose_revert(&r, &bad, "main").await.unwrap()
    else {
        panic!("revert should apply cleanly")
    };
    assert_eq!(onto, good);
    assert_eq!(paths, vec!["app/extra".to_owned(), "app/ok".to_owned()]);
    // Policy checks run on the exact revert before it lands.
    let landed = land_revert(&r, &revert, "main", &check).await.unwrap();
    let RevertLanding::Landed(tip, v) = landed else {
        panic!("{landed:?}")
    };
    assert_eq!(v, v_before + 1);
    // History was extended, not rewritten: the old tip is an ancestor of the new one.
    assert!(r.is_ancestor(&good, &tip).await.unwrap());
    let files = r.snapshot(&tip).await.unwrap();
    assert_eq!(files["app/ok"], b"yes\n");
    assert!(!files.contains_key("app/extra"));
    assert_eq!(
        files["docs/readme"], b"later work\n",
        "later edit preserved"
    );
    assert_eq!(files["lib/b"], b"3\n", "later edit preserved");
    assert_eq!(check(tip).await, Outcome::Passed);
}

#[tokio::test]
async fn interacting_later_edit_requires_human_review() {
    let c = cluster().await;
    let r = repo(&c, "alice").await;
    let a0 = land_files(&r, &[("cfg/limits", "threshold=10\nretries=3\n")]).await;
    let bad = land_files(&r, &[("cfg/limits", "threshold=0\nretries=3\n")]).await;
    // A later change builds on the bad line.
    let later = land_files(&r, &[("cfg/limits", "threshold=0 # tuned\nretries=3\n")]).await;
    let check = checker(&r, "grep -q threshold=10 cfg/limits");
    let found = find_regression(&[a0, bad, later], &check, 1, None).await;
    assert!(
        matches!(found, Regression::Found { first_failing, .. } if first_failing == bad),
        "{found:?}"
    );
    let (tip, v) = r.resolve_ref("main").await.unwrap();
    match propose_revert(&r, &bad, "main").await.unwrap() {
        RevertProposal::NeedsReview {
            conflicts, reason, ..
        } => {
            assert_eq!(conflicts, vec!["cfg/limits".to_owned()]);
            assert!(reason.contains("interact"));
        }
        p => panic!("expected review, got {p:?}"),
    }
    assert_eq!(
        r.resolve_ref("main").await.unwrap(),
        (tip, v),
        "nothing landed"
    );
}

#[tokio::test]
async fn flaky_failures_are_not_blamed_on_a_change() {
    let c = cluster().await;
    let r = repo(&c, "alice").await;
    let a = land_files(&r, &[("f", "1\n")]).await;
    let b = land_files(&r, &[("f", "2\n")]).await;
    let n = Arc::new(AtomicUsize::new(0));
    let n2 = n.clone();
    // Fails every other run on every revision: a flaky check, not a regression.
    let flaky = move |_rev: ObjectId| {
        let k = n2.fetch_add(1, Ordering::SeqCst);
        async move {
            if k.is_multiple_of(2) {
                Outcome::Failed
            } else {
                Outcome::Passed
            }
        }
        .boxed()
    };
    let found = find_regression(&[a, b], &flaky, 3, None).await;
    assert!(
        matches!(&found, Regression::Flaky { revision, outcomes } if *revision == b && outcomes.len() == 3),
        "{found:?}"
    );
    // A reproducible failure with a passing tip is no regression at all.
    let pass = |_r: ObjectId| async { Outcome::Passed }.boxed();
    assert_eq!(
        find_regression(&[a, b], &pass, 2, None).await,
        Regression::None
    );
    let fail = |_r: ObjectId| async { Outcome::Failed }.boxed();
    assert_eq!(
        find_regression(&[a, b], &fail, 2, None).await,
        Regression::OutOfRange
    );
}

/// T15: renames and copies are recovered from a real diff.
#[tokio::test]
async fn renames_and_copies_between_revisions() {
    use scion_agents::renames::{Options, PairKind, detect};
    let c = cluster().await;
    let r = repo(&c, "alice").await;
    let body: String = (0..40).map(|i| format!("fn f{i}() {{}}\n")).collect();
    let a = land_files(
        &r,
        &[("src/old.rs", body.as_str()), ("src/keep.rs", "keep\n")],
    )
    .await;
    let mut edited = body.clone();
    edited.push_str("fn extra() {}\n");
    let b = r
        .commit(
            &a,
            &[
                ("src/old.rs".into(), None),
                ("src/new.rs".into(), Some(edited.into_bytes())),
                ("src/keep_copy.rs".into(), Some(b"keep\n".to_vec())),
                ("src/keep.rs".into(), Some(b"keep\nchanged\n".to_vec())),
            ],
            "Alice <a@x>",
            "move and copy",
        )
        .await
        .unwrap();
    let d = detect(&r, &a, &b, Options::default()).await.unwrap();
    let got: Vec<(&str, &str, PairKind)> = d
        .pairs
        .iter()
        .map(|p| (p.from.as_str(), p.to.as_str(), p.kind))
        .collect();
    assert_eq!(
        got,
        [
            ("src/keep.rs", "src/keep_copy.rs", PairKind::Copy),
            ("src/old.rs", "src/new.rs", PairKind::Rename),
        ]
    );
    assert!(d.added.is_empty() && d.deleted.is_empty(), "{d:?}");
    assert_eq!(d.modified, ["src/keep.rs"]);
}
