//! T7: repair merge conflicts with bounded retries and escalation.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod agents_support;

use agents_support::{cluster, land_files, repo};
use futures::FutureExt;
use futures::future::BoxFuture;
use scion_agents::ci::Outcome;
use scion_agents::ops::Repo;
use scion_agents::repair::{
    AppendResolver, ConflictInput, RepairOutcome, Resolution, Resolver, land_with_repair,
};
use scion_core::ObjectId;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const CFG: &str = "app/config";

async fn change(r: &Repo, parent: &ObjectId, content: &str) -> ObjectId {
    r.commit(
        parent,
        &[(CFG.to_owned(), Some(content.as_bytes().to_vec()))],
        "Agent <a@example.com>",
        "enable feature b",
    )
    .await
    .unwrap()
}

/// Passes when every `lines` is present in the candidate's config.
fn has_lines(
    r: &Repo,
    lines: &'static [&'static str],
) -> impl Fn(ObjectId) -> BoxFuture<'static, Outcome> + Send + Sync + use<> {
    let r = r.clone();
    move |rev: ObjectId| {
        let r = r.clone();
        async move {
            let got = r.read(&rev, CFG).await.unwrap().unwrap_or_default();
            let got = String::from_utf8_lossy(&got).into_owned();
            if lines.iter().all(|l| got.lines().any(|g| g == *l)) {
                Outcome::Passed
            } else {
                Outcome::Failed
            }
        }
        .boxed()
    }
}

/// Lands a competing change on `main` the first `n` times it is asked to resolve.
struct MovingTarget {
    repo: Repo,
    lines: Vec<&'static str>,
    calls: AtomicUsize,
}

impl Resolver for MovingTarget {
    fn resolve<'a>(&'a self, c: &'a ConflictInput) -> BoxFuture<'a, Resolution> {
        async move {
            let k = self.calls.fetch_add(1, Ordering::SeqCst);
            if let Some(line) = self.lines.get(k) {
                let (tip, _) = self.repo.resolve_ref("main").await.unwrap();
                let cur = self.repo.read(&tip, CFG).await.unwrap().unwrap();
                let mut next = cur.clone();
                next.extend_from_slice(format!("{line}\n").as_bytes());
                let cs = self
                    .repo
                    .commit(
                        &tip,
                        &[(CFG.to_owned(), Some(next))],
                        "Other <o@x>",
                        "other",
                    )
                    .await
                    .unwrap();
                self.repo.land("main", &cs).await.unwrap();
            }
            AppendResolver.resolve(c).await
        }
        .boxed()
    }
}

#[tokio::test]
async fn competing_appends_are_repaired_and_both_behaviors_survive() {
    let c = cluster().await;
    let r = repo(&c, "alice").await;
    let base = land_files(&r, &[(CFG, "name=app\n")]).await;
    land_files(&r, &[(CFG, "name=app\nfeature_a=on\n")]).await;
    let mine = change(&r, &base, "name=app\nfeature_b=on\n").await;
    let check = has_lines(&r, &["name=app", "feature_a=on", "feature_b=on"]);
    let out = land_with_repair(
        &r,
        "main",
        mine,
        "enable feature b",
        &AppendResolver,
        &check,
        3,
    )
    .await
    .unwrap();
    let RepairOutcome::Landed {
        result, repairs, ..
    } = out
    else {
        panic!("{out:?}")
    };
    assert_eq!(repairs, 1);
    assert_eq!(
        r.read(&result, CFG).await.unwrap().unwrap(),
        b"name=app\nfeature_a=on\nfeature_b=on\n"
    );
}

#[tokio::test]
async fn a_moving_target_is_revalidated_until_it_lands() {
    let c = cluster().await;
    let r = repo(&c, "alice").await;
    let base = land_files(&r, &[(CFG, "name=app\n")]).await;
    land_files(&r, &[(CFG, "name=app\nfeature_a=on\n")]).await;
    let mine = change(&r, &base, "name=app\nfeature_b=on\n").await;
    // While the first repair is in flight, someone lands feature_c.
    let resolver = MovingTarget {
        repo: r.clone(),
        lines: vec!["feature_c=on"],
        calls: AtomicUsize::new(0),
    };
    let check = has_lines(&r, &["feature_a=on", "feature_b=on"]);
    let out = land_with_repair(&r, "main", mine, "enable feature b", &resolver, &check, 3)
        .await
        .unwrap();
    let RepairOutcome::Landed {
        result, repairs, ..
    } = out
    else {
        panic!("{out:?}")
    };
    assert_eq!(repairs, 2, "revalidated against the moved tip");
    let got = String::from_utf8(r.read(&result, CFG).await.unwrap().unwrap()).unwrap();
    for l in ["feature_a=on", "feature_b=on", "feature_c=on"] {
        assert!(got.contains(l), "{got}");
    }
}

#[tokio::test]
async fn ambiguity_exhaustion_and_failed_checks_escalate_without_touching_main() {
    let c = cluster().await;
    let r = repo(&c, "alice").await;
    let base = land_files(&r, &[(CFG, "name=app\n")]).await;
    land_files(&r, &[(CFG, "name=web\n")]).await;
    let (tip, v) = r.resolve_ref("main").await.unwrap();
    let mine = change(&r, &base, "name=api\n").await;
    let ok = |_r: ObjectId| async { Outcome::Passed }.boxed();
    let out = land_with_repair(&r, "main", mine, "rename to api", &AppendResolver, &ok, 3)
        .await
        .unwrap();
    let RepairOutcome::Escalated(e) = out else {
        panic!("{out:?}")
    };
    assert!(e.reason.contains("ambiguous"), "{}", e.reason);
    assert_eq!(e.conflicts.len(), 1);
    let cf = &e.conflicts[0];
    assert_eq!(cf.path, CFG);
    assert_eq!(cf.base.as_deref(), Some(&b"name=app\n"[..]));
    let sides = [cf.ours.clone().unwrap(), cf.theirs.clone().unwrap()];
    assert!(sides.contains(&b"name=web\n".to_vec()) && sides.contains(&b"name=api\n".to_vec()));
    assert_eq!(r.resolve_ref("main").await.unwrap(), (tip, v));

    // Exhausted attempts: the target keeps moving.
    let base2 = land_files(&r, &[(CFG, "x=1\n")]).await;
    land_files(&r, &[(CFG, "x=1\ny=1\n")]).await;
    let mine = change(&r, &base2, "x=1\nz=1\n").await;
    let resolver = MovingTarget {
        repo: r.clone(),
        lines: vec!["w=1", "v=1", "u=1"],
        calls: AtomicUsize::new(0),
    };
    let out = land_with_repair(&r, "main", mine, "add z", &resolver, &ok, 2)
        .await
        .unwrap();
    let RepairOutcome::Escalated(e) = out else {
        panic!("{out:?}")
    };
    assert_eq!(e.attempts, 2);
    assert!(e.reason.contains("exhausted"), "{}", e.reason);
    assert!(e.candidate.is_some());
    assert_eq!(e.diff, vec![CFG.to_owned()]);
    assert_eq!(e.checks, Some(Outcome::Passed));

    // Failing checks on the repaired candidate stop the repair with evidence.
    let base3 = land_files(&r, &[(CFG, "k=1\n")]).await;
    land_files(&r, &[(CFG, "k=1\nl=1\n")]).await;
    let (tip, v) = r.resolve_ref("main").await.unwrap();
    let mine = change(&r, &base3, "k=1\nm=1\n").await;
    let never = Arc::new(|_r: ObjectId| async { Outcome::Failed }.boxed());
    let out = land_with_repair(&r, "main", mine, "add m", &AppendResolver, &*never, 3)
        .await
        .unwrap();
    let RepairOutcome::Escalated(e) = out else {
        panic!("{out:?}")
    };
    assert_eq!(e.checks, Some(Outcome::Failed));
    assert!(e.candidate.is_some());
    assert_eq!(
        r.resolve_ref("main").await.unwrap(),
        (tip, v),
        "main untouched"
    );
}
