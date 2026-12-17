//! T4: agents run in isolated sparse workspaces bound to a base, scope, identity and budget.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod agents_support;

use agents_support::{cluster, land_files, repo};
use futures::FutureExt;
use futures::future::BoxFuture;
use scion_agents::ops::Repo;
use scion_agents::workspace::{
    Agent, AttemptOutcome, AttemptSpec, Budget, CommandAgent, Connect, LocalProvider,
    WorkerProvider,
};
use scion_conformance::{TestCluster, Via};
use scion_core::{ObjectId, Principal};
use scion_proto::ScionClient;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Barrier;
use tokio_util::sync::CancellationToken;

const ACL: &str = r#"version = 1

[groups]
eng = ["github:alice", "service:agent", "service:ci", "github:admin"]

[[paths]]
prefix = "/"
read = ["group:eng"]
write = ["github:alice", "github:admin"]

[[paths]]
prefix = "/a"
write = ["service:agent", "github:alice", "github:admin"]

[[paths]]
prefix = "/b"
write = ["service:ci", "github:alice", "github:admin"]

[[paths]]
prefix = "/shared"
write = ["service:agent", "service:ci", "github:alice", "github:admin"]

[refs."*"]
update = ["group:eng"]
force = ["github:admin"]

[admin]
refs = ["github:admin"]
"#;

/// Writes `files` (relative path, content), then optionally waits.
struct WriteAgent {
    files: Vec<(String, String)>,
    then: Option<Arc<Barrier>>,
    sleep: Option<Duration>,
}

impl Agent for WriteAgent {
    fn run<'a>(
        &'a self,
        dir: &'a Path,
        _spec: &'a AttemptSpec,
    ) -> BoxFuture<'a, Result<String, String>> {
        async move {
            for (p, c) in &self.files {
                let f = dir.join(p);
                std::fs::create_dir_all(f.parent().unwrap()).unwrap();
                std::fs::write(&f, c).unwrap();
            }
            if let Some(b) = &self.then {
                b.wait().await;
                // The other worker has written its files by now: ours are untouched.
                for (p, c) in &self.files {
                    let got = std::fs::read_to_string(dir.join(p)).unwrap();
                    if &got != c {
                        return Err(format!("{p} was overwritten: {got:?}"));
                    }
                }
            }
            if let Some(d) = self.sleep {
                tokio::time::sleep(d).await;
            }
            Ok("done".into())
        }
        .boxed()
    }
}

fn agent(files: &[(&str, &str)]) -> WriteAgent {
    WriteAgent {
        files: files
            .iter()
            .map(|(p, c)| ((*p).into(), (*c).into()))
            .collect(),
        then: None,
        sleep: None,
    }
}

struct Env {
    cluster: TestCluster,
    base: ObjectId,
    alice: Repo,
    provider: Arc<LocalProvider>,
    _dirs: (tempfile::TempDir, tempfile::TempDir),
}

async fn env() -> Env {
    let cluster = cluster().await;
    cluster.set_policy(ACL).unwrap();
    let alice = repo(&cluster, "alice").await;
    let base = land_files(
        &alice,
        &[
            ("a/lib.rs", "a\n"),
            ("b/lib.rs", "b\n"),
            ("shared/x.txt", "base\n"),
            ("secret/plan", "outside every scope\n"),
        ],
    )
    .await;
    let mut clients: BTreeMap<String, ScionClient> = BTreeMap::new();
    for id in ["agent", "ci"] {
        clients.insert(
            id.into(),
            cluster
                .client(Via::Server, &Principal::Service(id.into()))
                .await,
        );
    }
    let clients = Arc::new(clients);
    let connect: Connect = Arc::new(move |id: &str| {
        let c = clients.get(id).cloned();
        let id = id.to_owned();
        async move { c.ok_or(format!("no identity {id}")) }.boxed()
    });
    let (scratch, diag) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let provider = Arc::new(LocalProvider {
        scratch: scratch.path().to_path_buf(),
        diagnostics: diag.path().to_path_buf(),
        connect,
    });
    Env {
        cluster,
        base,
        alice,
        provider,
        _dirs: (scratch, diag),
    }
}

fn spec(e: &Env, task: &str, scope: &[&str], identity: &str) -> AttemptSpec {
    AttemptSpec {
        task: task.into(),
        attempt: 1,
        base: e.base.to_text(),
        scope: scope.iter().map(|s| (*s).to_owned()).collect(),
        identity: identity.into(),
        budget: Budget::default(),
        message: format!("{task} by {identity}"),
    }
}

fn submitted(o: &AttemptOutcome) -> ObjectId {
    match o {
        AttemptOutcome::Submitted { changeset } => ObjectId::parse_text(changeset).unwrap(),
        o => panic!("expected a submission, got {o:?}"),
    }
}

#[tokio::test]
async fn concurrent_workers_cannot_touch_each_others_files() {
    let e = env().await;
    let barrier = Arc::new(Barrier::new(2));
    let a = WriteAgent {
        then: Some(barrier.clone()),
        ..agent(&[("shared/x.txt", "from agent\n"), ("a/lib.rs", "a2\n")])
    };
    let b = WriteAgent {
        then: Some(barrier.clone()),
        ..agent(&[("shared/x.txt", "from ci\n"), ("b/lib.rs", "b2\n")])
    };
    let (ra, rb) = tokio::join!(
        e.provider.run_attempt(
            spec(&e, "t-a", &["a", "shared"], "agent"),
            Arc::new(a),
            CancellationToken::new()
        ),
        e.provider.run_attempt(
            spec(&e, "t-b", &["b", "shared"], "ci"),
            Arc::new(b),
            CancellationToken::new()
        ),
    );
    let (ca, cb) = (submitted(&ra.outcome), submitted(&rb.outcome));
    assert_ne!(ca, cb);
    let fa = e.alice.snapshot(&ca).await.unwrap();
    let fb = e.alice.snapshot(&cb).await.unwrap();
    assert_eq!(fa["shared/x.txt"], b"from agent\n");
    assert_eq!(fb["shared/x.txt"], b"from ci\n");
    assert_eq!(fa["b/lib.rs"], b"b\n", "worker a never saw worker b's edit");
    assert_eq!(fb["a/lib.rs"], b"a\n");
    // Sparse: neither workspace materialized paths outside its scope.
    assert_eq!(
        ra.changed,
        vec!["a/lib.rs".to_owned(), "shared/x.txt".to_owned()]
    );
    // Submissions are revisions on the server, not landed changes.
    assert_eq!(e.alice.resolve_ref("main").await.unwrap().0, e.base);
    // Temporary checkouts are gone; diagnostics remain.
    assert_eq!(std::fs::read_dir(&e.provider.scratch).unwrap().count(), 0);
    assert!(ra.diagnostics.join("report.json").exists());
    assert_eq!(
        std::fs::read_to_string(ra.diagnostics.join("files/shared/x.txt")).unwrap(),
        "from agent\n"
    );
    drop(e.cluster);
}

#[tokio::test]
async fn writes_beyond_scope_or_authority_are_rejected() {
    let e = env().await;
    // Outside the sparse scope: rejected before anything is submitted.
    let r = e
        .provider
        .run_attempt(
            spec(&e, "escape", &["a"], "agent"),
            Arc::new(agent(&[("a/lib.rs", "ok\n"), ("secret/plan", "pwned\n")])),
            CancellationToken::new(),
        )
        .await;
    assert!(
        matches!(&r.outcome, AttemptOutcome::Rejected { reason } if reason.contains("outside the scope")),
        "{:?}",
        r.outcome
    );
    assert_eq!(r.out_of_scope, vec!["secret/plan".to_owned()]);
    assert!(r.preserved.is_none());
    // Inside the scope but beyond the identity's authority: the server refuses the write.
    let r = e
        .provider
        .run_attempt(
            spec(&e, "authority", &["b"], "agent"),
            Arc::new(agent(&[("b/lib.rs", "agent may not write b\n")])),
            CancellationToken::new(),
        )
        .await;
    assert!(
        matches!(&r.outcome, AttemptOutcome::Rejected { reason } if reason.contains("PERMISSION_DENIED") || reason.contains("denied")),
        "{:?}",
        r.outcome
    );
    // Over budget: rejected.
    let mut s = spec(&e, "budget", &["a"], "agent");
    s.budget.max_changed_files = 1;
    let r = e
        .provider
        .run_attempt(
            s,
            Arc::new(agent(&[("a/1", "1"), ("a/2", "2")])),
            CancellationToken::new(),
        )
        .await;
    assert!(matches!(&r.outcome, AttemptOutcome::Rejected { reason } if reason.contains("budget")));
    assert_eq!(e.alice.resolve_ref("main").await.unwrap().0, e.base);
}

#[tokio::test]
async fn timeouts_and_cancellation_preserve_work_and_diagnostics() {
    let e = env().await;
    let mut s = spec(&e, "slow", &["a"], "agent");
    s.budget.timeout_ms = 300;
    let r = e
        .provider
        .run_attempt(
            s,
            Arc::new(WriteAgent {
                sleep: Some(Duration::from_secs(60)),
                ..agent(&[("a/lib.rs", "half done\n")])
            }),
            CancellationToken::new(),
        )
        .await;
    assert_eq!(r.outcome, AttemptOutcome::TimedOut);
    let wip = ObjectId::parse_text(r.preserved.as_deref().unwrap()).unwrap();
    assert_eq!(
        e.alice.read(&wip, "a/lib.rs").await.unwrap().unwrap(),
        b"half done\n"
    );
    assert!(r.diagnostics.join("report.json").exists());

    // A real process is killed when the attempt is cancelled.
    let cancel = CancellationToken::new();
    let c2 = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        c2.cancel();
    });
    let started = std::time::Instant::now();
    let r = e
        .provider
        .run_attempt(
            spec(&e, "cancel-me", &["a"], "agent"),
            Arc::new(CommandAgent {
                argv: vec![
                    "/bin/sh".into(),
                    "-c".into(),
                    "printf 'partial\\n' > a/lib.rs && exec sleep 30".into(),
                ],
            }),
            cancel,
        )
        .await;
    assert!(started.elapsed() < Duration::from_secs(20));
    assert_eq!(r.outcome, AttemptOutcome::Cancelled);
    let wip = ObjectId::parse_text(r.preserved.as_deref().unwrap()).unwrap();
    assert_eq!(
        e.alice.read(&wip, "a/lib.rs").await.unwrap().unwrap(),
        b"partial\n"
    );
    let report: serde_json::Value =
        serde_json::from_slice(&std::fs::read(r.diagnostics.join("report.json")).unwrap()).unwrap();
    assert_eq!(report["outcome"]["outcome"], "cancelled");
    assert_eq!(std::fs::read_dir(&e.provider.scratch).unwrap().count(), 0);
}
