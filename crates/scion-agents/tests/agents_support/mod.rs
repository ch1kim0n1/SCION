//! Shared helpers for scion-agents integration tests.
#![allow(dead_code, clippy::expect_used, clippy::unwrap_used)]

use scion_agents::ops::Repo;
use scion_conformance::{Backend, ClusterOpts, TestCluster, Via};
use scion_core::{ManualClock, ObjectId};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

/// A one-server in-memory cluster without a daemon.
pub async fn cluster() -> TestCluster {
    TestCluster::start(ClusterOpts::new(Backend::Memory).with_daemon(false)).await
}

/// A cluster on CockroachDB + S3 when the external gates are set, else in memory.
pub async fn durable_or_memory_cluster() -> (TestCluster, &'static str) {
    let b = if Backend::external_available() {
        Backend::External
    } else {
        Backend::Memory
    };
    let name = b.as_str();
    (
        TestCluster::start(ClusterOpts::new(b).with_daemon(false)).await,
        name,
    )
}

/// A [`Repo`] for `login` (a `github:` principal in the default ACL's `eng` group).
pub async fn repo(c: &TestCluster, login: &str) -> Repo {
    Repo::new(c.client(Via::Server, &TestCluster::gh(login)).await)
}

/// Commit `files` on `main`'s tip and land it; returns the landed result.
pub async fn land_files(r: &Repo, files: &[(&str, &str)]) -> ObjectId {
    let (tip, _) = r.resolve_ref("main").await.unwrap();
    let cs = r
        .commit(
            &tip,
            &files
                .iter()
                .map(|(p, c)| ((*p).to_owned(), Some(c.as_bytes().to_vec())))
                .collect::<Vec<_>>(),
            "Test <t@example.com>",
            "seed",
        )
        .await
        .unwrap();
    r.land("main", &cs).await.unwrap().0
}

pub fn clock() -> Arc<ManualClock> {
    ManualClock::new(SystemTime::UNIX_EPOCH + Duration::from_secs(2_000_000_000))
}
