//! T1 smoke: every land-benchmark scenario reconciles at a small writer count.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use scion_conformance::landbench::{LevelOpts, Scenario, run_level};
use scion_conformance::{Backend, ClusterOpts, TestCluster};

#[tokio::test(flavor = "multi_thread")]
async fn every_scenario_reconciles_without_lost_or_duplicate_updates() {
    for scenario in Scenario::ALL {
        let c = TestCluster::start(
            ClusterOpts::new(Backend::Memory)
                .with_servers(2)
                .with_daemon(false),
        )
        .await;
        let r = run_level(
            &c,
            &LevelOpts {
                writers: 12,
                scenario,
                seed: 7,
                max_tries: 10_000,
                batched: false,
                prebuild: false,
            },
            "memory",
        )
        .await;
        assert!(r.ok(), "{scenario:?}: {r:?}");
        assert_eq!(r.acknowledged, 12);
        if scenario == Scenario::Dropped {
            assert!(r.dropped_responses >= 1, "a response was dropped: {r:?}");
        }
    }
}
