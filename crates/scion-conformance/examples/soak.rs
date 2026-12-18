//! Sustained-load soak with fault injection and reconciliation (RESEARCH R6).
//!
//! ```text
//! soak [--backend memory|durable] [--servers N] [--writers N] [--duration-s N] [--rate N]
//!      [--land-batch N] [--op-deadline-s N] [--window-s N] [--seed N]
//!      [--event <seconds>:kill-server:<i>] [--event <seconds>:restart-server:<i>]
//!      [--event '<seconds>:sh:<command>'] [--json FILE] [--markdown FILE]
//! ```
//!
//! The cluster runs in process (`--servers` servers sharing one storage). `--backend durable`
//! uses `SCION_TEST_CRDB_URL` (which may list several CockroachDB nodes,
//! `postgresql://root@h1:p1,h2:p2,h3:p3/db`) and `SCION_TEST_S3_*`. Exit status 1 when any
//! acknowledged change was lost or duplicated.

use anyhow::{Context, Result, bail};
use scion_conformance::soak::{SoakAction, SoakEvent, SoakOpts, run_soak};
use scion_conformance::{Backend, ClusterOpts, TestCluster};
use serde_json::json;
use std::fmt::Write as _;
use std::time::Duration;

fn take(args: &mut Vec<String>, name: &str) -> Option<String> {
    let i = args.iter().position(|a| a == name)?;
    args.remove(i);
    (i < args.len()).then(|| args.remove(i))
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let servers: usize = take(&mut args, "--servers").map_or(Ok(1), |s| s.parse())?;
    let writers: usize = take(&mut args, "--writers").map_or(Ok(100), |s| s.parse())?;
    let duration: f64 = take(&mut args, "--duration-s").map_or(Ok(60.0), |s| s.parse())?;
    let rate: f64 = take(&mut args, "--rate").map_or(Ok(0.0), |s| s.parse())?;
    let land_batch: usize = take(&mut args, "--land-batch").map_or(Ok(64), |s| s.parse())?;
    let op_deadline: f64 = take(&mut args, "--op-deadline-s").map_or(Ok(120.0), |s| s.parse())?;
    let window: f64 = take(&mut args, "--window-s").map_or(Ok(30.0), |s| s.parse())?;
    let seed: u64 = take(&mut args, "--seed").map_or(Ok(1), |s| s.parse())?;
    let mut events = Vec::new();
    while let Some(e) = take(&mut args, "--event") {
        let (at, action) = e.split_once(':').context("--event <seconds>:<action>")?;
        let action = SoakAction::parse(action).with_context(|| format!("bad event {e}"))?;
        events.push(SoakEvent {
            at: Duration::from_secs_f64(at.parse().context("event seconds")?),
            action,
        });
    }
    events.sort_by_key(|e| e.at);
    let backend_name = take(&mut args, "--backend").unwrap_or_else(|| "memory".into());
    let json_out = take(&mut args, "--json");
    let md_out = take(&mut args, "--markdown");
    if !args.is_empty() {
        bail!("unexpected arguments {args:?} (see the module docs)");
    }
    let backend = match backend_name.as_str() {
        "memory" => Backend::Memory,
        "durable" if Backend::external_available() => Backend::External,
        "durable" => {
            bail!("--backend durable needs SCION_TEST_CRDB_URL and SCION_TEST_S3_ENDPOINT")
        }
        b => bail!("unknown backend {b}"),
    };
    let command = std::env::args().collect::<Vec<_>>().join(" ");
    let mut c = TestCluster::start(
        ClusterOpts::new(backend)
            .with_servers(servers)
            .with_daemon(false)
            .with_land_batch(land_batch),
    )
    .await;
    let r = run_soak(
        &mut c,
        SoakOpts {
            writers,
            duration: Duration::from_secs_f64(duration),
            rate,
            op_deadline: Duration::from_secs_f64(op_deadline),
            seed,
            events,
            window: Duration::from_secs_f64(window),
        },
    )
    .await;
    eprintln!(
        "soak: {} acked in {:.0}s ({:.1}/s offered {:.1}/s), failed {}, retries {}, failovers {}, \
         p50 {:.0} ms, p99 {:.0} ms, p99.9 {:.0} ms, lost {}, duplicates {}",
        r.acked,
        r.duration_s,
        r.throughput,
        r.offered_rate,
        r.failed_ops,
        r.retries,
        r.failovers,
        r.p50_ms,
        r.p99_ms,
        r.p999_ms,
        r.lost.len(),
        r.duplicates.len()
    );
    for e in &r.events {
        eprintln!("  event {e}");
    }
    for e in &r.errors {
        eprintln!("  error: {e}");
    }
    let out = json!({
        "command": command,
        "backend": backend_name,
        "land_batch_max": land_batch,
        "build": if cfg!(debug_assertions) { "debug" } else { "release" },
        "result": r,
        "reconciled": r.reconciled(),
    });
    let text = serde_json::to_string_pretty(&out)?;
    if let Some(f) = json_out {
        std::fs::write(&f, &text).with_context(|| format!("write {f}"))?;
    }
    if let Some(f) = md_out {
        let mut md = String::new();
        writeln!(md, "Command: `{command}`\n")?;
        writeln!(
            md,
            "Acked {} over {:.0} s ({:.1} lands/s; offered {:.1}/s). Failed operations {}, \
             retries {}, failovers {}. Latency p50 {:.0} ms, p99 {:.0} ms, p99.9 {:.0} ms, \
             max {:.0} ms. Ref advances {}. Lost {}, duplicates {}.\n",
            r.acked,
            r.duration_s,
            r.throughput,
            r.offered_rate,
            r.failed_ops,
            r.retries,
            r.failovers,
            r.p50_ms,
            r.p99_ms,
            r.p999_ms,
            r.max_ms,
            r.ref_advances,
            r.lost.len(),
            r.duplicates.len()
        )?;
        if !r.events.is_empty() {
            writeln!(md, "Events:\n")?;
            for e in &r.events {
                writeln!(md, "- {e}")?;
            }
            writeln!(md)?;
        }
        writeln!(md, "| Window start s | Acked | Lands/s | p50 ms | p99 ms |")?;
        writeln!(md, "| ---: | ---: | ---: | ---: | ---: |")?;
        for w in &r.windows {
            writeln!(
                md,
                "| {:.0} | {} | {:.1} | {:.0} | {:.0} |",
                w.start_s, w.acked, w.throughput, w.p50_ms, w.p99_ms
            )?;
        }
        std::fs::write(&f, md).with_context(|| format!("write {f}"))?;
    }
    if !r.reconciled() {
        std::process::exit(1);
    }
    Ok(())
}
