//! Concurrent-writer landing benchmark with lost-update detection (T1).
//!
//! ```text
//! land_writers [--levels 10,50,100,500,1000] [--max-writers N]
//!              [--scenarios independent,same-file,overlap,dropped]
//!              [--overlap-ceiling N] [--servers N] [--seed N] [--max-tries N] [--land-batch N]
//!              [--prebuild]
//!              [--backend memory|durable] [--json FILE] [--markdown FILE]
//! ```
//!
//! Every level runs on a fresh in-process cluster (`--servers` servers sharing one storage,
//! no daemon). `--backend durable` uses CockroachDB + S3 and needs `SCION_TEST_CRDB_URL` and
//! `SCION_TEST_S3_ENDPOINT` (see docs/testing.md). Levels above `--max-writers`, overlap
//! levels above `--overlap-ceiling` (each overlapping writer conflicts with all others, so
//! the cost is quadratic) and the backend not selected are reported as untested.
//! Exit status 1 when any level lost or duplicated an acknowledged change.

use anyhow::{Context, Result, bail};
use scion_conformance::landbench::{LevelOpts, LevelResult, Scenario, run_level};
use scion_conformance::{Backend, ClusterOpts, TestCluster};
use serde_json::json;
use std::fmt::Write as _;

fn take(args: &mut Vec<String>, name: &str) -> Option<String> {
    let i = args.iter().position(|a| a == name)?;
    args.remove(i);
    (i < args.len()).then(|| args.remove(i))
}

fn sh(cmd: &str, args: &[&str]) -> String {
    std::process::Command::new(cmd)
        .args(args)
        .output()
        .ok()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
        .unwrap_or_default()
}

fn hardware() -> serde_json::Value {
    let cpu = {
        let m = sh("sysctl", &["-n", "machdep.cpu.brand_string"]);
        if m.is_empty() {
            sh(
                "sh",
                &["-c", "grep -m1 'model name' /proc/cpuinfo | cut -d: -f2"],
            )
        } else {
            m
        }
    };
    let mem = sh("sysctl", &["-n", "hw.memsize"]);
    json!({
        "cpu": cpu,
        "cores": std::thread::available_parallelism().map(|n| n.get()).unwrap_or(0),
        "memory_bytes": mem.parse::<u64>().ok(),
        "os": format!("{} {}", sh("uname", &["-s"]), sh("uname", &["-r"])),
        "arch": std::env::consts::ARCH,
    })
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<()> {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let levels: Vec<usize> = take(&mut args, "--levels")
        .unwrap_or_else(|| "10,50,100,500,1000".into())
        .split(',')
        .map(|s| s.parse().context("bad --levels"))
        .collect::<Result<_>>()?;
    let max_writers: usize = take(&mut args, "--max-writers").map_or(Ok(1000), |s| s.parse())?;
    let overlap_ceiling: usize =
        take(&mut args, "--overlap-ceiling").map_or(Ok(100), |s| s.parse())?;
    let servers: usize = take(&mut args, "--servers").map_or(Ok(3), |s| s.parse())?;
    let land_batch: usize = take(&mut args, "--land-batch").map_or(Ok(1), |s| s.parse())?;
    let prebuild = match args.iter().position(|a| a == "--prebuild") {
        Some(i) => {
            args.remove(i);
            true
        }
        None => false,
    };
    let seed: u64 = take(&mut args, "--seed").map_or(Ok(1), |s| s.parse())?;
    let max_tries: u32 = take(&mut args, "--max-tries").map_or(Ok(100_000), |s| s.parse())?;
    let scenarios: Vec<Scenario> = take(&mut args, "--scenarios")
        .unwrap_or_else(|| "independent,same-file,overlap,dropped".into())
        .split(',')
        .map(|s| Scenario::parse(s).with_context(|| format!("unknown scenario {s}")))
        .collect::<Result<_>>()?;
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
    let mut results: Vec<LevelResult> = Vec::new();
    let mut untested: Vec<String> = Vec::new();
    for &scenario in &scenarios {
        for &n in &levels {
            let ceiling = if scenario == Scenario::Overlap {
                max_writers.min(overlap_ceiling)
            } else {
                max_writers
            };
            if n > ceiling {
                untested.push(format!(
                    "{} x{n} on {backend_name}: above the configured ceiling {ceiling}",
                    scenario.as_str()
                ));
                continue;
            }
            let c = TestCluster::start(
                ClusterOpts::new(backend.clone())
                    .with_servers(servers)
                    .with_daemon(false)
                    .with_land_batch(land_batch),
            )
            .await;
            let r = run_level(
                &c,
                &LevelOpts {
                    writers: n,
                    scenario,
                    seed,
                    max_tries,
                    batched: land_batch > 1,
                    prebuild,
                },
                backend.as_str(),
            )
            .await;
            eprintln!(
                "{:<12} {:>5} writers: {:>5} acked, {:>8.1} lands/s, p50 {:>8.1} ms (build {:>7.1}), p99 {:>8.1} ms, \
                 retries {}, conflicts {}, dropped {}, lost {}, duplicates {}",
                scenario.as_str(),
                n,
                r.acknowledged,
                r.throughput,
                r.p50_ms,
                r.build_p50_ms,
                r.p99_ms,
                r.retries,
                r.conflicts,
                r.dropped_responses,
                r.lost.len(),
                r.duplicates.len()
            );
            for e in &r.errors {
                eprintln!("  error: {e}");
            }
            results.push(r);
            drop(c);
        }
    }
    let other = if backend_name == "memory" {
        "durable"
    } else {
        "memory"
    };
    untested.push(format!(
        "every level on the {other} backend (not selected in this run)"
    ));
    let ok = results.iter().all(LevelResult::ok);
    let out = json!({
        "command": command,
        "backend": backend_name,
        "servers_sharing_storage": servers,
        "land_batch_max": land_batch,
        "prebuild": prebuild,
        "seed": seed,
        "hardware": hardware(),
        "build": if cfg!(debug_assertions) { "debug" } else { "release" },
        "results": results,
        "untested": untested,
        "all_reconciled": ok,
    });
    let text = serde_json::to_string_pretty(&out)?;
    println!("{text}");
    if let Some(f) = json_out {
        std::fs::write(&f, &text).with_context(|| format!("write {f}"))?;
    }
    if let Some(f) = md_out {
        let mut md = String::new();
        writeln!(
            md,
            "| Scenario | Writers | Acked | Lands/s | p50 ms | p95 ms | p99 ms | Retries | Conflicts | Dropped | Lost | Dup |"
        )?;
        writeln!(
            md,
            "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
        )?;
        for r in &results {
            writeln!(
                md,
                "| {} | {} | {} | {:.1} | {:.1} | {:.1} | {:.1} | {} | {} | {} | {} | {} |",
                r.scenario.as_str(),
                r.writers,
                r.acknowledged,
                r.throughput,
                r.p50_ms,
                r.p95_ms,
                r.p99_ms,
                r.retries,
                r.conflicts,
                r.dropped_responses,
                r.lost.len(),
                r.duplicates.len()
            )?;
        }
        std::fs::write(&f, md).with_context(|| format!("write {f}"))?;
    }
    if !ok {
        std::process::exit(1);
    }
    Ok(())
}
