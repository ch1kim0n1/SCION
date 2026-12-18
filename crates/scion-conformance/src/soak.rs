//! Sustained-load soak with fault events and full reconciliation (RESEARCH R6, M2 exit check).
//!
//! [`run_soak`] runs `writers` clients for `duration`. Each writer repeatedly creates a new
//! file on the current tip of `main` and lands it, paced so the whole run offers `rate` lands
//! per second (0: as fast as possible). A writer rotates to the next server when one is
//! unavailable and retries a retryable failure until `op_deadline`; a Land is always retried
//! with the same head and change id, so a response lost in a failover must come back as the
//! recorded result instead of landing twice.
//!
//! Timed [`SoakEvent`]s inject faults while the load runs: kill or restart a server, or run a
//! shell command (for example `docker kill` of a CockroachDB node).
//!
//! At the end every acknowledged change is reconciled: the `landed` row must name the
//! acknowledged head, the file must hold exactly the writer's token, and the ref must not have
//! advanced more often than lands were acknowledged.

// Benchmark harness: a broken cluster aborts the run, as in cluster.rs.
#![allow(clippy::expect_used)]

use crate::TestCluster;
use crate::landbench::{create, read, tip};
use futures::StreamExt;
use scion_core::{ChangeId, ErrorCode, ObjectId, Principal};
use scion_object::RefName;
use scion_proto::{ScionClient, error_from_status, v1};
use serde::Serialize;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// A fault injected at `at` after the start.
#[derive(Clone, Debug, Serialize)]
pub struct SoakEvent {
    /// Offset from the start of the load.
    pub at: Duration,
    /// What to do.
    pub action: SoakAction,
}

/// A fault action.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum SoakAction {
    /// Stop in-process server `i` (storage survives).
    KillServer(usize),
    /// Restart in-process server `i` on the same address.
    RestartServer(usize),
    /// Run `sh -c <command>`.
    Shell(String),
}

impl SoakAction {
    /// Parse `kill-server:<i>`, `restart-server:<i>` or `sh:<command>`.
    pub fn parse(s: &str) -> Option<SoakAction> {
        let (k, v) = s.split_once(':')?;
        match k {
            "kill-server" => v.parse().ok().map(SoakAction::KillServer),
            "restart-server" => v.parse().ok().map(SoakAction::RestartServer),
            "sh" => Some(SoakAction::Shell(v.to_owned())),
            _ => None,
        }
    }
}

/// Soak parameters.
#[derive(Clone, Debug)]
pub struct SoakOpts {
    /// Concurrent writers.
    pub writers: usize,
    /// How long new operations are started.
    pub duration: Duration,
    /// Offered lands per second over all writers (0: closed loop).
    pub rate: f64,
    /// Give up one operation after this long (it is then counted as failed, not lost).
    pub op_deadline: Duration,
    /// Seed for tokens and change ids.
    pub seed: u64,
    /// Faults, in time order.
    pub events: Vec<SoakEvent>,
    /// Width of a reporting window.
    pub window: Duration,
}

/// One reporting window.
#[derive(Clone, Debug, Default, Serialize)]
pub struct SoakWindow {
    /// Window start, seconds from the start of the load.
    pub start_s: f64,
    /// Lands acknowledged in the window.
    pub acked: usize,
    /// Acknowledged lands per second.
    pub throughput: f64,
    /// Median latency of one operation (create plus land), ms.
    pub p50_ms: f64,
    /// 99th percentile, ms.
    pub p99_ms: f64,
}

/// What a soak measured.
#[derive(Clone, Debug, Default, Serialize)]
pub struct SoakResult {
    /// Writers.
    pub writers: usize,
    /// Servers.
    pub servers: usize,
    /// Planned load duration, seconds.
    pub duration_s: f64,
    /// Offered rate (0: closed loop).
    pub offered_rate: f64,
    /// Wall time until the last operation finished, seconds.
    pub wall_s: f64,
    /// Acknowledged lands.
    pub acked: usize,
    /// Operations that failed or passed their deadline (never acknowledged).
    pub failed_ops: usize,
    /// Retries of retryable failures.
    pub retries: u64,
    /// Server switches after an unavailable server.
    pub failovers: u64,
    /// Acknowledged lands per second over the planned duration.
    pub throughput: f64,
    /// Latency percentiles over the run, ms.
    pub p50_ms: f64,
    /// 99th percentile.
    pub p99_ms: f64,
    /// 99.9th percentile.
    pub p999_ms: f64,
    /// Maximum.
    pub max_ms: f64,
    /// Ref versions consumed.
    pub ref_advances: u64,
    /// Per-window throughput and latency.
    pub windows: Vec<SoakWindow>,
    /// Events as executed, with their outcome.
    pub events: Vec<String>,
    /// Acknowledged changes missing from the final state.
    pub lost: Vec<String>,
    /// Changes applied more than once, or ref advances beyond the acknowledgements.
    pub duplicates: Vec<String>,
    /// Up to 10 distinct failure messages.
    pub errors: Vec<String>,
}

impl SoakResult {
    /// True when nothing acknowledged was lost or duplicated.
    pub fn reconciled(&self) -> bool {
        self.lost.is_empty() && self.duplicates.is_empty()
    }
}

struct Ack {
    path: String,
    token: String,
    change_id: Vec<u8>,
    head: ObjectId,
    done_at: Duration,
    latency: Duration,
}

#[derive(Default)]
struct WriterOut {
    acks: Vec<Ack>,
    failed: usize,
    retries: u64,
    failovers: u64,
    errors: Vec<String>,
}

fn op_change_id(seed: u64, w: usize, k: u64) -> Vec<u8> {
    let h = blake3::hash(format!("soak {seed} {w} {k}").as_bytes());
    h.as_bytes()[..16].to_vec()
}

/// Spread files over 64 directories so no directory grows without bound.
fn op_path(w: usize, k: u64) -> String {
    format!("soak/d{:02}/w{w:04}-{k:07}.txt", (w as u64 * 7 + k) % 64)
}

/// Retry `f` on retryable failures until `deadline`, rotating servers on UNAVAILABLE.
async fn with_retry<T, F, Fut>(
    clients: &[ScionClient],
    cur: &mut usize,
    out: &mut WriterOut,
    deadline: Instant,
    mut f: F,
) -> Result<T, String>
where
    F: FnMut(ScionClient) -> Fut,
    Fut: std::future::Future<Output = Result<T, tonic::Status>>,
{
    let mut backoff = Duration::from_millis(5);
    loop {
        match f(clients[*cur % clients.len()].clone()).await {
            Ok(v) => return Ok(v),
            Err(s) => {
                let e = error_from_status(&s);
                if !e.retryable() || Instant::now() >= deadline {
                    return Err(format!("{e}"));
                }
                if e.code == ErrorCode::Unavailable && clients.len() > 1 {
                    *cur += 1;
                    out.failovers += 1;
                }
                out.retries += 1;
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_millis(500));
            }
        }
    }
}

async fn writer(clients: Vec<ScionClient>, o: Arc<SoakOpts>, w: usize, t0: Instant) -> WriterOut {
    let mut out = WriterOut::default();
    let mut cur = w;
    let stop = t0 + o.duration;
    for k in 0u64.. {
        if o.rate > 0.0 {
            let slot = (k as f64 * o.writers as f64 + w as f64) / o.rate;
            let at = t0 + Duration::from_secs_f64(slot);
            if at >= stop {
                break;
            }
            tokio::time::sleep_until(at.into()).await;
        } else if Instant::now() >= stop {
            break;
        }
        let began = Instant::now();
        let deadline = began + o.op_deadline;
        let path = op_path(w, k);
        let token = format!("soak {} w{w} k{k}\n", o.seed);
        let cid = op_change_id(o.seed, w, k);
        let head = match with_retry(&clients, &mut cur, &mut out, deadline, |c| {
            let (path, token, cid) = (path.clone(), token.clone(), cid.clone());
            async move {
                let base = tip(&c).await?;
                create(&c, &base, &path, token.as_bytes(), cid).await
            }
        })
        .await
        {
            Ok(h) => h,
            Err(e) => {
                out.failed += 1;
                note(&mut out.errors, format!("create: {e}"));
                continue;
            }
        };
        let landed = with_retry(&clients, &mut cur, &mut out, deadline, |c| async move {
            c.write()
                .land(v1::LandRequest {
                    r#ref: "main".into(),
                    head: head.as_bytes().to_vec(),
                    allow_empty: false,
                })
                .await
                .map(|_| ())
        })
        .await;
        match landed {
            Ok(()) => out.acks.push(Ack {
                path,
                token,
                change_id: cid,
                head,
                done_at: t0.elapsed(),
                latency: began.elapsed(),
            }),
            Err(e) => {
                out.failed += 1;
                note(&mut out.errors, format!("land: {e}"));
            }
        }
    }
    out
}

fn note(errors: &mut Vec<String>, e: String) {
    if errors.len() < 10 && !errors.contains(&e) {
        errors.push(e);
    }
}

fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let i = ((p / 100.0) * (sorted.len() - 1) as f64).round() as usize;
    sorted[i.min(sorted.len() - 1)]
}

async fn run_event(c: &mut TestCluster, a: &SoakAction) -> String {
    match a {
        SoakAction::KillServer(i) => {
            c.kill_server(*i).await;
            "ok".into()
        }
        SoakAction::RestartServer(i) => {
            c.restart_server(*i).await;
            "ok".into()
        }
        SoakAction::Shell(cmd) => {
            let cmd = cmd.clone();
            match tokio::task::spawn_blocking(move || {
                std::process::Command::new("sh")
                    .arg("-c")
                    .arg(&cmd)
                    .output()
            })
            .await
            {
                Ok(Ok(o)) if o.status.success() => "ok".into(),
                Ok(Ok(o)) => format!(
                    "exit {:?}: {}",
                    o.status.code(),
                    String::from_utf8_lossy(&o.stderr).trim()
                ),
                Ok(Err(e)) => format!("spawn failed: {e}"),
                Err(e) => format!("join failed: {e}"),
            }
        }
    }
}

/// Run a soak on `c` and reconcile it.
pub async fn run_soak(c: &mut TestCluster, o: SoakOpts) -> SoakResult {
    let who = Principal::GitHub {
        login: "alice".into(),
        id: None,
    };
    let mut clients = Vec::new();
    for s in &c.servers {
        clients.push(
            ScionClient::connect(&s.endpoint, s.tls.clone(), Some(c.token_for(&who)))
                .await
                .expect("connect to a cluster server"),
        );
    }
    let main = RefName::main();
    let v0 = c
        .storage
        .meta
        .get_ref(&main)
        .await
        .expect("get main")
        .expect("main exists")
        .version;
    let o = Arc::new(o);
    let t0 = Instant::now();
    let tasks: Vec<_> = (0..o.writers)
        .map(|w| tokio::spawn(writer(clients.clone(), o.clone(), w, t0)))
        .collect();
    let mut events = Vec::new();
    for e in &o.events {
        tokio::time::sleep_until((t0 + e.at).into()).await;
        let outcome = run_event(c, &e.action).await;
        tracing::info!(at = ?e.at, action = ?e.action, %outcome, "soak event");
        events.push(format!(
            "{:.1}s {:?}: {outcome}",
            t0.elapsed().as_secs_f64(),
            e.action
        ));
    }
    let mut acks = Vec::new();
    let mut r = SoakResult {
        writers: o.writers,
        servers: c.servers.len(),
        duration_s: o.duration.as_secs_f64(),
        offered_rate: o.rate,
        events,
        ..SoakResult::default()
    };
    for t in tasks {
        match t.await {
            Ok(x) => {
                acks.extend(x.acks);
                r.failed_ops += x.failed;
                r.retries += x.retries;
                r.failovers += x.failovers;
                for e in x.errors {
                    note(&mut r.errors, e);
                }
            }
            Err(e) => note(&mut r.errors, format!("writer task failed: {e}")),
        }
    }
    r.wall_s = t0.elapsed().as_secs_f64();
    r.acked = acks.len();
    r.throughput = acks.len() as f64 / o.duration.as_secs_f64().max(1e-9);
    let mut lat: Vec<f64> = acks.iter().map(|a| a.latency.as_secs_f64() * 1e3).collect();
    lat.sort_by(|a, b| a.total_cmp(b));
    r.p50_ms = pct(&lat, 50.0);
    r.p99_ms = pct(&lat, 99.0);
    r.p999_ms = pct(&lat, 99.9);
    r.max_ms = lat.last().copied().unwrap_or(0.0);
    let nwin = (r.wall_s / o.window.as_secs_f64()).ceil() as usize;
    for i in 0..nwin {
        let lo = o.window.as_secs_f64() * i as f64;
        let hi = lo + o.window.as_secs_f64();
        let mut l: Vec<f64> = acks
            .iter()
            .filter(|a| (lo..hi).contains(&a.done_at.as_secs_f64()))
            .map(|a| a.latency.as_secs_f64() * 1e3)
            .collect();
        l.sort_by(|a, b| a.total_cmp(b));
        r.windows.push(SoakWindow {
            start_s: lo,
            acked: l.len(),
            throughput: l.len() as f64 / o.window.as_secs_f64(),
            p50_ms: pct(&l, 50.0),
            p99_ms: pct(&l, 99.0),
        });
    }

    // Reconcile against the final state, through the first live server.
    let mut reader = None;
    for cl in &clients {
        if let Ok(t) = tip(cl).await {
            reader = Some((cl.clone(), t));
            break;
        }
    }
    let (reader, final_tip) = reader.expect("a live server for reconciliation");
    let row = c
        .storage
        .meta
        .get_ref(&main)
        .await
        .expect("get main")
        .expect("main exists");
    r.ref_advances = row.version - v0;
    if r.ref_advances > acks.len() as u64 {
        r.duplicates.push(format!(
            "main advanced {} times for {} acknowledged lands",
            r.ref_advances,
            acks.len()
        ));
    }
    let meta = c.storage.meta.clone();
    let checks = futures::stream::iter(acks.iter().map(|a| {
        let (reader, meta, main) = (reader.clone(), meta.clone(), main.clone());
        async move {
            let mut raw = [0u8; 16];
            raw.copy_from_slice(&a.change_id);
            let landed = meta.get_landed(&main, &ChangeId(raw)).await;
            let row = match landed {
                Ok(Some(l)) if l.source == a.head => None,
                Ok(Some(l)) => Some((false, format!("{}: landed from {}", a.path, l.source))),
                Ok(None) => Some((true, format!("{}: no landed row", a.path))),
                Err(e) => Some((true, format!("{}: landed lookup failed: {e}", a.path))),
            };
            if let Some(x) = row {
                return Some(x);
            }
            match read(&reader, &final_tip, &a.path).await {
                Ok(b) if b == a.token.as_bytes() => None,
                Ok(b) => Some((
                    false,
                    format!("{}: unexpected content ({} bytes)", a.path, b.len()),
                )),
                Err(e) => Some((true, format!("{}: not in the final tree ({e})", a.path))),
            }
        }
    }))
    .buffer_unordered(64)
    .collect::<Vec<_>>()
    .await;
    for (lost, msg) in checks.into_iter().flatten() {
        if lost {
            r.lost.push(msg);
        } else {
            r.duplicates.push(msg);
        }
    }
    r
}
