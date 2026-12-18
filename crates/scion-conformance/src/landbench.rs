//! Concurrent-writer landing benchmark with lost-update detection (T1).
//!
//! [`run_level`] starts `writers` seeded clients against a [`TestCluster`] and has each land
//! one change on `main` through the Land RPC, the way an agent would:
//!
//! - [`Scenario::Independent`]: each writer adds its own file.
//! - [`Scenario::SameFile`]: each writer rewrites its own line of one shared file (clean
//!   three-way merges).
//! - [`Scenario::Overlap`]: each writer appends to the end of one shared file, so concurrent
//!   lands conflict; on MERGE_CONFLICT the writer re-reads the tip and re-applies its edit.
//! - [`Scenario::Dropped`]: independent files, but the storage acknowledges some ref CASes
//!   and then reports UNAVAILABLE (the response is lost after the commit). The writer retries
//!   the same Land, which must return the recorded result instead of landing twice.
//!
//! Every acknowledged change is then reconciled against the final state: the `landed` index
//! must hold it with the acknowledged source, the ref must have advanced exactly once per
//! acknowledged change, and its token must appear exactly once in the final tree. Anything
//! missing is a lost update; anything extra is a duplicate application.

// Benchmark harness: a broken cluster aborts the run, as in cluster.rs.
#![allow(clippy::expect_used)]

use crate::TestCluster;
use scion_core::{ChangeId, ErrorCode, FaultAction, ObjectId, Principal};
use scion_object::RefName;
use scion_proto::convert::DELTA_OP_PUT;
use scion_proto::{ScionClient, error_from_status, v1};
use serde::Serialize;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Workload shape.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Scenario {
    /// One new file per writer.
    Independent,
    /// One line per writer in a shared file.
    SameFile,
    /// Appends at the same place in a shared file (conflicts, re-applied by the writer).
    Overlap,
    /// Independent files with lost Land responses.
    Dropped,
}

impl Scenario {
    /// All scenarios.
    pub const ALL: [Scenario; 4] = [
        Scenario::Independent,
        Scenario::SameFile,
        Scenario::Overlap,
        Scenario::Dropped,
    ];

    /// Kebab-case name.
    pub fn as_str(self) -> &'static str {
        match self {
            Scenario::Independent => "independent",
            Scenario::SameFile => "same-file",
            Scenario::Overlap => "overlap",
            Scenario::Dropped => "dropped",
        }
    }

    /// Parse [`Scenario::as_str`].
    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|x| x.as_str() == s)
    }
}

/// Options of one level.
#[derive(Clone, Debug)]
pub struct LevelOpts {
    /// Concurrent writers.
    pub writers: usize,
    /// Workload.
    pub scenario: Scenario,
    /// Seed for tokens and fault placement.
    pub seed: u64,
    /// Land attempts per writer before it gives up.
    pub max_tries: u32,
    /// Servers group-commit lands (`land.batch_max > 1`): the ref may advance fewer times
    /// than there are acknowledgements, but never more.
    pub batched: bool,
    /// Writers create their change before the start barrier, so the wall time and latency
    /// measure integration only (rebuilds after a conflict still count).
    pub prebuild: bool,
}

/// Result of one level.
#[derive(Clone, Debug, Serialize)]
pub struct LevelResult {
    /// Workload.
    pub scenario: Scenario,
    /// Writers.
    pub writers: usize,
    /// Storage backend.
    pub backend: String,
    /// Servers sharing the storage.
    pub servers: usize,
    /// Writers whose land was acknowledged.
    pub acknowledged: usize,
    /// Writers that gave up.
    pub gave_up: usize,
    /// Land calls retried after a retryable error.
    pub retries: u64,
    /// MERGE_CONFLICTs answered by re-applying the edit.
    pub conflicts: u64,
    /// Land responses dropped by fault injection.
    pub dropped_responses: u64,
    /// Wall-clock time of the measured phase.
    pub wall_ms: f64,
    /// Acknowledged lands per second.
    pub throughput: f64,
    /// Per-writer latency percentiles (ms), from start to acknowledgement.
    pub p50_ms: f64,
    /// 95th percentile.
    pub p95_ms: f64,
    /// 99th percentile.
    pub p99_ms: f64,
    /// Median time from start to the writer's first change created (0 with `prebuild`).
    pub build_p50_ms: f64,
    /// Maximum.
    pub max_ms: f64,
    /// Ref versions consumed (fewer than `acknowledged` under group commit).
    pub ref_advances: u64,
    /// Acknowledged changes missing from the final state.
    pub lost: Vec<String>,
    /// Changes applied more than once (or ref advances beyond the acknowledgements).
    pub duplicates: Vec<String>,
    /// Why writers gave up (up to 5 distinct messages).
    pub errors: Vec<String>,
}

impl LevelResult {
    /// No lost update, no duplicate, every writer acknowledged.
    pub fn ok(&self) -> bool {
        self.lost.is_empty() && self.duplicates.is_empty() && self.gave_up == 0
    }
}

struct Outcome {
    token: String,
    change_id: Vec<u8>,
    head: ObjectId,
    latency: Duration,
    /// Start to the first build done (zero with `prebuild`).
    built: Duration,
    retries: u64,
    conflicts: u64,
    dropped: u64,
}

const SHARED: &str = "bench/shared.txt";
const HOT: &str = "bench/hot.txt";

fn change_id(seed: u64, w: usize, attempt: u32) -> Vec<u8> {
    let h = blake3::hash(format!("landbench {seed} {w} {attempt}").as_bytes());
    h.as_bytes()[..16].to_vec()
}

fn token(seed: u64, w: usize) -> String {
    format!("w{w:05}-s{seed}")
}

fn shared_line(w: usize, val: &str) -> String {
    format!("slot {w:05}: {val}")
}

/// The shared file: one line per writer, separated by two fixed lines so neighbouring edits
/// never touch the same diff3 hunk.
fn shared_file(writers: usize, filled: &dyn Fn(usize) -> Option<String>) -> String {
    let mut s = String::new();
    for w in 0..writers {
        s.push_str("--\n--\n");
        s.push_str(&shared_line(w, filled(w).as_deref().unwrap_or("empty")));
        s.push('\n');
    }
    s
}

pub(crate) async fn upload(client: &ScionClient, blob: &[u8]) -> Result<(), tonic::Status> {
    client
        .write()
        .upload_objects(futures::stream::iter(vec![v1::UploadItem {
            id: ObjectId::hash_blob(blob).as_bytes().to_vec(),
            kind: u32::from(scion_core::Kind::Blob.byte()),
            data: blob.to_vec(),
        }]))
        .await
        .map(|_| ())
}

pub(crate) async fn create(
    client: &ScionClient,
    parent: &ObjectId,
    path: &str,
    content: &[u8],
    change_id: Vec<u8>,
) -> Result<ObjectId, tonic::Status> {
    upload(client, content).await?;
    let r = client
        .write()
        .create_changeset(v1::CreateChangesetRequest {
            parents: vec![parent.as_bytes().to_vec()],
            delta: vec![v1::DeltaEntryMsg {
                path: path.as_bytes().to_vec(),
                op: DELTA_OP_PUT,
                mode: 1,
                id: ObjectId::hash_blob(content).as_bytes().to_vec(),
                size: content.len() as u64,
            }],
            meta_fields: Some(TestCluster::meta("landbench")),
            change_id,
            expected_root_tree: None,
            import_mode: false,
        })
        .await?
        .into_inner();
    ObjectId::from_bytes(&r.changeset_id).map_err(|e| tonic::Status::internal(e.to_string()))
}

pub(crate) async fn tip(client: &ScionClient) -> Result<ObjectId, tonic::Status> {
    let r = client
        .objects()
        .resolve_ref(v1::ResolveRefRequest {
            name: "main".into(),
            at_version: None,
        })
        .await?
        .into_inner();
    ObjectId::from_bytes(&r.target).map_err(|e| tonic::Status::internal(e.to_string()))
}

pub(crate) async fn read(
    client: &ScionClient,
    at: &ObjectId,
    path: &str,
) -> Result<Vec<u8>, tonic::Status> {
    use futures::StreamExt;
    let mut s = client
        .query()
        .read_path(v1::ReadPathRequest {
            changeset: at.as_bytes().to_vec(),
            path: path.as_bytes().to_vec(),
        })
        .await?
        .into_inner();
    let mut out = Vec::new();
    while let Some(c) = s.next().await {
        out.extend_from_slice(&c?.data);
    }
    Ok(out)
}

/// Retry transient failures (CockroachDB contention, rate limits) of a setup call.
async fn transient<T, F, Fut>(mut f: F) -> Result<T, tonic::Status>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, tonic::Status>>,
{
    let mut n = 0u32;
    loop {
        match f().await {
            Err(s) if n < 50 && error_from_status(&s).retryable() => {
                n += 1;
                tokio::time::sleep(Duration::from_millis(5 * u64::from(n))).await;
            }
            r => return r,
        }
    }
}

async fn writer(
    client: ScionClient,
    o: LevelOpts,
    w: usize,
    start: Arc<tokio::sync::Barrier>,
    released: Arc<std::sync::OnceLock<Instant>>,
) -> Result<Outcome, String> {
    let tok = token(o.seed, w);
    let mut prebuilt = None;
    if o.prebuild {
        prebuilt = Some(build(&client, &o, w, &tok, 1).await?);
    }
    if start.wait().await.is_leader() {
        let _ = released.set(Instant::now());
    }
    let began = Instant::now();
    let (mut retries, mut conflicts, mut dropped) = (0u64, 0u64, 0u64);
    let mut attempt = 0u32;
    let mut built = None;
    'build: loop {
        attempt += 1;
        let (head, cid) = match prebuilt.take() {
            Some(b) => b,
            None => build(&client, &o, w, &tok, attempt).await?,
        };
        built.get_or_insert_with(|| began.elapsed());
        loop {
            if retries + conflicts >= u64::from(o.max_tries) {
                return Err(format!("writer {w} gave up after {} tries", o.max_tries));
            }
            let r = client
                .write()
                .land(v1::LandRequest {
                    r#ref: "main".into(),
                    head: head.as_bytes().to_vec(),
                    allow_empty: false,
                })
                .await;
            match r {
                Ok(_) => {
                    return Ok(Outcome {
                        token: tok,
                        change_id: cid,
                        head,
                        latency: began.elapsed(),
                        built: built.unwrap_or_default(),
                        retries,
                        conflicts,
                        dropped,
                    });
                }
                Err(s) => {
                    let e = error_from_status(&s);
                    if e.code == ErrorCode::MergeConflict {
                        conflicts += 1;
                        continue 'build;
                    }
                    if e.retryable() {
                        if matches!(&e.payload, scion_core::ErrorPayload::Subcode(s) if s == scion_core::subcode::INJECTED)
                        {
                            dropped += 1;
                        }
                        retries += 1;
                        tokio::time::sleep(Duration::from_millis(2)).await;
                        continue;
                    }
                    return Err(format!("writer {w}: {e}"));
                }
            }
        }
    }
}

/// Create writer `w`'s change on the current tip.
async fn build(
    client: &ScionClient,
    o: &LevelOpts,
    w: usize,
    tok: &str,
    attempt: u32,
) -> Result<(ObjectId, Vec<u8>), String> {
    let base = transient(|| tip(client)).await.map_err(|s| s.to_string())?;
    let (path, content) = match o.scenario {
        Scenario::Independent | Scenario::Dropped => (
            format!("bench/w{w:05}.txt"),
            format!("{tok}\n").into_bytes(),
        ),
        Scenario::SameFile => {
            let cur = transient(|| read(client, &base, SHARED))
                .await
                .map_err(|s| s.to_string())?;
            let cur = String::from_utf8_lossy(&cur).into_owned();
            let next = cur.replace(
                &format!("{}\n", shared_line(w, "empty")),
                &format!("{}\n", shared_line(w, tok)),
            );
            (SHARED.to_owned(), next.into_bytes())
        }
        Scenario::Overlap => {
            let mut cur = transient(|| read(client, &base, HOT))
                .await
                .map_err(|s| s.to_string())?;
            cur.extend_from_slice(format!("{tok}\n").as_bytes());
            (HOT.to_owned(), cur)
        }
    };
    let cid = change_id(o.seed, w, attempt);
    let head = transient(|| create(client, &base, &path, &content, cid.clone()))
        .await
        .map_err(|s| s.to_string())?;
    Ok((head, cid))
}

fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let i = ((p / 100.0) * (sorted.len() - 1) as f64).round() as usize;
    sorted[i.min(sorted.len() - 1)]
}

/// Run one level on `c` (whose `main` is reset by a setup land) and reconcile.
pub async fn run_level(c: &TestCluster, o: &LevelOpts, backend: &str) -> LevelResult {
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
    // Setup: the shared files of this level.
    let setup_client = &clients[0];
    let base = tip(setup_client).await.expect("resolve main");
    let content: Vec<(String, Vec<u8>)> = match o.scenario {
        Scenario::SameFile => vec![(
            SHARED.to_owned(),
            shared_file(o.writers, &|_| None).into_bytes(),
        )],
        Scenario::Overlap => vec![(HOT.to_owned(), b"tokens:\n".to_vec())],
        _ => vec![],
    };
    let mut setup_tip = base;
    for (i, (p, b)) in content.iter().enumerate() {
        let cs = create(
            setup_client,
            &setup_tip,
            p,
            b,
            change_id(o.seed, usize::MAX - i, 0),
        )
        .await
        .expect("setup changeset");
        setup_tip = ObjectId::from_bytes(
            &setup_client
                .write()
                .land(v1::LandRequest {
                    r#ref: "main".into(),
                    head: cs.as_bytes().to_vec(),
                    allow_empty: false,
                })
                .await
                .expect("setup land")
                .into_inner()
                .target,
        )
        .expect("id");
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

    let drops = if o.scenario == Scenario::Dropped {
        (o.writers / 10).max(1) as u32
    } else {
        0
    };
    if drops > 0 {
        c.storage.faults.arm(
            &scion_core::points::meta_after("cas_ref"),
            FaultAction::FailAfter,
            Some(drops),
        );
    }
    let start = Arc::new(tokio::sync::Barrier::new(o.writers));
    let released = Arc::new(std::sync::OnceLock::new());
    let t0 = Instant::now();
    let tasks: Vec<_> = (0..o.writers)
        .map(|w| {
            tokio::spawn(writer(
                clients[w % clients.len()].clone(),
                o.clone(),
                w,
                start.clone(),
                released.clone(),
            ))
        })
        .collect();
    let mut outs = Vec::new();
    let mut gave_up = 0;
    let mut errors: Vec<String> = Vec::new();
    for t in tasks {
        let e = match t.await {
            Ok(Ok(x)) => {
                outs.push(x);
                continue;
            }
            Ok(Err(e)) => e,
            Err(e) => format!("writer task failed: {e}"),
        };
        gave_up += 1;
        if errors.len() < 5 && !errors.contains(&e) {
            errors.push(e);
        }
    }
    let wall = if o.prebuild {
        released.get().map_or_else(|| t0.elapsed(), |r| r.elapsed())
    } else {
        t0.elapsed()
    };
    c.storage.faults.disarm_all();

    // Reconcile.
    let mut lost = Vec::new();
    let mut duplicates = Vec::new();
    let final_tip = tip(setup_client).await.expect("resolve main");
    let row = c
        .storage
        .meta
        .get_ref(&main)
        .await
        .expect("get main")
        .expect("main exists");
    let advanced = row.version - v0;
    let acked = outs.len() as u64;
    if advanced > acked || (!o.batched && advanced != acked) {
        duplicates.push(format!(
            "main advanced {advanced} times for {} acknowledged lands",
            outs.len()
        ));
    }
    let tree_text = |path: String| {
        let client = setup_client.clone();
        async move {
            read(&client, &final_tip, &path)
                .await
                .map(|b| String::from_utf8_lossy(&b).into_owned())
                .unwrap_or_default()
        }
    };
    let shared = match o.scenario {
        Scenario::SameFile => tree_text(SHARED.into()).await,
        Scenario::Overlap => tree_text(HOT.into()).await,
        _ => String::new(),
    };
    for x in &outs {
        let mut raw = [0u8; 16];
        raw.copy_from_slice(&x.change_id);
        let cid = ChangeId(raw);
        match c
            .storage
            .meta
            .get_landed(&main, &cid)
            .await
            .expect("landed row")
        {
            Some(l) if l.source == x.head => {}
            Some(l) => duplicates.push(format!(
                "{}: landed from {} not {}",
                x.token, l.source, x.head
            )),
            None => lost.push(format!("{}: no landed row", x.token)),
        }
        let n = match o.scenario {
            Scenario::Independent | Scenario::Dropped => {
                let t = tree_text(format!("bench/w{}.txt", &x.token[1..6])).await;
                t.matches(&x.token).count()
            }
            _ => shared.matches(&x.token).count(),
        };
        match n {
            1 => {}
            0 => lost.push(format!("{}: not in the final tree", x.token)),
            k => duplicates.push(format!("{}: applied {k} times", x.token)),
        }
    }
    let mut lat: Vec<f64> = outs.iter().map(|x| x.latency.as_secs_f64() * 1e3).collect();
    lat.sort_by(|a, b| a.total_cmp(b));
    let mut blt: Vec<f64> = outs.iter().map(|x| x.built.as_secs_f64() * 1e3).collect();
    blt.sort_by(|a, b| a.total_cmp(b));
    LevelResult {
        scenario: o.scenario,
        writers: o.writers,
        backend: backend.to_owned(),
        servers: c.servers.len(),
        acknowledged: outs.len(),
        gave_up,
        retries: outs.iter().map(|x| x.retries).sum(),
        conflicts: outs.iter().map(|x| x.conflicts).sum(),
        dropped_responses: outs.iter().map(|x| x.dropped).sum(),
        wall_ms: wall.as_secs_f64() * 1e3,
        throughput: outs.len() as f64 / wall.as_secs_f64().max(1e-9),
        p50_ms: pct(&lat, 50.0),
        p95_ms: pct(&lat, 95.0),
        p99_ms: pct(&lat, 99.0),
        max_ms: lat.last().copied().unwrap_or(0.0),
        build_p50_ms: pct(&blt, 50.0),
        ref_advances: advanced,
        lost,
        duplicates,
        errors,
    }
}
