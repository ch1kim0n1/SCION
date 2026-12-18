# Benchmarks

Every number here is a measurement made with a committed command. Each one is labelled:

- **synthetic**: in-process, in-memory storage;
- **durable-local**: single-node CockroachDB and MinIO in a Colima VM on one laptop;
- **production-like**: a multi-node cluster on dedicated hardware. None of these exist yet.

Nothing in this file is a projection.

## Integration throughput (`land_writers`)

### durable-local, staged group commit, 2026-12-17 (current)

How it works: `land.batch_max = 64`. Each batch is rebased in memory through `scion_store::Staging`, then
flushed with one bulk existence read, one row insert and one `commit_changesets` transaction,
then one compare-and-swap (CAS).

Raw data: `docs/benchmarks/land-durable-staged-*.{json,md}`.

**Integration only (`--prebuild`).** Changes are created before the clock starts, and the
benchmark times Land. 1 server.

| Scenario | Writers | Lands/s | p50 | p99 |
| --- | ---: | ---: | ---: | ---: |
| independent | 100 | 94.7 | 0.60 s | 1.06 s |
| independent | 500 | 148.8 | 1.18 s | 3.36 s |
| independent | 1,000 | 172.7 | 2.15 s | 5.79 s |
| same-file | 100 | 242.7 | 0.21 s | 0.41 s |
| same-file | 500 | 126.8 | 1.53 s | 3.94 s |
| same-file | 1,000 | 105.1 | 3.47 s | 9.51 s |
| dropped responses | 1,000 | 150.8 | 6.20 s | 6.63 s |

All levels: lost 0, duplicates 0.

**3 servers sharing storage, 500 writers:** 99.0 lands/s. The three combiners compete for
the same ref CAS.

**End to end.** Each writer creates its change after the clock starts, and then lands it.
1 server.

| Scenario | Writers | Lands/s |
| --- | ---: | ---: |
| independent | 100 | 28.0 |
| independent | 500 | 28.2 |
| same-file | 100 | 26.2 |
| same-file | 500 | 23.0 |

The limit here is concurrent CreateChangeset and upload, not integration.

**Integration target (50/s): met on durable-local, single node. Not yet shown on a
production-like cluster or in a sustained soak.**

The tables below are the earlier, superseded measurements.


Each writer creates one change, then all writers land concurrently on `main`. Every level
is reconciled: each acknowledged change is present exactly once, nothing is lost, and the
`landed` rows match the sources.

### durable-local, 1 server, 2026-12-17

Raw data:
- `docs/benchmarks/land-durable-lockfree.{json,md}`
- `docs/benchmarks/land-durable-batch64.{json,md}`

| Scenario | Writers | Lock-free lands/s | Lock-free p50 | Group commit (64) lands/s | Group commit p50 |
| --- | ---: | ---: | ---: | ---: | ---: |
| independent | 10 | 9.5 | 0.57 s | 18.0 | 0.50 s |
| independent | 50 | 7.0 | 5.1 s | 17.0 | 2.6 s |
| independent | 100 | 1.9 | 43.5 s | 18.2 | 4.7 s |
| independent | 500 | not run | — | 13.8 | 30.0 s |
| same-file | 10 | 6.7 | 0.76 s | 14.4 | 0.70 s |
| same-file | 50 | 5.7 | 6.9 s | 12.2 | 3.7 s |
| same-file | 100 | 1.8 | 43.2 s | 15.0 | 5.7 s |
| same-file | 500 | not run | — | 9.1 | 41.9 s |
| dropped responses | 500 | not run | — | 14.9 | 33.4 s |

All levels: lost 0, duplicates 0.

Reading the results:
- Lock-free Land collapses as contention rises: at 100 writers it made 1,418 CAS retries.
- Group commit holds throughput steady at about 14–18 lands/s with no retries.
- The limit is now about 40 ms per serial rebase (RESEARCH R1).
- **Target: 50 lands/s. Not met.**

Earlier runs with 3 servers sharing storage (lock-free; partial log in
`docs/benchmarks/land-writers-durable-lockfree.log`): 5.9 lands/s at 10 writers, 4.3 at 50,
and 1.2 at 100.

```
export SCION_TEST_CRDB_URL='postgresql://root@localhost:26257/defaultdb?sslmode=disable' \
  SCION_TEST_S3_ENDPOINT=http://localhost:9000 SCION_TEST_S3_ACCESS_KEY=minioadmin \
  SCION_TEST_S3_SECRET_KEY=minioadmin SCION_TEST_S3_BUCKET=scion-test SCION_TEST_S3_REGION=us-east-1
docker compose -f docker/compose.test.yml up -d
cargo build --release -p scion-conformance --example land_writers
./target/release/examples/land_writers --backend durable --servers 1 --levels 10,50,100 \
  --scenarios independent,same-file --land-batch 1
./target/release/examples/land_writers --backend durable --servers 1 --levels 10,50,100,500 \
  --scenarios independent,same-file,dropped --land-batch 64
```

### synthetic

- Lock-free, about 545 lands/s at low concurrency (`docs/benchmarks/land-writers.md`).
- Group commit (64), measured on 2026-12-17:

| Scenario | Writers | Lands/s |
| --- | ---: | ---: |
| independent | 100 | 2,594 |
| independent | 1,000 | 1,278 |
| same-file | 1,000 | 207 |

## Verification cost (`agents_scoped_evidence`)

Synthetic: 16 concurrent disjoint changes and 16 required checks.

| Binding | Check runs |
| --- | ---: |
| Whole tree | about 2,000 |
| Whole tree, with reuse | about 2,000 |
| Declared inputs | 256 |
| Declared inputs, with reuse | **16** |

Declared inputs with reuse is a 99.2% reduction. This covers the soundness side only:
- no invalid evidence was accepted in the edit, add, delete, mode and declaration-change
  tests;
- hermeticity of the declared inputs is assumed (INVARIANTS A1).
