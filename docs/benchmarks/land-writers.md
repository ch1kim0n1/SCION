# Concurrent-writer land benchmark (T1)

Many writers land on `main` at the same time through the Land RPC. Each acknowledged change
is then reconciled against the final state:

- the `landed` index holds it, with the acknowledged source;
- `main` advanced exactly once per acknowledged change;
- its token appears exactly once in the final tree.

A change that is missing is a lost update. A change found more than once is a duplicate.

## How to run

```sh
cargo build --release -p scion-conformance --examples
./target/release/examples/land_writers --levels 10,50,100,500,1000 \
    --json docs/benchmarks/land-writers-memory.json \
    --markdown docs/benchmarks/land-writers-memory.md
```

Options are documented in `crates/scion-conformance/examples/land_writers.rs`. These include
`--max-writers`, `--overlap-ceiling`, `--servers`, `--seed` and `--backend memory|durable`.
The smoke test `crates/scion-conformance/tests/landbench.rs` runs every scenario with 12
writers in CI.

## Scenarios

| Scenario | Workload |
| --- | --- |
| independent | Each writer adds its own file. |
| same-file | Each writer rewrites its own line of one shared file. These are clean three-way merges. |
| overlap | Each writer appends at the same place in one shared file. On MERGE_CONFLICT the writer re-reads the tip and re-applies its edit. The cost grows with the square of the writer count, so the default ceiling is 100. |
| dropped | Independent files. Storage commits 10% of the ref CASes and then reports UNAVAILABLE, so the response is lost. The writer retries the same Land, and it must get the recorded result back. |

## Results: 2026-12-17, memory backend

The run used 3 servers sharing one in-memory storage, with seed 1 and a release build. The
machine was an Apple M6 (aarch64, 12 cores, 32 GiB) on Darwin 27.2.0. Raw data is in
[`land-writers-memory.json`](land-writers-memory.json).

| Scenario | Writers | Acked | Lands/s | p50 ms | p95 ms | p99 ms | Retries | Conflicts | Dropped | Lost | Dup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| independent | 10 | 10 | 545.7 | 7.8 | 18.3 | 18.3 | 0 | 0 | 0 | 0 | 0 |
| independent | 50 | 50 | 386.7 | 28.7 | 111.4 | 129.2 | 0 | 0 | 0 | 0 | 0 |
| independent | 100 | 100 | 355.8 | 40.7 | 145.3 | 212.9 | 0 | 0 | 0 | 0 | 0 |
| independent | 500 | 500 | 391.1 | 223.9 | 751.3 | 1024.5 | 0 | 0 | 0 | 0 | 0 |
| independent | 1000 | 1000 | 464.4 | 520.0 | 1311.2 | 1671.8 | 0 | 0 | 0 | 0 | 0 |
| same-file | 10 | 10 | 286.4 | 9.6 | 34.9 | 34.9 | 0 | 0 | 0 | 0 | 0 |
| same-file | 50 | 50 | 164.4 | 33.4 | 120.3 | 304.1 | 0 | 0 | 0 | 0 | 0 |
| same-file | 100 | 100 | 351.7 | 51.4 | 215.6 | 278.3 | 0 | 0 | 0 | 0 | 0 |
| same-file | 500 | 500 | 340.9 | 342.4 | 870.0 | 1221.8 | 0 | 0 | 0 | 0 | 0 |
| same-file | 1000 | 1000 | 208.0 | 1183.3 | 3752.8 | 4204.2 | 0 | 0 | 0 | 0 | 0 |
| overlap | 10 | 10 | 1150.9 | 5.0 | 8.7 | 8.7 | 0 | 38 | 0 | 0 | 0 |
| overlap | 50 | 50 | 397.7 | 89.0 | 124.6 | 125.7 | 0 | 910 | 0 | 0 | 0 |
| overlap | 100 | 100 | 195.4 | 360.7 | 508.7 | 511.0 | 0 | 3402 | 0 | 0 | 0 |
| dropped | 10 | 10 | 191.0 | 6.5 | 52.3 | 52.3 | 1 | 0 | 1 | 0 | 0 |
| dropped | 50 | 50 | 146.6 | 28.7 | 106.4 | 340.9 | 5 | 0 | 5 | 0 | 0 |
| dropped | 100 | 100 | 351.2 | 45.7 | 176.3 | 228.0 | 10 | 0 | 10 | 0 | 0 |
| dropped | 500 | 500 | 414.7 | 213.2 | 760.6 | 1033.5 | 50 | 0 | 50 | 0 | 0 |
| dropped | 1000 | 1000 | 470.5 | 494.4 | 1318.7 | 1622.5 | 100 | 0 | 100 | 0 | 0 |

All 18 levels reconciled. There were no lost updates, no duplicates and no writer gave up.
Every dropped response was retried and returned the recorded result. Each change landed
once.

### Not tested

- **Durable backend (CockroachDB + S3).** Docker was not available on this machine, so
  `--backend durable` was not run. Latency numbers above are for in-memory storage only.
  They do not predict durable-store latency. The correctness checks are the same on both
  backends.
- **Overlap above 100 writers.** This is the configured ceiling. Each overlapping writer
  conflicts with every other writer that lands first.
- **The reconciler on a real loss.** It has not been shown to catch one, because no
  scenario here produces one. Its checks read storage directly: the `landed` rows, the ref
  version and the tree contents.
