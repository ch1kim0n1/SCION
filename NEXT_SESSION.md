# Next session

## State

- **Branch.** `agent-workflow-backlog` (local only). The worktree is clean after the last
  commit.
- **Durable test stack.** Run `docker compose -f docker/compose.test.yml up -d` on the Colima
  context, and set the environment variables shown in BENCHMARKS.md. Without
  `SCION_TEST_S3_ACCESS_KEY`, the S3 client tries EC2 instance metadata and fails.
- **Group commit.** It is off by default (`land.batch_max = 1`). Enable it with
  `[land] batch_max = 64`.

## Highest-value next steps

1. **End-to-end throughput** (about 28/s). Profile CreateChangeset and uploads under 500
   concurrent writers. Candidates:
   - per-create existence and redaction reads;
   - eager derivation;
   - MinIO PUT latency.
2. **Cross-server combining.** With 3 servers, each server's combiner competes for the same
   CAS (99/s against 149/s on 1 server). Route each ref to an owner server, or share a
   leased combiner.
3. Derive `check_inputs` from `affected::CrateGraph` (M1).
4. Merge queue on top of `LandBatcher`: bisect a batch when its integration check fails.
5. Sustained soak (R6) at 50/s for 10 minutes, then 24 hours, on a multi-node cluster.

## Caveats to keep

- Staging: a redacted object inside a batch fails the whole flush, not only its own request.
  It is rare, and it is retryable after the request is fixed.
- Staging caches base object and changeset rows for one round (immutable apart from
  redaction state). The flush re-checks redaction state with a strong read.

- Group commit snapshots the policy when a request is queued. A policy change during a
  batch applies to the next batch.
- The lock-free 500-writer level was not run, because the 100-writer level already took
  more than 40 s at p50.
