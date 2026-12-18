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

1. **Batched persistence of rebased changesets (RESEARCH R1, ROADMAP M2).** The combiner's
   serial loop calls `History::rebase`, which calls `create_internal`. That costs about 40 ms
   and 12–15 metadata calls per change.
   - Proposed change: split `create.rs` `prepare`/`persist` so that a chain of N
     changesets is computed in memory and committed with one `commit_changeset` that takes
     many bundles.
   - Prerequisites:
     - the commit-graph computation must accept parent rows that are not yet persisted;
     - `apply_delta` must read trees that are not yet persisted.
   - Measure again with the BENCHMARKS.md commands. The target is 50 lands/s.
2. Count the round trips per rebase with a counting `MetaStore` wrapper to confirm R1.
3. Derive `check_inputs` from `affected::CrateGraph` (M1).
4. Merge queue on top of `LandBatcher`: bisect a batch when its integration check fails.
5. Turn the coordinator, CI and GC into services (M3).

## Caveats to keep

- Group commit snapshots the policy when a request is queued. A policy change during a
  batch applies to the next batch.
- The lock-free 500-writer level was not run, because the 100-writer level already took
  more than 40 s at p50.
