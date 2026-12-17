# Multi-agent workflow

The `scion-agents` crate runs many coding agents against one Scion repository. It works
together with the server's land gate, the `scion review` command and the store's orphan
GC. Changes reach a protected ref only after checks pass on the exact candidate. Each part
below lists its module and its tests.

| Part | Module | What it guarantees | Tests |
| --- | --- | --- | --- |
| Durable task leases (T2) | `coord` | Every state change is written to an fsynced journal first, and restart replays it. Leases expire and the task is reassigned. Fencing tokens rise strictly, even across restarts, so a late completion from an expired lease is rejected. A retried completion from the same lease reports `AlreadyCompleted`. | `agents_coord.rs` |
| Dependency scheduling and overlap (T3) | `coord` | Submit rejects unknown dependencies, duplicates and cycles, and names the cycle chain. A task runs only after its dependencies succeed. A task whose path or symbol scope overlaps a running task is deferred, and the reason is recorded in a `Decision`. Cancel blocks dependents. Replan and replan-for-decision requeue work. | `agents_coord.rs` |
| Isolated sparse workspaces (T4) | `workspace` | Each attempt gets a fresh sparse checkout of an immutable base, under the agent's own identity. Attempts are bounded by a timeout, cancellation, changed-file and changed-byte budgets. Paths outside the task's scope are rejected. Work cut short is preserved as a WIP changeset. A report and diagnostics survive the deleted scratch directory. | `agents_workspace.rs` |
| CI on immutable revisions (T5) | `ci` | Results are keyed by revision, check name and config hash. Scheduling is deduplicated by event and key. Jobs are leased, and stale workers cannot record results. Timeouts kill the whole process group. Deploys require a passing, non-stale result for every required check. | `agents_ci.rs` |
| Clean merges that break builds (T6) | `affected` | Finds the crates a change touches and their reverse dependencies, and falls back to the whole workspace for root files. Builds each change alone and then combined. Reports a semantic conflict, the impacted crates and the contributing changes. | `agents_affected.rs` |
| Conflict repair (T7) | `repair` | Rebases onto the current tip. A conflict is replayed in a fresh working copy and given to a `Resolver` with base, ours, theirs and the change's intent. Checks run on the exact candidate before Land. Retries against a moving target are bounded. Ambiguity, exhausted attempts and failed checks escalate with the conflicts, the candidate, its diff and the check evidence. A lost Land response is retried, and Land returns the recorded result. The ref is never force-written. | `agents_repair.rs` |
| Regressions and safe reverts (T8) | `regress` | Bisects first-parent history with repeated runs. Flaky revisions are reported instead of being blamed. Builds a compensating revert on the current tip, and sends it for review when it conflicts. Lands the revert only if checks pass. | `agents_regress.rs` |
| Review and CI gates (T9) | `scion-server/src/gate.rs` | Ref rules can set `required_checks`, `check_reporters`, `required_approvals` and `approvers`. Land evaluates the gate on the rebased result just before its CAS. Checks are bound to the result tree. Approvals are bound to the stack's content, so a pure rebase keeps them and an edit drops them. Authors cannot approve their own change, and request-changes blocks. UpdateRef cannot bypass the gate. Every decision is audited. RPCs: `RecordCheck`, `RecordApproval`, `GetLandGate`. | `scion-cli/tests/cli_gate.rs` |
| Shared decisions and messages (T11) | `board` | Per-repository ordered messages, with idempotent posts by key and acknowledgements. Handoffs go to a named agent. Decisions supersede earlier decisions, and the coordinator requeues tasks that relied on a superseded decision. | `agents_coord.rs` |
| Review surface (T12) | `scion review` (`scion-cli/src/cli/review.rs`) | `scion review <rev> [--ref REF]` shows the server's own gate evaluation: checks, verdicts and whether they count, required approvals, and problems. `--approve` and `--request-changes [--comment]` record a verdict on the change's content. `--check NAME --passed\|--failed [--detail]` reports a check on the revision's tree. Policy decides who may record what, and the command never lands. It has a `--json` schema. | `scion-cli/tests/cli_gate.rs` |
| Permission-aware search (T13) | `search` | A privileged indexer builds a trigram index of one revision. Before any hit is returned or counted, the query checks with CheckAccess, as the subject, that the blob and every directory on its path are readable. Policy changes and redactions apply at once, without reindexing. The same content under an unreadable directory is not reported by path. | `agents_search.rs` |
| Rename and copy detection (T15) | `renames` | Exact renames by content id. Otherwise, greedy best-first pairing by line similarity above a threshold. Extra matches of a source become copies. The comparison budget and size limits are bounded, and tie-breaking is deterministic. | `renames` unit tests, `agents_regress.rs` |
| Safe orphan GC (T16) | `scion-store/src/gc.rs` | A two-phase mark and sweep of bytes with no `objects` row (SPEC 5.3 orphans), after a grace period. The sweep re-reads the row after deleting and restores the bytes if a row appeared. Uploads slower than `upload_recheck_after` re-check and re-write their bytes. Dry run is supported, and the candidate state persists as JSON. | `scion-store/tests/store_gc.rs` |
| Writer benchmark (T1) | `scion-conformance/src/landbench.rs` | See [benchmarks/land-writers.md](benchmarks/land-writers.md). | `scion-conformance/tests/landbench.rs` |

## End-to-end validation (T10)

`crates/scion-agents/tests/agents_e2e.rs` runs five tasks through the whole pipeline on a
gated `main`. The gate requires `ci/build` from `service:ci`. The test injects these
failures:

1. **Worker crash.** A worker claims `api` and never sends a heartbeat. After the lease
   expires, the task goes to another worker with a higher fencing token. The crashed
   worker's late completion is rejected with `StaleLease`.
2. **Coordinator restart.** The coordinator is dropped and reopened from its journal. Task
   state and attempt counts survive.
3. **Overlapping scopes.** `docs-a` and `docs-b` both edit `shared/notes`. While `docs-a`
   runs, `docs-b` is deferred, and the reason is recorded.
4. **Concurrent landing.** `api` and `docs-a` run at the same time. One wins the race. The
   gate refuses the other's rebased tree, which has no check result yet. The repair loop
   checks it again and lands it. The test asserts that every refusal is for missing
   evidence, never for a failed check.
5. **Concurrent human edit.** Alice lands an append to `shared/notes` while `docs-b` runs.
   The agent's change conflicts, and the resolver repairs it with both appends kept.
6. **Lost Land response.** Storage commits the `client` land and then reports UNAVAILABLE.
   The retry gets the recorded result, and `main` advances once.
7. **Regression the merge check misses.** `tune` sets `timeout=0`. The merge check passes,
   but the nightly check fails on `main`. Bisection names `tune`'s landing. A revert is
   built on the tip, checked through the gate and landed.

At the end the test asserts the following. Every task succeeded. Every intended edit is on
`main` exactly once. The regression is gone. `main` advanced exactly once per change: seven
advances after the seed. The audit log shows a gate decision for every land. The test
passed in 5 of 5 consecutive runs.

## Not covered

- **Backlog items not started:** T14 (GitHub to Scion sync), T17 (path-name redaction) and
  all of P2: T18 multi-repo, T19 regional read-through cache, T20 snapshot bootstrap, T21
  lazy virtual checkouts, T22 filesystem-notification status, T23 chunked large blobs.
- **GC scope.** T16 reclaims orphan bytes only. Changesets that no ref reaches, such as
  abandoned agent attempts, are not collected, because the metadata store has no
  row-deletion API. GC is a library call. No server task or CLI command runs it yet.
- **Search scope.** The T13 index is in memory, holds one revision, and matches literal
  strings only. It is a library, not a server RPC.

- **Durable backend.** T10 and the benchmark ran only on the in-memory backend, because
  Docker was not available. The tests are backend-agnostic: the helper
  `durable_or_memory_cluster()` picks CockroachDB + S3 when `SCION_TEST_CRDB_URL` and
  `SCION_TEST_S3_ENDPOINT` are set. The workspace and repair modules have not been run
  against a real network partition or a real process crash.
- **Agents and resolvers.** The resolver shipped here, `AppendResolver`, only merges
  pure appends. Anything else escalates. An LLM-backed resolver plugs into the `Resolver`
  trait. `CommandAgent` runs any CLI agent.
- **Unrecorded deferrals.** A task that is never granted, because every
  ready task overlaps, leaves no `Decision`. Its deferral shows only once another task is
  granted past it.
