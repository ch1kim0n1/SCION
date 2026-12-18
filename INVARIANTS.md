# Invariants

These are the correctness invariants the system must never violate. Each one lists the
evidence that currently checks it. An invariant without evidence is a gap and is tracked
in PRODUCTION_READINESS.md.

| # | Invariant | Evidence |
| --- | --- | --- |
| I1 | Object bytes hash to their id | `scion-store/src/fsck.rs` (DigestMismatch), store tests |
| I2 | A `live` objects row implies durable bytes | `store_repo.rs` (`assert_rows_imply_bytes`), `store_gc.rs` stalled-upload test |
| I3 | Changesets reference only existing objects, and their delta equals the tree diff | `fsck` (MissingObject, DeltaMismatch), crash tests (SPEC 19) |
| I4 | Each ref advances only by a version-checked CAS | `scion-testkit` lincheck, `rpc_contracts.rs` |
| I5 | An acknowledged land is in history exactly once | `landbench` reconciliation (memory: 18/18 levels; durable: see BENCHMARKS.md), `agents_e2e.rs` |
| I6 | A retried Land after a lost response returns the recorded result and lands nothing new | `landbench` `dropped` scenario, `agents_e2e.rs` |
| I7 | A gated ref moves only when every required check passed on the exact landed content and the required approvals of that content exist | `cli_gate.rs`, `agents_e2e.rs` |
| I8 | Reused check evidence is valid only if every declared input is byte- and mode-identical | `agents_scoped_evidence.rs` (edit, add, delete, mode, restore, declaration change) |
| I9 | A stale lease can never complete or fail a task | `agents_coord.rs`, `agents_e2e.rs` |
| I10 | Fencing tokens increase strictly, even across coordinator restarts | `agents_coord.rs` |
| I11 | Repair never force-writes a ref, and escalations carry base, ours, theirs and evidence | `agents_repair.rs` |
| I12 | Search never reveals a path or content the subject cannot read, including in counts | `agents_search.rs` |
| I13 | Orphan GC never deletes bytes that have a row, and an upload that stalled restores its bytes | `store_gc.rs` |
| I14 | Redacted content is never served, and redaction propagates within SPEC 13.3 bounds | redaction tests, `rpc_contracts.rs` |

## Assumptions the invariants depend on

- **A1. Checks are hermetic with respect to their declared inputs (I8).** If a check reads
  a path that is not declared, reused evidence can be wrong. Nothing enforces this today.
  Planned mitigations, tracked in RESEARCH.md R3:
  - derive inputs from the dependency graph;
  - run the full suite in the background on a sample of lands and compare;
  - run checks in a sandbox that only exposes the declared inputs.
- **A2. CockroachDB provides serializable transactions and S3 provides read-after-write
  consistency.** This is tested on single-node CockroachDB and MinIO only.
