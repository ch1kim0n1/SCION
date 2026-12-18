# Research log

Each entry records a hypothesis, the experiment, the result and a decision. Negative results
stay in this log.

## R1: Why durable lands are slow (open)

**Hypothesis.** Land latency on durable storage is dominated by sequential metadata round
trips, not by CPU.

**Experiment.** `land_writers --backend durable`. The environment is single-node CockroachDB
and MinIO in a Colima VM on one laptop. Per-round timings come from the batch combiner
(`tracing` debug `land batch round`).

**Result (2026-12-17).**
- Lock-free Land, independent changes: 5.9–8.0 lands/s with 10 writers, 4.3 with 50, and 1.2
  with 100. Throughput collapses because every losing CAS discards its rebase work.
- With group commit at 50 writers and 1 server:
  - before the reads ran concurrently: a 45-item batch spent 2.10 s of its 2.10 s round in
    per-item work;
  - after: a 31-item batch spent 80 ms resolving (concurrent) and about 1.2 s in serial
    rebases, roughly 40 ms per rebase.

**Conclusion.** Each rebase is a full CreateChangeset with several metadata round trips:
- a parent existence read;
- a tree existence read and insert;
- eager derivation;
- reads along the skip chain;
- the row insert.

**Next.** Batched persistence (ROADMAP M2) and a count of round trips per rebase.

## R2: Group commit on the hot ref (adopted, behind a config flag)

**Hypothesis.** Most of the lock-free throughput collapse comes from CAS retries.
Publishing many lands with one CAS removes the retries and amortizes the ref read.

**Design.** `scion_history::LandBatcher` runs one combiner per ref and process. Requests are
handled in arrival order, each with the same checks as a single Land, and failures are
isolated per request. One CAS publishes all accepted requests.

**Measured deviations from SPEC 8.4.**
- The ref advances once per batch.
- `LandResult.target` is the batch tip.
- The policy is snapshotted when a request is queued.

**Evidence.**
- `agents_land_batch`: failure isolation, atomic publication, idempotent retry, and
  per-request gate enforcement.
- The `landbench` reconciliation passes with zero lost or duplicate changes.

**Result.** See BENCHMARKS.md.

## R3: Input-scoped verification evidence (adopted)

**Hypothesis.** Binding evidence to the whole tree makes almost every pending check stale
under load. Binding it to the declared inputs restores reuse.

**Result.** Synthetic, in-memory: 16 concurrent disjoint changes and 16 checks.

| Binding | Check runs |
| --- | --- |
| Whole tree | about 2,000 |
| Declared inputs, with reuse | 16 |

That is a 99.2% reduction. The soundness tests pass.

**Open risk.** Assumption A1 (hermeticity). Planned mitigations:
- derive inputs automatically;
- sample full-suite runs;
- sandbox the checks.

## R4: Integration domains (proposed)

**Idea.** Split `main` into independently CAS-ed domains (path prefixes) and publish a
composite tip lazily. **Risk:** cross-domain atomicity and gate semantics.
**Precondition:** R1 is fixed first; otherwise the bottleneck is per-change persistence, not
the CAS row.

## R5: LLM conflict resolution (proposed)

`repair::Resolver` already isolates the resolver behind an interface. It needs a conflict
corpus and a scoring harness before any model is integrated.

## R6: Soak methodology (proposed)

The 24-hour and 72-hour runs need a load generator that does not use the benchmark harness's
in-process cluster. They need real server processes, fault injection (`scion-core::fault`),
continuous reconciliation, and resource tracking.
