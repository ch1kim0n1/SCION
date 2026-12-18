# Roadmap

Milestones are ordered by how much they unblock the north-star targets in VISION.md. A
milestone is done only when its exit check is a committed, reproducible measurement or test.
Status as of 2026-12-17.

## M0: Agent workflow foundations (done)

Backlog items T1–T13, T15 and T16: coordination, CI, impact analysis, repair, regression
bisection, rename detection, search, `scion review` and orphan GC. See `docs/agents.md`.

## M1: Verification that scales (in progress)

- [x] Input-scoped check evidence (`check_inputs`), so unrelated lands do not invalidate CI.
      Exit check: `agents_scoped_evidence`, 99.2% fewer check runs in the synthetic setup.
- [ ] Derive `check_inputs` from the dependency graph (`affected::CrateGraph`) instead of
      declaring them by hand.
- [ ] Continuous full-suite sampling to detect undeclared inputs (assumption A1).
- [ ] Hermetic check runner that exposes only the declared inputs.

## M2: Integration throughput on durable storage (in progress)

- [x] Durable land benchmark with reconciliation (`land_writers --backend durable`).
- [x] Group commit (`land.batch_max`): one ref CAS per batch, with failures isolated per
      request.
- [x] Batched persistence through `Staging` and `commit_changesets`. Integration runs at
      95–243 lands/s on durable-local.
- [ ] End-to-end throughput: CreateChangeset and upload under concurrency (about 28/s).
- [ ] Cross-server combining: route a ref's lands to one combiner to avoid CAS contention
      between servers.
- [ ] Integration domains: independent refs or subtrees that do not share one CAS row.
- [ ] Exit check: 50 lands/s sustained for 10 minutes on a 3-node CockroachDB cluster with
      zero reconciliation errors.

## M3: Long-running services

- [ ] Coordinator service (`coord` + `board` behind gRPC), with fencing across restarts.
- [ ] CI service: a leased job queue, runner pool and evidence reporting.
- [ ] GC service: orphan GC on a schedule, plus GC of unreachable history.
- [ ] Merge queue with batching and bisection on failure, built on group commit.

## M4: Semantic conflict intelligence

- [ ] Resolver plug-in backed by an LLM, with evidence-carrying escalation (the interface
      exists in `repair::Resolver`).
- [ ] Corpus of real conflicts, with the autonomous-resolution rate measured against the
      90% target.

## M5: Git replaceability

- [ ] Git smart-HTTP gateway (T14, see the draft in `docs/git-gateway.md`).
- [ ] Two-way sync and import/export fidelity tests on public repositories.
- [ ] Path-name redaction (T17).

## M6: Production

- [ ] Multi-node CockroachDB, high availability for the server, documented disaster-recovery
      drills.
- [ ] 24-hour and 72-hour soaks with injected faults (RESEARCH R6).
- [ ] Security: signed evidence attestations, a hash-chained audit log, per-principal quotas.
