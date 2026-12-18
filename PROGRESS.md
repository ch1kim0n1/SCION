# Progress

The newest entries are first. All work is on the local branch `agent-workflow-backlog` and
has not been pushed.

## 2026-12-17

- **Input-scoped check evidence.** Added `check_inputs` to ref policy. Evidence is bound to a
  digest of the declared paths. Synthetic result: 99.2% fewer check runs. Soundness tests
  pass.
- **Durable land benchmark.** `land_writers --backend durable` now reports writer errors and
  supports `--land-batch`.
- **Group commit (`land.batch_max`).** `scion_history::LandBatcher` runs one combiner per
  ref.
  - Requests are checked individually and failures are isolated per request.
  - One CAS publishes each batch.
  - The order-independent reads run concurrently.
  - Durable-local result at 100 writers: from 1.9 to 18.2 lands/s.
  - Tests: `agents_land_batch`.
- **Mission docs.** VISION, ARCHITECTURE, ROADMAP, RESEARCH, BENCHMARKS, INVARIANTS,
  THREAT_MODEL, PRODUCTION_READINESS, PROGRESS and NEXT_SESSION.

## Before 2026-12-17

Backlog items T1–T13, T15 and T16 are done. See `docs/agents.md` and the git log.

## Against the north-star targets

| Target | Status |
| --- | --- |
| 50 lands/s burst | Best durable-local result is 18.2/s. Not met |
| 30k changes per day | No soak has been run. Not measured |
| 1,000 writers | Synthetic: 1,000 writers reconciled. Durable: up to 500 |
| ≥95% less redundant verification | 99.2% (synthetic; assumes hermetic inputs) |
| Zero invalid evidence accepted | Holds in the soundness tests; not proven under adversarial checks |
| ≥90% autonomous conflict resolution | Not measured (only the `AppendResolver` exists) |
| Git replaceability | Not started (T14) |
