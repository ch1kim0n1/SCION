# Production readiness

Status legend: ✅ done with evidence · 🟡 partial · ❌ missing.

| Id | Area | Status | Notes |
| --- | --- | --- | --- |
| P-COR-1 | Write ordering and crash safety | ✅ | SPEC 5.3/19 crash tests, `fsck` |
| P-COR-2 | Land exactly once | ✅ | Lock-free and group-commit paths; `landbench` reconciliation |
| P-COR-3 | Verification gate | 🟡 | Exact-content binding is done. Hermeticity of declared inputs is not enforced (A1) |
| P-PERF-1 | 50 lands/s burst | 🟡 | Integration at 95–243 lands/s on durable-local (single node). End to end with concurrent creates: about 28/s. No production-like cluster yet |
| P-PERF-2 | 30k changes per day sustained | ❌ | No soak has been run |
| P-PERF-3 | 100M+ LOC repository | ❌ | Not benchmarked |
| P-SCALE-1 | 10k workspaces | ❌ | Sparse working copies exist; no load test |
| P-HA-1 | Server HA | 🟡 | Stateless servers share storage (benchmarked with 3 servers); no failover test |
| P-HA-2 | Database HA | ❌ | Only single-node CockroachDB is tested |
| P-DR-1 | Backup and restore | ❌ | Not designed |
| P-OPS-1 | Metrics | 🟡 | Prometheus metrics in the server; no dashboards or alerts |
| P-OPS-2 | Runbooks | ❌ | — |
| P-SEC-1 | AuthN and AuthZ | ✅ | Device flow, service principals, path and ref ACLs |
| P-SEC-2 | Evidence integrity | 🟡 | Reporter allow-list; no signed attestations |
| P-SEC-3 | Sandboxed checks | ❌ | `ci::run_check` runs on the host |
| P-SEC-4 | Audit integrity | 🟡 | Audit rows exist; not tamper-evident |
| P-SEC-5 | Path-name redaction | ❌ | T17 |
| P-GIT-1 | Git interop | ❌ | Draft gateway only (T14) |
| P-GC-1 | Orphan bytes GC | ✅ | `store_gc` (as a library; no scheduled service) |
| P-GC-2 | Unreachable history GC | ❌ | — |
