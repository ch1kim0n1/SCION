# Continuation state (session 2026-12-18)

## Done in code
- CRDB: multi-row VALUES inserts replace UNNEST (planner full-scan fix); prepare_cached only for <=16 rows; test pool 128.
- Staged create through LandBatcher when land.batch_max > 1; batched lands now report to the land metrics observer.
- Hash-chained audit log (P-SEC-4): migration 0005_audit_chain, scion_store::{audit_hash, chain_rows, verify_audit_chain}, MetaStore::audit_chain, conformance case `audit_chain`, CRDB tamper test `external_crdb_audit_chain_detects_tampering`, fsck violation `AuditChain`, `scion-server fsck` prints the audit head.
- Signed check attestations (P-SEC-2): scion_core::attest, scion_auth::attest, policy `reporter_keys`, RecordCheckRequest.signature, gate verifies at record and evaluation time, `scion review --sign-key FILE --repo NAME`. Reporter keys are part of the policy epoch, so key rotation invalidates old evidence.
- StructuralResolver (scion-agents::resolve), merge_regions advisory API, conflict_corpus example.
- Soak harness (scion-conformance soak), HA compose + scripts/ha-drill.sh, Prometheus alerts + tests, docs/operations/runbooks.md.

## Verification
- `scripts/check.sh`: passed.
- `cargo test -p scion-store-crdb --test crdb_external -- --test-threads=4` with CockroachDB and MinIO: 16/16 passed.
- `cargo test -p scion-conformance --test complexity external_gates_at_1e3_and_1e5_files -- --nocapture` with CockroachDB and MinIO: passed; `land_rebase_meta_txns` was 21 at both sizes (the earlier 27-vs-21 failure did not reproduce).
- `promtool check rules deploy/prometheus/scion-alerts.yml` and `promtool test rules deploy/prometheus/scion-alerts.test.yml`: passed.

## Next steps
1. Corpus run (conflict_corpus on git and rails) was stopped before finishing; rerun and record numbers honestly.
2. HA drills, 10-minute soak, then the docs listed in PRODUCTION_READINESS / ROADMAP.
3. `object_upload` meta_txns test is flaky under parallel load; rerun it when changing upload or staging.
