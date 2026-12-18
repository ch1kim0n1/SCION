# Scion operations runbooks

Status: operator reference for scion-server deployments (PRODUCTION_READINESS P-OPS-2).
Alert rules: `deploy/prometheus/scion-alerts.yml` (unit tests in
`deploy/prometheus/scion-alerts.test.yml`, run with `promtool test rules`). Each alert links to
one section below. Drill results that back these procedures are in
`docs/operations/ha-drills.md`.

## Architecture in one paragraph

`scion-server` processes are stateless. All state lives in CockroachDB (metadata, refs,
landed index, derived rows, audit log) and in an S3-compatible bucket (object bytes above the
inline threshold). Any server can serve any request, so servers sit behind a gRPC load
balancer and scale horizontally. Clients retry `UNAVAILABLE`, and `Land` is idempotent per
`(ref, change_id)`, so a retry after a lost response returns the recorded result instead of
landing twice. Group commit (`[land] batch_max > 1`) combines concurrent lands of one ref
inside one server; each server runs its own combiner.

## ScionServerDown

A server stopped answering metrics scrapes.

1. Check the process and its last log lines (`journalctl -u scion-server` or the pod logs).
   Startup failures print the configuration error and exit non-zero.
2. Check `/readyz` on the instance. It probes the metadata store, the object store and the
   policy. A failing probe names the dependency.
3. If one instance is down and the others are healthy, clients fail over through the load
   balancer; restart the instance. Restarting is always safe: no state is held in the
   process (see the server-kill drill).
4. If every instance is down, the cause is shared: CockroachDB, the bucket, or a bad
   configuration rollout. Go to the matching section.

## ScionUnavailableErrors

More than 2% of RPCs fail with `UNAVAILABLE` for 10 minutes.

1. Break the rate down by RPC: `sum by (rpc) (rate(scion_rpc_duration_seconds_count{code="UNAVAILABLE"}[5m]))`.
2. Server logs carry the subcode:
   - `store_unavailable`: CockroachDB is unreachable or a node is down. Check
     `cockroach node status` and the DB console. With three-way replication the cluster
     keeps serving with one node down; a second lost node makes ranges unavailable.
   - `txn_retry`: serialization retries exhausted. Usually a hot row: check
     `ScionRefContention` and the DB contention dashboard.
   - `land_contention`: a ref lost its CAS too often. See `ScionRefContention`.
   - `rate_limited`: per-principal limits (SPEC 10.5). Raise `[rate_limit]` for that principal
     class only if the traffic is legitimate.
3. Object-store errors show as `store_unavailable` from the blob client. Check the bucket's
   health and credentials.

## ScionIntegrityFailure

Stored bytes do not hash to their id (SPEC 16.1 class 7). This never happens in normal
operation. Treat it as possible storage corruption or tampering.

1. Do not delete anything. Integrity failures are evidence.
2. Find the object ids in the server logs (`integrity` events name the id and tier).
3. Run `fsck` (see `docs/testing.md`) against the repository to find every affected object.
4. Restore the affected rows or bucket objects from backup (see "Backup and restore").
   Object ids are content hashes, so a restored object is verified on first read.
5. File a security incident if the cause is not a known storage fault.

## ScionLandLatencyHigh

Land p99 above 10 seconds for 15 minutes.

1. Check whether the load grew: `sum(rate(scion_land_attempts[5m]))`.
2. Check `ScionRefContention`. Many servers landing to one ref compete for one CAS row.
   Group commit (`[land] batch_max = 64`) reduces this inside a server.
3. Check the CockroachDB statement and contention dashboards for slow statements. Known
   cause, fixed in this version: batched inserts that planned a full scan of the repository
   key range on stale statistics (see BENCHMARKS.md, end-to-end section).
4. Check admission-control queueing on the database (`admission.wait_durations.kv`). Queueing
   above 1 s at p99 means the database is CPU-bound: add nodes or vCPUs.

## ScionLandFailures

More than 20% of lands fail for 15 minutes.

1. Group by code in the server logs (`land failed` events carry `code`).
2. `MERGE_CONFLICT` is expected under real contention: agents should run
   `land_with_repair` (structural resolver, then escalation).
3. `PERMISSION_DENIED` after a policy change: check `scion_policy_epoch_info` and the last
   `acl.toml` rollout.
4. `INVALID_ARGUMENT` from a verification gate: a required check is missing or stale. Check
   the CI reporter's health.

## ScionRefContention

One ref loses more than 5 CAS races per second.

1. Enable group commit if it is off (`[land] batch_max = 64`).
2. With several servers, each server's combiner races the others for the same row. Route
   lands of one ref to one server (consistent hashing on the ref name at the load balancer)
   to remove cross-server contention.
3. Split independent work onto separate refs (integration domains) if one ref carries
   unrelated teams' lands.

## ScionDeriveBacklog

Lazy derivation backlog above 1000 for 30 minutes.

1. Eager types (history, git mapping) never queue: they run inside the write. The backlog is
   lazy types (blame, path log) waiting for a lease.
2. Check derive errors in the logs. A failing derive is retried; a deterministic failure
   repeats and needs a fix.
3. Add servers, or raise the derive worker count, if the backlog only grows with load.

## ScionRedactionLag

A tier has not applied the latest redaction epoch for more than 5 minutes (SPEC 13.3).

1. This is a compliance issue: purged content may still be served from the lagging tier.
2. Server tier: check the redaction refresher in the logs; it polls the `redactions` table.
3. Daemon tier: daemons that cannot reach the server cannot learn of redactions. They serve
   cached content only within `redaction_poll_interval_ms` after losing contact; check the
   daemon fleet's connectivity.
4. Follow `docs/operations/backup-retention.md` for the purge runbook itself.

## Backup and restore

Backups are CockroachDB `BACKUP` of the repository database plus bucket versioning or
replication for the object bytes. Retention limits are in `backup-retention.md` (30 days at
most). The restore procedure, drilled in `ha-drills.md`:

1. Stop writes: scale servers to zero, or set the load balancer to reject writes.
2. Restore the database: `RESTORE DATABASE <db> FROM LATEST IN '<collection>'` into a new
   database name, then point the servers' `metadata.url` at it.
3. Object bytes are content-addressed and never rewritten, so the live bucket stays valid
   for every row of an older backup. Only purged objects can be missing; they are reported
   as REDACTED, which is the intended state.
4. Start one server and run `fsck` on the repository. It must report zero dangling
   references before writes are reopened.
5. Changes landed after the backup are lost from the database. Their bytes may still be in
   the bucket; `store_gc` removes the unreferenced ones after its grace period.

## Routine operations

- **Rolling restart or upgrade.** Restart servers one at a time behind the load balancer.
  In-flight requests on the stopped server fail `UNAVAILABLE` and clients retry on another
  server. The server-kill drill measured zero lost lands across a hard kill.
- **Schema migrations** run at startup and are additive. A server older than the schema
  refuses to start (`schema too new`) instead of writing with old assumptions.
- **Scaling.** Add servers for CPU-bound RPC load. Add CockroachDB nodes when admission
  queueing or CPU on the database is the limit. Land throughput per ref is bounded by one
  CAS row; see `ScionRefContention`.
