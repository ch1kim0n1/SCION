# Architecture

The current state, as implemented. The normative contracts are in [SPEC.md](SPEC.md).
Proposed changes are in [RESEARCH.md](RESEARCH.md) until they are measured and adopted.

## Planes

```
 agents / humans / CI
        |
  scion-cli, scion-wc (sparse working copies), scion-agents (coordination, CI, repair)
        |  gRPC (proto/scion/v1/scion.proto: 33 RPCs)
  scion-daemon (per-node object cache, request forwarding)
        |
  scion-server: auth -> policy -> handlers -> history -> store
        |                         |            |
        |                  land gate (gate.rs)  derived data (scion-derived)
        |
  metadata: CockroachDB (scion-store-crdb) | in-memory (scion-store)
  objects:  S3-compatible (scion-store-s3)  | in-memory
```

Layering is enforced by `scripts/layers.toml` and `scripts/check-layers.sh`.

## Data model (SPEC section 4)

- **Objects** are content-addressed (blake3): blobs, trees, Meta and changesets. Bytes are
  zstd-compressed in object storage, and small trees and Meta are stored inline in the
  metadata row.
- **Changesets** have parents, a root tree, a delta against the first parent, Meta, a
  change id and a generation number. They are immutable.
- **Refs** are mutable pointers with a version. Every update is a compare-and-swap on the
  version and writes a `ref_log` row and `landed` rows keyed by change id.
- **Derived data** includes the commit graph, path index, blame, history and git mapping.
  Gate evidence is an append-only log in the `derived` table.

## Write path

1. Upload: bytes are written first, then the row is inserted (SPEC 5.3). Bytes without a
   row are orphans and are reclaimed by `scion-store::gc`.
2. CreateChangeset validates the delta against the parent tree, writes new trees and
   inserts the changeset row and eager derived data in one transaction.
3. Land runs `scion-history::land`, which resolves the stack, rebases it onto the current
   tip, evaluates the land gate on the exact result, and then performs the ref CAS. On
   conflict it retries with backoff. Each change id lands at most once: a retry returns
   the recorded result.

## Verification gate

`scion-policy` ref rules can set `required_checks`, `check_reporters`, `check_inputs`,
`required_approvals` and `approvers`. `scion-server/src/gate.rs` evaluates them during
Land, just before the CAS:

- A check's evidence is bound to the whole root tree. If the check declares
  `check_inputs`, it is bound instead to a digest of the content at those paths.
- An approval is bound to the content key of the stack's deltas.

Reporters and approvers are re-checked against the current policy, authors cannot approve
their own changes, and every decision is audited.

## Agent layer (`scion-agents`)

| Module | Role |
| --- | --- |
| `coord` | Journaled task leases with fencing tokens, dependencies and scope-overlap deferral |
| `board` | Ordered per-repository messages, handoffs and superseding decisions |
| `workspace` | Isolated sparse attempts with identity, scope, budget and preservation |
| `ci` | Revision-keyed check results, leased jobs and a deploy gate |
| `affected` | Crate graph, impact analysis and integration builds |
| `repair` | Rebase, resolve, check the candidate, land, with bounded retries and escalation |
| `regress` | Bisection and checked reverts |
| `renames` | Rename and copy detection |
| `search` | Trigram index with access checks at query time |

## Known structural limits

Measured or self-evident limits. Each has a RESEARCH.md entry.

1. One ref row is the serialization point for every land into `main`.
2. Land latency on durable storage is dominated by a sequence of metadata round trips
   (see BENCHMARKS.md).
3. The agent layer is a set of libraries. There is no long-running coordinator or CI
   service.
4. There is no git wire protocol (only a draft in `docs/git-gateway.md`).
