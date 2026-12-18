# Threat model

## Assets

Source content, path names, history metadata (authors and messages), refs, gate evidence,
audit logs, credentials and tokens, and build artifacts.

## Actors

| Actor | Trust | Capabilities |
| --- | --- | --- |
| Human engineer | Authenticated through GitHub device flow | Path and ref permissions set by policy |
| Autonomous agent | Service principal, **untrusted output** | Writes only within the policy and the task scope |
| CI reporter | Service principal, trusted to report truthfully | Records check results for gated refs |
| Administrator | Trusted | Policy, redaction, purge, forced ref updates |
| External attacker | Untrusted | Network access, stolen tokens |
| Compromised agent | Untrusted | Everything its principal may do |

## Threats and controls

| Threat | Control today | Gap |
| --- | --- | --- |
| An agent lands unverified code | Land gate: required checks on the exact content (I7) | Checks run outside Scion; a reporter's truthfulness is assumed |
| An agent forges CI evidence | Only `check_reporters` may record checks, re-checked against the current policy | Evidence is not signed with an attestation from the runner |
| An agent approves its own change | Authors are excluded from the approval count | An agent with two principals could still do it (identity linking) |
| Unrelated evidence is reused for different content | Binding to the content digest (I8) | Hermeticity of declared inputs (A1) |
| An agent writes outside its task scope | Path ACL plus `workspace` scope check before commit | Scope is not enforced by the server per task |
| Secret content leaks through search | Access checked at query time on the blob and its path (I12) | The index itself holds plaintext and must be protected |
| Path names leak | Path ACLs on reads | T17 path-name redaction is not implemented |
| History is tampered with | Content addressing; an audit log in the metadata store | The audit log is not hash-chained or externally anchored |
| A stolen token is used | Short-lived signed tokens and keyring rotation | No per-agent rate limits or quotas |
| Build workloads escape | None. `ci::run_check` runs commands as the host user | Hermetic sandboxing is required (PRODUCTION_READINESS P-SEC-3) |
| Resource exhaustion (DoS) | Server limits (`scion-core` Limits) | No per-tenant quotas, and no backpressure in the agent layer |
| Two tenants interfere | Single tenant per deployment | Multi-tenant isolation is not designed |
