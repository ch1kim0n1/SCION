# Vision

Scion is meant to be the shared memory, coordination layer and transactional foundation for
software built by large numbers of autonomous agents working alongside humans.

## The problem

Writing code is no longer the scarce resource. The scarce resources are coordinating
changes, verifying them and integrating them. Git was built around human-speed writers
with full local clones, branches as the unit of coordination, and a single mutable ref per
branch. At agent scale those assumptions cost a great deal:

| Git assumption | Cost at agent scale | Scion direction |
| --- | --- | --- |
| Every writer has a full clone | Workspaces become I/O bound, and 10k workspaces mean 10k clones | Server-side history, content-addressed fetch on demand, sparse and lazy checkouts |
| Branches coordinate work | Agents discover conflicts only at merge time | Registered intents and scopes, advisory reservations, overlap detection before work starts |
| CI results are tied to a commit | Every unrelated merge makes every pending result stale | Evidence bound to the content each check reads (`check_inputs`), reused across lands |
| One ref, one writer at a time | Global serialization on `main` | Optimistic compare-and-swap today; integration domains and batching under study (see RESEARCH.md) |
| Conflicts are overlapping text | Clean merges that break the build land anyway; real conflicts need humans | Affected-build integration checks, layered resolvers, and escalation that carries evidence |
| A commit is a diff plus a message | No machine-readable intent, dependencies or evidence | Changeset metadata, task and decision records, a gate evidence log, an audit trail |

## Targets (minimum acceptance)

- 30,000 independently verified, meaningful changes integrated in a real 24-hour period.
- 1,000 concurrent writing agents and 10,000 concurrent workspaces.
- Sustained bursts of 50 integration requests per second.
- Repositories with more than 100 million lines of code.
- No scheduled downtime, and every accepted change has provenance and can be reversed.
- Git repositories can migrate in and out with documented fidelity.

After that, find the limits on the path to 100,000 and then 1,000,000 changes a day.

## Principles

1. **Evidence before claims.** A number is a measurement only if it is reproducible from a
   committed command. Projections are labelled as projections.
2. **Correctness over throughput.** A wrong integration, or a wrong acceptance of
   verification evidence, is worse than a slow one.
3. **Complexity must pay for itself.** Every new mechanism comes with a benchmark or test
   that shows its value.
4. **Nothing is sacred.** Subsystems are replaced when measurements show they limit the
   targets.

See ROADMAP.md for milestones and PROGRESS.md for where things stand.
