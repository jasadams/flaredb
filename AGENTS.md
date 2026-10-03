# Agent instructions

Read `CLAUDE.md` for project direction and engineering requirements.

## Delegation

Proactively delegate suitable independent subtasks when doing so improves speed,
coverage, or review quality. Give each agent a clear scope and expected result,
avoid overlapping edits, and keep short or dependent tasks local. The coordinating
agent remains responsible for integration, verification, and waiting for required
delegated work before finishing.

## Architecture: single-node first, distributed execution later

**Keep storage access, local execution, and coordination cleanly separated.**
This rule applies to implementation, design, triage, and review by every agent.

- **Storage access** owns reading and writing data, snapshots, indexes, and row
  validity. Expose storage through providers and explicit interfaces; keep worker
  scheduling and network exchange out of storage implementations.
- **Local execution** owns DataFusion operators that process Arrow batches within
  a worker: scans, filters, joins, and aggregates. Keep cluster membership, remote
  dispatch, and distributed scheduling outside these operators; future exchange
  operators should connect execution stages through explicit interfaces.
- **Coordination** owns planning and scheduling work across workers, selecting
  snapshots, dispatching stages, and managing exchanges, cancellation, and failure
  handling. Keep it separate from storage details and local operator algorithms.

DataFusion is a foundation for future MPP execution, not a restriction against it.
A future distributed planner can use distribution metadata and statistics to
choose local, broadcast, or shuffle joins and insert exchanges between stages.
Keep persistent data placement distinct from temporary query-time redistribution.
Read replicas serving separate queries do not constitute MPP execution of one query.

For changes touching these boundaries, explain which layer owns the behavior and
flag coupling that would require rewriting storage or local execution to add MPP.
Use small interfaces where needed; this principle does not require building a
distributed runtime or speculative abstractions in current single-node work.
