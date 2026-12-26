# FlareDB patches to datafusion-physical-plan

Upstream: the crates.io release `datafusion-physical-plan` 55.1.0, without
`benches/` (and their `[[bench]]` sections), `Cargo.lock` and `Cargo.toml.orig`.

## Joins spend tokio's cooperative budget (FLA-258)

Upstream issues: apache/datafusion#28543 and #19358.

A join could run for the whole query without returning `Pending`, so a query
timeout could not cancel it and, with every worker held, nothing else on the
runtime (the timer, `/health`, other queries) could run.

Changed files, budget calls only (`eval_filter_for_inner_slice` became `async`
to hold one):

- `src/joins/hash_join/stream.rs`
- `src/joins/cross_join.rs`
- `src/joins/nested_loop_join.rs`
- `src/joins/sort_merge_join/materializing_stream.rs`
- `src/joins/sort_merge_join/bitwise_stream.rs`

Not patched, because no query entry point can reach them: the symmetric hash join
(chosen only for unbounded inputs) and the piecewise merge join (off by default,
and `SET` has no effect at the entry points).

Remove this directory and the `[patch.crates-io]` entry when upstream releases a
fix. `tests/integration/join_cancel_e2e.rs` shows whether a release has it.

## MIN/MAX dynamic filter skips rows it needs (FLA-269)

Upstream fixes: apache/datafusion#25579 and #24817, backported as they are. Both
are first released in 56.0.0 (neither is in 55.2 or 55.3).

An ungrouped query with two or more `MIN`/`MAX` could answer wrongly, depending
on timing: the filter the aggregate pushes into the scan left out an aggregate
that had no bound yet (a typed NULL was not recognised as no bound), or one whose
argument is not a plain column, and then pruned rows only that aggregate needed.

Changed files:

- `src/aggregates/aggregate_stream.rs`: no filter until every aggregate has a
  bound; a typed NULL counts as NULL when bounds are combined (#25579).
- `src/aggregates/mod.rs`: no dynamic filter unless every aggregate is `MIN`/`MAX`
  of a column (#24817).

Remove these changes when the pinned DataFusion is 56.0.0 or later.
`tests/integration/minmax_dynamic_filter_e2e.rs` shows whether a release has them.

