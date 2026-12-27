# FlareDB patches to datafusion-physical-plan

Upstream: the crates.io release `datafusion-physical-plan` 56.0.0, without
`benches/` and `tests/` (and their `[[bench]]` and `[[test]]` sections),
`Cargo.lock` and `Cargo.toml.orig`.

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
fix. `crates/flaredb-engine/tests/integration/join_cancel_e2e.rs` shows whether a release has it.

## A marker the engine refers to (FLA-275)

`src/lib.rs` adds `pub const FLAREDB_PATCHED`. `[patch]` entries apply only from the
top workspace, so a program that embeds the engine without this one would get the
published crate, and wrong results with no error. `flaredb-engine` names the
constant, so that build fails instead. Drop it together with the patch.
