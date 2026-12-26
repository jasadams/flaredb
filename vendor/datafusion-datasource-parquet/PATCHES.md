# FlareDB patches to datafusion-datasource-parquet

Upstream: the crates.io release `datafusion-datasource-parquet` 56.0.0, without
`benches/` (and its `[[bench]]` sections), `Cargo.lock` and `Cargo.toml.orig`.

## Float min/max do not describe every row (FLA-274)

Upstream issue: apache/datafusion#15812 (open): Parquet min/max statistics leave
NaN out. A column is treated as float when it is, or contains, `Float16`,
`Float32` or `Float64`. Other columns are unchanged.

Two places drew a conclusion about every row from those bounds:

- `src/opener/mod.rs`, `constant_value_from_stats`: a column with min = max and
  no NULLs was replaced by that number. `.load` reading `[1.0, NaN]` saved
  `[1.0, 1.0]`. Also wrong in 55.1.0.
- `src/pruning.rs`, `build_inverted_predicate`: DataFusion 56 skips the row
  filter for a row group, or for pages under an unordered `LIMIT`, when the
  statistics say every row matches. `<`, `<=` and `BETWEEN` returned NaN rows,
  which 55.1.0 excluded. It is the only source of that proof.

Files that statistics rule out are pruned as before.

Remove this directory and the `[patch.crates-io]` entry when upstream no longer
treats float statistics as covering NaN.
`tests/integration/float_nan_pruning_e2e.rs` shows whether a release does.
