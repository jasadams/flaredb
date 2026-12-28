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

Drop these two parts, and the one below, when upstream no longer treats float
statistics as covering NaN. The directory and its `[patch.crates-io]` entry go
only when every part here has gone, the FLA-280 one included.
`tests/integration/float_nan_pruning_e2e.rs` shows whether a release handles NaN.

## Float min/max skip rows that hold NaN (FLA-276)

Same upstream issue. `src/row_group_filter.rs` and `src/page_filter.rs` pruned row
groups and pages, including under a top-N's dynamic filter, by bounds that leave
NaN out. `x > 100`, `x = 'NaN'` and `x <> 1` lost NaN rows, and a NaN with the
sign bit set, which sorts below every number, was lost from `x < 0`.

`src/float_bounds.rs` gives a float container no bounds unless its NaN count is
zero, as the Parquet specification asks of a reader. It follows upstream draft
apache/datafusion#27290 (the alternative, #24804, was not followed). Drop this
part when a release with that change, or another that reads `nan_count`, is in.

**Except when the filter lets no NaN of the column through.** `c < v` and
`c <= v` reject a NaN, `c > v` and `c >= v` a -NaN, and `c = v` and `c IN (..)`
both, for non-NaN, non-NULL literals `v`. An AND rejects what either side does
and an OR what both do. When both signs are rejected the column's bounds are used
whatever the NaN counts, so `BETWEEN`, `=`, `IN` and an OR of them still skip.
The column may be under casts to float types (the planner's, for a `REAL` column
compared with a decimal literal, and the reader's, for a file with field ids). A
dynamic filter is judged on the snapshot its pruning predicate was built from,
and page pruning on all the terms before it splits them. Upstream's draft has no
such exception; carry it over if the upstream change that replaces this patch
does not.

So a one-sided, `<>`, `NOT` or NaN filter reads every row group and page that
holds NaN or records no count (files from `parquet` before 60 or from
`pyarrow`). FlareDB's own whole-file check (`crates/flaredb-engine/src/segment_index.rs`) applies the
same rule to a column's conditions.

## Row access worked out when a file is opened (FLA-280)

`src/access_plan.rs` adds `DeferredParquetAccessPlan`, a `PartitionedFile`
extension holding a function, and `src/opener/mod.rs` runs it in
`prune_row_groups`: after file-level pruning, the footer load and the byte-range
pruning, and before anything that reads the access plan. Upstream has no such
hook: the opener takes `ParquetAccessPlan` and `ParquetRowSelection` from the
extensions as they were before the footer was loaded.

FlareDB turns a file's matching rows (indexes, upsert validity) into a row
selection with it, so a file a top-N skips by its min and max costs no footer
read and no selection. It is a correctness filter, so an opener that ignored it
would return replaced rows; the engine names the type, and so does not compile
against the published crate. Drop it when upstream can do the same.

## A marker the engine refers to (FLA-275)

`src/mod.rs` adds `pub const FLAREDB_PATCHED`. `[patch]` entries apply only from the
top workspace, so a program that embeds the engine without this one would get the
published crate, and wrong results with no error. `flaredb-engine` names the
constant, so that build fails instead. Drop it together with the patch.
