# Pinned Iceberg storage hooks

Upstream: Apache Iceberg Rust, https://github.com/apache/iceberg-rust,
commit `665c64e48e8d33797ecb1a421f327edd9b024879` (version 0.10.1).
Apache-2.0 license and upstream NOTICE are retained at this directory root.

`UPSTREAM_INVENTORY.json` lists the SHA-256 and byte size of every unmodified
source file copied from that commit, before applying this patch. The 293 inventoried files (including the original upstream lockfile)
occupy 5,663,607 bytes. The four copied crates include all their upstream tests,
fixtures and READMEs: iceberg, iceberg-property-macro, iceberg_test_utils and
iceberg-datafusion. Other upstream workspace members are omitted. Workspace
package metadata, dependency versions/features and lints are inherited unchanged;
the workspace member list is restricted to these four crates. No new dependencies,
FFI, catalog implementations or distributed execution runtime are introduced.

## Patch surface

- `arrow/reader/hooks.rs`: new optional `ParquetReadHooks` (range-reader wrapper
  and raw stream), `ParquetReadContext` and `RawParquetScan`
  storage interfaces.
- `arrow/reader/mod.rs`, `pipeline.rs`: install the hook after the normal
  ArrowFileReader is configured and before metadata loading. Offer eligible raw
  streams after physical projection/selection planning, before row-ID synthesis
  and the existing schema transformer. `None` uses the original configured
  stream builder. The default builder has no hooks and retains upstream behavior.
- `arrow/delete_file_loader.rs`, `caching_delete_file_loader.rs`: use the same
  metadata-reader hook for Parquet delete files and preserve it when changing
  scan metrics. Delete decoding/filtering remains upstream.
- `io/file_io.rs`: nonpersistent UUID authority/configuration cache identity,
  retained by clones and replaced on deserialization. No properties or secrets
  are exposed by this identity; hook context Debug redacts FileIO and task data.
- `scan/mod.rs`: additive `to_arrow_with_hooks`. Iceberg owns file planning,
  projection, delete evaluation and schema evolution; the hook only supplies
  cache seams while the stream is read.
- `table.rs`: additive public `load_manifest_list_cached` and
  `load_manifest_cached`, which read the same manifests through the table's
  `ObjectCache` (the cache type stays private). FLA-252 resolves each data
  file's adding commit from the manifest entry before the scan planner runs;
  these let that resolution and the subsequent `TableScan` share one manifest
  read instead of each reading every manifest from `FileIO`. No cache policy,
  key or parse changes.
- DataFusion `physical_plan/scan.rs`, `mod.rs`, `lib.rs`: typed
  `IcebergParquetReadHooks` and `IcebergParquetReadHooksFactory` SessionConfig
  extensions route foreign row SQL through the same hooks. The factory uses the
  invoking TaskContext through a named callback trait-object alias.
  No replacement DataFusion operators are added.

Decoded-cache delegation is allowed only for whole flat physical files with no
predicate, deletes, encryption, virtual-column projection or physical INT96.
Split reads, nested data, filter/delete evaluation, row positions, encryption
options and type coercion continue through the configured Iceberg reader. Footer
wrappers must preserve ArrowReaderOptions and distinguish the metadata page/index
loading policy in cache keys. Stable cache authority for reconstructed filesystem
or remote FileIO can use a private hash of canonical serialized factory/config;
in-memory/custom authority additionally requires its process-local identity.
Cache bridges must not retain serialized credentials or emit them in logs.

The embedding FlareDB storage adapter owns immutable identity, footer/decoded
caches and FileIO range access. Iceberg owns physical projection, snapshot/delete
semantics and schema evolution. Worker-local execution consumes Arrow streams;
coordination and future scheduling/exchanges remain outside the hook interfaces.

## Integration and verification

The parent manifest patches the pinned Git source for iceberg and
iceberg-datafusion to these paths; iceberg-property-macro is resolved through the
local workspace dependency. Update the parent lockfile deliberately, then use the
project scripts/dev-build for compilation and tests. This nested workspace is not
an additional parent workspace member. Format only patched Rust files with
`rustfmt --edition 2024 --config skip_children=true` to avoid unrelated upstream
format churn.

Two pipeline tests exercise actual hook calls: raw replacement plus Iceberg field
rename/type promotion and declined replacement/default reader; virtual row-ID
bypass plus delete-file metadata wrapping. Parent bridge tests must verify shared
worker caches through native/Iceberg fallback/foreign SQL entry points, filtered
and delete-bearing metadata reuse, and changed snapshot identities.

The private `strict_metrics_evaluator` module is compiled under `cfg(test)`: all
callers are its upstream unit tests; upstream already marks its constructor and
evaluator unused in production. This preserves the tests while avoiding the
otherwise newly exposed path-dependency dead-code warning. Raw replacement hooks
receive the original scan byte counter so FileIO bridge reads retain IO accounting.

The nested Cargo.lock retains only the 457 package identities reachable by this
reduced workspace from the original 811 identities; no dependency versions were
added or upgraded. Query-bound DataFusion hook factories use the current
TaskContext configuration/runtime, rather than capturing worker startup options.

Prepared admission and its opaque storage guards were deleted in FLA-242: leases
no longer exist, so a scan is re-planned per execution directly from the pinned
Iceberg snapshot. That deletion also removed `admit_tasks`, `ScanLease` and the
DataFusion prepared-admission half; `TableScan::read_tasks` and the DataFusion
`build_table_scan` helper return to their upstream shape. Measured against the
same upstream commit by diffing each changed file and counting added lines
outside the first top-level `#[cfg(test)] mod tests` block (the whole new
`hooks.rs` counts), the production patch was then 381 added lines (247 in the
changed files plus the 134-line `hooks.rs`), down 123 from 504 before FLA-242.

FLA-243 re-homed query-scoped snapshot pinning out of the fork: `admit_current_table`
(`datafusion/src/table/mod.rs`) was deleted because FlareDB now pins the loaded
table itself when it resolves a foreign table for a statement (`IcebergStaticTableProvider`
at its current snapshot), so the five added lines are gone.

FLA-265 removed the last user of the `row_selection` hook (frozen upsert visibility over an
owned cold scan), so the hook and its use in `pipeline.rs` are gone. The production patch is
349 added lines (226 in the changed files plus the 123-line `hooks.rs`).

## FLA-254 spike: carried row delta prototype

`transaction/row_delta.rs` adds a prototype `RowDeltaAction` and
`Transaction::row_delta()`: it commits data files and position/equality delete
files in one snapshot. `SnapshotProducer` now carries added delete files, writes
a separate `deletes` manifest for them, and shares the append-like snapshot
operation between `fast_append` and the row delta. Snapshot summaries stay
non-truncating for additive operations (`is_truncate_full_table()` defaults to
false), so running totals do not reset. The action refuses v3 tables and, on
every commit attempt (including a retry after a conflict), re-checks a delete
file's `referenced_data_file`. It runs its own concurrent manifest walk collecting
only the wanted paths (its added data files plus referenced data files); the
duplicate check remains upstream's unchanged function, and a delete may reference
a data file added in the same row delta. A position delete file should therefore
name one data file and set `referenced_data_file`; a multi-file delete has no
manifest-level reference and cannot be race-checked. Position
delete Parquet files themselves need no fork support: the generic
`ParquetWriter` writes the canonical `file_path`/`pos` schema, and the pinned rev
already reads position deletes.
Upstream `main` gained a dedicated position-delete writer in #2986 (2026-09-14)
but still has no delete-commit action (#1104, PR #2203/#2678/#2785 unmerged), so
this action has no upstream equivalent yet.

Measured the same way as the patch above (added lines outside the first upstream
`#[cfg(test)] mod tests`), the prototype adds **313 lines** and removes 23 across
`transaction/{append,mod,row_delta,snapshot}.rs` (290 net; 119 of the added lines
are the new action). The production patch above is 349 added lines, so the carried
fork is 662 added lines. It is kept on its own commit, to be carried until
upstream #2203 (or its successor) lands or the implementation ticket replaces it;
prefer upstreaming it over carrying it long-term. It has no fork tests, requires
one data file per delete file, and refuses v3 tables.

Strict upstream Clippy on Rust 1.98 fails the unchanged
`spec/values/literal.rs:806` `chunks_exact_to_as_chunks` lint. The same failure was
reproduced with every inventoried Rust source restored from the exact upstream
commit and the same reachable locked dependency identities. **FLA-144** tracks
that independent upstream cleanup; hook validation may allow only that specific
preexisting lint on the command line, without changing upstream source or
production lint policy.
