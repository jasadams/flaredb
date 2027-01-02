# FlareDB patches to iceberg-rust

Upstream: Apache Iceberg Rust, https://github.com/apache/iceberg-rust,
commit `0c6e6b64a8963ca21d4646352a242771aa2dfa52` (version 0.10.1). It is the
revision `iceberg-datafusion` (apache/datafusion-iceberg
`f6753eae5a3afdb7934eb9971afe659bcbc67410`) is built against, so the two share one
`iceberg` crate. The Apache-2.0 license and upstream NOTICE are kept at this
directory root.

Three crates are copied: `iceberg`, `iceberg-property-macro` and
`iceberg_test_utils` (an `iceberg` dev-dependency). `iceberg-datafusion` is used
unpatched from its own repository. The workspace member list is restricted to the
three copied crates and `Cargo.lock` is pruned to match, with no version changes.
`UPSTREAM_INVENTORY.json` lists the SHA-256 and byte size of every copied file
before patching.

## 1. Parquet read hooks (FLA-134)

Cache seams for the Iceberg reader: the embedding engine shares its footer and
decoded-column caches with Iceberg scans while Iceberg keeps projection, delete
and schema-evolution semantics.

- `arrow/reader/hooks.rs` (new): `ParquetReadHooks` (range-reader wrapper and raw
  stream), `ParquetReadContext`, `RawParquetScan`.
- `arrow/reader/mod.rs`, `pipeline.rs`: `ArrowReaderBuilder::with_parquet_read_hooks`;
  the hook wraps the configured reader before the footer is loaded, and is offered
  the raw stream only for a whole flat file with no predicate, deletes, encryption,
  virtual column or physical INT96. `None` uses the upstream stream.
- `arrow/delete_file_loader.rs`, `caching_delete_file_loader.rs`: delete files use
  the same metadata-reader hook, and keep the Parquet error as the source so a
  memory-pool refusal can be recognised.

A replacement stream must match the projection of `resolved_schema`. Footer
wrappers must preserve `ArrowReaderOptions` and key caches by the loading policy.

## 2. FileIO cache identity (FLA-134)

`io/file_io.rs`: a process-local UUID per authority/configuration, kept by clones
and new on deserialization, so caches can be keyed without reading credentials.

## 3. Row delta commit

`transaction/row_delta.rs` (new), `transaction/mod.rs`: `Transaction::row_delta()`
adds data and delete files in one snapshot over upstream's merging snapshot
producer, and re-checks each position delete's `referenced_data_file` on every
commit attempt. Upstream has no public row delta yet (apache/iceberg-rust#2203);
drop this when it does.

## 4. Row filter columns after folding missing fields (apache/iceberg-rust#4041)

`arrow/reader/row_filter.rs`, `pipeline.rs`: the row filter collects its columns
from the predicate it evaluates, not from the one before missing fields were folded.
Without it a read could return wrong rows or panic when a predicate mixes nested
fields with a column the file does not have (apache/iceberg-rust#3941, introduced
by #3302, which this revision includes). FlareDB reaches it through equality
deletes on an attached table. The upstream tests are carried with it. Drop this
when the pinned revision includes commit `acfdc7fa`.

## 5. Unused-code warning

`expr/visitors/mod.rs`: `strict_metrics_evaluator` is compiled under `cfg(test)`,
as all of its callers are its own tests.

## 6. Rewrite files commit (apache/iceberg-rust#3585)

`transaction/rewrite.rs` (new), `transaction/mod.rs`, `spec/snapshot_summary.rs`,
`public-api.txt`: `Transaction::rewrite_files()` replaces data files with others in
one `replace` snapshot. Taken unchanged from the open pull request at commit
`baf3d9255206352c3584544118fac16a5189f122`, tests and test helpers included, with
two differences. The lines that sit next to code this revision does not have
(`ReplaceTableAction`, `ManageSnapshotsAction`) are placed by hand. Its `cleanup`
body is empty, as in the other actions here: upstream's calls the producer's
clean-up of uncommitted metadata files (apache/iceberg-rust#3938), which this
revision does not have and whose `Transaction::commit` never calls `cleanup`. So a
commit that is retried or refused leaves metadata files behind, as an append does.
Drop this when the pinned revision includes a release that has `RewriteFilesAction`.

## 7. Snapshot properties on a rewrite (ours)

`transaction/rewrite.rs`, `public-api.txt`: `RewriteFilesAction::set_snapshot_properties`,
as on fast append and row delta. This is our addition, not part of #3585: a merge
carries its segment id in the snapshot summary. Drop it only when a release's rewrite
action can set snapshot properties; a release that has #3585 alone is not enough.

## 8. Data sequence number of a rewrite (ours)

`transaction/rewrite.rs`, `transaction/snapshot/merging.rs`, `transaction/snapshot/mod.rs`,
`transaction/snapshot/simple.rs`, `public-api.txt`:
`RewriteFilesAction::set_data_sequence_number`, as Java's
`RewriteFiles.dataSequenceNumber` (which Spark's compaction uses by default). A merge gives
its file the largest data sequence number of the files it replaces, so the file keeps their
place among the others. Not part of #3585. Drop it when a release's rewrite action can set
it.

## Size

Added production lines (test modules excluded):

| Patch | on `665c64e` | on `0c6e6b64` |
| --- | --- | --- |
| Read hooks (reader and delete loaders) | 246 | 248 |
| `to_arrow_with_hooks`, cached manifest loaders, object cache fix | 116 | 0 (upstream API covers them) |
| `iceberg-datafusion` hook types and scan | 37 | 0 (moved into FlareDB) |
| FileIO cache identity | 15 | 15 |
| Row delta | 315 | 232 |
| #4041 | 0 | 9 |
| Unused-code warning | 1 | 1 |
| Rewrite files | 0 | 218 |
| Rewrite snapshot properties | 0 | 12 |
| Rewrite data sequence number | 0 | 26 |
| **Total** | **730** | **761** |

## Integration and verification

The parent manifest patches the pinned Git source of `iceberg` and
`iceberg-property-macro` to these paths. This nested workspace is not a member of
the parent workspace. Format patched files with
`rustfmt --edition 2024 --config skip_children=true` (upstream formats with
nightly, so some unrelated differences are expected).
