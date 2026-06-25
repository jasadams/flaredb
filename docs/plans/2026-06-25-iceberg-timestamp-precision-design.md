# Design — Iceberg timestamp precision (ms→µs boundary cast, keep ms-visible)

**Date:** 2026-06-25
**Status:** PROPOSED (direction "boundary cast, keep ms" approved by Jason; this confirms the mechanism)
**Bug:** M3 seal→Iceberg commit fails for every real arcstream table:
`DataInvalid => Unsupported Arrow data type: Timestamp(ms)`.

## Root cause
iceberg-rust `b4c73df` (`crates/iceberg/src/arrow/schema.rs:458-487`) converts only
`Timestamp(Microsecond)` and `Timestamp(Nanosecond)` (± tz). Iceberg's spec has no millisecond
timestamp. All arcstream tables declare `Timestamp(Millisecond, None)` (Pinot ms-epoch convention):
`events.event_time`, `sessions.start_time/end_time`, `profiles.first_seen/last_seen/updated_at/timestamp`.
M1 (local) / M2 (S3-no-sink) write via plain `ArrowWriter` and handle ms fine — this is purely an
**Iceberg-boundary** failure.

## Decision (Jason): boundary cast, keep ms
- Declared FlareDB schema and all query results stay **ms** (Pinot parity).
- Iceberg data files store standard **µs** (interoperable; lossless ×1000 from ms).
- Cast `ms→µs` at the Iceberg **write** boundary; `µs→ms` at the Iceberg **read** boundary.

## Why a table property is required
Iceberg only stores µs. A **stateless read replica** has no local table config, so on read it cannot
know a µs column was originally ms. So at table creation we stamp the original precision into an Iceberg
**table property** and reconstruct the declared (ms) schema from it on every read. (This mirrors the
existing single-copy pattern: star-tree config + upsert config are already stored as Iceberg table
properties and read back on the replica.)

Property: `flaredb.ts_units` = comma list of `col=unit` for every timestamp column whose Arrow TimeUnit
is NOT µs/ns (i.e. ms or second). Example: `event_time=ms`. µs/ns columns are omitted (pass through).
On read, each listed column is cast µs→its original unit. tz is preserved.

## Edit points

### WRITE (src/iceberg_sink.rs)
- **W1** New `normalize_arrow_schema_for_iceberg(&ArrowSchema) -> (ArrowSchema /*µs*/, Vec<(String,TimeUnit)> /*overrides*/)`:
  map `Timestamp(ms|s, tz) → Timestamp(µs, tz)`; collect overrides. Pure, unit-tested.
- **W2** `ensure_table`: convert from the normalized µs schema (fixes the crash); set `flaredb.ts_units`
  in `TableCreation` properties from the overrides.
- **W3** `write_batches_as_data_files`: replace the zero-copy re-wrap (assumes identical types) with a
  **column-wise cast** of each batch to the table's (µs) schema via `arrow::compute::cast` (ms→µs is
  lossless). Re-attaches field-id metadata as today.

### READ (restore ms; src/iceberg_sink.rs + cold-read chokepoints)
- **R1** New `denormalize_arrow_schema(µs_schema, &ts_units_property) -> ms_schema` + `table_arrow_schema`
  applies it → returns the declared **ms** schema. Drives replica `hydrate_replica_catalog` table
  registration and any caller deriving the table schema from Iceberg.
- **R2** `IcebergStarTreeRegistry`/`IcebergScanSegment::scan_batches` (aggregation cold scan): cast the
  `to_arrow` (µs) batches to the denormalized (ms) schema before the `MemTable`. Shared cast helper.
- **R3** Native scan over `parquet_location` (`SELECT *`, non-aggregation): the segment's declared schema
  is ms (writer: catalog; replica: R1), the parquet is µs → cast µs→ms at the scan boundary. (Locate
  exact spot: `schema_provider.rs` / `table_provider.rs` / `parquet_segment.rs` segment scan.)

### Shared helper (new small module or in iceberg_sink)
- `cast_batch_to_schema(&RecordBatch, &ArrowSchema) -> RecordBatch`: column-wise `cast` where datatypes
  differ; used by W3 (ms→µs) and R2/R3 (µs→ms).

### NOT changed (grounded)
- **Seal-time index sidecars are already built from the in-memory ms batch** (single-copy step 3:
  `build_range_indexes_from_batches`, star-tree from merged batch) → already ms, correct. Only the
  *background rebuild-from-Iceberg* path (`indexer.rs` `read_record_batches`) would see µs; it is NOT in
  the seal/read happy path. Handled as a clearly-scoped follow-up (cast in the indexer rebuild) with a
  noted limitation, unless we choose to fold it in now.
- **PK-rebuild** reads only PK columns (`tenant_id`,`canonical_id` — not timestamps) → unaffected.
- Star-tree dimensions/metrics are derived ints + non-ts (event_date/event_hour/tenant_id/COUNT/HLL) →
  no raw-ts precision dependency.
- M1/M2 paths untouched (no sink → no normalization).

## Test plan (failing test FIRST, per Fight Club)
1. **Contract (container-free), write FIRST → currently fails:** build a schema with `Timestamp(ms)` +
   `commit_segment` against a `MemoryCatalog`/in-memory FileIO; assert (a) commit succeeds, (b) the
   Iceberg table schema is µs, (c) `flaredb.ts_units` carries `col=ms`, (d) `table_arrow_schema` returns
   ms, (e) reading the committed data back yields a ms column with the same instants.
2. **Unit:** `normalize_arrow_schema_for_iceberg` / `denormalize_arrow_schema` round-trip (ms, s, µs, ns,
   tz-aware).
3. **Live e2e (I run):** extend an existing sink/replica e2e with a ms-timestamp column; assert seal
   commits and `SELECT *` + GROUP BY return ms on writer AND replica.
4. **Full non-container suite** 0 failed; **all Iceberg container e2e** green.
5. **Real-world:** redeploy M3 image; events/profiles/sessions seal to Iceberg; assert no `tables/…`,
   only `wh/…`; queries return ms.

## Open question for Jason
Fold the **background-indexer rebuild-from-Iceberg** µs→ms cast (R4) in now, or ship the seal+read+replica
fix and track R4 as a follow-up? (Seal-time indexes are already ms, so R4 only matters for a
rebuild-after-failover of an owned table's sidecar — not exercised by scenarios 1–5.)
