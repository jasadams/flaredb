# FlareDB architecture (the code as it is)

Written from the code on `main` after FLA-207 (end of Back to Basics Phase 1). It describes
what exists, not what is planned. Where two mechanisms still do the same job, the text says
so and links the phase of [the current design](plans/2026-12-05-back-to-basics-design.md)
that removes one. Files are named without line numbers; search for the names. Older designs
are in [`archive/`](archive/README.md) and may describe code that is gone.

## 1. What it is

A single-binary columnar OLAP database in pure Rust, modelled on Apache Pinot: DataFusion
and Parquet do the generic query work, and FlareDB adds star-tree pre-aggregation, inverted,
range and bloom indexes, upsert, and caches on top. Data arrives from Kafka (or a file
load), sits in memory in a mutable segment, and is sealed into an immutable Parquet segment.

Boundaries to keep (`AGENTS.md`): storage providers own data access and visibility,
DataFusion operators run locally in a worker, coordination owns planning and scheduling.

## 2. Binary and crates

A Cargo workspace of three crates. Paths `src/…` and `tests/…` below are in
`crates/flaredb-engine/` unless they name another crate. Dependencies go one way: the Kafka
crate on the engine, the server on both.

- `crates/flaredb-engine`, library `flaredb_engine`: storage, indexes, the table provider, the
  optimizer rule, the streaming write path and the assembled database (`src/engine/`).
  `engine::Engine` is the supported interface for a program that embeds it (`README.md` there lists the `[patch]` entries
  such a workspace must copy). `Engine::open` builds the memory pool, caches, upsert key store,
  Iceberg sink and session, and rebuilds every table from Iceberg; `resume` restarts ingestion and
  index builds; `shutdown` saves what is in memory. It has no HTTP, gRPC or prompt dependency.
  Progress and warnings go to a notice receiver (`src/engine/notice.rs`). It has no Kafka
  dependency, which CI checks.
- `crates/flaredb-kafka`, library `flaredb_kafka`: everything that uses librdkafka (consumers,
  topic metadata, partition assignment, read-ahead, reconnects, offsets) and the decoding of
  JSON messages into Arrow batches. It is the engine's stream connector (section 7).
- `crates/flaredb-server`, binary `rust-olap`: `src/main.rs` and `src/cli.rs` turn flags (data
  dir, `--http`, `--flight`, memory and cache sizes, S3, `--iceberg-warehouse`,
  `--iceberg-sink-*`) into `EngineOptions`, with a `flaredb_kafka` connector as its stream
  connector; `src/listeners.rs` binds and serves HTTP and Flight;
  `src/repl/` is the interactive prompt (dot-commands such as `.table`, `.load`, `.index`,
  `.ingest`, plus SQL), which works on the engine's parts. HTTP, Flight SQL and the prompt are the
  Cargo features `http`, `flight` and `repl`, all on by default.
  `.describe <table>` (`src/repl/commands/describe.rs`) reports one table's size, rows,
  columns, upsert key, indexes, data file location and ingestion state, from recorded
  metadata, one local file stat per index file and one Iceberg metadata read. Its saved
  data size is the sum of the recorded segment data files: an upsert table's delete files
  are not recorded per segment and are left out.
- `vendor/iceberg-rust/`: a patched copy of `iceberg-rust`, wired in through `[patch]` in
  `Cargo.toml` (`vendor/iceberg-rust/PATCHES.md`).
- `vendor/datafusion-physical-plan/`: DataFusion 56.0.0's operators, patched so joins yield
  (`vendor/datafusion-physical-plan/PATCHES.md`).
- `vendor/datafusion-datasource-parquet/`: DataFusion 56.0.0's Parquet scan, patched because float
  minimum and maximum statistics leave `NaN` out: they are never taken to describe every row, and
  a row group or page whose `NaN` count is not zero is skipped by them only under a filter that
  no `NaN` passes. It also lets a file's row access be worked out when the file is opened
  (`vendor/datafusion-datasource-parquet/PATCHES.md`). Both patches are why `datafusion` is pinned
  to 56.0.0.
- Dependencies that matter: `datafusion` 56.0, `parquet`/`arrow`, `rdkafka`, `roaring`,
  `object_store`, `iceberg` and `iceberg-catalog-rest`. The approved FFI dependencies are
  `rdkafka` and, on Linux only, `tikv-jemallocator`: the server binary (`crates/flaredb-server/src/main.rs`) allocates
  through jemalloc, C code included, with two arenas (`narenas:2`, built in by
  `.cargo/config.toml`) and otherwise its default options. macOS uses the system allocator.

## 3. The query session

`src/session.rs` is the one place a session is built. `build_session(SessionParts)` builds a DataFusion
`SessionContext`. `Engine::open` and the query-path test harness reach it through
`build_server_session`, which also wires the optimizer, the segment planner with its caches and
segment source, and the `OlapSchema`, so a test plans a query the way the server does. The
session has:

- the session config from `default_session_config()` in `lib.rs` (Parquet filter pushdown,
  filter reordering and page index on, native bloom-on-read off) plus the caller's extensions
  (caches, query timeout, Iceberg sink, read hooks);
- the optional runtime environment (the shared memory pool, section 12);
- `StarTreeOptimizer` as an extra logical optimizer rule (section 5);
- `StarTreeQueryPlanner`, which runs DataFusion's default physical planner with
  `StarTreePlanner` registered as an extension planner;
- the `distinctcounthll` UDAF (`src/udaf.rs`, backed by `src/hll.rs`);
- the S3 object store, when configured.

`build_server_session` registers `OlapSchema` as the `datafusion.public` schema, so every
catalog table resolves through it. The HTTP API, Flight SQL and REPL all execute SQL
against this one context. A foreign Iceberg catalog attached with `ATTACH ICEBERG CATALOG`
appears as another DataFusion catalog (section 8).

## 4. Table providers and the scan paths

`OlapSchema` (`src/schema_provider.rs`) is the `SchemaProvider`. `table(name)`:

1. rejects a table whose committed state could not be rebuilt (`Unavailable`);
2. for a table that is ingesting, returns the registered provider over its live state;
3. otherwise captures the table's sealed segments from the catalog and returns a provider
   over that capture.

There is one scan provider, **`FlareTable`** (`src/table_provider.rs`). It scans one
`TableSnapshot` (`src/table_snapshot.rs`): the sealed segments, the rows in memory and the
upsert validity that goes with them. An idle table's snapshot is taken from the catalog; a
table that is ingesting publishes a new one as it changes (`LiveTable`,
`src/ingestion/live_table.rs`), and each statement pins the one it resolved.

- **Sealed segments.** It groups them by storage, prunes (below), attaches each file's
  inverted-index and upsert-validity bitmap to it, and returns DataFusion's own Parquet scan. The
  reader turns a bitmap into a row selection when it opens that file, after the min/max check, so
  a file a top-N skips costs no footer read and no selection. The query's filters reach that scan by DataFusion's physical filter pushdown; the one
  plan no optimizer runs over (the raw scan of a segment whose star-tree is gone at execution)
  sets them itself. The scan source is `CachedParquetSource` (`src/cached_parquet_source.rs`), which keeps
  DataFusion's plan shape and adds the decoded-column cache. Footers come from DataFusion's
  file metadata cache (section 12). Each file is handed to DataFusion with the minimum, maximum
  and null count of its columns from its footer, so a top-N reads files in the order of their
  ranges and skips those that cannot hold its rows. A bound is given only where no row of the
  file lies outside it: none for a float column that may hold `NaN`, and a timestamp bound is
  rounded outwards. A remote file's footer is read at planning for a scan that has a condition
  to prune by, or has no limit and reads a column. The second includes a filtered `LIMIT`
  without `ORDER BY`, whose limit stays above the filter, so that query reads every footer once
  although it may open only a few files.
- **Rows in memory.** Only the columns the scan asks for are read and cast to the table's
  types, and each column is kept until the segment next changes. A partition whose statistics
  or dictionaries rule the filters out is not read.

**Segment handles** (`ParquetSegment`) are kept from one statement to the next, so what a
handle has read of its column statistics is not read again. A handle keeps no footer: footers
stay in the shared footer cache, which has a limit. A handle is kept while
the table's UUID, schema and index settings are unchanged, and is dropped with the table.
What handles keep is reserved from the shared memory pool until the last holder drops them.

Non-aggregate queries (and aggregates the optimizer does not rewrite) take these providers
and DataFusion's normal planning, joins, sort and aggregation.

Index pruning is in one place, `src/segment_index.rs`, and scans, filtered counts and
aggregates all use it. Each index (statistics, bloom, inverted, range, and an in-memory
segment's dictionaries) implements `SegmentIndex`: asked about one predicate, it answers that
the segment holds no match, that exactly these rows match, or nothing. They are asked
cheapest first. `=` and `IN` take the same path, for any list length: statistics look up the
values inside the segment's `[min, max]` (the list is sorted once per query), bloom filters
stop at the first value that may be present, and the inverted index unions the values' rows.
The range index answers range conditions only, not `=` or `IN`. A scan's predicates are taken from
each conjunct of the `WHERE` clause separately, so one that no index understands does not
stop the others. Unless every row group records a `NaN` count of zero (or is all NULL), a float
column of a saved file rules out a range condition only when the column's conditions let no
`NaN` through, as two-sided bounds do: a `NaN` of either sign sorts outside the bounds, so one
bound alone rejects only one of them. `=` and `IN` of numbers still use them. A NULL in an `IN` list is ignored; `NOT IN` prunes nothing. A timestamp bound
between two milliseconds is rounded away from the range for pruning, and refused for counts.

## 5. The star-tree optimizer and the aggregate path

`StarTreeOptimizer` (`src/star_tree/optimizer.rs`) is a bottom-up logical rule. For an
`Aggregate` over a table scan (with optional filter and projection) it extracts the
aggregates, `GROUP BY` columns and equality, range, `IN` and exclusion predicates (a short `IN`
reaches the rule as an `OR` of equalities on one column and is read back as an `IN`; every
predicate on one dimension is combined into one constraint before the tree is walked), and looks
up the table's config. The star-tree takes the aggregate when it covers every aggregate, group
column and predicate. An aggregate argument is a bare column, except for the cast the function's
own type coercion adds; any other cast, a computed or renamed column between the aggregate and
the scan, a named subquery or CTE, and `DISTINCT`, `FILTER` or `ORDER BY` inside an aggregate
leave the query to DataFusion. Otherwise a filtered `COUNT(*)` is taken when inverted and range
indexes exist for its columns. Unfiltered `COUNT(*)` is DataFusion's, answered from statistics.
Foreign Iceberg tables resolve a star-tree config from the Iceberg registry instead
(section 8).

The rule replaces the `Aggregate` with a `StarTreeAggregate` extension node that still holds
it, with a stand-in for the table scan. `StarTreePlanner` (`src/star_tree/planner.rs`) lets
DataFusion plan that aggregate as usual, a partial one below a final one, then takes each
segment of the statement's one `TableSnapshot` in turn:

- statistics, bloom or inverted indexes prove it cannot match: it is dropped;
- its star-tree covers the request: its stored states are read;
- the query is a filtered `COUNT(*)` and its indexes answer every predicate exactly (`=` and
  `IN` from the inverted index, ranges from the range index): its row count is taken, without
  replaced rows on an upsert table;
- otherwise it is scanned, together with the rows still in memory, under the partial aggregate.

The plan is `Final(StarTreeStatsExec(Union[Partial(scan of the rest), StarTreeStateExec]))`
(`src/star_tree/scan.rs`). `StarTreeStateExec` aggregates nothing: it yields rows shaped like
the partial aggregate's output, so DataFusion's final aggregate finishes stored and scanned
states together, and the answer has the names and types of an unindexed query.
`StarTreeStatsExec` above the two passes their rows through and reports the query's statistics. Its segments are
spread over the session's target partitions and read on blocking threads; dropping the stream
(a query timeout) stops the read. Planning reads inverted, range and bloom indexes off the async
threads; star-tree files are loaded at execution. A star-tree file gone by then leaves its
segment to a scan; a corrupt one fails the query.

`src/query_path.rs` classifies a physical plan as `SegmentQuery`, `DataFusionScan`,
`MetadataOnly` (unfiltered `COUNT(*)` from segment metadata) or `InvertedCount`, with
indexed and scanned segment counts. `tests/integration/query_path_e2e.rs` uses it (`assert_uses_index`,
`assert_bypasses_optimizer`, `assert_partial_index`). That is the contract that an index
feature must use its index. `tests/integration/plan_baseline.rs` and `tests/integration/snapshots/` pin physical
plans with `insta`; CI runs them with `--unreferenced=reject`.

## 6. Indexes

All per-segment indexes are sidecar files next to the segment, rebuildable from its Parquet,
and described in the catalog by a config hash so a config change triggers a rebuild.

| Index | Code | File | Used for |
|---|---|---|---|
| Star-tree | `src/star_tree/` (`builder`, `state`, `format`, `query`, `serve`) | `startree.{generation}.idx` | Pre-aggregated `GROUP BY` and filters. Dimensions are `Utf8`, integer (`Int8` to `Int64`, `UInt8` to `UInt64`), `Date32`/`Date64` or `Boolean` columns, dictionary-encoded into sorted `i32` IDs (typed values, so integer ranges compare numerically; NULL has its own ID); binary and float columns are rejected when the config is validated. Metrics are `SUM`, `COUNT`, `MIN`, `MAX`, `AVG` and `DISTINCT_COUNT_HLL`, stored as DataFusion's own partial-aggregate state: one column per state field, in the type and nullability DataFusion gives it after input coercion, filled by DataFusion's accumulators (`state.rs`). `max_leaf_records` defaults to 10,000. Binary format version 8 in `format.rs` (`VERSION`). The header records the state layout and both are part of the config hash, so a file of an older format is not used: the segment is scanned until the index has been rebuilt from its data. |
| Inverted | `src/inverted_index.rs` | `inverted.{generation}.idx` | Roaring bitmap per value; equality filters and `COUNT(*)`. String, integer and float columns; a column of another type is left out, so its predicates are scanned. Only what a lookup needs is read (below). |
| Range | `src/range_bitmap.rs` | `range_{column}.{generation}.idx` (one per column) | Bit-sliced index for range predicates on `Int64` columns. Each value is stored as its offset from the segment's minimum, so negative values order correctly; NULLs satisfy no range. |
| Bloom | `src/bloom_filter.rs` | inside the segment's Iceberg data file | Parquet bloom filters written with the segment; probed at plan time to skip segments, cached in `BloomFilterCache`. |

An inverted file holds, per column, one bitmap per value, the sorted values in blocks of 512
with the place of each value's bitmap, and a list of the blocks by first value; a directory
and a trailer at the end locate the lists. Opening it reads the lists. A lookup reads the one
block that can hold the value and the value's bitmap, with positioned reads; the values of an
`IN` list that fall in one block share its read. Every part is checked against an xxHash64
checksum. The file is opened for each predicate of each segment and closed again, so no handle
outlives a lookup; the cache keeps only the block lists, checked against the identity of the
opened file. A file that is not there is no index, and the segment is scanned. A file that is
there and cannot be read or fails a check fails the query, and the error says to delete it and
restart, which rebuilds it. A file of an older format is not read: its segment is scanned until
the startup rebuild has replaced it.

Where they are built:
- At seal (streaming and `.load`), inline from the in-memory batch (`src/ingestion/flush.rs`:
  star-tree, inverted, range; bloom filters via the Parquet writer properties in
  `src/segment.rs`).
- Later, by `BackgroundIndexer` (`src/indexer.rs`) when a seal could not build an index, and when
  an index is added or its config changes on an existing table (`.index <table> set ...`,
  `.inverted <table> set ...`). No command sets range columns on an existing table.
- At startup `src/engine/recovery.rs` rebuilds missing or stale indexes.
- For an attached Iceberg table, by `CREATE STARTREE INDEX` (`src/iceberg_startree/build.rs`).

All of them build the same way (`src/index_build.rs`, `src/index_parts.rs`), and never hold a
whole file:

- **Only the indexed columns are read**: from the save's batches, by projection from the data
  file (on disk or in object storage) or by column selection in an Iceberg scan. A derived column
  an older file lacks is computed from its source column, and each column is given the table's
  type (Iceberg stores some types wider).
- **A part at a time.** The rows are cut, in the data file's order, into parts no larger than one
  of the table's saves (`max_rows_per_segment` and `max_segment_bytes`) and no larger than the
  default save limits (500,000 rows, 128 MiB): a table with large save limits would otherwise need
  memory in proportion to its files. There is no separate setting. Each part is indexed into a
  temporary file and dropped before the next is read.
- **The parts are merged without reading rows.** Star-trees (`src/star_tree/merge.rs`) merge
  their base rows and dictionaries and build the tree over the result; inverted files
  (`merge_inverted_indexes`) merge value by value, shifting each part's row numbers by the rows
  before it. A file of one part is used as it is. A merged index gives what a build from all the
  rows gives.
- **The range index is built one column at a time**, without the other columns: one read for the
  column's bounds and one to add its rows. Its builder holds the whole column's bit slices, so it
  grows with the file's rows, at about 12 bytes a row.

**An index that cannot be built never holds back data.** Once the Iceberg commit succeeds the
segment is published, with whichever indexes were built (each kind is built on its own; a
record is written only for files that are complete and synced). Queries scan the segment for a
missing kind. The failure is logged with its cause and the job goes to the indexer's queue
(`IndexQueue`), which retries it with a delay that doubles from 1 s to at most 5 minutes, as
ClickHouse postpones a failed mutation. The first failure is logged as an error and repeats at
debug level; a waiting job holds only its queue entry. After each REPL command, jobs whose segment,
table or index config the command removed or changed are dropped, waiting ones included. `.index <table> status` shows per kind how many segments are indexed, the
pending builds, and how many wait to retry with the latest cause. The queue is in memory:
shutdown discards waiting jobs, and startup finds every segment without a recorded index (or
whose recorded files are missing) and queues it again.

Where they are read: `SegmentIndexes` (`src/segment_indexes.rs`) is the per-segment handle,
going through byte-bounded LRU caches in `src/index_cache.rs`. `IndexFilter`
(`src/index_filter.rs`) combines inverted and validity bitmaps. `IndexCatalog`
(`src/index_catalog.rs`, `ManifestIndexCatalog`) answers "which artifact serves this data
file and index kind"; today it is rebuilt per plan from the catalog and is the seam for the
Iceberg-bound target in [`plans/2026-06-20-pinot-on-iceberg-target-architecture.md`](plans/2026-06-20-pinot-on-iceberg-target-architecture.md).
The states are what a DataFusion accumulator holds, so NULLs, overflow and result types behave
as in a scan. Float `MIN` and `MAX` states come from the row accumulator, which orders `NaN` and
the two zeros totally, and so does grouped `MIN`/`MAX`, so answers match a scan whatever the
order of the rows. Float sums depend on the order of addition, as between any two scans.

Star-tree HLL metrics are `HyperLogLog` sketches (`src/hll.rs`). A sketch has one serialized
form, used by the index and by `DISTINCTCOUNTHLL`'s partial state: the non-zero registers
(index and value) or all registers, whichever is smaller, as StarRocks' `HyperLogLog` does.

### Building a star-tree

The builder (`src/star_tree/builder.rs`) follows Apache Pinot's `OffHeapSingleTreeBuilder`: the
tree's rows live in an append-only temporary file, not in memory.

1. A part's rows are dictionary-encoded and a row order by dimension is sorted; one row per
   dimension combination is merged and appended to the file. With several parts, their files are
   then merged into one in dimension order, under the union of their dictionaries.
2. A node's rows are one contiguous range of the file. The node reads its own range, and the range
   only, splits it by the next dimension and, for the star child, sorts the range's row numbers by
   the remaining dimensions and appends the merged rows.
3. Each node gets an aggregated row, bottom-up, and the index file is written by reading the
   temporary file once, one column chunk at a time.

So a build holds, above the part's own rows: the dictionaries, one `i32` per row and dimension
plus a row order (during step 1), the range being split (never more than the merged first step's
output), the tree's nodes, and fixed-size buffers. The temporary files are in
`{data_dir}/.index-builds/`, removed when the build ends, successfully or not; startup removes
what a killed server left.

Every index build counts what it holds in the shared memory pool under the consumer `index-build`
(`src/index_memory.rs`): the columns read for a part, and the builders' working memory, charged
as buffers are allocated and released when they are dropped; nothing is set aside. A seal's own
rows are already charged by ingestion, so only what the index build adds to them is charged. A
seal, a `.load` and the background rebuild are never refused (the segment is already committed to
Iceberg): a full pool is over-committed and queries spill or fail until it fits. That over-commit
is at most the number of builds running at once times the peak of one. A streaming table saves
one segment at a time (its seal lock), and tables save side by side, so the server can run one
seal build for each ingesting table, plus one background rebuild and one `.load` (only the REPL
issues it, and it runs one command at a time). A program that writes its own rows adds one for
each table it is saving at once. The dictionaries are charged once built; the rest before it is
allocated where its size is known, otherwise as it grows. Not counted are the Parquet reader's
decode buffers and what the file or object reader holds of a row group. A foreign build the pool
cannot cover is refused, but the statement has already returned: it builds in the background, so
the refusal is an error in the server log, queries keep scanning, and running the statement again
retries.

The temporary files are much larger than the index they produce, because every row of the tree is
written to them uncompressed. Peak disk use while building, index included: about 500 MB for the
262,145-row segment above (117 MB index; 235 MB for the same rows within one day, 55 MB index) and
1.8 GB for a 1,000,000-row `.load` (441 MB index). A full disk fails the build, and its temporary
files are removed. The segment is then published without the star-tree and retried as above.

## 7. Ingestion

- **Write interface** (`src/write/`). Rows are streamed into a table one way.
  `Engine::open_writer(table, source, limits)` gives a `TableWriter`, one source writing one
  table; `open_partitions` gives a `PartitionWriter` for each partition.
  - `write(batch, offset)` takes an Arrow `RecordBatch` of the table's columns (without those its
    transforms derive, `src/ingestion/transform.rs`) and the source position of its last row. The
    batch is added whole or not at all, and queries see it when the call returns. Positions must
    increase (`OffsetNotIncreasing`).
  - It is saved once a segment holding it is committed to Iceberg. That commit carries the
    position (the watermark), and `saved_offset` then reports it, also after a restart: a source
    resends everything after it. A save that fails leaves the position where it was and closes the
    writer to further rows.
  - Back-pressure: a partition has one segment taking rows, and `write` waits while that segment
    is saved. A segment that a batch would take past its row or byte limit is saved first.
    `save_due` saves a segment that has reached a limit and tells a caller with nothing to write
    when its age will next make it due. A segment whose rows were all replaced has nothing to
    seal: only its position is committed, and an empty segment takes its place.
  - A save that has started runs to its end in its own task, so dropping the call that waited for
    it cannot leave rows committed and not published. `flush` saves everything; `close`,
    `.stop` and `Engine::shutdown` refuse new rows, then save.
  - Delivery is at-least-once.
- **Stream connectors** (`src/write/stream.rs`). The engine holds no stream client. A
  `StreamConnector` in `EngineOptions` starts a stream for each table with ingestion settings,
  hands it the table's writer, and saves and closes that writer itself. Without a connector such
  a table opens and answers queries, `/health` says why nothing arrives, and `.ingest` is refused.
- **Kafka** (`crates/flaredb-kafka`). `KafkaConnector` (`src/connector.rs`) runs one
  `IngestionRuntime` for the node. Each partition has its own `rdkafka` `StreamConsumer` and its
  own task (`src/task.rs`), so no table or partition takes turns with another: a partition that
  waits for a save holds up only itself. The task takes the records already waiting, at most
  1,000 (or `max_rows_per_segment`) and about 1 MiB of payload, never waiting for more, and adds
  them as one batch (`src/batch.rs`): one decode, one append, one key-store commit for an upsert
  table. A task with nothing to read also waits for its writer to fail, so a save made without
  it (`.flush`) that fails is reported at once. A malformed record, one with a value its column cannot hold among them, is skipped and
  counted on its own. A batch the writer refuses before
  changing anything, as too large or not accepted by the table's transforms, is added in halves,
  down to the record at fault. Every record's offset is checked; if one goes back, the records
  before it are kept. Loading runs on the server's one async runtime, beside queries: decoding and
  appending run in `block_in_place` and the task yields after each batch, and nothing limits how
  many partitions load at once. The format is JSON
  (`MessageFormat::Json`, `src/deserialize.rs`). No offset is stored apart from the data:
  ingestion resumes one past the offset each partition last committed (`resume_ingestion`,
  `start_ingestion_pipeline` in the engine's `src/engine/recovery.rs`). `--load-tables` and `.table`
  create tables from a config file that carries schema, ingestion and indexes; the table, with every
  setting, is created in Iceberg at once (section 8).
- **A topic whose offsets go back.** A topic deleted and created again, or one that lost records,
  can hand out offsets the table has already taken. When a partition returns one, the table saves
  what it had accepted, stops streaming and reports `offset_went_back` in `/health`, `.status`,
  `.describe` and the log; dropping and creating the table streams the topic as it is then. This is
  seen only when such an offset arrives. A recreated topic that already holds as many records as
  were taken from the partition, or more, can be read on from there, and its earlier records are
  then never read or reported. The stop is not remembered across a restart: a restarted table that
  had stopped shows as running and resumes after its saved offset.
- **Read-ahead.** Each partition holds one fixed Kafka read-ahead: `--kafka-read-ahead`
  (default 4 MiB, env `FLAREDB_KAFKA_READ_AHEAD`), or the table's `kafkaReadAheadBytes`
  setting when it has one. `KafkaReadAhead` (`crates/flaredb-kafka/src/read_ahead.rs`) is the one place
  that maps it onto librdkafka (`queued.max.messages.kbytes` at the setting's value,
  `queued.min.messages` at the setting divided by the ~590 B FLA-200 record,
  `fetch.max.bytes`/`fetch.message.max.bytes`/`message.max.bytes` at a quarter of it,
  `fetch.queue.backoff.ms` 1). FlareDB does not read blindly: a partition's task takes one batch
  at a time, so when it is slow (for example during a seal) the queue fills and librdkafka
  stops fetching by itself; messages wait in Kafka. Nothing checks or pauses at run time.
  Each partition has its own Kafka client. Measured idle on macOS (32 partitions against 1),
  each further client adds 4 threads and about 0.75 MiB of resident memory, before any
  read-ahead is filled. A partition's Kafka client memory is not part of the ingestion reservation: it lives in
  the headroom `--memory-limit` leaves outside the pool (75% of the machine's memory by default).
  What a partition's client typically holds at a given read-ahead is measured in
  `read_ahead.rs`: about 9 MiB for 4 MiB of 100 B values and 7-11 MiB for 4 MiB of gzip batches. Keys are
  not counted by librdkafka's byte limit (`rdkafka_op.c:848`, `rdkafka_queue.h:408`), so
  `queued.min.messages` (the setting divided by 590, 7,109 at the default) is the only limit
  on them: a partition holds up to about `queued.min.messages × (key + value + 1 KiB)`,
  which is 150 MB for 7,109 records of 20 KB keys and 6.4 GB for 900 KB keys. FlareDB reads
  uncompressed, gzip, snappy, lz4 and zstd batches. A compressed batch is unpacked whole by
  librdkafka with no cap for gzip/snappy/lz4 (gzip `rdgz.c` mallocs the full inflated length,
  snappy `rdkafka_msgset_reader.c` the declared length, lz4 `rdkafka_lz4.c` grows by
  `rd_realloc`; only zstd `rdkafka_zstd.c` refuses a frame above
  `receive.message.max.bytes`), so a producer can make one batch much larger than the
  setting: an adversarial 4 MiB batch of zeros compressed ~184x under a 1 MiB topic limit
  and decompressed to 16 MB on the consumer. Operators size the headroom for that worst
  case. Changing the setting on a running table takes effect when its ingestion restarts:
  `.stop <table>` pauses it, keeping every stored ingestion setting and recording a stopped
  marker in the ingestion property (startup recovery does not start a stopped table), and
  `.ingest <topic> <table> --read-ahead 8M` resumes it at the committed offset from those
  settings, changing only what the command names (topic, `--brokers`, `--read-ahead`);
  `--read-ahead default` clears the table's setting so it follows `--kafka-read-ahead`.
  A table without stored settings starts from the defaults. A table without its own setting
  follows `--kafka-read-ahead` on the next process start. A table's ingestion settings are
  Iceberg table properties (section 8), so the override outlives a restart.
- **Topics that are not there yet.** A table is created and queryable whether or not its
  topic exists. Each table has a `LiveSource` (`crates/flaredb-kafka/src/source.rs`) whose watcher asks the
  brokers for the topic's partition count every `--ingestion-metadata-refresh-secs`
  (default 10, env `FLAREDB_INGESTION_METADATA_REFRESH_SECS`), the way a Kafka consumer
  refreshes its metadata, and gives every partition that has no source one. The shared `IngestionRuntime`
  has no fixed registry: it starts each partition's task as its table is activated. A missing topic shows in `/health` and `.status` as `waiting_for_topic`; a
  broker, metadata or capacity failure shows as `error` and is retried on the next refresh.
  One table's state never affects another's. FlareDB never creates the topic.
- **Ingestion health** (`/health`, `crates/flaredb-engine/src/health.rs`). A table is listed by
  name as `connecting` from the moment startup recovery finds it until its partitions are
  known; from then on each partition has an entry (`<table>:p<n>`). A partition is
  `connecting` until the broker answers for it, then `consuming`: the broker has answered for
  this partition since it started, which does not say the connection is up now.
  `latest_offset` is absent until a record has been read. `flush_count` and `last_flush_at` are the saves the
  partition's writer has completed since ingestion started. An error received for a partition
  is cleared by its next record or end of partition; librdkafka reports an end only once per
  offset, so a partition with nothing new keeps the error until a record arrives. A failure
  (`error`, `offset_went_back`, `record_cannot_fit`, `persistence_failed`,
  `publication_failed`) makes `/health` `degraded`; the HTTP status stays 200. When one partition's failure stops the whole table,
  the others are `stopped`. `.stop` and `.drop` remove the table's entries.
- **Mutable segment.** `MutableSegment` (`src/ingestion/mutable_segment.rs`) holds rows in
  memory per partition in Arrow builders and serves query snapshots. String columns use a
  segment-level dictionary forward index (stable integer IDs), which also supports upsert.
- **Seal.** When a segment reaches `max_rows_per_segment` (default 500,000), a duration or
  `max_segment_bytes` (default 128 MiB, overridable per table and through
  `FLAREDB_MAX_SEGMENT_BYTES`; an invalid environment value fails startup),
  `seal_segment` (`src/ingestion/flush.rs`) seals it, called by the writer (`src/write/save.rs`).
  It is the only seal:
  one Iceberg commit through the writer's sink (the file catalog by default, the REST
  catalog when `--iceberg-sink-uri` is set), after which `parquet_location` holds the
  Iceberg data-file URL, and the star-tree, inverted and range sidecars are built from the
  same in-memory batch into `tables/{table}/{segment}/` (no `data.parquet` there). A segment is
  named by its data file, without the extension; the directory is created only after the commit
  succeeds. The commit records the segment id
  `{table}__p{partition}__o{latest_offset}` (a ULID for `.load`), so a retried save finds its
  commit and returns its data file without a second one. Nothing else uses that id. The seal
  result is then recorded in the in-memory catalog and the primary-key index and validity are updated
  (`SealedPublication::publish`, `src/ingestion/publish.rs`). In an upsert table the same commit marks the rows
  it replaces as deleted (section 11). A commit that fails is retried and then stops the
  table's ingestion, and nothing is published; an index that cannot be built does neither
  (section 6).
- **Recovery** (`src/committed_recovery.rs`, `src/engine/recovery.rs`; tests in
  `tests/integration/fla231_restart_from_iceberg_e2e.rs`, `tests/integration/ingest_crash_restart_e2e.rs` and
  `crates/flaredb-server/tests/integration/server_process_e2e.rs`): one path.
  Before any query is served, the startup step first builds the in-memory catalog from Iceberg
  (every table Iceberg holds, with its declared schema and settings, section 8), then reads each
  table's committed Iceberg snapshot and
  makes the in-memory segment list one entry per committed data file, in the order of the
  sequence numbers of the commits that added them: commit order for seals, which the upsert
  rebuild relies on (the
  delete files of an upsert seal or `.load` are skipped: the rebuild below reads every physical row). A segment
  committed whose seal crashed before it was registered in memory is found this way, and the
  sidecar directories of segments Iceberg does not hold are removed (they are cache). A
  segment's `indexes.json` that names another data file than the committed one is dropped with
  its index files. For an upsert table
  it also rebuilds the primary-key index and every segment's validity from the committed rows in
  commit order, so a repeated key is decided as it was at ingest (the record that arrived last
  wins; a `.load` segment takes part by its place in the commit order). A segment's
  index state is read from its `indexes.json` while the file describes the committed data file and
  the index files are there; otherwise its indexes are rebuilt (the bloom filters are inside the
  data file). All of this is done before `Engine::open` returns (`prepare_committed_state`,
  `src/engine/recovery.rs`), and so before the server serves a listener: a table is queryable from the
  first request. Ingestion starts afterwards (`Engine::resume`), one table at a time, and does not
  gate queries; `/health` shows each table's stream as `connecting` until its brokers answer. A table
  whose committed state cannot be read is `Unavailable`: it serves no segments, queries are
  refused with the table and the cause, `/health` is degraded, and no ingestion starts.
- **A failed stop** (`handle_stop`, `src/engine/streaming.rs`): a successful `.stop` seals
  every admitted row. One that cannot (the warehouse cannot be written) discards the rows past
  the last commit, which the topic replays. In an upsert table those rows had superseded committed
  ones, so the table is rebuilt from Iceberg as at startup (`recover_after_failed_stop`); queries
  keep the published snapshot until the committed rows replace it, and a rebuild queues any index
  a segment is missing, as does a refused DROP that puts a table back. A rebuild that fails (the
  warehouse cannot be read, or the pool refuses its memory) leaves the table `Unavailable`, and
  `.stop` or `.ingest` retries it once the cause is gone.
- **Files.** `.load` and the REPL load CSV or Parquet through the one seal function
  (`seal_loaded` in `src/file_load.rs`). A `.load` whose index cannot be built succeeds and
  prints which index was not built and why. For an upsert table it publishes from the key hashes
  the seal took of exactly the rows it committed, in file order; it does not read the file back
  (a streaming seal does, because a replayed segment id returns a file committed earlier). `.load <path> <table>` takes a file, a directory
  (every `.parquet` and `.csv` file directly in it, hidden files skipped, a leading `~` expanded) or a glob; `load_files` loads the files one
  at a time in byte-wise name order (`hits_10` before `hits_2`). A
  file that fails stops the load with its name and the count already loaded. On an upsert table
  each file publishes through the same seal lock and key/validity path as a single `.load`, so a
  later file wins for a repeated key. The REPL splits a multi-line paste into one command per
  `.` line and one statement per `;` (`split_pasted_input`, `crates/flaredb-server/src/repl/mod.rs`).
- **A file and memory** (`src/load_reader.rs`). A load holds at most 30% of `--memory-limit`,
  less when the pool is busy. The file is scanned in byte ranges, up to one a CPU at a time, and
  their rows are taken in file order; each batch is charged (twice its Arrow buffers, shared ones
  once, plus 32 B a row for an upsert table) before it is kept. A file that fits is one segment
  and one commit, and saves nothing if it fails. A file that does not is saved in **pieces**, in
  file order, each a segment with its own commit and publication: queries see finished pieces
  while the load runs, a later piece replaces an earlier one's rows for the same upsert key as a
  later file would, and a failure leaves the saved pieces and names the rows they hold. FlareDB
  does not merge segments, so nothing is split that memory does not require. A Parquet range holds
  a row group while it reads, so each range started is also charged the file's largest compressed
  row group. Until the file has been split, what is read ahead is given up before a piece is
  closed, so reading ahead splits no file that fits. A row group whose compressed size is over the
  share is refused before anything is saved, as is a batch that does not fit (beside its row group)
  when it is the first one. Not charged: a batch waiting for room, the page and dictionaries being
  decoded, the footer and what the encoder holds beyond one copy. Index builds count their own
  memory (section 6).

## 8. Sealed storage: the in-memory catalog and Iceberg

Two mechanisms record sealed segments, and one small local file records what was built:

- **In-memory catalog** (`Catalog`, `src/catalog.rs`): the serving catalog; queries and the
  optimizer read it. A table's configuration lives only in the properties of its Iceberg table.
  `TableSettings` (`src/table_settings.rs`) is that configuration and the one place that encodes
  it: one JSON property per setting (`flaredb.config.star_tree`, `.upsert`, `.inverted_columns`,
  `.bloom_columns`, `.range_columns`, `.sorted_column`, `.no_dictionary_columns`, `.transforms`,
  `.ingestion`, `.merge`); an absent property means not configured. `IcebergSink::create_table` creates the
  Iceberg table at once, with the full runtime schema (derived transform columns included) and
  every property, and then the in-memory table; `IcebergSink::update_table_config` validates a
  change, commits it as one `update_table_properties` transaction and only then applies it with
  `Catalog::apply_config`. A change that would alter the table's columns is refused (no schema
  evolution; `.transform set` changes how an existing derived column is computed, and there is
  no `.transform clear`), and a name Iceberg already holds is refused at runtime: only the startup step
  rebuilds a table's committed state. At start the catalog is built from Iceberg alone
  (`load_catalog_from_iceberg`): each table's declared schema and settings, then its segments
  (section 7, Recovery).
- **`indexes.json`** in each segment's directory (`tables/{table}/{segment}/`,
  `src/index_state.rs`): the only local state. It names the committed data file the indexes were
  built over, the Iceberg UUID of the table generation that wrote it (so startup can delete a
  dropped generation's directory when a name is reused) and, per index kind (star-tree,
  inverted, range), the config hash, size, build time, build generation and the index file
  names, plus a per-kind high-water generation that survives a cleared kind. Every build names
  its sidecars `startree.{generation}.idx`,
  `inverted.{generation}.idx` and `range_{column}.{generation}.idx`; a rebuild publishes a new
  generation instead of replacing a file a running query may have resolved. The record is
  written atomically by whatever builds an index (the seal and the background indexer, through
  `Catalog::set_segment_index`) and read at start; startup removes the index files an existing
  record does not reference (they are superseded generations or partial files). Deleting a
  star-tree clears only its record; the files go with the startup sweep. It is a cache
  of the index
  files beside it: when it is missing or does not describe the committed file, the segment's
  indexes are rebuilt from Iceberg data. A record written by an older server carries an older
  format version and is rebuilt under generation names; an unreadable record is retired like a
  missing one. The segment list itself is never stored locally: a
  segment's data is the Iceberg data file named by `parquet_location`.
- **Iceberg sink** (`src/iceberg_sink.rs`, always present in a writer): each seal is one
  commit to an owned Iceberg table, stamped with the Kafka offset watermark and
  the segment id (idempotency key). It is a `fast_append`, or, when the seal replaces committed
  rows of an upsert table, a row delta that adds the data file and the position delete files
  together (an `overwrite` snapshot). A **merge** (`commit_merge`; section 9, Merging) is a
  `replace` snapshot that swaps data files for one written by `write_data_file`, with a segment
  id and no watermark. Saves can commit while one is prepared. The merged file takes the largest
  data sequence number of the files it replaces, so it keeps their place in the commit order.
  **Removing snapshots** (`remove_snapshots`; section 10, Removing old history) writes the
  offsets the table records to its `flaredb.kafka.offsets` property (empty when it has none) in
  the same commit as the removal. It takes only the oldest snapshots of the history and never the
  current one. Startup reads the history back to the first
  removed parent: a history cut short without the property, a `delete` snapshot, or a snapshot
  without a segment id (another tool's commit) leaves the table `Unavailable`. A tool that
  removes snapshots after the property was written is not detected; a partition that has no
  recorded position is then read again from the start (duplicates, no loss). By default the catalog is a `FileCatalog`
  (`src/iceberg_file_catalog.rs`; pointers and lock under `<data-dir>/iceberg_catalog`) and
  the warehouse is `--iceberg-warehouse`, default `<data-dir>/warehouse`: a local directory,
  or `s3://bucket/prefix` written through `src/iceberg_object_store.rs` with the S3 options.
  With `--iceberg-sink-uri` (plus `--iceberg-sink-warehouse` and S3) the catalog is an
  Iceberg REST catalog named `flaredb-owned`. Types Iceberg lacks are bridged by
  `src/iceberg_schema.rs`: millisecond timestamps are stored as microseconds and
  `Int8/Int16/UInt8/UInt16/UInt32/UInt64/Date64` as the nearest lossless Iceberg type; the
  whole declared Arrow schema (every column and nested type, so `Utf8View`, timezones and
  list item names survive) is kept in the `flaredb.declared_schema` table property, and every
  read, and every restart, returns it exactly.

`FlareDB`'s own tables are always read through their own segments and indexes; a query never
reads them back through an Iceberg scan or an Iceberg star-tree, and planning it does not load
the table from the Iceberg catalog. A sealed data file is never rewritten in place: merging
writes a new file and leaves the old ones, which are deleted a day later with the history that
names them (section 10). There is no retention of rows, and a bloom config applies to segments
sealed after it is set.

Foreign tables: `ATTACH ICEBERG CATALOG` (`src/iceberg_attach.rs`, [`ICEBERG.md`](ICEBERG.md))
registers an Iceberg REST catalog read-only. `CREATE STARTREE INDEX ON catalog.ns.table`
(`src/iceberg_startree/ddl.rs`) builds a star-tree for a foreign table and stores it in a
separate index store, bound to the Iceberg snapshot id; the optimizer rewrites only when a
`Ready` artifact exists for the current snapshot. The build applies position deletes in Parquet
and equality deletes on scalar columns; a table with deletion vectors or list/map equality
deletes is refused.
`CREATE STARTREE INDEX` on `flaredb-owned.*` is refused: `FlareDB`'s own tables take
`.index <table> set`.

This is two catalogs of truth (Iceberg and `IcebergStarTreeRegistry`). Tables, their
configuration, segments and resume offsets come from Iceberg at start; `DROP TABLE` is durable
once the Iceberg table is dropped, then deletes the table's local directory. Startup deletes
local table directories Iceberg does not hold, and directories whose `indexes.json` records name
a different Iceberg UUID than the current table of that name; this finishes a DROP that crashed
between those two steps. Startup also deletes the local `reader-retirement/` and
`reader-pending-drops/` directories left by older writers, which nothing reads any more, and
any `.index-builds/` directory an index build killed part-way left behind.

File lifetime for readers: a committed data file is never rewritten, and is deleted only a day
after it was replaced (section 10). An index rebuild writes a new generation under a new name recorded
in the segment's `indexes.json` instead of replacing a file a running query may have
resolved. The superseded index files are removed at startup, when no query can be running.
A query has one timeout at each entry point (section 13): `tokio::time::timeout` over the
one session's planning and execution, or over the whole Flight stream; dropping the future
or stream cancels DataFusion's work. A native table is captured once per SQL statement
(`OlapSchema::table`), and the same `TableSnapshot` feeds the `FlareTable` scan and the
extension planner; a foreign Iceberg table is pinned to its
snapshot when the statement resolves it (`IcebergStaticTableProvider`).

## 9. Merging small files

`src/merge/` merges an append-only table's small data files into larger ones; upsert tables are
not merged. The design is
[`plans/2027-01-02-file-merging-design.md`](plans/2027-01-02-file-merging-design.md). A table's
optional `mergeConfig` (`maxFileRows`, default 5,000,000; `maxFileBytes`, default 512 MiB, a
number or a size such as `"512MB"`) is the size a merged file stops at, whichever is reached
first. It is set by the table's config file or `Engine::set_merge_config`, and a change applies
to later merges. There is no node-wide setting and no switch.

- **Choosing** (`select.rs`) sees only the catalog: rows, bytes, whether the indexes are built,
  and the sorted column's smallest value (recorded with the segment at the save and at startup).
  A file at 75% of either limit is full and left out. Neighbours, oldest first by the sorted
  column where the files record it and by commit order otherwise, are merged when they make a
  full file or their total is at least five times the largest (ClickHouse's rule). Where the
  number of inputs is what ends a run, the factor is half of one more than that number.
- **Running** (`run.rs`): one merge at a time, on the background indexer's worker, when no index
  build is due. Inputs are read side by side in batches of at most 1,024 rows
  or 1 MiB (`rows.rs`) and written as one file with row groups of at most 250,000 rows or
  64 MiB, less under a small memory limit (below). Star-tree and inverted indexes are
  merged from the inputs' (`indexes.rs`); range indexes are built from the merged file.
- **Swap**: the index folder is put in place, then one Iceberg `replace` commit, then one
  catalog change, so a query sees the old files or the new one. A commit whose outcome is unknown
  is repeated in a task of its own, which keeps the one-merge slot while index builds go on; a
  merge that fails is tried again after a growing wait.
- **Memory** (`plan.rs`): a merge plans from the inputs' footers to use at most a fifth of
  `--memory-limit`, and counts it in the shared pool. Footers are read one input at a time, and
  fewer inputs are taken when the next would not fit, never fewer than two. The Parquet writer
  holds about three times the row group it is writing, so a row group ends at an eighth of the
  share when that is under 64 MiB.
  **On a small limit a merge of a wide table may go slightly over the fifth (owner's decision,
  2027-01-02),** because a merge never takes fewer than two files: it is charged what it needs, and
  the pool decides. Saving is unchanged. Measured at `--memory-limit 1G` (share 205 MiB), charged,
  then held (freed pages returned at once) and resident (jemalloc as shipped): 19 columns 149,
  91–98 and 141–149 MiB; 101 columns of about 1 KB a row 247, 199–211 and 282 MiB; 200 long
  strings of about 40 KB a row 276, 243–258 and 389–421 MiB. The 1 KB table's charge fits from
  about 1,364 MiB (calculated; measured over at 1300M and within at 1400M).
- **Stopping** (`control.rs`): DROP and a shutdown cancel the merge, a repeated commit included, and wait
  for it. A DROP that Iceberg then refuses reads the table from Iceberg again if the merge was
  cancelled during its commit.

## 10. Removing old history

A snapshot is removed a day after the snapshot that replaced it was committed
(`src/expiry.rs`), never the current one, for every table `FlareDB` writes, upsert tables
included; attached tables are never touched. There is no setting. **A `FlareDB` table can
therefore not be read at a snapshot older than a day**, by `FlareDB` or by any other Iceberg
tool.

- **When**: saving, merging and starting ask for a look at a table. The background indexer
  does it when no index build is due, in the slot merges use (so DROP and shutdown stop it and
  a merge never runs beside it), at most once an hour for each table. A quiet table is looked
  at again when its next snapshot falls due.
- **Commit first, files second**: one commit removes the snapshots (section 8). Then the files
  only they named are deleted: data and delete files, their index folders, manifests and
  manifest lists. They are found from what the removed history itself records as deleted, not
  by listing folders, so the cost follows what is removed and not the size of the table.
  Saves go on meanwhile: no lock is held while files are deleted.
- **Failures**: a file that cannot be deleted is logged by name and left; the others are still
  deleted. A process killed between the commit and the deletes leaves files behind, as does a
  DROP or shutdown that stops the commit or the deletes, and a commit that returns an error
  after which the table cannot be read. A commit that returns an error although it landed is
  found by reading the table again, and the files are deleted. A merge called off (DROP,
  shutdown or kill) while its commit is being sent leaves its file: if the commit did not land,
  no snapshot names it and no removal finds it; a call-off is logged with the file's name. None
  of these leaves a remaining snapshot without a file.
- **Metadata versions**: Iceberg's `write.metadata.delete-after-commit.enabled` is set when a
  table is created and by the removal commit, so a version is deleted as it falls out of the
  metadata log (100 versions, Iceberg's default). Versions that fell out before it was set
  stay: they are the files in the table's `metadata/` folder that are neither the current
  metadata file nor listed in its metadata log.
- **Long queries**: nothing holds files for a running query. A query that has run for more
  than a day since a file it reads was replaced can fail with an error; it does not answer
  wrongly. `--query-timeout-secs` (default 30) ends server queries long before that. A program
  that embeds the engine sets its own time limits.

## 11. Upsert validity

Upsert is configured per table (`src/upsert/mod.rs`: `UpsertConfig`, full-row mode,
primary-key columns, optional comparison column). It is merge-on-write:

- `PartitionUpsertManager` (`src/upsert/manager.rs`) keeps a primary-key index mapping each
  key (its xxh64 hash) to its current segment and row. Ingesting a newer row invalidates the
  older one. The index lives in one [fjall](https://docs.rs/fjall) store per process
  (`src/upsert/key_store.rs`, `<data>/upsert-keys/`), one keyspace per upsert table: hot keys stay
  in fjall's memtable and block cache within `--upsert-key-memory`, the rest on local disk behind
  fjall's bloom filters, split into partitions at every level. The store is a disposable cache:
  fjall's default write-ahead log (no fsync), no recovery logic, the directory deleted at every
  start and each table's keyspace rebuilt from Iceberg (rows sorted by key, last row wins, fjall
  bulk ingest, then a compaction). A table's DROP deletes its keyspace. Only the live mutable
  segments' `Arc`s stay in memory.
- Validity is a `RoaringBitmap` per immutable segment, held in `BitmapRegistry`
  (`src/bitmap_registry.rs`). That in-memory registry is the **one validity store**: nothing
  is written to disk or to the index store. Validity is copy-on-write: a segment's bitmap is
  an immutable `Arc`, an admission batch copies each touched segment's bitmap at most once
  and publishes every one of them under a single registry lock, and a reader takes the
  generation it started with and keeps it for the query. The generation is a persistent
  map, so a publication copies only the segments it touches and a reader's capture is one
  `Arc` clone however many sealed segments the table has. Startup rebuilds the registry from
  the committed Iceberg rows in commit order (`src/committed_recovery.rs`), and the upsert
  manager updates it as newer rows arrive and as segments seal. Scans apply it as a row
  selection, and index row counts intersect with it. A segment of an upsert
  table that is missing from the registry fails admission rather than reading as all-valid.
- The Kafka topic must be partitioned by primary key, so one writer owns each key's
  invalidations.
- **Replaced rows in Iceberg** (format version 2 position deletes). A key's entry for an
  unsaved row remembers the committed data-file row it replaced, and newer unsaved rows of the
  key carry that forward. A seal looks up the keys of the rows it captured, writes one delete
  file per data file that loses rows (`referenced_data_file` set), and commits them in the same
  row delta as its data file, so another engine reading the table sees one row per key. A key
  replaced while its own row is being committed remembers that row's position in the new file,
  and the next seal that holds the newer row deletes it. Nothing is stored for this outside the
  key index, and FlareDB's own reads still use the validity bitmaps.
- **`.load`** does the same in its own commit (`src/file_load.rs`). Of the file's rows that share
  a key only the last is stored. Under the table's seal lock and before the commit, it looks up
  the committed row of every loaded key (a sealed entry, or the one an unsaved entry remembers)
  and commits those position deletes with its data file. A loaded row wins over a streamed row
  admitted before the load publishes, and loses to one admitted after.
- **A load over unsaved streamed rows.** A load's commit records no stream position, so when a
  load replaces rows no seal has saved, it then saves the table's stream (every partition) before
  it reports success. A partition whose unsaved rows were all replaced has nothing to seal, and
  its position alone is committed, as the table property `flaredb.kafka.offsets`, which is merged
  with the positions the seal commits record. If the save fails, the load reports an error that
  says the rows are saved and the replaced values can come back after a restart.
- Limits: rows replaced before delete files were written are not backfilled. After a failure, a
  re-read can leave duplicates (at-least-once). If publishing fails after a load's commit, the
  rows are saved and appear after a restart; the error says not to load the file again,
  unless the load replaced unsaved streamed rows. A
  server that dies during a load, before that save, can bring a replaced streamed row back after
  the restart; the load had not reported success.

## 12. Caches and memory

- **Index caches** (`src/index_cache.rs`): byte-bounded LRUs for star-tree, inverted, bloom
  and range indexes (`--index-cache-size`, `--inverted-index-cache-size`,
  `--bloom-filter-cache-size`). Each keeps its entries in order of last use, so that a hit,
  an insert, a removal or an eviction costs the same kind of work however many are cached: all
  queries share one lock per cache, and a query looks up one index per file. The inverted entry of a segment is its block lists, not its
  bitmaps or values; repeated reads of those come from the operating system's file cache. The bloom cache also holds the filters read from data files in
  object storage, one entry per file and column.
- **Decoded column cache** (`src/column_cache.rs`, `docs/decoded-column-cache.md`): whole
  decoded Parquet columns, keyed by immutable file identity; filters and validity apply after.
  `--column-cache-size` (default `auto`, 20% of `--memory-limit`, as StarRocks sizes its data cache).
- **Footer cache**: DataFusion's file metadata cache, on the query runtime, bounded in bytes
  and outside the shared pool. Its size is the smaller of 512 MiB and 10% of `--memory-limit`
  (`SET` does nothing at the query entry points). For a file of 1M wide rows (105
  columns) an entry is about 97 KB with the footer alone and 3.87 MB with page indexes, which
  only filtered scans load. When the files read do not all fit, entries are evicted and read
  again. A file is looked up by its path and the size its Iceberg manifest records, with a
  fixed modified time, so a lookup asks the store nothing: a data file is never rewritten under
  its name (section 6 and `src/iceberg_sink.rs`). Native scans, plan-time footer reads and the
  Iceberg reader (`src/parquet_footer.rs`, `src/iceberg_startree/metadata_hooks.rs`) share it.
  Concurrent first reads of one file are not collapsed into one.
- **Shared pool** (`src/cache_memory_pool.rs`): `--memory-limit` (default 75% of the machine's
  memory, `src/system_memory.rs`: on Linux the smallest limit on the process's cgroup or any
  ancestor when one is below physical memory, otherwise `/proc/meminfo`; on macOS
  `sysctl hw.memsize`; other platforms, or a failed detection, require the flag) creates one
  DataFusion memory pool shared by query operators, the column cache and ingestion's
  segment reservations; a query reservation evicts idle cache entries before failing.
  Kafka client buffers are outside this pool (see the read-ahead bullet in section 7). The
  Parquet decoder's buffered fetches are reserved from the same pool on every Parquet scan path
  (native segments, filtered scans, cache fills, sort pushdown and foreign Iceberg scans):
  each scan stream (partition) has one reservation that only grows, to the most the stream has
  held at once, shared by its readers across files and released once when the stream ends, not tied to downstream view
  buffers. A fetch larger
  than the pool is refused without evicting any cache entry; one that does not fit after
  reclaiming idle cache fails the query with the root resources-exhausted error naming the
  bytes wanted, the pool size and `--memory-limit`. The reservation comes from the query
  runtime's pool, so it applies with `--column-cache-size 0` too. Decoded batches handed downstream are the
  consumer's to account, as any other Arrow batch in a DataFusion plan.
- **Temporary query files** (`src/query_tmp.rs`): a sort, join or aggregate that does not fit
  the pool spills to `<data-dir>/.query-tmp/`, not the system temporary folder, so the data
  directory's disk must have room for large queries. Startup removes what a killed server left
  there, after taking the data directory's lock. The folder must be a real directory: a
  symbolic link stops the start.
- **Ingestion reservation** (`src/ingestion/reservation.rs`): each ingesting table reserves
  `partitions × (2 × max_segment_bytes)` from the shared pool
  once, when it starts, and grows the reservation by one partition's share when the metadata
  watcher adds a partition. A partition saves before it takes more rows, so no successor fills
  during a seal;
  the `2 ×` covers the segment being sealed and its dictionary-encoded capture (plus the sorted
  chunks taken from it when the sort column is unordered). An out-of-order sort column adds its
  sort key and sort scratch during the seal (the merged key, `sort_to_indices`' temporary
  (value, index) array and the 4 B/row sorted indices) on top of the figure; that matters for a
  narrow table whose sort key is most of each row, while FLA-200-shaped rows stay inside it
  (measured 225 MiB growth for a 128 MiB segment against 256 MiB). A table that does not fit does not
  start; stopping or dropping it releases the reservation. There is no per-batch accounting.
  The Kafka client's own buffers are not counted here; they are covered by the headroom
  `--memory-limit` leaves.
  The upsert key store is charged separately, as it is used (below). Segments kept alive by readers'
  snapshots after a seal are not part of this reservation.
  Index builds count their own memory in the pool as they run (section 6).
- **Upsert key store** (`--upsert-key-memory`): one limit shared by all upsert tables, charged to
  the pool as it is used. Nothing is reserved at startup or per table. The default is 10% of
  `--memory-limit`, at least 64 MiB and never more than 60% of `--memory-limit`; an explicit value
  above `--memory-limit` is refused. The store's one pool consumer grows and shrinks with what it
  holds and is never refused: it first reclaims idle decoded columns, so under query load the pool
  can be over-committed by at most this limit and queries spill or fail until it fits.
  - **Split.** fjall's one block cache, shared by all tables, has half the limit. The rest is the
    memtables' share.
  - **What is charged.** Every live memtable at 136/112 of fjall's accounted bytes (a flushed
    memtable is counted while fjall keeps it alive), the filled part of the cache, and the index
    blocks fjall keeps pinned (re-read only for a table whose disk version changed). Pinned blocks
    are **on top of** the limit, because flushing cannot free them, and grow with the number of keys.
    Filters are split into partitions that are read through the cache; the small top-level index of
    each table's filter stays in memory and is not counted.
    fjall's flush and compaction working memory and what the allocator keeps after freeing are not
    counted.
  - **Early flush.** A table's memtable flushes at fjall's default 64 MiB. Before each write batch,
    when the active memtables reach half the share, the largest one of at least 2 MiB is flushed
    (the other half is for the flushed copy, which fjall keeps until the next rotation of any
    upsert table: a rotation runs version maintenance on every keyspace, so idle tables' copies do
    not add up); above 7/8 of the share the largest is flushed whatever its size, so many small
    tables stay inside it. Writes continue while fjall's worker flushes.
  - **When flushing cannot keep up.** A write waits while the live memtables are over their
    share and some table has one still to be flushed (`RocksDB` `WriteBufferManager`
    `allow_stall`). fjall's workers end the wait; if one fails or panics, the waiting commit
    returns an error. At most one warning every 10 s says writers are waiting. Separately,
    fjall holds a writer after its batch, for the table it wrote only, while that table has 4
    sealed memtables or 30 level-0 runs (slowing it from 20). The limit is not
    exact: each writer already past the check adds its batch, and the flushed copies fjall
    keeps can hold memtables above their share. fjall frees an old copy only when a later
    rotation cleans up old versions, so a flush still running at the next rotation leaves two
    copies beside the active memtable. With one table written by one writer that is up to the
    limit plus half the memtables' share and three batches (about 1.25 times the limit when a
    batch is small beside it), because each of the three memtables can pass half the share by
    the batch written after the check. It does not grow further, and every memtable held is
    charged to the pool. Many tables written at once: read from the code, not measured.
    Measured at 64 MiB with 32 writers of 5,000 keys, memtables peak at 51 to 58 MB, and memtables plus a full block
    cache at 81 to 88 MB; one and eight writers stayed inside the limit. The server writes keys
    from each upsert partition's task (one write per batch) and from `.load`, so up to one writer
    per upsert partition can be past the check at once; one that waits holds up its own
    partition.
  - The charge is measured at each write, table creation, drop and bulk load. Pinned blocks
    from a flush that finishes after the last write are charged at the next one.
  - The startup rebuild reserves 16 B per committed row from the pool while it runs. When the
    pool cannot cover that, the reservation is halved until it can and the key columns are read
    once for each range of key hashes that fits, in ascending order, so a restart is slower but a
    key's winner is the same. Startup refuses only if the pool cannot cover 1 MiB.
  Validity bitmaps are counted in the pool by one consumer that grows as bitmaps are registered
  and is never refused.

## 13. HTTP and Flight APIs

- HTTP (`crates/flaredb-server/src/http_api.rs`, `--http host:port`, axum): `POST /query/sql` (JSON result;
  `X-Include-Stats` adds query path and segment counts), `GET /health` (task, recovery and
  ingestion state; section 7), `GET /metrics` (Prometheus). A query runs in its own task under one
  `--query-timeout-secs` budget; on expiry or a disconnected client the task is aborted and
  the DataFusion stream dropped, and the client gets HTTP 408
  `query timed out after {n}s`.
- Flight SQL (`crates/flaredb-server/src/flight_sql.rs`, `--flight host:port`): the same `SessionContext` over
  Arrow Flight SQL for JDBC, ADBC and Python clients; optional bearer token (`--flight-token`).
  The same budget covers planning and the whole `DoGet` batch stream (forwarded from a
  producer task that is aborted on expiry or client disconnect); expiry is gRPC
  `DEADLINE_EXCEEDED` with `reader lifetime: deadline exceeded`. The REPL applies the same
  budget around planning and running one statement (not printing its result) and prints
  `query timed out after {n}s`.
- Both listeners are bound before either serves, in server and REPL mode; a taken address
  stops the start. With neither flag, `FLAREDB_DEFAULT_HTTP` (set by the container image)
  names the HTTP address. Server mode shuts down in order on SIGINT or SIGTERM.
- Aborting a query takes effect when its task next returns control. All three entry points
  share one tokio runtime with the queries, so an operator that loops without yielding would
  also delay the timer and every other request. The segment
  fan-out and merge run off the runtime, where an abort does not reach them; they stop on a
  `CancellationToken` cancelled when the query's future is dropped.
- Both run SQL only. Table creation, load, index and ingestion control are REPL commands or
  the `--load-tables` directory, not API calls.

## 14. The read replica

The read replica was removed in Phase 2 (FLA-225) and is to be restored after Phase 3.

## 15. Tests and benchmarks

- `scripts/dev-build cargo test --locked`; layout and commands in `.claude/build-test.md` and
  [`TESTING.md`](TESTING.md). The Iceberg end-to-end tests over the writer's file catalog (local or in-memory `s3://`
  warehouse) run by default, including a restart. The default suite also runs
  `iceberg_interop_e2e`, which proves both directions against PyIceberg, including an upsert
  table: it needs a
  container runtime (its own REST catalog + MinIO) and the pinned PyIceberg venv
  (`scripts/iceberg-interop/setup-venv.sh`), and fails rather than skips when either is
  missing. Only tests that need a real external service are `#[ignore]`d: a foreign REST
  catalog with MinIO (`iceberg_attach_e2e`, `iceberg_startree_e2e`), real MinIO
  (`s3_upsert_concurrent_e2e`), two Kafka tests that move a lot of data (`crates/flaredb-kafka/tests/integration/kafka_ingest_e2e.rs`), and one case blocked upstream
  (`startree_refuses_deletion_vector_table`).
- `tests/integration/scale_check.rs` times each kind of query per file at 100 and 1,000 files,
  one at a time and 16 at once, and fails when a file costs more than twice as much at 1,000.
  It is `#[ignore]`d because timings depend on the machine; run it in a release build (its
  module docs give the command).
- `tests/integration/query_path_e2e.rs` (index use), `tests/integration/plan_baseline.rs` and `tests/integration/snapshots/`
  (plan snapshots, `cargo insta test --unreferenced=reject`).
- Benchmarks use ClickBench: `benchmarks/clickbench_benchmark.sh`, table and star-tree
  configs in `benchmarks/clickbench/`, and the committed baseline in
  `benchmarks/baselines/2026-12-clickbench.md` (FLA-218). Later phases repeat that run.
