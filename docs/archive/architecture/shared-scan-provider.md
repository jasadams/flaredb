# Shared scan provider (FLA-134)

## Inventory before implementation

| Entry point | Existing reader and duplicated behavior | Destination |
| --- | --- | --- |
| Native row SQL, writer and read replica | `CatalogSchemaProvider` → `SegmentTable`: per-store Parquet sources, projection, predicate/LIMIT pushdown, index/validity selection, footer cache and decoded source | Common native `SegmentTable` |
| Mutable plus sealed SQL | `MutableTableProvider` unions mutable batches with its refreshed `SegmentTable`; validity comes from shared registry | Same native provider for sealed rows; mutable storage remains Arrow |
| Raw indexed-aggregation fallback | `ParquetSegment::query_via_scan_async`: separate context, ParquetSource construction, validity selection, footer OnceLock, streaming wrapper or whole-input MemTable | Common native provider and worker-local aggregation helper |
| Batched native aggregation fallback | `SegmentQueryExec::build_scan_context`: `register_parquet` per file and UNION view, bypassing segment visibility/cache wiring | Register segment scan providers in one worker context |
| Covered star-tree/HLL/cube/inverted count | Segment specialized index methods; cube Parquet stores aggregate states, not raw rows | Preserve specialized index execution |
| Owned Iceberg cold fallback | `IcebergScanSegment`: snapshot/delete-aware `TableScan::to_arrow`, whole-input Vec/MemTable, timestamp casts, separate context | Explicit snapshot-bound streaming storage adapter |
| Foreign Iceberg row SQL/fallback | Upstream Iceberg provider and snapshot-bound overlay segments; upstream applies Iceberg deletes | Explicit Iceberg storage adapter; never reinterpret native validity as Iceberg deletes |

## Contract and ownership

Storage providers expose immutable schema/file or snapshot identity, visibility,
index selection and shared metadata/decoded caches. Native SQL and raw aggregation
use `SegmentTable` to build the same per-store DataFusion file scan. Equality,
range and exclusion predicates retain a final DataFusion filter; bitmap access
plans select physical file positions. A query acquires immutable local file leases
before planning so an evicted decoded chunk can reopen the same generation after
compaction, retention or DROP without retaining the entire decoded file.

Worker-local execution supplies a session/runtime and runs filter, join, sort,
limit and aggregation operators over provider streams. Iceberg adapters preserve
snapshot IDs and delete application through Iceberg's storage reader, with
batch-wise timestamp adaptation. Iceberg differs in catalog-managed visibility;
native upsert uses the authoritative validity registry.

Coordination chooses snapshots and dispatches work. Membership, network exchange
and cluster scheduling belong outside both providers and local operators. Future
MPP join stages can consume these providers and insert exchange operators without
rewriting storage. Today's segment fan-out and index rewrite remain local query
planning; no distributed runtime is introduced here.


## Snapshot and lifetime boundaries

Every fallback-capable native aggregation segment admits a projected physical
storage plan before the aggregation plan returns, including initially indexed
segments. That plan captures immutable data and validity once without reading
raw batches. Mixed HLL and ordinary aggregation reuse the same captured plan.
The frozen provider exposes that physical tree to DataFusion so each execution
resets partition state without recapturing storage visibility. Latent fallback
admission for covered indexes avoids eager inverted-index reads; actual raw SQL
scans retain index pushdown. Resolved storage column expressions preserve literal
mixed-case and dotted field names throughout projection and filtering.
Native remote pruning and decoded reads share generation- and option-qualified
footer metadata. Footer-only pruning and complete-column reads skip page indexes.
Selected readers with page-index pruning enabled prefetch optional index coverage
from the cached footer without rereading it. This explicit native reader policy
also intercepts predicates attached by late physical filter pushdown, including
when decoded caching is disabled; DataFusion's deferred byte-range index loader
otherwise bypasses parsed-metadata retention. Unfiltered reads do not prefetch.
Encryption retains the original reader options and bypasses metadata retention.
Storage HEAD checks still validate the actual generation; catalog sizes and
URL-only cache entries never substitute for that identity.

Aggregation providers request complete physical-column caching when the invoking
worker enables the decoded cache and the scan has no effective bitmap or limit.
Only needed columns are read; final DataFusion predicates stay above the source,
including after physical filter-pushdown optimization. Cached arrays therefore
retain physical row positions and can serve later predicates. Ordinary row SQL
keeps selective Parquet pushdown. Selected, truncated and ordered readers retain
their existing uncached behavior and authoritative access plans.
Remote bloom pruning loads only requested equality columns. Independent column
initialization permits later predicates to load different coverage; a missing or
unreadable bloom in any row group prevents whole-file absence claims for that
column in both local and remote readers.
Mutable aggregation admission freezes the same needed-column, generation-keyed
Arrow snapshot cache used by its existing aggregation path. Dictionary IDs are
restored to projected table types before creating the immutable in-memory
provider; zero-column COUNT batches preserve row counts. This provider enters the
same captured scan plan, so an upsert completed after admission cannot combine
old sealed visibility with new mutable rows. Mutable Arrow snapshots do not
introduce a second Parquet reader or a decoded whole-file result cache.
Batch membership is fixed; late invalidation or unavailable index generations
select the admitted raw fallback. A newly planned query captures newer visibility.
Unchanged covered indexes retain their specialized execution; unrelated index
algorithm errors propagate. Cube aggregate files also retain immutable leases.
A cube union executes only while every admitted member remains eligible; otherwise
all members use their admitted raw plans. Direct and batched cube reads share
one mask/predicate/projection helper over aggregate states. Predicates use typed
DataFrame expressions, and the existing common reaggregator merges numeric states
and Binary HLL sketches, normalizing Parquet BinaryView states to Binary before
merging. Direct result reshaping retains the physical numeric
state types, including Float64 fractional and empty results.
Worker configuration, runtime and memory
pool are passed explicitly through `ScanExecutionContext`.

Physical admission and aggregation execution are async drivers. They await
DataFusion and FileIO directly; only finite filesystem acquisition, index loading
and CPU batches use blocking workers. A blocking worker never waits on a scan
future that needs that same pool. The unpolled result stream owns its admitted
plans; cancellation drops active async input and guards. Bounded segment futures
are owned by the driver rather than detached tasks. This supports Tokio
current-thread runtimes, including a single blocking worker, while keeping
execution and scheduling outside storage caches.

Local acquisition binds the immutable Parquet generation, predicate-index row
positions and validity under the storage retirement barrier. Remote acquisition
holds the versioned object while loading its footer, then captures sidecar row
positions under the same barrier. A directory generation change disables those
sidecars; DataFusion applies predicates to the leased object's raw rows. Catalog
refresh replaces cached segment handles when immutable file identity changes.
Leases survive physical-plan rewrites, lazy reads and stream cancellation.

Remote object leases currently protect readers within the retiring process.
Independent read replicas retain the existing finite S3 deletion grace, which
cannot guarantee an arbitrarily long paused scan on another process. **FLA-143**
tracks the explicit unfulfilled cross-process lifetime criterion: durable
storage-owned reader leases with a crash-expiry policy, or an agreed bounded
scan duration and snapshot-admission policy. No cluster scheduling or exchange
is introduced to hide this limitation.

## Iceberg cache adapter

The exact locked Iceberg revision is patched locally under `vendor/iceberg-rust`;
`PATCHES.md` lists the reader seams and `UPSTREAM_INVENTORY.json` records original
source hashes. Iceberg supplies configured metadata readers and a physical raw
stream hook after projection/selection planning, before row-ID synthesis and its
field-ID/schema transformer. The same hooks reach owned aggregation fallback,
foreign aggregation fallback and the upstream foreign SQL provider through an
explicit worker SessionConfig extension. A query-bound hook factory supplies the
current TaskContext configuration and runtime rather than worker startup options.
Async owned and foreign physical planning collects only manifest task metadata and
acquires process-local leases for every S3 data/delete URL before returning a plan.
`PreparedTableScan` retains those immutable tasks and guards; every returned stream,
including an unpolled stream and both mixed HLL branches, retains admission.
Metadata wrappers forward reader options
unchanged and bypass encryption-sensitive caching. Data and delete file footers
use the worker metadata LRU, including selective and delete-aware scans.

Eligible complete flat files use the native `CachedParquetSource` through a
read-only range adapter over the configured Iceberg FileIO. This is physical
column reuse, before Iceberg schema evolution; no post-delete or whole-input
result cache is added. Split ranges, predicates, deletes, virtual columns,
nested projections, encryption and INT96 retain the original Iceberg raw reader.
The native source owns admission denial, morsels and lazy continuation after
memory reclamation. Its scan-local runtime shares the invoking worker's memory
pool and spill resources; file store registration does not accumulate on the
worker runtime. Replacement reads update the original Iceberg scan byte counter.

Cache identity binds storage/configuration authority, immutable physical file,
data sequence and canonical physical schema. Logical output names and snapshot
IDs do not partition unchanged columns. Iceberg's immutable file-location contract
is required; a same-size arbitrary mutable URL is not a supported generation
identity. Eligible raw reads additionally pin writable local file generations.
Read-only attached warehouses use the same decoded bridge over the original
configured FileIO and immutable Iceberg path contract, without requiring warehouse
write permission. Native retention/DROP removes native table/index directories,
not these external Iceberg warehouse files. Every
configured S3 data/delete reader acquires the original object's process-local
lease before metadata or range access, including footer-cache hits, encrypted,
selected, split, delete-bearing and decoded-cache-disabled reads. The lease stays
with the configured reader through stream completion/cancellation; eligible raw
replacement streams retain their own lease. Other decoded-ineligible local reads
retain upstream Iceberg's configured reader and immutable snapshot/task binding.
External Iceberg catalog garbage collection does not observe this worker's native
lease registry. Cross-process and external-catalog lifetime guarantees remain explicitly
unfulfilled and tracked by FLA-143; immutable snapshot identity alone is not a GC
lease.

Filtered inverted COUNT captures its scalar result under the storage barrier
when the local plan is built. Plan introspection and execution reuse that same
snapshot instead of reloading replacement sidecars with an older bitmap.

Remote retirement keys additionally bind the physical S3 endpoint authority and
immutable object URL. Native GC keeps the original URL for object deletion and
cache invalidation; the opaque qualified key is used only by lease bookkeeping.
Iceberg prepared admission, configured readers and decoded bridges use the same
qualification. HTTP credential rotation preserves the lifetime identity; distinct
endpoints with identical bucket/key names remain independent. Native in-memory
stores and custom Iceberg FileIO instances have process-local instance identities.

Worker hook factories capture only endpoint/region routing environment once.
The process routing environment is immutable after worker startup, matching the
configured OpenDAL backend contract; credential refresh does not alter routing.
Explicit FileIO endpoints override captured endpoint fallbacks.
`s3.disable-config-load` disables endpoint environment fallback; region environment
remains a fallback after explicit `client.region`/`s3.region`, matching OpenDAL.
The global S3 endpoint template expands using that effective region. Known AWS service endpoints share their
partition identity; arbitrary DNS aliases are not assumed equivalent. A task's
matching bucket prefix is removed from configured virtual-host endpoints before
qualification. Environment tests use injected routing snapshots, without mutating
process-global environment.
