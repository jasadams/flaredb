use std::cell::OnceCell;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Result;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::Statistics;
use datafusion::common::stats::Precision;
use datafusion::execution::cache::cache_manager::FileMetadataCache;
use datafusion::execution::memory_pool::MemoryReservation;
use parquet::file::metadata::ParquetMetaData;
use roaring::{MultiOps as _, RoaringBitmap};

use crate::bloom_filter::BloomFilterSet;
use crate::column_cache::DecodedColumnCache;
use crate::index_cache::{
    BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
};
use crate::index_filter::{
    AndFilter, IndexFilter, InvertedIndexFilter, RangeIndexFilter, ValidDocIdsFilter,
};
use crate::segment_index::{
    self, Predicate, Pruned, SegmentIndex, SegmentPruning, StatisticsIndex,
};
use crate::segment_indexes::{ColumnStats, SegmentIndexes};
use crate::segment_query::{AggregationRequest, RangePredicate, Segment};
use crate::star_tree::builder::StarTreeIndex;
use crate::star_tree::config::StarTreeConfig;

// ─── Constants ──────────────────────────────────────────────────────────

/// The heap bytes of one segment's column statistics.
fn column_stats_bytes(
    stats: &std::collections::HashMap<String, crate::segment_indexes::ColumnStats>,
) -> usize {
    stats
        .iter()
        .map(|(column, stats)| {
            column.len()
                + std::mem::size_of::<crate::segment_indexes::ColumnStats>()
                + stats.min.as_bytes().map_or(0, <[u8]>::len)
                + stats.max.as_bytes().map_or(0, <[u8]>::len)
        })
        .sum()
}

// ─── ParquetSegment ─────────────────────────────────────────────────────

/// A queryable segment backed by a Parquet file on disk, with an optional
/// star-tree pre-aggregation index and optional validity bitmap for upsert
/// support.
///
/// When the star-tree index exists and covers the query, the segment answers
/// from pre-computed aggregations. Otherwise, it falls back to scanning the
/// raw Parquet data via `DataFusion`.
///
/// The `valid_doc_ids` field tracks which rows are still live. When `None`,
/// the segment is append-only with zero overhead. When `Some`, each bit
/// corresponds to a row in the Parquet file — bit set means the row is
/// valid, bit cleared means the row was superseded by a newer record.
#[derive(Clone)]
pub struct ParquetSegment {
    segment_dir: PathBuf,
    schema: SchemaRef,
    star_tree_config: Option<StarTreeConfig>,
    /// Per-segment handle for accessing all index types (star-tree,
    /// inverted, bloom) through shared LRU caches.
    indexes: SegmentIndexes,
    /// Whether a star-tree index file exists on disk at construction time.
    /// Cached here to avoid a filesystem stat syscall on every query.
    has_star_tree_file: bool,
    /// Validity bitmap for upsert tables. Immutable: the writer publishes a new
    /// `Arc` for a batch, and a reader keeps the `Arc` it captured.
    valid_doc_ids: Option<Arc<RoaringBitmap>>,
    /// Row count from the catalog metadata. Used by the metadata-only
    /// `COUNT(*)` path to avoid touching the star-tree or Parquet files.
    catalog_row_count: usize,
    /// Where the committed Parquet file is: an `s3://` URL (queries go through
    /// the object-store path) or a local path.
    parquet_location: String,
    /// Size of the Parquet file in bytes, from the catalog metadata.
    ///
    /// Local readers use the actual filesystem size captured at construction;
    /// remote readers start with the catalog size and validate through storage.
    parquet_size_bytes_cached: u64,
    /// Remote backend configuration for standalone scans. Worker scans retain
    /// the invoking execution context's registered storage and resources.
    object_store_config: Option<std::sync::Arc<crate::object_storage::ObjectStorageConfig>>,
    /// The store a planning scan should read through, when the caller already
    /// resolved it from the session's `RuntimeEnv` (FLA-198).
    ///
    /// Storage access keeps owning these reads; this only says *which* handle to
    /// use. It lets plan-time footer and bloom loads travel the same store the
    /// execution scan uses, so one accounting wrapper sees both and a test can
    /// measure requests without a production-visible injection point.
    ///
    /// `None` keeps the construction-time behaviour: resolve the store from
    /// [`Self::object_store_config`] via the process-global store cache.
    scan_store: Option<std::sync::Arc<dyn object_store::ObjectStore>>,
    /// Shared storage cache for complete decoded physical columns.
    column_cache: Option<Arc<DecodedColumnCache>>,
    /// Footer-derived per-column min/max statistics for S3-backed segments.
    ///
    /// Local segments compute their stats at construction and store them in
    /// `indexes.column_stats()` (read from the local `data.parquet`). S3
    /// segments have no local Parquet, so `indexes.column_stats()` is `None` for
    /// them. This `OnceLock` is populated once, lazily, from the Parquet
    /// footer metadata via [`Self::ensure_column_stats`] so stats pruning works
    /// for split-storage segments too (FLA-124). The inner `Option` records the
    /// extraction result (including a legitimate `None` when the footer carries
    /// no usable statistics) so the work happens at most once per segment.
    lazy_column_stats: Arc<
        std::sync::OnceLock<
            Option<std::collections::HashMap<String, crate::segment_indexes::ColumnStats>>,
        >,
    >,
    /// The remote bloom filters [`Self::ensure_bloom`] read for the statement
    /// this copy of the handle serves. The bloom cache keeps them between
    /// statements.
    statement_blooms: std::collections::HashMap<String, Arc<crate::bloom_filter::BloomFilterSet>>,
    /// What this handle holds, counted against the shared memory pool until the
    /// last copy of it is dropped. `None` for a handle built outside a table's
    /// capture.
    held: Option<Arc<MemoryReservation>>,
    native_scan_count: Arc<std::sync::atomic::AtomicU64>,
}

impl std::fmt::Debug for ParquetSegment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetSegment")
            .field("segment_dir", &self.segment_dir)
            .field("schema", &self.schema)
            .field("column_cache", &self.column_cache)
            .field("star_tree_config", &self.star_tree_config)
            .field("indexes", &self.indexes)
            .field("has_star_tree_file", &self.has_star_tree_file)
            .field("has_validity_bitmap", &self.valid_doc_ids.is_some())
            .field("catalog_row_count", &self.catalog_row_count)
            .field("parquet_location", &self.parquet_location)
            .field("parquet_size_bytes_cached", &self.parquet_size_bytes_cached)
            .field(
                "has_object_store_config",
                &self.object_store_config.is_some(),
            )
            .field(
                "lazy_column_stats_populated",
                &self.lazy_column_stats.get().is_some(),
            )
            .field("remote_bloom_columns", &self.statement_blooms.len())
            .finish_non_exhaustive()
    }
}

/// Where a segment's Parquet file is, classified once from its catalog
/// `parquet_location`.
enum DataLocation {
    /// A local file: the Iceberg data file of a seal into a local warehouse.
    Local(PathBuf),
    /// An object-store URL (`s3://…`).
    Remote,
}

impl DataLocation {
    fn of(parquet_location: &str) -> Self {
        if parquet_location.starts_with("s3://") {
            Self::Remote
        } else {
            Self::Local(PathBuf::from(parquet_location))
        }
    }
}

impl ParquetSegment {
    /// Create a new `ParquetSegment` over the local data file `parquet_location`,
    /// with the sidecar indexes in `segment_dir` (optionally a star-tree) loaded
    /// eagerly into unbounded caches. Pass `valid_doc_ids` for upsert-enabled
    /// segments; `None` for append-only segments (zero overhead).
    ///
    /// The production path is [`Self::with_index_cache_and_location`]; this one is
    /// for tests and eager use over a local file.
    #[must_use]
    pub fn new(
        segment_dir: PathBuf,
        parquet_location: String,
        schema: SchemaRef,
        star_tree_config: Option<StarTreeConfig>,
        valid_doc_ids: Option<RoaringBitmap>,
        catalog_row_count: usize,
    ) -> Self {
        // For the non-cache (test/eager) path, create unbounded caches
        // so indexes are loaded lazily on first query.
        let st_cache = if star_tree_config.is_some() {
            Some(Arc::new(StarTreeIndexCache::new(usize::MAX)))
        } else {
            None
        };
        let inv_cache = Some(Arc::new(InvertedIndexCache::new(usize::MAX)));
        let bloom_cache = Some(Arc::new(BloomFilterCache::new(usize::MAX)));
        let range_cache = Some(Arc::new(RangeIndexCache::new(usize::MAX)));

        let column_stats = SegmentIndexes::load_column_stats(&segment_dir);

        let indexes = SegmentIndexes::new(
            segment_dir.clone(),
            st_cache,
            inv_cache,
            bloom_cache,
            range_cache,
            column_stats,
        );

        // The data file is local: its size comes from the filesystem.
        let parquet_size_bytes_cached = std::fs::metadata(&parquet_location).map_or(0, |m| m.len());

        Self {
            segment_dir,
            schema,
            star_tree_config,
            indexes,
            has_star_tree_file: false,
            valid_doc_ids: valid_doc_ids.map(Arc::new),
            catalog_row_count,
            parquet_location,
            parquet_size_bytes_cached,
            object_store_config: None,
            scan_store: None,
            column_cache: None,
            native_scan_count: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            lazy_column_stats: Arc::new(std::sync::OnceLock::new()),
            statement_blooms: std::collections::HashMap::new(),
            held: None,
        }
    }

    /// Create a `ParquetSegment` in lazy mode: indexes are NOT loaded at
    /// construction time. Instead, they are loaded on first query via the
    /// shared caches.
    ///
    /// This is the production path used by [`crate::query_exec::StarTreePlanner`]
    /// to avoid loading all indexes into memory at startup.
    ///
    /// `parquet_location` is the committed data file: an `s3://` URL or a local
    /// path. `size_bytes` is the committed file's size.
    #[must_use]
    #[expect(
        clippy::too_many_arguments,
        reason = "S3 segments need location + size alongside all existing cache params"
    )]
    pub fn with_index_cache_and_location(
        segment_dir: PathBuf,
        schema: SchemaRef,
        star_tree_config: Option<StarTreeConfig>,
        valid_doc_ids: Option<Arc<RoaringBitmap>>,
        catalog_row_count: usize,
        star_tree_cache: Arc<StarTreeIndexCache>,
        inverted_cache: Option<Arc<InvertedIndexCache>>,
        bloom_cache: Option<Arc<BloomFilterCache>>,
        range_cache: Option<Arc<RangeIndexCache>>,
        parquet_location: String,
        size_bytes: u64,
    ) -> Self {
        let location = DataLocation::of(&parquet_location);
        // The committed file's recorded size; there may be no local file to stat.
        let parquet_size_bytes_cached = size_bytes;

        // A segment sealed into a local warehouse has its data file there, not in
        // the segment directory; its statistics and bloom filters come from it.
        let column_stats = match &location {
            DataLocation::Local(path) => {
                SegmentIndexes::load_column_stats_from_file(path, schema.as_ref())
            }
            DataLocation::Remote => SegmentIndexes::load_column_stats(&segment_dir),
        };

        let mut indexes = SegmentIndexes::new(
            segment_dir.clone(),
            Some(star_tree_cache),
            inverted_cache,
            bloom_cache,
            range_cache,
            column_stats,
        );
        if let DataLocation::Local(data_file) = location {
            indexes = indexes.with_catalog(
                Arc::new(crate::index_catalog::ManifestIndexCatalog::empty()),
                crate::index_catalog::DataBinding::local_file(
                    Arc::from("__local__"),
                    segment_dir.clone(),
                    data_file,
                ),
            );
        }

        Self {
            segment_dir,
            schema,
            star_tree_config,
            indexes,
            has_star_tree_file: false,
            valid_doc_ids,
            catalog_row_count,
            parquet_location,
            parquet_size_bytes_cached,
            object_store_config: None,
            scan_store: None,
            column_cache: None,
            native_scan_count: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            lazy_column_stats: Arc::new(std::sync::OnceLock::new()),
            statement_blooms: std::collections::HashMap::new(),
            held: None,
        }
    }

    /// Count what this handle holds, now and as it loads more, as a
    /// reservation of `account`'s consumer. Never refused: the handle exists
    /// for as long as its segment does.
    #[must_use]
    pub(crate) fn with_memory_account(mut self, account: &MemoryReservation) -> Self {
        let held = Arc::new(account.new_empty());
        held.grow(
            std::mem::size_of::<Self>()
                + self.parquet_location.len()
                + self.segment_dir.as_os_str().len()
                + self.indexes.column_stats().map_or(0, column_stats_bytes),
        );
        self.held = Some(held);
        self
    }

    fn count_held(&self, bytes: usize) {
        if let Some(held) = &self.held {
            held.grow(bytes);
        }
    }

    /// Attach the shared storage cache used by fallback Parquet scans.
    #[must_use]
    pub fn with_column_cache(mut self, cache: Arc<DecodedColumnCache>) -> Self {
        self.column_cache = Some(cache);
        self
    }

    /// Must be called when `parquet_location` is remote so that
    /// `query_via_scan_async` can register the S3 object store on the
    /// ephemeral `SessionContext` it creates.
    #[must_use]
    pub fn with_object_store_config(
        mut self,
        config: std::sync::Arc<crate::object_storage::ObjectStorageConfig>,
    ) -> Self {
        self.object_store_config = Some(config);
        self
    }

    /// Read plan-time footers and bloom filters through `store` instead of
    /// resolving one from this segment's own object-store config (FLA-198).
    ///
    /// The caller supplies the store it already resolved from the session's
    /// `RuntimeEnv`, which is the same store the execution scan reads through.
    /// Storage access still owns every read; this only selects the handle.
    #[must_use]
    pub fn with_scan_store(mut self, store: Arc<dyn object_store::ObjectStore>) -> Self {
        self.scan_store = Some(store);
        self
    }

    /// Attach the indexed-column name sets (from the catalog table metadata) so
    /// the pruning path can gate inverted/bloom index-file loads on column
    /// membership (FLA-119).
    ///
    /// Production callers that hold the catalog table metadata should call this
    /// with `table_meta.inverted_index_columns()` and
    /// `table_meta.bloom_filter_column_names()`. When left unset, the pruning
    /// path falls back to the conservative pre-FLA-119 behavior (always probe).
    #[must_use]
    pub fn with_index_columns(
        mut self,
        inverted_columns: Option<Arc<[String]>>,
        bloom_columns: Option<Arc<[String]>>,
    ) -> Self {
        self.indexes = self
            .indexes
            .with_index_columns(inverted_columns, bloom_columns);
        self
    }

    /// Route this segment's index resolution through the shared [`IndexCatalog`]
    /// (FLA Phase 1).
    ///
    /// The binding is derived from the segment's data-file location: a local
    /// segment binds `DataFileRef::Local`; a segment with a remote
    /// `parquet_location` binds `DataFileRef::Object` (its sidecar index files
    /// still live next to the local `segment_dir`). When left unset, the segment
    /// uses the default sidecar-existence manifest, preserving prior behavior.
    #[must_use]
    pub fn with_index_catalog(
        mut self,
        catalog: Arc<dyn crate::index_catalog::IndexCatalog>,
        table_name: &str,
        indexes: crate::index_state::SegmentIndexes,
        star_tree_hash: Option<&str>,
    ) -> Self {
        let table: Arc<str> = Arc::from(table_name);
        let binding = match DataLocation::of(&self.parquet_location) {
            DataLocation::Local(data_file) => crate::index_catalog::DataBinding::local_file(
                table,
                self.segment_dir.clone(),
                data_file,
            ),
            DataLocation::Remote => crate::index_catalog::DataBinding::object(
                table,
                self.segment_dir.clone(),
                Arc::from(self.parquet_location.as_str()),
            ),
        };
        // An index built under another configuration or file format is not
        // used; the segment is scanned until it has been rebuilt.
        self.has_star_tree_file = star_tree_hash.is_some_and(|hash| {
            indexes.star_tree.as_ref().is_some_and(|state| {
                state.config_hash == hash && state.files_exist(&self.segment_dir)
            })
        });
        self.indexes = self
            .indexes
            .with_catalog(catalog, binding.with_indexes(indexes));
        self
    }

    /// Whether the segment has any invalidated rows (bitmap exists and has
    /// cleared bits compared to the full range).
    ///
    /// Uses a fast check: if the bitmap's cardinality is less than the total
    /// row count in the Parquet file, some rows have been invalidated.
    fn has_invalidated_rows(&self) -> bool {
        self.bitmap_has_invalidated_rows(self.valid_doc_ids.as_ref())
    }

    fn bitmap_has_invalidated_rows(&self, bitmap: Option<&Arc<RoaringBitmap>>) -> bool {
        let Some(bitmap) = bitmap else {
            return false;
        };
        if bitmap.is_empty() {
            return true;
        }
        // A removed final row leaves a contiguous prefix. Its maximum cannot
        // reveal that invalidation: compare against the physical catalog count.
        let expected = if self.catalog_row_count == 0 {
            u64::from(bitmap.max().unwrap_or(0)) + 1
        } else {
            self.catalog_row_count as u64
        };
        bitmap.len() != expected
            || bitmap.min() != Some(0)
            || bitmap
                .max()
                .is_none_or(|max| u64::from(max) + 1 != expected)
    }

    /// Whether a star-tree index is available for this segment.
    ///
    /// Uses `has_star_tree_file` (cached at construction time) to avoid a
    /// filesystem stat syscall on every query. The `SegmentIndexes` always
    /// has a cache when the config is present, so checking the file is
    /// sufficient.
    const fn has_star_tree_available(&self) -> bool {
        self.has_star_tree_file
    }

    /// Get the star-tree index, loading it through the shared cache on
    /// first access. Delegates to [`SegmentIndexes::star_tree`] which
    /// handles the file-existence check and cache lookup.
    ///
    /// # Errors
    /// The index file cannot be read. `None` when it is no longer there.
    pub(crate) fn star_tree_index(&self) -> Result<Option<Arc<StarTreeIndex>>> {
        self.indexes.star_tree()
    }

    /// Build a [`ParquetAccessPlan`] restricting the Parquet read to rows
    /// whose bit is set in this segment's validity bitmap.
    ///
    /// Returns `Ok(None)` when no read-time filtering is needed: the segment
    /// has no validity bitmap (append-only), or the bitmap covers every row
    /// in the file (no rows have been invalidated yet).
    ///
    /// The plan selects rows by their position IN THE FILE, so downstream
    /// consumers are correct regardless of the order in which a parallel
    /// scan delivers batches — unlike positional post-filtering of collected
    /// batches, which silently mis-filters when batches arrive out of file
    /// order (FLA-105).
    /// The footer of this segment's remote file, from the shared footer cache.
    /// The handle keeps none of it: a footer grows with columns times row
    /// groups, and only the cache can evict it. The file's size is the one the
    /// catalog records from the Iceberg manifest.
    async fn segment_footer_metadata(
        &self,
        footers: &Arc<FileMetadataCache>,
        url: &str,
        config: &crate::object_storage::ObjectStorageConfig,
    ) -> Result<Arc<ParquetMetaData>> {
        let store = if let Some(store) = self.scan_store.as_ref() {
            Arc::clone(store)
        } else {
            crate::object_storage::build_object_store(config)?
        };
        crate::parquet_footer::load_footer(
            Arc::clone(footers),
            store.as_ref(),
            crate::table_provider::object_path_for_url(url),
            self.parquet_size_bytes_cached,
        )
        .await
        .map_err(|error| {
            anyhow::Error::new(error).context(format!("load parquet metadata for {url}"))
        })
    }

    /// The native storage contract used by SQL and aggregation consumers.
    #[must_use]
    pub fn scan_provider(&self) -> Arc<dyn datafusion::catalog::TableProvider> {
        Arc::new(crate::table_provider::FlareTable::new(
            Arc::clone(&self.schema),
            vec![Arc::new(self.clone())],
        ))
    }

    /// Sidecars belong to the directory generation captured with this segment.
    /// A remote object remains readable after its local sidecars are replaced;
    /// its scan then uses predicates on raw rows instead of foreign row IDs.
    pub(crate) fn scan_index_bitmap(
        &self,
        request: &AggregationRequest,
    ) -> Result<Option<RoaringBitmap>> {
        Ok(self
            .scan_filter(request)?
            .and_then(|filter| filter.bitmap()))
    }

    /// Number of native provider plans created for this shared segment handle.
    #[must_use]
    pub fn native_scan_count(&self) -> u64 {
        self.native_scan_count
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn column_cache(&self) -> Option<Arc<DecodedColumnCache>> {
        self.column_cache.as_ref().map(Arc::clone)
    }

    pub(crate) fn record_native_scan(&self) {
        self.native_scan_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// How one segment answers an aggregate.
#[derive(Debug)]
pub(crate) enum SegmentAnswer {
    /// No row of it can match.
    Pruned,
    /// From its star-tree, with what its statistics leave of the request.
    StarTree(Arc<AggregationRequest>),
    /// A filtered `COUNT(*)`: this many of its rows match, read from its
    /// inverted or range index.
    Count(usize),
    /// Its rows are scanned.
    Scan,
}

// ─── Segment trait ──────────────────────────────────────────────────────

impl Segment for ParquetSegment {
    fn row_count(&self) -> Option<usize> {
        // Upsert segment: count live (valid) rows from its bitmap;
        // append-only segment: the catalog row count.
        self.valid_doc_ids
            .as_ref()
            .map_or(Some(self.catalog_row_count), |bitmap| {
                usize::try_from(bitmap.len()).ok()
            })
    }

    fn parquet_path(&self) -> Option<String> {
        // The S3 URL of a remote segment, the path of a local one.
        Some(self.parquet_location.clone())
    }

    fn parquet_size_bytes(&self) -> Option<u64> {
        Some(self.parquet_size_bytes_cached)
    }

    fn can_prune(&self, request: &AggregationRequest) -> bool {
        // A segment an index cannot be read for is kept: reading it reports why.
        matches!(self.can_prune_snapshot(request), Ok(true))
    }
}

// ─── Index pruning ──────────────────────────────────────────────────────

/// The columns `request` asks particular values of (`=` or `IN`).
fn value_columns(request: &AggregationRequest) -> impl Iterator<Item = &str> {
    segment_index::predicates(request)
        .filter(Predicate::names_values)
        .map(|predicate| predicate.column())
}

/// The values of an `=` or `IN` predicate that the column's `[min, max]` does
/// not exclude. `None` for a range.
fn candidate_values<'a>(
    predicate: &Predicate<'a>,
    stats: Option<&HashMap<String, ColumnStats>>,
) -> Option<Vec<&'a str>> {
    let column_stats = stats.and_then(|stats| stats.get(predicate.column()));
    match *predicate {
        Predicate::Equals(equality) => Some(vec![equality.value.as_str()]),
        Predicate::In(list) => Some(column_stats.map_or_else(
            || list.values.iter().map(String::as_str).collect(),
            |stats| list.values.within(stats),
        )),
        Predicate::Range(_) => None,
    }
}

/// Parquet bloom filters: of the local data file, or those
/// [`ParquetSegment::ensure_bloom`] loaded from object storage (FLA-128). They
/// can only prove values absent.
struct BloomIndex<'a> {
    segment: &'a ParquetSegment,
    read_local: bool,
    local: OnceCell<Option<Arc<BloomFilterSet>>>,
}

impl<'a> BloomIndex<'a> {
    const fn new(segment: &'a ParquetSegment) -> Self {
        Self {
            segment,
            read_local: true,
            local: OnceCell::new(),
        }
    }

    /// Only the filters already loaded from object storage.
    const fn remote(segment: &'a ParquetSegment) -> Self {
        Self {
            segment,
            read_local: false,
            local: OnceCell::new(),
        }
    }

    fn local(&self) -> Option<&BloomFilterSet> {
        if !self.read_local {
            return None;
        }
        self.local
            .get_or_init(|| self.segment.indexes.bloom().ok().flatten())
            .as_deref()
    }
}

impl SegmentIndex for BloomIndex<'_> {
    fn prune(&self, predicate: &Predicate<'_>) -> Result<Pruned> {
        let column = predicate.column();
        let Some(values) = candidate_values(predicate, self.segment.known_column_stats()) else {
            return Ok(Pruned::NoOpinion);
        };
        let rules_out = |bloom: &BloomFilterSet| {
            // `all` stops at the first value that may be present.
            values
                .iter()
                .all(|value| bloom.is_literal_absent(column, value))
        };
        let absent = self.local().map_or_else(
            || {
                self.segment
                    .remote_bloom(column)
                    .is_some_and(|bloom| rules_out(&bloom))
            },
            rules_out,
        );
        Ok(if absent {
            Pruned::Skip
        } else {
            Pruned::NoOpinion
        })
    }
}

/// The inverted index file, opened for each predicate it is asked about.
struct InvertedSidecar<'a>(&'a ParquetSegment);

impl SegmentIndex for InvertedSidecar<'_> {
    fn prune(&self, predicate: &Predicate<'_>) -> Result<Pruned> {
        if !predicate.names_values() {
            return Ok(Pruned::NoOpinion);
        }
        let column = predicate.column();
        let Some(index) = self.0.indexes.inverted()? else {
            return Ok(Pruned::NoOpinion);
        };
        if !index.covers(column) {
            return Ok(Pruned::NoOpinion);
        }
        let Some(values) = candidate_values(predicate, self.0.known_column_stats()) else {
            return Ok(Pruned::NoOpinion);
        };
        Ok(index
            .lookup(column, &values)?
            .map_or(Pruned::NoOpinion, |bitmaps| {
                // Unioned all at once: adding one value's rows at a time costs
                // the square of the list's length.
                Pruned::rows(bitmaps.iter().union())
            }))
    }
}

/// The bit-sliced range indexes, one file per column. They answer range
/// conditions only.
struct RangeSidecar<'a>(&'a ParquetSegment);

impl SegmentIndex for RangeSidecar<'_> {
    fn prune(&self, predicate: &Predicate<'_>) -> Result<Pruned> {
        let Predicate::Range(range) = predicate else {
            return Ok(Pruned::NoOpinion);
        };
        let Some((lower, lower_inclusive, upper, upper_inclusive)) = range_bounds(range) else {
            return Ok(Pruned::NoOpinion);
        };
        let Some(bitmap) = self.0.indexes.range(predicate.column()).ok().flatten() else {
            return Ok(Pruned::NoOpinion);
        };
        Ok(
            RangeIndexFilter::new(bitmap, lower, lower_inclusive, upper, upper_inclusive)
                .bitmap()
                .map_or(Pruned::NoOpinion, Pruned::rows),
        )
    }
}

/// `(lower, lower_inclusive, upper, upper_inclusive)` for the range index.
type IndexBounds = (Option<i64>, bool, Option<i64>, bool);

/// `None` when a bound is not an integer.
fn range_bounds(predicate: &RangePredicate) -> Option<IndexBounds> {
    let parse = |bound: &Option<String>| {
        bound
            .as_ref()
            .map_or(Some(None), |value| value.parse::<i64>().ok().map(Some))
    };
    Some((
        parse(&predicate.lower)?,
        predicate.lower_inclusive,
        parse(&predicate.upper)?,
        predicate.upper_inclusive,
    ))
}

// ─── Segment trait implementation ───────────────────────────────────────

impl ParquetSegment {
    pub(crate) fn catalog_segment_id(&self) -> Option<&str> {
        self.segment_dir.file_name()?.to_str()
    }

    /// The catalog identity this segment was built with, for seeding a table
    /// snapshot from an already-built provider. Index sidecar state is left
    /// empty: planners read it from the catalog.
    pub(crate) fn catalog_metadata(&self) -> Option<crate::catalog::SegmentMetadata> {
        Some(crate::catalog::SegmentMetadata {
            id: self.catalog_segment_id()?.to_owned(),
            row_count: self.catalog_row_count,
            size_bytes: self.parquet_size_bytes_cached,
            parquet_location: self.parquet_location.clone(),
            indexes: crate::index_state::SegmentIndexes::default(),
        })
    }

    /// Capture the validity generation this reader holds.
    ///
    /// The bitmaps are immutable `Arc`s already, so the snapshot shares them
    /// instead of copying bits; this method needs no lock.
    #[must_use]
    pub fn publication_snapshot(&self) -> Self {
        self.clone()
    }

    /// Bind a reader's captured validity generation to this segment.
    #[must_use]
    pub fn with_validity(mut self, validity: Option<Arc<RoaringBitmap>>) -> Self {
        self.valid_doc_ids = validity;
        self
    }

    /// The validity bitmap (the set of still-valid row positions), shared.
    /// `None` when the segment has no bitmap (append-only) — i.e. all rows are
    /// valid. Used by the native scan path to exclude upsert-invalidated rows
    /// (single-copy step 4.4).
    #[must_use]
    pub fn valid_doc_ids_snapshot(&self) -> Option<Arc<RoaringBitmap>> {
        self.valid_doc_ids.as_ref().map(Arc::clone)
    }

    /// Capture visibility once for a provider plan. Predicate indexes operate
    /// independently of validity, then intersect this authoritative snapshot.
    pub(crate) fn scan_visibility_snapshot(&self) -> (Self, Option<Arc<RoaringBitmap>>) {
        let validity = self.valid_doc_ids.as_ref().map(Arc::clone);
        let mut indexes = self.clone();
        indexes.valid_doc_ids = None;
        (indexes, validity)
    }

    /// The PHYSICAL row count of the segment's Parquet (the catalog count),
    /// independent of upsert validity. (`Segment::row_count` returns the *valid*
    /// count for upsert segments — the bitmap cardinality — so the native scan
    /// uses this to tell whether a validity bitmap excludes any physical rows.)
    #[must_use]
    pub const fn catalog_row_count(&self) -> usize {
        self.catalog_row_count
    }
}

impl ParquetSegment {
    // ─── Private index helpers (called by the filter builders) ─────────────

    /// Whether the column statistics known so far prove that no row matches.
    fn stats_prove_no_match(&self, request: &AggregationRequest) -> bool {
        matches!(
            segment_index::prune(&[&self.statistics()], request),
            Ok(None)
        )
    }

    /// Populate footer-derived column statistics for an S3-backed segment so the
    /// in-memory `stats_prove_no_match` pre-filter can prune it at plan time
    /// (FLA-124).
    ///
    /// No-op when the stats are already available — either the construction-time
    /// stats from a local `data.parquet` (`indexes.column_stats().is_some()`) or
    /// a prior population of `lazy_column_stats`. Only S3-backed segments (a
    /// `parquet_location` with an `object_store_config`) ever do work here.
    ///
    /// The footer comes from the shared footer cache
    /// ([`Self::segment_footer_metadata`]). The extracted statistics (including
    /// a legitimate `None`) are kept on the handle, so this runs once.
    pub(crate) async fn ensure_column_stats(&self, footers: &Arc<FileMetadataCache>) -> Result<()> {
        if self.indexes.column_stats().is_some() || self.lazy_column_stats.get().is_some() {
            return Ok(());
        }

        let s3 = match (
            self.parquet_location.as_str(),
            self.object_store_config.as_deref(),
        ) {
            (url, Some(cfg)) => (url, cfg),
            // Local segment without construction-time stats, or an S3 segment
            // missing its object-store config. Neither can derive stats from a
            // footer here; leave the pre-filter disabled rather than guessing.
            _ => return Ok(()),
        };

        let metadata = self.segment_footer_metadata(footers, s3.0, s3.1).await?;
        let stats = crate::segment_indexes::SegmentIndexes::column_stats_for_declared(
            &metadata,
            self.schema.as_ref(),
        );
        // Race-tolerant: an immutable segment yields identical stats, so if a
        // concurrent pre-pass set it first we keep theirs and drop ours.
        let bytes = stats.as_ref().map_or(0, column_stats_bytes);
        if self.lazy_column_stats.set(stats).is_ok() {
            self.count_held(bytes);
        }
        Ok(())
    }

    /// Load the bloom filters of the columns `request` names values for from the
    /// committed remote file, unless the statistics already rule the segment out.
    /// A filter the cache holds is not read again.
    pub(crate) async fn ensure_bloom(
        &mut self,
        footers: &Arc<FileMetadataCache>,
        request: &AggregationRequest,
    ) -> Result<()> {
        let (url, Some(cfg)) = (
            self.parquet_location.clone(),
            self.object_store_config.clone(),
        ) else {
            return Ok(());
        };
        if self.stats_prove_no_match(request) {
            return Ok(());
        }
        let columns: Vec<String> = value_columns(request)
            .filter(|column| self.schema.field_with_name(column).is_ok())
            .map(ToOwned::to_owned)
            .collect();
        for column in columns {
            if self.statement_blooms.contains_key(&column) {
                continue;
            }
            let bloom = if let Some(bloom) = self.remote_bloom(&column) {
                bloom
            } else {
                let metadata = self.segment_footer_metadata(footers, &url, &cfg).await?;
                let bloom = Arc::new(
                    crate::bloom_filter::BloomFilterSet::load_columns_from_object_store_bounded(
                        self.scan_store.as_ref(),
                        &cfg,
                        &url,
                        metadata,
                        std::slice::from_ref(&column),
                    )
                    .await?,
                );
                if let Some(cache) = self.indexes.bloom_cache() {
                    cache.insert_immutable(&self.remote_bloom_key(&column), &bloom);
                }
                bloom
            };
            self.statement_blooms.insert(column, bloom);
        }
        Ok(())
    }

    /// The remote bloom filter of `column` this handle can use without reading.
    fn remote_bloom(&self, column: &str) -> Option<Arc<crate::bloom_filter::BloomFilterSet>> {
        self.statement_blooms
            .get(column)
            .map(Arc::clone)
            .or_else(|| {
                self.indexes
                    .bloom_cache()?
                    .get_immutable(&self.remote_bloom_key(column))
            })
    }

    /// The bloom cache key of one column of this segment's committed object.
    fn remote_bloom_key(&self, column: &str) -> PathBuf {
        PathBuf::from(format!(
            "{}#{}#{column}",
            self.parquet_location, self.parquet_size_bytes_cached
        ))
    }

    fn can_use_star_tree(&self, request: &AggregationRequest) -> bool {
        if self.has_invalidated_rows() {
            return false;
        }

        let Some(config) = &self.star_tree_config else {
            return false;
        };

        if !self.has_star_tree_available() {
            return false;
        }

        crate::star_tree::serve::can_serve_star_tree(config, request)
    }

    /// The request this segment should serve through the star-tree, if any
    /// (FLA-106 per-segment vacuous-predicate elision).
    ///
    /// Returns the request as-is when it already qualifies for the
    /// star-tree, or a simplified copy with vacuously-true non-dimension
    /// range predicates removed when THAT qualifies. Returns `None` when the
    /// segment must answer the original request another way (scan).
    ///
    /// [`Self::answer`] routes through this method.
    ///
    /// Gate ordering (the FLA-96 bug class): segments with invalidated rows
    /// must never reach the star-tree — pre-aggregated values include dead
    /// rows. `can_use_star_tree` checks this itself, but the gate must also
    /// precede any simplified-request evaluation, so it is re-checked
    /// explicitly before elision work begins.
    fn star_tree_request<'a>(
        &self,
        request: &'a AggregationRequest,
    ) -> Option<std::borrow::Cow<'a, AggregationRequest>> {
        if self.can_use_star_tree(request) {
            return Some(std::borrow::Cow::Borrowed(request));
        }
        if self.has_invalidated_rows() {
            return None;
        }
        let simplified = self.elide_vacuous_range_predicates(request)?;
        if self.can_use_star_tree(&simplified) {
            Some(std::borrow::Cow::Owned(simplified))
        } else {
            None
        }
    }

    /// Build a simplified request with every non-dimension range predicate
    /// that this segment's column statistics PROVE vacuously true removed
    /// (e.g. `event_time >= T` on a segment whose minimum `event_time` is
    /// already `>= T` filters nothing — see
    /// [`crate::segment_indexes::stats_prove_all_match`]).
    ///
    /// Returns `None` — keep the raw request, status quo — unless EVERY
    /// non-dimension range predicate is proven vacuous and at least one was
    /// elided. Dimension-column range predicates are never touched: the
    /// star-tree serves them exactly via range traversal.
    fn elide_vacuous_range_predicates(
        &self,
        request: &AggregationRequest,
    ) -> Option<AggregationRequest> {
        if request.range_predicates.is_empty() {
            return None;
        }
        let config = self.star_tree_config.as_ref()?;
        if !self.has_star_tree_available() {
            return None;
        }
        let stats = self.indexes.column_stats()?;
        let dims: std::collections::HashSet<&str> = config
            .dimensions_split_order
            .iter()
            .map(String::as_str)
            .collect();

        let mut retained = Vec::with_capacity(request.range_predicates.len());
        let mut elided = 0_usize;
        for rp in &request.range_predicates {
            if dims.contains(rp.column.as_str()) {
                retained.push(rp.clone());
            } else if crate::segment_indexes::stats_prove_all_match(stats, rp) {
                elided += 1;
            } else {
                // A non-dimension range predicate this segment cannot prove
                // vacuous keeps the whole segment on the scan path — a
                // partially-simplified request could never use the star-tree.
                return None;
            }
        }
        if elided == 0 {
            return None;
        }
        Some(AggregationRequest {
            range_predicates: retained,
            ..request.clone()
        })
    }
}

impl ParquetSegment {
    fn footer_proves_no_match(&self, request: &AggregationRequest) -> bool {
        // Footer-derived metadata belongs to the immutable remote object even
        // when a reader has no sidecar directory, or the object was replaced.
        matches!(
            segment_index::prune(&[&self.statistics(), &BloomIndex::remote(self)], request),
            Ok(None)
        )
    }

    /// The column statistics known without reading anything: those read at
    /// construction from a local `data.parquet`, else those
    /// [`Self::ensure_column_stats`] derived from a remote footer (FLA-124).
    fn known_column_stats(&self) -> Option<&HashMap<String, ColumnStats>> {
        self.indexes
            .column_stats()
            .or_else(|| self.lazy_column_stats.get().and_then(Option::as_ref))
    }

    /// What the known column statistics say about the file, for `DataFusion` to
    /// order and skip files by, in the columns of `schema`. `None` when nothing
    /// is known without reading the file. `has_hidden_rows` says a validity
    /// bitmap hides rows of it: the bounds still cover those that remain, but
    /// the row count is no longer the file's.
    pub(crate) fn file_statistics(
        &self,
        schema: &Schema,
        has_hidden_rows: bool,
    ) -> Option<Arc<Statistics>> {
        let known = self.known_column_stats()?;
        let mut statistics = Statistics::new_unknown(schema);
        for (field, column) in schema
            .fields()
            .iter()
            .zip(&mut statistics.column_statistics)
        {
            if let Some(stats) = known.get(field.name()) {
                *column = stats.datafusion_statistics(field.data_type());
            }
        }
        // Zero is a segment whose manifest records no count.
        if !has_hidden_rows && self.catalog_row_count != 0 {
            statistics.num_rows = Precision::Exact(self.catalog_row_count);
        }
        Some(Arc::new(statistics))
    }

    fn statistics<'a>(&'a self) -> StatisticsIndex<impl Fn(&str) -> Option<&'a ColumnStats>> {
        let stats = self.known_column_stats();
        StatisticsIndex(move |column: &str| stats.and_then(|stats| stats.get(column)))
    }

    /// The bloom filters, when a column `request` names values for has one.
    /// Loading them for any other request is waste (FLA-119).
    fn bloom_for(&self, request: &AggregationRequest) -> Option<BloomIndex<'_>> {
        self.indexes
            .should_probe_bloom(value_columns(request))
            .then(|| BloomIndex::new(self))
    }

    /// The inverted index, when a column `request` names values for has one.
    fn inverted_for(&self, request: &AggregationRequest) -> Option<InvertedSidecar<'_>> {
        self.indexes
            .should_probe_inverted(value_columns(request))
            .then_some(InvertedSidecar(self))
    }

    /// Whether the bloom filters are known to cover a column `request` names
    /// values for. Having failed to rule those values out, they make a further
    /// lookup unlikely to narrow anything (FLA-129). With the covered columns
    /// unknown, nothing is skipped.
    fn bloom_was_available(&self, request: &AggregationRequest) -> bool {
        self.indexes.bloom_columns_are_known()
            && self.indexes.should_probe_bloom(value_columns(request))
    }

    /// Rows a raw scan may skip to. It can answer only some predicates: the
    /// scan applies the whole WHERE clause to whatever this leaves.
    fn scan_filter(&self, request: &AggregationRequest) -> Result<Option<Box<dyn IndexFilter>>> {
        if self.footer_proves_no_match(request) {
            return Ok(Some(Box::new(InvertedIndexFilter::new(
                RoaringBitmap::new(),
            ))));
        }

        let bloom = self.bloom_for(request);
        let bloom_was_available = self.bloom_was_available(request);
        let inverted = (!bloom_was_available)
            .then(|| self.inverted_for(request))
            .flatten();
        let range = RangeSidecar(self);
        let mut indexes: Vec<&dyn SegmentIndex> = Vec::with_capacity(3);
        indexes.extend(bloom.as_ref().map(|index| index as &dyn SegmentIndex));
        indexes.extend(inverted.as_ref().map(|index| index as &dyn SegmentIndex));
        indexes.push(&range);

        Ok(match segment_index::prune(&indexes, request)? {
            None => Some(Box::new(InvertedIndexFilter::new(RoaringBitmap::new()))),
            // No index listed any row: nothing to narrow the scan with.
            Some(pruning) => pruning.rows.map(|rows| self.compose_with_validity(rows)),
        })
    }

    /// The rows matching the whole WHERE clause, for a count that reads no
    /// data. `None`, so the segment is scanned, unless every predicate is
    /// answered exactly.
    ///
    /// # Errors
    /// An index it asks cannot be read.
    pub fn count_filter(
        &self,
        request: &AggregationRequest,
    ) -> Result<Option<Box<dyn IndexFilter>>> {
        if self.footer_proves_no_match(request) {
            return Ok(Some(Box::new(InvertedIndexFilter::new(
                RoaringBitmap::new(),
            ))));
        }
        if !request.exclusion_predicates.is_empty() {
            return Ok(None);
        }

        let bloom = self.bloom_for(request);
        let inverted = self.inverted_for(request);
        let range = RangeSidecar(self);
        let mut indexes: Vec<&dyn SegmentIndex> = Vec::with_capacity(3);
        indexes.extend(bloom.as_ref().map(|index| index as &dyn SegmentIndex));
        indexes.extend(inverted.as_ref().map(|index| index as &dyn SegmentIndex));
        indexes.push(&range);

        Ok(match segment_index::prune(&indexes, request)? {
            None => Some(Box::new(InvertedIndexFilter::new(RoaringBitmap::new()))),
            Some(SegmentPruning {
                rows: Some(rows),
                exact: true,
            }) => Some(self.compose_with_validity(rows)),
            Some(_) => None,
        })
    }

    /// The rows, and on an upsert table only those still valid.
    fn compose_with_validity(&self, rows: RoaringBitmap) -> Box<dyn IndexFilter> {
        let matching: Box<dyn IndexFilter> = Box::new(InvertedIndexFilter::new(rows));
        match self.valid_doc_ids {
            Some(ref valid_bitmap) => Box::new(AndFilter::new(vec![
                matching,
                Box::new(ValidDocIdsFilter::new((**valid_bitmap).clone())),
            ])),
            None => matching,
        }
    }

    /// How this segment answers `request`. Reads the index files it needs to
    /// prune or count, so it is not for an async thread. A star-tree is loaded
    /// only when the query reads it.
    pub(crate) fn answer(&self, request: &Arc<AggregationRequest>) -> Result<SegmentAnswer> {
        if self.can_prune_snapshot(request)? {
            return Ok(SegmentAnswer::Pruned);
        }
        if let Some(st_request) = self.star_tree_request(request)
            && self.indexes.star_tree_file_is_present()
        {
            return Ok(SegmentAnswer::StarTree(match st_request {
                std::borrow::Cow::Borrowed(_) => Arc::clone(request),
                std::borrow::Cow::Owned(simplified) => Arc::new(simplified),
            }));
        }
        if crate::segment_query::is_filtered_count_star(request)
            && let Some(filter) = self.count_filter(request)?
            && filter.can_optimize_count()
            && let Some(rows) = filter.count()
        {
            return Ok(SegmentAnswer::Count(rows));
        }
        Ok(SegmentAnswer::Scan)
    }

    /// Whether the data file is in object storage.
    pub(crate) fn is_remote(&self) -> bool {
        self.parquet_location.starts_with("s3://")
    }

    fn can_prune_snapshot(&self, request: &AggregationRequest) -> Result<bool> {
        // 1. Stats pruning — O(1) check against per-column min/max. ALWAYS
        //    runs: it is in-memory, free, and orthogonal to the star-tree
        //    (a value outside this segment's min/max is absent regardless of
        //    how the request is served).
        if self.footer_proves_no_match(request) {
            return Ok(true);
        }

        // FLA-119 Fix C: when this segment can serve the request via its
        // star-tree, the star-tree itself serves AND prunes the equality
        // predicate during execution (its descent over the split dimensions
        // yields an empty result for an absent value), so loading the
        // multi-MB inverted/bloom index here to prune-probe yields NO
        // additional pruning — it is pure plan-time cost (the symptom this
        // ticket fixes: an equality on an inverted-indexed split dimension
        // loading every segment's inverted sidecar during planning). Skip both
        // the bloom (step 2) and inverted (step 3) prune-probes in that case.
        //
        // Correctness-neutral: pruning is purely a plan-time optimization. An
        // absent split-dimension value descends to an empty star-tree result
        // whether or not we prune here, so no segment is wrongly included or
        // excluded and results are byte-identical. `can_use_star_tree` already
        // verifies (via `all_predicates_covered`) that every equality-predicate
        // column is a split dimension, so the star-tree genuinely covers the
        // equality. The stats prune above is intentionally NOT gated by this.
        //
        // This uses `can_use_star_tree(request)` directly, NOT the broader
        // `star_tree_request` (which can additionally make a segment servable by
        // eliding vacuously-true range predicates). That is deliberate and
        // conservative: an elision-only-servable request is treated as
        // non-servable here, so it may still load the index to prune-probe. The
        // gate can therefore never SUPPRESS legitimate pruning — at worst it
        // leaves a small optimization gap for the rarer elision case.
        let star_tree_servable = self.can_use_star_tree(request);
        if star_tree_servable {
            return Ok(false);
        }

        let bloom = self.bloom_for(request);
        // FLA-129: the inverted index is asked only when bloom filters could
        // not be. It is read for emptiness alone, without the validity bitmap,
        // which costs less than `scan_filter` and prunes a little less.
        let inverted = (!self.bloom_was_available(request))
            .then(|| self.inverted_for(request))
            .flatten();
        let mut indexes: Vec<&dyn SegmentIndex> = Vec::with_capacity(2);
        indexes.extend(bloom.as_ref().map(|index| index as &dyn SegmentIndex));
        indexes.extend(inverted.as_ref().map(|index| index as &dyn SegmentIndex));
        Ok(segment_index::prune(&indexes, request)?.is_none())
    }
}

// ─── Tests ──────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use datafusion::arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::DataType;
    use tempfile::TempDir;

    use super::*;
    use crate::catalog::SegmentMetadata;
    use crate::segment_query::EqualityPredicate;
    use crate::segment_query::ExclusionPredicate;
    use crate::segment_query::{AggFunction, AggregateExpr, RangePredicate};
    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

    // ─── Test helpers ───────────────────────────────────────────────────

    fn test_star_tree_config() -> StarTreeConfig {
        StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "population".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 1,
        }
    }

    fn write_test_csv(dir: &std::path::Path) -> PathBuf {
        let csv_path = dir.join("cities.csv");
        std::fs::write(
            &csv_path,
            "city,country,population\n\
             NYC,US,8000000\n\
             LA,US,4000000\n\
             Chicago,US,2700000\n\
             Berlin,DE,3700000\n\
             Munich,DE,1500000\n\
             Tokyo,JP,14000000\n",
        )
        .expect("write CSV");
        csv_path
    }

    /// Set up a segment with a Parquet file and optionally a star-tree index.
    /// Returns (segment_dir, schema).
    async fn setup_segment(
        with_star_tree: bool,
    ) -> (
        TempDir,
        PathBuf,
        SchemaRef,
        Option<StarTreeConfig>,
        SegmentMetadata,
    ) {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = write_test_csv(&csv_dir);

        let config = with_star_tree.then(test_star_tree_config);
        let (schema, seg_meta) = crate::test_utils::seal_csv_segment(
            &data_dir,
            "cities",
            &csv_path,
            crate::ingestion::flush::SealIndexConfig {
                star_tree: config.as_ref(),
                ..Default::default()
            },
            Default::default(),
        )
        .await;

        let segment_dir = crate::test_utils::segment_dir(&data_dir, "cities", &seg_meta);
        (tmp, segment_dir, schema, config, seg_meta)
    }

    // ─── star-tree serviceability tests ────────────────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_request_returns_true_when_index_exists_and_covers_request() {
        let (_tmp, segment_dir, schema, config, meta) = setup_segment(true).await;
        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            config,
            None,
            0,
            &meta,
        );

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        assert!(
            segment.star_tree_request(&request).is_some(),
            "should return true when index exists and covers the request"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_request_returns_false_without_config() {
        let (_tmp, segment_dir, schema, _config, meta) = setup_segment(true).await;
        // Create segment without star-tree config.
        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            None,
            None,
            0,
            &meta,
        );

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        assert!(
            segment.star_tree_request(&request).is_none(),
            "should return false when no star-tree config"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_request_returns_false_without_index_file() {
        let (_tmp, segment_dir, schema, _config, meta) = setup_segment(false).await;
        // Has config but no actual index file.
        let config = Some(test_star_tree_config());
        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            config,
            None,
            0,
            &meta,
        );

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        assert!(
            segment.star_tree_request(&request).is_none(),
            "should return false when index file does not exist"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_request_returns_false_for_uncovered_agg() {
        let (_tmp, segment_dir, schema, config, meta) = setup_segment(true).await;
        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            config,
            None,
            0,
            &meta,
        );

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Max, // Not in our config.
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        assert!(
            segment.star_tree_request(&request).is_none(),
            "should return false when aggregate function is not covered"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_request_returns_false_for_uncovered_group_by() {
        let (_tmp, segment_dir, schema, config, meta) = setup_segment(true).await;
        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            config,
            None,
            0,
            &meta,
        );

        let request = AggregationRequest {
            group_by: vec!["population".to_owned()], // Not a dimension.
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        assert!(
            segment.star_tree_request(&request).is_none(),
            "should return false when group-by column is not a dimension"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_request_returns_false_for_uncovered_predicate() {
        let (_tmp, segment_dir, schema, config, meta) = setup_segment(true).await;
        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            config,
            None,
            0,
            &meta,
        );

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![EqualityPredicate {
                column: "population".to_owned(), // Not a dimension.
                value: "8000000".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        assert!(
            segment.star_tree_request(&request).is_none(),
            "should return false when predicate column is not a dimension"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_request_returns_true_for_dimension_range_predicate() {
        let (_tmp, segment_dir, schema, config, meta) = setup_segment(true).await;
        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            config,
            None,
            0,
            &meta,
        );

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![RangePredicate {
                column: "country".to_owned(),
                lower: Some("DE".to_owned()),
                lower_inclusive: true,
                upper: None,
                upper_inclusive: false,
            }],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        assert!(
            segment.star_tree_request(&request).is_some(),
            "range predicate on dimension column should allow star-tree"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_request_returns_false_for_non_dimension_range_predicate() {
        let (_tmp, segment_dir, schema, config, meta) = setup_segment(true).await;
        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            config,
            None,
            0,
            &meta,
        );

        // population spans [1,500,000, 14,000,000]; a lower bound of
        // 2,000,000 BINDS (it excludes Munich), so FLA-106 elision must not
        // apply and the segment must take the scan path.
        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![RangePredicate {
                column: "population".to_owned(),
                lower: Some("2000000".to_owned()),
                lower_inclusive: true,
                upper: None,
                upper_inclusive: false,
            }],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        assert!(
            segment.star_tree_request(&request).is_none(),
            "binding range predicate on non-dimension column must not use star-tree"
        );
    }

    // ─── FLA-106: vacuous-predicate elision tests ──────────────────────

    /// Request with a non-dimension range predicate that is vacuously true
    /// for the test segment (population spans [1.5M, 14M]; bound `>= 1M`
    /// filters nothing).
    fn vacuous_range_request() -> AggregationRequest {
        AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![RangePredicate {
                column: "population".to_owned(),
                lower: Some("1000000".to_owned()),
                lower_inclusive: true,
                upper: None,
                upper_inclusive: false,
            }],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_request_elides_vacuous_non_dimension_range_predicate() {
        let (_tmp, segment_dir, schema, config, meta) = setup_segment(true).await;
        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            config,
            None,
            0,
            &meta,
        );

        assert!(
            segment
                .star_tree_request(&vacuous_range_request())
                .is_some(),
            "a range predicate proven vacuous by column stats must be elided, \
             making the segment star-tree eligible (FLA-106)"
        );
    }

    // ─── Exclusion predicate tests ─────────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_request_returns_true_for_dimension_exclusion_predicate() {
        let (_tmp, segment_dir, schema, config, meta) = setup_segment(true).await;
        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            config,
            None,
            0,
            &meta,
        );

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![ExclusionPredicate {
                column: "country".to_owned(),
                values: vec!["DE".to_owned()],
            }],
            in_predicates: vec![],
        };

        assert!(
            segment.star_tree_request(&request).is_some(),
            "exclusion predicate on dimension column should allow star-tree"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_request_returns_false_for_non_dimension_exclusion_predicate() {
        let (_tmp, segment_dir, schema, config, meta) = setup_segment(true).await;
        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            config,
            None,
            0,
            &meta,
        );

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![ExclusionPredicate {
                column: "population".to_owned(),
                values: vec!["8000000".to_owned()],
            }],
            in_predicates: vec![],
        };

        assert!(
            segment.star_tree_request(&request).is_none(),
            "exclusion predicate on non-dimension column must not use star-tree"
        );
    }

    // ─── Star-tree query path tests ─────────────────────────────────────

    // ─── Parquet scan fallback tests ────────────────────────────────────

    // ─── FLA-112 Gap #1: S3 no-bitmap scan footer caching ───────────────

    // ─── Both paths return same values ──────────────────────────────────

    // ─── Total aggregation (no group-by) same results ───────────────────

    // ─── Validity bitmap tests ─────────────────────────────────────────

    #[test]
    fn reader_publication_snapshot_retains_old_validity_generation() {
        let segment = ParquetSegment::new(
            PathBuf::from("/tmp/fake"),
            PathBuf::from("/tmp/fake")
                .join("data.parquet")
                .to_string_lossy()
                .into_owned(),
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            None,
            Some((0..10).collect()),
            10,
        );
        let old = segment.publication_snapshot();
        // The writer publishes a new generation for the segment; the reader's
        // snapshot keeps the bitmap it captured.
        let segment = segment.with_validity(Some(Arc::new((0..9).collect())));
        assert_eq!(old.valid_doc_ids_snapshot().unwrap().len(), 10);
        assert_eq!(segment.valid_doc_ids_snapshot().unwrap().len(), 9);
        assert!(!old.has_invalidated_rows());
        assert!(segment.has_invalidated_rows());
        // A second snapshot shares the same immutable bitmap rather than
        // replacing it with the writer's newer generation.
        let nested = old.publication_snapshot();
        assert_eq!(nested.valid_doc_ids_snapshot().unwrap().len(), 10);
        assert!(Arc::ptr_eq(
            &old.valid_doc_ids_snapshot().unwrap(),
            &nested.valid_doc_ids_snapshot().unwrap()
        ));
    }

    #[test]
    fn has_invalidated_rows_returns_false_for_append_only() {
        let segment = ParquetSegment::new(
            PathBuf::from("/tmp/fake"),
            PathBuf::from("/tmp/fake")
                .join("data.parquet")
                .to_string_lossy()
                .into_owned(),
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            None,
            None,
            0,
        );
        assert!(
            !segment.has_invalidated_rows(),
            "append-only segment should not report invalidated rows"
        );
    }

    #[test]
    fn has_invalidated_rows_returns_false_for_full_bitmap() {
        let mut bitmap = RoaringBitmap::new();
        for i in 0..10 {
            bitmap.insert(i);
        }

        let segment = ParquetSegment::new(
            PathBuf::from("/tmp/fake"),
            PathBuf::from("/tmp/fake")
                .join("data.parquet")
                .to_string_lossy()
                .into_owned(),
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            None,
            Some(bitmap),
            0,
        );
        assert!(
            !segment.has_invalidated_rows(),
            "segment with all rows valid should not report invalidated rows"
        );
    }

    #[test]
    fn has_invalidated_rows_returns_true_when_row_removed() {
        let mut bitmap = RoaringBitmap::new();
        for i in 0..10 {
            bitmap.insert(i);
        }
        bitmap.remove(5);

        let segment = ParquetSegment::new(
            PathBuf::from("/tmp/fake"),
            PathBuf::from("/tmp/fake")
                .join("data.parquet")
                .to_string_lossy()
                .into_owned(),
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            None,
            Some(bitmap),
            0,
        );
        assert!(
            segment.has_invalidated_rows(),
            "segment with removed row should report invalidated rows"
        );
    }

    #[test]
    fn final_row_invalidation_uses_physical_row_count() {
        let segment = ParquetSegment::new(
            PathBuf::from("/tmp/fake"),
            PathBuf::from("/tmp/fake")
                .join("data.parquet")
                .to_string_lossy()
                .into_owned(),
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            None,
            Some((0..9).collect()),
            10,
        );
        assert!(segment.has_invalidated_rows());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_request_returns_false_when_bitmap_has_invalidated_rows() {
        let (_tmp, segment_dir, schema, config, meta) = setup_segment(true).await;

        // Create a bitmap with all 6 rows valid, then invalidate one.
        let mut bitmap = RoaringBitmap::new();
        for i in 0..6 {
            bitmap.insert(i);
        }
        bitmap.remove(2); // Invalidate row 2 (Chicago).

        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            config,
            Some(bitmap),
            0,
            &meta,
        );

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        assert!(
            segment.star_tree_request(&request).is_none(),
            "the star-tree must not answer when bitmap has invalidated rows, \
             because star-tree pre-aggregations include the deleted rows"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_request_returns_true_when_bitmap_is_full() {
        let (_tmp, segment_dir, schema, config, meta) = setup_segment(true).await;

        // All 6 rows valid — no invalidations.
        let mut bitmap = RoaringBitmap::new();
        for i in 0..6 {
            bitmap.insert(i);
        }

        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            config,
            Some(bitmap),
            0,
            &meta,
        );

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        assert!(
            segment.star_tree_request(&request).is_some(),
            "the star-tree should answer when bitmap has no invalidated rows"
        );
    }

    // ─── Lazy-loaded (index cache) tests ──────────────────────────────

    // ─── Query-path assertion: star-tree vs scan via cache eviction ────

    // ─── stats_prune tests ────────────────────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stats_prune_equality_outside_range() {
        let (_tmp, segment_dir, schema, _config, meta) = setup_segment(false).await;
        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            None,
            None,
            6,
            &meta,
        );

        // population range: [1500000, 14000000], query for 99999999 → outside range → prune
        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![EqualityPredicate {
                column: "population".to_owned(),
                value: "99999999".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        assert!(
            segment.stats_prove_no_match(&request),
            "equality predicate outside [min, max] range should prune"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stats_prune_equality_inside_range() {
        let (_tmp, segment_dir, schema, _config, meta) = setup_segment(false).await;
        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            None,
            None,
            6,
            &meta,
        );

        // population range: [1500000, 14000000], query for 8000000 → inside range → don't prune
        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![EqualityPredicate {
                column: "population".to_owned(),
                value: "8000000".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        assert!(
            !segment.stats_prove_no_match(&request),
            "equality predicate inside [min, max] range should NOT prune"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stats_prune_range_no_overlap() {
        let (_tmp, segment_dir, schema, _config, meta) = setup_segment(false).await;
        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            None,
            None,
            6,
            &meta,
        );

        // country range: [DE, US] (as bytes), query for >= "ZZ" → no overlap → prune
        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![RangePredicate {
                column: "country".to_owned(),
                lower: Some("ZZ".to_owned()),
                lower_inclusive: true,
                upper: None,
                upper_inclusive: false,
            }],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        assert!(
            segment.stats_prove_no_match(&request),
            "range predicate with no overlap should prune"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stats_prune_range_has_overlap() {
        let (_tmp, segment_dir, schema, _config, meta) = setup_segment(false).await;
        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            None,
            None,
            6,
            &meta,
        );

        // country range: [DE, US] (as bytes), query for >= "D" → overlaps → don't prune
        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![RangePredicate {
                column: "country".to_owned(),
                lower: Some("D".to_owned()),
                lower_inclusive: true,
                upper: None,
                upper_inclusive: false,
            }],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        assert!(
            !segment.stats_prove_no_match(&request),
            "range predicate with overlap should NOT prune"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stats_prune_no_stats_returns_false() {
        // Construct a segment pointing at a nonexistent directory so no stats are loaded.
        let segment = ParquetSegment::new(
            PathBuf::from("/tmp/nonexistent-segment-dir"),
            PathBuf::from("/tmp/nonexistent-segment-dir")
                .join("data.parquet")
                .to_string_lossy()
                .into_owned(),
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            None,
            None,
            0,
        );

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![EqualityPredicate {
                column: "population".to_owned(),
                value: "99999999".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };

        assert!(
            !segment.stats_prove_no_match(&request),
            "segment without stats should never prune"
        );
    }

    // ─── stats_prune timestamp tests (FLA-91) ────────────────────────────
    //
    // Range predicates on Timestamp columns arrive as epoch-MILLISECOND
    // strings (the predicate extractor normalizes all Timestamp scalar
    // units to millis). Parquet stores Timestamp stats as raw Int64 in the
    // column's own unit, so stats must be normalized to millis at load time
    // or the comparison is meaningless for non-millisecond columns.

    /// Write a single-segment Parquet file with a timestamp column of the
    /// given unit and a `duration_ms` Int64 column. Constructed exactly like
    /// `LiveTable::refresh_from_catalog` builds segments
    /// (`ParquetSegment::new(dir.clone(), dir.join("data.parquet").to_string_lossy().into_owned(), schema, None, None, n)`).
    fn write_timestamp_segment(
        unit: datafusion::arrow::datatypes::TimeUnit,
        times: &[i64],
    ) -> (TempDir, PathBuf, SchemaRef) {
        use datafusion::arrow::array::ArrayRef;
        use datafusion::arrow::datatypes::{Field, Schema, TimeUnit};

        let tmp = TempDir::new().expect("create temp dir");
        let segment_dir = tmp.path().join("segment");
        std::fs::create_dir_all(&segment_dir).expect("create segment dir");

        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("event_time", DataType::Timestamp(unit, None), false),
            Field::new("duration_ms", DataType::Int64, false),
        ]));

        let time_array: ArrayRef = match unit {
            TimeUnit::Millisecond => Arc::new(
                datafusion::arrow::array::TimestampMillisecondArray::from(times.to_vec()),
            ),
            TimeUnit::Microsecond => Arc::new(
                datafusion::arrow::array::TimestampMicrosecondArray::from(times.to_vec()),
            ),
            TimeUnit::Nanosecond => Arc::new(
                datafusion::arrow::array::TimestampNanosecondArray::from(times.to_vec()),
            ),
            TimeUnit::Second => Arc::new(datafusion::arrow::array::TimestampSecondArray::from(
                times.to_vec(),
            )),
        };
        let durations: ArrayRef = Arc::new(Int64Array::from(vec![1i64; times.len()]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![time_array, durations])
            .expect("create timestamp batch");

        let file =
            std::fs::File::create(segment_dir.join("data.parquet")).expect("create parquet file");
        let mut writer =
            datafusion::parquet::arrow::ArrowWriter::try_new(file, Arc::clone(&schema), None)
                .expect("create ArrowWriter");
        writer.write(&batch).expect("write batch");
        writer.close().expect("close writer");

        (tmp, segment_dir, schema)
    }

    fn time_range_request(
        lower: Option<&str>,
        lower_inclusive: bool,
        upper: Option<&str>,
        upper_inclusive: bool,
    ) -> AggregationRequest {
        AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "duration_ms".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![RangePredicate {
                column: "event_time".to_owned(),
                lower: lower.map(str::to_owned),
                lower_inclusive,
                upper: upper.map(str::to_owned),
                upper_inclusive,
            }],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stats_prune_timestamp_millis_lower_bound_above_max() {
        // Production case (events.event_time is Timestamp(Millisecond)):
        // a millis predicate above max must prune. Documents FLA-91
        // candidate cause 2 NOT reproducing for millisecond columns —
        // this passes against pre-fix code.
        let (_tmp, segment_dir, schema) = write_timestamp_segment(
            datafusion::arrow::datatypes::TimeUnit::Millisecond,
            &[1_000_000, 2_000_000],
        );
        // Same construction as refresh_from_catalog (cause 1).
        let segment = ParquetSegment::new(
            segment_dir.clone(),
            segment_dir
                .join("data.parquet")
                .to_string_lossy()
                .into_owned(),
            schema,
            None,
            None,
            2,
        );

        let request = time_range_request(Some("2000001"), true, None, false);
        assert!(
            segment.stats_prove_no_match(&request),
            "millis lower bound above max(event_time) must prune"
        );

        let overlapping = time_range_request(Some("1500000"), true, None, false);
        assert!(
            !segment.stats_prove_no_match(&overlapping),
            "millis lower bound inside the range must NOT prune"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stats_prune_timestamp_micros_lower_bound_normalized_to_millis() {
        // Data at 1_000_000ms..2_000_000ms stored in MICROSECONDS.
        // The predicate arrives in millis; stats must be normalized to
        // millis so the comparison is in one unit.
        let (_tmp, segment_dir, schema) = write_timestamp_segment(
            datafusion::arrow::datatypes::TimeUnit::Microsecond,
            &[1_000_000_000, 2_000_000_000],
        );
        let segment = ParquetSegment::new(
            segment_dir.clone(),
            segment_dir
                .join("data.parquet")
                .to_string_lossy()
                .into_owned(),
            schema,
            None,
            None,
            2,
        );

        let request = time_range_request(Some("2000001"), true, None, false);
        assert!(
            segment.stats_prove_no_match(&request),
            "millis lower bound above max must prune a microsecond column \
             (raw micros stats would dwarf the millis predicate and never prune)"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stats_prune_timestamp_micros_upper_bound_within_range_not_pruned() {
        // CORRECTNESS: an upper bound INSIDE the data range must never
        // prune. Without unit normalization the millis predicate
        // (1_500_000) compares below the raw micros min (1_000_000_000)
        // and wrongly proves "no match" — silently dropping live rows.
        let (_tmp, segment_dir, schema) = write_timestamp_segment(
            datafusion::arrow::datatypes::TimeUnit::Microsecond,
            &[1_000_000_000, 2_000_000_000],
        );
        let segment = ParquetSegment::new(
            segment_dir.clone(),
            segment_dir
                .join("data.parquet")
                .to_string_lossy()
                .into_owned(),
            schema,
            None,
            None,
            2,
        );

        let request = time_range_request(None, false, Some("1500000"), true);
        assert!(
            !segment.stats_prove_no_match(&request),
            "millis upper bound inside the data range must NOT prune a \
             microsecond column"
        );
    }

    // ─── can_prune tests (FLA-95) ────────────────────────────────────────

    /// Set up a segment with inverted index and bloom filter on the
    /// `country` column (string). Uses the standard cities test CSV:
    /// NYC/US, LA/US, Chicago/US, Berlin/DE, Munich/DE, Tokyo/JP.
    async fn setup_segment_with_indexes() -> (TempDir, PathBuf, SchemaRef, SegmentMetadata) {
        use crate::catalog::BloomFilterColumnConfig;

        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = write_test_csv(&csv_dir);
        let inv_cols = vec!["country".to_owned()];
        let bloom_cols = vec![BloomFilterColumnConfig {
            column: "country".to_owned(),
            fpp: 0.01,
            ndv: Some(10),
        }];

        let (schema, seg_meta) = crate::test_utils::seal_csv_segment(
            &data_dir,
            "cities",
            &csv_path,
            crate::ingestion::flush::SealIndexConfig {
                inverted_index_columns: Some(&inv_cols),
                ..Default::default()
            },
            crate::iceberg_sink::SegmentWriteConfig {
                bloom_filter_columns: Some(&bloom_cols),
                ..Default::default()
            },
        )
        .await;

        let segment_dir = crate::test_utils::segment_dir(&data_dir, "cities", &seg_meta);
        (tmp, segment_dir, schema, seg_meta)
    }

    fn count_star_request_with_eq(column: &str, value: &str) -> AggregationRequest {
        AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![EqualityPredicate {
                column: column.to_owned(),
                value: value.to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_prune_stats_out_of_range() {
        let (_tmp, segment_dir, schema, _config, meta) = setup_segment(false).await;
        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            None,
            None,
            6,
            &meta,
        );

        // population range: [1500000, 14000000], query for 99999999 → outside range
        let request = count_star_request_with_eq("population", "99999999");
        assert!(
            segment.can_prune(&request),
            "stats outside range should prune"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_prune_bloom_proves_absent() {
        let (_tmp, segment_dir, schema, meta) = setup_segment_with_indexes().await;
        // Only the bloom filter on `country` is consulted: no inverted index is
        // declared, so it cannot be what rejects the value.
        let no_inverted: Arc<[String]> = Arc::from(Vec::<String>::new());
        let bloom_columns: Arc<[String]> = Arc::from(vec!["country".to_owned()]);
        let (segment, _inverted_cache, bloom_cache) = indexed_segment_with_shared_caches(
            segment_dir,
            schema,
            &meta,
            Some(no_inverted),
            Some(bloom_columns),
        );

        // "FR" lies inside the column's [DE, US] range, so min/max statistics
        // cannot prune it; only the bloom filter can prove it absent.
        let request = count_star_request_with_eq("country", "FR");
        assert!(
            segment.can_prune(&request),
            "bloom filter proving absence should prune"
        );
        assert!(
            bloom_cache.miss_count() > 0,
            "the bloom filter must have been loaded to prune"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_prune_value_absent_from_segment() {
        let (_tmp, segment_dir, schema, meta) = setup_segment_with_indexes().await;
        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            None,
            None,
            6,
            &meta,
        );

        // "FR" passes stats (it's within the [DE, US] range) and may
        // pass bloom (false positives are possible), but the inverted
        // index will return an empty bitmap because no rows have "FR".
        // We test the invariant: if we get this far, the inverted
        // index empty check should prune.
        //
        // If bloom happens to catch it first, that's also a valid prune
        // — both paths return true. The test still proves can_prune
        // returns true for an absent value within the stats range.
        let request = count_star_request_with_eq("country", "FR");
        assert!(
            segment.can_prune(&request),
            "value absent from inverted index should prune"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_prune_matching_rows_returns_false() {
        let (_tmp, segment_dir, schema, meta) = setup_segment_with_indexes().await;
        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            None,
            None,
            6,
            &meta,
        );

        // "US" is present in the segment — should NOT prune.
        let request = count_star_request_with_eq("country", "US");
        assert!(
            !segment.can_prune(&request),
            "segment with matching rows should NOT prune"
        );
    }

    /// Build a segment over the indexed `setup_segment_with_indexes` directory
    /// using shared inverted/bloom caches (so the test can inspect their
    /// `miss_count`) and a given pair of catalog-sourced indexed-column sets.
    ///
    /// Returns the segment plus the two shared caches.
    fn indexed_segment_with_shared_caches(
        segment_dir: PathBuf,
        schema: SchemaRef,
        meta: &SegmentMetadata,
        inverted_columns: Option<Arc<[String]>>,
        bloom_columns: Option<Arc<[String]>>,
    ) -> (
        ParquetSegment,
        Arc<InvertedIndexCache>,
        Arc<BloomFilterCache>,
    ) {
        let inverted_cache = Arc::new(InvertedIndexCache::new(64 * 1024 * 1024));
        let bloom_cache = Arc::new(BloomFilterCache::new(64 * 1024 * 1024));
        let segment = ParquetSegment::with_index_cache_and_location(
            segment_dir,
            schema,
            None,
            None,
            6,
            Arc::new(StarTreeIndexCache::new(0)),
            Some(Arc::clone(&inverted_cache)),
            Some(Arc::clone(&bloom_cache)),
            None,
            meta.parquet_location.clone(),
            meta.size_bytes,
        )
        .with_index_catalog(
            Arc::new(crate::index_catalog::ManifestIndexCatalog::empty()),
            "",
            meta.indexes.clone(),
            None,
        )
        .with_index_columns(inverted_columns, bloom_columns);
        (segment, inverted_cache, bloom_cache)
    }

    /// FLA-119: an equality predicate on a column that has NO inverted index
    /// must NOT trigger a load of the (potentially multi-MB) inverted index
    /// file. The indexed column is `country`; `city` is NOT inverted.
    ///
    /// Before the fix, `can_prune` loaded the inverted index unconditionally
    /// to look up `city`, finding nothing — pure waste and a guaranteed cache
    /// miss on every call. After the fix, the column-membership gate skips the
    /// load entirely, so the cache miss count stays at zero.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_prune_does_not_load_inverted_for_non_indexed_column() {
        let (_tmp, segment_dir, schema, meta) = setup_segment_with_indexes().await;
        // Catalog says only `country` is inverted/bloom-indexed.
        let inverted_columns: Arc<[String]> = Arc::from(vec!["country".to_owned()]);
        let bloom_columns: Arc<[String]> = Arc::from(vec!["country".to_owned()]);
        let (segment, inverted_cache, _bloom_cache) = indexed_segment_with_shared_caches(
            segment_dir,
            schema,
            &meta,
            Some(inverted_columns),
            Some(bloom_columns),
        );

        // Equality predicate on `city`, which has no inverted index. `LA` is
        // within the column's stats range, so stats pruning does not short the
        // path — the inverted gate is what must prevent the load.
        let request = count_star_request_with_eq("city", "LA");
        let _ = segment.can_prune(&request);

        assert_eq!(
            inverted_cache.miss_count(),
            0,
            "can_prune must NOT load the inverted index for a non-indexed \
             predicate column (FLA-119): probing it can never prune"
        );
    }

    /// FLA-119: the bloom analogue of the inverted gate test. An equality
    /// predicate on the non-bloom column `city` must not load the bloom set.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_prune_does_not_load_bloom_for_non_indexed_column() {
        let (_tmp, segment_dir, schema, meta) = setup_segment_with_indexes().await;
        let inverted_columns: Arc<[String]> = Arc::from(vec!["country".to_owned()]);
        let bloom_columns: Arc<[String]> = Arc::from(vec!["country".to_owned()]);
        let (segment, _inverted_cache, bloom_cache) = indexed_segment_with_shared_caches(
            segment_dir,
            schema,
            &meta,
            Some(inverted_columns),
            Some(bloom_columns),
        );

        let request = count_star_request_with_eq("city", "LA");
        let _ = segment.can_prune(&request);

        assert_eq!(
            bloom_cache.miss_count(),
            0,
            "can_prune must NOT load the bloom filters for a non-bloom \
             predicate column (FLA-119)"
        );
    }

    /// No-regression for FLA-119: an equality predicate on the genuinely
    /// inverted column `country` must STILL load + probe the inverted index,
    /// and an absent indexed value must STILL prune. The column-membership
    /// gate must not suppress the load for covered columns.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_prune_still_probes_inverted_for_indexed_column() {
        let (_tmp, segment_dir, schema, meta) = setup_segment_with_indexes().await;
        // Gate bloom OFF (empty bloom set) so the inverted index is the stage
        // that must do the pruning — otherwise bloom proves `FR` absent first
        // and the inverted index is never consulted.
        let inverted_columns: Arc<[String]> = Arc::from(vec!["country".to_owned()]);
        let bloom_columns: Arc<[String]> = Arc::from(Vec::<String>::new());
        let (segment, inverted_cache, bloom_cache) = indexed_segment_with_shared_caches(
            segment_dir,
            schema,
            &meta,
            Some(inverted_columns),
            Some(bloom_columns),
        );

        // `FR` is within the [DE, US] stats range; with bloom gated off it
        // reaches the inverted index, which has no rows for it — so the segment
        // must prune. This proves the indexed inverted path still works.
        let request = count_star_request_with_eq("country", "FR");
        assert!(
            segment.can_prune(&request),
            "absent INDEXED value must still prune via the inverted index"
        );
        assert_eq!(
            bloom_cache.miss_count(),
            0,
            "bloom was gated off in this test, so it must not have been loaded"
        );
        assert!(
            inverted_cache.miss_count() >= 1,
            "the inverted index MUST be loaded for an indexed predicate column \
             — the gate only skips NON-indexed columns (FLA-119)"
        );
    }

    /// FLA-119 safety: when the indexed-column sets are unknown (`None` — a
    /// construction site that did not supply them), `can_prune` preserves the
    /// pre-FLA-119 behavior and still probes the inverted index. This proves
    /// the gate degrades to "always probe", never to "never probe".
    ///
    /// `city` is NOT bloom-indexed, so the bloom stage cannot short-circuit;
    /// the `None` inverted gate must therefore fall through to a real load.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_prune_probes_inverted_when_columns_unknown() {
        let (_tmp, segment_dir, schema, meta) = setup_segment_with_indexes().await;
        let (segment, inverted_cache, _bloom_cache) =
            indexed_segment_with_shared_caches(segment_dir, schema, &meta, None, None);

        // `city = 'LA'` is present, so the segment does NOT prune — but with an
        // unknown inverted-column set the gate must still LOAD the inverted
        // index to find that out (the pre-FLA-119 always-probe behavior).
        let request = count_star_request_with_eq("city", "LA");
        let _ = segment.can_prune(&request);
        assert!(
            inverted_cache.miss_count() >= 1,
            "unknown column sets must fall back to probing (pre-FLA-119 behavior)"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_prune_upsert_all_dead_rows_returns_false() {
        // Create an upsert segment where all rows matching "US" are
        // invalidated. can_prune should still return false because it
        // intentionally does NOT check the validity bitmap.
        let (_tmp, segment_dir, schema, meta) = setup_segment_with_indexes().await;

        // Create with all 6 rows valid initially.
        let mut valid_bitmap = RoaringBitmap::new();
        for i in 0..6u32 {
            valid_bitmap.insert(i);
        }
        // Remove the US rows (rows 0=NYC, 1=LA, 2=Chicago based on CSV order).
        valid_bitmap.remove(0);
        valid_bitmap.remove(1);
        valid_bitmap.remove(2);

        let segment = crate::test_utils::sealed_parquet_segment_with(
            segment_dir,
            schema,
            None,
            Some(valid_bitmap),
            6,
            &meta,
        );

        // "US" rows exist in the inverted index but are all dead.
        // can_prune should return false — the segment scan will
        // produce 0 rows, but that's OK (correctness over precision).
        let request = count_star_request_with_eq("country", "US");
        assert!(
            !segment.can_prune(&request),
            "can_prune must NOT check validity bitmap — all-dead-rows \
             segment should NOT be pruned (by design)"
        );
    }
}
