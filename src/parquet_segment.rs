use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use parquet::file::metadata::ParquetMetaData;
use roaring::RoaringBitmap;

use crate::column_cache::DecodedColumnCache;
use crate::cube_index::CUBE_INDEX_FILENAME;
use crate::cube_index::query::CubeQuerier;
use crate::index_cache::{
    BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
};
use crate::index_filter::{
    AndFilter, IndexFilter, InvertedIndexFilter, RangeIndexFilter, ValidDocIdsFilter,
};
use crate::segment_indexes::SegmentIndexes;
use crate::segment_query::{AggregationRequest, Segment};
use crate::star_tree::builder::StarTreeIndex;
use crate::star_tree::config::StarTreeConfig;
use crate::star_tree::optimizer::STAR_TREE_INDEX_FILENAME;

// ─── Constants ──────────────────────────────────────────────────────────

/// Filename for the validity bitmap persisted alongside `data.parquet`.
const VALID_DOCS_FILENAME: &str = "valid_docs.bitmap";

type RemoteBloomColumns = Arc<
    std::sync::Mutex<
        std::collections::HashMap<
            String,
            Arc<tokio::sync::OnceCell<Arc<crate::bloom_filter::BloomFilterSet>>>,
        >,
    >,
>;

#[derive(Debug, Default)]
struct RawCountProofs {
    columns: HashSet<String>,
    lease: Option<Arc<crate::file_lifetime::FileLease>>,
}

#[derive(Debug, Default)]
struct PreparedColumnCounts {
    star_legacy: Option<HashSet<String>>,
    star_generation: Option<crate::index_cache::IndexFileGeneration>,
    raw: RawCountProofs,
    cube: Option<Arc<crate::cube_index::capabilities::CubeCountSnapshot>>,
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
    admission_lease: Option<Arc<crate::file_lifetime::FileLease>>,
    lifetime: Option<Arc<crate::read_lifetime::ReadLifetime>>,
    local_generation: Option<std::result::Result<String, Arc<str>>>,
    index_generation: Option<String>,
    /// Retain the directory inode so replacement sidecars cannot reuse its identity.
    index_directory_handle: Option<Arc<std::fs::File>>,
    schema: SchemaRef,
    star_tree_config: Option<StarTreeConfig>,
    /// Per-segment handle for accessing all index types (star-tree,
    /// inverted, bloom) through shared LRU caches.
    indexes: SegmentIndexes,
    /// Cube index config. When present with a cube.parquet file on disk,
    /// the segment can answer queries via the cube index path.
    cube_index_config: Option<StarTreeConfig>,
    /// Whether a star-tree index file exists on disk at construction time.
    /// Cached here to avoid a filesystem stat syscall on every query.
    has_star_tree_file: bool,
    /// Whether a cube index file exists on disk at construction time.
    /// Cached to avoid a filesystem stat syscall on every query.
    has_cube_index_file: bool,
    /// Prepared COUNT(column) capabilities, without retaining an index outside its LRU budget.
    prepared_star_counts: Arc<RwLock<Option<PreparedColumnCounts>>>,
    cube_count_capabilities: Arc<crate::cube_index::capabilities::CubeCountCapabilities>,
    /// Whether a data.parquet file exists on disk at construction time.
    /// Cached to avoid a filesystem stat syscall on every query.
    has_parquet_file: bool,
    /// Validity bitmap for upsert tables. Protected by `RwLock` for
    /// concurrent reader access during queries and writer access during
    /// row invalidation from the PK manager.
    valid_doc_ids: Option<Arc<RwLock<RoaringBitmap>>>,
    /// Original publication authority retained only to reject an aggregate index
    /// invalidated after planning. Reader row filtering uses `valid_doc_ids`.
    index_validity_source: Option<Arc<RwLock<RoaringBitmap>>>,
    /// Row count from the catalog metadata. Used by the metadata-only
    /// `COUNT(*)` path to avoid touching the star-tree or Parquet files.
    catalog_row_count: usize,
    /// S3/object-store URL for the Parquet file, when stored remotely.
    ///
    /// `None` means the file is on local disk at the canonical path
    /// `segment_dir/data.parquet`. When `Some`, `has_parquet_file` is always
    /// `false` (no local file exists) and queries go through the S3 path.
    parquet_location: Option<String>,
    /// Size of the Parquet file in bytes, from the catalog metadata.
    ///
    /// Local readers use the actual filesystem size captured at construction;
    /// remote readers start with the catalog size and validate through storage.
    /// The catalog tuple is retained separately for segment-handle reuse.
    parquet_size_bytes_cached: u64,
    /// Catalog tuple identity is distinct from the actual reader file size.
    catalog_size_bytes: u64,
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
    /// Cached Parquet footer metadata, used to build the validity access plan
    /// without re-fetching the footer on every query. Segments are immutable,
    /// so this is loaded once (a ranged S3 read for remote segments, a file
    /// read for local ones) and reused for the life of the cached segment
    /// instance. Populated lazily on the first bitmap-filtered scan.
    parquet_metadata: Arc<std::sync::OnceLock<Arc<ParquetMetaData>>>,
    /// Footer-derived per-column min/max statistics for S3-backed segments.
    ///
    /// Local segments compute their stats at construction and store them in
    /// `indexes.column_stats()` (read from the local `data.parquet`). S3
    /// segments have no local Parquet, so `indexes.column_stats()` is `None` for
    /// them. This `OnceLock` is populated once, lazily, from the cached Parquet
    /// footer metadata via [`Self::ensure_column_stats`] so stats pruning works
    /// for split-storage segments too (FLA-124). The inner `Option` records the
    /// extraction result (including a legitimate `None` when the footer carries
    /// no usable statistics) so the work happens at most once per segment.
    lazy_column_stats: Arc<
        std::sync::OnceLock<
            Option<std::collections::HashMap<String, crate::segment_indexes::ColumnStats>>,
        >,
    >,
    /// Requested-column remote bloom coverage, shared by immutable snapshots.
    /// Each file-schema column initializes independently; missing coverage is
    /// cached conservatively without suppressing a later different predicate.
    lazy_bloom: RemoteBloomColumns,
    metadata_cache: Arc<crate::parquet_metadata_cache::ParquetMetadataCache>,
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
            .field("cube_index_config", &self.cube_index_config)
            .field("has_cube_index", &self.has_cube_index_file)
            .field("has_parquet_file", &self.has_parquet_file)
            .field("has_validity_bitmap", &self.valid_doc_ids.is_some())
            .field("catalog_row_count", &self.catalog_row_count)
            .field("parquet_location", &self.parquet_location)
            .field("parquet_size_bytes_cached", &self.parquet_size_bytes_cached)
            .field(
                "has_object_store_config",
                &self.object_store_config.is_some(),
            )
            .field(
                "footer_metadata_cached",
                &self.parquet_metadata.get().is_some(),
            )
            .field(
                "lazy_column_stats_populated",
                &self.lazy_column_stats.get().is_some(),
            )
            .field(
                "remote_bloom_columns",
                &self.lazy_bloom.lock().map_or(0, |columns| columns.len()),
            )
            .finish_non_exhaustive()
    }
}

impl ParquetSegment {
    /// Create a new `ParquetSegment` wrapping the given segment directory.
    ///
    /// The directory is expected to contain `data.parquet` and optionally
    /// `startree.idx`. Pass `valid_doc_ids` for upsert-enabled segments;
    /// `None` for append-only segments (zero overhead).
    #[must_use]
    pub fn new(
        segment_dir: PathBuf,
        schema: SchemaRef,
        star_tree_config: Option<StarTreeConfig>,
        valid_doc_ids: Option<RoaringBitmap>,
        catalog_row_count: usize,
    ) -> Self {
        Self::with_cube_config(
            segment_dir,
            schema,
            star_tree_config,
            None,
            valid_doc_ids,
            catalog_row_count,
        )
    }

    #[must_use]
    pub fn with_cube_config(
        segment_dir: PathBuf,
        schema: SchemaRef,
        star_tree_config: Option<StarTreeConfig>,
        cube_index_config: Option<StarTreeConfig>,
        valid_doc_ids: Option<RoaringBitmap>,
        catalog_row_count: usize,
    ) -> Self {
        let (index_generation, index_directory_handle) = capture_index_directory(&segment_dir);
        let local_generation = (true).then(|| {
            crate::file_lifetime::local_generation(&segment_dir.join("data.parquet"))
                .map_err(|error| Arc::<str>::from(error.to_string()))
        });
        let has_star_tree_file =
            star_tree_config.is_some() && segment_dir.join(STAR_TREE_INDEX_FILENAME).exists();
        let has_cube_index_file =
            cube_index_config.is_some() && segment_dir.join(CUBE_INDEX_FILENAME).exists();
        let has_parquet_file = segment_dir.join("data.parquet").exists();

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

        // For local segments, derive size from the filesystem. For S3 segments
        // there is no local file so we cannot stat it here; callers that need
        // the size must pass it through `with_index_cache` instead.
        let parquet_size_bytes_cached = if has_parquet_file {
            std::fs::metadata(segment_dir.join("data.parquet")).map_or(0, |m| m.len())
        } else {
            0
        };

        Self {
            segment_dir,
            admission_lease: None,
            lifetime: None,
            local_generation,
            index_generation,
            index_directory_handle,
            schema,
            star_tree_config,
            indexes,
            cube_index_config,
            has_star_tree_file,
            has_cube_index_file,
            prepared_star_counts: Arc::new(RwLock::new(None)),
            cube_count_capabilities: Arc::default(),
            has_parquet_file,
            valid_doc_ids: valid_doc_ids.map(|bm| Arc::new(RwLock::new(bm))),
            index_validity_source: None,
            catalog_row_count,
            parquet_location: None,
            parquet_size_bytes_cached,
            catalog_size_bytes: parquet_size_bytes_cached,
            object_store_config: None,
            scan_store: None,
            column_cache: None,
            metadata_cache: Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(
                1024,
            )),
            native_scan_count: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            parquet_metadata: Arc::new(std::sync::OnceLock::new()),
            lazy_column_stats: Arc::new(std::sync::OnceLock::new()),
            lazy_bloom: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        }
    }

    /// Create a `ParquetSegment` in lazy mode: indexes are NOT loaded at
    /// construction time. Instead, they are loaded on first query via the
    /// shared caches.
    ///
    /// This is the production path used by [`crate::query_exec::SegmentQueryPlanner`]
    /// to avoid loading all indexes into memory at startup.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn with_index_cache(
        segment_dir: PathBuf,
        schema: SchemaRef,
        star_tree_config: Option<StarTreeConfig>,
        cube_index_config: Option<StarTreeConfig>,
        valid_doc_ids: Option<Arc<RwLock<RoaringBitmap>>>,
        catalog_row_count: usize,
        star_tree_cache: Arc<StarTreeIndexCache>,
        inverted_cache: Option<Arc<InvertedIndexCache>>,
        bloom_cache: Option<Arc<BloomFilterCache>>,
        range_cache: Option<Arc<RangeIndexCache>>,
    ) -> Self {
        Self::with_index_cache_and_location(
            segment_dir,
            schema,
            star_tree_config,
            cube_index_config,
            valid_doc_ids,
            catalog_row_count,
            star_tree_cache,
            inverted_cache,
            bloom_cache,
            range_cache,
            None,
            0,
        )
    }

    /// Like [`with_index_cache`] but also accepts a remote Parquet location
    /// and the file size from the catalog (needed for S3-backed segments).
    ///
    /// `parquet_location` is an explicit remote URL or committed local path;
    /// `None` selects the segment directory's local Parquet file. `size_bytes` is used directly for S3 segments
    /// (where `std::fs::metadata` would fail); for local segments it is
    /// ignored and the filesystem is consulted instead.
    #[must_use]
    #[expect(
        clippy::too_many_arguments,
        reason = "S3 segments need location + size alongside all existing cache params"
    )]
    pub fn with_index_cache_and_location(
        segment_dir: PathBuf,
        schema: SchemaRef,
        star_tree_config: Option<StarTreeConfig>,
        cube_index_config: Option<StarTreeConfig>,
        valid_doc_ids: Option<Arc<RwLock<RoaringBitmap>>>,
        catalog_row_count: usize,
        star_tree_cache: Arc<StarTreeIndexCache>,
        inverted_cache: Option<Arc<InvertedIndexCache>>,
        bloom_cache: Option<Arc<BloomFilterCache>>,
        range_cache: Option<Arc<RangeIndexCache>>,
        parquet_location: Option<String>,
        size_bytes: u64,
    ) -> Self {
        let (index_generation, index_directory_handle) = capture_index_directory(&segment_dir);
        let local_path = parquet_location.as_ref().map_or_else(
            || Some(segment_dir.join("data.parquet")),
            |location| (!location.starts_with("s3://")).then(|| PathBuf::from(location)),
        );
        let local_generation = local_path.map(|path| {
            crate::file_lifetime::local_generation(&path)
                .map_err(|error| Arc::<str>::from(error.to_string()))
        });
        let has_star_tree_file =
            star_tree_config.is_some() && segment_dir.join(STAR_TREE_INDEX_FILENAME).exists();
        let has_cube_index_file =
            cube_index_config.is_some() && segment_dir.join(CUBE_INDEX_FILENAME).exists();
        // Remote segments have no local Parquet file.
        let has_parquet_file =
            parquet_location.is_none() && segment_dir.join("data.parquet").exists();

        let parquet_size_bytes_cached = if parquet_location.is_some() {
            // Use catalog-recorded size — no local file to stat.
            size_bytes
        } else if has_parquet_file {
            std::fs::metadata(segment_dir.join("data.parquet")).map_or(size_bytes, |m| m.len())
        } else {
            0
        };

        let column_stats = SegmentIndexes::load_column_stats(&segment_dir);

        let indexes = SegmentIndexes::new(
            segment_dir.clone(),
            Some(star_tree_cache),
            inverted_cache,
            bloom_cache,
            range_cache,
            column_stats,
        );

        Self {
            segment_dir,
            admission_lease: None,
            lifetime: None,
            local_generation,
            index_generation,
            index_directory_handle,
            schema,
            star_tree_config,
            indexes,
            cube_index_config,
            has_star_tree_file,
            has_cube_index_file,
            prepared_star_counts: Arc::new(RwLock::new(None)),
            cube_count_capabilities: Arc::default(),
            has_parquet_file,
            valid_doc_ids,
            index_validity_source: None,
            catalog_row_count,
            parquet_location,
            parquet_size_bytes_cached,
            catalog_size_bytes: size_bytes,
            object_store_config: None,
            scan_store: None,
            column_cache: None,
            metadata_cache: Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(
                1024,
            )),
            native_scan_count: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            parquet_metadata: Arc::new(std::sync::OnceLock::new()),
            lazy_column_stats: Arc::new(std::sync::OnceLock::new()),
            lazy_bloom: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        }
    }

    /// Attach the shared storage cache used by fallback Parquet scans.
    #[must_use]
    pub fn with_column_cache(mut self, cache: Arc<DecodedColumnCache>) -> Self {
        self.column_cache = Some(cache);
        self
    }

    /// Set the S3 object storage configuration for this segment.
    ///
    pub(crate) fn remote_lease_key(&self, location: &str) -> anyhow::Result<String> {
        self.object_store_config.as_ref().map_or_else(
            || Ok(location.to_owned()), // Explicit unconfigured/injected-store fixture contract.
            |config| {
                crate::file_lifetime::remote_store_config_authority(config)
                    .map(|authority| crate::file_lifetime::scoped_remote_key(&authority, location))
            },
        )
    }

    /// Must be called when `parquet_location` is `Some` so that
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
    /// Storage access still owns every read; this only selects the handle. The
    /// per-read deadline wrapping is unchanged: callers of this builder keep
    /// applying the same [`crate::deadline_storage::DeadlineObjectStore`] they
    /// applied before, so deadline semantics are identical.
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
    ) -> Self {
        let table: Arc<str> = Arc::from(table_name);
        let binding = self.parquet_location.as_ref().map_or_else(
            || {
                crate::index_catalog::DataBinding::local(
                    Arc::clone(&table),
                    self.segment_dir.clone(),
                )
            },
            |url| {
                crate::index_catalog::DataBinding::object(
                    Arc::clone(&table),
                    self.segment_dir.clone(),
                    Arc::from(url.as_str()),
                )
            },
        );
        self.indexes = self.indexes.with_catalog(catalog, binding);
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

    fn index_has_invalidated_rows(&self) -> bool {
        self.bitmap_has_invalidated_rows(
            self.index_validity_source
                .as_ref()
                .or(self.valid_doc_ids.as_ref()),
        )
    }

    fn bitmap_has_invalidated_rows(&self, bitmap: Option<&Arc<RwLock<RoaringBitmap>>>) -> bool {
        let Some(bitmap_lock) = bitmap else {
            return false;
        };
        let Ok(bitmap) = bitmap_lock.read() else {
            // If the lock is poisoned, treat as having invalidated rows
            // to force the safe (scan) path.
            return true;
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

    /// Load a validity bitmap from `valid_docs.bitmap` in the given segment
    /// directory. Returns `None` if the file does not exist (append-only
    /// segment).
    pub fn load_bitmap(segment_dir: &Path) -> Result<Option<RoaringBitmap>> {
        let bitmap_path = segment_dir.join(VALID_DOCS_FILENAME);
        if !bitmap_path.exists() {
            return Ok(None);
        }

        let file = std::fs::File::open(&bitmap_path)
            .with_context(|| format!("failed to open bitmap file: {}", bitmap_path.display()))?;
        let reader = std::io::BufReader::new(file);
        let bitmap = RoaringBitmap::deserialize_from(reader).with_context(|| {
            format!(
                "failed to deserialize bitmap from {}",
                bitmap_path.display()
            )
        })?;

        Ok(Some(bitmap))
    }

    /// Capture proofs from the immutable RAW schema/footer, never aggregate fields.
    fn capture_raw_count_proofs(&self) -> Result<RawCountProofs> {
        if matches!(self.local_generation, Some(Err(_))) && self.admission_lease.is_none() {
            return Ok(RawCountProofs::default());
        }
        let lease = if let Some(lease) = &self.admission_lease {
            Some(Arc::clone(lease))
        } else if matches!(self.local_generation, Some(Ok(_))) {
            let path = self
                .parquet_location
                .as_ref()
                .map_or_else(|| self.segment_dir.join("data.parquet"), PathBuf::from);
            Some(crate::file_lifetime::acquire_local(&path)?)
        } else {
            None
        };
        let (schema, stats) = if let Some(lease) = &lease {
            self.validate_file_lease(lease)?;
            let file =
                std::fs::File::open(lease.path().context("raw count proof lease path missing")?)?;
            let reader =
                parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)?;
            (
                Arc::clone(reader.schema()),
                SegmentIndexes::column_stats_from_metadata(reader.metadata()),
            )
        } else {
            // A snapshot-bound remote raw schema can prove required fields;
            // only already captured exact footer statistics can strengthen it.
            (
                Arc::clone(&self.schema),
                self.lazy_column_stats.get().cloned().flatten(),
            )
        };
        let columns = schema
            .fields()
            .iter()
            .filter(|field| {
                !field.is_nullable()
                    || stats
                        .as_ref()
                        .and_then(|stats| stats.get(field.name()))
                        .is_some_and(|stats| stats.null_count == Some(0))
            })
            .map(|field| field.name().clone())
            .collect();
        Ok(RawCountProofs { columns, lease })
    }

    /// Resolve artifact capabilities off async workers before eligibility checks.
    fn prepare_column_counts(&self, request: &AggregationRequest) -> Result<()> {
        if !request.has_column_count() {
            return Ok(());
        }
        self.check_lifetime()?;
        let (index, star_generation) = crate::file_lifetime::with_local_mutation(|| {
            if !self.has_star_tree_file
                || !self.index_generation_matches()
                || self.index_has_invalidated_rows()
            {
                return Ok((None, None));
            }
            let index = self.indexes.star_tree()?;
            let generation = index
                .as_ref()
                .map(|_| {
                    crate::index_cache::IndexFileGeneration::read(
                        &self.segment_dir.join(STAR_TREE_INDEX_FILENAME),
                    )
                })
                .transpose()?;
            Ok((index, generation))
        })?;
        let star_legacy = index
            .as_ref()
            .map(|index| index.legacy_count_columns.clone());
        let cube_covered = self.has_cube_index_file
            && self
                .cube_index_config
                .as_ref()
                .is_some_and(|config| crate::star_tree::serve::all_aggs_covered(request, config));
        let cube = if cube_covered {
            Some(self.cube_count_capabilities.prepare(
                &self.segment_dir.join(CUBE_INDEX_FILENAME),
                request,
                &HashSet::new(),
            )?)
        } else {
            None
        };
        let legacy_requested = request.aggregates.iter().any(|aggregate| {
            aggregate.function == crate::segment_query::AggFunction::Count
                && star_legacy
                    .as_ref()
                    .is_some_and(|legacy| legacy.contains(&aggregate.column))
        }) || match &cube {
            Some(cube) => !cube.supports(request, &HashSet::new())?,
            None => false,
        };
        let mut raw = if legacy_requested {
            self.capture_raw_count_proofs()?
        } else {
            RawCountProofs::default()
        };
        if !raw.columns.is_empty() {
            let cube_generation = cube.as_ref().map(|cube| cube.generation().clone());
            let binding_matches = crate::file_lifetime::with_local_mutation(|| {
                let raw_matches = raw.lease.as_ref().is_none_or(|lease| {
                    let path = self
                        .parquet_location
                        .as_ref()
                        .map_or_else(|| self.segment_dir.join("data.parquet"), PathBuf::from);
                    crate::file_lifetime::local_generation(&path)
                        .is_ok_and(|generation| lease.generation() == Some(generation.as_str()))
                });
                let star_matches = star_generation.as_ref().is_none_or(|expected| {
                    crate::index_cache::IndexFileGeneration::read(
                        &self.segment_dir.join(STAR_TREE_INDEX_FILENAME),
                    )
                    .is_ok_and(|actual| actual == *expected)
                });
                let cube_matches = cube_generation.as_ref().is_none_or(|expected| {
                    crate::index_cache::IndexFileGeneration::read(
                        &self.segment_dir.join(CUBE_INDEX_FILENAME),
                    )
                    .is_ok_and(|actual| actual == *expected)
                });
                Ok(raw_matches && star_matches && cube_matches)
            })?;
            if !binding_matches {
                raw.columns.clear();
            }
        }
        *self
            .prepared_star_counts
            .write()
            .map_err(|error| anyhow::anyhow!("star-tree capability lock poisoned: {error}"))? =
            Some(PreparedColumnCounts {
                star_legacy,
                star_generation,
                raw,
                cube,
            });
        Ok(())
    }

    fn prepared_count_proofs(&self) -> HashSet<String> {
        match self.prepared_star_counts.read() {
            Ok(prepared) => prepared
                .as_ref()
                .map_or_else(HashSet::new, |prepared| prepared.raw.columns.clone()),
            Err(error) => {
                tracing::error!("count proof lock poisoned: {error}");
                HashSet::new()
            }
        }
    }

    async fn prepare_column_counts_async(&self, request: &AggregationRequest) -> Result<()> {
        if request.has_column_count() {
            let segment = self.clone();
            let request = request.clone();
            tokio::task::spawn_blocking(move || segment.prepare_column_counts(&request)).await??;
        }
        Ok(())
    }

    fn supports_prepared_star_counts(&self, request: &AggregationRequest) -> bool {
        !request.has_column_count()
            || self.prepared_star_counts.read().is_ok_and(|prepared| {
                prepared.as_ref().is_some_and(|prepared| {
                    prepared.star_legacy.as_ref().is_some_and(|legacy| {
                        request.aggregates.iter().all(|aggregate| {
                            aggregate.function != crate::segment_query::AggFunction::Count
                                || aggregate.column == "*"
                                || !legacy.contains(&aggregate.column)
                                || prepared.raw.columns.contains(&aggregate.column)
                        })
                    })
                })
            })
    }

    fn can_use_cube_index(&self, request: &AggregationRequest) -> bool {
        if self.has_invalidated_rows() {
            return false;
        }

        if !request.range_predicates.is_empty() {
            return false;
        }

        if !request.exclusion_predicates.is_empty() {
            return false;
        }

        let Some(config) = &self.cube_index_config else {
            return false;
        };

        if !self.has_cube_index_file {
            return false;
        }

        (!request.has_column_count()
            || self.prepared_star_counts.read().is_ok_and(|prepared| {
                prepared.as_ref().is_some_and(|prepared| {
                    prepared.cube.as_ref().is_some_and(|cube| {
                        matches!(cube.supports(request, &prepared.raw.columns), Ok(true))
                    })
                })
            }))
            && crate::star_tree::serve::all_aggs_covered(request, config)
            && crate::star_tree::serve::all_group_by_covered(request, config)
            && crate::star_tree::serve::all_predicates_covered(request, config)
    }

    fn query_via_cube(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        let input = self
            .cube_index_info(request)
            .context("cube input no longer eligible")?;
        let (lease, ()) = crate::file_lifetime::acquire_local_snapshot(&input.path, |_| {
            self.validate_index_generation()?;
            Ok(())
        })?;
        CubeQuerier::query_with_count_proofs(
            lease.path().context("missing cube lease path")?,
            request,
            &input.dimensions,
            &input.count_proofs,
        )
    }

    async fn query_via_cube_async(
        &self,
        request: &AggregationRequest,
        execution: Option<&crate::query_exec::ScanExecutionContext>,
    ) -> Result<RecordBatch> {
        let input = self
            .cube_index_info(request)
            .context("cube input no longer eligible")?;
        let segment = self.clone();
        let path = input.path.clone();
        let lease = tokio::task::spawn_blocking(move || {
            segment.check_lifetime()?;
            crate::file_lifetime::acquire_local_snapshot(&path, |_| {
                segment.validate_index_generation()
            })
            .map(|(lease, ())| lease)
        })
        .await??;
        CubeQuerier::query_async_with_count_proofs(
            lease.path().context("missing cube lease path")?,
            request,
            &input.dimensions,
            execution,
            &input.count_proofs,
        )
        .await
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
    fn get_star_tree_index(&self) -> Result<Arc<StarTreeIndex>> {
        self.check_lifetime()?;
        self.indexes
            .star_tree()?
            .ok_or_else(|| crate::segment_query::IndexSnapshotUnavailable.into())
    }

    fn index_generation_matches(&self) -> bool {
        let Some(expected) = self.index_generation.as_ref() else {
            return false;
        };
        self.index_directory_handle.as_ref().is_some_and(|handle| {
            handle
                .metadata()
                .ok()
                .and_then(|metadata| index_metadata_generation(&metadata))
                .as_ref()
                == Some(expected)
                && index_directory_generation(&self.segment_dir).as_ref() == Some(expected)
        })
    }

    fn validate_index_generation(&self) -> Result<()> {
        if !self.index_generation_matches() || self.index_has_invalidated_rows() {
            return Err(crate::segment_query::IndexSnapshotUnavailable.into());
        }
        Ok(())
    }

    /// Query via the star-tree pre-aggregation index.
    ///
    /// Profiling: per-segment `load_us` (cache fetch / disk load) and
    /// `query_us` (traverse + aggregate) are emitted under the `query_profile`
    /// tracing target. Enable with `RUST_LOG=query_profile=debug`.
    fn query_star_tree(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        let t_load = std::time::Instant::now();
        let (proofs, expected) = {
            let prepared = self
                .prepared_star_counts
                .read()
                .map_err(|error| anyhow::anyhow!("count proof lock poisoned: {error}"))?;
            let selected = prepared.as_ref().map_or_else(
                || (HashSet::new(), None),
                |prepared| {
                    (
                        prepared.raw.columns.clone(),
                        prepared.star_generation.clone(),
                    )
                },
            );
            drop(prepared);
            selected
        };
        let index = crate::file_lifetime::with_local_mutation(|| {
            self.validate_index_generation()?;
            let index = self.get_star_tree_index()?;
            if !proofs.is_empty() {
                let current = crate::index_cache::IndexFileGeneration::read(
                    &self.segment_dir.join(STAR_TREE_INDEX_FILENAME),
                )?;
                if expected.as_ref() != Some(&current) {
                    return Err(crate::segment_query::IndexSnapshotUnavailable.into());
                }
            }
            Ok(index)
        })?;
        if !crate::star_tree::serve::index_supports_request(&index, request, &proofs) {
            return Err(crate::segment_query::IndexSnapshotUnavailable.into());
        }
        let load_us = t_load.elapsed().as_micros();

        // Delegate to the shared serve path so the owned and foreign-Iceberg
        // segments answer with identical star-tree semantics (DRY).
        let t_query = std::time::Instant::now();
        let result = crate::star_tree::serve::query_star_tree_index_with_count_proofs(
            &index, request, &proofs,
        );
        tracing::debug!(
            target: "query_profile",
            segment = %self.segment_dir.file_name().unwrap_or_default().to_string_lossy(),
            thread = ?std::thread::current().id(),
            load_us,
            query_us = t_query.elapsed().as_micros(),
            index_bytes = index.estimated_byte_size(),
            "segment star-tree query",
        );
        result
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
    /// Footer metadata for this segment, cached on the instance. Loaded via a
    /// ranged S3 read for remote segments (the footer offset comes from a live
    /// `store.head()`, NOT the catalog `size_bytes`, so it self-heals if the
    /// object was rewritten at a different size — FLA-120), or a footer-only file
    /// read for local ones. Row-group row counts are all the validity access plan
    /// needs — no page indexes are loaded.
    async fn segment_footer_metadata(
        &self,
        s3: Option<(&str, &crate::object_storage::ObjectStorageConfig)>,
    ) -> Result<Arc<ParquetMetaData>> {
        self.check_lifetime()?;
        if let Some(metadata) = self.parquet_metadata.get() {
            return Ok(Arc::clone(metadata));
        }
        let metadata = if let Some((url, config)) = s3 {
            let store = if let Some(store) = self.scan_store.as_ref() {
                Arc::clone(store)
            } else {
                crate::object_storage::build_object_store(config)?
            };
            // Deadline wrapping stays exactly as before: applied once, here, to
            // whichever store this segment reads through.
            let store: Arc<dyn object_store::ObjectStore> = if let Some(token) = &self.lifetime {
                Arc::new(crate::deadline_storage::DeadlineObjectStore::new(
                    store,
                    Arc::clone(token),
                ))
            } else {
                store
            };
            let authority = crate::table_provider::object_store_url_for_url(url)?;
            let key = object_store::path::Path::from(
                crate::table_provider::url_to_object_store_path(url),
            );
            self.metadata_cache
                .get_or_load_native(&store, &key, authority.as_str(), None)
                .await?
        } else {
            let path = self
                .admission_lease
                .as_ref()
                .and_then(|lease| lease.path())
                .map_or_else(|| self.segment_dir.join("data.parquet"), Path::to_path_buf);
            let store: Arc<dyn object_store::ObjectStore> =
                Arc::new(object_store::local::LocalFileSystem::new());
            let store: Arc<dyn object_store::ObjectStore> = if let Some(token) = &self.lifetime {
                Arc::new(crate::deadline_storage::DeadlineObjectStore::new(
                    store,
                    Arc::clone(token),
                ))
            } else {
                store
            };
            self.metadata_cache.get_or_load(&store, &path).await?
        };
        // Race-tolerant: an immutable segment yields identical metadata, so if
        // a concurrent query set it first we just use ours and drop the set.
        self.check_lifetime()?;
        let _ = self.parquet_metadata.set(Arc::clone(&metadata));
        Ok(metadata)
    }

    /// Query by scanning the raw Parquet data via `DataFusion`.
    ///
    /// `DataFusion`'s `read_parquet` and `collect` are async, so we bridge to
    /// sync using `block_in_place` + `block_on`. `block_in_place` moves the
    /// blocking call off the tokio worker so `block_on` is safe even when
    /// called from inside the tokio runtime.
    fn query_via_scan(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        let handle = tokio::runtime::Handle::try_current()
            .context("query_via_scan requires an active tokio runtime")?;
        tokio::task::block_in_place(|| handle.block_on(self.query_via_scan_async(request)))
    }

    /// Raw fallback uses the same storage provider as row-returning SQL.
    async fn query_via_scan_async(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        self.query_via_scan_with_execution(request, None).await
    }

    async fn query_via_scan_with_execution(
        &self,
        request: &AggregationRequest,
        execution: Option<&crate::query_exec::ScanExecutionContext>,
    ) -> Result<RecordBatch> {
        let ctx = crate::query_exec::local_scan_context(execution, self.column_cache.as_ref())?;
        if let Some(config) = self.object_store_config.as_deref() {
            crate::register_s3_object_store(&ctx, config)?;
        }
        let provider = crate::table_provider::SegmentTable::new(
            Arc::clone(&self.schema),
            vec![Arc::new(self.clone())],
            Arc::clone(&self.metadata_cache),
        )
        .with_scan_policy(
            crate::cached_parquet_source::DecodedScanPolicy::PreferCompletePhysicalColumns,
        );
        ctx.register_table("segment_data", Arc::new(provider))?;
        crate::query_exec::execute_scan_query_public(&ctx, "segment_data", request).await
    }

    /// The native storage contract used by SQL and aggregation consumers.
    #[must_use]
    pub fn scan_provider(&self) -> Arc<dyn datafusion::catalog::TableProvider> {
        Arc::new(crate::table_provider::SegmentTable::new(
            Arc::clone(&self.schema),
            vec![Arc::new(self.clone())],
            Arc::clone(&self.metadata_cache),
        ))
    }

    pub(crate) fn with_admission_lease(
        mut self,
        lease: Arc<crate::file_lifetime::FileLease>,
    ) -> Self {
        if let Some(generation) = lease.generation() {
            self.local_generation = Some(Ok(generation.to_owned()));
            self.has_parquet_file = true;
            if let Some(path) = lease.path()
                && let Ok(metadata) = std::fs::metadata(path)
            {
                self.parquet_size_bytes_cached = metadata.len();
            }
        }
        self.admission_lease = Some(lease);
        self
    }
    pub(crate) fn admission_lease(&self) -> Option<Arc<crate::file_lifetime::FileLease>> {
        self.admission_lease.clone()
    }
    pub(crate) fn with_lifetime(
        mut self,
        lifetime: Option<Arc<crate::read_lifetime::ReadLifetime>>,
    ) -> Self {
        self.lifetime = lifetime;
        self
    }
    pub(crate) fn read_lifetime(&self) -> Option<Arc<crate::read_lifetime::ReadLifetime>> {
        self.lifetime.clone()
    }
    pub(crate) fn check_lifetime(&self) -> Result<()> {
        if let Some(token) = &self.lifetime {
            token.check()?;
        }
        Ok(())
    }
    pub(crate) fn validate_file_lease(
        &self,
        lease: &crate::file_lifetime::FileLease,
    ) -> Result<()> {
        if let Some(generation) = lease.generation() {
            let expected = self
                .local_generation
                .as_ref()
                .context("native segment missing construction file generation")?
                .as_ref()
                .map_err(|error| anyhow::anyhow!("capture native generation: {error}"))?;
            anyhow::ensure!(
                expected == generation,
                "native segment file generation changed; refresh storage snapshot: {}",
                self.segment_dir.display()
            );
        }
        Ok(())
    }

    /// Sidecars belong to the directory generation captured with this segment.
    /// A remote object remains readable after its local sidecars are replaced;
    /// its scan then uses predicates on raw rows instead of foreign row IDs.
    pub(crate) fn scan_index_bitmap(&self, request: &AggregationRequest) -> Option<RoaringBitmap> {
        if self.footer_proves_no_match(request) {
            return Some(RoaringBitmap::new());
        }
        if !self.index_generation_matches() {
            return None;
        }
        self.build_filter_snapshot(request)
            .and_then(|filter| filter.bitmap())
    }

    pub(crate) fn matches_catalog_file(
        &self,
        row_count: usize,
        size: u64,
        location: Option<&str>,
    ) -> bool {
        self.catalog_row_count == row_count
            && self.catalog_size_bytes == size
            && self.parquet_location.as_deref() == location
    }

    pub(crate) fn matches_published_catalog_file(
        &self,
        row_count: usize,
        size: u64,
        location: Option<&str>,
    ) -> bool {
        self.matches_catalog_file(row_count, size, location)
            && (location.is_some_and(|location| location.starts_with("s3://"))
                || self.local_generation.as_ref().is_some_and(|expected| {
                    expected.as_ref().is_ok_and(|expected| {
                        crate::file_lifetime::local_generation(
                            &location.map_or_else(
                                || self.segment_dir.join("data.parquet"),
                                PathBuf::from,
                            ),
                        )
                        .is_ok_and(|current| current == *expected)
                    })
                }))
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

    /// Use the worker's common footer cache on both SQL and raw fallback scans.
    #[must_use]
    pub fn with_metadata_cache(
        mut self,
        cache: Arc<crate::parquet_metadata_cache::ParquetMetadataCache>,
    ) -> Self {
        self.metadata_cache = cache;
        self
    }
}

/// Collect the set of column names a query needs (group-by + predicates + metrics).
pub fn needed_columns(request: &AggregationRequest) -> Vec<String> {
    let mut cols = Vec::new();
    for gb in &request.group_by {
        if !cols.contains(gb) {
            cols.push(gb.clone());
        }
    }
    for pred in &request.predicates {
        if !cols.contains(&pred.column) {
            cols.push(pred.column.clone());
        }
    }
    for rp in &request.range_predicates {
        if !cols.contains(&rp.column) {
            cols.push(rp.column.clone());
        }
    }
    for ep in &request.exclusion_predicates {
        if !cols.contains(&ep.column) {
            cols.push(ep.column.clone());
        }
    }
    for agg in &request.aggregates {
        if agg.column != "*" && !cols.contains(&agg.column) {
            cols.push(agg.column.clone());
        }
    }
    cols
}

// ─── Coverage checking ──────────────────────────────────────────────────

/// Check whether all aggregations in the request are covered by the config.
// ─── Segment trait implementation ───────────────────────────────────────

#[async_trait::async_trait]
impl Segment for ParquetSegment {
    async fn query_async_with_execution(
        &self,
        request: &AggregationRequest,
        execution: &crate::query_exec::ScanExecutionContext,
    ) -> Result<RecordBatch> {
        self.prepare_column_counts_async(request).await?;
        if self.can_use_cube_index(request) && self.star_tree_request(request).is_none() {
            self.query_via_cube_async(request, Some(execution)).await
        } else if self.can_use_index(request) {
            self.query_async(request).await
        } else {
            self.query_via_scan_with_execution(request, Some(execution))
                .await
        }
    }

    fn scan_provider(&self) -> Option<Arc<dyn datafusion::catalog::TableProvider>> {
        Some(Self::scan_provider(self))
    }

    async fn prepare_scan_provider(
        self: Arc<Self>,
        request: &AggregationRequest,
    ) -> Result<Option<Arc<dyn datafusion::catalog::TableProvider>>> {
        let request = request.clone();
        tokio::task::spawn_blocking(move || {
            self.check_lifetime()?;
            self.prepare_column_counts(&request)?;
            Ok(self.parquet_path().map(|_| {
                Arc::new(
                    crate::table_provider::SegmentTable::new(
                        Arc::clone(&self.schema),
                        vec![Arc::clone(&self)],
                        Arc::clone(&self.metadata_cache),
                    )
                    .with_index_pushdown(!self.can_use_index(&request))
                    .with_scan_policy(crate::cached_parquet_source::DecodedScanPolicy::PreferCompletePhysicalColumns),
                ) as Arc<dyn datafusion::catalog::TableProvider>
            }))
        })
        .await?
    }

    fn query_prepared_index(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        self.check_lifetime()?;
        let result = self.star_tree_request(request).map_or_else(
            || {
                if self.can_use_cube_index(request) {
                    self.query_via_cube(request)
                } else {
                    Err(crate::segment_query::IndexSnapshotUnavailable.into())
                }
            },
            |request| self.query_star_tree(&request),
        );
        self.check_lifetime()?;
        result
    }

    fn count_column_proofs(&self, _request: &AggregationRequest) -> HashSet<String> {
        self.prepared_count_proofs()
    }

    fn can_use_index(&self, request: &AggregationRequest) -> bool {
        self.star_tree_request(request).is_some() || self.can_use_cube_index(request)
    }

    fn index_storage_available(&self, request: &AggregationRequest) -> bool {
        crate::file_lifetime::with_local_mutation(|| {
            Ok(!self.index_has_invalidated_rows()
                && self.index_generation_matches()
                && if self.star_tree_request(request).is_some() {
                    self.segment_dir.join(STAR_TREE_INDEX_FILENAME).is_file()
                } else {
                    self.segment_dir.join(CUBE_INDEX_FILENAME).is_file()
                })
        })
        .unwrap_or(false)
    }

    /// Async query: the Parquet-scan branch is awaited directly (no
    /// `block_on`), so the query fan-out can run many segment scans
    /// concurrently and overlap their S3 read latency. The index branches
    /// (star-tree / cube) are CPU-bound and run inline.
    async fn query_async(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        self.prepare_column_counts_async(request).await?;
        if let Some(st_request) = self.star_tree_request(request) {
            let segment = self.clone();
            let request = st_request.into_owned();
            tokio::task::spawn_blocking(move || segment.query_star_tree(&request)).await?
        } else if self.can_use_cube_index(request) {
            self.query_via_cube_async(request, None).await
        } else {
            self.query_via_scan_async(request).await
        }
    }

    fn row_count(&self) -> Option<usize> {
        if let Some(ref bitmap_lock) = self.valid_doc_ids {
            // Upsert segment: return count of live (valid) rows from bitmap.
            let bitmap = bitmap_lock.read().ok()?;
            usize::try_from(bitmap.len()).ok()
        } else {
            // Append-only segment: return catalog row count.
            Some(self.catalog_row_count)
        }
    }

    fn query(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        self.check_lifetime()?;
        self.prepare_column_counts(request)?;
        let seg_name = self
            .segment_dir
            .file_name()
            .unwrap_or_default()
            .to_string_lossy();
        if let Some(st_request) = self.star_tree_request(request) {
            let elided = request.range_predicates.len() - st_request.range_predicates.len();
            tracing::debug!(segment = %seg_name, elided, "star-tree index");
            if elided > 0 {
                tracing::debug!(
                    target: "query_profile",
                    segment = %seg_name,
                    elided,
                    "vacuous range predicates elided for star-tree",
                );
            }
            self.query_star_tree(&st_request)
        } else if self.can_use_cube_index(request) {
            tracing::debug!(segment = %seg_name, "cube index");
            self.query_via_cube(request)
        } else {
            tracing::debug!(segment = %seg_name, "parquet scan");
            self.query_via_scan(request)
        }
    }

    fn parquet_path(&self) -> Option<String> {
        if let Some(lease) = &self.admission_lease {
            return lease.path().map(|path| path.to_string_lossy().into_owned());
        }
        // Remote segment: return the S3 URL string.
        // Local segment: return the absolute path string (or None if no file).
        self.parquet_location.as_ref().map_or_else(
            || {
                if self.has_parquet_file {
                    self.segment_dir
                        .join("data.parquet")
                        .to_str()
                        .map(str::to_owned)
                } else {
                    None
                }
            },
            |url| Some(url.clone()),
        )
    }

    fn parquet_size_bytes(&self) -> Option<u64> {
        if self.parquet_location.is_some() || self.has_parquet_file {
            Some(self.parquet_size_bytes_cached)
        } else {
            None
        }
    }

    fn cube_index_info(
        &self,
        request: &AggregationRequest,
    ) -> Option<crate::segment_query::CubeIndexInfo> {
        if !self.can_use_cube_index(request) {
            return None;
        }
        let dimensions = self
            .cube_index_config
            .as_ref()?
            .dimensions_split_order
            .clone();
        if !request.has_column_count() {
            return Some(crate::segment_query::CubeIndexInfo::new(
                self.segment_dir.join(CUBE_INDEX_FILENAME),
                dimensions,
            ));
        }
        let prepared = self.prepared_star_counts.read().ok()?;
        let selected = prepared.as_ref()?;
        let cube = selected.cube.as_ref()?;
        if !cube.supports(request, &selected.raw.columns).ok()? {
            return None;
        }
        let lease = cube.lease();
        let path = lease.path()?.to_path_buf();
        let mut leases = vec![lease];
        if let Some(raw_lease) = &selected.raw.lease {
            leases.push(Arc::clone(raw_lease));
        }
        let count_proofs = selected.raw.columns.clone();
        drop(prepared);
        Some(crate::segment_query::CubeIndexInfo {
            path,
            dimensions,
            leases,
            count_proofs,
        })
    }

    fn build_filter(&self, request: &AggregationRequest) -> Option<Box<dyn IndexFilter>> {
        crate::file_lifetime::with_local_mutation(|| Ok(self.build_filter_snapshot(request)))
            .unwrap_or_else(|error| {
                tracing::error!("cannot capture index filter snapshot: {error:#}");
                None
            })
    }

    fn can_prune(&self, request: &AggregationRequest) -> bool {
        crate::file_lifetime::with_local_mutation(|| Ok(self.can_prune_snapshot(request)))
            .unwrap_or_else(|error| {
                tracing::error!("cannot capture index pruning snapshot: {error:#}");
                false
            })
    }

    fn has_validity_bitmap(&self) -> bool {
        self.valid_doc_ids.is_some()
    }
}

impl ParquetSegment {
    pub(crate) fn catalog_segment_id(&self) -> Option<&str> {
        self.segment_dir.file_name()?.to_str()
    }

    /// Capture an immutable validity generation for one reader. The bitmap copy
    /// belongs to storage/query workspace and is explicitly unmanaged.
    pub fn publication_snapshot(&self) -> Result<Self> {
        let mut snapshot = self.clone();
        snapshot.index_validity_source = self
            .index_validity_source
            .clone()
            .or_else(|| self.valid_doc_ids.clone());
        snapshot.valid_doc_ids = self
            .valid_doc_ids
            .as_ref()
            .map(|lock| {
                lock.read()
                    .map(|bitmap| Arc::new(RwLock::new(bitmap.clone())))
                    .map_err(|error| anyhow::anyhow!("validity lock poisoned: {error}"))
            })
            .transpose()?;
        Ok(snapshot)
    }

    /// Snapshot the validity bitmap (the set of still-valid row positions),
    /// cloned under the read lock. `None` when the segment has no bitmap
    /// (append-only) — i.e. all rows are valid. Used by the native scan path to
    /// exclude upsert-invalidated rows (single-copy step 4.4).
    #[must_use]
    pub fn valid_doc_ids_snapshot(&self) -> Option<RoaringBitmap> {
        let lock = self.valid_doc_ids.as_ref()?;
        lock.read().ok().map(|bm| bm.clone())
    }

    /// Capture visibility once for a provider plan. Predicate indexes operate
    /// independently of validity, then intersect this authoritative snapshot.
    pub(crate) fn scan_visibility_snapshot(&self) -> Result<(Self, Option<RoaringBitmap>)> {
        self.check_lifetime()?;
        let validity = self
            .valid_doc_ids
            .as_ref()
            .map(|lock| {
                lock.read()
                    .map(|bitmap| bitmap.clone())
                    .map_err(|error| anyhow::anyhow!("validity lock poisoned: {error}"))
            })
            .transpose()?;
        let mut indexes = self.clone();
        indexes.valid_doc_ids = None;
        Ok((indexes, validity))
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
    // ─── Private index helpers (called by `build_filter()`) ─────────────

    /// Returns `true` if column statistics prove no rows can match the
    /// request's predicates (equality and range). Called inside
    /// `build_filter()` as the first pruning stage.
    ///
    /// The comparison logic lives in
    /// [`crate::segment_indexes::stats_prove_no_match`], shared with
    /// [`crate::ingestion::mutable_segment::MutableSegment`] so both segment
    /// types prune with identical semantics.
    fn stats_prove_no_match(&self, request: &AggregationRequest) -> bool {
        // Prefer the construction-time stats (local segments read them from the
        // local `data.parquet`). For S3-backed segments those are absent, so
        // fall back to the footer-derived stats populated by
        // `ensure_column_stats` (FLA-124). Both stages are pure in-memory min/max
        // comparisons — no I/O happens here.
        let stats = self
            .indexes
            .column_stats()
            .or_else(|| self.lazy_column_stats.get().and_then(Option::as_ref));
        stats.is_some_and(|stats| crate::segment_indexes::stats_prove_no_match(stats, request))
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
    /// The footer is fetched via [`Self::segment_footer_metadata`], which caches
    /// it in the `parquet_metadata` `OnceLock` and reuses it on subsequent calls
    /// (FLA-112/120), so this costs one ranged read per segment and then nothing.
    /// The extraction result (including a legitimate `None`) is stored so the
    /// work runs at most once.
    pub(crate) async fn ensure_column_stats(&self) -> Result<()> {
        self.check_lifetime()?;
        if self.indexes.column_stats().is_some() || self.lazy_column_stats.get().is_some() {
            return Ok(());
        }

        let s3 = match (
            self.parquet_location.as_deref(),
            self.object_store_config.as_deref(),
        ) {
            (Some(url), Some(cfg)) => (url, cfg),
            // Local segment without construction-time stats, or an S3 segment
            // missing its object-store config. Neither can derive stats from a
            // footer here; leave the pre-filter disabled rather than guessing.
            _ => return Ok(()),
        };

        let metadata = self.segment_footer_metadata(Some(s3)).await?;
        let stats = crate::segment_indexes::SegmentIndexes::column_stats_from_metadata(&metadata);
        // Race-tolerant: an immutable segment yields identical stats, so if a
        // concurrent pre-pass set it first we keep theirs and drop ours.
        self.check_lifetime()?;
        let _ = self.lazy_column_stats.set(stats);
        Ok(())
    }

    /// Load only equality-predicate bloom columns from the leased remote file.
    /// Per-column initialization shares concurrent reads and records missing
    /// coverage without pretending other file columns have already been loaded.
    pub(crate) async fn ensure_bloom(
        &self,
        predicates: &[crate::segment_query::EqualityPredicate],
    ) -> Result<()> {
        self.check_lifetime()?;
        let (Some(url), Some(cfg)) = (
            self.parquet_location.as_deref(),
            self.object_store_config.as_deref(),
        ) else {
            return Ok(());
        };
        let cells = {
            let mut columns = self
                .lazy_bloom
                .lock()
                .map_err(|_| anyhow::anyhow!("remote bloom coverage lock poisoned"))?;
            predicates
                .iter()
                .filter(|predicate| self.schema.field_with_name(&predicate.column).is_ok())
                .map(|predicate| {
                    let cell = columns
                        .entry(predicate.column.clone())
                        .or_insert_with(|| Arc::new(tokio::sync::OnceCell::new()));
                    (predicate.column.clone(), Arc::clone(cell))
                })
                .collect::<Vec<_>>()
        };
        if cells.is_empty() {
            return Ok(());
        }
        let metadata = self.segment_footer_metadata(Some((url, cfg))).await?;
        for (column, cell) in cells {
            cell.get_or_try_init(|| async {
                let bloom =
                    crate::bloom_filter::BloomFilterSet::load_columns_from_object_store_with_store(
                        self.scan_store.as_ref(),
                        cfg,
                        url,
                        Arc::clone(&metadata),
                        &[column],
                        self.lifetime.clone(),
                    )
                    .await?;
                self.check_lifetime()?;
                Ok::<_, anyhow::Error>(Arc::new(bloom))
            })
            .await?;
        }
        Ok(())
    }

    fn remote_bloom_proves_absent(&self, predicates: &[(String, String)]) -> bool {
        let Ok(columns) = self.lazy_bloom.lock() else {
            return false;
        };
        predicates.iter().any(|(column, value)| {
            columns
                .get(column)
                .and_then(|cell| cell.get())
                .is_some_and(|bloom| bloom.is_absent(column, value.as_bytes()))
        })
    }

    /// Returns `true` if bloom filters prove that at least one equality
    /// predicate value is definitely absent from this segment. Called inside
    /// `build_filter()` as the second pruning stage.
    ///
    /// Prefers the local bloom filters (resolved from the on-disk `data.parquet`
    /// via `indexes.bloom()`); for S3-backed segments those are absent, so it
    /// falls back to the object-storage-loaded bloom filters populated by
    /// [`Self::ensure_bloom`] (FLA-128) — the same local-then-lazy-remote shape
    /// as `stats_prove_no_match`.
    fn bloom_proves_absent(&self, predicates: &[(String, String)]) -> bool {
        if let Some(local) = self.indexes.bloom().ok().flatten() {
            return local.should_prune(predicates);
        }
        self.remote_bloom_proves_absent(predicates)
    }

    /// Query the inverted index for matching row IDs given a set of
    /// equality predicates. Returns `None` if the inverted index is
    /// unavailable. Called inside `build_filter()` as the third stage.
    fn inverted_match_internal(
        &self,
        predicates: &[crate::segment_query::EqualityPredicate],
    ) -> Option<RoaringBitmap> {
        let idx = self.indexes.inverted().ok()??;
        let pred_refs: Vec<(&str, &str)> = predicates
            .iter()
            .map(|p| (p.column.as_str(), p.value.as_str()))
            .collect();
        idx.matching_rows(&pred_refs)
    }

    /// Query the range index for a specific column. Returns `None` if the
    /// range index is unavailable for this column. Called inside
    /// `build_filter()` for range predicate evaluation.
    fn range_match_internal(&self, column: &str) -> Option<Arc<crate::range_bitmap::RangeBitmap>> {
        self.indexes.range(column).ok().flatten()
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

        self.supports_prepared_star_counts(request)
            && crate::star_tree::serve::can_serve_star_tree(config, request)
    }

    /// The request this segment should serve through the star-tree, if any
    /// (FLA-106 per-segment vacuous-predicate elision).
    ///
    /// Returns the request as-is when it already qualifies for the
    /// star-tree, or a simplified copy with vacuously-true non-dimension
    /// range predicates removed when THAT qualifies. Returns `None` when the
    /// segment must answer the original request another way (cube or scan).
    ///
    /// Both [`Segment::can_use_index`] and [`Segment::query`] route through
    /// this method, so plan-time classification and execution always agree.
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
        let dims: HashSet<&str> = config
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

fn capture_index_directory(directory: &Path) -> (Option<String>, Option<Arc<std::fs::File>>) {
    let captured = (|| {
        let handle = std::fs::File::open(directory).ok()?;
        let metadata = handle.metadata().ok()?;
        let generation = index_metadata_generation(&metadata)?;
        if index_directory_generation(directory).as_ref() != Some(&generation) {
            return None;
        }
        Some((generation, Arc::new(handle)))
    })();
    captured.map_or((None, None), |(generation, handle)| {
        (Some(generation), Some(handle))
    })
}

fn index_directory_generation(directory: &Path) -> Option<String> {
    index_metadata_generation(&std::fs::metadata(directory).ok()?)
}

fn index_metadata_generation(metadata: &std::fs::Metadata) -> Option<String> {
    if !metadata.is_dir() {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        // The retained directory handle prevents inode reuse. Directory
        // timestamps change when sidecars are published or the generation is
        // renamed; individual index caches validate their own file identities.
        Some(format!("{}:{}", metadata.dev(), metadata.ino()))
    }
    #[cfg(not(unix))]
    {
        metadata
            .created()
            .ok()
            .map(|created| format!("{created:?}"))
    }
}

impl ParquetSegment {
    fn footer_proves_no_match(&self, request: &AggregationRequest) -> bool {
        // Footer-derived metadata belongs to the immutable remote object even
        // when a replica has no sidecar directory, or compaction replaced it.
        if self.stats_prove_no_match(request) {
            return true;
        }
        let predicates: Vec<_> = request
            .predicates
            .iter()
            .map(|predicate| (predicate.column.clone(), predicate.value.clone()))
            .collect();
        if self.remote_bloom_proves_absent(&predicates) {
            return true;
        }
        false
    }

    fn build_filter_snapshot(&self, request: &AggregationRequest) -> Option<Box<dyn IndexFilter>> {
        // 1. Stats pruning first — handles ALL predicate types (equality,
        //    range, exclusion). If stats prove no rows can match, return an
        //    empty filter immediately.
        if self.footer_proves_no_match(request) {
            return Some(Box::new(InvertedIndexFilter::new(RoaringBitmap::new())));
        }

        if !self.index_generation_matches() {
            return None;
        }

        // 2. Bloom pruning — handles equality predicates only. If bloom
        //    filters prove no equality predicate value exists, return an
        //    empty filter immediately. Gate the (multi-MB) bloom-filter load on
        //    column membership: a predicate column with no bloom filter can
        //    never be pruned by it, so loading the filter set is pure waste
        //    (FLA-119, same gate as can_prune).
        if !request.predicates.is_empty()
            && self
                .indexes
                .should_probe_bloom(request.predicates.iter().map(|p| p.column.as_str()))
        {
            let eq_pairs: Vec<(String, String)> = request
                .predicates
                .iter()
                .map(|p| (p.column.clone(), p.value.clone()))
                .collect();
            if self.bloom_proves_absent(&eq_pairs) {
                return Some(Box::new(InvertedIndexFilter::new(RoaringBitmap::new())));
            }
        }

        // 3. Collect available index filters into a composable set.
        let mut filters: Vec<Box<dyn IndexFilter>> = Vec::new();

        // FLA-129: check if bloom was available for the predicate columns.
        // We already ran the bloom check in step 2 — if bloom was available
        // but couldn't prune, the inverted probe is unlikely to help (the
        // value is likely present). If bloom was NOT available, the inverted
        // probe may still be valuable.
        // `bloom_columns_are_known()` guards against the conservative default
        // where `bloom_columns` is `None` (unknown) and `should_probe_bloom`
        // returns `true` for any predicate — in that case we must not skip the
        // inverted probe because we cannot confirm bloom is actually present.
        let bloom_was_available = !request.predicates.is_empty()
            && self.indexes.bloom_columns_are_known()
            && self
                .indexes
                .should_probe_bloom(request.predicates.iter().map(|p| p.column.as_str()));

        // 3a. Inverted index — for equality predicates. FLA-129 selectivity
        //     gate: when stats (step 1) and bloom (step 2) both indicate the
        //     value might be present (bloom IS available but couldn't prune),
        //     the inverted index is unlikely to produce a meaningful bitmap —
        //     skip the multi-MB load. If bloom is NOT available (column has no
        //     bloom filter), the inverted probe may still be valuable.
        if !bloom_was_available
            && !request.predicates.is_empty()
            && self
                .indexes
                .should_probe_inverted(request.predicates.iter().map(|p| p.column.as_str()))
            && let Some(matching_bitmap) = self.inverted_match_internal(&request.predicates)
        {
            filters.push(Box::new(InvertedIndexFilter::new(matching_bitmap)));
        }

        // 3b. Range index — for range predicates where the column has a
        //     range index on disk.
        for rp in &request.range_predicates {
            if let Some(range_bitmap) = self.range_match_internal(&rp.column) {
                let lower = rp.lower.as_ref().and_then(|v| v.parse::<i64>().ok());
                let upper = rp.upper.as_ref().and_then(|v| v.parse::<i64>().ok());
                filters.push(Box::new(RangeIndexFilter::new(
                    range_bitmap,
                    lower,
                    rp.lower_inclusive,
                    upper,
                    rp.upper_inclusive,
                )));
            }
        }

        // If no index filters were collected, signal no optimization.
        if filters.is_empty() {
            return None;
        }

        // 4. If this segment has a validity bitmap (upsert table), add it
        //    to the AND composition.
        if let Some(ref bitmap_lock) = self.valid_doc_ids {
            let valid_bitmap = match bitmap_lock.read() {
                Ok(guard) => guard.clone(),
                Err(e) => {
                    tracing::error!("valid_doc_ids lock poisoned in build_filter: {e}");
                    return None;
                }
            };
            filters.push(Box::new(ValidDocIdsFilter::new(valid_bitmap)));
        }

        // Compose all filters with AND.
        if filters.len() == 1 {
            filters.into_iter().next()
        } else {
            Some(Box::new(AndFilter::new(filters)))
        }
    }

    fn can_prune_snapshot(&self, request: &AggregationRequest) -> bool {
        // 1. Stats pruning — O(1) check against per-column min/max. ALWAYS
        //    runs: it is in-memory, free, and orthogonal to the star-tree
        //    (a value outside this segment's min/max is absent regardless of
        //    how the request is served).
        if self.footer_proves_no_match(request) {
            return true;
        }

        if !self.index_generation_matches() {
            return false;
        }

        // FLA-119 Fix C: when this segment can serve the request via its
        // star-tree, the star-tree itself serves AND prunes the equality
        // predicate during execution (its descent over the split dimensions
        // yields an empty result for an absent value), so loading the
        // multi-MB inverted/bloom index here to prune-probe yields NO
        // additional pruning — it is pure plan-time cost (the symptom this
        // ticket fixes: an equality on an inverted-indexed split dimension
        // loading every segment's inverted.idx during planning). Skip both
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

        // 2. Bloom pruning — O(1) per predicate hash probe.
        //    Gate the (potentially multi-MB) bloom-filter file load on whether
        //    any predicate column is actually covered by a bloom filter. A
        //    column with no bloom filter can never be pruned by it, so loading
        //    the filter set for such a predicate is pure waste (FLA-119).
        if !star_tree_servable
            && !request.predicates.is_empty()
            && self
                .indexes
                .should_probe_bloom(request.predicates.iter().map(|p| p.column.as_str()))
        {
            let eq_pairs: Vec<(String, String)> = request
                .predicates
                .iter()
                .map(|p| (p.column.clone(), p.value.clone()))
                .collect();
            if self.bloom_proves_absent(&eq_pairs) {
                return true;
            }
        }

        // FLA-129 selectivity gate: when stats and bloom both indicate the
        // value might be present (bloom IS available but couldn't prune),
        // the inverted probe is unlikely to add meaningful pruning. If bloom
        // is NOT available, the inverted probe may still be valuable.
        // `bloom_columns_are_known()` guards against the conservative default
        // where `bloom_columns` is `None` (unknown) and `should_probe_bloom`
        // returns `true` for any predicate — in that case we must not skip the
        // inverted probe because we cannot confirm bloom is actually present.
        let bloom_was_available = !star_tree_servable
            && !request.predicates.is_empty()
            && self.indexes.bloom_columns_are_known()
            && self
                .indexes
                .should_probe_bloom(request.predicates.iter().map(|p| p.column.as_str()));

        // 3. Inverted index — FLA-129 selectivity gate: skip the probe when
        //    bloom was available but couldn't prune (same logic as build_filter).
        //    If the bitmap is empty, no rows match the equality part. Since all
        //    filters are composed via AND, the final result is zero regardless
        //    of any range or exclusion predicates.
        //    Does NOT intersect with the validity bitmap — intentionally
        //    less precise than build_filter() but avoids O(dead-rows) cost.
        if !bloom_was_available
            && !star_tree_servable
            && !request.predicates.is_empty()
            && self
                .indexes
                .should_probe_inverted(request.predicates.iter().map(|p| p.column.as_str()))
            && let Some(bitmap) = self.inverted_match_internal(&request.predicates)
            && bitmap.is_empty()
        {
            return true;
        }

        false
    }
}

// ─── Tests ──────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use datafusion::prelude::*;
    use std::sync::Arc;

    use datafusion::arrow::array::{Array, AsArray, Int64Array};
    use datafusion::arrow::datatypes::DataType;
    use tempfile::TempDir;

    use super::*;
    use crate::segment::build_star_tree_for_segment;
    use crate::segment::write_segment;
    use crate::segment_query::EqualityPredicate;
    use crate::segment_query::ExclusionPredicate;
    use crate::segment_query::{AggFunction, AggregateExpr, RangePredicate};
    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

    #[test]
    fn local_iceberg_location_pins_actual_physical_generation() {
        let temporary = TempDir::new().unwrap();
        let physical = temporary.path().join("committed.parquet");
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            datafusion::arrow::datatypes::Field::new("id", DataType::Int64, false),
        ]));
        let batch = datafusion::arrow::record_batch::RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(
            std::fs::File::create(&physical).unwrap(),
            Arc::clone(&schema),
            None,
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let sidecars = temporary.path().join("sidecars");
        std::fs::create_dir(&sidecars).unwrap();
        let segment = ParquetSegment::with_index_cache_and_location(
            sidecars,
            schema,
            None,
            None,
            None,
            1,
            Arc::new(StarTreeIndexCache::new(0)),
            None,
            None,
            None,
            Some(physical.to_string_lossy().into_owned()),
            std::fs::metadata(&physical).unwrap().len(),
        );
        let lease = crate::file_lifetime::acquire_local_snapshot(&physical, |lease| {
            segment.validate_file_lease(lease)
        })
        .unwrap()
        .0;
        assert_eq!(segment.parquet_path().as_deref(), physical.to_str());
        std::fs::remove_file(&physical).unwrap();
        std::fs::write(&physical, b"replacement").unwrap();
        assert!(
            crate::file_lifetime::acquire_local_snapshot(&physical, |lease| {
                segment.validate_file_lease(lease)
            })
            .is_err()
        );
        assert!(lease.path().unwrap().exists());
    }

    #[cfg(unix)]
    #[test]
    fn retained_index_directory_handle_rejects_replacement_and_survives_clone() {
        let temporary = TempDir::new().expect("temporary directory");
        let directory = temporary.path().join("segment");
        std::fs::create_dir(&directory).expect("create sidecar directory");
        let segment = ParquetSegment::new(
            directory.clone(),
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            None,
            None,
            0,
        );
        assert!(segment.index_generation_matches());
        let captured = segment.index_generation.clone();
        let cloned = segment.clone();
        assert!(Arc::ptr_eq(
            segment
                .index_directory_handle
                .as_ref()
                .expect("captured handle"),
            cloned
                .index_directory_handle
                .as_ref()
                .expect("cloned handle"),
        ));

        let retired = temporary.path().join("retired");
        std::fs::rename(&directory, &retired).expect("retire directory");
        std::fs::remove_dir(&retired).expect("remove retired directory");
        std::fs::create_dir(&directory).expect("replace sidecar directory");
        drop(segment);

        let metadata = cloned
            .index_directory_handle
            .as_ref()
            .expect("retained directory handle")
            .metadata()
            .expect("read unlinked directory identity");
        assert_eq!(index_metadata_generation(&metadata), captured);
        assert_ne!(index_directory_generation(&directory), captured);
        assert!(!cloned.index_generation_matches());
        assert!(cloned.validate_index_generation().is_err());
    }

    #[test]
    fn absent_sidecar_directory_has_no_generation_handle() {
        let temporary = TempDir::new().expect("temporary directory");
        let (generation, handle) = capture_index_directory(&temporary.path().join("absent"));
        assert!(generation.is_none());
        assert!(handle.is_none());
    }

    async fn assert_s3_footer_reused(
        segment: &ParquetSegment,
        s3_url: &str,
        config: &crate::object_storage::ObjectStorageConfig,
    ) {
        let cached_footer = segment
            .segment_footer_metadata(Some((s3_url, config)))
            .await
            .expect("shared footer");

        // A direct footer fetch must return the SAME Arc — proving no re-read.
        let refetched = segment
            .segment_footer_metadata(Some((s3_url, config)))
            .await
            .expect("segment_footer_metadata should succeed");
        assert!(
            Arc::ptr_eq(&cached_footer, &refetched),
            "index metadata access must reuse the native provider footer cache"
        );
    }

    // ─── Test helpers ───────────────────────────────────────────────────

    /// Extract string values from an Arrow array that may be Utf8 or Utf8View.
    ///
    /// DataFusion v53 returns `Utf8View` (StringViewArray) for string columns
    /// when reading Parquet, while the star-tree path returns `Utf8` (StringArray).
    /// This helper normalizes both to `Vec<String>` for test comparisons.
    fn extract_string_values(array: &dyn Array) -> Vec<String> {
        match array.data_type() {
            DataType::Utf8 => {
                let arr = array.as_string::<i32>();
                (0..arr.len()).map(|i| arr.value(i).to_owned()).collect()
            }
            DataType::Utf8View => {
                let arr = array.as_string_view();
                (0..arr.len()).map(|i| arr.value(i).to_owned()).collect()
            }
            other => panic!("expected Utf8 or Utf8View string column, got {other}"),
        }
    }

    /// Extract i64 values from an Arrow array.
    fn extract_i64_values(array: &dyn Array) -> Vec<i64> {
        let arr = array
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("expected Int64Array");
        (0..arr.len()).map(|i| arr.value(i)).collect()
    }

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
    ) -> (TempDir, PathBuf, SchemaRef, Option<StarTreeConfig>) {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = write_test_csv(&csv_dir);

        let (schema, seg_meta) = write_segment(
            &csv_path, "cities", &data_dir, None, None, None, None, None, None,
        )
        .await
        .expect("write_segment should succeed");

        let segment_dir = data_dir.join("tables").join("cities").join(&seg_meta.id);

        let config = if with_star_tree {
            let config = test_star_tree_config();
            build_star_tree_for_segment(&segment_dir, &config, None)
                .await
                .expect("build star-tree should succeed");
            Some(config)
        } else {
            None
        };

        (tmp, segment_dir, schema, config)
    }

    // ─── can_use_index tests ────────────────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_true_when_index_exists_and_covers_request() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config, None, 0);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        assert!(
            segment.can_use_index(&request),
            "should return true when index exists and covers the request"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_false_without_config() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(true).await;
        // Create segment without star-tree config.
        let segment = ParquetSegment::new(segment_dir, schema, None, None, 0);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        assert!(
            !segment.can_use_index(&request),
            "should return false when no star-tree config"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_false_without_index_file() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;
        // Has config but no actual index file.
        let config = Some(test_star_tree_config());
        let segment = ParquetSegment::new(segment_dir, schema, config, None, 0);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        assert!(
            !segment.can_use_index(&request),
            "should return false when index file does not exist"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_false_for_uncovered_agg() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config, None, 0);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Max, // Not in our config.
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        assert!(
            !segment.can_use_index(&request),
            "should return false when aggregate function is not covered"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_false_for_uncovered_group_by() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config, None, 0);

        let request = AggregationRequest {
            group_by: vec!["population".to_owned()], // Not a dimension.
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        assert!(
            !segment.can_use_index(&request),
            "should return false when group-by column is not a dimension"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_false_for_uncovered_predicate() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config, None, 0);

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
        };

        assert!(
            !segment.can_use_index(&request),
            "should return false when predicate column is not a dimension"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_true_for_dimension_range_predicate() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config, None, 0);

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
        };

        assert!(
            segment.can_use_index(&request),
            "range predicate on dimension column should allow star-tree"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_false_for_non_dimension_range_predicate() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config, None, 0);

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
        };

        assert!(
            !segment.can_use_index(&request),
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
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_elides_vacuous_non_dimension_range_predicate() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config, None, 0);

        assert!(
            segment.can_use_index(&vacuous_range_request()),
            "a range predicate proven vacuous by column stats must be elided, \
             making the segment star-tree eligible (FLA-106)"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn elided_vacuous_range_query_matches_scan_results() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        let star_tree_segment =
            ParquetSegment::new(segment_dir.clone(), Arc::clone(&schema), config, None, 0);
        // Same data, no star-tree config → forced raw scan with the raw
        // predicate: the index-independent ground truth.
        let scan_segment = ParquetSegment::new(segment_dir, schema, None, None, 0);

        let request = vacuous_range_request();
        assert!(
            star_tree_segment.can_use_index(&request),
            "precondition: the star-tree segment must elide and use the index"
        );
        assert!(!scan_segment.can_use_index(&request));

        let extract = |batch: RecordBatch| {
            let countries = extract_string_values(batch.column(0).as_ref());
            let sums = extract_i64_values(batch.column(1).as_ref());
            let mut rows: Vec<(String, i64)> = countries.into_iter().zip(sums).collect();
            rows.sort_by(|a, b| a.0.cmp(&b.0));
            rows
        };

        let indexed = extract(star_tree_segment.query(&request).expect("star-tree query"));
        let scanned = extract(scan_segment.query(&request).expect("scan query"));

        assert_eq!(
            indexed, scanned,
            "elided star-tree results must equal raw-scan results"
        );
        assert_eq!(
            indexed,
            vec![
                ("DE".to_owned(), 5_200_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 14_700_000),
            ],
            "vacuous bound filters nothing — all rows aggregate"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn vacuous_predicate_never_bypasses_invalidated_rows_gate() {
        // FLA-106 hard requirement: elision must NEVER route a segment with
        // invalidated rows to the star-tree (whose pre-aggregations include
        // the dead rows) — the FLA-96 bug class.
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        let mut bitmap = RoaringBitmap::new();
        for i in 0..6 {
            bitmap.insert(i);
        }
        bitmap.remove(4); // Invalidate row 4 (Munich, DE, 1,500,000).

        let segment = ParquetSegment::new(segment_dir, schema, config, Some(bitmap), 0);

        let request = vacuous_range_request();
        assert!(
            !segment.can_use_index(&request),
            "segment with invalidated rows must NOT use the star-tree even \
             when the range predicate is vacuous"
        );

        // And the answer must come from the bitmap-filtered scan: DE loses
        // Munich. A star-tree answer would report DE = 5,200,000.
        let batch = segment.query(&request).expect("query should succeed");
        let countries = extract_string_values(batch.column(0).as_ref());
        let sums = extract_i64_values(batch.column(1).as_ref());
        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(sums).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 3_700_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 14_700_000),
            ],
            "invalidated row (Munich) must be excluded — star-tree leak detected"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn partially_vacuous_request_keeps_raw_scan() {
        // One vacuous + one binding non-dimension range predicate: the
        // segment cannot serve the binding one from the star-tree, so the
        // WHOLE request must stay on the scan path with ALL raw predicates.
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config, None, 0);

        let mut request = vacuous_range_request();
        request.range_predicates.push(RangePredicate {
            column: "population".to_owned(),
            lower: None,
            lower_inclusive: false,
            upper: Some("5000000".to_owned()), // binds: max is 14M
            upper_inclusive: true,
        });

        assert!(
            !segment.can_use_index(&request),
            "a binding non-dimension range predicate must keep the segment \
             on the scan path even when another predicate is vacuous"
        );

        // Scan must apply BOTH raw predicates: population <= 5M keeps
        // LA (4M), Chicago (2.7M), Berlin (3.7M), Munich (1.5M).
        let batch = segment.query(&request).expect("query should succeed");
        let countries = extract_string_values(batch.column(0).as_ref());
        let sums = extract_i64_values(batch.column(1).as_ref());
        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(sums).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            rows,
            vec![("DE".to_owned(), 5_200_000), ("US".to_owned(), 6_700_000)],
            "raw predicates must still filter on the scan path"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn elision_preserves_dimension_range_predicates() {
        // A dimension range predicate (served exactly by star-tree range
        // traversal) combined with a vacuous non-dimension one: elision
        // drops only the vacuous predicate and the dimension filter must
        // still apply.
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config, None, 0);

        let mut request = vacuous_range_request();
        request.range_predicates.push(RangePredicate {
            column: "country".to_owned(),
            lower: Some("JP".to_owned()),
            lower_inclusive: true,
            upper: None,
            upper_inclusive: false,
        });

        assert!(
            segment.can_use_index(&request),
            "dimension range + vacuous non-dimension range must elide to a \
             star-tree-eligible request"
        );

        let batch = segment.query(&request).expect("query should succeed");
        let countries = extract_string_values(batch.column(0).as_ref());
        let sums = extract_i64_values(batch.column(1).as_ref());
        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(sums).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            rows,
            vec![("JP".to_owned(), 14_000_000), ("US".to_owned(), 14_700_000)],
            "the retained dimension range predicate (country >= 'JP') must \
             still filter star-tree results"
        );
    }

    // ─── Exclusion predicate tests ─────────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_true_for_dimension_exclusion_predicate() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config, None, 0);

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
        };

        assert!(
            segment.can_use_index(&request),
            "exclusion predicate on dimension column should allow star-tree"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_false_for_non_dimension_exclusion_predicate() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config, None, 0);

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
        };

        assert!(
            !segment.can_use_index(&request),
            "exclusion predicate on non-dimension column must not use star-tree"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_and_scan_return_same_results_with_exclusion() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        let star_tree_segment =
            ParquetSegment::new(segment_dir.clone(), Arc::clone(&schema), config, None, 0);
        let scan_segment = ParquetSegment::new(segment_dir, schema, None, None, 0);

        // Exclude DE — the dashboard use case of filtering out empty strings
        // or specific values.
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
        };

        assert!(
            star_tree_segment.can_use_index(&request),
            "star-tree segment should use index for dimension exclusion"
        );
        assert!(
            !scan_segment.can_use_index(&request),
            "scan segment should not use index"
        );

        let star_tree_result = star_tree_segment
            .query(&request)
            .expect("star-tree query should succeed");
        let scan_result = scan_segment
            .query(&request)
            .expect("scan query should succeed");

        assert_eq!(
            star_tree_result.num_rows(),
            scan_result.num_rows(),
            "both paths should return the same number of rows"
        );

        let star_tree_rows = extract_sorted_string_i64(&star_tree_result);
        let scan_rows = extract_sorted_string_i64(&scan_result);

        // DE excluded: only JP (14,000,000) and US (14,700,000) remain.
        assert_eq!(
            star_tree_rows, scan_rows,
            "star-tree and scan paths should return identical data with exclusion"
        );
        assert_eq!(
            star_tree_rows,
            vec![("JP".to_owned(), 14_000_000), ("US".to_owned(), 14_700_000),],
            "exclusion of DE should leave only JP and US"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_via_scan_with_exclusion_predicate() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;
        // No star-tree config — forces scan path.
        let segment = ParquetSegment::new(segment_dir, schema, None, None, 0);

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
                values: vec!["US".to_owned(), "JP".to_owned()],
            }],
        };

        assert!(
            !segment.can_use_index(&request),
            "scan segment should not use index"
        );

        let result = segment.query(&request).expect("query should succeed");

        let countries = extract_string_values(result.column(0).as_ref());
        let pops = extract_i64_values(result.column(1).as_ref());

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(pops).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        // US and JP excluded: only DE (5,200,000) remains.
        assert_eq!(
            rows,
            vec![("DE".to_owned(), 5_200_000)],
            "exclusion of US and JP should leave only DE via scan path"
        );
    }

    // ─── Star-tree query path tests ─────────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_via_star_tree_returns_correct_group_by_country() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config, None, 0);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let result = segment.query(&request).expect("query should succeed");

        assert!(
            segment.can_use_index(&request),
            "this query should use the star-tree index"
        );

        // Should return 3 rows (DE, JP, US).
        assert_eq!(
            result.num_rows(),
            3,
            "GROUP BY country should return 3 rows"
        );
        assert_eq!(
            result.num_columns(),
            2,
            "should have 2 columns (country, population_SUM)"
        );

        let countries = extract_string_values(result.column(0).as_ref());
        let pops = extract_i64_values(result.column(1).as_ref());

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(pops).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 5_200_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 14_700_000),
            ],
            "per-country population sums should be correct via star-tree"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_via_star_tree_with_predicate() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        let segment = ParquetSegment::new(segment_dir, schema, config, None, 0);

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![EqualityPredicate {
                column: "country".to_owned(),
                value: "US".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let result = segment.query(&request).expect("query should succeed");

        assert_eq!(result.num_rows(), 1, "should return a single row");
        let pops = extract_i64_values(result.column(0).as_ref());
        assert_eq!(
            pops[0], 14_700_000,
            "US total population should be 14,700,000"
        );
    }

    // ─── Parquet scan fallback tests ────────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_via_scan_returns_correct_group_by_country() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;
        // No star-tree config — forces scan path.
        let segment = ParquetSegment::new(segment_dir, schema, None, None, 0);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        assert!(
            !segment.can_use_index(&request),
            "this query should NOT use the star-tree index"
        );

        let result = segment.query(&request).expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            3,
            "GROUP BY country should return 3 rows via scan"
        );

        let countries = extract_string_values(result.column(0).as_ref());
        let pops = extract_i64_values(result.column(1).as_ref());

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(pops).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 5_200_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 14_700_000),
            ],
            "per-country population sums should be correct via Parquet scan"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_via_scan_with_predicate() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;
        let segment = ParquetSegment::new(segment_dir, schema, None, None, 0);

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![EqualityPredicate {
                column: "country".to_owned(),
                value: "US".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let result = segment.query(&request).expect("query should succeed");

        assert_eq!(result.num_rows(), 1, "should return a single row");
        let pops = extract_i64_values(result.column(0).as_ref());
        assert_eq!(
            pops[0], 14_700_000,
            "US total population should be 14,700,000 via scan"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_via_scan_count_star() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;
        let segment = ParquetSegment::new(segment_dir, schema, None, None, 0);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let result = segment.query(&request).expect("query should succeed");

        assert_eq!(result.num_rows(), 3, "should return 3 rows");

        let countries = extract_string_values(result.column(0).as_ref());
        let counts = extract_i64_values(result.column(1).as_ref());

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(counts).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 2),
                ("JP".to_owned(), 1),
                ("US".to_owned(), 3),
            ],
            "COUNT(*) per country should match"
        );
    }

    // ─── FLA-112 Gap #1: S3 no-bitmap scan footer caching ───────────────

    /// FLA-112 Gap #1: the no-bitmap S3 scan path must load the Parquet footer
    /// exactly once (through the per-segment `parquet_metadata` `OnceLock`)
    /// rather than re-reading it from object storage on every query.
    ///
    /// Before the fix this branch called `ctx.register_parquet(s3://…)`, which
    /// never touched `segment_footer_metadata` — so the `OnceLock` stayed empty
    /// and `DataFusion` re-read the footer per query. After the fix the branch
    /// fetches the footer via `segment_footer_metadata` (populating the
    /// `OnceLock`) and hands it to a `PreloadedMetadataReaderFactory`. We assert
    /// the `OnceLock` is populated after the first query (which the old code
    /// path never did), that a direct `segment_footer_metadata` call returns the
    /// SAME cached `Arc` (no re-fetch), and that two queries return identical
    /// correct results.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn s3_no_bitmap_scan_loads_footer_once() {
        use object_store::ObjectStoreExt;
        use object_store::path::Path as ObjPath;

        // Write a segment locally so we have real parquet bytes to publish.
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;
        let local_parquet = segment_dir.join("data.parquet");
        let bytes = std::fs::read(&local_parquet).expect("read segment parquet bytes");
        let file_size = bytes.len() as u64;

        // Unique bucket → isolated in-memory store for this test.
        let bucket = format!("fla112-gap1-{}", ulid::Ulid::new());
        let object_key = "tables/cities/seg/data.parquet";
        let s3_url = format!("s3://{bucket}/{object_key}");
        let config = Arc::new(crate::object_storage::ObjectStorageConfig {
            endpoint: crate::object_storage::IN_MEMORY_ENDPOINT.to_owned(),
            bucket: bucket.clone(),
            access_key_id: "test".to_owned(),
            secret_access_key: "test".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: true,
        });

        // Publish the bytes into the shared in-memory store the production path
        // resolves via build_object_store(config).
        let store = crate::object_storage::build_object_store(&config).expect("build store");
        store
            .put(&ObjPath::from(object_key), bytes.into())
            .await
            .expect("put parquet bytes");

        // S3-backed segment, NO validity bitmap → exercises the no-bitmap branch.
        let segment = ParquetSegment::with_index_cache_and_location(
            segment_dir,
            Arc::clone(&schema),
            None,
            None,
            None,
            6,
            Arc::new(crate::index_cache::StarTreeIndexCache::new(usize::MAX)),
            None,
            None,
            None,
            Some(s3_url.clone()),
            file_size,
        )
        .with_object_store_config(Arc::clone(&config));

        assert!(
            segment.parquet_metadata.get().is_none(),
            "footer must not be loaded before any query"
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
        };

        // First query — the no-bitmap S3 branch must fetch + cache the footer.
        let result1 = segment
            .query_via_scan_async(&request)
            .await
            .expect("first S3 scan query should succeed");
        assert_eq!(
            segment.native_scan_count(),
            1,
            "raw fallback must plan through SegmentTable"
        );
        assert_eq!(
            segment.metadata_cache.miss_count(),
            1,
            "shared provider caches footer once"
        );
        assert_s3_footer_reused(&segment, &s3_url, &config).await;

        // Second query — results must be identical (footer still served once).
        let result2 = segment
            .query_via_scan_async(&request)
            .await
            .expect("second S3 scan query should succeed");

        assert_eq!(
            segment.native_scan_count(),
            2,
            "both raw fallbacks must use the native provider"
        );
        assert_eq!(
            segment.metadata_cache.miss_count(),
            1,
            "warm fallback must reuse shared footer"
        );
        let rows1 = extract_sorted_string_i64(&result1);
        let rows2 = extract_sorted_string_i64(&result2);
        assert_eq!(
            rows1,
            vec![
                ("DE".to_owned(), 5_200_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 14_700_000),
            ],
            "S3 scan must return correct per-country sums"
        );
        assert_eq!(
            rows1, rows2,
            "both S3 scan queries must return identical rows"
        );
    }

    // ─── Both paths return same values ──────────────────────────────────

    /// Extract sorted `(String, i64)` rows from a batch with a string column
    /// at index 0 and an i64 column at index 1. Handles both Utf8 and Utf8View.
    fn extract_sorted_string_i64(batch: &RecordBatch) -> Vec<(String, i64)> {
        let strings = extract_string_values(batch.column(0).as_ref());
        let values = extract_i64_values(batch.column(1).as_ref());
        let mut rows: Vec<(String, i64)> = strings.into_iter().zip(values).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        rows
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_and_scan_return_same_results() {
        // Set up segment WITH star-tree index.
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        let star_tree_segment =
            ParquetSegment::new(segment_dir.clone(), Arc::clone(&schema), config, None, 0);
        let scan_segment = ParquetSegment::new(segment_dir, schema, None, None, 0);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        assert!(
            star_tree_segment.can_use_index(&request),
            "star-tree segment should use index"
        );
        assert!(
            !scan_segment.can_use_index(&request),
            "scan segment should not use index"
        );

        let star_tree_result = star_tree_segment
            .query(&request)
            .expect("star-tree query should succeed");
        let scan_result = scan_segment
            .query(&request)
            .expect("scan query should succeed");

        // Both should return the same number of rows.
        assert_eq!(
            star_tree_result.num_rows(),
            scan_result.num_rows(),
            "both paths should return the same number of rows"
        );

        // Both should return the same number of columns.
        assert_eq!(
            star_tree_result.num_columns(),
            scan_result.num_columns(),
            "both paths should return the same number of columns"
        );

        let star_tree_rows = extract_sorted_string_i64(&star_tree_result);
        let scan_rows = extract_sorted_string_i64(&scan_result);

        assert_eq!(
            star_tree_rows, scan_rows,
            "star-tree and scan paths should return identical data"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_and_scan_return_same_results_with_predicate() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        let star_tree_segment =
            ParquetSegment::new(segment_dir.clone(), Arc::clone(&schema), config, None, 0);
        let scan_segment = ParquetSegment::new(segment_dir, schema, None, None, 0);

        let request = AggregationRequest {
            group_by: vec!["city".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![EqualityPredicate {
                column: "country".to_owned(),
                value: "US".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let star_tree_result = star_tree_segment
            .query(&request)
            .expect("star-tree query should succeed");
        let scan_result = scan_segment
            .query(&request)
            .expect("scan query should succeed");

        assert_eq!(
            star_tree_result.num_rows(),
            scan_result.num_rows(),
            "both paths should return same row count"
        );

        let star_tree_rows = extract_sorted_string_i64(&star_tree_result);
        let scan_rows = extract_sorted_string_i64(&scan_result);

        assert_eq!(
            star_tree_rows, scan_rows,
            "star-tree and scan should return identical filtered results"
        );
    }

    // ─── Total aggregation (no group-by) same results ───────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_and_scan_return_same_total() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        let star_tree_segment =
            ParquetSegment::new(segment_dir.clone(), Arc::clone(&schema), config, None, 0);
        let scan_segment = ParquetSegment::new(segment_dir, schema, None, None, 0);

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![
                AggregateExpr {
                    column: "population".to_owned(),
                    function: AggFunction::Sum,
                },
                AggregateExpr {
                    column: "*".to_owned(),
                    function: AggFunction::Count,
                },
            ],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let star_result = star_tree_segment
            .query(&request)
            .expect("star-tree total query should succeed");
        let scan_result = scan_segment
            .query(&request)
            .expect("scan total query should succeed");

        assert_eq!(star_result.num_rows(), 1, "star-tree should return 1 row");
        assert_eq!(scan_result.num_rows(), 1, "scan should return 1 row");

        // Compare population sum.
        let star_pop = extract_i64_values(star_result.column(0).as_ref());
        let scan_pop = extract_i64_values(scan_result.column(0).as_ref());

        assert_eq!(
            star_pop[0], scan_pop[0],
            "total population sum should match between star-tree and scan"
        );
        assert_eq!(
            star_pop[0], 33_900_000,
            "total population should be 33,900,000"
        );

        // Compare count.
        let star_count = extract_i64_values(star_result.column(1).as_ref());
        let scan_count = extract_i64_values(scan_result.column(1).as_ref());

        assert_eq!(
            star_count[0], scan_count[0],
            "total count should match between star-tree and scan"
        );
        assert_eq!(star_count[0], 6, "total count should be 6");
    }

    // ─── Validity bitmap tests ─────────────────────────────────────────

    #[test]
    fn load_bitmap_returns_none_when_file_absent() {
        let tmp = TempDir::new().expect("create temp dir");
        let segment_dir = tmp.path().join("seg_002");
        std::fs::create_dir_all(&segment_dir).expect("create segment dir");

        let loaded = ParquetSegment::load_bitmap(&segment_dir).expect("load_bitmap should succeed");
        assert!(
            loaded.is_none(),
            "load_bitmap should return None when no bitmap file exists"
        );
    }

    #[test]
    fn reader_publication_snapshot_retains_old_validity_generation() {
        let segment = ParquetSegment::new(
            PathBuf::from("/tmp/fake"),
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            None,
            Some((0..10).collect()),
            10,
        );
        let old = segment.publication_snapshot().unwrap();
        segment
            .valid_doc_ids
            .as_ref()
            .unwrap()
            .write()
            .unwrap()
            .remove(5);
        assert_eq!(old.valid_doc_ids_snapshot().unwrap().len(), 10);
        assert_eq!(segment.valid_doc_ids_snapshot().unwrap().len(), 9);
        assert!(!old.has_invalidated_rows());
        assert!(old.index_has_invalidated_rows());
        assert!(segment.has_invalidated_rows());
        // A second snapshot must retain the original authority, rather than
        // replacing it with the first snapshot's frozen all-live bitmap.
        let nested = old.publication_snapshot().unwrap();
        assert_eq!(nested.valid_doc_ids_snapshot().unwrap().len(), 10);
        assert!(nested.index_has_invalidated_rows());
    }

    #[test]
    fn has_invalidated_rows_returns_false_for_append_only() {
        let segment = ParquetSegment::new(
            PathBuf::from("/tmp/fake"),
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
            Arc::new(datafusion::arrow::datatypes::Schema::empty()),
            None,
            Some((0..9).collect()),
            10,
        );
        assert!(segment.has_invalidated_rows());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_false_when_bitmap_has_invalidated_rows() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        // Create a bitmap with all 6 rows valid, then invalidate one.
        let mut bitmap = RoaringBitmap::new();
        for i in 0..6 {
            bitmap.insert(i);
        }
        bitmap.remove(2); // Invalidate row 2 (Chicago).

        let segment = ParquetSegment::new(segment_dir, schema, config, Some(bitmap), 0);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        assert!(
            !segment.can_use_index(&request),
            "can_use_index should return false when bitmap has invalidated rows, \
             because star-tree pre-aggregations include the deleted rows"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_use_index_returns_true_when_bitmap_is_full() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        // All 6 rows valid — no invalidations.
        let mut bitmap = RoaringBitmap::new();
        for i in 0..6 {
            bitmap.insert(i);
        }

        let segment = ParquetSegment::new(segment_dir, schema, config, Some(bitmap), 0);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        assert!(
            segment.can_use_index(&request),
            "can_use_index should return true when bitmap has no invalidated rows"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_filters_invalidated_rows_via_bitmap() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;

        // CSV data (6 rows):
        //   0: NYC,US,8000000
        //   1: LA,US,4000000
        //   2: Chicago,US,2700000
        //   3: Berlin,DE,3700000
        //   4: Munich,DE,1500000
        //   5: Tokyo,JP,14000000
        //
        // Invalidate rows 1 (LA) and 4 (Munich).
        let mut bitmap = RoaringBitmap::new();
        for i in 0..6 {
            bitmap.insert(i);
        }
        bitmap.remove(1); // LA, US, 4000000
        bitmap.remove(4); // Munich, DE, 1500000

        let segment = ParquetSegment::new(segment_dir, schema, None, Some(bitmap), 0);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let result = segment.query(&request).expect("query should succeed");

        let countries = extract_string_values(result.column(0).as_ref());
        let pops = extract_i64_values(result.column(1).as_ref());

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(pops).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        // DE: only Berlin (3,700,000) — Munich was invalidated
        // JP: Tokyo (14,000,000) — untouched
        // US: NYC (8,000,000) + Chicago (2,700,000) = 10,700,000 — LA was invalidated
        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 3_700_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 10_700_000),
            ],
            "query results should exclude invalidated rows (LA and Munich)"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_with_bitmap_count_star_excludes_invalidated() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;

        // Invalidate rows 0 (NYC) and 5 (Tokyo).
        let mut bitmap = RoaringBitmap::new();
        for i in 0..6 {
            bitmap.insert(i);
        }
        bitmap.remove(0); // NYC
        bitmap.remove(5); // Tokyo

        let segment = ParquetSegment::new(segment_dir, schema, None, Some(bitmap), 0);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let result = segment.query(&request).expect("query should succeed");

        let countries = extract_string_values(result.column(0).as_ref());
        let counts = extract_i64_values(result.column(1).as_ref());

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(counts).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        // DE: Berlin + Munich = 2 (untouched)
        // US: LA + Chicago = 2 (NYC was invalidated)
        // JP: 0 (Tokyo was invalidated, so JP group may not appear)
        assert_eq!(
            rows,
            vec![("DE".to_owned(), 2), ("US".to_owned(), 2),],
            "COUNT(*) should exclude invalidated rows and drop empty groups"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_with_no_bitmap_returns_all_rows() {
        // Verify append-only (no bitmap) path is unaffected by bitmap changes.
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;

        let segment = ParquetSegment::new(segment_dir, schema, None, None, 0);

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let result = segment.query(&request).expect("query should succeed");
        let counts = extract_i64_values(result.column(0).as_ref());

        assert_eq!(counts[0], 6, "append-only segment should return all 6 rows");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_with_bitmap_and_invalidation_falls_back_to_scan() {
        // When bitmap has invalidated rows, even with star-tree, it should
        // fall back to scan and produce correct filtered results.
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        let mut bitmap = RoaringBitmap::new();
        for i in 0..6 {
            bitmap.insert(i);
        }
        bitmap.remove(3); // Invalidate Berlin (DE, 3700000).

        let segment = ParquetSegment::new(segment_dir, schema, config, Some(bitmap), 0);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        // Should NOT use index because bitmap has invalidated rows.
        assert!(
            !segment.can_use_index(&request),
            "should fall back to scan when bitmap has invalidated rows"
        );

        let result = segment.query(&request).expect("query should succeed");

        let countries = extract_string_values(result.column(0).as_ref());
        let pops = extract_i64_values(result.column(1).as_ref());

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(pops).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        // DE: only Munich (1,500,000) — Berlin was invalidated
        // JP: Tokyo (14,000,000) — untouched
        // US: NYC + LA + Chicago = 14,700,000 — untouched
        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 1_500_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 14_700_000),
            ],
            "scan with invalidated bitmap should exclude Berlin"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn hll_scan_with_bitmap_applies_both_bitmap_and_predicate() {
        // The bitmap branch of the scan path must filter HLL input by the
        // validity bitmap AND the query predicates. The bug: only the bitmap
        // was applied, so the sketch covered every valid row in the segment.
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        let mut bitmap = RoaringBitmap::new();
        for i in 0..6 {
            bitmap.insert(i);
        }
        bitmap.remove(0); // Invalidate NYC (US).

        let segment = ParquetSegment::new(segment_dir, schema, config, Some(bitmap), 0);

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "city".to_owned(),
                function: AggFunction::DistinctCountHll,
            }],
            predicates: vec![EqualityPredicate {
                column: "country".to_owned(),
                value: "US".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        // Invalidated rows force the scan path — this query provably
        // exercises the bitmap branch of `query_via_scan_async`.
        assert!(
            !segment.can_use_index(&request),
            "invalidated rows must force the scan path"
        );

        let result = segment.query(&request).expect("query should succeed");

        let sketches = result
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::BinaryArray>()
            .expect("Binary HLL sketch column");
        let hll =
            crate::hll::HyperLogLog::deserialize(sketches.value(0)).expect("deserialize sketch");

        // Valid US rows: LA + Chicago (NYC invalidated). The buggy sketch
        // covered all 5 valid rows regardless of the country predicate.
        assert_eq!(
            hll.count(),
            2,
            "sketch must cover only valid rows matching country='US'"
        );
    }

    // ─── Cube index helper ─────────────────────────────────────────────

    use crate::cube_index::builder::CubeIndexBuilder;

    async fn build_cube_for_segment(segment_dir: &std::path::Path, config: &StarTreeConfig) {
        let parquet_path = segment_dir.join("data.parquet");
        let ctx = SessionContext::new();
        let batches = ctx
            .read_parquet(
                parquet_path.to_str().unwrap(),
                ParquetReadOptions::default(),
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let cube_batch = CubeIndexBuilder::build(&batches, config).unwrap();

        let cube_path = segment_dir.join(crate::cube_index::CUBE_INDEX_FILENAME);
        let file = std::fs::File::create(&cube_path).unwrap();
        let mut writer =
            datafusion::parquet::arrow::ArrowWriter::try_new(file, cube_batch.schema(), None)
                .unwrap();
        writer.write(&cube_batch).unwrap();
        writer.close().unwrap();
    }

    async fn setup_cube_segment() -> (TempDir, PathBuf, SchemaRef, StarTreeConfig) {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = write_test_csv(&csv_dir);

        let (schema, seg_meta) = write_segment(
            &csv_path, "cities", &data_dir, None, None, None, None, None, None,
        )
        .await
        .expect("write_segment should succeed");

        let segment_dir = data_dir.join("tables").join("cities").join(&seg_meta.id);
        let config = test_star_tree_config();

        build_cube_for_segment(&segment_dir, &config).await;

        (tmp, segment_dir, schema, config)
    }

    // ─── Cube index query tests ────────────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cube_can_use_index_returns_true_when_covered() {
        let (_tmp, segment_dir, schema, config) = setup_cube_segment().await;
        let segment =
            ParquetSegment::with_cube_config(segment_dir, schema, None, Some(config), None, 0);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        assert!(
            segment.can_use_index(&request),
            "should use cube index when it covers the request"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cube_query_group_by_country() {
        let (_tmp, segment_dir, schema, config) = setup_cube_segment().await;
        let segment =
            ParquetSegment::with_cube_config(segment_dir, schema, None, Some(config), None, 0);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let result = segment.query(&request).expect("cube query should succeed");

        assert_eq!(result.num_rows(), 3, "should return 3 countries");

        let countries = extract_string_values(result.column(0).as_ref());
        let pops = extract_i64_values(result.column(1).as_ref());

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(pops).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 5_200_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 14_700_000),
            ],
            "cube query GROUP BY country should return correct results"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cube_query_with_predicate() {
        let (_tmp, segment_dir, schema, config) = setup_cube_segment().await;
        let segment =
            ParquetSegment::with_cube_config(segment_dir, schema, None, Some(config), None, 0);

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![EqualityPredicate {
                column: "country".to_owned(),
                value: "US".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let result = segment.query(&request).expect("cube query should succeed");

        assert_eq!(result.num_rows(), 1, "should return a single row");
        let pops = extract_i64_values(result.column(0).as_ref());
        assert_eq!(
            pops[0], 14_700_000,
            "US total population should be 14,700,000"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cube_query_total() {
        let (_tmp, segment_dir, schema, config) = setup_cube_segment().await;
        let segment =
            ParquetSegment::with_cube_config(segment_dir, schema, None, Some(config), None, 0);

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![
                AggregateExpr {
                    column: "population".to_owned(),
                    function: AggFunction::Sum,
                },
                AggregateExpr {
                    column: "*".to_owned(),
                    function: AggFunction::Count,
                },
            ],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let result = segment.query(&request).expect("cube query should succeed");

        assert_eq!(result.num_rows(), 1, "should return 1 row");
        let pops = extract_i64_values(result.column(0).as_ref());
        let counts = extract_i64_values(result.column(1).as_ref());

        assert_eq!(pops[0], 33_900_000, "total population should be 33,900,000");
        assert_eq!(counts[0], 6, "total count should be 6");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cube_count_star_group_by() {
        let (_tmp, segment_dir, schema, config) = setup_cube_segment().await;
        let segment =
            ParquetSegment::with_cube_config(segment_dir, schema, None, Some(config), None, 0);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let result = segment.query(&request).expect("cube query should succeed");

        let countries = extract_string_values(result.column(0).as_ref());
        let counts = extract_i64_values(result.column(1).as_ref());

        let mut rows: Vec<(String, i64)> = countries.into_iter().zip(counts).collect();
        rows.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 2),
                ("JP".to_owned(), 1),
                ("US".to_owned(), 3),
            ],
            "cube COUNT(*) GROUP BY country should match"
        );
    }

    // ─── Cube vs star-tree cross-validation ────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cube_and_star_tree_return_same_group_by_results() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        // Build cube index alongside the star-tree
        build_cube_for_segment(&segment_dir, config.as_ref().unwrap()).await;

        let star_tree_segment = ParquetSegment::new(
            segment_dir.clone(),
            Arc::clone(&schema),
            config.clone(),
            None,
            0,
        );
        let cube_segment =
            ParquetSegment::with_cube_config(segment_dir, schema, None, config, None, 0);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let star_result = star_tree_segment.query(&request).expect("star-tree query");
        let cube_result = cube_segment.query(&request).expect("cube query");

        let star_rows = extract_sorted_string_i64(&star_result);
        let cube_rows = extract_sorted_string_i64(&cube_result);

        assert_eq!(
            star_rows, cube_rows,
            "star-tree and cube should return identical GROUP BY results"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cube_and_star_tree_return_same_total() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        build_cube_for_segment(&segment_dir, config.as_ref().unwrap()).await;

        let star_tree_segment = ParquetSegment::new(
            segment_dir.clone(),
            Arc::clone(&schema),
            config.clone(),
            None,
            0,
        );
        let cube_segment =
            ParquetSegment::with_cube_config(segment_dir, schema, None, config, None, 0);

        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![
                AggregateExpr {
                    column: "population".to_owned(),
                    function: AggFunction::Sum,
                },
                AggregateExpr {
                    column: "*".to_owned(),
                    function: AggFunction::Count,
                },
            ],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let star_result = star_tree_segment.query(&request).expect("star-tree query");
        let cube_result = cube_segment.query(&request).expect("cube query");

        let star_pop = extract_i64_values(star_result.column(0).as_ref());
        let cube_pop = extract_i64_values(cube_result.column(0).as_ref());
        assert_eq!(
            star_pop[0], cube_pop[0],
            "total population should match between star-tree and cube"
        );

        let star_count = extract_i64_values(star_result.column(1).as_ref());
        let cube_count = extract_i64_values(cube_result.column(1).as_ref());
        assert_eq!(
            star_count[0], cube_count[0],
            "total count should match between star-tree and cube"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cube_and_star_tree_return_same_filtered_results() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        build_cube_for_segment(&segment_dir, config.as_ref().unwrap()).await;

        let star_tree_segment = ParquetSegment::new(
            segment_dir.clone(),
            Arc::clone(&schema),
            config.clone(),
            None,
            0,
        );
        let cube_segment =
            ParquetSegment::with_cube_config(segment_dir, schema, None, config, None, 0);

        let request = AggregationRequest {
            group_by: vec!["city".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![EqualityPredicate {
                column: "country".to_owned(),
                value: "US".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let star_result = star_tree_segment.query(&request).expect("star-tree query");
        let cube_result = cube_segment.query(&request).expect("cube query");

        let star_rows = extract_sorted_string_i64(&star_result);
        let cube_rows = extract_sorted_string_i64(&cube_result);

        assert_eq!(
            star_rows, cube_rows,
            "star-tree and cube should return identical filtered results"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_preferred_over_cube_when_both_available() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;
        build_cube_for_segment(&segment_dir, config.as_ref().unwrap()).await;

        let segment =
            ParquetSegment::with_cube_config(segment_dir, schema, config.clone(), config, None, 0);

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        assert!(
            segment.can_use_star_tree(&request),
            "star-tree should be available"
        );
        assert!(
            segment.can_use_cube_index(&request),
            "cube should be available"
        );
        assert!(
            segment.can_use_index(&request),
            "should be able to use index"
        );

        let result = segment.query(&request).expect("query should succeed");
        let rows = extract_sorted_string_i64(&result);
        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 5_200_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 14_700_000),
            ],
            "should return correct results regardless of which index is used"
        );
    }

    // ─── Lazy-loaded (index cache) tests ──────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn lazy_loaded_segment_uses_star_tree_on_query() {
        let (_tmp, segment_dir, schema, config) = setup_segment(true).await;

        let cache = Arc::new(crate::index_cache::StarTreeIndexCache::new(
            100 * 1024 * 1024,
        ));

        // Create segment in lazy mode — star_tree_index should be None.
        let segment = ParquetSegment::with_index_cache(
            segment_dir,
            schema,
            config,
            None,
            None,
            0,
            Arc::clone(&cache),
            None,
            None,
            None,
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
        };

        // The segment should report the index as available (file exists).
        assert!(
            segment.can_use_index(&request),
            "lazy-loaded segment with index file should report index as available"
        );

        // Index not yet loaded into cache.
        assert_eq!(
            cache.entry_count(),
            0,
            "index should not be loaded until first query"
        );

        // Query should trigger lazy load and use the star-tree path.
        let result = segment.query(&request).expect("lazy query should succeed");

        // Verify the index was loaded into the cache.
        assert_eq!(
            cache.entry_count(),
            1,
            "index should be loaded into cache after first query"
        );

        // Verify results are correct (same as eager path).
        let rows = extract_sorted_string_i64(&result);
        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 5_200_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 14_700_000),
            ],
            "lazy-loaded star-tree should produce correct results"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn lazy_segment_without_index_file_falls_back_to_scan() {
        // Set up segment WITHOUT star-tree index file.
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;
        let config = Some(test_star_tree_config());

        let cache = Arc::new(crate::index_cache::StarTreeIndexCache::new(
            100 * 1024 * 1024,
        ));

        let segment = ParquetSegment::with_index_cache(
            segment_dir,
            schema,
            config,
            None,
            None,
            0,
            Arc::clone(&cache),
            None,
            None,
            None,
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
        };

        // No index file on disk — should not report index as available.
        assert!(
            !segment.can_use_index(&request),
            "lazy segment without index file should not report index as available"
        );

        // Query should fall back to Parquet scan.
        let result = segment
            .query(&request)
            .expect("scan fallback should succeed");

        let rows = extract_sorted_string_i64(&result);
        assert_eq!(
            rows,
            vec![
                ("DE".to_owned(), 5_200_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 14_700_000),
            ],
            "scan fallback should produce correct results"
        );
    }

    // ─── Query-path assertion: star-tree vs scan via cache eviction ────

    /// Write a second CSV with different data for a distinct segment.
    fn write_test_csv_alt(dir: &std::path::Path) -> PathBuf {
        let csv_path = dir.join("countries.csv");
        std::fs::write(
            &csv_path,
            "city,country,population\n\
             Paris,FR,2200000\n\
             Lyon,FR,500000\n\
             Madrid,ES,3200000\n\
             Barcelona,ES,1600000\n",
        )
        .expect("write CSV alt");
        csv_path
    }

    /// Set up a second, distinct indexed segment (different table name).
    async fn setup_segment_alt(
        with_star_tree: bool,
    ) -> (TempDir, PathBuf, SchemaRef, Option<StarTreeConfig>) {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = write_test_csv_alt(&csv_dir);

        let (schema, seg_meta) = write_segment(
            &csv_path,
            "countries",
            &data_dir,
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .expect("write_segment should succeed");

        let segment_dir = data_dir.join("tables").join("countries").join(&seg_meta.id);

        let config = if with_star_tree {
            let config = test_star_tree_config();
            build_star_tree_for_segment(&segment_dir, &config, None)
                .await
                .expect("build star-tree should succeed");
            Some(config)
        } else {
            None
        };

        (tmp, segment_dir, schema, config)
    }

    /// Query-path assertion test per CLAUDE.md: verifies that the lazy
    /// cache routes queries through the star-tree path, and that the
    /// star-tree path produces identical results to the scan path.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn lazy_cache_star_tree_path_matches_scan_path() {
        // Set up two distinct indexed segments.
        let (_tmp_a, seg_dir_a, schema_a, config_a) = setup_segment(true).await;
        let (_tmp_b, seg_dir_b, _schema_b, _config_b) = setup_segment_alt(true).await;

        // Probe to determine index byte sizes.
        let idx_path_a = seg_dir_a.join(STAR_TREE_INDEX_FILENAME);
        let idx_path_b = seg_dir_b.join(STAR_TREE_INDEX_FILENAME);

        let probe_cache = crate::index_cache::StarTreeIndexCache::new(usize::MAX);
        probe_cache.get_or_load(&idx_path_a).expect("probe load A");
        let size_a = probe_cache.current_bytes();
        probe_cache.get_or_load(&idx_path_b).expect("probe load B");
        let size_b = probe_cache.current_bytes() - size_a;

        // Create a cache that can hold only one index.
        let max_bytes = std::cmp::max(size_a, size_b);
        let cache = Arc::new(crate::index_cache::StarTreeIndexCache::new(max_bytes));

        // Create segment A in lazy mode with the shared cache.
        let segment_a = ParquetSegment::with_index_cache(
            seg_dir_a.clone(),
            Arc::clone(&schema_a),
            config_a.clone(),
            None,
            None,
            0,
            Arc::clone(&cache),
            None,
            None,
            None,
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
        };

        // --- Phase 1: Segment A uses star-tree path ---
        assert!(
            segment_a.can_use_index(&request),
            "segment A should report index available (file exists on disk)"
        );

        let star_tree_result = segment_a
            .query(&request)
            .expect("star-tree query should succeed");

        assert_eq!(
            cache.entry_count(),
            1,
            "cache should have loaded segment A's index"
        );

        let star_tree_rows = extract_sorted_string_i64(&star_tree_result);

        // --- Phase 2: Force eviction by loading segment B's index ---
        cache
            .get_or_load(&idx_path_b)
            .expect("loading B should evict A");

        assert_eq!(
            cache.entry_count(),
            1,
            "cache should have exactly one entry (B evicted A)"
        );

        // Verify A was indeed evicted: loading A from cache should produce
        // a new Arc (not the one from the first load).
        // We can verify this indirectly — the cache only holds B now.

        // --- Phase 3: Segment A now falls back to scan ---
        // Create a fresh segment A without cache to force scan path.
        let scan_segment = ParquetSegment::new(
            seg_dir_a,
            Arc::clone(&schema_a),
            None, // No config => forces scan
            None,
            0,
        );

        assert!(
            !scan_segment.can_use_index(&request),
            "scan segment should not use index"
        );

        let scan_result = scan_segment
            .query(&request)
            .expect("scan query should succeed");
        let scan_rows = extract_sorted_string_i64(&scan_result);

        // --- Phase 4: Verify both paths return identical results ---
        assert_eq!(
            star_tree_rows, scan_rows,
            "star-tree (cached) and scan (post-eviction) must return identical results"
        );

        // Sanity check the actual values.
        assert_eq!(
            star_tree_rows,
            vec![
                ("DE".to_owned(), 5_200_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 14_700_000),
            ],
            "star-tree results should be correct"
        );
    }

    // ─── stats_prune tests ────────────────────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stats_prune_equality_outside_range() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;
        let segment = ParquetSegment::new(segment_dir, schema, None, None, 6);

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
        };

        assert!(
            segment.stats_prove_no_match(&request),
            "equality predicate outside [min, max] range should prune"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stats_prune_equality_inside_range() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;
        let segment = ParquetSegment::new(segment_dir, schema, None, None, 6);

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
        };

        assert!(
            !segment.stats_prove_no_match(&request),
            "equality predicate inside [min, max] range should NOT prune"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stats_prune_range_no_overlap() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;
        let segment = ParquetSegment::new(segment_dir, schema, None, None, 6);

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
        };

        assert!(
            segment.stats_prove_no_match(&request),
            "range predicate with no overlap should prune"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stats_prune_range_has_overlap() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;
        let segment = ParquetSegment::new(segment_dir, schema, None, None, 6);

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
        };

        assert!(
            !segment.stats_prove_no_match(&request),
            "segment without stats should never prune"
        );
    }

    // ─── stats_prune timestamp tests (FLA-91) ────────────────────────────
    //
    // Range predicates on Timestamp columns arrive as epoch-MILLISECOND
    // strings (`extract_literal_as_string` normalizes all Timestamp scalar
    // units to millis). Parquet stores Timestamp stats as raw Int64 in the
    // column's own unit, so stats must be normalized to millis at load time
    // or the comparison is meaningless for non-millisecond columns.

    /// Write a single-segment Parquet file with a timestamp column of the
    /// given unit and a `duration_ms` Int64 column. Constructed exactly like
    /// `MutableTableProvider::refresh_immutable_from_catalog` builds segments
    /// (`ParquetSegment::new(dir, schema, None, None, n)`).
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
        // Same construction as refresh_immutable_from_catalog (cause 1).
        let segment = ParquetSegment::new(segment_dir, schema, None, None, 2);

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
        let segment = ParquetSegment::new(segment_dir, schema, None, None, 2);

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
        let segment = ParquetSegment::new(segment_dir, schema, None, None, 2);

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
    async fn setup_segment_with_indexes() -> (TempDir, PathBuf, SchemaRef) {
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

        let (schema, seg_meta) = write_segment(
            &csv_path,
            "cities",
            &data_dir,
            None,
            Some(&inv_cols),
            Some(&bloom_cols),
            None,
            None,
            None,
        )
        .await
        .expect("write_segment should succeed");

        let segment_dir = data_dir.join("tables").join("cities").join(&seg_meta.id);
        (tmp, segment_dir, schema)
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
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_prune_stats_out_of_range() {
        let (_tmp, segment_dir, schema, _config) = setup_segment(false).await;
        let segment = ParquetSegment::new(segment_dir, schema, None, None, 6);

        // population range: [1500000, 14000000], query for 99999999 → outside range
        let request = count_star_request_with_eq("population", "99999999");
        assert!(
            segment.can_prune(&request),
            "stats outside range should prune"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_prune_bloom_proves_absent() {
        let (_tmp, segment_dir, schema) = setup_segment_with_indexes().await;
        let segment = ParquetSegment::new(segment_dir, schema, None, None, 6);

        // Bloom filter on "country" — "ZZ" is definitely not in the segment.
        let request = count_star_request_with_eq("country", "ZZ");
        assert!(
            segment.can_prune(&request),
            "bloom filter proving absence should prune"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn can_prune_value_absent_from_segment() {
        let (_tmp, segment_dir, schema) = setup_segment_with_indexes().await;
        let segment = ParquetSegment::new(segment_dir, schema, None, None, 6);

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
        let (_tmp, segment_dir, schema) = setup_segment_with_indexes().await;
        let segment = ParquetSegment::new(segment_dir, schema, None, None, 6);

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
            None,
            6,
            Arc::new(StarTreeIndexCache::new(0)),
            Some(Arc::clone(&inverted_cache)),
            Some(Arc::clone(&bloom_cache)),
            None,
            None,
            0,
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
        let (_tmp, segment_dir, schema) = setup_segment_with_indexes().await;
        // Catalog says only `country` is inverted/bloom-indexed.
        let inverted_columns: Arc<[String]> = Arc::from(vec!["country".to_owned()]);
        let bloom_columns: Arc<[String]> = Arc::from(vec!["country".to_owned()]);
        let (segment, inverted_cache, _bloom_cache) = indexed_segment_with_shared_caches(
            segment_dir,
            schema,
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
        let (_tmp, segment_dir, schema) = setup_segment_with_indexes().await;
        let inverted_columns: Arc<[String]> = Arc::from(vec!["country".to_owned()]);
        let bloom_columns: Arc<[String]> = Arc::from(vec!["country".to_owned()]);
        let (segment, _inverted_cache, bloom_cache) = indexed_segment_with_shared_caches(
            segment_dir,
            schema,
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
        let (_tmp, segment_dir, schema) = setup_segment_with_indexes().await;
        // Gate bloom OFF (empty bloom set) so the inverted index is the stage
        // that must do the pruning — otherwise bloom proves `FR` absent first
        // and the inverted index is never consulted.
        let inverted_columns: Arc<[String]> = Arc::from(vec!["country".to_owned()]);
        let bloom_columns: Arc<[String]> = Arc::from(Vec::<String>::new());
        let (segment, inverted_cache, bloom_cache) = indexed_segment_with_shared_caches(
            segment_dir,
            schema,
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
        let (_tmp, segment_dir, schema) = setup_segment_with_indexes().await;
        let (segment, inverted_cache, _bloom_cache) =
            indexed_segment_with_shared_caches(segment_dir, schema, None, None);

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
        let (_tmp, segment_dir, schema) = setup_segment_with_indexes().await;

        // Create with all 6 rows valid initially.
        let mut valid_bitmap = RoaringBitmap::new();
        for i in 0..6u32 {
            valid_bitmap.insert(i);
        }
        // Remove the US rows (rows 0=NYC, 1=LA, 2=Chicago based on CSV order).
        valid_bitmap.remove(0);
        valid_bitmap.remove(1);
        valid_bitmap.remove(2);

        let segment = ParquetSegment::new(segment_dir, schema, None, Some(valid_bitmap), 6);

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

    async fn assert_direct_cube_worker_context(
        segment: &ParquetSegment,
        execution: &crate::query_exec::ScanExecutionContext,
    ) {
        let context = crate::cube_index::query::cube_scan_context(Some(execution)).unwrap();
        let actual = context.runtime_env();
        assert!(Arc::ptr_eq(&actual, &execution.runtime));
        assert!(Arc::ptr_eq(
            &actual.memory_pool,
            &execution.runtime.memory_pool
        ));
        assert!(Arc::ptr_eq(
            &actual.disk_manager,
            &execution.runtime.disk_manager
        ));
        assert_eq!(context.copied_config().batch_size(), 1);
        assert_eq!(context.copied_config().target_partitions(), 1);
        let batches = context
            .read_parquet(
                segment
                    .segment_dir
                    .join(CUBE_INDEX_FILENAME)
                    .to_str()
                    .unwrap(),
                ParquetReadOptions::default(),
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert!(
            batches.len() > 1,
            "actual supplied-context cube reader produces multiple batches"
        );
        assert!(
            batches.iter().all(|batch| batch.num_rows() == 1),
            "worker batch size reaches physical cube reads"
        );
    }

    async fn verify_direct_cube_uses_supplied_worker_execution_on_single_thread() {
        use datafusion::execution::memory_pool::GreedyMemoryPool;
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;

        let (_temporary, directory, schema, config) = setup_cube_segment().await;
        let cache = Arc::new(crate::column_cache::DecodedColumnCache::new(
            4 * 1024 * 1024,
        ));
        let segment =
            ParquetSegment::with_cube_config(directory, schema, None, Some(config), None, 6)
                .with_column_cache(Arc::clone(&cache));
        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "population".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };
        assert!(segment.can_use_cube_index(&request));
        assert!(segment.star_tree_request(&request).is_none());
        let config = crate::default_session_config()
            .with_target_partitions(1)
            .with_batch_size(1)
            .with_extension(Arc::clone(&cache));
        let normal = SessionContext::new_with_config(config.clone());
        let execution = crate::query_exec::ScanExecutionContext {
            config: normal.copied_config(),
            runtime: normal.runtime_env(),
        };
        let result = segment
            .query_async_with_execution(&request, &execution)
            .await
            .unwrap();
        assert_eq!(
            extract_sorted_string_i64(&result),
            vec![
                ("DE".to_owned(), 5_200_000),
                ("JP".to_owned(), 14_000_000),
                ("US".to_owned(), 14_700_000),
            ]
        );
        assert_eq!(
            segment.native_scan_count(),
            0,
            "direct execution actually uses the cube artifact"
        );
        assert_eq!(
            cache.stats().decoded_rows,
            0,
            "cube execution never decodes raw columns"
        );

        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(8 * 1024 * 1024)))
            .build_arc()
            .unwrap();
        let constrained = SessionContext::new_with_config_rt(config, runtime);
        let execution = crate::query_exec::ScanExecutionContext {
            config: constrained.copied_config(),
            runtime: constrained.runtime_env(),
        };
        assert_direct_cube_worker_context(&segment, &execution).await;
        let supplied = segment
            .query_async_with_execution(&request, &execution)
            .await
            .unwrap();
        assert_eq!(
            extract_sorted_string_i64(&supplied),
            extract_sorted_string_i64(&result)
        );
        assert_eq!(segment.native_scan_count(), 0);
        assert_eq!(cache.stats().decoded_rows, 0);
    }

    #[test]
    fn direct_cube_async_execution_honors_worker_resources_without_nested_blocking() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let result = runtime.block_on(async {
            tokio::time::timeout(
                std::time::Duration::from_secs(8),
                verify_direct_cube_uses_supplied_worker_execution_on_single_thread(),
            )
            .await
        });
        runtime.shutdown_timeout(std::time::Duration::from_secs(1));
        result.expect("direct cube async execution must complete on a single blocking worker");
    }

    async fn direct_cube_mixed_quote_fixture(
        cache: &Arc<crate::column_cache::DecodedColumnCache>,
    ) -> (TempDir, ParquetSegment) {
        use datafusion::arrow::array::StringArray;
        use datafusion::arrow::datatypes::{Field, Schema};
        use parquet::arrow::ArrowWriter;

        let temporary = TempDir::new().unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("population", DataType::Int64, false),
        ]));
        let raw = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["O'Reilly", "O'Reilly", "Other"])),
                Arc::new(Int64Array::from(vec![10, 20, 30])),
            ],
        )
        .unwrap();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(temporary.path().join("data.parquet")).unwrap(),
            Arc::clone(&schema),
            None,
        )
        .unwrap();
        writer.write(&raw).unwrap();
        writer.close().unwrap();
        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![
                    AggregationFunction::Sum,
                    AggregationFunction::DistinctCountHll,
                ],
            }],
            max_leaf_records: 1,
        };
        build_cube_for_segment(temporary.path(), &config).await;
        let segment = ParquetSegment::with_cube_config(
            temporary.path().to_owned(),
            schema,
            None,
            Some(config),
            None,
            3,
        )
        .with_column_cache(Arc::clone(cache));
        (temporary, segment)
    }

    fn assert_direct_grouped_quote_totals(result: &RecordBatch) {
        use datafusion::arrow::array::StringArray;

        let countries = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let sums = result
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let counts = result
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let mut actual = (0..result.num_rows())
            .map(|row| {
                (
                    countries.value(row).to_owned(),
                    sums.value(row),
                    counts.value(row),
                )
            })
            .collect::<Vec<_>>();
        actual.sort_unstable();
        assert_eq!(
            actual,
            vec![("O'Reilly".to_owned(), 30, 2), ("Other".to_owned(), 30, 1)]
        );
    }

    async fn verify_direct_cube_grouped_mixed_states_and_quoted_predicate() {
        let cache = Arc::new(crate::column_cache::DecodedColumnCache::new(
            4 * 1024 * 1024,
        ));
        let (_temporary, segment) = direct_cube_mixed_quote_fixture(&cache).await;
        let ctx = SessionContext::new_with_config(
            crate::default_session_config()
                .with_target_partitions(1)
                .with_batch_size(1)
                .with_extension(Arc::clone(&cache)),
        );
        let execution = crate::query_exec::ScanExecutionContext {
            config: ctx.copied_config(),
            runtime: ctx.runtime_env(),
        };
        let mut request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![
                AggregateExpr {
                    column: "population".to_owned(),
                    function: AggFunction::Sum,
                },
                AggregateExpr {
                    column: "population".to_owned(),
                    function: AggFunction::DistinctCountHll,
                },
            ],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };
        assert!(segment.can_use_cube_index(&request));
        let raw = segment
            .query_async_with_execution(&request, &execution)
            .await
            .unwrap();
        let result = crate::segment_query::finalize_hll_columns(&raw, &request).unwrap();
        assert_direct_grouped_quote_totals(&result);
        request.group_by.clear();
        request.predicates.push(EqualityPredicate {
            column: "country".to_owned(),
            value: "O'Reilly".to_owned(),
        });
        assert!(segment.can_use_cube_index(&request));
        let raw_filtered = segment
            .query_async_with_execution(&request, &execution)
            .await
            .unwrap();
        let filtered = crate::segment_query::finalize_hll_columns(&raw_filtered, &request).unwrap();
        assert_eq!(filtered.num_rows(), 1);
        assert_eq!(
            filtered
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            30
        );
        assert_eq!(
            filtered
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            2
        );
        assert_eq!(
            segment.native_scan_count(),
            0,
            "mixed and quoted requests remain direct cube execution"
        );
        assert_eq!(cache.stats().decoded_rows, 0);
    }

    #[test]
    fn direct_cube_async_grouped_sum_hll_and_quoted_predicate_finish_with_single_blocking_worker() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let result = runtime.block_on(async {
            tokio::time::timeout(
                std::time::Duration::from_secs(8),
                verify_direct_cube_grouped_mixed_states_and_quoted_predicate(),
            )
            .await
        });
        runtime.shutdown_timeout(std::time::Duration::from_secs(1));
        result.expect(
            "direct mixed cube execution must avoid nested blocking and preserve predicates",
        );
    }

    async fn direct_float_cube_fixture(
        cache: &Arc<crate::column_cache::DecodedColumnCache>,
    ) -> (TempDir, ParquetSegment) {
        use datafusion::arrow::array::{Float64Array, StringArray};
        use datafusion::arrow::datatypes::{Field, Schema};
        use parquet::arrow::ArrowWriter;

        let temporary = TempDir::new().unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("Country", DataType::Utf8, false),
            Field::new("value", DataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["O'Reilly", "O'Reilly", "Other"])),
                Arc::new(Float64Array::from(vec![1.25, 2.5, -0.5])),
            ],
        )
        .unwrap();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(temporary.path().join("data.parquet")).unwrap(),
            Arc::clone(&schema),
            None,
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let config = StarTreeConfig {
            dimensions_split_order: vec!["Country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "value".to_owned(),
                functions: vec![
                    AggregationFunction::Sum,
                    AggregationFunction::Min,
                    AggregationFunction::Max,
                    AggregationFunction::DistinctCountHll,
                ],
            }],
            max_leaf_records: 1,
        };
        build_cube_for_segment(temporary.path(), &config).await;
        let segment = ParquetSegment::with_cube_config(
            temporary.path().to_owned(),
            schema,
            None,
            Some(config),
            None,
            3,
        )
        .with_column_cache(Arc::clone(cache));
        (temporary, segment)
    }

    async fn assert_empty_direct_float_cube_schema(
        segment: &ParquetSegment,
        execution: &crate::query_exec::ScanExecutionContext,
        request: &AggregationRequest,
    ) {
        let mut missing = request.clone();
        missing.group_by = vec!["Country".to_owned()];
        missing.predicates.push(EqualityPredicate {
            column: "Country".to_owned(),
            value: "missing".to_owned(),
        });
        assert!(segment.can_use_cube_index(&missing));
        let empty = segment
            .query_async_with_execution(&missing, execution)
            .await
            .unwrap();
        assert_eq!(empty.num_rows(), 0);
        let fields = empty.schema();
        for (index, name, data_type) in [
            (0, "Country", DataType::Utf8),
            (1, "sum(value)", DataType::Float64),
            (2, "min(value)", DataType::Float64),
            (3, "max(value)", DataType::Float64),
            (4, "distinctcounthll(value)", DataType::Binary),
        ] {
            assert_eq!(fields.field(index).name(), name);
            assert_eq!(fields.field(index).data_type(), &data_type);
        }
        assert_eq!(
            crate::segment_query::finalize_hll_columns(&empty, &missing)
                .unwrap()
                .num_rows(),
            0
        );
    }

    async fn assert_mixed_case_quoted_direct_float_cube(
        segment: &ParquetSegment,
        execution: &crate::query_exec::ScanExecutionContext,
        request: &AggregationRequest,
    ) {
        use datafusion::arrow::array::Float64Array;

        let mut quoted = request.clone();
        quoted.group_by = vec!["Country".to_owned()];
        quoted.predicates.push(EqualityPredicate {
            column: "Country".to_owned(),
            value: "O'Reilly".to_owned(),
        });
        let selected = segment
            .query_async_with_execution(&quoted, execution)
            .await
            .unwrap();
        assert_eq!(selected.num_rows(), 1);
        assert_eq!(
            selected
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>()
                .unwrap()
                .value(0),
            "O'Reilly"
        );
        assert_eq!(
            selected
                .column(1)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0)
                .to_bits(),
            3.75_f64.to_bits()
        );
        let selected = crate::segment_query::finalize_hll_columns(&selected, &quoted).unwrap();
        assert_eq!(
            selected
                .column(4)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            2
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn direct_float_cube_preserves_sum_min_max_types_and_hll_sketch() {
        use datafusion::arrow::array::{BinaryArray, Float64Array};

        let cache = Arc::new(crate::column_cache::DecodedColumnCache::new(
            4 * 1024 * 1024,
        ));
        let (_temporary, segment) = direct_float_cube_fixture(&cache).await;
        let request = AggregationRequest {
            group_by: vec![],
            aggregates: [
                AggFunction::Sum,
                AggFunction::Min,
                AggFunction::Max,
                AggFunction::DistinctCountHll,
            ]
            .into_iter()
            .map(|function| AggregateExpr {
                column: "value".to_owned(),
                function,
            })
            .collect(),
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };
        assert!(segment.can_use_cube_index(&request));
        assert!(segment.star_tree_request(&request).is_none());
        let ctx = SessionContext::new_with_config(
            crate::default_session_config()
                .with_batch_size(1)
                .with_target_partitions(1)
                .with_extension(Arc::clone(&cache)),
        );
        let execution = crate::query_exec::ScanExecutionContext {
            config: ctx.copied_config(),
            runtime: ctx.runtime_env(),
        };
        let raw = segment
            .query_async_with_execution(&request, &execution)
            .await
            .unwrap();
        for (column, expected) in [(0, 3.25_f64), (1, -0.5), (2, 2.5)] {
            assert_eq!(raw.column(column).data_type(), &DataType::Float64);
            assert_eq!(
                raw.column(column)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap()
                    .value(0)
                    .to_bits(),
                expected.to_bits()
            );
        }
        let mut oracle = crate::hll::HyperLogLog::new(crate::hll::DEFAULT_LOG2M);
        for value in ["1.25", "2.5", "-0.5"] {
            oracle.insert_value(value);
        }
        assert_eq!(
            raw.column(3)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap()
                .value(0),
            oracle.serialize()
        );
        let final_result = crate::segment_query::finalize_hll_columns(&raw, &request).unwrap();
        assert_eq!(
            final_result
                .column(3)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            3
        );
        assert_mixed_case_quoted_direct_float_cube(&segment, &execution, &request).await;
        assert_empty_direct_float_cube_schema(&segment, &execution, &request).await;
        assert_eq!(segment.native_scan_count(), 0);
        assert_eq!(
            cache.stats().decoded_rows,
            0,
            "fractional values use the genuine cube artifact"
        );
    }
}
