use std::collections::{HashMap, HashSet};
use std::path::Path;

use anyhow::{Context, Result};
use datafusion::parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use datafusion::parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use datafusion::parquet::basic::{ConvertedType, Type as PhysicalType};
use datafusion::parquet::bloom_filter::Sbbf;
use datafusion::parquet::file::metadata::ParquetMetaData;
use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
use datafusion::parquet::schema::types::ColumnDescriptor;
use std::sync::Arc;

use crate::index_cache::CacheableIndex;
use crate::object_storage::{self, ObjectStorageConfig};
use crate::parquet_object_reader::ObjectStoreParquetReader;

// ---------------------------------------------------------------------------
// BloomFilterSet — cached bloom filter data for a single segment
// ---------------------------------------------------------------------------

/// Pre-loaded bloom filters for a single Parquet segment file.
///
/// Holds one `Sbbf` per (column, row-group) pair so that segment pruning can
/// be answered from memory without re-opening the Parquet file on every query.
/// Loaded lazily on first query and cached via [`IndexLruCache`].
///
/// Manual `Debug` implementation because `Sbbf` does not implement `Debug`.
pub struct BloomFilterSet {
    /// `column_name` → Vec of `Sbbf` (one per row group)
    columns: HashMap<String, Vec<Sbbf>>,
    /// `column_name` → how the Parquet writer encoded values before hashing
    /// them into the filter. A probe must hash the same bytes (FLA-219).
    encodings: HashMap<String, ValueEncoding>,
    byte_size: usize,
}

/// The byte form the Parquet writer hashes for a column's values.
///
/// Parquet bloom filters hash the PLAIN-encoded value: raw bytes for
/// `BYTE_ARRAY`, little-endian bytes for `INT32`/`INT64`. A decimal string
/// such as `"435090932899640449"` is a different byte sequence and would
/// report a present value as absent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ValueEncoding {
    Utf8Bytes,
    Int32 {
        unsigned: bool,
    },
    Int64 {
        unsigned: bool,
    },
    /// A scale-0 decimal, the Iceberg form of an Arrow `UInt64` column (FLA-227):
    /// a `FIXED_LEN_BYTE_ARRAY` of `width` bytes holding the big-endian
    /// two's-complement integer.
    IntegerDecimal {
        width: usize,
    },
    /// Floats (`-0.0`/`+0.0`/NaN hash differently from their text), booleans,
    /// INT96 and fixed-length types: a text literal cannot be mapped to the
    /// hashed bytes safely, so these columns never prove absence.
    Unprobeable,
}

impl ValueEncoding {
    fn of(descr: &ColumnDescriptor) -> Self {
        // Unsigned integers are stored as the INT32/INT64 bit pattern and
        // hashed from it, so a value above i32::MAX / i64::MAX must be parsed
        // as unsigned.
        let unsigned = matches!(
            descr.converted_type(),
            ConvertedType::UINT_8
                | ConvertedType::UINT_16
                | ConvertedType::UINT_32
                | ConvertedType::UINT_64
        );
        match descr.physical_type() {
            PhysicalType::BYTE_ARRAY => Self::Utf8Bytes,
            PhysicalType::INT32 => Self::Int32 { unsigned },
            PhysicalType::INT64 => Self::Int64 { unsigned },
            PhysicalType::FIXED_LEN_BYTE_ARRAY
                if descr.converted_type() == ConvertedType::DECIMAL && descr.type_scale() == 0 =>
            {
                usize::try_from(descr.type_length())
                    .ok()
                    .filter(|width| (1..=16).contains(width))
                    .map_or(Self::Unprobeable, |width| Self::IntegerDecimal { width })
            }
            _ => Self::Unprobeable,
        }
    }

    /// Encode a predicate literal exactly as the writer hashed it, or `None`
    /// when the literal cannot be a value of this column (so absence cannot be
    /// proven from it).
    fn encode(self, literal: &str) -> Option<Vec<u8>> {
        match self {
            Self::Utf8Bytes => Some(literal.as_bytes().to_vec()),
            Self::Int32 { unsigned: false } => literal
                .parse::<i32>()
                .ok()
                .map(|v| v.to_le_bytes().to_vec()),
            Self::Int32 { unsigned: true } => literal
                .parse::<u32>()
                .ok()
                .map(|v| v.to_le_bytes().to_vec()),
            Self::Int64 { unsigned: false } => literal
                .parse::<i64>()
                .ok()
                .map(|v| v.to_le_bytes().to_vec()),
            Self::Int64 { unsigned: true } => literal
                .parse::<u64>()
                .ok()
                .map(|v| v.to_le_bytes().to_vec()),
            Self::IntegerDecimal { width } => {
                let value = literal.parse::<i128>().ok()?;
                let bytes = value.to_be_bytes();
                let (dropped, kept) = bytes.split_at(bytes.len() - width);
                // The value must fit the stored width, or it cannot be present.
                let sign = if value < 0 { 0xff } else { 0 };
                let fits = dropped.iter().all(|byte| *byte == sign)
                    && (kept[0] & 0x80 != 0) == (value < 0);
                fits.then(|| kept.to_vec())
            }
            Self::Unprobeable => None,
        }
    }
}

impl std::fmt::Debug for BloomFilterSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BloomFilterSet")
            .field("columns", &self.columns.keys().collect::<Vec<_>>())
            .field("encodings", &self.encodings)
            .field("byte_size", &self.byte_size)
            .finish()
    }
}

impl BloomFilterSet {
    /// Check if a value is definitely absent from ALL row groups for a column.
    ///
    /// Returns `true` only when every row group's bloom filter reports the
    /// value as absent. If the column has no bloom filters (not configured or
    /// not present in the file), returns `false` — the safe default that
    /// prevents incorrect pruning.
    ///
    /// `value` must already be the bytes the Parquet writer hashed for this
    /// column (raw bytes for strings, little-endian for integers). Probing
    /// from a predicate literal goes through [`Self::is_literal_absent`].
    #[must_use]
    pub fn is_absent(&self, column: &str, value: &[u8]) -> bool {
        let Some(sbbfs) = self.columns.get(column) else {
            return false;
        };

        if sbbfs.is_empty() {
            return false;
        }

        // Every row group must report "definitely not present" for the value.
        sbbfs.iter().all(|sbbf| !sbbf.check(value))
    }

    /// Like [`Self::is_absent`], for a predicate literal in text form: the
    /// literal is encoded the way the Parquet writer hashed the column's values
    /// before probing. A literal that cannot be encoded for the column proves
    /// nothing, so it is never reported absent.
    #[must_use]
    pub fn is_literal_absent(&self, column: &str, literal: &str) -> bool {
        let Some(bytes) = self
            .encodings
            .get(column)
            .and_then(|encoding| encoding.encode(literal))
        else {
            return false;
        };
        self.is_absent(column, &bytes)
    }

    /// Check multiple conjunctive equality predicates against the cached bloom
    /// filters.
    ///
    /// **Precondition:** all predicates are AND-connected (i.e., a row must
    /// satisfy every predicate to match). This is the case for predicates
    /// extracted from `DataFusion`'s `AND`-connected filter tree.
    ///
    /// Returns `true` if ANY predicate's value is definitely absent from all
    /// row groups — meaning the segment can be pruned because at least one
    /// required equality condition can never be satisfied.
    #[must_use]
    pub fn should_prune(&self, predicates: &[(String, String)]) -> bool {
        predicates
            .iter()
            .any(|(col, val)| self.is_literal_absent(col, val))
    }

    /// Load bloom filters for an S3-backed segment by range-reading ONLY the
    /// bloom regions from object storage — never the whole Parquet file
    /// (FLA-128).
    ///
    /// Local segments load their bloom filters from the on-disk `data.parquet`
    /// via [`CacheableIndex::load_from_path`]. Split-storage segments have no
    /// local Parquet, so this fetches each `(row-group, column)` chunk's bloom
    /// bytes directly from object storage using the column chunk's
    /// `bloom_filter_offset`/`length` recorded in the footer.
    ///
    /// The already-cached footer `metadata` is reused (via
    /// [`ArrowReaderMetadata::try_new`]) so this never re-reads the footer. The
    /// underlying async reader issues bounded ranged `get`s for exactly the
    /// bloom header + bitset of each requested column chunk — the rest of the
    /// Parquet is never transferred.
    ///
    /// Mirrors the poisoned-column semantics of [`CacheableIndex::load_from_path`]:
    /// a column whose bloom filter is unreadable in ANY row group is dropped
    /// entirely, so `is_absent` can never claim "absent from all row groups"
    /// when some row group's filter was missing.
    pub async fn load_from_object_store(
        config: &ObjectStorageConfig,
        url: &str,
        metadata: Arc<ParquetMetaData>,
    ) -> Result<Self> {
        let requested = metadata
            .row_groups()
            .iter()
            .flat_map(parquet::file::metadata::RowGroupMetaData::columns)
            .map(|column| column.column_descr().name().to_owned())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        Self::load_columns_from_object_store_bounded(None, config, url, metadata, &requested, None)
            .await
    }

    /// Load requested physical columns only, retaining conservative row-group
    /// coverage. The caller may request other columns independently later.
    ///
    /// `store` selects the handle the reads travel. `None` resolves one from
    /// `config` through the process-global store cache, which suits a caller with
    /// no session store to hand. `Some(store)` reuses the handle the caller
    /// already resolved, so plan-time bloom loads and the execution scan share one
    /// store — and therefore one accounting wrapper (FLA-198). Storage access owns
    /// every read either way, and the deadline wrapping below is identical in both
    /// cases, so deadline semantics never depend on which store was supplied.
    pub(crate) async fn load_columns_from_object_store_bounded(
        store: Option<&Arc<dyn object_store::ObjectStore>>,
        config: &ObjectStorageConfig,
        url: &str,
        metadata: Arc<ParquetMetaData>,
        requested: &[String],
        lifetime: Option<Arc<crate::read_lifetime::ReadLifetime>>,
    ) -> Result<Self> {
        if let Some(token) = &lifetime {
            token.check()?;
        }
        let store = match store {
            Some(store) => Arc::clone(store),
            None => object_storage::build_object_store(config)?,
        };
        let store: Arc<dyn object_store::ObjectStore> = if let Some(token) = &lifetime {
            Arc::new(crate::deadline_storage::DeadlineObjectStore::new(
                store,
                Arc::clone(token),
            ))
        } else {
            store
        };
        let key = object_storage::key_from_s3_url(url, &config.bucket)
            .with_context(|| format!("malformed S3 parquet_location URL: {url}"))?;
        Self::load_columns_from_store(
            store,
            object_store::path::Path::from(key),
            metadata,
            requested,
        )
        .await
    }

    async fn load_columns_from_store(
        store: Arc<dyn object_store::ObjectStore>,
        obj_path: object_store::path::Path,
        metadata: Arc<ParquetMetaData>,
        requested: &[String],
    ) -> Result<Self> {
        let requested = requested.iter().map(String::as_str).collect::<HashSet<_>>();
        // Reuse the cached footer so the builder issues NO footer read. The
        // reader only ever services the ranged bloom-region gets below.
        let reader = ObjectStoreParquetReader::new(store, obj_path);
        let arrow_meta = ArrowReaderMetadata::try_new(metadata, ArrowReaderOptions::new())
            .context("failed to wrap Parquet metadata for requested bloom columns")?;
        let mut builder = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, arrow_meta);

        let num_row_groups = builder.metadata().num_row_groups();

        let mut columns: HashMap<String, Vec<Sbbf>> = HashMap::new();
        let mut encodings: HashMap<String, ValueEncoding> = HashMap::new();
        let mut byte_size: usize = 0;
        let mut poisoned_columns: HashSet<String> = HashSet::new();

        for rg_idx in 0..num_row_groups {
            // Column count is stable across row groups for an immutable file,
            // but re-read it per row group to stay correct against any future
            // schema-evolved file rather than assuming row group 0's count.
            let num_columns = builder.metadata().row_group(rg_idx).num_columns();
            for col_idx in 0..num_columns {
                let col_name = builder
                    .metadata()
                    .row_group(rg_idx)
                    .column(col_idx)
                    .column_descr()
                    .name()
                    .to_owned();

                if !requested.contains(col_name.as_str()) {
                    continue;
                }

                match builder
                    .get_row_group_column_bloom_filter(rg_idx, col_idx)
                    .await
                {
                    Ok(Some(sbbf)) => {
                        byte_size += sbbf.num_blocks() * 32;
                        encodings.insert(
                            col_name.clone(),
                            ValueEncoding::of(
                                builder
                                    .metadata()
                                    .row_group(rg_idx)
                                    .column(col_idx)
                                    .column_descr(),
                            ),
                        );
                        columns.entry(col_name).or_default().push(sbbf);
                    }
                    Ok(None) => {
                        // Missing coverage in even one group cannot prove absence.
                        poisoned_columns.insert(col_name);
                    }
                    Err(e) => {
                        tracing::debug!(
                            "bloom filter: error reading remote filter for column '{col_name}' row group {rg_idx}: {e}"
                        );
                        poisoned_columns.insert(col_name);
                    }
                }
            }
        }

        for col in &poisoned_columns {
            if let Some(removed) = columns.remove(col) {
                for sbbf in &removed {
                    byte_size -= sbbf.num_blocks() * 32;
                }
            }
        }

        Ok(Self {
            columns,
            encodings,
            byte_size,
        })
    }
}

impl CacheableIndex for BloomFilterSet {
    fn load_from_path(path: &Path) -> Result<Self> {
        let file = std::fs::File::open(path).with_context(|| {
            format!(
                "failed to open Parquet file for bloom filters: {}",
                path.display()
            )
        })?;

        let reader = SerializedFileReader::new(file).with_context(|| {
            format!(
                "failed to read Parquet metadata for bloom filters: {}",
                path.display()
            )
        })?;

        let metadata = reader.metadata();
        let num_row_groups = metadata.num_row_groups();

        let bloom_file = std::fs::File::open(path).with_context(|| {
            format!(
                "failed to open Parquet file for bloom reads: {}",
                path.display()
            )
        })?;

        let mut columns: HashMap<String, Vec<Sbbf>> = HashMap::new();
        let mut encodings: HashMap<String, ValueEncoding> = HashMap::new();
        let mut byte_size: usize = 0;
        // Track columns with read errors — these must be excluded entirely
        // to prevent `is_absent` from claiming "absent from all row groups"
        // when some row groups were simply unreadable.
        let mut poisoned_columns: HashSet<String> = HashSet::new();

        for rg_idx in 0..num_row_groups {
            let rg_meta = metadata.row_group(rg_idx);

            for col_idx in 0..rg_meta.num_columns() {
                let col_meta = rg_meta.column(col_idx);
                let col_name = col_meta.column_descr().name().to_owned();

                match Sbbf::read_from_column_chunk(col_meta, &bloom_file) {
                    Ok(Some(sbbf)) => {
                        byte_size += sbbf.num_blocks() * 32;
                        encodings
                            .insert(col_name.clone(), ValueEncoding::of(col_meta.column_descr()));
                        columns.entry(col_name).or_default().push(sbbf);
                    }
                    Ok(None) => {
                        poisoned_columns.insert(col_name);
                    }
                    Err(e) => {
                        tracing::debug!(
                            "bloom filter: error reading filter for column '{}' in {} row group {rg_idx}: {e}",
                            col_name,
                            path.display()
                        );
                        poisoned_columns.insert(col_name);
                    }
                }
            }
        }

        // Remove columns with incomplete coverage. If any row group's
        // bloom filter was unreadable, we cannot safely claim a value is
        // absent for that column — the missing row group might contain it.
        for col in &poisoned_columns {
            if let Some(removed) = columns.remove(col) {
                for sbbf in &removed {
                    byte_size -= sbbf.num_blocks() * 32;
                }
            }
        }

        Ok(Self {
            columns,
            encodings,
            byte_size,
        })
    }

    fn estimated_byte_size(&self) -> usize {
        self.byte_size
    }

    fn cache_name() -> &'static str {
        "bloom-filter"
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use tempfile::TempDir;

    use super::*;
    use crate::catalog::BloomFilterColumnConfig;
    use crate::index_cache::{BloomFilterCache, CacheableIndex};

    /// Create a CSV with bloom-filter-eligible string columns and write a
    /// segment that has bloom filters enabled. Returns (tmp_dir, parquet_path).
    async fn setup_segment_with_bloom() -> (TempDir, PathBuf) {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = csv_dir.join("events.csv");
        std::fs::write(
            &csv_path,
            "city,country,population\n\
             NYC,US,8000000\n\
             LA,US,4000000\n\
             Berlin,DE,3700000\n\
             Tokyo,JP,14000000\n",
        )
        .expect("write CSV");

        let bloom_configs = vec![
            BloomFilterColumnConfig {
                column: "city".to_owned(),
                fpp: 0.01,
                ndv: None,
            },
            BloomFilterColumnConfig {
                column: "country".to_owned(),
                fpp: 0.01,
                ndv: None,
            },
        ];
        let sink = crate::test_utils::local_warehouse_sink(&data_dir).await;
        let (_schema, seg_meta) = crate::test_utils::seal_test_segment(
            &sink,
            &data_dir,
            "events",
            &csv_path,
            None,
            crate::ingestion::flush::SealIndexConfig::default(),
            crate::iceberg_sink::SegmentWriteConfig {
                bloom_filter_columns: Some(&bloom_configs),
                ..Default::default()
            },
        )
        .await;

        let parquet_path = PathBuf::from(seg_meta.parquet_location.expect("the sealed data file"));
        assert!(parquet_path.exists(), "parquet file should exist");

        (tmp, parquet_path)
    }

    #[tokio::test]
    async fn load_bloom_filter_set_from_parquet() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        assert!(
            bfs.estimated_byte_size() > 0,
            "byte size should be non-zero"
        );
        assert!(
            !bfs.columns.is_empty(),
            "should have loaded bloom filters for at least one column"
        );
    }

    #[tokio::test]
    async fn is_absent_detects_missing_value() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        // "Paris" is NOT in the data — bloom filter should report absent.
        assert!(
            bfs.is_absent("city", b"Paris"),
            "Paris should be absent from city column"
        );
    }

    #[tokio::test]
    async fn is_absent_does_not_prune_present_value() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        // "NYC" IS in the data — bloom filter must not report absent.
        assert!(
            !bfs.is_absent("city", b"NYC"),
            "NYC should not be reported absent from city column"
        );
    }

    #[tokio::test]
    async fn is_absent_returns_false_for_unknown_column() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        // A column that doesn't exist or has no bloom filter should return false (safe).
        assert!(
            !bfs.is_absent("nonexistent_column", b"anything"),
            "unknown column should return false (safe, don't prune)"
        );
    }

    #[tokio::test]
    async fn should_prune_with_absent_value() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        let predicates = vec![("city".to_owned(), "Paris".to_owned())];
        assert!(
            bfs.should_prune(&predicates),
            "segment should be prunable when predicate value is absent"
        );
    }

    #[tokio::test]
    async fn should_prune_returns_false_when_value_present() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        let predicates = vec![("city".to_owned(), "NYC".to_owned())];
        assert!(
            !bfs.should_prune(&predicates),
            "segment should NOT be pruned when predicate value is present"
        );
    }

    #[tokio::test]
    async fn should_prune_any_absent_is_enough() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let bfs = BloomFilterSet::load_from_path(&parquet_path)
            .expect("loading bloom filters should succeed");

        // NYC is present, but "Paris" is absent — should prune because ANY
        // predicate being absent means the row can never satisfy all conditions.
        let predicates = vec![
            ("city".to_owned(), "NYC".to_owned()),
            ("city".to_owned(), "Paris".to_owned()),
        ];
        assert!(
            bfs.should_prune(&predicates),
            "segment should be pruned if any predicate value is absent"
        );
    }

    #[tokio::test]
    async fn bloom_filter_cache_loads_and_caches() {
        let (_tmp, parquet_path) = setup_segment_with_bloom().await;

        let cache = BloomFilterCache::new(100 * 1024 * 1024);
        assert_eq!(cache.entry_count(), 0, "cache should start empty");

        let bfs = cache
            .get_or_load(&parquet_path)
            .expect("get_or_load should succeed");

        assert_eq!(cache.entry_count(), 1, "cache should have one entry");
        assert!(
            cache.current_bytes() > 0,
            "cache should track non-zero bytes"
        );

        // Second access should be a cache hit (same Arc).
        let bfs2 = cache
            .get_or_load(&parquet_path)
            .expect("second get_or_load should succeed");
        assert!(
            Arc::ptr_eq(&bfs, &bfs2),
            "second access should return the same Arc (cache hit)"
        );
    }
    mod requested_remote_blooms {
        use super::*;
        use datafusion::arrow::array::{RecordBatch, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use futures::stream::BoxStream;
        use object_store::path::Path as ObjectPath;
        use object_store::{
            CopyOptions, GetOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectMeta,
            ObjectStore, ObjectStoreExt as _, PutMultipartOptions, PutOptions, PutPayload,
            PutResult,
        };
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;
        use parquet::schema::types::ColumnPath;
        use std::ops::Range;
        use std::sync::Mutex;

        #[derive(Debug, Default)]
        struct RangeStore {
            inner: object_store::memory::InMemory,
            ranges: Mutex<Vec<Range<u64>>>,
        }
        impl std::fmt::Display for RangeStore {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("BloomRangeStore")
            }
        }
        #[async_trait::async_trait]
        impl ObjectStore for RangeStore {
            async fn put_opts(
                &self,
                path: &ObjectPath,
                payload: PutPayload,
                opts: PutOptions,
            ) -> object_store::Result<PutResult> {
                self.inner.put_opts(path, payload, opts).await
            }
            async fn put_multipart_opts(
                &self,
                path: &ObjectPath,
                opts: PutMultipartOptions,
            ) -> object_store::Result<Box<dyn MultipartUpload>> {
                self.inner.put_multipart_opts(path, opts).await
            }
            async fn get_opts(
                &self,
                path: &ObjectPath,
                opts: GetOptions,
            ) -> object_store::Result<GetResult> {
                assert!(
                    !opts.head,
                    "cached-footer bloom loading must not issue HEAD"
                );
                let Some(GetRange::Bounded(range)) = &opts.range else {
                    panic!("bloom GET must have a bounded range")
                };
                self.ranges.lock().unwrap().push(range.clone());
                self.inner.get_opts(path, opts).await
            }
            fn delete_stream(
                &self,
                paths: BoxStream<'static, object_store::Result<ObjectPath>>,
            ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
                self.inner.delete_stream(paths)
            }
            fn list(
                &self,
                prefix: Option<&ObjectPath>,
            ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
                self.inner.list(prefix)
            }
            async fn list_with_delimiter(
                &self,
                prefix: Option<&ObjectPath>,
            ) -> object_store::Result<ListResult> {
                self.inner.list_with_delimiter(prefix).await
            }
            async fn copy_opts(
                &self,
                from: &ObjectPath,
                to: &ObjectPath,
                opts: CopyOptions,
            ) -> object_store::Result<()> {
                self.inner.copy_opts(from, to, opts).await
            }
        }

        fn bloom_bytes() -> (bytes::Bytes, Arc<ParquetMetaData>, Arc<Schema>) {
            bloom_bytes_with_a(vec!["a", "z", "a", "z"])
        }

        fn bloom_bytes_with_a(
            values: Vec<&str>,
        ) -> (bytes::Bytes, Arc<ParquetMetaData>, Arc<Schema>) {
            let schema = Arc::new(Schema::new(
                ["A", "B", "unused"]
                    .map(|name| Field::new(name, DataType::Utf8, false))
                    .to_vec(),
            ));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(StringArray::from(values)),
                    Arc::new(StringArray::from(vec!["a", "z", "a", "z"])),
                    Arc::new(StringArray::from(vec![
                        "unused-one",
                        "unused-two",
                        "unused-three",
                        "unused-four",
                    ])),
                ],
            )
            .unwrap();
            let properties = WriterProperties::builder()
                .set_max_row_group_row_count(Some(2))
                .set_bloom_filter_enabled(true)
                .set_column_bloom_filter_max_ndv(ColumnPath::from("A"), 4)
                .set_column_bloom_filter_max_ndv(ColumnPath::from("B"), 4)
                .set_column_bloom_filter_max_ndv(ColumnPath::from("unused"), 100_000)
                .set_column_bloom_filter_fpp(ColumnPath::from("unused"), 1e-16)
                .build();
            let mut bytes = Vec::new();
            let mut writer =
                ArrowWriter::try_new(&mut bytes, Arc::clone(&schema), Some(properties)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            let bytes = bytes::Bytes::from(bytes);
            let reader = SerializedFileReader::new(bytes.clone()).unwrap();
            let metadata = Arc::new(reader.metadata().clone());
            assert_eq!(metadata.num_row_groups(), 2);
            (bytes, metadata, schema)
        }

        fn bloom_ranges(metadata: &ParquetMetaData, index: usize) -> Vec<Range<u64>> {
            metadata
                .row_groups()
                .iter()
                .map(|group| {
                    let column = group.column(index);
                    let start = u64::try_from(column.bloom_filter_offset().unwrap()).unwrap();
                    let length = u64::try_from(column.bloom_filter_length().unwrap()).unwrap();
                    start..start + length
                })
                .collect()
        }

        #[tokio::test]
        async fn requested_bloom_io_reads_only_its_column_regions() {
            let (bytes, metadata, _) = bloom_bytes();
            let unused = bloom_ranges(&metadata, 2);
            for (index, name) in [(1, "B"), (0, "A")] {
                let store = Arc::new(RangeStore::default());
                let path = ObjectPath::from("actual.parquet");
                store.put(&path, bytes.clone().into()).await.unwrap();
                let requested = bloom_ranges(&metadata, index);
                assert!(
                    unused.iter().all(
                        |range| range.end - range.start > requested[0].end - requested[0].start
                    )
                );
                let loaded = BloomFilterSet::load_columns_from_store(
                    store.clone(),
                    path,
                    Arc::clone(&metadata),
                    &[name.to_owned()],
                )
                .await
                .unwrap();
                assert!(loaded.is_absent(name, b"m"));
                assert!(!loaded.is_absent(name, b"a"));
                assert!(!loaded.is_absent(name, b"z"));
                assert_eq!(loaded.columns.len(), 1);
                let reads = store.ranges.lock().unwrap().clone();
                assert!(!reads.is_empty());
                assert!(
                    reads.iter().all(|read| requested
                        .iter()
                        .any(|allowed| allowed.start <= read.start && read.end <= allowed.end)),
                    "GETs must exclude footer, data and unused-column bloom bytes: {reads:?}"
                );
                assert!(
                    requested
                        .iter()
                        .all(|allowed| reads.iter().any(|read| read.start == allowed.start))
                );
            }
        }

        fn without_second_group_coverage(
            metadata: &ParquetMetaData,
            malformed: bool,
        ) -> Arc<ParquetMetaData> {
            let mut groups = metadata.row_groups().to_vec();
            let mut columns = groups[1].columns().to_vec();
            columns[0] = columns[0]
                .clone()
                .into_builder()
                .set_bloom_filter_offset(if malformed {
                    columns[0].bloom_filter_offset()
                } else {
                    None
                })
                .set_bloom_filter_length(malformed.then_some(1))
                .build()
                .unwrap();
            groups[1] = groups[1]
                .clone()
                .into_builder()
                .set_column_metadata(columns)
                .build()
                .unwrap();
            Arc::new(
                metadata
                    .clone()
                    .into_builder()
                    .set_row_groups(groups)
                    .build(),
            )
        }

        fn assert_local_incomplete_bloom_coverage(
            bytes: &bytes::Bytes,
            metadata: &ParquetMetaData,
        ) {
            use parquet::file::metadata::ParquetMetaDataWriter;
            use parquet::file::writer::TrackedWrite;
            use std::io::Write as _;

            let footer_length =
                u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap());
            let data_end = bytes.len() - 8 - usize::try_from(footer_length).unwrap();
            let temporary = TempDir::new().unwrap();
            let path = temporary.path().join("missing-rowgroup-bloom.parquet");
            let mut output = TrackedWrite::new(std::fs::File::create(&path).unwrap());
            output.write_all(&bytes[..data_end]).unwrap();
            ParquetMetaDataWriter::new_with_tracked(output, metadata)
                .finish()
                .unwrap();
            let rewritten = std::fs::read(&path).unwrap();
            assert_eq!(
                &rewritten[..data_end],
                &bytes[..data_end],
                "original data and bloom regions must remain unchanged"
            );
            let loaded = BloomFilterSet::load_from_path(&path).unwrap();
            assert!(
                !loaded.is_absent("A", b"m"),
                "local incomplete row-group coverage cannot prove absence"
            );
            assert!(!loaded.is_absent("A", b"a"));
            assert!(!loaded.is_absent("A", b"z"));
            assert!(
                loaded.is_absent("B", b"m"),
                "local complete B coverage remains usable"
            );
        }

        #[tokio::test]
        async fn missing_or_unreadable_row_group_bloom_cannot_prove_absence() {
            let (bytes, metadata, _) = bloom_bytes();
            for malformed in [false, true] {
                let store = Arc::new(RangeStore::default());
                let path = ObjectPath::from("actual.parquet");
                store.put(&path, bytes.clone().into()).await.unwrap();
                let incomplete = without_second_group_coverage(&metadata, malformed);
                if !malformed {
                    assert_local_incomplete_bloom_coverage(&bytes, &incomplete);
                }
                let loaded = BloomFilterSet::load_columns_from_store(
                    store,
                    path,
                    incomplete,
                    &["A".to_owned(), "B".to_owned()],
                )
                .await
                .unwrap();
                assert!(
                    !loaded.is_absent("A", b"m"),
                    "partial A coverage cannot prune absent values"
                );
                assert!(
                    !loaded.is_absent("A", b"z"),
                    "present values must never be false-pruned"
                );
                assert!(
                    loaded.is_absent("B", b"m"),
                    "independent complete column remains usable"
                );
            }
        }
        fn absent_request(column: &str) -> crate::segment_query::AggregationRequest {
            crate::segment_query::AggregationRequest {
                group_by: vec![],
                aggregates: vec![],
                predicates: vec![crate::segment_query::EqualityPredicate {
                    column: column.to_owned(),
                    value: "m".to_owned(),
                }],
                range_predicates: vec![],
                exclusion_predicates: vec![],
                in_predicates: vec![],
            }
        }

        #[tokio::test]
        async fn segment_remote_bloom_coverage_accumulates_a_then_b_then_a() {
            use crate::segment_query::Segment;
            let (bytes, _, schema) = bloom_bytes();
            let temporary = TempDir::new().unwrap();
            let config = Arc::new(ObjectStorageConfig {
                endpoint: object_storage::IN_MEMORY_ENDPOINT.to_owned(),
                bucket: format!("incremental-bloom-{}", ulid::Ulid::new()),
                access_key_id: "test".to_owned(),
                secret_access_key: "test".to_owned(),
                region: "us-east-1".to_owned(),
                allow_http: true,
            });
            let size = u64::try_from(bytes.len()).unwrap();
            object_storage::build_object_store(&config)
                .unwrap()
                .put(&ObjectPath::from("immutable.parquet"), bytes.into())
                .await
                .unwrap();
            let location = format!("s3://{}/immutable.parquet", config.bucket);
            let segment = crate::parquet_segment::ParquetSegment::with_index_cache_and_location(
                temporary.path().to_owned(),
                schema,
                None,
                None,
                4,
                Arc::new(crate::index_cache::StarTreeIndexCache::new(0)),
                None,
                None,
                None,
                Some(location),
                size,
            )
            .with_object_store_config(config);
            assert!(!temporary.path().join("data.parquet").exists());
            let a = absent_request("A");
            let b = absent_request("B");
            segment.ensure_bloom(&a.predicates).await.unwrap();
            assert!(segment.can_prune(&a));
            assert!(!segment.can_prune(&b), "loading A must not mark B covered");
            segment.ensure_bloom(&b.predicates).await.unwrap();
            assert!(segment.can_prune(&a));
            assert!(segment.can_prune(&b));
            segment.ensure_bloom(&a.predicates).await.unwrap();
            assert!(segment.can_prune(&a));
            assert!(segment.can_prune(&b));
            let mut present = a;
            present.predicates[0].value = "z".to_owned();
            assert!(!segment.can_prune(&present));
        }
        async fn publish_bloom_version(
            directory: &Path,
            config: &Arc<ObjectStorageConfig>,
            key: &str,
            bytes: bytes::Bytes,
            schema: Arc<Schema>,
        ) -> crate::parquet_segment::ParquetSegment {
            let size = u64::try_from(bytes.len()).unwrap();
            object_storage::build_object_store(config)
                .unwrap()
                .put(&ObjectPath::from(key), bytes.into())
                .await
                .unwrap();
            crate::parquet_segment::ParquetSegment::with_index_cache_and_location(
                directory.to_owned(),
                schema,
                None,
                None,
                4,
                Arc::new(crate::index_cache::StarTreeIndexCache::new(0)),
                None,
                None,
                None,
                Some(format!("s3://{}/{key}", config.bucket)),
                size,
            )
            .with_object_store_config(Arc::clone(config))
        }

        #[tokio::test]
        async fn late_old_remote_bloom_fill_does_not_pollute_new_immutable_handle() {
            use crate::segment_query::Segment;
            let (old_bytes, _, schema) = bloom_bytes();
            let (new_bytes, _, new_schema) = bloom_bytes_with_a(vec!["a", "m", "a", "z"]);
            assert_eq!(schema, new_schema);
            let old_directory = TempDir::new().unwrap();
            let new_directory = TempDir::new().unwrap();
            let config = Arc::new(ObjectStorageConfig {
                endpoint: object_storage::IN_MEMORY_ENDPOINT.to_owned(),
                bucket: format!("versioned-bloom-{}", ulid::Ulid::new()),
                access_key_id: "test".to_owned(),
                secret_access_key: "test".to_owned(),
                region: "us-east-1".to_owned(),
                allow_http: true,
            });
            let old = publish_bloom_version(
                old_directory.path(),
                &config,
                "old.parquet",
                old_bytes,
                Arc::clone(&schema),
            )
            .await;
            let new = publish_bloom_version(
                new_directory.path(),
                &config,
                "new.parquet",
                new_bytes,
                schema,
            )
            .await;
            let absent = absent_request("A");
            new.ensure_bloom(&absent.predicates).await.unwrap();
            assert!(
                !new.can_prune(&absent),
                "new immutable generation contains m"
            );
            old.ensure_bloom(&absent.predicates).await.unwrap();
            assert!(
                old.can_prune(&absent),
                "late old generation still proves m absent"
            );
            assert!(
                !new.can_prune(&absent),
                "late old fill must not overwrite new generation coverage"
            );
            for value in ["a", "z"] {
                let mut present = absent.clone();
                present.predicates[0].value = value.to_owned();
                assert!(!old.can_prune(&present));
                assert!(!new.can_prune(&present));
            }
        }
    }

    /// FLA-219: the probe must hash what the Parquet writer hashed. One file
    /// with every bloom-eligible physical encoding, a present value above the
    /// signed range for the unsigned columns, and a value that is truly absent.
    #[test]
    fn typed_literal_probe_matches_writer_hash_for_every_encoding() {
        use datafusion::arrow::array::{
            ArrayRef, Date32Array, Float64Array, Int16Array, Int32Array, Int64Array, StringArray,
            UInt8Array, UInt32Array, UInt64Array,
        };
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::parquet::arrow::ArrowWriter;
        use datafusion::parquet::file::properties::WriterProperties;

        const BIG: i64 = 435_090_932_899_640_449;
        let columns: Vec<(&str, DataType, ArrayRef)> = vec![
            (
                "i16",
                DataType::Int16,
                Arc::new(Int16Array::from(vec![-3, 300])),
            ),
            (
                "u8",
                DataType::UInt8,
                Arc::new(UInt8Array::from(vec![7, 250])),
            ),
            (
                "i32",
                DataType::Int32,
                Arc::new(Int32Array::from(vec![-1, i32::MAX])),
            ),
            (
                "u32",
                DataType::UInt32,
                Arc::new(UInt32Array::from(vec![1, u32::MAX])),
            ),
            (
                "i64",
                DataType::Int64,
                Arc::new(Int64Array::from(vec![BIG, -BIG])),
            ),
            (
                "u64",
                DataType::UInt64,
                Arc::new(UInt64Array::from(vec![5, u64::MAX])),
            ),
            (
                "d32",
                DataType::Date32,
                Arc::new(Date32Array::from(vec![19_000, 19_001])),
            ),
            (
                "f64",
                DataType::Float64,
                Arc::new(Float64Array::from(vec![0.0, 1.5])),
            ),
            (
                "s",
                DataType::Utf8,
                Arc::new(StringArray::from(vec!["alpha", "beta"])),
            ),
        ];
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|(n, t, _)| Field::new(*n, t.clone(), false))
                .collect::<Vec<_>>(),
        ));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            columns.iter().map(|(_, _, a)| Arc::clone(a)).collect(),
        )
        .expect("batch");
        let tmp = TempDir::new().expect("tmp");
        let path = tmp.path().join("t.parquet");
        let props = WriterProperties::builder()
            .set_bloom_filter_enabled(true)
            .build();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(&path).expect("create"),
            schema,
            Some(props),
        )
        .expect("writer");
        writer.write(&batch).expect("write");
        writer.close().expect("close");

        let set = <BloomFilterSet as CacheableIndex>::load_from_path(&path).expect("load");
        let present: [(&str, &str); 11] = [
            ("i16", "300"),
            ("u8", "250"),
            ("i32", "2147483647"),
            ("u32", "4294967295"),
            ("i64", "435090932899640449"),
            ("u64", "18446744073709551615"),
            ("s", "beta"),
            ("i64", "-435090932899640449"),
            // Date32 is INT32 physical and probed with its 4-byte value.
            ("d32", "19001"),
            ("u64", "5"),
            ("u32", "1"),
        ];
        for (col, lit) in present {
            assert!(!set.is_literal_absent(col, lit), "{col}={lit} is present");
        }
        let absent: [(&str, &str); 7] = [
            ("i16", "301"),
            ("i32", "12345"),
            ("u32", "2"),
            ("i64", "435090932899640450"),
            ("u64", "6"),
            ("s", "gamma"),
            ("d32", "19002"),
        ];
        for (col, lit) in absent {
            assert!(set.is_literal_absent(col, lit), "{col}={lit} is absent");
        }
        // A literal that cannot be a value of the column, or a column whose
        // hashed bytes a text literal cannot reproduce (floats: +0.0/-0.0/NaN),
        // proves nothing. This is correct behaviour, not a fallback: "cannot
        // prove absent" must never prune a segment. (`f64=2.5` is truly absent
        // yet must still not be reported absent.)
        for (col, lit) in [
            ("i16", "99999999999"),
            ("i32", "not-a-number"),
            ("u64", "-1"),
            ("f64", "2.5"),
        ] {
            assert!(
                !set.is_literal_absent(col, lit),
                "{col}={lit} proves nothing"
            );
        }
    }

    /// FLA-228: a `UInt64` column sealed into Iceberg is a scale-0 decimal, hashed
    /// as its big-endian bytes. The probe must hash the same bytes, so a truly
    /// absent value is pruned and no present value, whatever its size, is.
    #[test]
    fn decimal_bridged_unsigned_probe_matches_writer_hash() {
        use datafusion::arrow::array::{ArrayRef, Decimal128Array};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::parquet::arrow::ArrowWriter;
        use datafusion::parquet::file::properties::WriterProperties;

        let values: ArrayRef = Arc::new(
            Decimal128Array::from(vec![5_i128, i128::from(u64::MAX)])
                .with_precision_and_scale(20, 0)
                .expect("decimal(20,0)"),
        );
        let schema = Arc::new(Schema::new(vec![Field::new(
            "u64",
            DataType::Decimal128(20, 0),
            false,
        )]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![values]).expect("batch");
        let tmp = TempDir::new().expect("tmp");
        let path = tmp.path().join("t.parquet");
        let props = WriterProperties::builder()
            .set_bloom_filter_enabled(true)
            .build();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(&path).expect("create"),
            schema,
            Some(props),
        )
        .expect("writer");
        writer.write(&batch).expect("write");
        writer.close().expect("close");

        let set = <BloomFilterSet as CacheableIndex>::load_from_path(&path).expect("load");
        for present in ["5", "18446744073709551615"] {
            assert!(
                !set.is_literal_absent("u64", present),
                "{present} is present"
            );
        }
        for absent in ["6", "18446744073709551613"] {
            assert!(set.is_literal_absent("u64", absent), "{absent} is absent");
        }
        // Wider than the stored 9 bytes: cannot be a value, proves nothing.
        assert!(!set.is_literal_absent("u64", &i128::MAX.to_string()));
        assert!(!set.is_literal_absent("u64", "not-a-number"));
    }
}
