//! One immutable, cheaply cloned view of a table.
//!
//! A query takes one [`TableSnapshot`] at planning and builds its whole plan
//! from it: the sealed segments, the hot mutable segments with the row count
//! visible in each, and the validity generation for both. Writers build the
//! next snapshot and swap it in one step, so a reader never combines a sealed
//! segment with a bitmap from a different publication.
//!
//! The snapshot holds no lock while a reader uses it. The provider's snapshot
//! lock is held only long enough to clone or replace the `Arc`. A seal retires a
//! segment by publishing a list without it; readers of older snapshots keep the
//! old segment's `Arc` (and its rows) alive until they drop it.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use anyhow::Context as _;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::memory_pool::MemoryReservation;
use roaring::RoaringBitmap;

use crate::bitmap_registry::TableValidity;
use crate::catalog::SegmentMetadata;
use crate::ingestion::mutable_segment::MutableSegment;
use crate::parquet_segment::ParquetSegment;
use crate::segment_query::{AggregationRequest, Segment as _};

/// One mutable segment as a snapshot saw it.
///
/// `visible_rows` is the row count at capture; appends after the capture are
/// invisible to this view even though they land in the same live segment. The
/// bitmap is the copy-on-write validity generation captured with the rows.
#[derive(Clone)]
pub struct MutableSegmentView {
    segment: Arc<MutableSegment>,
    visible_rows: usize,
    validity: Option<Arc<RoaringBitmap>>,
}

impl MutableSegmentView {
    #[must_use]
    pub const fn new(
        segment: Arc<MutableSegment>,
        visible_rows: usize,
        validity: Option<Arc<RoaringBitmap>>,
    ) -> Self {
        Self {
            segment,
            visible_rows,
            validity,
        }
    }

    #[must_use]
    pub const fn segment(&self) -> &Arc<MutableSegment> {
        &self.segment
    }

    #[must_use]
    pub const fn visible_rows(&self) -> usize {
        self.visible_rows
    }

    #[must_use]
    pub const fn validity(&self) -> Option<&Arc<RoaringBitmap>> {
        self.validity.as_ref()
    }

    /// Materialize this view's rows in the table schema, projected.
    ///
    /// # Errors
    /// A poisoned segment lock or an Arrow build failure.
    pub fn materialize(&self, projection: Option<&[usize]>) -> anyhow::Result<Vec<RecordBatch>> {
        self.segment
            .snapshot_projected_at(projection, self.visible_rows, self.validity.as_ref())
    }
}

impl std::fmt::Debug for MutableSegmentView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MutableSegmentView")
            .field("partition", &self.segment.partition())
            .field("visible_rows", &self.visible_rows)
            .field("upsert", &self.segment.is_upsert())
            .finish_non_exhaustive()
    }
}

/// The memory pool consumer kept segment handles are counted under.
pub const SEGMENT_HANDLE_CONSUMER: &str = "segment-handles";

/// The table and settings a segment handle was built for. A handle is kept
/// from one capture to the next only while these are unchanged.
#[derive(PartialEq)]
struct ReaderConfig {
    table_uuid: String,
    schema: datafusion::arrow::datatypes::SchemaRef,
    star_tree: Option<crate::star_tree::config::StarTreeConfig>,
    inverted_columns: Option<Arc<[String]>>,
    bloom_columns: Arc<[String]>,
    range_columns: Option<Arc<[String]>>,
}

/// The sealed segment handles of one capture, kept so the next capture of the
/// same table reuses what they have loaded. It holds no rows and no validity.
#[derive(Clone)]
pub struct SealedHandles {
    reader: Arc<ReaderConfig>,
    metadata: Arc<[SegmentMetadata]>,
    handles: Arc<[Arc<ParquetSegment>]>,
}

impl SealedHandles {
    /// The table the handles were built for.
    pub(crate) fn table_uuid(&self) -> &str {
        &self.reader.table_uuid
    }
}

impl std::fmt::Debug for SealedHandles {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SealedHandles")
            .field("segments", &self.handles.len())
            .finish_non_exhaustive()
    }
}

/// An immutable view of one table at one publication point.
///
/// Cheap to clone: every list is shared through an `Arc` and the validity
/// bitmaps are the copy-on-write `Arc`s from [`crate::bitmap_registry`].
#[derive(Clone)]
pub struct TableSnapshot {
    /// Set when `sealed` holds handles built from a catalog capture.
    reader: Option<Arc<ReaderConfig>>,
    table_uuid: Option<String>,
    schema: datafusion::arrow::datatypes::SchemaRef,
    sealed_metadata: Arc<[SegmentMetadata]>,
    /// Sealed segments without a bound validity generation; readers bind
    /// [`Self::validity`] when they build a scan.
    sealed: Arc<[Arc<ParquetSegment>]>,
    mutable: Arc<[MutableSegmentView]>,
    validity: Option<Arc<TableValidity>>,
}

impl std::fmt::Debug for TableSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TableSnapshot")
            .field("table_uuid", &self.table_uuid)
            .field("sealed_segments", &self.sealed.len())
            .field("mutable_segments", &self.mutable.len())
            .field("validity_segments", &self.validity.is_some())
            .finish_non_exhaustive()
    }
}

impl TableSnapshot {
    #[must_use]
    pub(crate) const fn new(
        table_uuid: Option<String>,
        schema: datafusion::arrow::datatypes::SchemaRef,
        sealed_metadata: Arc<[SegmentMetadata]>,
        sealed: Arc<[Arc<ParquetSegment>]>,
        mutable: Arc<[MutableSegmentView]>,
        validity: Option<Arc<TableValidity>>,
    ) -> Self {
        Self {
            reader: None,
            table_uuid,
            schema,
            sealed_metadata,
            sealed,
            mutable,
            validity,
        }
    }

    #[must_use]
    pub const fn schema(&self) -> &datafusion::arrow::datatypes::SchemaRef {
        &self.schema
    }

    #[must_use]
    pub fn table_uuid(&self) -> Option<&str> {
        self.table_uuid.as_deref()
    }

    #[must_use]
    pub fn sealed_metadata(&self) -> &[SegmentMetadata] {
        &self.sealed_metadata
    }

    #[must_use]
    pub fn mutable(&self) -> &[MutableSegmentView] {
        &self.mutable
    }

    #[must_use]
    pub fn validity(&self) -> Option<&TableValidity> {
        self.validity.as_deref()
    }

    /// The rows of this publication, sealed and in memory.
    ///
    /// # Errors
    /// A mutable segment holds more rows than a bitmap can address.
    pub fn row_counts(&self) -> anyhow::Result<RowCounts> {
        let mut counts = RowCounts::sealed(&self.sealed_metadata, self.validity())?;
        for view in self.mutable.iter() {
            let live = match view.validity() {
                Some(bitmap) => {
                    let end =
                        u32::try_from(view.visible_rows()).context("visible row count overflow")?;
                    usize::try_from(bitmap.range_cardinality(0..end))?
                }
                None => view.visible_rows(),
            };
            counts.add(view.visible_rows(), live);
        }
        Ok(counts)
    }

    /// The shared validity generation, for a publication that did not change it.
    #[must_use]
    pub(crate) fn validity_arc(&self) -> Option<Arc<TableValidity>> {
        self.validity.as_ref().map(Arc::clone)
    }

    /// The sealed segment handles, for the next capture of this table.
    #[must_use]
    pub fn sealed_handles(&self) -> Option<SealedHandles> {
        self.reader.as_ref().map(|reader| SealedHandles {
            reader: Arc::clone(reader),
            metadata: Arc::clone(&self.sealed_metadata),
            handles: Arc::clone(&self.sealed),
        })
    }

    /// The sealed segments bound to this snapshot's validity generation. A
    /// segment with no bitmap is the shared handle itself.
    #[must_use]
    pub fn sealed_segments(&self) -> Vec<Arc<ParquetSegment>> {
        self.sealed
            .iter()
            .map(|segment| {
                self.validity
                    .as_ref()
                    .zip(segment.catalog_segment_id())
                    .and_then(|(validity, id)| validity.segment(id))
                    .map_or_else(
                        || Arc::clone(segment),
                        |bitmap| {
                            Arc::new(segment.publication_snapshot().with_validity(Some(bitmap)))
                        },
                    )
            })
            .collect()
    }

    /// Every mutable view's rows in the table schema, projected.
    ///
    /// # Errors
    /// A poisoned segment lock or an Arrow build failure.
    pub fn materialize_mutable(
        &self,
        projection: Option<&[usize]>,
    ) -> anyhow::Result<Vec<RecordBatch>> {
        let mut batches = Vec::new();
        for view in self.mutable.iter() {
            batches.extend(view.materialize(projection)?);
        }
        Ok(batches)
    }

    /// [`Self::materialize_mutable`] for the partitions that can hold rows
    /// `request` matches. A partition whose statistics or dictionaries rule it
    /// out is not read; both cover every row it holds, so more than the view.
    ///
    /// # Errors
    /// As [`Self::materialize_mutable`].
    pub(crate) fn materialize_matching(
        &self,
        projection: Option<&[usize]>,
        request: &AggregationRequest,
    ) -> anyhow::Result<Vec<RecordBatch>> {
        let mut batches = Vec::new();
        for view in self.mutable.iter() {
            if !view.segment.can_prune(request) {
                batches.extend(view.materialize(projection)?);
            }
        }
        Ok(batches)
    }
}

/// How many rows a table holds, counted from metadata and validity bitmaps.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RowCounts {
    /// Rows a query sees.
    pub live: usize,
    /// Stored rows an upsert replaced.
    pub superseded: usize,
}

impl RowCounts {
    const fn add(&mut self, stored: usize, live: usize) {
        self.live += live;
        self.superseded += stored - live;
    }

    /// The counts of sealed segments under one validity generation. A segment
    /// without a bitmap has every row live.
    ///
    /// # Errors
    /// A bitmap holds more rows than can be counted.
    pub fn sealed(
        segments: &[SegmentMetadata],
        validity: Option<&TableValidity>,
    ) -> anyhow::Result<Self> {
        let mut counts = Self::default();
        for segment in segments {
            let live = match validity.and_then(|validity| validity.segment(&segment.id)) {
                Some(bitmap) => usize::try_from(bitmap.len()).context("live row count overflow")?,
                None => segment.row_count,
            };
            counts.add(segment.row_count, live);
        }
        Ok(counts)
    }
}

/// The tables, caches and validity registry one snapshot construction reads.
pub struct SnapshotCatalog<'a> {
    pub catalog: &'a Arc<RwLock<crate::catalog::Catalog>>,
    pub bitmaps: Option<&'a crate::bitmap_registry::BitmapRegistry>,
    pub table_name: &'a str,
    pub star_tree_cache: &'a Arc<crate::index_cache::StarTreeIndexCache>,
    pub inverted_cache: Option<&'a Arc<crate::index_cache::InvertedIndexCache>>,
    pub bloom_cache: Option<&'a Arc<crate::index_cache::BloomFilterCache>>,
    pub range_cache: Option<&'a Arc<crate::index_cache::RangeIndexCache>>,
    pub metadata_cache: &'a Arc<crate::parquet_metadata_cache::ParquetMetadataCache>,
    pub column_cache: Option<&'a Arc<crate::column_cache::DecodedColumnCache>>,
    /// The consumer the segment handles count what they hold against.
    pub handle_account: Option<&'a Arc<MemoryReservation>>,
    pub object_store: Option<&'a Arc<crate::object_storage::ObjectStorageConfig>>,
}

impl std::fmt::Debug for SnapshotCatalog<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapshotCatalog")
            .field("table_name", &self.table_name)
            .finish_non_exhaustive()
    }
}

/// Refuse a query-side capture of a committed upsert generation whose segments
/// have no validity bitmap: without it every superseded row would read as live.
///
/// This is a query gate, not a publication gate. Writers may legitimately pass
/// through states this refuses; only serving them is unsafe.
pub(crate) fn ensure_upsert_validity(
    upsert: bool,
    sealed: &[crate::catalog::SegmentMetadata],
    validity: Option<&crate::bitmap_registry::TableValidity>,
) -> anyhow::Result<()> {
    if !upsert || sealed.is_empty() {
        return Ok(());
    }
    let generation = validity.context("committed upsert table has no validity generation")?;
    for segment in sealed {
        anyhow::ensure!(
            generation.segment(&segment.id).is_some(),
            "committed native segment '{}' has missing validity",
            segment.id
        );
    }
    Ok(())
}

/// A cheap reader-side capture of one table's sealed membership.
///
/// Everything here is a clone of catalog state (metadata, schema, reader
/// policy, index configuration and validity) plus the process caches needed to
/// construct [`ParquetSegment`]s later. [`TableSnapshot::capture_catalog`]
/// reads all of it under one catalog guard; nothing that opens a segment's
/// index directory or parses a footer happens while the guard is held.
pub struct CatalogCapture {
    table_name: String,
    reader: Arc<ReaderConfig>,
    /// Whether the table's settings make it an upsert table.
    upsert: bool,
    sealed_metadata: Vec<SegmentMetadata>,
    data_dir: std::path::PathBuf,
    index_catalog: Arc<dyn crate::index_catalog::IndexCatalog>,
    validity: Option<Arc<TableValidity>>,
    star_tree_cache: Arc<crate::index_cache::StarTreeIndexCache>,
    inverted_cache: Option<Arc<crate::index_cache::InvertedIndexCache>>,
    bloom_cache: Option<Arc<crate::index_cache::BloomFilterCache>>,
    range_cache: Option<Arc<crate::index_cache::RangeIndexCache>>,
    metadata_cache: Arc<crate::parquet_metadata_cache::ParquetMetadataCache>,
    column_cache: Option<Arc<crate::column_cache::DecodedColumnCache>>,
    handle_account: Option<Arc<MemoryReservation>>,
    object_store: Option<Arc<crate::object_storage::ObjectStorageConfig>>,
}

impl std::fmt::Debug for CatalogCapture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatalogCapture")
            .field("table_uuid", &self.reader.table_uuid)
            .field("sealed_segments", &self.sealed_metadata.len())
            .field("validity_segments", &self.validity.is_some())
            .finish_non_exhaustive()
    }
}

impl CatalogCapture {
    /// The FLA-239 query gate, run on the same catalog guard that captured the
    /// sealed membership and validity, before any `ParquetSegment` is built.
    pub(crate) fn ensure_upsert_validity(&self) -> anyhow::Result<()> {
        ensure_upsert_validity(self.upsert, &self.sealed_metadata, self.validity.as_deref())
    }

    /// Build the sealed generation and its [`ParquetSegment`] handles, keeping
    /// every handle of `previous` whose segment and table settings are
    /// unchanged, with whatever it has loaded.
    ///
    /// Call this after the catalog guard is released: constructing a segment
    /// checks its index files on disk.
    #[must_use]
    pub fn into_snapshot(self, previous: Option<&SealedHandles>) -> TableSnapshot {
        let previous = previous.filter(|previous| previous.reader == self.reader);
        let (metadata, handles) = match previous {
            Some(previous) if *previous.metadata == *self.sealed_metadata => (
                Arc::clone(&previous.metadata),
                Arc::clone(&previous.handles),
            ),
            _ => {
                let kept: HashMap<&str, (&SegmentMetadata, &Arc<ParquetSegment>)> = previous
                    .map(|previous| {
                        previous
                            .metadata
                            .iter()
                            .zip(previous.handles.iter())
                            .map(|(metadata, handle)| (metadata.id.as_str(), (metadata, handle)))
                            .collect()
                    })
                    .unwrap_or_default();
                let handles: Vec<Arc<ParquetSegment>> = self
                    .sealed_metadata
                    .iter()
                    .map(|segment| match kept.get(segment.id.as_str()) {
                        Some((metadata, handle)) if *metadata == segment => Arc::clone(handle),
                        _ => Arc::new(self.open_segment(segment)),
                    })
                    .collect();
                (Arc::from(self.sealed_metadata), Arc::from(handles))
            }
        };
        let mut snapshot = TableSnapshot::new(
            Some(self.reader.table_uuid.clone()),
            Arc::clone(&self.reader.schema),
            metadata,
            handles,
            Arc::from(Vec::new()),
            self.validity,
        );
        snapshot.reader = Some(self.reader);
        snapshot
    }

    fn open_segment(&self, segment: &SegmentMetadata) -> ParquetSegment {
        let reader = &self.reader;
        let seg_dir = self
            .data_dir
            .join("tables")
            .join(&self.table_name)
            .join(&segment.id);
        let mut handle = ParquetSegment::with_index_cache_and_location(
            seg_dir,
            Arc::clone(&reader.schema),
            reader.star_tree.clone(),
            None,
            segment.row_count,
            Arc::clone(&self.star_tree_cache),
            self.inverted_cache.as_ref().map(Arc::clone),
            self.bloom_cache.as_ref().map(Arc::clone),
            self.range_cache.as_ref().map(Arc::clone),
            segment.parquet_location.clone(),
            segment.size_bytes,
        )
        .with_metadata_cache(Arc::clone(&self.metadata_cache));
        if let Some(column_cache) = &self.column_cache {
            handle = handle.with_column_cache(Arc::clone(column_cache));
        }
        if segment.parquet_location.starts_with("s3://")
            && let Some(object_store) = &self.object_store
        {
            handle = handle.with_object_store_config(Arc::clone(object_store));
        }
        let star_tree_hash = reader
            .star_tree
            .as_ref()
            .map(crate::star_tree::config::StarTreeConfig::config_hash);
        let handle = handle
            .with_index_columns(
                reader.inverted_columns.clone(),
                Some(Arc::clone(&reader.bloom_columns)),
            )
            .with_index_catalog(
                Arc::clone(&self.index_catalog),
                &self.table_name,
                segment.indexes.clone(),
                star_tree_hash.as_deref(),
            );
        match &self.handle_account {
            // After the index record is attached, which the count includes.
            Some(account) => handle.with_memory_account(account),
            None => handle,
        }
    }
}

impl TableSnapshot {
    /// Capture one table's sealed membership, validity and reader policy under
    /// a single catalog read.
    ///
    /// The capture is cheap clones; [`CatalogCapture::into_snapshot`] builds
    /// the scan-capable sealed list afterwards, with no catalog lock held.
    ///
    /// # Errors
    /// The table is missing or a lock is poisoned.
    pub fn capture_catalog(input: &SnapshotCatalog<'_>) -> anyhow::Result<CatalogCapture> {
        let catalog = input
            .catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?;
        let table = catalog
            .get_table(input.table_name)
            .with_context(|| format!("table '{}' not found in catalog", input.table_name))?;
        let validity =
            crate::bitmap_registry::current_table_validity(input.bitmaps, input.table_name)
                .map_err(|error| anyhow::anyhow!("validity registry unavailable: {error}"))?
                .map(Arc::new);
        let sealed_metadata = table.segments().to_vec();
        let capture = CatalogCapture {
            table_name: input.table_name.to_owned(),
            reader: Arc::new(ReaderConfig {
                table_uuid: table.table_uuid().to_owned(),
                schema: Arc::clone(table.schema()),
                star_tree: table.star_tree_config().cloned(),
                inverted_columns: table.inverted_index_columns().map(Arc::<[String]>::from),
                bloom_columns: Arc::from(table.bloom_filter_column_names()),
                range_columns: table.range_index_columns().map(Arc::<[String]>::from),
            }),
            upsert: table.upsert_config().is_some(),
            sealed_metadata,
            data_dir: catalog.data_dir().to_path_buf(),
            index_catalog: Arc::new(crate::index_catalog::ManifestIndexCatalog::from_table(
                input.table_name,
                table,
            )),
            validity,
            star_tree_cache: Arc::clone(input.star_tree_cache),
            inverted_cache: input.inverted_cache.map(Arc::clone),
            bloom_cache: input.bloom_cache.map(Arc::clone),
            range_cache: input.range_cache.map(Arc::clone),
            metadata_cache: Arc::clone(input.metadata_cache),
            column_cache: input.column_cache.map(Arc::clone),
            handle_account: input.handle_account.map(Arc::clone),
            object_store: input.object_store.map(Arc::clone),
        };
        drop(catalog);
        Ok(capture)
    }

    /// Attach the mutable views a publication captured.
    #[must_use]
    pub(crate) fn with_mutable(mut self, mutable: Arc<[MutableSegmentView]>) -> Self {
        self.mutable = mutable;
        self
    }
}

/// The next snapshot after a mutable or validity publication.
///
/// The sealed generation is unchanged, so its shared `Arc`s carry over.
#[must_use]
pub(crate) fn next_mutable_snapshot(
    current: &TableSnapshot,
    mutable: Arc<[MutableSegmentView]>,
    validity: Option<Arc<TableValidity>>,
) -> TableSnapshot {
    TableSnapshot {
        mutable,
        validity,
        ..current.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    fn schema() -> datafusion::arrow::datatypes::SchemaRef {
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
    }

    fn batch(ids: &[i64]) -> RecordBatch {
        RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(ids.to_vec()))]).unwrap()
    }

    fn sealed_metadata(id: &str) -> SegmentMetadata {
        SegmentMetadata {
            id: id.to_owned(),
            row_count: 3,
            size_bytes: 100,
            parquet_location: format!("/data/tables/events/{id}/data.parquet"),
            indexes: crate::index_state::SegmentIndexes::default(),
        }
    }

    fn capture_events(
        catalog: &Arc<RwLock<crate::catalog::Catalog>>,
        previous: Option<&SealedHandles>,
    ) -> TableSnapshot {
        let star_tree_cache = Arc::new(crate::index_cache::StarTreeIndexCache::new(0));
        let metadata_cache = Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0));
        TableSnapshot::capture_catalog(&SnapshotCatalog {
            catalog,
            bitmaps: None,
            table_name: "events",
            star_tree_cache: &star_tree_cache,
            inverted_cache: None,
            bloom_cache: None,
            range_cache: None,
            metadata_cache: &metadata_cache,
            column_cache: None,
            handle_account: None,
            object_store: None,
        })
        .unwrap()
        .into_snapshot(previous)
    }

    #[test]
    fn a_capture_keeps_the_handles_of_unchanged_segments() {
        let directory = tempfile::tempdir().unwrap();
        let mut catalog = crate::catalog::Catalog::new(directory.path());
        catalog.create_table("events", schema()).unwrap();
        catalog
            .add_segment("events", sealed_metadata("first"))
            .unwrap();
        let catalog = Arc::new(RwLock::new(catalog));
        let first = capture_events(&catalog, None);
        let kept = first.sealed_handles().unwrap();

        let unchanged = capture_events(&catalog, Some(&kept));
        assert!(
            Arc::ptr_eq(&unchanged.sealed, &first.sealed),
            "an idle table reuses the whole list"
        );

        catalog
            .write()
            .unwrap()
            .add_segment("events", sealed_metadata("second"))
            .unwrap();
        let grown = capture_events(&catalog, Some(&kept));
        assert_eq!(grown.sealed.len(), 2);
        assert!(Arc::ptr_eq(&grown.sealed[0], &first.sealed[0]));
        assert_eq!(
            first.sealed_metadata().len(),
            1,
            "an earlier capture does not see a later publication"
        );
    }

    #[test]
    fn a_dropped_and_recreated_table_gets_new_handles() {
        let directory = tempfile::tempdir().unwrap();
        let mut catalog = crate::catalog::Catalog::new(directory.path());
        catalog.create_table("events", schema()).unwrap();
        catalog
            .add_segment("events", sealed_metadata("first"))
            .unwrap();
        let catalog = Arc::new(RwLock::new(catalog));
        let first = capture_events(&catalog, None);
        {
            let mut catalog = catalog.write().unwrap();
            catalog.drop_table("events").unwrap();
            catalog.create_table("events", schema()).unwrap();
            catalog
                .add_segment("events", sealed_metadata("first"))
                .unwrap();
        }
        let recreated = capture_events(&catalog, first.sealed_handles().as_ref());
        assert!(!Arc::ptr_eq(&recreated.sealed[0], &first.sealed[0]));
    }

    #[test]
    fn handles_are_counted_until_the_last_one_using_them_is_dropped() {
        use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, UnboundedMemoryPool};
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let account = Arc::new(MemoryConsumer::new(SEGMENT_HANDLE_CONSUMER).register(&pool));
        let directory = tempfile::tempdir().unwrap();
        let mut catalog = crate::catalog::Catalog::new(directory.path());
        catalog.create_table("events", schema()).unwrap();
        for id in ["first", "second"] {
            catalog.add_segment("events", sealed_metadata(id)).unwrap();
        }
        let catalog = Arc::new(RwLock::new(catalog));
        let star_tree_cache = Arc::new(crate::index_cache::StarTreeIndexCache::new(0));
        let metadata_cache = Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0));
        let snapshot = TableSnapshot::capture_catalog(&SnapshotCatalog {
            catalog: &catalog,
            bitmaps: None,
            table_name: "events",
            star_tree_cache: &star_tree_cache,
            inverted_cache: None,
            bloom_cache: None,
            range_cache: None,
            metadata_cache: &metadata_cache,
            column_cache: None,
            handle_account: Some(&account),
            object_store: None,
        })
        .unwrap()
        .into_snapshot(None);
        let held = pool.reserved();
        assert!(held > 0, "two handles are counted");
        let reader = snapshot.sealed_segments();
        drop(snapshot);
        assert_eq!(pool.reserved(), held, "a reader still uses them");
        drop(reader);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn row_counts_include_unsealed_rows_and_leave_out_superseded_ones() {
        let segment = Arc::new(MutableSegment::new_with_upsert(schema(), 0, 0));
        segment.append(batch(&[10, 20, 30]), 1).unwrap();
        segment.invalidate_row(0).unwrap();
        let view = MutableSegmentView::new(
            Arc::clone(&segment),
            3,
            segment.validity_snapshot().unwrap(),
        );
        let snapshot = TableSnapshot::new(
            None,
            schema(),
            Arc::from(Vec::new()),
            Arc::from(Vec::new()),
            Arc::from(vec![view]),
            None,
        );
        assert_eq!(
            snapshot.row_counts().unwrap(),
            RowCounts {
                live: 2,
                superseded: 1
            }
        );
    }

    #[test]
    fn a_view_keeps_the_rows_and_validity_it_was_captured_with() {
        let segment = Arc::new(MutableSegment::new_with_upsert(schema(), 0, 0));
        segment.append(batch(&[10, 20]), 1).unwrap();
        let validity = segment.validity_snapshot().unwrap();
        let view = MutableSegmentView::new(Arc::clone(&segment), 2, validity);
        let snapshot = TableSnapshot::new(
            Some("uuid".to_owned()),
            schema(),
            Arc::from(Vec::new()),
            Arc::from(Vec::new()),
            Arc::from(vec![view]),
            None,
        );

        // A later writer batch appends a row and invalidates the first one. The
        // snapshot must not see either change.
        segment.append(batch(&[30]), 2).unwrap();
        segment.invalidate_row(0).unwrap();

        let visible = snapshot.materialize_mutable(None).unwrap();
        let ids: Vec<i64> = visible
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(ids, vec![10, 20]);

        // A fresh capture sees the new row and the invalidation together.
        let rows = segment.num_rows();
        let fresh = MutableSegmentView::new(
            Arc::clone(&segment),
            rows,
            segment.validity_snapshot().unwrap(),
        );
        let fresh_ids: Vec<i64> = fresh
            .materialize(None)
            .unwrap()
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(fresh_ids, vec![20, 30]);
    }
}
