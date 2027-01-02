// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Shared test utilities for unit tests across modules.
//!
//! This module is only compiled when `cfg(test)` is enabled, so it is
//! available to `src/` unit tests but NOT to integration tests in
//! `tests/` (which must inline their own helpers).

use std::path::Path;
use std::sync::Arc;

use datafusion::arrow::array::Int64Array;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::parquet::arrow::ArrowWriter;

/// A shared pool with no limit, for sealing outside a server.
#[must_use]
pub fn unbounded_pool() -> &'static Arc<dyn datafusion::execution::memory_pool::MemoryPool> {
    static POOL: std::sync::LazyLock<Arc<dyn datafusion::execution::memory_pool::MemoryPool>> =
        std::sync::LazyLock::new(|| {
            Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default())
        });
    &POOL
}

/// Write a minimal valid Parquet file at the given path.
///
/// Creates parent directories if they don't exist. The file contains a
/// single column `x: Int64` with three rows `[1, 2, 3]`.
pub fn write_valid_parquet(path: &Path) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("should create segment dir");
    }

    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )
    .expect("should create record batch");

    let file = std::fs::File::create(path).expect("should create parquet file");
    let mut writer =
        ArrowWriter::try_new(file, Arc::clone(&schema), None).expect("should create writer");
    writer.write(&batch).expect("should write batch");
    writer.close().expect("should close writer");
}

/// An [`IcebergSink`](crate::iceberg_sink::IcebergSink) over a
/// [`FileCatalog`](crate::iceberg_file_catalog::FileCatalog) in a fresh temp
/// directory, with a local warehouse and no services running.
///
/// The returned [`tempfile::TempDir`] holds the catalog directory
/// (`<dir>/catalog`) and the warehouse (`<dir>/warehouse`); keep it alive for
/// the test. To reopen after a restart, drop the sink and call
/// [`IcebergSink::open_file_catalog`](crate::iceberg_sink::IcebergSink::open_file_catalog)
/// with the same paths.
///
/// # Panics
/// If the temp directory or the catalog cannot be created.
pub async fn file_catalog_sink(
    namespace: &str,
) -> (tempfile::TempDir, crate::iceberg_sink::IcebergSink) {
    let dir = tempfile::tempdir().expect("temp dir");
    let file_io =
        iceberg::io::FileIOBuilder::new(Arc::new(iceberg::io::LocalFsStorageFactory)).build();
    let sink = crate::iceberg_sink::IcebergSink::open_file_catalog(
        &dir.path().join("catalog"),
        dir.path().join("warehouse").to_str().expect("utf8 path"),
        file_io,
        namespace,
    )
    .await
    .expect("open file catalog sink");
    (dir, sink)
}

/// A writer sink whose Iceberg warehouse is `<data_dir>/warehouse`, so sealed
/// data files live under the caller's own temp directory and are removed with
/// it (unlike [`file_catalog_sink`], whose directory the sink's `TempDir` owns).
///
/// # Panics
/// If the directory or the sink cannot be created.
pub async fn local_warehouse_sink(data_dir: &Path) -> crate::iceberg_sink::IcebergSink {
    std::fs::create_dir_all(data_dir).expect("create data dir");
    crate::iceberg_sink::IcebergSink::open_writer_warehouse(data_dir, None, "flaredb", None)
        .await
        .expect("open local warehouse sink")
}

/// [`file_catalog_sink`] for a test that is not async, shared as the planner and
/// the session take it. Keep the returned [`tempfile::TempDir`] alive.
///
/// # Panics
/// If the runtime or the sink cannot be created.
pub fn file_catalog_sink_blocking() -> (tempfile::TempDir, Arc<crate::iceberg_sink::IcebergSink>) {
    let (dir, sink) = block_on_new_thread(file_catalog_sink("flaredb"));
    (dir, Arc::new(sink))
}

/// Drive `future` on its own thread and runtime, so a test that is already
/// inside a Tokio runtime can still build its fixtures synchronously.
fn block_on_new_thread<T: Send>(future: impl std::future::Future<Output = T> + Send) -> T {
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                tokio::runtime::Runtime::new()
                    .expect("runtime")
                    .block_on(future)
            })
            .join()
            .expect("fixture thread")
    })
}

/// One segment to seal through [`seal_with`]: where it goes, its rows, and
/// optionally its sidecar indexes and Parquet write options.
pub struct SealSpec<'a> {
    data_dir: &'a Path,
    table: &'a str,
    schema: datafusion::arrow::datatypes::SchemaRef,
    batches: Vec<RecordBatch>,
    partition: i32,
    offset: i64,
    indexes: crate::ingestion::flush::SealIndexConfig<'a>,
    write_config: crate::iceberg_sink::SegmentWriteConfig<'a>,
    part_limits: crate::index_parts::PartLimits,
}

impl<'a> SealSpec<'a> {
    /// A segment of `table` at (`partition`, `offset`) with no indexes and the
    /// default write options.
    pub fn new(
        data_dir: &'a Path,
        table: &'a str,
        schema: datafusion::arrow::datatypes::SchemaRef,
        batches: Vec<RecordBatch>,
        partition: i32,
        offset: i64,
    ) -> Self {
        Self {
            data_dir,
            table,
            schema,
            batches,
            partition,
            offset,
            indexes: crate::ingestion::flush::SealIndexConfig::default(),
            write_config: crate::iceberg_sink::SegmentWriteConfig::default(),
            part_limits: node_limits(),
        }
    }

    /// The most of the rows an index is built over at once.
    #[must_use]
    pub const fn part_limits(mut self, part_limits: crate::index_parts::PartLimits) -> Self {
        self.part_limits = part_limits;
        self
    }

    /// The sidecar indexes to build.
    #[must_use]
    pub const fn indexes(mut self, indexes: crate::ingestion::flush::SealIndexConfig<'a>) -> Self {
        self.indexes = indexes;
        self
    }

    /// The Parquet write options (bloom, sorted and no-dictionary columns).
    #[must_use]
    pub const fn write_config(
        mut self,
        write_config: crate::iceberg_sink::SegmentWriteConfig<'a>,
    ) -> Self {
        self.write_config = write_config;
        self
    }
}

/// The save limits of a table that sets none.
///
/// # Panics
/// If a save limit environment variable is not a number.
pub fn node_limits() -> crate::index_parts::PartLimits {
    crate::index_parts::PartLimits::node_default().expect("save limits")
}

/// The Iceberg table a fixture seals into, created plain when the test has not
/// created it with settings: a seal commits to an existing table only.
///
/// # Panics
/// If the Iceberg catalog cannot be read or the table cannot be created.
pub async fn ensure_iceberg_table(
    sink: &crate::iceberg_sink::IcebergSink,
    table: &str,
    schema: &datafusion::arrow::datatypes::Schema,
) {
    let held = sink
        .list_owned_tables()
        .await
        .expect("list the owned Iceberg tables");
    if !held.iter().any(|name| name == table) {
        sink.create_iceberg_table(
            table,
            schema,
            &crate::table_settings::TableSettings::default(),
            "fixture-native-uuid",
        )
        .await
        .expect("create the fixture Iceberg table");
    }
}

/// Seal `spec` through the production
/// [`seal_segment`](crate::ingestion::flush::seal_segment).
///
/// # Panics
/// If the seal fails or the batches hold no rows.
pub async fn seal_with(
    sink: &crate::iceberg_sink::IcebergSink,
    spec: SealSpec<'_>,
) -> crate::catalog::SegmentMetadata {
    ensure_iceberg_table(sink, spec.table, &spec.schema).await;
    let watermark =
        crate::iceberg_sink::OffsetWatermark::new(spec.table, vec![(spec.partition, spec.offset)]);
    crate::ingestion::flush::seal_segment(
        sink,
        crate::ingestion::flush::SealInput {
            batches: spec.batches,
            table_name: spec.table,
            data_dir: spec.data_dir,
            schema: spec.schema,
            indexes: spec.indexes,
            segment_id: crate::ingestion::flush::streaming_segment_id(
                spec.table,
                spec.partition,
                spec.offset,
            ),
            watermark: &watermark,
            native_uuid: None,
            write_config: spec.write_config,
            deletes: &[],
            memory_pool: unbounded_pool(),
            key_columns: None,
            part_limits: spec.part_limits,
        },
    )
    .await
    .expect("seal_segment should succeed")
    .expect("non-empty batches yield a segment")
    .metadata
}

/// [`seal_with`] with no sidecar indexes and default write options.
///
/// # Panics
/// If the seal fails or the batches hold no rows.
pub async fn seal_plain(
    sink: &crate::iceberg_sink::IcebergSink,
    data_dir: &Path,
    table: &str,
    schema: datafusion::arrow::datatypes::SchemaRef,
    batches: Vec<RecordBatch>,
    partition: i32,
    offset: i64,
) -> crate::catalog::SegmentMetadata {
    seal_with(
        sink,
        SealSpec::new(data_dir, table, schema, batches, partition, offset),
    )
    .await
}

/// Seal a CSV or Parquet file as one segment through the production
/// [`seal_loaded`](crate::file_load::seal_loaded), exactly as `.load` does: one
/// Iceberg commit into `sink`, a ULID segment id, and the sidecar indexes built
/// from the file's rows. Returns the schema (derived columns included) and the
/// segment's metadata; registering it in a catalog is the caller's.
///
/// # Panics
/// If the file cannot be read or has no rows, or the seal fails.
pub async fn seal_test_segment(
    sink: &crate::iceberg_sink::IcebergSink,
    data_dir: &Path,
    table_name: &str,
    source: &Path,
    transforms: Option<&[crate::ingestion::transform::TransformConfig]>,
    indexes: crate::ingestion::flush::SealIndexConfig<'_>,
    write_config: crate::iceberg_sink::SegmentWriteConfig<'_>,
) -> (
    datafusion::arrow::datatypes::SchemaRef,
    crate::catalog::SegmentMetadata,
) {
    let (schema, batches) = crate::segment::read_source_batches(source, transforms)
        .await
        .expect("read the source file");
    ensure_iceberg_table(sink, table_name, &schema).await;
    let metadata = crate::file_load::seal_loaded(
        sink,
        crate::file_load::LoadedSegment {
            batches,
            table_name,
            data_dir,
            schema: Arc::clone(&schema),
            indexes,
            native_uuid: None,
            write_config,
            memory_pool: unbounded_pool(),
            deletes: &[],
            key_columns: None,
            part_limits: node_limits(),
        },
    )
    .await
    .expect("seal_loaded should succeed")
    .expect("the source file has rows")
    .metadata;
    (schema, metadata)
}

/// [`seal_test_segment`] into a local warehouse under `data_dir` (see
/// [`local_warehouse_sink`]), with no transforms. The segment's sidecar
/// directory is `<data_dir>/tables/<table>/<id>`.
///
/// # Panics
/// If the file cannot be read or has no rows, or the seal fails.
pub async fn seal_csv_segment(
    data_dir: &Path,
    table_name: &str,
    source: &Path,
    indexes: crate::ingestion::flush::SealIndexConfig<'_>,
    write_config: crate::iceberg_sink::SegmentWriteConfig<'_>,
) -> (
    datafusion::arrow::datatypes::SchemaRef,
    crate::catalog::SegmentMetadata,
) {
    let sink = local_warehouse_sink(data_dir).await;
    seal_test_segment(
        &sink,
        data_dir,
        table_name,
        source,
        None,
        indexes,
        write_config,
    )
    .await
}

/// The sidecar directory of a segment sealed under `data_dir`.
pub fn segment_dir(
    data_dir: &Path,
    table_name: &str,
    metadata: &crate::catalog::SegmentMetadata,
) -> std::path::PathBuf {
    data_dir.join("tables").join(table_name).join(&metadata.id)
}

/// The committed data file of a sealed segment, as a local path.
///
/// # Panics
/// If the segment records no data file.
pub fn sealed_data_file(metadata: &crate::catalog::SegmentMetadata) -> std::path::PathBuf {
    std::path::PathBuf::from(metadata.parquet_location.as_str())
}

/// A [`ParquetSegment`](crate::parquet_segment::ParquetSegment) over a sealed
/// segment: its data file is the committed Iceberg file the metadata records,
/// and its indexes load lazily from `segment_dir` through caches that never
/// evict.
pub fn sealed_parquet_segment(
    segment_dir: std::path::PathBuf,
    schema: datafusion::arrow::datatypes::SchemaRef,
    metadata: &crate::catalog::SegmentMetadata,
) -> crate::parquet_segment::ParquetSegment {
    sealed_parquet_segment_with(
        segment_dir,
        schema,
        None,
        None,
        metadata.row_count,
        metadata,
    )
}

/// [`sealed_parquet_segment`] with a star-tree configuration, an upsert validity
/// bitmap and the catalog row count the segment reports.
pub fn sealed_parquet_segment_with(
    segment_dir: std::path::PathBuf,
    schema: datafusion::arrow::datatypes::SchemaRef,
    star_tree_config: Option<crate::star_tree::StarTreeConfig>,
    valid_doc_ids: Option<roaring::RoaringBitmap>,
    catalog_row_count: usize,
    metadata: &crate::catalog::SegmentMetadata,
) -> crate::parquet_segment::ParquetSegment {
    use crate::index_cache::{
        BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
    };
    let star_tree_hash = star_tree_config
        .as_ref()
        .and_then(|config| config.config_hash(&schema).ok());
    crate::parquet_segment::ParquetSegment::with_index_cache_and_location(
        segment_dir,
        schema,
        star_tree_config,
        valid_doc_ids.map(Arc::new),
        catalog_row_count,
        Arc::new(StarTreeIndexCache::new(usize::MAX)),
        Some(Arc::new(InvertedIndexCache::new(usize::MAX))),
        Some(Arc::new(BloomFilterCache::new(usize::MAX))),
        Some(Arc::new(RangeIndexCache::new(usize::MAX))),
        metadata.parquet_location.clone(),
        metadata.size_bytes,
    )
    .with_index_catalog(
        Arc::new(crate::index_catalog::ManifestIndexCatalog::empty()),
        "",
        metadata.indexes.clone(),
        star_tree_hash.as_deref(),
    )
}

/// Something a test has run in the middle of a catalog call.
#[derive(Default)]
struct CatalogHook(std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>);

impl CatalogHook {
    fn set(&self, hook: impl FnOnce() + Send + 'static) {
        *self.0.lock().expect("catalog hook lock") = Some(Box::new(hook));
    }

    fn run(&self) {
        let hook = self.0.lock().expect("catalog hook lock").take();
        if let Some(hook) = hook {
            hook();
        }
    }
}

impl std::fmt::Debug for CatalogHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CatalogHook")
    }
}

/// An Iceberg catalog that delegates every call to `inner` except
/// `update_table`, which can be made to fail once with a chosen error kind, and
/// `load_table`, which can be made to fail from a successful update on.
///
/// Lets a seal test choose whether its commit outcome is certain (the catalog
/// refused) or uncertain (iceberg-rust's catch-all), which decides whether the
/// already-written data file must be deleted.
#[derive(Debug)]
pub struct CommitFaultCatalog {
    inner: Arc<dyn iceberg::Catalog>,
    /// Run once at the next `load_table`, and at the next `update_table`.
    on_load: CatalogHook,
    on_update: CatalogHook,
    fail_after_update: std::sync::atomic::AtomicBool,
    stall_update: std::sync::atomic::AtomicBool,
    stall_load: std::sync::atomic::AtomicBool,
    fail_update: std::sync::Mutex<Option<iceberg::ErrorKind>>,
    fail_loads_after_update: std::sync::atomic::AtomicBool,
    fail_loads: std::sync::atomic::AtomicBool,
}

impl CommitFaultCatalog {
    #[must_use]
    pub fn new(inner: Arc<dyn iceberg::Catalog>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            on_load: CatalogHook::default(),
            on_update: CatalogHook::default(),
            fail_after_update: std::sync::atomic::AtomicBool::new(false),
            stall_update: std::sync::atomic::AtomicBool::new(false),
            stall_load: std::sync::atomic::AtomicBool::new(false),
            fail_update: std::sync::Mutex::new(None),
            fail_loads_after_update: std::sync::atomic::AtomicBool::new(false),
            fail_loads: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// Fail every `load_table` once the next `update_table` has succeeded.
    pub fn fail_loads_after_next_update(&self) {
        self.fail_loads_after_update
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Let `load_table` work again.
    pub fn restore_loads(&self) {
        self.fail_loads
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    /// Run `hook` at the next `load_table`.
    pub fn on_next_load(&self, hook: impl FnOnce() + Send + 'static) {
        self.on_load.set(hook);
    }

    /// Run `hook` at the next `update_table`, before it is applied.
    pub fn on_next_update(&self, hook: impl FnOnce() + Send + 'static) {
        self.on_update.set(hook);
    }

    /// Never answer the next `load_table`.
    pub fn stall_next_load(&self) {
        self.stall_load
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Never answer the next `update_table`, as a catalog that stops responding
    /// does. Nothing is applied.
    pub fn stall_next_update(&self) {
        self.stall_update
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Apply the next `update_table` and then report that its outcome is
    /// unknown.
    pub fn lose_next_update_response(&self) {
        self.fail_after_update
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Fail the next `update_table` with `kind`.
    pub fn fail_next_update(&self, kind: iceberg::ErrorKind) {
        *self.fail_update.lock().expect("commit fault lock") = Some(kind);
    }
}

#[async_trait::async_trait]
impl iceberg::Catalog for CommitFaultCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&iceberg::NamespaceIdent>,
    ) -> iceberg::Result<Vec<iceberg::NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }
    async fn create_namespace(
        &self,
        namespace: &iceberg::NamespaceIdent,
        properties: std::collections::HashMap<String, String>,
    ) -> iceberg::Result<iceberg::Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }
    async fn get_namespace(
        &self,
        namespace: &iceberg::NamespaceIdent,
    ) -> iceberg::Result<iceberg::Namespace> {
        self.inner.get_namespace(namespace).await
    }
    async fn namespace_exists(&self, namespace: &iceberg::NamespaceIdent) -> iceberg::Result<bool> {
        self.inner.namespace_exists(namespace).await
    }
    async fn update_namespace(
        &self,
        namespace: &iceberg::NamespaceIdent,
        properties: std::collections::HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.inner.update_namespace(namespace, properties).await
    }
    async fn drop_namespace(&self, namespace: &iceberg::NamespaceIdent) -> iceberg::Result<()> {
        self.inner.drop_namespace(namespace).await
    }
    async fn list_tables(
        &self,
        namespace: &iceberg::NamespaceIdent,
    ) -> iceberg::Result<Vec<iceberg::TableIdent>> {
        self.inner.list_tables(namespace).await
    }
    async fn create_table(
        &self,
        namespace: &iceberg::NamespaceIdent,
        creation: iceberg::TableCreation,
    ) -> iceberg::Result<iceberg::table::Table> {
        self.inner.create_table(namespace, creation).await
    }
    async fn load_table(
        &self,
        table: &iceberg::TableIdent,
    ) -> iceberg::Result<iceberg::table::Table> {
        self.on_load.run();
        if self
            .stall_load
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            std::future::pending::<()>().await;
        }
        if self.fail_loads.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(iceberg::Error::new(
                iceberg::ErrorKind::Unexpected,
                "table load refused after the commit, for test",
            ));
        }
        self.inner.load_table(table).await
    }
    async fn drop_table(&self, table: &iceberg::TableIdent) -> iceberg::Result<()> {
        self.inner.drop_table(table).await
    }
    async fn purge_table(&self, table: &iceberg::TableIdent) -> iceberg::Result<()> {
        self.inner.purge_table(table).await
    }
    async fn table_exists(&self, table: &iceberg::TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(table).await
    }
    async fn rename_table(
        &self,
        src: &iceberg::TableIdent,
        dest: &iceberg::TableIdent,
    ) -> iceberg::Result<()> {
        self.inner.rename_table(src, dest).await
    }
    async fn register_table(
        &self,
        table: &iceberg::TableIdent,
        metadata_location: String,
    ) -> iceberg::Result<iceberg::table::Table> {
        self.inner.register_table(table, metadata_location).await
    }
    async fn unregister_table(
        &self,
        table: &iceberg::TableIdent,
    ) -> iceberg::Result<iceberg::table::Table> {
        self.inner.unregister_table(table).await
    }
    async fn update_table(
        &self,
        commit: iceberg::TableCommit,
    ) -> iceberg::Result<iceberg::UpdateTableResult> {
        if self
            .stall_update
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            std::future::pending::<()>().await;
        }
        self.on_update.run();
        if let Some(kind) = self.fail_update.lock().expect("commit fault lock").take() {
            return Err(iceberg::Error::new(
                kind,
                "commit refused for a seal orphan-cleanup test",
            ));
        }
        let updated = self.inner.update_table(commit).await?;
        if self
            .fail_after_update
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(iceberg::Error::new(
                iceberg::ErrorKind::Unexpected,
                "the response of the commit was lost, for test",
            ));
        }
        if self
            .fail_loads_after_update
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            self.fail_loads
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
        Ok(updated)
    }
}

/// Local storage whose next position delete file fails after it was created, as
/// a store that breaks part-way through a write does.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct DeleteWriteFault {
    /// Position delete writers opened while armed; the second one fails, so one
    /// delete file of the commit is written and one is not.
    #[serde(skip)]
    opened: Arc<std::sync::atomic::AtomicUsize>,
    #[serde(skip)]
    armed: Arc<std::sync::atomic::AtomicBool>,
}

impl DeleteWriteFault {
    /// Fail the second position delete file opened from now on.
    pub fn arm(&self) {
        self.opened.store(0, std::sync::atomic::Ordering::SeqCst);
        self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

#[async_trait::async_trait]
#[typetag::serde]
impl iceberg::io::Storage for DeleteWriteFault {
    async fn exists(&self, path: &str) -> iceberg::Result<bool> {
        iceberg::io::LocalFsStorage.exists(path).await
    }

    async fn metadata(&self, path: &str) -> iceberg::Result<iceberg::io::FileMetadata> {
        iceberg::io::LocalFsStorage.metadata(path).await
    }

    async fn read(&self, path: &str) -> iceberg::Result<bytes::Bytes> {
        iceberg::io::LocalFsStorage.read(path).await
    }

    async fn reader(&self, path: &str) -> iceberg::Result<Box<dyn iceberg::io::FileRead>> {
        iceberg::io::LocalFsStorage.reader(path).await
    }

    async fn write(&self, path: &str, bs: bytes::Bytes) -> iceberg::Result<()> {
        iceberg::io::LocalFsStorage.write(path, bs).await
    }

    async fn writer(&self, path: &str) -> iceberg::Result<Box<dyn iceberg::io::FileWrite>> {
        use std::sync::atomic::Ordering::SeqCst;
        let writer = iceberg::io::LocalFsStorage.writer(path).await?;
        if path.ends_with("-deletes.parquet")
            && self.armed.load(SeqCst)
            && self.opened.fetch_add(1, SeqCst) == 1
        {
            self.armed.store(false, SeqCst);
            return Err(iceberg::Error::new(
                iceberg::ErrorKind::Unexpected,
                "injected delete file failure",
            ));
        }
        Ok(writer)
    }

    async fn delete(&self, path: &str) -> iceberg::Result<()> {
        iceberg::io::LocalFsStorage.delete(path).await
    }

    async fn delete_prefix(&self, path: &str) -> iceberg::Result<()> {
        iceberg::io::LocalFsStorage.delete_prefix(path).await
    }

    async fn delete_stream(
        &self,
        paths: futures::stream::BoxStream<'static, String>,
    ) -> iceberg::Result<()> {
        iceberg::io::LocalFsStorage.delete_stream(paths).await
    }

    fn new_input(&self, path: &str) -> iceberg::Result<iceberg::io::InputFile> {
        Ok(iceberg::io::InputFile::new(
            Arc::new(self.clone()),
            path.to_owned(),
        ))
    }

    fn new_output(&self, path: &str) -> iceberg::Result<iceberg::io::OutputFile> {
        Ok(iceberg::io::OutputFile::new(
            Arc::new(self.clone()),
            path.to_owned(),
        ))
    }
}

#[typetag::serde]
impl iceberg::io::StorageFactory for DeleteWriteFault {
    fn build(
        &self,
        _config: &iceberg::io::StorageConfig,
    ) -> iceberg::Result<Arc<dyn iceberg::io::Storage>> {
        Ok(Arc::new(self.clone()))
    }
}
