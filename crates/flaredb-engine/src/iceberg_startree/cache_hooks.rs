// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
// SPDX-License-Identifier: Apache-2.0

//! Worker-local Iceberg adapter over the same decoded Parquet file source as native scans.
//! Iceberg continues to own snapshots, field IDs, schema evolution and deletes.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileScanConfigBuilder, FileSource, ParquetSource};
use datafusion::datasource::physical_plan::{ParquetFileMetrics, ParquetFileReaderFactory};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::TaskContext;
use datafusion::execution::object_store::{ObjectStoreRegistry as _, ObjectStoreUrl};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt as _, StreamExt, TryStreamExt};
use iceberg::arrow::{ParquetReadContext, ParquetReadHooks, RawParquetScan};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::file::metadata::ParquetMetaData;
use sha2::{Digest, Sha256};

use crate::cached_parquet_source::{DecodePool, PartitionDecode};
use crate::column_cache::DecodedColumnCache;
use crate::parquet_object_reader::ObjectStoreParquetReader;
use crate::query_exec::ScanExecutionContext;

/// A function that builds the storage hooks from one task's resources.
pub type BuildParquetReadHooks =
    Box<dyn Fn(&TaskContext) -> Arc<dyn ParquetReadHooks> + Send + Sync>;

/// Builds the storage hooks for one task, from that task's resources. Installed
/// as a `SessionConfig` extension and read by the Iceberg scan.
pub struct IcebergParquetReadHooksFactory(pub BuildParquetReadHooks);

impl fmt::Debug for IcebergParquetReadHooksFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("IcebergParquetReadHooksFactory")
    }
}

#[derive(Debug)]
pub struct WorkerIcebergReadHooks {
    execution: ScanExecutionContext,
    decoded: Arc<DecodedColumnCache>,
    /// The scan stream's decode reservation, shared by every reader it opens
    /// (data files, delete files, the raw cached read), so none of them frees
    /// and re-requests the room between files.
    decode: Arc<DecodePool>,
    partition: Arc<PartitionDecode>,
}

impl WorkerIcebergReadHooks {
    #[must_use]
    pub fn new(execution: ScanExecutionContext, decoded: Arc<DecodedColumnCache>) -> Self {
        let decode = DecodePool::new(Arc::clone(&execution.runtime.memory_pool));
        let partition = decode.partition(0);
        Self {
            execution,
            decoded,
            decode,
            partition,
        }
    }

    /// Bind caches to each invoking query's current configuration and runtime.
    #[must_use]
    pub fn extension(decoded: Arc<DecodedColumnCache>) -> Arc<IcebergParquetReadHooksFactory> {
        Arc::new(IcebergParquetReadHooksFactory(Box::new(move |context| {
            Arc::new(Self::new(
                ScanExecutionContext {
                    config: context.session_config().clone(),
                    runtime: context.runtime_env(),
                },
                Arc::clone(&decoded),
            ))
        })))
    }

    fn raw_stream(
        &self,
        scan: &RawParquetScan,
    ) -> iceberg::Result<iceberg::scan::ArrowRecordBatchStream> {
        let physical_path = scan.task.data_file_path().to_owned();
        // Iceberg data files are immutable and uniquely named: the path and the
        // manifest size identify the decoded columns, with no reader generation.
        let identity = format!(
            "{}|{}",
            scan.task.data_file_path(),
            scan.task.file_size_in_bytes(),
        );
        let digest = format!("{:x}", Sha256::digest(identity.as_bytes()));
        let url = url::Url::parse(&format!("iceberg-cache://{digest}/")).map_err(iceberg_error)?;
        let location = Path::from("data.parquet");
        let meta = ObjectMeta {
            location: location.clone(),
            size: scan.task.file_size_in_bytes(),
            last_modified: chrono::DateTime::UNIX_EPOCH,
            e_tag: Some(digest),
            version: None,
        };
        let store: Arc<dyn ObjectStore> = Arc::new(IcebergFileStore {
            file_io: scan.file_io.clone(),
            file_path: physical_path,
            meta: meta.clone(),
            bytes_read: Arc::clone(&scan.bytes_read),
        });
        // A scan-local registry shares the worker's memory, spill and cache
        // resources without growing its long-lived store registry per file.
        let registry =
            Arc::new(datafusion::execution::object_store::DefaultObjectStoreRegistry::default());
        registry.register_store(&url, Arc::clone(&store));
        let runtime = datafusion::execution::runtime_env::RuntimeEnvBuilder::from_runtime_env(
            self.execution.runtime.as_ref(),
        )
        .with_object_store_registry(registry)
        .build_arc()
        .map_err(iceberg_error)?;
        let execution = ScanExecutionContext {
            config: self.execution.config.clone(),
            runtime,
        };
        let source = ParquetSource::new(Arc::clone(&scan.resolved_schema))
            .with_parquet_file_reader_factory(Arc::new(PreloadedMetadataReaderFactory::new(
                Arc::clone(&scan.metadata),
                Arc::clone(&store),
            )))
            .with_batch_size(
                scan.batch_size
                    .unwrap_or_else(|| self.execution.config.batch_size()),
            );
        let source: Arc<dyn FileSource> = source;
        let source: Arc<dyn FileSource> = Arc::new(
            crate::cached_parquet_source::CachedParquetSource::new(
                source,
                Arc::clone(&self.decoded),
                url.as_str().to_owned(),
            )
            .with_decode_pool(Arc::clone(&self.decode)),
        );
        let projection = (0..scan.resolved_schema.fields().len())
            .filter(|index| scan.projection.leaf_included(*index))
            .collect();
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::parse(url.as_str()).map_err(iceberg_error)?,
            source,
        )
        .with_file(PartitionedFile {
            object_meta: meta,
            ..PartitionedFile::new(location.to_string(), scan.task.file_size_in_bytes())
        })
        .with_projection_indices(Some(projection))
        .map_err(iceberg_error)?
        .build();

        let plan = DataSourceExec::from_data_source(config);
        let context = crate::query_exec::local_scan_context(&execution, Some(&self.decoded));
        let stream = datafusion::physical_plan::execute_stream(plan, context.task_ctx())
            .map_err(iceberg_error)?;
        Ok(Box::pin(stream.map_err(iceberg_error)))
    }
}

impl ParquetReadHooks for WorkerIcebergReadHooks {
    fn wrap_reader(
        &self,
        context: ParquetReadContext,
        reader: Box<dyn AsyncFileReader>,
    ) -> iceberg::Result<Box<dyn AsyncFileReader>> {
        // Metadata caching sits inside; the decoder's fetches are reserved from
        // the query runtime's pool outside it.
        // Row groups are mapped per file: the pipeline opens several at once.
        let location = context.path.clone();
        let footers = self
            .execution
            .runtime
            .cache_manager
            .get_file_metadata_cache();
        let reader = super::metadata_hooks::wrap_reader(footers, &context, reader)?;
        Ok(crate::cached_parquet_source::pooled_reader(
            reader,
            Arc::clone(&self.partition),
            location,
        ))
    }

    fn read_raw(
        &self,
        scan: RawParquetScan,
    ) -> BoxFuture<'static, iceberg::Result<Option<iceberg::scan::ArrowRecordBatchStream>>> {
        let hooks = Self {
            execution: self.execution.clone(),
            decoded: Arc::clone(&self.decoded),
            decode: Arc::clone(&self.decode),
            partition: Arc::clone(&self.partition),
        };
        Box::pin(async move {
            if !scan.cache_eligible || hooks.decoded.budget_bytes() == 0 {
                return Ok(None);
            }
            hooks.raw_stream(&scan).map(Some)
        })
    }
}

fn iceberg_error(error: impl Into<anyhow::Error>) -> iceberg::Error {
    iceberg::Error::new(iceberg::ErrorKind::Unexpected, "worker Parquet scan failed")
        .with_source(error)
}

// ─── PreloadedMetadataReaderFactory ──────────────────────────────────────

/// A [`ParquetFileReaderFactory`] that serves an already-loaded
/// [`ParquetMetaData`] for the file it scans, so `DataFusion` does NOT re-read
/// the Parquet footer from object storage.
///
/// The Iceberg reader has read the footer (through the footer cache) before it
/// asks for a raw read, so it is handed on here and not looked up again. Byte reads
/// (column chunks) still go to the store and are counted in `bytes_scanned`.
#[derive(Debug)]
struct PreloadedMetadataReaderFactory {
    metadata: Arc<ParquetMetaData>,
    store: Arc<dyn ObjectStore>,
}

impl PreloadedMetadataReaderFactory {
    fn new(metadata: Arc<ParquetMetaData>, store: Arc<dyn ObjectStore>) -> Self {
        Self { metadata, store }
    }
}

impl ParquetFileReaderFactory for PreloadedMetadataReaderFactory {
    fn create_reader(
        &self,
        partition_index: usize,
        partitioned_file: PartitionedFile,
        _metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> datafusion::common::Result<Box<dyn AsyncFileReader + Send>> {
        let file_metrics = ParquetFileMetrics::new(
            partition_index,
            partitioned_file.object_meta.location.as_ref(),
            metrics,
        );
        let inner = ObjectStoreParquetReader::new(
            Arc::clone(&self.store),
            partitioned_file.object_meta.location,
        );
        Ok(Box::new(PreloadedMetadataReader {
            file_metrics,
            inner,
            metadata: Arc::clone(&self.metadata),
        }))
    }
}

/// [`AsyncFileReader`] that returns preloaded [`ParquetMetaData`] from
/// `get_metadata` (no footer fetch) and delegates byte reads to the store.
struct PreloadedMetadataReader {
    file_metrics: ParquetFileMetrics,
    inner: ObjectStoreParquetReader,
    metadata: Arc<ParquetMetaData>,
}

impl fmt::Debug for PreloadedMetadataReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreloadedMetadataReader")
            .finish_non_exhaustive()
    }
}

impl AsyncFileReader for PreloadedMetadataReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        #[allow(clippy::cast_possible_truncation)]
        self.file_metrics
            .bytes_scanned
            .add((range.end - range.start) as usize);
        self.inner.get_bytes(range)
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>>
    where
        Self: Send,
    {
        #[allow(clippy::cast_possible_truncation)]
        let total: usize = ranges.iter().map(|r| (r.end - r.start) as usize).sum();
        self.file_metrics.bytes_scanned.add(total);
        self.inner.get_byte_ranges(ranges)
    }

    fn get_metadata<'a>(
        &'a mut self,
        _options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        let metadata = Arc::clone(&self.metadata);
        async move { Ok(metadata) }.boxed()
    }
}

/// Read-only file-scoped bridge preserving the configured Iceberg `FileIO`.
struct IcebergFileStore {
    file_io: iceberg::io::FileIO,
    file_path: String,
    meta: ObjectMeta,
    bytes_read: Arc<std::sync::atomic::AtomicU64>,
}
impl fmt::Debug for IcebergFileStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergFileStore")
            .field("size", &self.meta.size)
            .finish_non_exhaustive()
    }
}
impl fmt::Display for IcebergFileStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "IcebergFileStore")
    }
}
fn unsupported() -> object_store::Error {
    object_store::Error::NotSupported {
        source: std::io::Error::other("read-only Iceberg file bridge").into(),
    }
}
#[async_trait::async_trait]
impl ObjectStore for IcebergFileStore {
    async fn put_opts(
        &self,
        _: &Path,
        _: PutPayload,
        _: PutOptions,
    ) -> object_store::Result<PutResult> {
        Err(unsupported())
    }
    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Err(unsupported())
    }
    async fn get_opts(&self, _: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        let range = options
            .range
            .map_or(Ok(0..self.meta.size), |range| {
                range.as_range(self.meta.size)
            })
            .map_err(|source| object_store::Error::Generic {
                store: "IcebergFileStore",
                source: Box::new(source),
            })?;
        let payload = if options.head {
            Box::pin(futures::stream::empty())
                as BoxStream<'static, object_store::Result<bytes::Bytes>>
        } else {
            let reader = self
                .file_io
                .new_input(&self.file_path)
                .map_err(store_error)?
                .reader()
                .await
                .map_err(store_error)?;
            let bytes = reader.read(range.clone()).await.map_err(store_error)?;
            self.bytes_read
                .fetch_add(bytes.len() as u64, Ordering::Relaxed);
            Box::pin(futures::stream::once(async { Ok(bytes) }))
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(payload),
            meta: self.meta.clone(),
            range,
            attributes: object_store::Attributes::default(),
            extensions: object_store::Extensions::default(),
        })
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        Box::pin(paths.map(|_| Err(unsupported())))
    }
    fn list(&self, _: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        Box::pin(futures::stream::once(async { Err(unsupported()) }))
    }
    async fn list_with_delimiter(&self, _: Option<&Path>) -> object_store::Result<ListResult> {
        Err(unsupported())
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        Err(unsupported())
    }
}
fn store_error(error: iceberg::Error) -> object_store::Error {
    object_store::Error::Generic {
        store: "IcebergFileStore",
        source: Box::new(error),
    }
}
