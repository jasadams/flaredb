// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
// SPDX-License-Identifier: Apache-2.0

//! Worker-local Iceberg adapter over the same decoded Parquet file source as native scans.
//! Iceberg continues to own snapshots, field IDs, schema evolution and deletes.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileScanConfigBuilder, FileSource, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::object_store::{ObjectStoreRegistry as _, ObjectStoreUrl};
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::{ParquetReadContext, ParquetReadHooks, RawParquetScan};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, ObjectStoreExt as _, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use parquet::arrow::async_reader::AsyncFileReader;
use sha2::{Digest, Sha256};

use crate::column_cache::DecodedColumnCache;
use crate::parquet_metadata_cache::{ParquetMetadataCache, PreloadedMetadataReaderFactory};
use crate::query_exec::ScanExecutionContext;

#[derive(Debug)]
pub struct WorkerIcebergReadHooks {
    execution: ScanExecutionContext,
    metadata: Arc<ParquetMetadataCache>,
    decoded: Arc<DecodedColumnCache>,
    routing: Arc<super::metadata_hooks::StorageRoutingEnvironment>,
}

impl WorkerIcebergReadHooks {
    #[must_use]
    pub fn new(
        execution: ScanExecutionContext,
        metadata: Arc<ParquetMetadataCache>,
        decoded: Arc<DecodedColumnCache>,
    ) -> Self {
        Self {
            execution,
            metadata,
            decoded,
            routing: Arc::new(super::metadata_hooks::StorageRoutingEnvironment::capture()),
        }
    }

    /// Bind caches to each invoking query's current configuration and runtime.
    #[must_use]
    pub fn extension(
        metadata: Arc<ParquetMetadataCache>,
        decoded: Arc<DecodedColumnCache>,
    ) -> Arc<iceberg_datafusion::IcebergParquetReadHooksFactory> {
        let routing = Arc::new(super::metadata_hooks::StorageRoutingEnvironment::capture());
        Arc::new(iceberg_datafusion::IcebergParquetReadHooksFactory(
            Arc::new(move |context| {
                let mut hooks = Self::new(
                    ScanExecutionContext {
                        config: context.session_config().clone(),
                        runtime: context.runtime_env(),
                    },
                    Arc::clone(&metadata),
                    Arc::clone(&decoded),
                );
                hooks.routing = Arc::clone(&routing);
                Arc::new(hooks)
            }),
        ))
    }

    async fn raw_stream(
        &self,
        scan: RawParquetScan,
    ) -> iceberg::Result<iceberg::scan::ArrowRecordBatchStream> {
        let (lease, physical_path) = acquire_scan_lease(
            scan.task.data_file_path(),
            &scan.file_io,
            &self.routing,
            self.execution
                .config
                .get_extension::<crate::read_lifetime::ReadLifetime>(),
        )
        .await?;
        let authority =
            super::metadata_hooks::file_io_authority(&scan.file_io, scan.task.data_file_path())?;
        // Iceberg data files are immutable. Bind the physical schema and data
        // sequence as well as the authority and path; logical snapshot IDs and
        // output names must not partition otherwise identical raw columns.
        let identity = format!(
            "{authority}|{}|{}|{:?}|{}",
            scan.task.data_file_path(),
            scan.task.file_size_in_bytes(),
            scan.task.data_sequence_number(),
            crate::cached_parquet_source::schema_fingerprint(scan.resolved_schema.as_ref())
        );
        let identity = format!(
            "{identity}|{:?}",
            lease.as_ref().and_then(|lease| lease.generation())
        );
        let digest = format!("{:x}", Sha256::digest(identity.as_bytes()));
        let url = url::Url::parse(&format!("iceberg-cache://{digest}/")).map_err(iceberg_error)?;
        let location = Path::from("data.parquet");
        let store: Arc<dyn ObjectStore> = Arc::new(IcebergFileStore {
            file_io: scan.file_io.clone(),
            file_path: physical_path,
            meta: ObjectMeta {
                location: location.clone(),
                size: scan.task.file_size_in_bytes(),
                last_modified: chrono::DateTime::UNIX_EPOCH,
                e_tag: Some(digest),
                version: None,
            },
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
            .with_lifetime(
                self.execution
                    .config
                    .get_extension::<crate::read_lifetime::ReadLifetime>(),
            ),
        );
        let projection = (0..scan.resolved_schema.fields().len())
            .filter(|index| scan.projection.leaf_included(*index))
            .collect();
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::parse(url.as_str()).map_err(iceberg_error)?,
            source,
        )
        .with_file(PartitionedFile {
            object_meta: store.head(&location).await.map_err(iceberg_error)?,
            ..PartitionedFile::new(location.to_string(), scan.task.file_size_in_bytes())
        })
        .with_projection_indices(Some(projection))
        .map_err(iceberg_error)?
        .build();

        let plan = crate::file_lifetime::LeaseExec::wrap(
            DataSourceExec::from_data_source(config),
            lease.into_iter().collect(),
        );
        let context = crate::query_exec::local_scan_context(Some(&execution), Some(&self.decoded))
            .map_err(iceberg_error)?;
        let stream = datafusion::physical_plan::execute_stream(plan, context.task_ctx())
            .map_err(iceberg_error)?;
        Ok(Box::pin(stream.map_err(iceberg_error)))
    }
}

impl ParquetReadHooks for WorkerIcebergReadHooks {
    fn admit_tasks<'a>(
        &'a self,
        tasks: &'a [iceberg::scan::FileScanTask],
        file_io: &'a iceberg::io::FileIO,
    ) -> BoxFuture<'a, iceberg::Result<Vec<Arc<dyn iceberg::arrow::ScanLease>>>> {
        let mut paths = std::collections::BTreeSet::new();
        for task in tasks {
            paths.insert(task.data_file_path().to_owned());
            paths.extend(task.deletes().iter().map(|delete| delete.file_path.clone()));
        }
        Box::pin(async move {
            let paths = paths
                .into_iter()
                .filter(|path| super::metadata_hooks::is_s3_location(path))
                .map(|path| {
                    super::metadata_hooks::file_io_retirement_key_with_routing(
                        file_io,
                        &path,
                        &self.routing,
                    )
                })
                .collect::<iceberg::Result<Vec<_>>>()?;
            let lifetime = self
                .execution
                .config
                .get_extension::<crate::read_lifetime::ReadLifetime>();
            tokio::task::spawn_blocking(move || {
                paths
                    .into_iter()
                    .map(|path| {
                        lifetime
                            .as_ref()
                            .map_or_else(
                                || crate::file_lifetime::acquire_remote(&path),
                                |token| crate::file_lifetime::acquire_remote_managed(&path, token),
                            )
                            .map(|lease| lease as Arc<dyn iceberg::arrow::ScanLease>)
                    })
                    .collect::<anyhow::Result<Vec<_>>>()
            })
            .await
            .map_err(iceberg_error)?
            .map_err(iceberg_error)
        })
    }

    fn wrap_reader(
        &self,
        context: ParquetReadContext,
        reader: Box<dyn AsyncFileReader>,
    ) -> iceberg::Result<Box<dyn AsyncFileReader>> {
        let reader = super::metadata_hooks::wrap_reader_with_lifetime(
            Arc::clone(&self.metadata),
            context,
            reader,
            &self.routing,
            self.execution
                .config
                .get_extension::<crate::read_lifetime::ReadLifetime>(),
        )?;
        if let Some(lifetime) = self
            .execution
            .config
            .get_extension::<crate::read_lifetime::ReadLifetime>()
        {
            lifetime.check().map_err(iceberg_error)?;
            Ok(Box::new(
                crate::deadline_storage::DeadlineParquetReader::new(reader, lifetime),
            ))
        } else {
            Ok(reader)
        }
    }

    fn read_raw(
        &self,
        scan: RawParquetScan,
    ) -> BoxFuture<'static, iceberg::Result<Option<iceberg::scan::ArrowRecordBatchStream>>> {
        let mut hooks = Self::new(
            self.execution.clone(),
            Arc::clone(&self.metadata),
            Arc::clone(&self.decoded),
        );
        hooks.routing = Arc::clone(&self.routing);
        Box::pin(async move {
            if !scan.cache_eligible || hooks.decoded.budget_bytes() == 0 {
                return Ok(None);
            }
            hooks.raw_stream(scan).await.map(Some)
        })
    }
}

async fn acquire_scan_lease(
    path: &str,
    file_io: &iceberg::io::FileIO,
    routing: &super::metadata_hooks::StorageRoutingEnvironment,
    lifetime: Option<Arc<crate::read_lifetime::ReadLifetime>>,
) -> iceberg::Result<(Option<Arc<crate::file_lifetime::FileLease>>, String)> {
    let original = path.to_owned();
    let key = super::metadata_hooks::file_io_retirement_key_with_routing(file_io, path, routing)?;
    let (lease, physical_path) = tokio::task::spawn_blocking(move || {
        if original.starts_with('/') || original.starts_with("file:") {
            let path = if original.starts_with("file:") {
                url::Url::parse(&original)?
                    .to_file_path()
                    .map_err(|()| anyhow::anyhow!("invalid local Iceberg path"))?
            } else {
                std::path::PathBuf::from(&original)
            };
            let lease = match crate::file_lifetime::acquire_local(&path) {
                Ok(lease) => lease,
                Err(error)
                    if error.downcast_ref::<std::io::Error>().is_some_and(|error| {
                        matches!(
                            error.kind(),
                            std::io::ErrorKind::PermissionDenied
                                | std::io::ErrorKind::ReadOnlyFilesystem
                        )
                    }) =>
                {
                    // Attached immutable Iceberg warehouses need no write access.
                    // Native local retention never removes these warehouse files;
                    // external catalog GC remains governed by its snapshot contract.
                    return Ok((None, original));
                }
                Err(error) => return Err(error),
            };
            let physical = lease
                .path()
                .ok_or_else(|| anyhow::anyhow!("missing local lease path"))?
                .to_string_lossy()
                .into_owned();
            Ok::<_, anyhow::Error>((Some(lease), physical))
        } else {
            let lease = if let Some(token) = lifetime {
                crate::file_lifetime::acquire_remote_managed(&key, &token)?
            } else {
                crate::file_lifetime::acquire_remote(&key)?
            };
            Ok((Some(lease), original))
        }
    })
    .await
    .map_err(iceberg_error)?
    .map_err(iceberg_error)?;
    Ok((lease, physical_path))
}

fn iceberg_error(error: impl Into<anyhow::Error>) -> iceberg::Error {
    iceberg::Error::new(iceberg::ErrorKind::Unexpected, "worker Parquet scan failed")
        .with_source(error)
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
