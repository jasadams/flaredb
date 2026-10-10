// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use object_store::{ObjectStore, ObjectStoreExt as _};
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::errors::ParquetError;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};

/// Storage-owned Parquet byte-range access used by data, metadata, and blooms.
/// Callers loading metadata must supply the live file size; readers constructed
/// with cached metadata need no HEAD or footer reads.
/// Metadata policy remains owned by the caller; reads never consult the catalog
/// for object sizes or hide storage errors.
#[derive(Debug)]
pub struct ObjectStoreParquetReader {
    store: Arc<dyn ObjectStore>,
    path: object_store::path::Path,
    file_size: u64,
    metadata_size_hint: Option<usize>,
    memory: Option<Arc<crate::cache_memory_pool::SharedCacheMemoryPool>>,
}

impl ObjectStoreParquetReader {
    pub(crate) fn new(store: Arc<dyn ObjectStore>, path: object_store::path::Path) -> Self {
        Self {
            store,
            path,
            file_size: 0,
            metadata_size_hint: None,
            memory: None,
        }
    }

    pub(crate) fn with_memory(
        mut self,
        memory: Option<Arc<crate::cache_memory_pool::SharedCacheMemoryPool>>,
    ) -> Self {
        self.memory = memory;
        self
    }

    pub(crate) const fn with_file_size(mut self, file_size: u64) -> Self {
        self.file_size = file_size;
        self
    }

    pub(crate) const fn with_footer_size_hint(mut self, hint: usize) -> Self {
        self.metadata_size_hint = Some(hint);
        self
    }
}

impl AsyncFileReader for ObjectStoreParquetReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        async move {
            let Some(pool) = &self.memory else {
                return self
                    .store
                    .get_range(&self.path, range)
                    .await
                    .map_err(ParquetError::from);
            };
            let length = range
                .end
                .checked_sub(range.start)
                .ok_or_else(|| ParquetError::General("reversed Parquet byte range".into()))?;
            if self.file_size != 0 && range.end > self.file_size {
                return Err(ParquetError::General(
                    "Parquet byte range exceeds physical file extent".into(),
                ));
            }
            let mut allocation = crate::index_memory::IndexAllocation::new(Some(Arc::clone(pool)))
                .map_err(|error| ParquetError::External(error.into()))?;
            let owner_bytes = usize::try_from(length)?
                .checked_add(std::mem::size_of::<crate::parquet_memory::AdmittedBytes>())
                .and_then(|bytes| bytes.checked_add(self.path.as_ref().len()))
                .and_then(|bytes| bytes.checked_add(std::mem::size_of::<usize>()))
                .ok_or_else(|| {
                    ParquetError::General("Parquet range ownership size overflow".into())
                })?;
            allocation
                .charge(owner_bytes)
                .map_err(|error| ParquetError::External(error.into()))?;
            // A streamed response's chunks coexist with its final contiguous
            // buffer. The sum of chunk bytes is bounded by the requested extent.
            let collection = allocation
                .temporary(usize::try_from(length)?)
                .map_err(|error| ParquetError::External(error.into()))?;
            let store = Arc::clone(&self.store);
            let path = self.path.clone();
            // Local store reads may spawn blocking IO internally. The owned
            // job retains grants even if the caller cancels its join future.
            tokio::spawn(async move {
                let _collection = collection;
                let bytes = store
                    .get_range(&path, range)
                    .await
                    .map_err(ParquetError::from)?;
                if u64::try_from(bytes.len())? != length {
                    return Err(ParquetError::General(
                        "Parquet byte range was truncated".into(),
                    ));
                }
                Ok(crate::parquet_memory::AdmittedBytes::new(bytes, allocation).into_bytes())
            })
            .await
            .map_err(|error| ParquetError::External(Box::new(error)))?
        }
        .boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
        async move {
            let Some(pool) = &self.memory else {
                return self
                    .store
                    .get_ranges(&self.path, &ranges)
                    .await
                    .map_err(ParquetError::from);
            };
            let mut allocation = crate::index_memory::IndexAllocation::new(Some(Arc::clone(pool)))
                .map_err(|error| ParquetError::External(error.into()))?;
            let width = std::mem::size_of::<Bytes>()
                + std::mem::size_of::<AdmittedRangeBytes>()
                + std::mem::size_of::<usize>();
            let owner_bytes = ranges
                .len()
                .checked_mul(width)
                .and_then(|bytes| {
                    bytes.checked_add(
                        std::mem::size_of::<crate::index_memory::IndexAllocation>()
                            + 2 * std::mem::size_of::<usize>(),
                    )
                })
                .ok_or_else(|| {
                    ParquetError::General("Parquet range batch ownership overflow".into())
                })?;
            allocation
                .charge(owner_bytes)
                .map_err(|error| ParquetError::External(error.into()))?;
            let allocation = Arc::new(allocation);
            // Exact ranges avoid the object-store coalescer allocating an
            // unplanned gap span. The output preserves requested range order.
            let mut bytes = Vec::with_capacity(ranges.len());
            for range in ranges {
                let value = self.get_bytes(range).await?;
                bytes.push(Bytes::from_owner(AdmittedRangeBytes {
                    bytes: value,
                    _allocation: Arc::clone(&allocation),
                }));
            }
            Ok(bytes)
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        async move {
            if let Some(pool) = self.memory.clone() {
                let options = options.cloned().unwrap_or_default();
                let file_size = self.file_size;
                return crate::parquet_memory::load_admitted_metadata(
                    self, file_size, pool, &options,
                )
                .await
                .map_err(|error| ParquetError::External(error.into()));
            }
            let mut reader = ParquetMetaDataReader::new()
                .with_metadata_options(options.map(|options| options.metadata_options().clone()))
                .with_prefetch_hint(self.metadata_size_hint);
            reader = reader.with_decryption_properties(
                options
                    .and_then(ArrowReaderOptions::file_decryption_properties)
                    .cloned(),
            );
            if let Some(options) = options {
                reader = reader
                    .with_column_index_policy(options.column_index_policy())
                    .with_offset_index_policy(options.offset_index_policy());
            }
            let file_size = self.file_size;
            Ok(Arc::new(reader.load_and_finish(self, file_size).await?))
        }
        .boxed()
    }
}

/// Byte-range reader for a pinned Iceberg data object. Startup PK migration
/// streams projected Arrow batches instead of retaining an entire Parquet file.
pub struct IcebergParquetReader {
    reader: Box<dyn iceberg::io::FileRead>,
    file_size: u64,
}

impl std::fmt::Debug for IcebergParquetReader {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IcebergParquetReader")
            .field("file_size", &self.file_size)
            .finish_non_exhaustive()
    }
}

impl IcebergParquetReader {
    pub(crate) async fn open(table: &iceberg::table::Table, url: &str) -> anyhow::Result<Self> {
        let input = table.file_io().new_input(url)?;
        let file_size = input.metadata().await?.size;
        Ok(Self {
            reader: input.reader().await?,
            file_size,
        })
    }
}

impl AsyncFileReader for IcebergParquetReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        async move {
            self.reader
                .read(range)
                .await
                .map_err(|error| ParquetError::External(Box::new(error)))
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        async move {
            let reader = ParquetMetaDataReader::new()
                .with_metadata_options(options.map(|options| options.metadata_options().clone()));
            let file_size = self.file_size;
            Ok(Arc::new(reader.load_and_finish(self, file_size).await?))
        }
        .boxed()
    }
}

struct AdmittedRangeBytes {
    bytes: Bytes,
    _allocation: Arc<crate::index_memory::IndexAllocation>,
}

impl AsRef<[u8]> for AdmittedRangeBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
