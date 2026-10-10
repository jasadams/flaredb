//! Forward late selective metadata policy to the known native cache factory.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use datafusion::common::Result;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::ParquetFileReaderFactory;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use futures::future::BoxFuture;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::errors::ParquetError;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};

use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerMemoryKind, WorkerMemoryReservation};

#[derive(Debug)]
pub(super) struct PrefetchReaderFactory {
    inner: Arc<dyn ParquetFileReaderFactory>,
    pool: Option<Arc<SharedCacheMemoryPool>>,
    _allocation: Option<WorkerMemoryReservation>,
}

impl PrefetchReaderFactory {
    pub(super) fn new(
        inner: Arc<dyn ParquetFileReaderFactory>,
        pool: Option<Arc<SharedCacheMemoryPool>>,
    ) -> Result<Self> {
        let allocation = reserve(
            pool.as_ref(),
            std::mem::size_of::<Self>() + 2 * std::mem::size_of::<usize>(),
        )?;
        Ok(Self {
            inner,
            pool,
            _allocation: allocation,
        })
    }
}

impl ParquetFileReaderFactory for PrefetchReaderFactory {
    fn create_reader(
        &self,
        partition: usize,
        file: PartitionedFile,
        hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> Result<Box<dyn AsyncFileReader + Send>> {
        let allocation = reserve(self.pool.as_ref(), std::mem::size_of::<PrefetchReader>())?;
        let inner = self.inner.create_reader(partition, file, hint, metrics)?;
        Ok(Box::new(PrefetchReader {
            inner,
            pool: self.pool.clone(),
            _allocation: allocation,
        }))
    }
}

struct PrefetchReader {
    inner: Box<dyn AsyncFileReader + Send>,
    pool: Option<Arc<SharedCacheMemoryPool>>,
    _allocation: Option<WorkerMemoryReservation>,
}

struct PrefetchOptions {
    options: ArrowReaderOptions,
    _allocation: Option<WorkerMemoryReservation>,
}

fn reserve(
    pool: Option<&Arc<SharedCacheMemoryPool>>,
    bytes: usize,
) -> Result<Option<WorkerMemoryReservation>> {
    pool.map(|pool| pool.try_reserve(WorkerMemoryKind::QueryScratch, bytes))
        .transpose()
}

impl AsyncFileReader for PrefetchReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        self.inner.get_bytes(range)
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
        self.inner.get_byte_ranges(ranges)
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        Box::pin(async move {
            if options.is_some_and(|options| {
                options.file_decryption_properties().is_some()
                    || options.column_index_policy() != PageIndexPolicy::Skip
                    || options.offset_index_policy() != PageIndexPolicy::Skip
            }) {
                return self.inner.get_metadata(options).await;
            }
            let bytes = options
                .map_or(0, |options| options.virtual_columns().len())
                .checked_mul(std::mem::size_of::<datafusion::arrow::datatypes::FieldRef>())
                .and_then(|bytes| bytes.checked_add(std::mem::size_of::<PrefetchOptions>()))
                .ok_or_else(|| ParquetError::General("prefetch options extent overflow".into()))?;
            let allocation = reserve(self.pool.as_ref(), bytes)
                .map_err(|error| ParquetError::External(error.into()))?;
            let options = PrefetchOptions {
                options: options
                    .cloned()
                    .unwrap_or_default()
                    .with_page_index_policy(PageIndexPolicy::Optional),
                _allocation: allocation,
            };
            let result = self.inner.get_metadata(Some(&options.options)).await;
            drop(options);
            result
        })
    }
}
