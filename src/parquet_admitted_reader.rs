//! Admission around an existing configured storage reader. The reader retains
//! its `FileIO`, object identity and IO metrics; this wrapper owns allocation.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::{FutureExt as _, future::BoxFuture};
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::errors::ParquetError;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};

use crate::cache_memory_pool::SharedCacheMemoryPool;
use crate::index_memory::IndexAllocation;
use crate::parquet_memory::AdmittedBytes;

pub struct AdmittedParquetReader {
    inner: Arc<ConfiguredReader>,
    pool: Arc<SharedCacheMemoryPool>,
    file_size: u64,
    columns: PageIndexPolicy,
    offsets: PageIndexPolicy,
    admitted_original_metadata: bool,
}

struct ConfiguredReader {
    reader: tokio::sync::Mutex<Box<dyn AsyncFileReader>>,
    _allocation: IndexAllocation,
}

struct ConfiguredMetadataOptions {
    options: Option<ArrowReaderOptions>,
    _allocation: IndexAllocation,
}

impl AdmittedParquetReader {
    /// Only storage factories whose metadata path already owns a managed lease
    /// may select this mode; opaque metadata decoders stay on typed admission.
    pub(crate) const fn with_admitted_original_metadata(mut self) -> Self {
        self.admitted_original_metadata = true;
        self
    }

    pub(crate) fn new(
        inner: Box<dyn AsyncFileReader>,
        pool: Arc<SharedCacheMemoryPool>,
        file_size: u64,
        columns: PageIndexPolicy,
        offsets: PageIndexPolicy,
    ) -> parquet::errors::Result<Self> {
        let mut allocation = IndexAllocation::new(Some(Arc::clone(&pool)))
            .map_err(|error| ParquetError::External(error.into()))?;
        allocation
            .charge(std::mem::size_of::<ConfiguredReader>() + 2 * std::mem::size_of::<usize>())
            .map_err(|error| ParquetError::External(error.into()))?;
        Ok(Self {
            inner: Arc::new(ConfiguredReader {
                reader: tokio::sync::Mutex::new(inner),
                _allocation: allocation,
            }),
            pool,
            file_size,
            columns,
            offsets,
            admitted_original_metadata: false,
        })
    }
}

impl AsyncFileReader for AdmittedParquetReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        async move {
            let length = range
                .end
                .checked_sub(range.start)
                .ok_or_else(|| ParquetError::General("reversed configured Parquet range".into()))?;
            if range.end > self.file_size {
                return Err(ParquetError::General(
                    "configured Parquet range exceeds immutable file extent".into(),
                ));
            }
            let mut allocation = IndexAllocation::new(Some(Arc::clone(&self.pool)))
                .map_err(|error| ParquetError::External(error.into()))?;
            let bytes = usize::try_from(length)?
                .checked_add(std::mem::size_of::<AdmittedBytes>())
                .and_then(|bytes| bytes.checked_add(std::mem::size_of::<usize>()))
                .ok_or_else(|| {
                    ParquetError::General("configured Parquet range size overflow".into())
                })?;
            allocation
                .charge(bytes)
                .map_err(|error| ParquetError::External(error.into()))?;
            let collection = allocation
                .temporary(usize::try_from(length)?)
                .map_err(|error| ParquetError::External(error.into()))?;
            let reader = Arc::clone(&self.inner);
            tokio::spawn(async move {
                let _collection = collection;
                let bytes = reader.reader.lock().await.get_bytes(range).await?;
                if u64::try_from(bytes.len())? != length {
                    return Err(ParquetError::General(
                        "configured Parquet range was truncated".into(),
                    ));
                }
                Ok(AdmittedBytes::new(bytes, allocation).into_bytes())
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
            let mut allocation = IndexAllocation::new(Some(Arc::clone(&self.pool)))
                .map_err(|error| ParquetError::External(error.into()))?;
            let width = std::mem::size_of::<Bytes>()
                + std::mem::size_of::<RangeBatchBytes>()
                + std::mem::size_of::<usize>();
            let bytes = ranges
                .len()
                .checked_mul(width)
                .and_then(|bytes| {
                    bytes.checked_add(
                        std::mem::size_of::<IndexAllocation>() + 2 * std::mem::size_of::<usize>(),
                    )
                })
                .ok_or_else(|| {
                    ParquetError::General("configured Parquet range batch size overflow".into())
                })?;
            allocation
                .charge(bytes)
                .map_err(|error| ParquetError::External(error.into()))?;
            let allocation = Arc::new(allocation);
            let mut result = Vec::with_capacity(ranges.len());
            for range in ranges {
                let bytes = self.get_bytes(range).await?;
                result.push(Bytes::from_owner(RangeBatchBytes {
                    bytes,
                    _allocation: Arc::clone(&allocation),
                }));
            }
            Ok(result)
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        async move {
            if self.admitted_original_metadata {
                let inner = Arc::clone(&self.inner);
                let mut allocation = IndexAllocation::new(Some(Arc::clone(&self.pool)))
                    .map_err(|error| ParquetError::External(error.into()))?;
                let option_bytes = options
                    .map_or(0, |options| options.virtual_columns().len())
                    .checked_mul(std::mem::size_of::<datafusion::arrow::datatypes::FieldRef>())
                    .and_then(|bytes| bytes.checked_add(std::mem::size_of::<ArrowReaderOptions>()))
                    .ok_or_else(|| {
                        ParquetError::General("configured metadata options extent overflow".into())
                    })?;
                allocation
                    .charge(option_bytes)
                    .map_err(|error| ParquetError::External(error.into()))?;
                let options = ConfiguredMetadataOptions {
                    options: options.cloned(),
                    _allocation: allocation,
                };
                return tokio::spawn(async move {
                    // Move the complete drop owner; precise field capture must
                    // not leave its grant in the cancellable awaiting future.
                    let options = options;
                    inner
                        .reader
                        .lock()
                        .await
                        .get_metadata(options.options.as_ref())
                        .await
                })
                .await
                .map_err(|error| ParquetError::External(error.into()))?;
            }
            // Match pinned Iceberg ArrowFileReader: its configured preload
            // booleans determine final index policy; supplied metadata options
            // retain their decoding/schema behavior.
            let options = options
                .cloned()
                .unwrap_or_default()
                .with_column_index_policy(self.columns)
                .with_offset_index_policy(self.offsets);
            let pool = Arc::clone(&self.pool);
            let file_size = self.file_size;
            crate::parquet_memory::load_admitted_metadata(self, file_size, pool, &options)
                .await
                .map_err(|error| ParquetError::External(error.into()))
        }
        .boxed()
    }
}

struct RangeBatchBytes {
    bytes: Bytes,
    _allocation: Arc<IndexAllocation>,
}

impl AsRef<[u8]> for RangeBatchBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    struct DelayedReader {
        started: Arc<Notify>,
        release: Arc<Notify>,
        calls: Arc<AtomicUsize>,
    }

    impl AsyncFileReader for DelayedReader {
        fn get_bytes(
            &mut self,
            range: Range<u64>,
        ) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
            async move {
                self.calls.fetch_add(1, Ordering::Relaxed);
                self.started.notify_one();
                self.release.notified().await;
                Ok(Bytes::from(vec![
                    1;
                    usize::try_from(range.end - range.start)?
                ]))
            }
            .boxed()
        }
        fn get_byte_ranges(
            &mut self,
            _ranges: Vec<Range<u64>>,
        ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
            async {
                Err(ParquetError::General(
                    "test requires exact range reads".into(),
                ))
            }
            .boxed()
        }
        fn get_metadata<'a>(
            &'a mut self,
            _options: Option<&'a ArrowReaderOptions>,
        ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
            async move {
                self.started.notify_one();
                self.release.notified().await;
                Err(ParquetError::General(
                    "test requires admitted metadata decoder".into(),
                ))
            }
            .boxed()
        }
    }

    #[tokio::test]
    async fn cancelled_original_metadata_retains_the_complete_options_owner() {
        use datafusion::arrow::datatypes::{DataType, Field};
        let pool = Arc::new(SharedCacheMemoryPool::new(4096));
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let original = DelayedReader {
            started: Arc::clone(&started),
            release: Arc::clone(&release),
            calls: Arc::new(AtomicUsize::new(0)),
        };
        let mut reader = AdmittedParquetReader::new(
            Box::new(original),
            Arc::clone(&pool),
            128,
            PageIndexPolicy::Skip,
            PageIndexPolicy::Skip,
        )
        .unwrap()
        .with_admitted_original_metadata();
        let options = ArrowReaderOptions::new()
            .with_virtual_columns(vec![Arc::new(
                Field::new("row_number", DataType::Int64, false)
                    .with_extension_type(parquet::arrow::RowNumber),
            )])
            .unwrap();
        let option_bytes = std::mem::size_of::<ArrowReaderOptions>()
            + std::mem::size_of::<datafusion::arrow::datatypes::FieldRef>();
        let baseline = pool.snapshot().total_bytes;
        let caller = tokio::spawn(async move { reader.get_metadata(Some(&options)).await });
        started.notified().await;
        assert_eq!(pool.snapshot().total_bytes, baseline + option_bytes);
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        assert_eq!(
            pool.snapshot().total_bytes,
            baseline + option_bytes,
            "detached configured metadata owns the virtual-field Vec grant"
        );
        release.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while pool.snapshot().total_bytes != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("configured metadata task drops reader/options before grants");
    }

    #[tokio::test]
    async fn cancellation_keeps_grants_until_storage_job_finishes() {
        let pool = Arc::new(SharedCacheMemoryPool::new(4096));
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let original = DelayedReader {
            started: Arc::clone(&started),
            release: Arc::clone(&release),
            calls: Arc::new(AtomicUsize::new(0)),
        };
        let mut reader = AdmittedParquetReader::new(
            Box::new(original),
            Arc::clone(&pool),
            128,
            PageIndexPolicy::Skip,
            PageIndexPolicy::Skip,
        )
        .expect("admitted reader");
        let caller = tokio::spawn(async move { reader.get_bytes(0..128).await });
        started.notified().await;
        caller.abort();
        assert!(caller.await.expect_err("caller cancelled").is_cancelled());
        assert!(
            pool.snapshot().total_bytes >= 256,
            "cancelled caller cannot release in-flight source and destination bytes"
        );
        release.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while pool.snapshot().total_bytes != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("storage completion releases abandoned result and all grants");
    }

    #[tokio::test]
    async fn denied_range_never_calls_configured_storage_reader() {
        let pool = Arc::new(SharedCacheMemoryPool::new(4096));
        let calls = Arc::new(AtomicUsize::new(0));
        let original = DelayedReader {
            started: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
            calls: Arc::clone(&calls),
        };
        let mut reader = AdmittedParquetReader::new(
            Box::new(original),
            Arc::clone(&pool),
            8192,
            PageIndexPolicy::Skip,
            PageIndexPolicy::Skip,
        )
        .expect("admitted reader");
        let before = pool.snapshot().total_bytes;
        assert!(reader.get_bytes(0..8192).await.is_err());
        assert_eq!(
            calls.load(Ordering::Relaxed),
            0,
            "range is rejected before IO/response allocation"
        );
        assert_eq!(
            pool.snapshot().total_bytes,
            before,
            "failed range releases its temporary grant"
        );
        drop(reader);
        assert_eq!(pool.snapshot().total_bytes, 0);
    }
}
