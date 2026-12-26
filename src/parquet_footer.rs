//! How `FlareDB` reads Parquet footers through `DataFusion`'s
//! [`FileMetadataCache`], the one the query's `RuntimeEnv` holds.
//!
//! A sealed file is an Iceberg data file: it is written once under a unique
//! name, so its path, the size its manifest records and a fixed modified time
//! identify it, and no lookup asks the store about it.

use std::sync::Arc;

use datafusion::common::Result;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::ParquetFileReaderFactory;
use datafusion::datasource::physical_plan::parquet::CachedParquetFileReaderFactory;
use datafusion::datasource::physical_plan::parquet::metadata::DFParquetMetadata;
use datafusion::execution::cache::cache_manager::FileMetadataCache;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use futures::future::BoxFuture;
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore};
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};

/// The identity the cache validates an entry against. The modified time is the
/// one [`PartitionedFile::new`] gives a scan's files, so a plan-time load and
/// the scan share one entry.
#[must_use]
pub const fn file_meta(location: Path, size: u64) -> ObjectMeta {
    ObjectMeta {
        location,
        size,
        last_modified: chrono::DateTime::UNIX_EPOCH,
        e_tag: None,
        version: None,
    }
}

/// The footer of the file of `size` bytes at `location`, without page indexes:
/// what pruning a plan needs. A scan that filters adds them.
///
/// # Errors
/// The footer cannot be read. A `size` that is not the file's is normally such
/// an error; on an object store, one that is 1 to 7 bytes too large makes the
/// Parquet reader panic on the short trailer instead, which fails the query
/// task.
pub async fn load_footer(
    cache: Arc<FileMetadataCache>,
    store: &dyn ObjectStore,
    location: Path,
    size: u64,
) -> Result<Arc<ParquetMetaData>> {
    let meta = file_meta(location, size);
    DFParquetMetadata::new(store, &meta)
        .with_file_metadata_cache(Some(cache))
        .with_page_index_policy(Some(PageIndexPolicy::Skip))
        .fetch_metadata()
        .await
}

/// `DataFusion`'s caching reader factory, saying whether the scan wants page
/// indexes. The Parquet opener always asks for a footer without them and loads
/// them itself past the cache, so a filtered scan has to ask here for them to
/// be kept.
#[derive(Debug)]
pub struct FooterReaderFactory {
    inner: CachedParquetFileReaderFactory,
    page_index: bool,
}

impl FooterReaderFactory {
    pub fn new(
        store: Arc<dyn ObjectStore>,
        cache: Arc<FileMetadataCache>,
        page_index: bool,
    ) -> Self {
        Self {
            inner: CachedParquetFileReaderFactory::new(store, cache),
            page_index,
        }
    }
}

impl ParquetFileReaderFactory for FooterReaderFactory {
    fn create_reader(
        &self,
        partition_index: usize,
        partitioned_file: PartitionedFile,
        metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> Result<Box<dyn AsyncFileReader + Send>> {
        let inner = self.inner.create_reader(
            partition_index,
            partitioned_file,
            metadata_size_hint,
            metrics,
        )?;
        Ok(Box::new(FooterReader {
            inner,
            page_index: self.page_index,
        }))
    }
}

struct FooterReader {
    inner: Box<dyn AsyncFileReader + Send>,
    page_index: bool,
}

impl AsyncFileReader for FooterReader {
    fn get_bytes(
        &mut self,
        range: std::ops::Range<u64>,
    ) -> BoxFuture<'_, parquet::errors::Result<bytes::Bytes>> {
        self.inner.get_bytes(range)
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<std::ops::Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<bytes::Bytes>>> {
        self.inner.get_byte_ranges(ranges)
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        // Always a stated policy: with none, `DataFusion` loads the indexes.
        let mut options = options.cloned().unwrap_or_default();
        if self.page_index {
            options = options.with_page_index_policy(PageIndexPolicy::Optional);
        }
        Box::pin(async move { self.inner.get_metadata(Some(&options)).await })
    }
}
