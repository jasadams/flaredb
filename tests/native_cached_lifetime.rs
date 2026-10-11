// SPDX-License-Identifier: Apache-2.0
//! The native cached file source retains its original query deadline.
use anyhow::{Context as _, Result};
use datafusion::{
    arrow::{
        array::Int64Array,
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    },
    catalog::TableProvider,
    datasource::{physical_plan::FileScanConfig, source::DataSourceExec},
    physical_plan::ExecutionPlan,
    prelude::{SessionConfig, SessionContext},
};
use futures::stream::BoxStream;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, memory::InMemory,
    path::Path as ObjectPath,
};
use rust_olap::{
    cached_parquet_source::CachedParquetSource,
    column_cache::DecodedColumnCache,
    managed_query::QuerySettings,
    parquet_metadata_cache::ParquetMetadataCache,
    parquet_segment::ParquetSegment,
    read_lifetime::{ReadLifetime, ReadLifetimeError, ReaderClock},
    table_provider::SegmentTable,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

#[derive(Debug, Default)]
struct Clock(AtomicU64);
impl ReaderClock for Clock {
    fn now_ns(&self) -> std::result::Result<u64, ReadLifetimeError> {
        Ok(self.0.load(Ordering::SeqCst))
    }
}

fn file_scan(plan: &dyn ExecutionPlan) -> Option<&FileScanConfig> {
    if let Some(source) = plan.downcast_ref::<DataSourceExec>() {
        return source.data_source().downcast_ref::<FileScanConfig>();
    }
    plan.children()
        .into_iter()
        .find_map(|child| file_scan(child.as_ref()))
}

#[tokio::test]
async fn native_cached_source_rejects_expired_original_token_before_io() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![7; 3]))],
    )?;
    let mut writer = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(directory.path().join("data.parquet"))?,
        Arc::clone(&schema),
        None,
    )?;
    writer.write(&batch)?;
    writer.close()?;
    let table = SegmentTable::new(
        Arc::clone(&schema),
        vec![Arc::new(ParquetSegment::new(
            directory.path().to_path_buf(),
            schema,
            None,
            None,
            3,
        ))],
        Arc::new(ParquetMetadataCache::new(16)),
    );
    let clock = Arc::new(Clock::default());
    let original = ReadLifetime::with_clock(Duration::from_nanos(100), clock.clone())?;
    let cache = Arc::new(DecodedColumnCache::new(1 << 20));
    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .with_extension(Arc::new(QuerySettings {
                timeout: Duration::from_nanos(100),
                managed_gc: true,
            }))
            .with_extension(original)
            .with_extension(Arc::clone(&cache)),
    );
    let plan = table.scan(&ctx.state(), None, &[], None).await?;
    let config = file_scan(plan.as_ref()).context("native plan did not contain a file scan")?;
    assert!(
        config.file_source.is::<CachedParquetSource>(),
        "exercise the native cached source"
    );
    let before = cache.stats();
    clock.0.store(100, Ordering::SeqCst);
    // A fresh caller context cannot renew the token already captured by the source.
    let fresh = ReadLifetime::with_clock(Duration::from_nanos(100), clock.clone())?;
    fresh.check()?;
    let store = Arc::new(CountingStore::default());
    // Deliberately bypass LifetimeExec: this checks the source's own storage boundary.
    let error = match config
        .file_source
        .create_morselizer(store.clone(), config, 0)
    {
        Ok(_) => anyhow::bail!("expired native cached source admitted a morselizer"),
        Err(error) => error,
    };
    assert!(
        anyhow::Error::from(error)
            .chain()
            .any(|error| error.downcast_ref::<ReadLifetimeError>()
                == Some(&ReadLifetimeError::DeadlineExceeded))
    );
    assert_eq!(store.heads.load(Ordering::SeqCst), 0);
    assert_eq!(store.reads.load(Ordering::SeqCst), 0);
    let after = cache.stats();
    assert_eq!(
        (
            after.hits,
            after.misses,
            after.entries,
            after.bytes,
            after.decoded_rows
        ),
        (
            before.hits,
            before.misses,
            before.entries,
            before.bytes,
            before.decoded_rows
        )
    );
    Ok(())
}

#[derive(Debug, Default)]
struct CountingStore {
    inner: InMemory,
    reads: AtomicUsize,
    heads: AtomicUsize,
}
impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingStore")
    }
}
#[async_trait::async_trait]
impl ObjectStore for CountingStore {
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
        if opts.head {
            self.heads.fetch_add(1, Ordering::Relaxed);
        } else {
            self.reads.fetch_add(1, Ordering::Relaxed);
        }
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
