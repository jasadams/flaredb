//! Explicit query deadlines at object-store and Parquet reader boundaries.
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::future::{BoxFuture, FutureExt as _};
use futures::stream::{BoxStream, StreamExt as _};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::file::metadata::ParquetMetaData;

use crate::read_lifetime::{ReadLifetime, ReadLifetimeError};

fn object_expiry(error: ReadLifetimeError) -> object_store::Error {
    object_store::Error::Generic {
        store: "reader-lifetime",
        source: Box::new(error),
    }
}
fn parquet_expiry(error: ReadLifetimeError) -> parquet::errors::ParquetError {
    parquet::errors::ParquetError::External(Box::new(error))
}
fn readonly() -> object_store::Error {
    object_store::Error::Generic {
        store: "reader-lifetime",
        source: Box::new(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "query storage is read-only",
        )),
    }
}

fn guard_stream<T: Send + 'static>(
    stream: BoxStream<'static, object_store::Result<T>>,
    lifetime: Arc<ReadLifetime>,
) -> BoxStream<'static, object_store::Result<T>> {
    futures::stream::try_unfold((stream, lifetime), |(mut stream, lifetime)| async move {
        let item = lifetime.run(stream.next()).await.map_err(object_expiry)?;
        match item {
            Some(item) => Ok(Some((item?, (stream, lifetime)))),
            None => Ok(None),
        }
    })
    .boxed()
}

/// A read-only object store retaining the execution entry's original token.
#[derive(Debug)]
pub struct DeadlineObjectStore {
    inner: Arc<dyn ObjectStore>,
    lifetime: Arc<ReadLifetime>,
}
impl DeadlineObjectStore {
    pub fn new(inner: Arc<dyn ObjectStore>, lifetime: Arc<ReadLifetime>) -> Self {
        Self { inner, lifetime }
    }
}
impl fmt::Display for DeadlineObjectStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "DeadlineObjectStore({})", self.inner)
    }
}
#[async_trait]
impl ObjectStore for DeadlineObjectStore {
    async fn put_opts(
        &self,
        _location: &Path,
        _payload: PutPayload,
        _options: PutOptions,
    ) -> object_store::Result<PutResult> {
        Err(readonly())
    }
    async fn put_multipart_opts(
        &self,
        _location: &Path,
        _options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Err(readonly())
    }
    async fn copy_opts(
        &self,
        _from: &Path,
        _to: &Path,
        _options: CopyOptions,
    ) -> object_store::Result<()> {
        Err(readonly())
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        locations.map(|_| Err(readonly())).boxed()
    }
    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.lifetime.check().map_err(object_expiry)?;
        let result = self
            .lifetime
            .run(self.inner.get_opts(location, options))
            .await
            .map_err(object_expiry)??;
        let meta = result.meta.clone();
        let range = result.range.clone();
        let attributes = result.attributes.clone();
        let stream = guard_stream(result.into_stream(), Arc::clone(&self.lifetime));
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream),
            meta,
            range,
            attributes,
        })
    }
    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.lifetime.check().map_err(object_expiry)?;
        self.lifetime
            .run(self.inner.get_ranges(location, ranges))
            .await
            .map_err(object_expiry)?
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        if let Err(error) = self.lifetime.check() {
            return futures::stream::once(async move { Err(object_expiry(error)) }).boxed();
        }
        guard_stream(self.inner.list(prefix), Arc::clone(&self.lifetime))
    }
    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        if let Err(error) = self.lifetime.check() {
            return futures::stream::once(async move { Err(object_expiry(error)) }).boxed();
        }
        guard_stream(
            self.inner.list_with_offset(prefix, offset),
            Arc::clone(&self.lifetime),
        )
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.lifetime.check().map_err(object_expiry)?;
        self.lifetime
            .run(self.inner.list_with_delimiter(prefix))
            .await
            .map_err(object_expiry)?
    }
}

/// Preserves reader options and encryption while guarding every reader call.
pub struct DeadlineParquetReader {
    inner: Box<dyn AsyncFileReader>,
    lifetime: Arc<ReadLifetime>,
}
impl DeadlineParquetReader {
    pub fn new(inner: Box<dyn AsyncFileReader>, lifetime: Arc<ReadLifetime>) -> Self {
        Self { inner, lifetime }
    }
}
impl AsyncFileReader for DeadlineParquetReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        async move {
            self.lifetime.check().map_err(parquet_expiry)?;
            self.lifetime
                .run(self.inner.get_bytes(range))
                .await
                .map_err(parquet_expiry)?
        }
        .boxed()
    }
    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
        async move {
            self.lifetime.check().map_err(parquet_expiry)?;
            self.lifetime
                .run(self.inner.get_byte_ranges(ranges))
                .await
                .map_err(parquet_expiry)?
        }
        .boxed()
    }
    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        async move {
            self.lifetime.check().map_err(parquet_expiry)?;
            self.lifetime
                .run(self.inner.get_metadata(options))
                .await
                .map_err(parquet_expiry)?
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::read_lifetime::ReaderClock;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    #[derive(Debug)]
    struct Clock(AtomicU64);
    impl ReaderClock for Clock {
        fn now_ns(&self) -> Result<u64, ReadLifetimeError> {
            Ok(self.0.load(Ordering::SeqCst))
        }
    }
    #[tokio::test]
    async fn body_and_eof_expire_even_when_object_is_fully_cached() {
        use object_store::ObjectStoreExt as _;
        let clock = Arc::new(Clock(AtomicU64::new(0)));
        let lifetime = ReadLifetime::with_clock(Duration::from_millis(10), clock.clone()).unwrap();
        let inner = Arc::new(object_store::memory::InMemory::new());
        let path = Path::from("immutable");
        inner
            .put(&path, Bytes::from_static(b"cached result").into())
            .await
            .unwrap();
        let store = DeadlineObjectStore::new(inner, lifetime);
        let mut body = store.get(&path).await.unwrap().into_stream();
        assert_eq!(
            body.next().await.unwrap().unwrap(),
            Bytes::from_static(b"cached result")
        );
        clock.0.store(10_000_000, Ordering::SeqCst);
        let error = body.next().await.unwrap().unwrap_err();
        assert!(error.to_string().contains("deadline"));
        assert!(store.head(&path).await.is_err());
    }
    #[tokio::test]
    async fn expired_token_prevents_parquet_dispatch() {
        struct Reader;
        impl AsyncFileReader for Reader {
            fn get_bytes(
                &mut self,
                _: Range<u64>,
            ) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
                panic!("expired reader dispatched storage")
            }
            fn get_metadata<'a>(
                &'a mut self,
                _: Option<&'a ArrowReaderOptions>,
            ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
                panic!("expired reader dispatched metadata")
            }
        }
        let clock = Arc::new(Clock(AtomicU64::new(0)));
        let lifetime = ReadLifetime::with_clock(Duration::from_millis(10), clock.clone()).unwrap();
        clock.0.store(10_000_000, Ordering::SeqCst);
        let mut reader = DeadlineParquetReader::new(Box::new(Reader), lifetime);
        assert!(reader.get_bytes(0..1).await.is_err());
        assert!(
            reader
                .get_metadata(Some(&ArrowReaderOptions::new()))
                .await
                .is_err()
        );
    }
    #[derive(Debug)]
    struct SuspendedStore {
        entered: tokio::sync::Notify,
        resume: tokio::sync::Notify,
        dispatches: std::sync::atomic::AtomicUsize,
        missing: bool,
    }
    impl fmt::Display for SuspendedStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "suspended-test-store")
        }
    }
    #[async_trait]
    impl ObjectStore for SuspendedStore {
        async fn put_opts(
            &self,
            _: &Path,
            _: PutPayload,
            _: PutOptions,
        ) -> object_store::Result<PutResult> {
            Err(readonly())
        }
        async fn put_multipart_opts(
            &self,
            _: &Path,
            _: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            Err(readonly())
        }
        async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
            Err(readonly())
        }
        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            locations.map(|_| Err(readonly())).boxed()
        }
        async fn get_opts(&self, _: &Path, _: GetOptions) -> object_store::Result<GetResult> {
            Err(readonly())
        }
        async fn get_ranges(
            &self,
            location: &Path,
            _: &[Range<u64>],
        ) -> object_store::Result<Vec<Bytes>> {
            self.dispatches.fetch_add(1, Ordering::SeqCst);
            self.entered.notify_one();
            self.resume.notified().await;
            let source = Box::new(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "late transport completion",
            ));
            if self.missing {
                Err(object_store::Error::NotFound {
                    path: location.to_string(),
                    source,
                })
            } else {
                Err(object_store::Error::Generic {
                    store: "suspended",
                    source,
                })
            }
        }
        fn list(&self, _: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            futures::stream::empty().boxed()
        }
        async fn list_with_delimiter(&self, _: Option<&Path>) -> object_store::Result<ListResult> {
            Err(readonly())
        }
    }

    #[tokio::test]
    async fn dispatched_range_error_after_expiry_is_typed_and_terminal() {
        for missing in [false, true] {
            let clock = Arc::new(Clock(AtomicU64::new(0)));
            let lifetime =
                ReadLifetime::with_clock(Duration::from_secs(10), clock.clone()).unwrap();
            let inner = Arc::new(SuspendedStore {
                entered: tokio::sync::Notify::new(),
                resume: tokio::sync::Notify::new(),
                dispatches: std::sync::atomic::AtomicUsize::new(0),
                missing,
            });
            let store = Arc::new(DeadlineObjectStore::new(inner.clone(), lifetime.clone()));
            let dispatched = Arc::clone(&store);
            let pending = tokio::spawn(async move {
                dispatched.get_ranges(&Path::from("retired"), &[0..8]).await
            });
            inner.entered.notified().await;
            assert_eq!(inner.dispatches.load(Ordering::SeqCst), 1);
            // Freeze completion at the actual underlying range dispatch, then
            // resume its missing-object/transport error after absolute expiry.
            clock.0.store(10_000_000_000, Ordering::SeqCst);
            inner.resume.notify_one();
            let error = pending.await.unwrap().unwrap_err();
            match error {
                object_store::Error::Generic { source, .. } => assert_eq!(
                    source.downcast_ref::<ReadLifetimeError>(),
                    Some(&ReadLifetimeError::DeadlineExceeded)
                ),
                error => panic!("late transport error escaped: {error}"),
            }
            // No bytes can reach a downstream cache, and further requests do
            // not even enter the underlying store after permanent expiry.
            assert!(
                store
                    .get_ranges(&Path::from("next"), &[8..16])
                    .await
                    .is_err()
            );
            assert_eq!(inner.dispatches.load(Ordering::SeqCst), 1);
            clock.0.store(0, Ordering::SeqCst);
            assert_eq!(lifetime.check(), Err(ReadLifetimeError::DeadlineExceeded));
        }
    }
}

impl std::fmt::Debug for DeadlineParquetReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeadlineParquetReader")
            .finish_non_exhaustive()
    }
}
