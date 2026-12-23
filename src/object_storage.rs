// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Object storage integration for `FlareDB`'s compute-storage separation model.
//!
//! When configured, immutable Parquet segment files are stored in S3/MinIO
//! rather than on local disk. All index files (star-tree, inverted, bloom,
//! range, validity bitmap) remain local. This enables horizontal scaling:
//! spin up a new node, copy the small index files, and immediately query
//! terabytes of Parquet data in object storage.
//!
//! See the storage architecture section of `CLAUDE.md` for the design rationale.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};

use anyhow::{Context, Result};
use object_store::aws::AmazonS3Builder;
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{MultipartUpload, ObjectStore, ObjectStoreExt};
use tokio::io::AsyncReadExt as _;

// ─── Config ─────────────────────────────────────────────────────────────────

/// Configuration for S3-compatible object storage.
///
/// All fields must be valid at construction time; there is no lazy validation.
/// Build this from CLI args (see `cli.rs`) when `s3_endpoint` and `s3_bucket`
/// are both set.
///
/// Serializable because the Iceberg storage adapter
/// ([`crate::iceberg_object_store`]) carries it as its serialized state; the
/// serialized form holds the credentials, so it must never be logged.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct ObjectStorageConfig {
    /// HTTP/HTTPS endpoint URL for the S3-compatible service.
    pub endpoint: String,
    /// Bucket name where segment Parquet files will be stored.
    pub bucket: String,
    /// AWS / `MinIO` access key ID.
    pub access_key_id: String,
    /// AWS / `MinIO` secret access key.
    pub secret_access_key: String,
    /// Region string. For `MinIO` this is typically `"us-east-1"`.
    pub region: String,
    /// Allow plain HTTP connections (required for local `MinIO` without TLS).
    pub allow_http: bool,
}

/// Hand-written `Debug` so the `secret_access_key` is never printed in
/// cleartext. This config is threaded through
/// `IngestionTask`, and `ReplState`, so a derived `Debug` would leak the
/// secret into any `{:?}` log line. All other fields render normally; the
/// secret renders as the literal string `[REDACTED]`.
impl std::fmt::Debug for ObjectStorageConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectStorageConfig")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"[REDACTED]")
            .field("region", &self.region)
            .field("allow_http", &self.allow_http)
            .finish()
    }
}

impl ObjectStorageConfig {
    /// Full S3 URL for a segment's Parquet file (initial flush).
    ///
    /// Format: `s3://{bucket}/tables/{table_name}/{segment_id}/data.parquet`
    pub fn segment_url(&self, table_name: &str, segment_id: &str) -> String {
        format!(
            "s3://{}/{}",
            self.bucket,
            self.segment_key(table_name, segment_id)
        )
    }

    /// Object store key (path within the bucket) for a segment's Parquet file
    /// (initial flush).
    ///
    /// Format: `tables/{table_name}/{segment_id}/data.parquet`
    pub fn segment_key(&self, table_name: &str, segment_id: &str) -> String {
        format!("tables/{table_name}/{segment_id}/data.parquet")
    }
}

// ─── Store builder ──────────────────────────────────────────────────────────

/// Sentinel endpoint that selects an in-process, in-memory object store instead
/// of a real S3 service.
///
/// All [`build_object_store`] calls that share a bucket return the SAME
/// in-memory store, so an upload through one call is visible to a download
/// through another — exactly like a real shared bucket. This exercises the full
/// upload/download/delete code paths (the real `object_store::ObjectStore`
/// trait) without a network service, which is what the concurrent-load
/// integration test runs against. It is also a usable local/dev backend.
pub const IN_MEMORY_ENDPOINT: &str = "memory://";

/// Process-global registry of object stores, keyed by config identity, so that
/// repeated [`build_object_store`] calls reuse one store — and crucially one
/// `reqwest` HTTP connection pool — instead of constructing a fresh client (and
/// new TCP/TLS connections) on every segment scan. A query fan-out over many
/// S3 segments would otherwise spin up a client per scan with no connection
/// reuse. For [`IN_MEMORY_ENDPOINT`] this also makes the backend behave like a
/// persistent shared bucket across calls.
fn store_cache() -> &'static Mutex<HashMap<String, Arc<dyn ObjectStore>>> {
    static STORES: OnceLock<Mutex<HashMap<String, Arc<dyn ObjectStore>>>> = OnceLock::new();
    STORES.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Cache key uniquely identifying the store a config maps to. Kept in-process
/// only (never logged), so including the secret is safe and avoids serving a
/// stale client if credentials are rotated within a process.
fn store_cache_key(config: &ObjectStorageConfig) -> String {
    format!(
        "{}|{}|{}|{}|{}|{}",
        config.endpoint,
        config.bucket,
        config.region,
        config.allow_http,
        config.access_key_id,
        config.secret_access_key,
    )
}

/// Build (or reuse) an object store for the given config.
///
/// Returns an `Arc<dyn ObjectStore>` ready for use with `DataFusion` or direct
/// `put`/`get` calls. Stores are cached by config identity ([`store_cache`]) so
/// the underlying HTTP client and its connection pool are shared across all
/// callers. When `config.endpoint` is [`IN_MEMORY_ENDPOINT`] a shared in-memory
/// store is returned; otherwise an `AmazonS3` store is built once and reused.
pub fn build_object_store(config: &ObjectStorageConfig) -> Result<Arc<dyn ObjectStore>> {
    let key = store_cache_key(config);
    {
        let cache = store_cache()
            .lock()
            .map_err(|e| anyhow::anyhow!("object store cache poisoned: {e}"))?;
        if let Some(store) = cache.get(&key) {
            return Ok(Arc::clone(store));
        }
    }

    let store: Arc<dyn ObjectStore> = if config.endpoint == IN_MEMORY_ENDPOINT {
        Arc::new(InMemory::new())
    } else {
        build_amazon_s3(config)?
    };

    let mut cache = store_cache()
        .lock()
        .map_err(|e| anyhow::anyhow!("object store cache poisoned: {e}"))?;
    // Another thread may have inserted concurrently; keep the first to win so
    // every caller shares the same client.
    let store = Arc::clone(cache.entry(key).or_insert(store));
    drop(cache);
    Ok(store)
}

/// Construct a fresh `AmazonS3` store from the config (no caching).
fn build_amazon_s3(config: &ObjectStorageConfig) -> Result<Arc<dyn ObjectStore>> {
    let mut builder = AmazonS3Builder::new()
        .with_endpoint(&config.endpoint)
        .with_bucket_name(&config.bucket)
        .with_access_key_id(&config.access_key_id)
        .with_secret_access_key(&config.secret_access_key)
        .with_region(&config.region);

    if config.allow_http {
        builder = builder.with_allow_http(true);
    }

    Ok(Arc::new(
        builder.build().context("failed to build S3 object store")?,
    ))
}

// ─── Upload ─────────────────────────────────────────────────────────────────

/// Upload a local file to object storage at the given key.
///
/// Reads the entire file into memory, then issues a single `put` to the store.
/// Parquet segments are typically well under a few hundred MB, but very large
/// segments would buffer the whole file in memory.
///
/// TODO(FLA-116): use multipart upload for large segments to avoid buffering
/// the whole object in memory.
///
/// **No fallback**: if the upload fails this returns an error. The caller must
/// not silently retain the local file — the contract is that the local copy is
/// deleted on success and the caller rolls back on error.
pub async fn upload_to_object_store(
    store: &Arc<dyn ObjectStore>,
    local_path: &Path,
    key: &str,
) -> Result<()> {
    let bytes = tokio::fs::read(local_path).await.with_context(|| {
        format!(
            "failed to read local Parquet for upload: {}",
            local_path.display()
        )
    })?;
    let obj_path = ObjPath::from(key);
    store
        .put(&obj_path, bytes::Bytes::from(bytes).into())
        .await
        .with_context(|| format!("failed to upload to S3 key '{key}'"))?;
    Ok(())
}

/// Upload an in-memory byte buffer to object storage at the given key.
///
/// Used by the bloom-filter rewrite for S3-backed segments: the rewritten
/// Parquet is produced in memory and put straight to the bucket, so no local
/// file is ever written.
pub async fn put_object_bytes(
    config: &ObjectStorageConfig,
    key: &str,
    bytes: Vec<u8>,
) -> Result<()> {
    let store = build_object_store(config)?;
    let obj_path = ObjPath::from(key);
    store
        .put(&obj_path, bytes::Bytes::from(bytes).into())
        .await
        .with_context(|| format!("failed to upload to S3 key '{key}'"))?;
    Ok(())
}

/// Upload a local file to the given key in parts, holding one part of it.
pub async fn put_object_file(
    config: &ObjectStorageConfig,
    key: &str,
    path: &std::path::Path,
) -> Result<()> {
    let store = build_object_store(config)?;
    upload_file_in_parts(store.as_ref(), &ObjPath::from(key), path)
        .await
        .with_context(|| format!("failed to upload to S3 key '{key}'"))
}

/// Parts already in the bucket are billed and are invisible in a listing, so a
/// failed multipart upload is aborted.
async fn upload_file_in_parts(
    store: &dyn ObjectStore,
    key: &ObjPath,
    path: &std::path::Path,
) -> Result<()> {
    let mut file = tokio::fs::File::open(path)
        .await
        .with_context(|| format!("open {}", path.display()))?;
    let mut upload = store.put_multipart(key).await?;
    let Err(error) = send_parts(upload.as_mut(), &mut file).await else {
        return Ok(());
    };
    match upload.abort().await {
        Ok(()) => Err(error),
        Err(abort) => Err(error.context(format!("aborting the upload also failed: {abort}"))),
    }
}

async fn send_parts(upload: &mut dyn MultipartUpload, file: &mut tokio::fs::File) -> Result<()> {
    const PART_BYTES: u64 = 8 * 1024 * 1024;
    loop {
        let mut part = Vec::new();
        (&mut *file)
            .take(PART_BYTES)
            .read_to_end(&mut part)
            .await
            .context("read the file being uploaded")?;
        if part.is_empty() {
            break;
        }
        upload.put_part(part.into()).await?;
    }
    upload.complete().await?;
    Ok(())
}

/// Download an object's full byte contents from storage at the given key.
///
/// Used by the foreign-Iceberg star-tree source to fetch a built index artifact
/// from `FlareDB`'s separate index store before materializing it as a local
/// cache file. The star-tree index is small (1–5% of raw data) and is meant to
/// live locally for microsecond reads — unlike raw segment Parquet, which is
/// always streamed and never cached locally.
pub async fn get_object_bytes(config: &ObjectStorageConfig, key: &str) -> Result<Vec<u8>> {
    let store = build_object_store(config)?;
    let obj_path = ObjPath::from(key);
    let result = store
        .get(&obj_path)
        .await
        .with_context(|| format!("failed to download S3 key '{key}'"))?;
    let bytes = result
        .bytes()
        .await
        .with_context(|| format!("failed to read body for S3 key '{key}'"))?;
    Ok(bytes.to_vec())
}

/// Whether an object exists at the given key.
///
/// Distinguishes "genuinely absent" (`Ok(false)`) from a transient I/O error
/// (`Err`) — unlike probing with [`get_object_bytes`] and treating any error as
/// absent, which would mask a real failure as "missing." Callers that must not
/// confuse "no data yet" with "couldn't reach the store" (e.g. resolving the
/// current validity version — a false "absent" would resurrect deleted rows)
/// use this instead.
pub async fn object_exists(config: &ObjectStorageConfig, key: &str) -> Result<bool> {
    let store = build_object_store(config)?;
    let obj_path = ObjPath::from(key);
    match store.head(&obj_path).await {
        Ok(_) => Ok(true),
        Err(object_store::Error::NotFound { .. }) => Ok(false),
        Err(e) => {
            Err(anyhow::Error::new(e).context(format!("failed to head object at key '{key}'")))
        }
    }
}

/// Delete one object from storage at the given key.
///
/// Uses the same shared store as [`put_object_bytes`]/[`get_object_bytes`].
/// A missing object is success: deleting an already-removed artifact is
/// idempotent. Any other store error propagates.
pub async fn delete_object(config: &ObjectStorageConfig, key: &str) -> Result<()> {
    let store = build_object_store(config)?;
    let obj_path = ObjPath::from(key);
    match store.delete(&obj_path).await {
        Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(error) => {
            Err(anyhow::Error::new(error)
                .context(format!("failed to delete object at key '{key}'")))
        }
    }
}

/// Explicit cleanup of isolated standalone test fixtures outside managed storage.
/// The caller owns the fixture namespace and guarantees it has no managed reader.
///
/// Deletes every object whose key starts with `key_prefix`; returns the count.
/// `object_store::list` matches whole path *segments* (`tables/foo` is not a
/// prefix of `tables/foobar/x`), so a partial-segment prefix like
/// `tables/fla108_` would list nothing. We therefore list from the last
/// complete segment of the prefix and apply the raw byte-prefix filter in code,
/// which both finds partial-segment matches and guarantees only matching keys
/// are deleted.
pub async fn delete_fixture_prefix(
    config: &ObjectStorageConfig,
    key_prefix: &str,
) -> Result<usize> {
    use futures::StreamExt as _;
    let store = build_object_store(config)?;
    let list_root = key_prefix.rsplit_once('/').map_or("", |(dir, _)| dir);
    let mut listing = if list_root.is_empty() {
        store.list(None)
    } else {
        store.list(Some(&ObjPath::from(list_root)))
    };
    let mut deleted = 0usize;
    while let Some(meta) = listing.next().await {
        let meta = meta.with_context(|| format!("failed to list objects under '{list_root}'"))?;
        if meta.location.as_ref().starts_with(key_prefix) {
            store
                .delete(&meta.location)
                .await
                .with_context(|| format!("failed to delete '{}'", meta.location))?;
            deleted += 1;
        }
    }
    Ok(deleted)
}

/// List every object key under `key_prefix` in the bucket.
///
/// Used by the startup orphan-sweep crash backstop (FLA-117): after a restart
/// kills all in-flight queries, list the keys under each table prefix and delete
/// any not referenced by the catalog's `parquet_location`s.
///
/// `object_store::list` matches whole path *segments*, so this lists from the
/// last complete path segment of `key_prefix` and applies a raw byte-prefix
/// filter in code (same technique as [`delete_fixture_prefix`]).
pub async fn list_object_keys(
    config: &ObjectStorageConfig,
    key_prefix: &str,
) -> Result<Vec<String>> {
    use futures::StreamExt as _;
    let store = build_object_store(config)?;
    let list_root = key_prefix.rsplit_once('/').map_or("", |(dir, _)| dir);
    let mut listing = if list_root.is_empty() {
        store.list(None)
    } else {
        store.list(Some(&ObjPath::from(list_root)))
    };
    let mut keys = Vec::new();
    while let Some(meta) = listing.next().await {
        let meta = meta.with_context(|| format!("failed to list objects under '{list_root}'"))?;
        if meta.location.as_ref().starts_with(key_prefix) {
            keys.push(meta.location.as_ref().to_owned());
        }
    }
    Ok(keys)
}

// ─── Streaming reads (no local persistence) ─────────────────────────────────

/// Stream an S3-backed segment's record batches into memory, optionally
/// projecting to a subset of columns.
///
/// Reads ranges from object storage via the async Parquet reader — no local
/// file is ever written. Used by the background indexer (full read to rebuild an
/// index) and startup PK-index recovery (PK-column projection). Returns the
/// (possibly projected) Arrow schema alongside the batches.
pub async fn read_record_batches(
    config: &ObjectStorageConfig,
    parquet_location: &str,
    projection: Option<&[String]>,
) -> Result<(
    datafusion::arrow::datatypes::SchemaRef,
    Vec<datafusion::arrow::array::RecordBatch>,
)> {
    use crate::parquet_object_reader::ObjectStoreParquetReader;
    use futures::StreamExt as _;
    use parquet::arrow::ProjectionMask;
    use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;

    let store = build_object_store(config)?;
    let key = key_from_s3_url(parquet_location, &config.bucket)
        .with_context(|| format!("malformed S3 parquet_location URL: {parquet_location}"))?;
    let obj_path = ObjPath::from(key);
    let head = store
        .head(&obj_path)
        .await
        .with_context(|| format!("failed to stat S3 object for key '{key}'"))?;
    let reader = ObjectStoreParquetReader::new(store, obj_path).with_file_size(head.size);

    let mut builder = ParquetRecordBatchStreamBuilder::new(reader)
        .await
        .with_context(|| format!("failed to open Parquet stream for {parquet_location}"))?;

    if let Some(columns) = projection {
        let arrow_schema = builder.schema();
        let indices = columns
            .iter()
            .map(|c| {
                arrow_schema
                    .index_of(c)
                    .with_context(|| format!("column '{c}' not in segment '{parquet_location}'"))
            })
            .collect::<Result<Vec<usize>>>()?;
        let mask = ProjectionMask::roots(builder.parquet_schema(), indices);
        builder = builder.with_projection(mask);
    }

    let mut stream = builder
        .build()
        .with_context(|| format!("failed to build Parquet stream for {parquet_location}"))?;

    let mut batches = Vec::new();
    while let Some(batch) = stream.next().await {
        batches
            .push(batch.with_context(|| format!("failed to read batch from {parquet_location}"))?);
    }

    let schema = batches.first().map_or_else(
        || stream.schema().clone(),
        datafusion::arrow::array::RecordBatch::schema,
    );
    Ok((schema, batches))
}

/// Extract the object store key from an S3 URL.
///
/// Given `"s3://bucket-name/tables/foo/seg-123/data.parquet"`, returns
/// `"tables/foo/seg-123/data.parquet"`.
///
/// Returns `None` if the URL doesn't have the expected `s3://bucket/key` form.
pub fn key_from_s3_url<'a>(url: &'a str, bucket: &str) -> Option<&'a str> {
    let prefix = format!("s3://{bucket}/");
    url.strip_prefix(prefix.as_str())
}

/// Parse the bucket name from an S3 URL (`s3://bucket/...`).
#[cfg(test)]
pub fn bucket_from_s3_url(url: &str) -> Option<&str> {
    let rest = url.strip_prefix("s3://")?;
    // split('/') on any &str always yields at least one element, so next()
    // always returns Some. Use map_or to express "bucket only" vs "bucket/key".
    Some(rest.split_once('/').map_or(rest, |(bucket, _)| bucket))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Fails one part of every multipart upload and records the abort.
    #[derive(Debug, Default)]
    struct FailingParts {
        inner: InMemory,
        parts: Arc<std::sync::atomic::AtomicUsize>,
        aborted: Arc<std::sync::atomic::AtomicBool>,
    }

    #[derive(Debug)]
    struct FailingUpload {
        parts: Arc<std::sync::atomic::AtomicUsize>,
        aborted: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait::async_trait]
    impl MultipartUpload for FailingUpload {
        fn put_part(&mut self, _: object_store::PutPayload) -> object_store::UploadPart {
            let part = self.parts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async move {
                if part == 1 {
                    return Err(object_store::Error::Generic {
                        store: "failing",
                        source: "part refused".into(),
                    });
                }
                Ok(())
            })
        }

        async fn complete(&mut self) -> object_store::Result<object_store::PutResult> {
            panic!("a failed upload must not be completed")
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            self.aborted
                .store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
    }

    impl std::fmt::Display for FailingParts {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("FailingParts")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for FailingParts {
        async fn put_multipart_opts(
            &self,
            _: &ObjPath,
            _: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            Ok(Box::new(FailingUpload {
                parts: Arc::clone(&self.parts),
                aborted: Arc::clone(&self.aborted),
            }))
        }
        async fn put_opts(
            &self,
            path: &ObjPath,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(path, payload, opts).await
        }
        async fn get_opts(
            &self,
            path: &ObjPath,
            opts: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(path, opts).await
        }
        fn delete_stream(
            &self,
            paths: futures::stream::BoxStream<'static, object_store::Result<ObjPath>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<ObjPath>> {
            self.inner.delete_stream(paths)
        }
        fn list(
            &self,
            prefix: Option<&ObjPath>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &ObjPath,
            to: &ObjPath,
            opts: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, opts).await
        }
    }

    #[tokio::test]
    async fn a_failed_part_aborts_the_upload() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("big");
        std::fs::write(&file, vec![7_u8; 9 * 1024 * 1024]).unwrap();
        let store = FailingParts::default();

        let error = upload_file_in_parts(&store, &ObjPath::from("k"), &file)
            .await
            .unwrap_err();

        assert!(format!("{error:#}").contains("part refused"), "{error:#}");
        assert!(store.aborted.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[test]
    fn segment_url_format() {
        let config = ObjectStorageConfig {
            endpoint: "http://localhost:9000".to_owned(),
            bucket: "flaredb".to_owned(),
            access_key_id: "key".to_owned(),
            secret_access_key: "secret".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: true,
        };
        assert_eq!(
            config.segment_url("sessions", "seg-001"),
            "s3://flaredb/tables/sessions/seg-001/data.parquet",
            "segment URL must follow canonical format"
        );
    }

    #[test]
    fn segment_key_format() {
        let config = ObjectStorageConfig {
            endpoint: "http://localhost:9000".to_owned(),
            bucket: "flaredb".to_owned(),
            access_key_id: "key".to_owned(),
            secret_access_key: "secret".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: true,
        };
        assert_eq!(
            config.segment_key("sessions", "seg-001"),
            "tables/sessions/seg-001/data.parquet",
            "segment key must not include bucket prefix"
        );
    }

    #[test]
    fn key_from_s3_url_roundtrip() {
        let url = "s3://flaredb/tables/sessions/seg-001/data.parquet";
        assert_eq!(
            key_from_s3_url(url, "flaredb"),
            Some("tables/sessions/seg-001/data.parquet"),
            "key extraction must strip the s3://bucket/ prefix"
        );
    }

    #[test]
    fn bucket_from_s3_url_parses_correctly() {
        assert_eq!(
            bucket_from_s3_url("s3://my-bucket/some/path"),
            Some("my-bucket")
        );
    }

    #[tokio::test]
    async fn delete_object_removes_bytes_and_is_idempotent() {
        let config = ObjectStorageConfig {
            endpoint: IN_MEMORY_ENDPOINT.to_owned(),
            bucket: "flaredb-delete-test".to_owned(),
            access_key_id: "key".to_owned(),
            secret_access_key: "secret".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: true,
        };
        let key = "fixtures/delete-object/one.bin";
        put_object_bytes(&config, key, vec![1, 2, 3])
            .await
            .expect("upload");
        assert!(object_exists(&config, key).await.expect("exists"));
        delete_object(&config, key).await.expect("delete");
        assert!(!object_exists(&config, key).await.expect("exists after"));
        // Deleting a missing object is success (idempotent cleanup).
        delete_object(&config, key).await.expect("second delete");
    }

    #[test]
    fn debug_redacts_secret_access_key() {
        let config = ObjectStorageConfig {
            endpoint: "http://localhost:9000".to_owned(),
            bucket: "flaredb".to_owned(),
            access_key_id: "AKIAEXAMPLE".to_owned(),
            secret_access_key: "super-secret-value".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: true,
        };

        let rendered = format!("{config:?}");

        assert!(
            rendered.contains("[REDACTED]"),
            "Debug output must redact the secret with the [REDACTED] marker; got: {rendered}"
        );
        assert!(
            !rendered.contains("super-secret-value"),
            "Debug output must never print the secret in cleartext; got: {rendered}"
        );
        // Prove we didn't over-redact: the non-secret fields stay visible.
        assert!(
            rendered.contains("flaredb"),
            "Debug output must still show the bucket; got: {rendered}"
        );
        assert!(
            rendered.contains("http://localhost:9000"),
            "Debug output must still show the endpoint; got: {rendered}"
        );
        assert!(
            rendered.contains("AKIAEXAMPLE"),
            "Debug output must still show the access_key_id; got: {rendered}"
        );
    }
}
