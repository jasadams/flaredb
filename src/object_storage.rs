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
use object_store::{ObjectStore, ObjectStoreExt};

// ─── Config ─────────────────────────────────────────────────────────────────

/// Configuration for S3-compatible object storage.
///
/// All fields must be valid at construction time; there is no lazy validation.
/// Build this from CLI args (see `cli.rs`) when `s3_endpoint` and `s3_bucket`
/// are both set.
#[derive(Clone)]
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
/// cleartext. This config is threaded through `CompactionContext`,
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

    /// Full S3 URL for a *versioned* compacted Parquet file.
    ///
    /// Compaction writes the rewritten segment to a fresh, unique key instead of
    /// overwriting the live object in place (FLA-117). In-flight readers that
    /// planned against the previous URL keep reading the old object until the
    /// deferred-delete grace period elapses, so an in-place overwrite would
    /// truncate the object out from under them mid-scan.
    ///
    /// Format:
    /// `s3://{bucket}/tables/{table_name}/{segment_id}/data-{version}.parquet`
    pub fn segment_url_versioned(
        &self,
        table_name: &str,
        segment_id: &str,
        version: &str,
    ) -> String {
        format!(
            "s3://{}/{}",
            self.bucket,
            self.segment_key_versioned(table_name, segment_id, version)
        )
    }

    /// Object store key for a *versioned* compacted Parquet file.
    ///
    /// Format: `tables/{table_name}/{segment_id}/data-{version}.parquet`
    pub fn segment_key_versioned(
        &self,
        table_name: &str,
        segment_id: &str,
        version: &str,
    ) -> String {
        format!("tables/{table_name}/{segment_id}/data-{version}.parquet")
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
/// Download an index artifact through fixed-size admitted ranges. Storage owns
/// the transfer; the caller atomically publishes the completed local file.
pub(crate) async fn download_index_admitted(
    config: &ObjectStorageConfig,
    key: &str,
    destination: &Path,
    pool: Option<Arc<crate::cache_memory_pool::SharedCacheMemoryPool>>,
) -> Result<()> {
    let store = build_object_store(config)?;
    let path = ObjPath::from(key);
    let size = store.head(&path).await?.size;
    let output = std::fs::File::create(destination)?;
    let mut offset = 0u64;
    while offset < size {
        let end = offset.saturating_add(256 * 1024).min(size);
        let length = usize::try_from(end - offset)?;
        let charge = pool
            .as_ref()
            .map(|pool| {
                pool.try_reserve(
                    crate::cache_memory_pool::WorkerMemoryKind::QueryScratch,
                    length,
                )
            })
            .transpose()?;
        let bytes = store.get_range(&path, offset..end).await?;
        anyhow::ensure!(bytes.len() == length, "truncated index artifact range");
        let mut file = output.try_clone()?;
        // The blocking job owns both bytes and charge if its async waiter is
        // canceled; std write_all borrows Bytes without Tokio's extra copy.
        tokio::task::spawn_blocking(move || -> Result<()> {
            use std::io::Write as _;
            file.write_all(&bytes)?;
            drop(bytes);
            drop(charge);
            Ok(())
        })
        .await
        .context("index artifact writer task failed")??;
        offset = end;
    }
    Ok(())
}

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

/// Download into a caller-admitted, bounded allocation.
///
/// # Errors
/// Download failure or a body larger than the declared capacity.
pub async fn get_object_bytes_bounded(
    config: &ObjectStorageConfig,
    key: &str,
    capacity: usize,
) -> Result<Vec<u8>> {
    use futures::TryStreamExt;

    let store = build_object_store(config)?;
    let result = store.get(&ObjPath::from(key)).await?;
    anyhow::ensure!(
        result.meta.size <= capacity as u64,
        "object '{key}' exceeds admitted {capacity} byte capacity"
    );
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(capacity)?;
    let mut stream = result.into_stream();
    while let Some(chunk) = stream.try_next().await? {
        anyhow::ensure!(
            chunk.len() <= capacity - bytes.len(),
            "object '{key}' grew beyond admitted {capacity} byte capacity"
        );
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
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

/// Delete an object from storage at the given key. Used to clean up segments
/// (e.g. after compaction supersedes one, or by tests tearing down fixtures).
pub async fn delete_object(config: &ObjectStorageConfig, key: &str) -> Result<()> {
    let store = build_object_store(config)?;
    store
        .delete(&ObjPath::from(key))
        .await
        .with_context(|| format!("failed to delete S3 key '{key}'"))?;
    Ok(())
}

/// Delete every object whose key starts with `key_prefix`; returns the count.
///
/// A raw byte-prefix sweep used by the real-MinIO integration test to remove
/// its fixtures (including any left by an earlier interrupted run) without
/// touching unrelated data.
///
/// `object_store::list` matches whole path *segments* (`tables/foo` is not a
/// prefix of `tables/foobar/x`), so a partial-segment prefix like
/// `tables/fla108_` would list nothing. We therefore list from the last
/// complete segment of the prefix and apply the raw byte-prefix filter in code,
/// which both finds partial-segment matches and guarantees only matching keys
/// are deleted.
pub async fn delete_prefix(config: &ObjectStorageConfig, key_prefix: &str) -> Result<usize> {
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
/// filter in code (same technique as [`delete_prefix`]).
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

// ─── Download ───────────────────────────────────────────────────────────────

/// Download an S3 object to a local path.
///
/// Reads the entire object into memory, then writes it to `dest_path`. Used
/// by the compaction path, which needs a local copy of the Parquet file to
/// read and rewrite it. Like the upload path, this buffers the whole object in
/// memory and so carries the same OOM risk for very large segments.
///
/// TODO(FLA-116): use multipart download for large segments to avoid buffering
/// the whole object in memory.
pub async fn download_from_object_store(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    dest_path: &Path,
) -> Result<()> {
    let obj_path = ObjPath::from(key);
    let result = store
        .get(&obj_path)
        .await
        .with_context(|| format!("failed to fetch S3 key '{key}'"))?;
    let bytes = result
        .bytes()
        .await
        .with_context(|| format!("failed to read S3 response body for key '{key}'"))?;
    tokio::fs::write(dest_path, bytes).await.with_context(|| {
        format!(
            "failed to write downloaded object to: {}",
            dest_path.display()
        )
    })?;
    Ok(())
}

// ─── Streaming reads (no local persistence) ─────────────────────────────────

/// Load only the Parquet footer metadata for an S3-backed segment, via a ranged
/// object-store read (no full download, nothing written to disk).
///
/// Used by the scan path to build a validity-bitmap [`ParquetAccessPlan`] (which
/// needs per-row-group row counts) without materializing the segment locally.
///
/// The footer offset is derived from the object's REAL size via a `store.head()`
/// — NOT from the catalog-recorded `size_bytes`. Compaction and the bloom-filter
/// rewrite both replace an S3 segment in place at the same key with a
/// different-sized object, and the catalog `size_bytes` can drift from the live
/// object (FLA-120). Issuing the footer suffix range from a stale size reads past
/// EOF (HTTP 416) or parses the wrong trailing bytes. Heading the object for its
/// live size makes the footer read self-healing regardless of catalog drift. This
/// matches [`read_record_batches`], which already heads for the true size.
pub async fn load_parquet_metadata(
    config: &ObjectStorageConfig,
    parquet_location: &str,
) -> Result<Arc<parquet::file::metadata::ParquetMetaData>> {
    let store = build_object_store(config)?;
    let key = key_from_s3_url(parquet_location, &config.bucket)
        .with_context(|| format!("malformed S3 parquet_location URL: {parquet_location}"))?;
    let obj_path = ObjPath::from(key);
    let head = store
        .head(&obj_path)
        .await
        .with_context(|| format!("failed to stat S3 object for {parquet_location}"))?;
    let mut reader = crate::parquet_object_reader::ObjectStoreParquetReader::new(store, obj_path)
        .with_file_size(head.size);
    let metadata = parquet::file::metadata::ParquetMetaDataReader::new()
        .load_and_finish(&mut reader, head.size)
        .await
        .with_context(|| format!("failed to load Parquet metadata from {parquet_location}"))?;
    Ok(Arc::new(metadata))
}

/// Stream an S3-backed segment's record batches into memory, optionally
/// projecting to a subset of columns.
///
/// Reads ranges from object storage via the async Parquet reader — no local
/// file is ever written. Used by the background indexer (full read to rebuild an
/// index) and startup PK-index recovery (PK-column projection). Returns the
/// (possibly projected) Arrow schema alongside the batches.
pub type ProjectedBatchStream = std::pin::Pin<
    Box<dyn futures::Stream<Item = Result<datafusion::arrow::array::RecordBatch>> + Send>,
>;

/// Keep one projected Arrow batch live at a time during durable PK rebuild.
pub async fn stream_record_batches(
    config: &ObjectStorageConfig,
    parquet_location: &str,
    projection: Option<&[String]>,
) -> Result<(
    datafusion::arrow::datatypes::SchemaRef,
    ProjectedBatchStream,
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

    let stream = builder
        .with_batch_size(1024)
        .build()
        .with_context(|| format!("failed to build Parquet stream for {parquet_location}"))?;

    let schema = stream.schema().clone();
    Ok((
        schema,
        Box::pin(stream.map(|batch| batch.map_err(Into::into))),
    ))
}

pub async fn read_record_batches(
    config: &ObjectStorageConfig,
    parquet_location: &str,
    projection: Option<&[String]>,
) -> Result<(
    datafusion::arrow::datatypes::SchemaRef,
    Vec<datafusion::arrow::array::RecordBatch>,
)> {
    use futures::TryStreamExt;
    let (schema, stream) = stream_record_batches(config, parquet_location, projection).await?;
    Ok((schema, stream.try_collect().await?))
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
    fn segment_url_versioned_format() {
        let config = ObjectStorageConfig {
            endpoint: "http://localhost:9000".to_owned(),
            bucket: "flaredb".to_owned(),
            access_key_id: "key".to_owned(),
            secret_access_key: "secret".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: true,
        };
        assert_eq!(
            config.segment_url_versioned("sessions", "seg-001", "abc123"),
            "s3://flaredb/tables/sessions/seg-001/data-abc123.parquet",
            "versioned segment URL must embed the version in the filename"
        );
        assert_eq!(
            config.segment_key_versioned("sessions", "seg-001", "abc123"),
            "tables/sessions/seg-001/data-abc123.parquet",
            "versioned segment key must not include the bucket prefix"
        );
        // The versioned key/url MUST differ from the canonical (initial-flush)
        // key/url so the compaction overwrite never collides with the live
        // object an in-flight reader still holds (FLA-117).
        assert_ne!(
            config.segment_url_versioned("sessions", "seg-001", "abc123"),
            config.segment_url("sessions", "seg-001"),
            "versioned URL must differ from the canonical initial-flush URL"
        );
        // The read path strips s3://bucket/ from whatever URL the catalog stores,
        // so a versioned URL round-trips to its versioned key transparently.
        assert_eq!(
            key_from_s3_url(
                &config.segment_url_versioned("sessions", "seg-001", "abc123"),
                "flaredb"
            ),
            Some("tables/sessions/seg-001/data-abc123.parquet"),
            "versioned URL must round-trip back to the versioned key"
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
