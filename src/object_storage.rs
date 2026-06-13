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

use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt};

// ─── Config ─────────────────────────────────────────────────────────────────

/// Configuration for S3-compatible object storage.
///
/// All fields must be valid at construction time; there is no lazy validation.
/// Build this from CLI args (see `cli.rs`) when `s3_endpoint` and `s3_bucket`
/// are both set.
#[derive(Debug, Clone)]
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

impl ObjectStorageConfig {
    /// Full S3 URL for a segment's Parquet file.
    ///
    /// Format: `s3://{bucket}/tables/{table_name}/{segment_id}/data.parquet`
    pub fn segment_url(&self, table_name: &str, segment_id: &str) -> String {
        format!(
            "s3://{}/tables/{table_name}/{segment_id}/data.parquet",
            self.bucket
        )
    }

    /// Object store key (path within the bucket) for a segment's Parquet file.
    ///
    /// Format: `tables/{table_name}/{segment_id}/data.parquet`
    pub fn segment_key(&self, table_name: &str, segment_id: &str) -> String {
        format!("tables/{table_name}/{segment_id}/data.parquet")
    }
}

// ─── Store builder ──────────────────────────────────────────────────────────

/// Build an `AmazonS3` object store from the given config.
///
/// Returns an `Arc<dyn ObjectStore>` ready for use with `DataFusion` or direct
/// `put`/`get` calls.
pub fn build_object_store(config: &ObjectStorageConfig) -> Result<Arc<dyn ObjectStore>> {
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
/// For files larger than a few hundred MB consider multipart upload in a future
/// ticket; Parquet segments are typically well under that threshold.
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

// ─── Download ───────────────────────────────────────────────────────────────

/// Download an S3 object to a local path.
///
/// Reads the entire object into memory, then writes it to `dest_path`. Used
/// by the compaction path, which needs a local copy of the Parquet file to
/// read and rewrite it.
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
}
