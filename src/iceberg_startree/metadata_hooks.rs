// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Configured Iceberg footer reads through the worker's shared metadata cache.
//!
//! Iceberg manifests identify immutable data/delete file locations. Path and size
//! are sufficient only under that storage contract; this adapter does not assert
//! that arbitrary mutable object-store URLs identify immutable generations.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use iceberg::arrow::ParquetReadContext;
use iceberg::io::FileIO;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::file::metadata::ParquetMetaData;
use sha2::{Digest, Sha256};

use crate::parquet_metadata_cache::ParquetMetadataCache;

/// Opaque authority/configuration digest for Iceberg range and cache access.
///
/// Filesystem and `OpenDAL` remote authorities remain stable across catalog reloads.
/// Memory and unknown/custom factories additionally include their process-local
/// `FileIO` identity, preventing identical configurations from aliasing isolated
/// stores. Serialized properties (including credentials) are never logged or
/// retained by the returned digest.
///
/// # Errors
/// Returns an error when the storage factory/configuration cannot be serialized.
pub fn file_io_authority(file_io: &FileIO, path: &str) -> iceberg::Result<String> {
    let serialized = file_io.serialize_all()?;
    let value: serde_json::Value = serde_json::from_slice(&serialized)?;
    let factory = value.get("factory");
    let factory_type = factory
        .and_then(|factory| factory.get("type"))
        .and_then(serde_json::Value::as_str);
    let stable = matches!(
        factory_type,
        Some("LocalFsStorageFactory" | "OpenDalStorageFactory" | "OpenDalResolvingStorageFactory")
    );
    let instance_scoped =
        !stable || path.starts_with("memory:") || factory.is_some_and(contains_memory_factory);
    let mut hash = Sha256::new();
    hash.update(b"iceberg-file-io-v1");
    hash_canonical_json(&mut hash, &value);
    if instance_scoped {
        hash.update(file_io.cache_identity().to_le_bytes());
    }
    Ok(format!("iceberg:{:x}", hash.finalize()))
}

/// Endpoint routing environment is immutable for the lifetime of worker hooks.
/// Only routing values are captured; credential rotation does not split leases.
#[derive(Clone, Default)]
pub struct StorageRoutingEnvironment {
    endpoint: Option<String>,
    region: Option<String>,
}

impl std::fmt::Debug for StorageRoutingEnvironment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StorageRoutingEnvironment")
            .finish_non_exhaustive()
    }
}

impl StorageRoutingEnvironment {
    #[must_use]
    pub fn capture() -> Self {
        Self {
            endpoint: ["AWS_ENDPOINT_URL", "AWS_ENDPOINT", "AWS_S3_ENDPOINT"]
                .into_iter()
                .find_map(|key| std::env::var(key).ok()),
            region: ["AWS_REGION", "AWS_DEFAULT_REGION"]
                .into_iter()
                .find_map(|key| std::env::var(key).ok()),
        }
    }
}

/// Physical-store retirement identity, independent of credentials and cache policy.
/// # Errors
/// Rejects unsupported endpoint forms without retaining endpoint secrets.
pub fn file_io_retirement_key(file_io: &FileIO, path: &str) -> iceberg::Result<String> {
    file_io_retirement_key_with_routing(file_io, path, &StorageRoutingEnvironment::capture())
}

pub(crate) fn file_io_retirement_key_with_routing(
    file_io: &FileIO,
    path: &str,
    routing: &StorageRoutingEnvironment,
) -> iceberg::Result<String> {
    let value: serde_json::Value = serde_json::from_slice(&file_io.serialize_all()?)?;
    let factory = value.get("factory");
    let recognized = factory
        .and_then(|value| value.get("type"))
        .and_then(serde_json::Value::as_str)
        .is_some_and(|name| {
            matches!(
                name,
                "OpenDalStorageFactory" | "OpenDalResolvingStorageFactory"
            )
        });
    let authority =
        if recognized && is_s3_location(path) && !factory.is_some_and(contains_memory_factory) {
            s3_store_authority(file_io.config().props(), path, routing)?
        } else {
            format!("iceberg-instance:{}", file_io.cache_identity())
        };
    let location = path
        .strip_prefix("s3a://")
        .or_else(|| path.strip_prefix("s3n://"))
        .map_or_else(|| path.to_owned(), |suffix| format!("s3://{suffix}"));
    Ok(crate::file_lifetime::scoped_remote_key(
        &authority, &location,
    ))
}

pub(crate) fn is_s3_location(path: &str) -> bool {
    ["s3://", "s3a://", "s3n://"]
        .into_iter()
        .any(|prefix| path.starts_with(prefix))
}

fn s3_store_authority(
    props: &std::collections::HashMap<String, String>,
    path: &str,
    routing: &StorageRoutingEnvironment,
) -> iceberg::Result<String> {
    let disabled = props.get("s3.disable-config-load").is_some_and(|value| {
        matches!(
            value.to_ascii_lowercase().as_str(),
            "true" | "t" | "1" | "on"
        )
    });
    let endpoint = props
        .get("s3.endpoint")
        .cloned()
        .or_else(|| (!disabled).then(|| routing.endpoint.clone()).flatten());
    let region = props
        .get("client.region")
        .or_else(|| props.get("s3.region"))
        .cloned()
        .or_else(|| routing.region.clone());
    let mut endpoint = endpoint.unwrap_or_else(|| "https://s3.amazonaws.com".to_owned());
    if !endpoint.contains("://") {
        endpoint = format!("https://{endpoint}");
    }
    let mut url =
        url::Url::parse(&endpoint).map_err(|_| iceberg_error("invalid storage endpoint"))?;
    let bucket = url::Url::parse(path)
        .ok()
        .and_then(|url| url.host_str().map(str::to_owned));
    if let (Some(bucket), Some(host)) = (bucket, url.host_str().map(str::to_owned))
        && let Some(base) = host.strip_prefix(&format!("{bucket}."))
    {
        url.set_host(Some(base))
            .map_err(|_| iceberg_error("invalid storage endpoint"))?;
    }
    let endpoint = url.as_str().trim_end_matches('/');
    let effective = if endpoint == "https://s3.amazonaws.com" {
        format!(
            "https://s3.{}.amazonaws.com",
            region
                .as_deref()
                .ok_or_else(|| iceberg_error("storage region is missing"))?
        )
    } else {
        endpoint.to_owned()
    };
    crate::file_lifetime::remote_store_authority(&effective).map_err(iceberg_error)
}

fn iceberg_error(error: impl std::fmt::Display) -> iceberg::Error {
    iceberg::Error::new(iceberg::ErrorKind::Unexpected, error.to_string())
}

fn contains_memory_factory(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::String(value) => {
            matches!(value.as_str(), "Memory" | "MemoryStorageFactory")
        }
        serde_json::Value::Object(values) => values
            .iter()
            .any(|(key, value)| key == "Memory" || contains_memory_factory(value)),
        serde_json::Value::Array(values) => values.iter().any(contains_memory_factory),
        _ => false,
    }
}

// Sorted keys make identity independent of HashMap property insertion order.
// Length-delimited keys and explicit JSON delimiters prevent concatenation aliases.
fn hash_canonical_json(hash: &mut Sha256, value: &serde_json::Value) {
    match value {
        serde_json::Value::Object(values) => {
            hash.update(b"{");
            let mut keys: Vec<_> = values.keys().collect();
            keys.sort_unstable();
            for key in keys {
                hash.update(key.len().to_le_bytes());
                hash.update(key.as_bytes());
                hash_canonical_json(hash, &values[key]);
                hash.update(b",");
            }
            hash.update(b"}");
        }
        serde_json::Value::Array(values) => {
            hash.update(b"[");
            for value in values {
                hash_canonical_json(hash, value);
                hash.update(b",");
            }
            hash.update(b"]");
        }
        value => hash.update(value.to_string().as_bytes()),
    }
}

/// Wrap a configured reader while preserving its range reads and metadata options.
///
/// Encrypted contexts bypass metadata caching. The wrapper also checks supplied
/// decryption options on every metadata request, before fingerprinting options.
/// Every configured S3 reader acquires a process-local lease off Tokio before
/// its first metadata/range access, including cache hits and encrypted bypass.
/// The reader owns the lease until drop or stream cancellation.
///
/// # Errors
/// Propagates authority fingerprint errors.
pub fn wrap_reader(
    cache: Arc<ParquetMetadataCache>,
    context: ParquetReadContext,
    reader: Box<dyn AsyncFileReader>,
) -> iceberg::Result<Box<dyn AsyncFileReader>> {
    wrap_reader_with_routing(
        cache,
        context,
        reader,
        &StorageRoutingEnvironment::capture(),
    )
}

pub(crate) fn wrap_reader_with_routing(
    cache: Arc<ParquetMetadataCache>,
    context: ParquetReadContext,
    reader: Box<dyn AsyncFileReader>,
    routing: &StorageRoutingEnvironment,
) -> iceberg::Result<Box<dyn AsyncFileReader>> {
    let remote_location = if is_s3_location(&context.path) {
        Some(file_io_retirement_key_with_routing(
            &context.file_io,
            &context.path,
            routing,
        )?)
    } else {
        None
    };
    let reader = wrap_metadata_reader(cache, context, reader)?;
    Ok(match remote_location {
        Some(location) => Box::new(LeasedIcebergReader {
            reader,
            location,
            lease: None,
        }),
        None => reader,
    })
}

fn wrap_metadata_reader(
    cache: Arc<ParquetMetadataCache>,
    context: ParquetReadContext,
    reader: Box<dyn AsyncFileReader>,
) -> iceberg::Result<Box<dyn AsyncFileReader>> {
    let reader = if let Some(pool) = cache.memory_pool().map_err(iceberg_error)? {
        Box::new(
            crate::parquet_admitted_reader::AdmittedParquetReader::new(
                reader,
                pool,
                context.file_size,
                parquet::file::metadata::PageIndexPolicy::from(context.preload_column_index),
                parquet::file::metadata::PageIndexPolicy::from(context.preload_offset_index),
            )
            .map_err(iceberg_error)?,
        ) as Box<dyn AsyncFileReader>
    } else {
        reader
    };
    if context.encrypted {
        return Ok(reader);
    }
    let authority = file_io_authority(&context.file_io, &context.path)?;
    let mut hash = Sha256::new();
    hash.update(authority.as_bytes());
    hash.update(context.path.len().to_le_bytes());
    hash.update(context.path.into_bytes());
    hash.update(context.file_size.to_le_bytes());
    hash.update(
        format!(
            "{:?}|{}|{}|{}",
            context.metadata_size_hint,
            context.preload_column_index,
            context.preload_offset_index,
            context.preload_page_index
        )
        .as_bytes(),
    );
    Ok(Box::new(CachedIcebergReader {
        reader,
        cache,
        identity: format!("{:x}", hash.finalize()),
    }))
}

/// Process-local protection against native S3 retirement, independently of
/// footer/decoded eligibility. External Iceberg GC remains outside this lease.
struct LeasedIcebergReader {
    reader: Box<dyn AsyncFileReader>,
    location: String,
    lease: Option<Arc<crate::file_lifetime::FileLease>>,
}

impl LeasedIcebergReader {
    async fn ensure_lease(&mut self) -> parquet::errors::Result<()> {
        if self.lease.is_none() {
            let location = self.location.clone();
            let lease = tokio::task::spawn_blocking(move || {
                crate::file_lifetime::acquire_remote(&location)
            })
            .await
            .map_err(|error| {
                parquet::errors::ParquetError::General(format!(
                    "remote Iceberg lease worker: {error}"
                ))
            })?
            .map_err(|error| {
                parquet::errors::ParquetError::General(format!(
                    "remote Iceberg lease acquisition: {error}"
                ))
            })?;
            self.lease = Some(lease);
        }
        Ok(())
    }
}

impl AsyncFileReader for LeasedIcebergReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        Box::pin(async move {
            self.ensure_lease().await?;
            self.reader.get_bytes(range).await
        })
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
        Box::pin(async move {
            self.ensure_lease().await?;
            self.reader.get_byte_ranges(ranges).await
        })
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        Box::pin(async move {
            self.ensure_lease().await?;
            self.reader.get_metadata(options).await
        })
    }
}

struct CachedIcebergReader {
    reader: Box<dyn AsyncFileReader>,
    cache: Arc<ParquetMetadataCache>,
    identity: String,
}

impl AsyncFileReader for CachedIcebergReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        self.reader.get_bytes(range)
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
        self.reader.get_byte_ranges(ranges)
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        if options.is_some_and(|options| options.file_decryption_properties().is_some()) {
            return self.reader.get_metadata(options);
        }
        // ArrowReaderOptions has private schema/virtual-column fields. Its complete
        // Debug representation includes them plus metadata decoding/index policy.
        // Hash it only after encryption bypass, directly through a formatting
        // sink so a large schema never creates a temporary string.
        let mut hash = Sha256::new();
        hash.update(self.identity.as_bytes());
        if crate::parquet_memory::hash_debug(&mut hash, &options).is_err() {
            return Box::pin(async {
                Err(parquet::errors::ParquetError::General(
                    "hash reader metadata options".into(),
                ))
            });
        }
        let key = format!("{:x}", hash.finalize());
        let cache = &self.cache;
        let reader = &mut self.reader;
        Box::pin(async move {
            cache
                .get_or_load_reader(&key, || reader.get_metadata(options))
                .await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use datafusion::arrow::array::{Int32Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use iceberg::io::{FileIOBuilder, LocalFsStorageFactory};
    use parquet::arrow::ArrowWriter;
    use parquet::file::reader::{FileReader, SerializedFileReader};

    struct ConfiguredReader {
        metadata: Arc<ParquetMetaData>,
        loads: Arc<AtomicUsize>,
        observed_options: Arc<Mutex<Vec<String>>>,
    }

    use std::sync::Mutex;

    impl AsyncFileReader for ConfiguredReader {
        fn get_bytes(
            &mut self,
            range: Range<u64>,
        ) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
            Box::pin(async move { Ok(Bytes::from(format!("configured:{range:?}"))) })
        }

        fn get_byte_ranges(
            &mut self,
            _ranges: Vec<Range<u64>>,
        ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
            Box::pin(async { Ok(vec![Bytes::from_static(b"configured-multi-range")]) })
        }

        fn get_metadata<'a>(
            &'a mut self,
            options: Option<&'a ArrowReaderOptions>,
        ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
            self.loads.fetch_add(1, Ordering::Relaxed);
            self.observed_options
                .lock()
                .expect("observed options")
                .push(format!("{options:?}"));
            let metadata = self.metadata.clone();
            Box::pin(async move { Ok(metadata) })
        }
    }

    fn metadata() -> Arc<ParquetMetaData> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![7, 9]))])
                .expect("physical batch");
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).expect("writer");
        writer.write(&batch).expect("write physical rows");
        let bytes = writer.into_inner().expect("finish parquet");
        Arc::new(
            SerializedFileReader::new(Bytes::from(bytes))
                .expect("parse metadata")
                .metadata()
                .clone(),
        )
    }

    fn context() -> ParquetReadContext {
        ParquetReadContext {
            file_io: FileIO::new_with_fs(),
            path: "file:///immutable/snapshot/data.parquet".to_owned(),
            file_size: 100,
            encrypted: false,
            metadata_size_hint: Some(512),
            preload_column_index: true,
            preload_offset_index: true,
            preload_page_index: false,
        }
    }

    fn reader(
        loads: &Arc<AtomicUsize>,
        options: &Arc<Mutex<Vec<String>>>,
    ) -> Box<dyn AsyncFileReader> {
        Box::new(ConfiguredReader {
            metadata: metadata(),
            loads: loads.clone(),
            observed_options: options.clone(),
        })
    }

    #[test]
    fn authority_is_stable_for_config_reload_but_isolates_memory_and_credentials() {
        let first = FileIOBuilder::new(Arc::new(LocalFsStorageFactory))
            .with_prop("endpoint", "storage")
            .with_prop("credential", "secret-a")
            .build();
        let reordered = FileIOBuilder::new(Arc::new(LocalFsStorageFactory))
            .with_prop("credential", "secret-a")
            .with_prop("endpoint", "storage")
            .build();
        let changed = FileIOBuilder::new(Arc::new(LocalFsStorageFactory))
            .with_prop("endpoint", "storage")
            .with_prop("credential", "secret-b")
            .build();
        let identity = file_io_authority(&first, "file:///data").expect("authority");
        assert_eq!(
            identity,
            file_io_authority(&reordered, "file:///data").expect("reloaded authority")
        );
        assert_ne!(
            identity,
            file_io_authority(&changed, "file:///data").expect("different authorization")
        );
        assert!(!identity.contains("secret"));
        let memory = FileIO::new_with_memory();
        assert_eq!(
            file_io_authority(&memory, "memory:///data").expect("memory authority"),
            file_io_authority(&memory.clone(), "memory:///data").expect("clone authority")
        );
        assert_ne!(
            file_io_authority(&memory, "memory:///data").expect("memory authority"),
            file_io_authority(&FileIO::new_with_memory(), "memory:///data")
                .expect("separate store")
        );
    }

    #[tokio::test]
    async fn configured_footer_cache_preserves_ranges_options_and_policy() {
        let cache = Arc::new(ParquetMetadataCache::new(8));
        let loads = Arc::new(AtomicUsize::new(0));
        let observed = Arc::new(Mutex::new(Vec::new()));
        let ctx = context();
        let options = ArrowReaderOptions::new()
            .with_column_index_policy(parquet::file::metadata::PageIndexPolicy::Required);
        let mut first = wrap_reader(cache.clone(), ctx.clone(), reader(&loads, &observed))
            .expect("wrap configured reader");
        assert_eq!(
            first.get_bytes(3..7).await.expect("range"),
            Bytes::from_static(b"configured:3..7")
        );
        assert_eq!(
            first
                .get_byte_ranges(vec![1..2, 4..6])
                .await
                .expect("ranges"),
            vec![Bytes::from_static(b"configured-multi-range")]
        );
        let cold = first
            .get_metadata(Some(&options))
            .await
            .expect("configured footer");
        let mut warm = wrap_reader(cache.clone(), ctx.clone(), reader(&loads, &observed))
            .expect("second configured reader");
        let hit = warm
            .get_metadata(Some(&options))
            .await
            .expect("warm footer");
        assert!(Arc::ptr_eq(&cold, &hit));
        assert_eq!(loads.load(Ordering::Relaxed), 1);
        assert_eq!(
            observed.lock().expect("observed options")[0],
            format!("{:?}", Some(&options))
        );
        let schema = Arc::new(Schema::new(vec![Field::new(
            "renamed",
            DataType::Int32,
            false,
        )]));
        let override_options = options.clone().with_schema(schema);
        warm.get_metadata(Some(&override_options))
            .await
            .expect("schema override key differs");
        let mut changed_policy = ctx;
        changed_policy.preload_page_index = true;
        let mut page_reader = wrap_reader(cache.clone(), changed_policy, reader(&loads, &observed))
            .expect("page indexed reader");
        page_reader
            .get_metadata(Some(&options))
            .await
            .expect("different page index policy");
        assert_eq!(loads.load(Ordering::Relaxed), 3);
        assert_eq!(cache.miss_count(), 3);
        assert_eq!(cache.entry_count(), 3);
    }

    #[tokio::test]
    async fn encrypted_reader_context_and_decryption_options_bypass_shared_footer_cache() {
        let cache = Arc::new(ParquetMetadataCache::new(8));
        let loads = Arc::new(AtomicUsize::new(0));
        let observed = Arc::new(Mutex::new(Vec::new()));
        let mut encrypted = context();
        encrypted.encrypted = true;
        let mut reader = wrap_reader(cache.clone(), encrypted, reader(&loads, &observed))
            .expect("encrypted reader bypass");
        reader
            .get_metadata(None)
            .await
            .expect("encrypted context first load");
        reader
            .get_metadata(None)
            .await
            .expect("encrypted context second load");
        assert_eq!(cache.entry_count(), 0);
        let mut plain = wrap_reader(
            cache.clone(),
            context(),
            Box::new(ConfiguredReader {
                metadata: metadata(),
                loads: loads.clone(),
                observed_options: observed.clone(),
            }),
        )
        .expect("plain context");
        let decryption =
            parquet::encryption::decrypt::FileDecryptionProperties::builder(vec![0; 16])
                .build()
                .expect("decryption properties");
        let options = ArrowReaderOptions::new().with_file_decryption_properties(decryption);
        plain
            .get_metadata(Some(&options))
            .await
            .expect("explicit decryption first load");
        plain
            .get_metadata(Some(&options))
            .await
            .expect("explicit decryption second load");
        assert_eq!(loads.load(Ordering::Relaxed), 4);
        assert_eq!(cache.entry_count(), 0);
        assert_eq!(cache.miss_count(), 0);
    }

    async fn remote_parquet_fixture(
        encrypted: bool,
    ) -> (
        ParquetReadContext,
        Arc<dyn object_store::ObjectStore>,
        object_store::path::Path,
        ArrowReaderOptions,
    ) {
        use object_store::ObjectStoreExt as _;
        use parquet::file::properties::WriterProperties;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![7, 9, 11, 13]))],
        )
        .expect("physical batch");
        let mut properties = WriterProperties::builder();
        let mut options = ArrowReaderOptions::new();
        if encrypted {
            let key = vec![0; 16];
            let encryption =
                parquet::encryption::encrypt::FileEncryptionProperties::builder(key.clone())
                    .build()
                    .expect("encryption properties");
            properties = properties.with_file_encryption_properties(encryption);
            let decryption = parquet::encryption::decrypt::FileDecryptionProperties::builder(key)
                .build()
                .expect("decryption properties");
            options = options.with_file_decryption_properties(decryption);
        }
        let mut writer =
            ArrowWriter::try_new(Vec::new(), schema, Some(properties.build())).expect("writer");
        writer.write(&batch).expect("write physical rows");
        let bytes = Bytes::from(writer.into_inner().expect("finish parquet"));
        let mut ctx = context();
        ctx.path = format!(
            "s3://iceberg-reader-leases/{}/data.parquet",
            uuid::Uuid::new_v4()
        );
        ctx.file_size = bytes.len() as u64;
        ctx.encrypted = encrypted;
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let path = object_store::path::Path::from("data.parquet");
        store
            .put(&path, bytes.into())
            .await
            .expect("immutable object fixture");
        (ctx, store, path, options)
    }

    fn remote_fixture_reader(
        store: &Arc<dyn object_store::ObjectStore>,
        path: &object_store::path::Path,
        size: u64,
    ) -> Box<dyn AsyncFileReader> {
        Box::new(
            crate::parquet_object_reader::ObjectStoreParquetReader::new(
                store.clone(),
                path.clone(),
            )
            .with_file_size(size),
        )
    }

    async fn retirement_allowed(location: &str) -> bool {
        let location = location.to_owned();
        tokio::task::spawn_blocking(move || crate::file_lifetime::try_retire_remote(&location))
            .await
            .expect("retirement worker")
            .expect("retirement state")
    }

    async fn finish_retirement(location: &str) {
        let location = location.to_owned();
        tokio::task::spawn_blocking(move || {
            crate::file_lifetime::finish_remote_retirement(&location)
        })
        .await
        .expect("retirement worker")
        .expect("release retirement marker");
    }

    #[test]
    fn retirement_authority_resolves_routing_without_credentials_or_environment_mutation() {
        use std::collections::HashMap;
        let path = "s3://bucket/snapshot/data.parquet";
        let routing = StorageRoutingEnvironment {
            endpoint: Some("http://bucket.STORE.example:80/".to_owned()),
            region: Some("cn-north-1".to_owned()),
        };
        let mut props = HashMap::new();
        assert_eq!(
            s3_store_authority(&props, path, &routing).unwrap(),
            "http://store.example"
        );
        props.insert(
            "s3.endpoint".to_owned(),
            "https://other.example/".to_owned(),
        );
        assert_eq!(
            s3_store_authority(&props, path, &routing).unwrap(),
            "https://other.example"
        );
        props.remove("s3.endpoint");
        props.insert("s3.disable-config-load".to_owned(), "true".to_owned());
        assert_eq!(
            s3_store_authority(&props, path, &routing).unwrap(),
            "aws:s3:aws"
        );
        let gov_routing = StorageRoutingEnvironment {
            endpoint: None,
            region: Some("us-gov-west-1".to_owned()),
        };
        assert_eq!(
            s3_store_authority(&props, path, &gov_routing).unwrap(),
            "aws:s3:aws-us-gov"
        );
        props.insert("client.region".to_owned(), "us-gov-west-1".to_owned());
        assert_eq!(
            s3_store_authority(&props, path, &routing).unwrap(),
            "aws:s3:aws-us-gov"
        );
        for endpoint in [
            "https://s3.amazonaws.com",
            "s3.amazonaws.com:443/",
            "https://bucket.s3.amazonaws.com/",
        ] {
            props.insert("s3.endpoint".to_owned(), endpoint.to_owned());
            assert_eq!(
                s3_store_authority(&props, path, &routing).unwrap(),
                "aws:s3:aws-us-gov"
            );
        }
        props.insert("s3.endpoint".to_owned(), "store.example:443".to_owned());
        assert_eq!(
            s3_store_authority(&props, path, &routing).unwrap(),
            "https://store.example"
        );
    }

    #[tokio::test]
    async fn configured_readers_join_native_retirement_only_for_same_physical_endpoint() {
        use iceberg_storage_opendal::OpenDalStorageFactory;
        let make = |endpoint: &str, credential: &str| {
            FileIOBuilder::new(Arc::new(OpenDalStorageFactory::S3 {
                customized_credential_load: None,
            }))
            .with_prop("s3.endpoint", endpoint)
            .with_prop("s3.access-key-id", credential)
            .build()
        };
        let first = make("http://STORE.example:80/", "first");
        let rotated = make("http://store.example", "rotated");
        let other = make("http://other.example", "first");
        let path = format!("s3://bucket/{}/data.parquet", uuid::Uuid::new_v4());
        let first_key = file_io_retirement_key(&first, &path).unwrap();
        let native_key = crate::file_lifetime::scoped_remote_key(
            &crate::file_lifetime::remote_store_authority("http://store.example").unwrap(),
            &path,
        );
        assert_eq!(first_key, native_key);
        for scheme in ["s3a", "s3n"] {
            assert_eq!(
                first_key,
                file_io_retirement_key(&first, &path.replacen("s3", scheme, 1)).unwrap()
            );
        }
        assert_eq!(first_key, file_io_retirement_key(&rotated, &path).unwrap());
        let other_key = file_io_retirement_key(&other, &path).unwrap();
        assert_ne!(first_key, other_key);
        assert_ne!(
            file_io_authority(&first, &path).unwrap(),
            file_io_authority(&rotated, &path).unwrap()
        );
        let loads = Arc::new(AtomicUsize::new(0));
        let observed = Arc::new(Mutex::new(Vec::new()));
        for scheme in ["s3", "s3a", "s3n"] {
            let mut ctx = context();
            ctx.file_io = rotated.clone();
            ctx.path = path.replacen("s3", scheme, 1);
            ctx.encrypted = true;
            let mut configured = wrap_reader(
                Arc::new(ParquetMetadataCache::new(0)),
                ctx,
                reader(&loads, &observed),
            )
            .unwrap();
            configured.get_metadata(None).await.unwrap();
            assert!(!retirement_allowed(&native_key).await);
            assert!(retirement_allowed(&other_key).await);
            finish_retirement(&other_key).await;
            drop(configured);
            assert!(retirement_allowed(&native_key).await);
            finish_retirement(&native_key).await;
        }
    }

    #[tokio::test]
    async fn prepared_s3_family_data_and_delete_tasks_join_native_endpoint_leases() {
        use iceberg::arrow::ParquetReadHooks as _;
        use iceberg::scan::{FileScanTask, FileScanTaskDeleteFile};
        use iceberg::spec::{DataContentType, DataFileFormat};
        use iceberg_storage_opendal::OpenDalStorageFactory;
        let file_io = FileIOBuilder::new(Arc::new(OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        }))
        .with_prop("s3.endpoint", "http://store.example")
        .with_prop("s3.region", "us-east-1")
        .build();
        let prefix = format!("s3://bucket/{}", uuid::Uuid::new_v4());
        let data = format!("{prefix}/data.parquet");
        let deletes = format!("{prefix}/deletes.parquet");
        let schema = Arc::new(
            iceberg::spec::Schema::builder()
                .with_fields(vec![Arc::new(iceberg::spec::NestedField::required(
                    1,
                    "id",
                    iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::Int),
                ))])
                .build()
                .unwrap(),
        );
        let task = FileScanTask::builder()
            .with_file_size_in_bytes(100)
            .with_start(0)
            .with_length(100)
            .with_data_file_path(data.replacen("s3", "s3a", 1))
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(schema)
            .with_project_field_ids(vec![1])
            .with_case_sensitive(true)
            .with_deletes(vec![
                FileScanTaskDeleteFile::builder()
                    .with_file_path(deletes.replacen("s3", "s3n", 1))
                    .with_file_size_in_bytes(100)
                    .with_file_type(DataContentType::PositionDeletes)
                    .with_file_format(DataFileFormat::Parquet)
                    .with_partition_spec_id(0)
                    .build(),
            ])
            .build()
            .unwrap();
        let ctx = datafusion::prelude::SessionContext::new();
        let hooks = super::super::cache_hooks::WorkerIcebergReadHooks::new(
            crate::query_exec::ScanExecutionContext {
                config: ctx.state().config().clone(),
                runtime: ctx.runtime_env(),
            },
            Arc::new(ParquetMetadataCache::new(0)),
            Arc::new(crate::column_cache::DecodedColumnCache::new(0)),
        );
        let tasks = [task];
        let guards = hooks.admit_tasks(&tasks, &file_io).await.unwrap();
        assert_eq!(guards.len(), 2);
        for location in [&data, &deletes] {
            let key = crate::file_lifetime::scoped_remote_key("http://store.example", location);
            assert!(!retirement_allowed(&key).await);
        }
        drop(guards);
        for location in [&data, &deletes] {
            let key = crate::file_lifetime::scoped_remote_key("http://store.example", location);
            assert!(retirement_allowed(&key).await);
            finish_retirement(&key).await;
        }
    }

    #[tokio::test]
    async fn configured_remote_selected_stream_holds_lease_through_resume_without_decoded_cache() {
        use futures::{StreamExt as _, TryStreamExt as _};
        use parquet::arrow::ParquetRecordBatchStreamBuilder;
        use parquet::arrow::arrow_reader::{RowSelection, RowSelector};

        for (encrypted, capacity) in [(false, 0), (true, 8)] {
            let (ctx, store, path, options) = remote_parquet_fixture(encrypted).await;
            let location = file_io_retirement_key(&ctx.file_io, &ctx.path).expect("retirement key");
            let cache = Arc::new(ParquetMetadataCache::new(capacity));
            let reader = wrap_reader(
                cache.clone(),
                ctx.clone(),
                remote_fixture_reader(&store, &path, ctx.file_size),
            )
            .expect("configured remote reader");
            let mut stream = ParquetRecordBatchStreamBuilder::new_with_options(reader, options)
                .await
                .expect("configured footer and options")
                .with_batch_size(1)
                .with_row_selection(RowSelection::from(vec![
                    RowSelector::skip(1),
                    RowSelector::select(3),
                ]))
                .build()
                .expect("selected physical stream");
            let first = stream
                .next()
                .await
                .expect("first batch")
                .expect("first row");
            assert_eq!(
                first
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("id")
                    .value(0),
                9
            );
            assert!(
                !retirement_allowed(&location).await,
                "selected/encrypted/cache-disabled reader protects original object"
            );
            let remaining: Vec<RecordBatch> =
                stream.try_collect().await.expect("resume physical stream");
            let values: Vec<i32> = remaining
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .expect("id")
                        .values()
                        .iter()
                        .copied()
                })
                .collect();
            assert_eq!(values, vec![11, 13]);
            assert_eq!(
                cache.entry_count(),
                0,
                "cache-disabled and encrypted paths do not retain footers"
            );
            assert!(
                retirement_allowed(&location).await,
                "completed reader releases lease"
            );
            finish_retirement(&location).await;
        }
    }

    #[tokio::test]
    async fn warm_remote_footer_and_range_only_reader_acquire_lease_before_access_and_cancel() {
        use futures::StreamExt as _;
        use parquet::arrow::ParquetRecordBatchStreamBuilder;

        let (ctx, store, path, options) = remote_parquet_fixture(false).await;
        let location = file_io_retirement_key(&ctx.file_io, &ctx.path).expect("retirement key");
        let cache = Arc::new(ParquetMetadataCache::new(8));
        let mut cold = wrap_reader(
            cache.clone(),
            ctx.clone(),
            remote_fixture_reader(&store, &path, ctx.file_size),
        )
        .expect("cold reader");
        let metadata = cold
            .get_metadata(Some(&options))
            .await
            .expect("cold footer");
        drop(cold);
        let mut warm = wrap_reader(
            cache.clone(),
            ctx.clone(),
            remote_fixture_reader(&store, &path, ctx.file_size),
        )
        .expect("warm reader");
        let cached = warm
            .get_metadata(Some(&options))
            .await
            .expect("warm footer");
        assert!(Arc::ptr_eq(&metadata, &cached));
        assert_eq!(cache.miss_count(), 1);
        assert!(
            !retirement_allowed(&location).await,
            "cache hit cannot skip remote lease acquisition"
        );
        let mut stream = ParquetRecordBatchStreamBuilder::new_with_options(warm, options)
            .await
            .expect("warm configured stream")
            .with_batch_size(1)
            .build()
            .expect("stream");
        let first = stream
            .next()
            .await
            .expect("first batch")
            .expect("first row");
        assert_eq!(first.num_rows(), 1);
        assert!(
            !retirement_allowed(&location).await,
            "partially consumed warm stream keeps reader lease"
        );
        drop(stream);
        assert!(
            retirement_allowed(&location).await,
            "cancelled stream releases ownership"
        );
        finish_retirement(&location).await;
        let mut ranges = wrap_reader(
            cache,
            ctx.clone(),
            remote_fixture_reader(&store, &path, ctx.file_size),
        )
        .expect("range-only reader");
        assert_eq!(
            ranges
                .get_bytes(0..4)
                .await
                .expect("configured single range"),
            Bytes::from_static(b"PAR1")
        );
        assert!(
            !retirement_allowed(&location).await,
            "range read acquires lease without a footer call"
        );
        assert_eq!(
            ranges
                .get_byte_ranges(std::iter::once(0..4).collect())
                .await
                .expect("configured multi ranges"),
            vec![Bytes::from_static(b"PAR1")]
        );
        drop(ranges);
        assert!(retirement_allowed(&location).await);
        finish_retirement(&location).await;
    }
}
