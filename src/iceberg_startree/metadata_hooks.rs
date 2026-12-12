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
///
/// # Errors
/// Propagates authority fingerprint errors.
pub fn wrap_reader(
    cache: Arc<ParquetMetadataCache>,
    context: ParquetReadContext,
    reader: Box<dyn AsyncFileReader>,
) -> iceberg::Result<Box<dyn AsyncFileReader>> {
    wrap_metadata_reader(cache, context, reader)
}

fn wrap_metadata_reader(
    cache: Arc<ParquetMetadataCache>,
    context: ParquetReadContext,
    reader: Box<dyn AsyncFileReader>,
) -> iceberg::Result<Box<dyn AsyncFileReader>> {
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
        // Hash it only after encryption bypass; never store or log this string.
        let mut hash = Sha256::new();
        hash.update(self.identity.as_bytes());
        hash.update(format!("{options:?}").as_bytes());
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
}
