// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Configured Iceberg footer reads through the query runtime's file metadata
//! cache.
//!
//! Iceberg manifests identify immutable data/delete file locations. Path and size
//! are sufficient only under that storage contract; this adapter does not assert
//! that arbitrary mutable object-store URLs identify immutable generations.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use datafusion::datasource::physical_plan::parquet::metadata::CachedParquetMetaData;
use datafusion::execution::cache::cache_manager::{CachedFileMetadataEntry, FileMetadataCache};
use futures::future::BoxFuture;
use iceberg::arrow::ParquetReadContext;
use iceberg::io::FileIO;
use object_store::ObjectMeta;
use object_store::path::Path;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use sha2::{Digest, Sha256};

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

/// Wrap a configured reader so that its footer is kept in the query runtime's
/// file metadata cache, preserving its range reads and metadata options.
///
/// The entry's key is the `FileIO` authority and the file's URL: two catalogs
/// can hold different files at one URL, so the URL alone does not name a file.
///
/// Encrypted contexts bypass metadata caching. The wrapper also checks supplied
/// decryption options on every metadata request.
///
/// # Errors
/// Propagates authority fingerprint errors.
pub fn wrap_reader(
    cache: Arc<FileMetadataCache>,
    context: &ParquetReadContext,
    reader: Box<dyn AsyncFileReader>,
) -> iceberg::Result<Box<dyn AsyncFileReader>> {
    if context.encrypted {
        return Ok(reader);
    }
    let authority = file_io_authority(&context.file_io, &context.path)?;
    let key = Path::from(format!("{authority}/{}", context.path));
    Ok(Box::new(CachedIcebergReader {
        reader,
        cache,
        meta: crate::parquet_footer::file_meta(key, context.file_size),
        column_index: context.preload_column_index,
        offset_index: context.preload_offset_index,
    }))
}

struct CachedIcebergReader {
    reader: Box<dyn AsyncFileReader>,
    cache: Arc<FileMetadataCache>,
    meta: ObjectMeta,
    column_index: bool,
    offset_index: bool,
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
        Box::pin(async move {
            let cached = self
                .cache
                .get(&self.meta.location)
                .filter(|entry| entry.is_valid_for(&self.meta))
                .and_then(|entry| {
                    entry
                        .file_metadata
                        .as_any()
                        .downcast_ref::<CachedParquetMetaData>()
                        .map(|cached| Arc::clone(cached.parquet_metadata()))
                });
            let metadata = match cached {
                Some(cached)
                    if !lacks_wanted_index(&cached, self.column_index, self.offset_index) =>
                {
                    return Ok(cached);
                }
                // An entry without the indexes this reader wants: only they are
                // read, and the entry is replaced by one that has them.
                Some(cached) => {
                    let mut indexes =
                        ParquetMetaDataReader::new_with_metadata(cached.as_ref().clone())
                            .with_column_index_policy(PageIndexPolicy::from(self.column_index))
                            .with_offset_index_policy(PageIndexPolicy::from(self.offset_index));
                    indexes.load_page_index(&mut self.reader).await?;
                    Arc::new(indexes.finish()?)
                }
                None => self.reader.get_metadata(options).await?,
            };
            self.cache.put(
                &self.meta.location,
                CachedFileMetadataEntry::new(
                    self.meta.clone(),
                    Arc::new(CachedParquetMetaData::new(Arc::clone(&metadata))),
                ),
            );
            Ok(metadata)
        })
    }
}

/// Whether the file has a page index of a wanted kind that `metadata` does not
/// hold. A file written without one (`PyIceberg`'s default) has nothing to add.
fn lacks_wanted_index(metadata: &ParquetMetaData, column_index: bool, offset_index: bool) -> bool {
    let columns = || {
        metadata
            .row_groups()
            .iter()
            .flat_map(parquet::file::metadata::RowGroupMetaData::columns)
    };
    (column_index
        && metadata.column_index().is_none()
        && columns().any(|column| column.column_index_offset().is_some()))
        || (offset_index
            && metadata.offset_index().is_none()
            && columns().any(|column| column.offset_index_offset().is_some()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use datafusion::arrow::array::{Int32Array, RecordBatch};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::execution::cache::default_cache::DefaultCache;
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
        metadata_written_with(None)
    }

    fn metadata_written_with(
        properties: Option<parquet::file::properties::WriterProperties>,
    ) -> Arc<ParquetMetaData> {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![7, 9]))])
                .expect("physical batch");
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, properties).expect("writer");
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

    fn footers() -> Arc<FileMetadataCache> {
        Arc::new(DefaultCache::new(1 << 20))
    }

    #[tokio::test]
    async fn a_footer_is_loaded_once_and_kept_apart_by_file_io() {
        let cache = footers();
        let loads = Arc::new(AtomicUsize::new(0));
        let observed = Arc::new(Mutex::new(Vec::new()));
        let mut ctx = context();
        // The fixture's footer has no page indexes to ask for.
        ctx.preload_column_index = false;
        ctx.preload_offset_index = false;
        let mut first = wrap_reader(cache.clone(), &ctx, reader(&loads, &observed))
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
        let cold = first.get_metadata(None).await.expect("configured footer");
        let mut warm = wrap_reader(cache.clone(), &ctx, reader(&loads, &observed))
            .expect("second configured reader");
        let hit = warm.get_metadata(None).await.expect("warm footer");
        assert!(Arc::ptr_eq(&cold, &hit));
        assert_eq!(loads.load(Ordering::Relaxed), 1);

        // Another catalog can hold a different file at this URL.
        let mut other = ctx;
        other.file_io = FileIOBuilder::new(Arc::new(LocalFsStorageFactory))
            .with_prop("endpoint", "elsewhere")
            .build();
        wrap_reader(cache.clone(), &other, reader(&loads, &observed))
            .expect("reader of another authority")
            .get_metadata(None)
            .await
            .expect("its own footer");
        assert_eq!(loads.load(Ordering::Relaxed), 2);
        assert_eq!(cache.len(), 2);
    }

    #[tokio::test]
    async fn a_file_without_page_indexes_is_served_from_its_cached_footer() {
        let properties = parquet::file::properties::WriterProperties::builder()
            .set_statistics_enabled(parquet::file::properties::EnabledStatistics::Chunk)
            .set_offset_index_disabled(true)
            .build();
        let footer = metadata_written_with(Some(properties));
        assert!(
            footer
                .row_group(0)
                .column(0)
                .column_index_offset()
                .is_none()
        );
        assert!(
            footer
                .row_group(0)
                .column(0)
                .offset_index_offset()
                .is_none()
        );
        let cache = footers();
        let loads = Arc::new(AtomicUsize::new(0));
        let observed = Arc::new(Mutex::new(Vec::new()));
        let open = || {
            let reader = Box::new(ConfiguredReader {
                metadata: Arc::clone(&footer),
                loads: loads.clone(),
                observed_options: observed.clone(),
            });
            wrap_reader(cache.clone(), &context(), reader).expect("wrap configured reader")
        };
        let cold = open().get_metadata(None).await.expect("configured footer");
        let warm = open().get_metadata(None).await.expect("warm footer");
        assert!(Arc::ptr_eq(&cold, &warm));
        assert_eq!(loads.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn encrypted_reader_context_and_decryption_options_bypass_shared_footer_cache() {
        let cache = footers();
        let loads = Arc::new(AtomicUsize::new(0));
        let observed = Arc::new(Mutex::new(Vec::new()));
        let mut encrypted = context();
        encrypted.encrypted = true;
        let mut reader = wrap_reader(cache.clone(), &encrypted, reader(&loads, &observed))
            .expect("encrypted reader bypass");
        reader
            .get_metadata(None)
            .await
            .expect("encrypted context first load");
        reader
            .get_metadata(None)
            .await
            .expect("encrypted context second load");
        assert_eq!(cache.len(), 0);
        let mut plain = wrap_reader(
            cache.clone(),
            &context(),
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
        assert_eq!(cache.len(), 0);
    }
}
