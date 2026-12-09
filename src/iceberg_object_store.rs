// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! An Iceberg [`Storage`] over `FlareDB`'s own [`object_store::ObjectStore`].
//!
//! Iceberg reads and writes table data files and metadata files (metadata JSON,
//! manifest lists, manifests) through a [`FileIO`](iceberg::io::FileIO). Building
//! that `FileIO` from [`ObjectStoreStorageFactory`] sends every one of those
//! files to the store that [`build_object_store`] returns for the same
//! [`ObjectStorageConfig`], so the scan path and Iceberg share one store: the
//! in-memory store in tests, S3 in production. It replaces `OpenDAL` for the file
//! catalog; the REST sink keeps its own storage.
//!
//! Paths are `s3://{bucket}/{key}` with the bucket of the configuration; any
//! other scheme or bucket is an error, never a silent redirect.
//!
//! Durability: a write is complete when `write` returns or the writer's `close`
//! returns. `close` finishes the (multipart) upload, so a closed writer's object
//! is visible and complete. A writer that is dropped without `close` leaves no
//! object behind.
//!
//! The configuration holds credentials, so nothing here logs it or prints it.

use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use iceberg::io::{
    FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage, StorageConfig,
    StorageFactory,
};
use iceberg::{Error, ErrorKind, Result};
use object_store::buffered::BufWriter;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;

use crate::object_storage::{ObjectStorageConfig, build_object_store};

/// Data buffered by a writer before it switches from one `put` to a multipart
/// upload. S3 requires at least 5 MiB for every part but the last.
const WRITER_MULTIPART_THRESHOLD: usize = 8 * 1024 * 1024;

fn unexpected(message: impl Into<String>, source: impl Into<anyhow::Error>) -> Error {
    Error::new(ErrorKind::Unexpected, message).with_source(source)
}

/// Whether `error` says the object is not there (as opposed to the store failing).
const fn is_not_found(error: &object_store::Error) -> bool {
    matches!(error, object_store::Error::NotFound { .. })
}

/// An Iceberg [`Storage`] backed by an [`ObjectStore`].
///
/// Serialized state is the [`ObjectStorageConfig`] alone; deserializing builds
/// (or reuses) the store for that configuration.
#[derive(Clone, Serialize, Deserialize)]
#[serde(try_from = "ObjectStorageConfig", into = "ObjectStorageConfig")]
pub struct ObjectStoreStorage {
    config: ObjectStorageConfig,
    store: Arc<dyn ObjectStore>,
}

impl std::fmt::Debug for ObjectStoreStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Only the bucket: the configuration holds credentials.
        f.debug_struct("ObjectStoreStorage")
            .field("bucket", &self.config.bucket)
            .finish_non_exhaustive()
    }
}

impl TryFrom<ObjectStorageConfig> for ObjectStoreStorage {
    type Error = anyhow::Error;

    fn try_from(config: ObjectStorageConfig) -> anyhow::Result<Self> {
        let store = build_object_store(&config)?;
        Ok(Self { config, store })
    }
}

impl From<ObjectStoreStorage> for ObjectStorageConfig {
    fn from(storage: ObjectStoreStorage) -> Self {
        storage.config
    }
}

impl ObjectStoreStorage {
    /// Storage over the store `config` names (shared with the scan path).
    ///
    /// # Errors
    /// The store cannot be built from the configuration.
    pub fn new(config: ObjectStorageConfig) -> anyhow::Result<Self> {
        Self::try_from(config)
    }

    /// The object-store path of an `s3://{bucket}/{key}` location.
    fn object_path(&self, location: &str) -> Result<ObjPath> {
        let prefix = format!("s3://{}/", self.config.bucket);
        let key = location.strip_prefix(prefix.as_str()).ok_or_else(|| {
            Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "'{location}' is not an object in bucket '{}' (expected '{prefix}<key>')",
                    self.config.bucket
                ),
            )
        })?;
        let key = key.trim_end_matches('/');
        if key.is_empty() {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!("'{location}' names the bucket, not an object in it"),
            ));
        }
        ObjPath::parse(key).map_err(|e| {
            Error::new(
                ErrorKind::DataInvalid,
                format!("'{location}' is not a valid object key"),
            )
            .with_source(e)
        })
    }
}

#[async_trait]
#[typetag::serde]
impl Storage for ObjectStoreStorage {
    async fn exists(&self, path: &str) -> Result<bool> {
        let key = self.object_path(path)?;
        match self.store.head(&key).await {
            Ok(_) => Ok(true),
            Err(e) if is_not_found(&e) => Ok(false),
            Err(e) => Err(unexpected(format!("check whether '{path}' exists"), e)),
        }
    }

    async fn metadata(&self, path: &str) -> Result<FileMetadata> {
        let key = self.object_path(path)?;
        let meta = self
            .store
            .head(&key)
            .await
            .map_err(|e| unexpected(format!("get metadata of '{path}'"), e))?;
        Ok(FileMetadata { size: meta.size })
    }

    async fn read(&self, path: &str) -> Result<Bytes> {
        let key = self.object_path(path)?;
        let result = self
            .store
            .get(&key)
            .await
            .map_err(|e| unexpected(format!("read '{path}'"), e))?;
        result
            .bytes()
            .await
            .map_err(|e| unexpected(format!("read body of '{path}'"), e))
    }

    async fn reader(&self, path: &str) -> Result<Box<dyn FileRead>> {
        let key = self.object_path(path)?;
        Ok(Box::new(ObjectStoreFileRead {
            store: Arc::clone(&self.store),
            key,
            location: path.to_owned(),
        }))
    }

    async fn write(&self, path: &str, bs: Bytes) -> Result<()> {
        let key = self.object_path(path)?;
        self.store
            .put(&key, bs.into())
            .await
            .map_err(|e| unexpected(format!("write '{path}'"), e))?;
        Ok(())
    }

    async fn writer(&self, path: &str) -> Result<Box<dyn FileWrite>> {
        let key = self.object_path(path)?;
        Ok(Box::new(ObjectStoreFileWrite {
            writer: Some(BufWriter::with_capacity(
                Arc::clone(&self.store),
                key,
                WRITER_MULTIPART_THRESHOLD,
            )),
            location: path.to_owned(),
        }))
    }

    async fn delete(&self, path: &str) -> Result<()> {
        let key = self.object_path(path)?;
        match self.store.delete(&key).await {
            Ok(()) => Ok(()),
            Err(e) if is_not_found(&e) => Ok(()),
            Err(e) => Err(unexpected(format!("delete '{path}'"), e)),
        }
    }

    async fn delete_prefix(&self, path: &str) -> Result<()> {
        let prefix = self.object_path(path)?;
        let keys = self
            .store
            .list(Some(&prefix))
            .map(|meta| meta.map(|meta| meta.location))
            .boxed();
        self.delete_keys(keys, path).await
    }

    async fn delete_stream(&self, mut paths: BoxStream<'static, String>) -> Result<()> {
        let mut keys = Vec::new();
        while let Some(path) = paths.next().await {
            keys.push(Ok(self.object_path(&path)?));
        }
        self.delete_keys(futures::stream::iter(keys).boxed(), "the given paths")
            .await
    }

    fn new_input(&self, path: &str) -> Result<InputFile> {
        self.object_path(path)?;
        Ok(InputFile::new(Arc::new(self.clone()), path.to_owned()))
    }

    fn new_output(&self, path: &str) -> Result<OutputFile> {
        self.object_path(path)?;
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_owned()))
    }
}

impl ObjectStoreStorage {
    /// Delete every key in `keys`; a key that is already gone is not an error.
    async fn delete_keys(
        &self,
        keys: BoxStream<'static, object_store::Result<ObjPath>>,
        what: &str,
    ) -> Result<()> {
        let mut deleted = self.store.delete_stream(keys);
        while let Some(result) = deleted.next().await {
            match result {
                Ok(_) => {}
                Err(e) if is_not_found(&e) => {}
                Err(e) => return Err(unexpected(format!("delete {what}"), e)),
            }
        }
        Ok(())
    }
}

/// Ranged reads of one object.
struct ObjectStoreFileRead {
    store: Arc<dyn ObjectStore>,
    key: ObjPath,
    location: String,
}

#[async_trait]
impl FileRead for ObjectStoreFileRead {
    async fn read(&self, range: Range<u64>) -> Result<Bytes> {
        let bytes = self
            .store
            .get_range(&self.key, range.clone())
            .await
            .map_err(|e| {
                unexpected(
                    format!(
                        "read bytes {}..{} of '{}'",
                        range.start, range.end, self.location
                    ),
                    e,
                )
            })?;
        // A store may clamp a range that runs past the end of the object; a
        // short read is an error here, as `read_exact` is for a local file.
        if bytes.len() as u64 != range.end - range.start {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "read bytes {}..{} of '{}' returned {} bytes: the range runs past the end of the object",
                    range.start,
                    range.end,
                    self.location,
                    bytes.len()
                ),
            ));
        }
        Ok(bytes)
    }
}

/// A streaming upload of one object: a single `put` for a small object, a
/// multipart upload for a large one, so a segment is never held in memory whole.
struct ObjectStoreFileWrite {
    writer: Option<BufWriter>,
    location: String,
}

#[async_trait]
impl FileWrite for ObjectStoreFileWrite {
    async fn write(&mut self, bs: Bytes) -> Result<()> {
        let writer = self.writer.as_mut().ok_or_else(|| {
            Error::new(
                ErrorKind::DataInvalid,
                format!("write to closed file '{}'", self.location),
            )
        })?;
        if let Err(e) = writer.put(bs).await {
            // Do not leave a half-finished multipart upload behind.
            let _ = writer.abort().await;
            self.writer = None;
            return Err(unexpected(format!("write to '{}'", self.location), e));
        }
        Ok(())
    }

    /// Completes the upload: when this returns the object is complete and visible.
    async fn close(&mut self) -> Result<()> {
        let mut writer = self.writer.take().ok_or_else(|| {
            Error::new(
                ErrorKind::DataInvalid,
                format!("file '{}' is already closed", self.location),
            )
        })?;
        if let Err(e) = writer.shutdown().await {
            let _ = writer.abort().await;
            return Err(unexpected(
                format!("finish upload of '{}'", self.location),
                e,
            ));
        }
        Ok(())
    }
}

/// Builds [`ObjectStoreStorage`] for a [`FileIO`](iceberg::io::FileIO).
///
/// The storage is configured by the [`ObjectStorageConfig`] held here; the
/// `StorageConfig` Iceberg passes is not used. Its `Debug` output hides the
/// secret key.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ObjectStoreStorageFactory {
    config: ObjectStorageConfig,
}

impl ObjectStoreStorageFactory {
    /// A factory for the store `config` names.
    #[must_use]
    pub const fn new(config: ObjectStorageConfig) -> Self {
        Self { config }
    }
}

#[typetag::serde]
impl StorageFactory for ObjectStoreStorageFactory {
    fn build(&self, _config: &StorageConfig) -> Result<Arc<dyn Storage>> {
        let storage = ObjectStoreStorage::new(self.config.clone())
            .map_err(|e| unexpected("build object store storage", e))?;
        Ok(Arc::new(storage))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object_storage::IN_MEMORY_ENDPOINT;
    use iceberg::io::FileIOBuilder;

    /// A config for a bucket of its own, so tests do not share the store.
    fn config(bucket: &str) -> ObjectStorageConfig {
        ObjectStorageConfig {
            endpoint: IN_MEMORY_ENDPOINT.to_owned(),
            bucket: bucket.to_owned(),
            access_key_id: "key".to_owned(),
            secret_access_key: "never-printed-secret".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: true,
        }
    }

    fn storage(bucket: &str) -> (ObjectStoreStorage, Arc<dyn ObjectStore>) {
        let config = config(bucket);
        let store = build_object_store(&config).unwrap();
        (ObjectStoreStorage::new(config).unwrap(), store)
    }

    fn url(bucket: &str, key: &str) -> String {
        format!("s3://{bucket}/{key}")
    }

    async fn keys_in(store: &Arc<dyn ObjectStore>) -> Vec<String> {
        let mut keys: Vec<String> = store
            .list(None)
            .map(|meta| meta.unwrap().location.to_string())
            .collect()
            .await;
        keys.sort();
        keys
    }

    #[tokio::test]
    async fn write_then_read_exists_and_metadata_use_the_store() {
        let (storage, store) = storage("ios-basic");
        let path = url("ios-basic", "a/b/file.bin");
        assert!(!storage.exists(&path).await.unwrap());
        assert!(storage.metadata(&path).await.is_err());
        assert!(storage.read(&path).await.is_err());

        storage
            .write(&path, Bytes::from_static(b"hello object store"))
            .await
            .unwrap();

        assert!(storage.exists(&path).await.unwrap());
        assert_eq!(storage.metadata(&path).await.unwrap().size, 18);
        assert_eq!(
            storage.read(&path).await.unwrap(),
            Bytes::from_static(b"hello object store")
        );
        // The bytes are in the object store itself, under the bucket-less key.
        assert_eq!(keys_in(&store).await, vec!["a/b/file.bin".to_owned()]);
        let direct = store
            .get(&ObjPath::from("a/b/file.bin"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(direct, Bytes::from_static(b"hello object store"));
    }

    #[tokio::test]
    async fn reader_serves_ranges() {
        let (storage, _store) = storage("ios-range");
        let path = url("ios-range", "r.bin");
        let data: Vec<u8> = (0..=255u8).cycle().take(10_000).collect();
        storage
            .write(&path, Bytes::from(data.clone()))
            .await
            .unwrap();

        let reader = storage.reader(&path).await.unwrap();
        assert_eq!(reader.read(0..4).await.unwrap().as_ref(), &data[0..4]);
        assert_eq!(
            reader.read(250..300).await.unwrap().as_ref(),
            &data[250..300]
        );
        assert_eq!(
            reader.read(9_990..10_000).await.unwrap().as_ref(),
            &data[9_990..10_000]
        );
        assert!(reader.read(9_000..11_000).await.is_err());
    }

    #[tokio::test]
    async fn a_small_writer_is_one_object_visible_only_after_close() {
        let (storage, _store) = storage("ios-writer-small");
        let path = url("ios-writer-small", "w/small.bin");
        let mut writer = storage.writer(&path).await.unwrap();
        writer.write(Bytes::from_static(b"abc")).await.unwrap();
        writer.write(Bytes::from_static(b"def")).await.unwrap();
        writer.close().await.unwrap();
        assert_eq!(
            storage.read(&path).await.unwrap(),
            Bytes::from_static(b"abcdef")
        );
        assert!(
            writer.close().await.is_err(),
            "closing twice is an error, as for the other Iceberg writers"
        );
        assert!(writer.write(Bytes::from_static(b"x")).await.is_err());
    }

    #[tokio::test]
    async fn an_empty_writer_creates_an_empty_object() {
        let (storage, _store) = storage("ios-writer-empty");
        let path = url("ios-writer-empty", "empty.bin");
        let mut writer = storage.writer(&path).await.unwrap();
        writer.close().await.unwrap();
        assert!(storage.exists(&path).await.unwrap());
        assert_eq!(storage.metadata(&path).await.unwrap().size, 0);
    }

    #[tokio::test]
    async fn a_writer_over_the_part_size_uploads_multipart_and_reads_back() {
        let (storage, _store) = storage("ios-writer-large");
        let path = url("ios-writer-large", "w/large.bin");
        // Three parts of the threshold and a bit, written in uneven pieces.
        let total = WRITER_MULTIPART_THRESHOLD * 3 + 12_345;
        let data: Vec<u8> = (0..total).map(|i| (i % 251) as u8).collect();
        let mut writer = storage.writer(&path).await.unwrap();
        for chunk in data.chunks(3 * 1024 * 1024 + 7) {
            writer.write(Bytes::copy_from_slice(chunk)).await.unwrap();
        }
        writer.close().await.unwrap();

        assert_eq!(storage.metadata(&path).await.unwrap().size, total as u64);
        assert_eq!(storage.read(&path).await.unwrap().as_ref(), &data[..]);
        // A ranged read straddling a part boundary.
        let reader = storage.reader(&path).await.unwrap();
        let from = WRITER_MULTIPART_THRESHOLD as u64 - 10;
        assert_eq!(
            reader.read(from..from + 20).await.unwrap().as_ref(),
            &data[from as usize..from as usize + 20]
        );
    }

    #[tokio::test]
    async fn a_writer_dropped_without_close_leaves_no_object() {
        let (storage, store) = storage("ios-writer-dropped");
        let path = url("ios-writer-dropped", "w/dropped.bin");
        let mut writer = storage.writer(&path).await.unwrap();
        writer
            .write(Bytes::from(vec![7u8; WRITER_MULTIPART_THRESHOLD * 2]))
            .await
            .unwrap();
        drop(writer);
        assert!(!storage.exists(&path).await.unwrap());
        assert!(keys_in(&store).await.is_empty());
    }

    #[tokio::test]
    async fn delete_removes_one_object_and_ignores_a_missing_one() {
        let (storage, store) = storage("ios-delete");
        for key in ["d/one", "d/two"] {
            storage
                .write(&url("ios-delete", key), Bytes::from_static(b"x"))
                .await
                .unwrap();
        }
        storage.delete(&url("ios-delete", "d/one")).await.unwrap();
        storage
            .delete(&url("ios-delete", "d/never-existed"))
            .await
            .unwrap();
        assert_eq!(keys_in(&store).await, vec!["d/two".to_owned()]);
    }

    #[tokio::test]
    async fn delete_prefix_removes_everything_under_it_and_nothing_beside_it() {
        let (storage, store) = storage("ios-prefix");
        for key in ["t/a/1", "t/a/sub/2", "t/ab/3", "t/b/4", "other"] {
            storage
                .write(&url("ios-prefix", key), Bytes::from_static(b"x"))
                .await
                .unwrap();
        }
        storage
            .delete_prefix(&url("ios-prefix", "t/a/"))
            .await
            .unwrap();
        assert_eq!(
            keys_in(&store).await,
            vec!["other".to_owned(), "t/ab/3".to_owned(), "t/b/4".to_owned()],
            "t/ab is a different directory from t/a"
        );
        // A prefix with nothing under it is not an error.
        storage
            .delete_prefix(&url("ios-prefix", "nothing/here"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn delete_stream_removes_the_listed_objects() {
        let (storage, store) = storage("ios-stream");
        for key in ["s/1", "s/2", "s/3"] {
            storage
                .write(&url("ios-stream", key), Bytes::from_static(b"x"))
                .await
                .unwrap();
        }
        let paths = futures::stream::iter(vec![
            url("ios-stream", "s/1"),
            url("ios-stream", "s/3"),
            url("ios-stream", "s/missing"),
        ])
        .boxed();
        storage.delete_stream(paths).await.unwrap();
        assert_eq!(keys_in(&store).await, vec!["s/2".to_owned()]);
    }

    #[tokio::test]
    async fn input_and_output_files_go_through_the_same_store() {
        let (storage, _store) = storage("ios-files");
        let path = url("ios-files", "f/file.txt");
        let output = storage.new_output(&path).unwrap();
        assert_eq!(output.location(), path);
        output
            .write(Bytes::from_static(b"via output"))
            .await
            .unwrap();
        let input = storage.new_input(&path).unwrap();
        assert!(input.exists().await.unwrap());
        assert_eq!(input.metadata().await.unwrap().size, 10);
        assert_eq!(input.read().await.unwrap().as_ref(), b"via output");
        assert_eq!(
            input.reader().await.unwrap().read(4..10).await.unwrap(),
            Bytes::from_static(b"output")
        );
        let mut writer = output.writer().await.unwrap();
        writer.write(Bytes::from_static(b"replaced")).await.unwrap();
        writer.close().await.unwrap();
        assert_eq!(input.read().await.unwrap().as_ref(), b"replaced");
    }

    #[tokio::test]
    async fn another_bucket_or_scheme_is_refused_not_redirected() {
        let (storage, store) = storage("ios-bucket");
        for bad in [
            "s3://elsewhere/key",
            "file:///tmp/key",
            "/tmp/key",
            "s3://ios-bucket",
            "s3://ios-bucket/",
            "s3://ios-bucket/a/../b",
        ] {
            let error = storage.exists(bad).await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::DataInvalid, "{bad}: {error}");
            assert!(storage.new_input(bad).is_err(), "{bad}");
            assert!(storage.new_output(bad).is_err(), "{bad}");
            assert!(
                storage.write(bad, Bytes::from_static(b"x")).await.is_err(),
                "{bad}"
            );
        }
        assert!(keys_in(&store).await.is_empty());
    }

    #[tokio::test]
    async fn the_file_io_from_the_factory_builds_and_survives_serialization() {
        let config = config("ios-factory");
        let file_io =
            FileIOBuilder::new(Arc::new(ObjectStoreStorageFactory::new(config.clone()))).build();
        let path = url("ios-factory", "m/meta.json");
        file_io
            .new_output(&path)
            .unwrap()
            .write(Bytes::from_static(b"{}"))
            .await
            .unwrap();

        // The serialized form carries the configuration, and the rebuilt FileIO
        // reaches the same store.
        let bytes = file_io.serialize_all().unwrap();
        let rebuilt = iceberg::io::FileIO::deserialize_all(&bytes).unwrap();
        assert_eq!(
            rebuilt.new_input(&path).unwrap().read().await.unwrap(),
            Bytes::from_static(b"{}")
        );
        let store = build_object_store(&config).unwrap();
        assert!(store.head(&ObjPath::from("m/meta.json")).await.is_ok());
    }

    #[test]
    fn debug_output_never_shows_the_secret() {
        let (storage, _store) = {
            let config = config("ios-debug");
            let store = build_object_store(&config).unwrap();
            (ObjectStoreStorage::new(config).unwrap(), store)
        };
        let factory = ObjectStoreStorageFactory::new(config("ios-debug"));
        let text = format!("{storage:?} {factory:?}");
        assert!(!text.contains("never-printed-secret"), "{text}");
    }
}
