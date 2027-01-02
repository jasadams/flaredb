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

use anyhow::Context as _;
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use futures::stream::BoxStream;
use iceberg::io::{
    FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage, StorageConfig,
    StorageFactory,
};
use iceberg::{Error, ErrorKind, Result};
use object_store::path::Path as ObjPath;
use object_store::{MultipartUpload, ObjectStore, ObjectStoreExt};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt as _;
use tokio::task::JoinSet;

use crate::object_storage::{ObjectStorageConfig, build_object_store};
use crate::table_provider::object_path_for_url;

/// Size of one multipart part, and the amount a writer buffers before it
/// switches from a single `put` to a multipart upload. S3 requires at least
/// 5 MiB for every part but the last.
const WRITER_MULTIPART_THRESHOLD: usize = 8 * 1024 * 1024;

/// Parts uploading at once; bounds a writer's memory to this many parts.
const MAX_PARTS_IN_FLIGHT: usize = 4;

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

    /// The object-store path of an `s3://{bucket}/{key}` location, derived
    /// exactly as the scan derives it (see [`object_path_for_url`]) so a file
    /// written here is read back from the same key.
    fn object_path(&self, location: &str) -> Result<ObjPath> {
        let prefix = format!("s3://{}/", self.config.bucket);
        if !location.starts_with(prefix.as_str()) {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "'{location}' is not an object in bucket '{}' (expected '{prefix}<key>')",
                    self.config.bucket
                ),
            ));
        }
        let key = object_path_for_url(location);
        if key.as_ref().is_empty() {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!("'{location}' names the bucket, not an object in it"),
            ));
        }
        Ok(key)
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
            store: Arc::clone(&self.store),
            key,
            location: path.to_owned(),
            buffer: BytesMut::new(),
            state: UploadState::Buffering,
            written: 0,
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
    /// A key that cannot be deleted does not stop the others: the first such
    /// failure is returned after all were tried.
    async fn delete_keys(
        &self,
        keys: BoxStream<'static, object_store::Result<ObjPath>>,
        what: &str,
    ) -> Result<()> {
        let mut deleted = self.store.delete_stream(keys);
        let mut failed = None;
        while let Some(result) = deleted.next().await {
            match result {
                Ok(_) => {}
                Err(e) if is_not_found(&e) => {}
                Err(e) => {
                    // The store's error names the key.
                    tracing::warn!("failed to delete an object: {e}");
                    failed.get_or_insert(e);
                }
            }
        }
        failed.map_or(Ok(()), |e| Err(unexpected(format!("delete {what}"), e)))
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

/// The outcome of one background part upload.
fn part_result(
    joined: std::result::Result<object_store::Result<()>, tokio::task::JoinError>,
) -> object_store::Result<()> {
    joined.unwrap_or_else(|e| {
        Err(object_store::Error::Generic {
            store: "object store part upload",
            source: Box::new(e),
        })
    })
}

/// Where a writer's upload stands.
enum UploadState {
    /// Nothing sent yet; the object is at most one part, sent by `close` as a
    /// single `put`.
    Buffering,
    /// More than one part: a multipart upload with some parts in flight.
    Multipart {
        upload: Box<dyn MultipartUpload>,
        /// Parts uploading in the background; dropping the set cancels them.
        in_flight: JoinSet<object_store::Result<()>>,
    },
    /// Closed, or failed and aborted. Nothing more can be written.
    Closed,
}

/// A streaming upload of one object: a single `put` for a small object, a
/// multipart upload for a large one, so a segment is never held in memory whole.
///
/// The writer owns its multipart handle, so a failed part or a failed completion
/// aborts that upload (no object, no open upload) instead of leaving it behind.
/// A writer dropped without `close` is not aborted: on S3 that leaves an
/// incomplete multipart upload, which is invisible but billed until the bucket's
/// lifecycle rule removes it (see `docs/ICEBERG.md`).
struct ObjectStoreFileWrite {
    store: Arc<dyn ObjectStore>,
    key: ObjPath,
    location: String,
    buffer: BytesMut,
    state: UploadState,
    /// Bytes accepted so far: the stored size `close` returns.
    written: u64,
}

impl ObjectStoreFileWrite {
    /// Queue every full part of the buffer, starting the multipart upload when
    /// the buffer first outgrows one part.
    async fn queue_parts(&mut self) -> object_store::Result<()> {
        if matches!(self.state, UploadState::Buffering)
            && self.buffer.len() > WRITER_MULTIPART_THRESHOLD
        {
            let upload = self.store.put_multipart(&self.key).await?;
            self.state = UploadState::Multipart {
                upload,
                in_flight: JoinSet::new(),
            };
        }
        let UploadState::Multipart { upload, in_flight } = &mut self.state else {
            return Ok(());
        };
        while self.buffer.len() >= WRITER_MULTIPART_THRESHOLD {
            let part = self.buffer.split_to(WRITER_MULTIPART_THRESHOLD).freeze();
            in_flight.spawn(upload.put_part(part.into()));
            while in_flight.len() >= MAX_PARTS_IN_FLIGHT {
                if let Some(result) = in_flight.join_next().await {
                    part_result(result)?;
                }
            }
        }
        Ok(())
    }

    /// Send the rest of the object: one `put`, or the last part and the
    /// completion of the multipart upload.
    async fn finish(&mut self) -> object_store::Result<()> {
        match &mut self.state {
            UploadState::Buffering => {
                let bytes = std::mem::take(&mut self.buffer).freeze();
                self.store.put(&self.key, bytes.into()).await?;
            }
            UploadState::Multipart { upload, in_flight } => {
                if !self.buffer.is_empty() {
                    let part = std::mem::take(&mut self.buffer).freeze();
                    in_flight.spawn(upload.put_part(part.into()));
                }
                while let Some(result) = in_flight.join_next().await {
                    part_result(result)?;
                }
                upload.complete().await?;
            }
            UploadState::Closed => {}
        }
        Ok(())
    }

    /// Give up on the upload after `source` failed: cancel the parts still in
    /// flight, abort the multipart upload, and report both failures.
    async fn fail(&mut self, what: &str, source: object_store::Error) -> Error {
        self.buffer.clear();
        let abort_error = match std::mem::replace(&mut self.state, UploadState::Closed) {
            UploadState::Multipart {
                mut upload,
                mut in_flight,
            } => {
                in_flight.shutdown().await;
                upload.abort().await.err()
            }
            UploadState::Buffering | UploadState::Closed => None,
        };
        let message = abort_error.map_or_else(
            || format!("{what} '{}'", self.location),
            |abort_error| {
                format!(
                    "{what} '{}' (aborting the multipart upload also failed, an incomplete upload may remain: {abort_error})",
                    self.location
                )
            },
        );
        unexpected(message, source)
    }
}

/// Upload the local file at `path` to `key` through [`ObjectStoreFileWrite`],
/// so it is never held in memory whole and a failure leaves no upload open.
pub(crate) async fn upload_file(
    store: Arc<dyn ObjectStore>,
    key: ObjPath,
    path: &std::path::Path,
) -> anyhow::Result<()> {
    let mut file = tokio::fs::File::open(path)
        .await
        .with_context(|| format!("open {}", path.display()))?;
    let mut writer = ObjectStoreFileWrite {
        store,
        location: key.to_string(),
        key,
        buffer: BytesMut::new(),
        state: UploadState::Buffering,
        written: 0,
    };
    loop {
        let mut chunk = Vec::new();
        let read = (&mut file)
            .take(WRITER_MULTIPART_THRESHOLD as u64)
            .read_to_end(&mut chunk)
            .await;
        match read {
            Ok(0) => break,
            Ok(_) => writer.write(chunk.into()).await?,
            Err(source) => {
                let source = object_store::Error::Generic {
                    store: "local file",
                    source: Box::new(source),
                };
                return Err(writer
                    .fail("read the file uploaded to", source)
                    .await
                    .into());
            }
        }
    }
    writer.close().await?;
    Ok(())
}

#[async_trait]
impl FileWrite for ObjectStoreFileWrite {
    async fn write(&mut self, bs: Bytes) -> Result<()> {
        if matches!(self.state, UploadState::Closed) {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!("write to closed file '{}'", self.location),
            ));
        }
        self.written += bs.len() as u64;
        self.buffer.extend_from_slice(&bs);
        match self.queue_parts().await {
            Ok(()) => Ok(()),
            Err(e) => Err(self.fail("write to", e).await),
        }
    }

    /// Completes the upload: when this returns the object is complete and visible.
    /// On failure nothing is visible and no upload is left open.
    async fn close(&mut self) -> Result<FileMetadata> {
        if matches!(self.state, UploadState::Closed) {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!("file '{}' is already closed", self.location),
            ));
        }
        match self.finish().await {
            Ok(()) => {
                self.state = UploadState::Closed;
                Ok(FileMetadata { size: self.written })
            }
            Err(e) => Err(self.fail("finish upload of", e).await),
        }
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

    #[test]
    fn keys_are_the_ones_the_scan_reads() {
        let (storage, _store) = storage("ios-keys");
        for key in [
            "plain/path/file.parquet",
            "wh/t~1/data/f.parquet",
            "wh/100%/f.parquet",
            "wh/a#b[c]{d}^e|f<g>h`i\"j*k?l/f",
            "wh//double//slash/f",
            "wh/a/../b/f",
            "wh/./dot/f",
            "wh/trailing/",
        ] {
            let location = url("ios-keys", key);
            assert_eq!(
                storage.object_path(&location).unwrap(),
                crate::table_provider::object_path_for_url(&location),
                "{location}"
            );
        }
        // Path::from encodes rather than interprets `..`, so no traversal.
        let traversal = storage
            .object_path(&url("ios-keys", "wh/a/../b/f"))
            .unwrap();
        assert_eq!(traversal.parts().count(), 5, "{traversal}");
    }

    #[tokio::test]
    async fn an_object_written_under_an_awkward_url_is_found_by_the_scan_key() {
        let (storage, store) = storage("ios-awkward");
        let location = url("ios-awkward", "wh//t~1/100%/f.parquet");
        storage
            .write(&location, Bytes::from_static(b"data"))
            .await
            .unwrap();
        let scan_key = crate::table_provider::object_path_for_url(&location);
        assert_eq!(
            store.get(&scan_key).await.unwrap().bytes().await.unwrap(),
            Bytes::from_static(b"data")
        );
        assert!(storage.exists(&location).await.unwrap());
        let mut writer = storage.writer(&location).await.unwrap();
        writer.write(Bytes::from_static(b"again")).await.unwrap();
        writer.close().await.unwrap();
        assert_eq!(
            store.get(&scan_key).await.unwrap().bytes().await.unwrap(),
            Bytes::from_static(b"again")
        );
    }

    /// A store that fails on request and counts multipart uploads.
    #[derive(Debug)]
    struct FaultState {
        inner: Arc<dyn ObjectStore>,
        fail_put: std::sync::atomic::AtomicBool,
        fail_part: std::sync::atomic::AtomicBool,
        fail_complete: std::sync::atomic::AtomicBool,
        fail_abort: std::sync::atomic::AtomicBool,
        started: std::sync::atomic::AtomicUsize,
        /// Part futures that have been polled at least once.
        parts_polled: Arc<std::sync::atomic::AtomicUsize>,
        finished: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl FaultState {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                inner: Arc::new(object_store::memory::InMemory::new()),
                fail_put: false.into(),
                fail_part: false.into(),
                fail_complete: false.into(),
                fail_abort: false.into(),
                started: 0.into(),
                parts_polled: Arc::new(0.into()),
                finished: Arc::new(0.into()),
            })
        }

        /// Multipart uploads started and neither completed nor aborted.
        fn open_uploads(&self) -> usize {
            use std::sync::atomic::Ordering::SeqCst;
            self.started.load(SeqCst) - self.finished.load(SeqCst)
        }
    }

    impl std::fmt::Display for FaultyStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "FaultyStore")
        }
    }

    fn injected(what: &str) -> object_store::Error {
        object_store::Error::Generic {
            store: "faulty",
            source: format!("injected {what} failure").into(),
        }
    }

    /// The object store the tests hand to the storage; the state is shared so
    /// the test can switch failures on and read the upload counts.
    #[derive(Debug)]
    struct FaultyStore(Arc<FaultState>);

    #[derive(Debug)]
    struct FaultyUpload {
        inner: Box<dyn MultipartUpload>,
        store: Arc<FaultState>,
    }

    #[async_trait]
    impl MultipartUpload for FaultyUpload {
        fn put_part(&mut self, data: object_store::PutPayload) -> object_store::UploadPart {
            use std::sync::atomic::Ordering::SeqCst;
            if self.store.fail_part.load(SeqCst) {
                return Box::pin(async { Err(injected("part")) });
            }
            // Lazy, like S3's: nothing happens until the future is first polled.
            let polled = Arc::clone(&self.store.parts_polled);
            let part = self.inner.put_part(data);
            Box::pin(async move {
                polled.fetch_add(1, SeqCst);
                part.await
            })
        }

        async fn complete(&mut self) -> object_store::Result<object_store::PutResult> {
            use std::sync::atomic::Ordering::SeqCst;
            if self.store.fail_complete.load(SeqCst) {
                return Err(injected("complete"));
            }
            let result = self.inner.complete().await;
            self.store.finished.fetch_add(1, SeqCst);
            result
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            use std::sync::atomic::Ordering::SeqCst;
            let result = self.inner.abort().await;
            if self.store.fail_abort.load(SeqCst) {
                return Err(injected("abort"));
            }
            self.store.finished.fetch_add(1, SeqCst);
            result
        }
    }

    #[async_trait]
    impl ObjectStore for FaultyStore {
        async fn put_opts(
            &self,
            location: &ObjPath,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            if self.0.fail_put.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(injected("put"));
            }
            self.0.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjPath,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.0
                .started
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let inner = self.0.inner.put_multipart_opts(location, opts).await?;
            Ok(Box::new(FaultyUpload {
                inner,
                store: Arc::clone(&self.0),
            }))
        }

        async fn get_opts(
            &self,
            location: &ObjPath,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.0.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<ObjPath>>,
        ) -> BoxStream<'static, object_store::Result<ObjPath>> {
            let store = Arc::clone(&self.0.inner);
            locations
                .then(move |location| {
                    let store = Arc::clone(&store);
                    async move {
                        let location = location?;
                        if location.as_ref().ends_with("locked") {
                            return Err(injected("delete"));
                        }
                        store.delete(&location).await?;
                        Ok(location)
                    }
                })
                .boxed()
        }

        fn list(
            &self,
            prefix: Option<&ObjPath>,
        ) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
            self.0.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.0.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjPath,
            to: &ObjPath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.0.inner.copy_opts(from, to, options).await
        }
    }

    fn faulty_storage() -> (ObjectStoreStorage, Arc<FaultState>) {
        let faulty = FaultState::new();
        let storage = ObjectStoreStorage {
            config: config("ios-faulty"),
            store: Arc::new(FaultyStore(Arc::clone(&faulty))),
        };
        (storage, faulty)
    }

    async fn assert_nothing_left(
        storage: &ObjectStoreStorage,
        faulty: &Arc<FaultState>,
        path: &str,
    ) {
        assert!(!storage.exists(path).await.unwrap(), "no object at {path}");
        assert_eq!(faulty.open_uploads(), 0, "no multipart upload left open");
    }

    #[tokio::test]
    async fn a_failed_part_of_a_file_upload_aborts_it() {
        let (storage, faults) = faulty_storage();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("big");
        std::fs::write(&path, vec![7_u8; WRITER_MULTIPART_THRESHOLD + 1]).unwrap();
        faults
            .fail_part
            .store(true, std::sync::atomic::Ordering::SeqCst);

        let error = upload_file(Arc::clone(&storage.store), ObjPath::from("big"), &path)
            .await
            .unwrap_err();

        assert!(
            format!("{error:#}").contains("injected part failure"),
            "{error:#}"
        );
        assert_eq!(faults.open_uploads(), 0, "the upload is aborted");
        assert!(keys_in(&storage.store).await.is_empty());
    }

    #[tokio::test]
    async fn a_failed_put_on_close_of_a_small_writer_is_an_error_and_leaves_nothing() {
        let (storage, faulty) = faulty_storage();
        let path = url("ios-faulty", "f/small.bin");
        let mut writer = storage.writer(&path).await.unwrap();
        writer.write(Bytes::from_static(b"small")).await.unwrap();
        faulty
            .fail_put
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let Err(error) = writer.close().await else {
            panic!("close must fail");
        };
        assert!(error.to_string().contains(&path), "{error}");
        assert_nothing_left(&storage, &faulty, &path).await;
        assert!(
            writer.close().await.is_err(),
            "a failed writer stays closed"
        );
    }

    #[tokio::test]
    async fn a_failed_part_during_close_of_a_multipart_writer_aborts_the_upload() {
        let (storage, faulty) = faulty_storage();
        let path = url("ios-faulty", "f/large.bin");
        let mut writer = storage.writer(&path).await.unwrap();
        // One full part plus a tail: the multipart upload starts on write, and the
        // parts are sent and awaited on close.
        writer
            .write(Bytes::from(vec![1u8; WRITER_MULTIPART_THRESHOLD + 1]))
            .await
            .unwrap();
        assert_eq!(faulty.open_uploads(), 1);
        faulty
            .fail_part
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let Err(error) = writer.close().await else {
            panic!("close must fail");
        };
        assert!(error.to_string().contains(&path), "{error}");
        assert_nothing_left(&storage, &faulty, &path).await;
    }

    #[tokio::test]
    async fn a_failed_completion_aborts_the_upload() {
        let (storage, faulty) = faulty_storage();
        let path = url("ios-faulty", "f/complete.bin");
        let mut writer = storage.writer(&path).await.unwrap();
        writer
            .write(Bytes::from(vec![1u8; WRITER_MULTIPART_THRESHOLD * 2]))
            .await
            .unwrap();
        faulty
            .fail_complete
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(writer.close().await.is_err());
        assert_nothing_left(&storage, &faulty, &path).await;
    }

    #[tokio::test]
    async fn parts_failing_while_writing_abort_the_upload_without_a_panic() {
        let (storage, faulty) = faulty_storage();
        let path = url("ios-faulty", "f/write.bin");
        let mut writer = storage.writer(&path).await.unwrap();
        writer
            .write(Bytes::from(vec![1u8; WRITER_MULTIPART_THRESHOLD + 1]))
            .await
            .unwrap();
        faulty
            .fail_part
            .store(true, std::sync::atomic::Ordering::SeqCst);
        // Enough parts to fill the in-flight window, so the failure surfaces here.
        let error = writer
            .write(Bytes::from(vec![
                2u8;
                WRITER_MULTIPART_THRESHOLD
                    * MAX_PARTS_IN_FLIGHT
            ]))
            .await
            .unwrap_err();
        assert!(error.to_string().contains(&path), "{error}");
        assert_nothing_left(&storage, &faulty, &path).await;
        assert!(writer.write(Bytes::from_static(b"x")).await.is_err());
        assert!(writer.close().await.is_err());
    }

    #[tokio::test]
    async fn a_failing_abort_is_reported_not_swallowed() {
        let (storage, faulty) = faulty_storage();
        let path = url("ios-faulty", "f/abort.bin");
        let mut writer = storage.writer(&path).await.unwrap();
        writer
            .write(Bytes::from(vec![1u8; WRITER_MULTIPART_THRESHOLD * 2]))
            .await
            .unwrap();
        for flag in [&faulty.fail_complete, &faulty.fail_abort] {
            flag.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        let Err(error) = writer.close().await else {
            panic!("close must fail");
        };
        let text = format!("{error:#}");
        assert!(
            text.contains("aborting the multipart upload also failed") && text.contains("abort"),
            "{text}"
        );
        assert_eq!(faulty.open_uploads(), 1, "the upload really is left open");
    }

    #[tokio::test]
    async fn queued_parts_upload_in_the_background_without_waiting_for_more_writes() {
        use std::sync::atomic::Ordering::SeqCst;
        let (storage, faulty) = faulty_storage();
        let path = url("ios-faulty", "f/background.bin");
        let mut writer = storage.writer(&path).await.unwrap();
        // Three full parts and a byte: three parts are queued, fewer than the
        // in-flight window, so nothing forces them to be awaited.
        writer
            .write(Bytes::from(vec![3u8; WRITER_MULTIPART_THRESHOLD * 3 + 1]))
            .await
            .unwrap();
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            faulty.parts_polled.load(SeqCst),
            3,
            "every queued part has started before close"
        );
        writer.close().await.unwrap();
        assert_eq!(faulty.parts_polled.load(SeqCst), 4);
        assert_eq!(
            storage.metadata(&path).await.unwrap().size,
            (WRITER_MULTIPART_THRESHOLD * 3 + 1) as u64
        );
    }

    #[tokio::test]
    async fn a_key_that_cannot_be_deleted_does_not_stop_the_others() {
        let (storage, faults) = faulty_storage();
        let urls: Vec<String> = ["a", "b-locked", "c"]
            .map(|key| url("ios-faulty", key))
            .to_vec();
        for url in &urls {
            storage.write(url, Bytes::from_static(b"x")).await.unwrap();
        }

        let error = storage
            .delete_stream(futures::stream::iter(urls).boxed())
            .await
            .expect_err("one key cannot be deleted");

        assert!(error.to_string().contains("delete"), "{error}");
        assert_eq!(keys_in(&faults.inner).await, ["b-locked"]);
    }
}
