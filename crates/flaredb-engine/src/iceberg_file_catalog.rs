// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! A small file-backed Iceberg catalog that runs inside the `FlareDB` process.
//!
//! One binary on a laptop has no REST catalog and no S3, so this catalog keeps
//! exactly one metadata pointer per table on local disk. It implements
//! [`iceberg::Catalog`] and is modelled on iceberg-rust's `MemoryCatalog`, with
//! the namespace state kept on disk instead of in memory.
//!
//! # Layout
//!
//! ```text
//! <catalog dir>/LOCK                           exclusive lock, held while the catalog lives
//! <catalog dir>/namespaces/<ns>.json           one file per namespace: its identifier and properties
//! <catalog dir>/tables/<ns>.<table>.json       one pointer per table: names its current metadata JSON
//! ```
//!
//! `<table>` is the hex encoding of the table name's UTF-8 bytes. `<ns>` is the hex
//! encoding of each namespace part, joined with `-` (hex never produces `-` or
//! `.`), so distinct names never share a file and any Iceberg name is a safe
//! file name. The identifier is also stored inside each record and checked on
//! read. Hex doubles the length, so a name whose record file name would pass
//! 212 bytes is rejected before anything is written.
//! The metadata JSON, manifests and data files live under the warehouse location
//! and are read and written through the [`FileIO`] given at construction, as
//! Iceberg lays them out. Only the pointers and the lock are local, so a
//! different `FileIO` (for example an object store) can hold table data and
//! metadata while the pointers stay on local disk.
//!
//! # Commit
//!
//! `update_table` takes the catalog's async mutex, loads the table from its
//! current pointer, applies the [`TableCommit`] (which checks its requirements
//! against that table), writes the new metadata JSON through the `FileIO`, then
//! swaps the pointer: write a temp file, fsync it, rename it over the pointer and
//! fsync the directory. A crash before the rename leaves the old pointer and an
//! unreferenced metadata file; after it, the new pointer.
//!
//! # Single writer
//!
//! Opening the catalog takes an exclusive lock on `LOCK` and keeps it until the
//! catalog is dropped. A second open on the same directory fails with an error
//! that names the directory.

use crate::durable_file::{sync_directory, write_file_atomically};
use std::collections::HashMap;
use std::fs::{File, TryLockError};
use std::path::{Path, PathBuf};
use std::str::FromStr;

use anyhow::Context as _;
use async_trait::async_trait;
use iceberg::io::FileIO;
use iceberg::spec::{TableMetadata, TableMetadataBuilder};
use iceberg::table::Table;
use iceberg::{
    Catalog, Error, ErrorKind, MetadataLocation, Namespace, NamespaceIdent, Result, Runtime,
    TableCommit, TableCreation, TableIdent, UpdateTableResult,
};
use serde::{Deserialize, Serialize};

/// Namespace `location` property: where its tables live when set.
const LOCATION: &str = "location";
const LOCK_FILE: &str = "LOCK";
const NAMESPACES_DIR: &str = "namespaces";
const TABLES_DIR: &str = "tables";
const RECORD_EXTENSION: &str = "json";

/// On-disk record of one namespace.
#[derive(Debug, Serialize, Deserialize)]
struct NamespaceRecord {
    namespace: Vec<String>,
    properties: HashMap<String, String>,
}

/// On-disk pointer to one table's current metadata JSON.
#[derive(Debug, Serialize, Deserialize)]
struct TablePointer {
    namespace: Vec<String>,
    name: String,
    metadata_location: String,
}

/// File-backed Iceberg catalog. See the module documentation for the layout.
pub struct FileCatalog {
    dir: PathBuf,
    warehouse: String,
    file_io: FileIO,
    runtime: Runtime,
    /// Serialises every catalog mutation; the lock file excludes other processes.
    write_lock: tokio::sync::Mutex<()>,
    /// Held for the catalog's lifetime; dropping it releases the directory lock.
    _lock: File,
}

impl std::fmt::Debug for FileCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileCatalog")
            .field("dir", &self.dir)
            .field("warehouse", &self.warehouse)
            .finish_non_exhaustive()
    }
}

fn unexpected(message: String, source: impl Into<anyhow::Error>) -> Error {
    Error::new(ErrorKind::Unexpected, message).with_source(source)
}

fn namespace_not_found(namespace: &NamespaceIdent) -> Error {
    Error::new(
        ErrorKind::NamespaceNotFound,
        format!("No such namespace: {namespace:?}"),
    )
}

fn table_not_found(table: &TableIdent) -> Error {
    Error::new(
        ErrorKind::TableNotFound,
        format!("No such table: {table:?}"),
    )
}

fn encode_name(name: &str) -> String {
    use std::fmt::Write as _;
    name.bytes().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}

/// Hex of each namespace part, joined by `-` (which hex never produces).
fn namespace_file_stem(namespace: &NamespaceIdent) -> String {
    namespace
        .iter()
        .map(|part| encode_name(part))
        .collect::<Vec<_>>()
        .join("-")
}

/// Longest record file name: 255 bytes minus the temp-file decoration
/// (`.` + name + `.` + 36-byte uuid + `.tmp`).
const MAX_RECORD_FILE_NAME: usize = 255 - 43;

fn checked_record_name(file_name: String, what: &str) -> Result<String> {
    if file_name.len() > MAX_RECORD_FILE_NAME {
        return Err(Error::new(
            ErrorKind::DataInvalid,
            format!(
                "{what} is too long for the file catalog: its record file name would be {} bytes (limit {MAX_RECORD_FILE_NAME}); each name byte takes two",
                file_name.len()
            ),
        ));
    }
    Ok(file_name)
}

fn is_record_file(path: &Path) -> bool {
    path.extension().and_then(|e| e.to_str()) == Some(RECORD_EXTENSION)
        && path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| !n.starts_with('.'))
}

async fn blocking<T: Send + 'static>(
    what: String,
    work: impl FnOnce() -> std::io::Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|e| unexpected(format!("{what}: blocking task failed"), e))?
        .map_err(|e| unexpected(format!("{what}: I/O error"), e))
}

/// The local file behind a metadata location, if it is on the local filesystem
/// (the read side treats anything that is not a URL as a local path).
fn local_path_of(location: &str) -> Option<PathBuf> {
    (!location.contains("://") && Path::new(location).is_absolute())
        .then(|| PathBuf::from(location))
}

/// Make a written local file and its directory entry durable.
fn fsync_file_and_parent(path: &Path) -> std::io::Result<()> {
    File::open(path)?.sync_all()?;
    path.parent().map_or(Ok(()), sync_directory)
}

/// Write the metadata JSON through `file_io` (keeping iceberg's compression-codec
/// handling), then make it durable before any pointer can name it. On local
/// storage `TableMetadata::write_to` is a plain file write with no fsync of the
/// file or of its directory, so for a local location both are fsynced here; on
/// object storage the write is complete when `write_to` returns.
async fn write_metadata(
    metadata: &TableMetadata,
    file_io: &FileIO,
    location: &MetadataLocation,
) -> Result<()> {
    metadata.write_to(file_io, location).await?;
    let location = location.to_string();
    if let Some(path) = local_path_of(&location) {
        blocking(format!("fsync metadata file '{location}'"), move || {
            fsync_file_and_parent(&path)
        })
        .await?;
    }
    Ok(())
}

impl FileCatalog {
    /// Open the catalog stored in `catalog_dir`, creating it if needed.
    ///
    /// `warehouse` is the location under which new tables are created (used when
    /// neither the table nor its namespace names one); `file_io` reads and writes
    /// everything under it. Use a plain absolute path with a local `FileIO`
    /// (`LocalFsStorageFactory`): a `file://` URL would be read back as a relative
    /// path by the read side. For `s3://bucket/prefix`, build `file_io` from
    /// [`ObjectStoreStorageFactory`](crate::iceberg_object_store::ObjectStoreStorageFactory)
    /// with the same bucket's configuration.
    ///
    /// # Errors
    /// Fails if the directory cannot be created, or if another `FlareDB` process
    /// (or another catalog in this process) already holds its lock.
    pub fn open(
        catalog_dir: &Path,
        warehouse: impl Into<String>,
        file_io: FileIO,
    ) -> anyhow::Result<Self> {
        for dir in [
            catalog_dir.to_path_buf(),
            catalog_dir.join(NAMESPACES_DIR),
            catalog_dir.join(TABLES_DIR),
        ] {
            std::fs::create_dir_all(&dir)
                .with_context(|| format!("create catalog directory '{}'", dir.display()))?;
        }
        let lock_path = catalog_dir.join(LOCK_FILE);
        let lock = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&lock_path)
            .with_context(|| format!("open catalog lock '{}'", lock_path.display()))?;
        // Make the new directory entries (LOCK, namespaces/, tables/ and the
        // catalog directory itself) durable before anything is committed.
        for dir in [Some(catalog_dir), catalog_dir.parent()]
            .into_iter()
            .flatten()
        {
            if dir.as_os_str().is_empty() {
                continue;
            }
            sync_directory(dir)
                .with_context(|| format!("fsync catalog directory '{}'", dir.display()))?;
        }
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => anyhow::bail!(
                "catalog directory '{}' is in use: another FlareDB process holds the lock on '{}'",
                catalog_dir.display(),
                lock_path.display()
            ),
            Err(TryLockError::Error(error)) => {
                return Err(error)
                    .with_context(|| format!("lock catalog file '{}'", lock_path.display()));
            }
        }
        Ok(Self {
            dir: catalog_dir.to_path_buf(),
            warehouse: warehouse.into(),
            file_io,
            runtime: Runtime::try_current()
                .context("opening a file catalog needs a running tokio runtime")?,
            write_lock: tokio::sync::Mutex::new(()),
            _lock: lock,
        })
    }

    fn namespace_path(&self, namespace: &NamespaceIdent) -> Result<PathBuf> {
        let name = checked_record_name(
            format!("{}.{RECORD_EXTENSION}", namespace_file_stem(namespace)),
            &format!("namespace {namespace:?}"),
        )?;
        Ok(self.dir.join(NAMESPACES_DIR).join(name))
    }

    fn table_path(&self, table: &TableIdent) -> Result<PathBuf> {
        let name = checked_record_name(
            format!(
                "{}.{}.{RECORD_EXTENSION}",
                namespace_file_stem(table.namespace()),
                encode_name(table.name())
            ),
            &format!("table {table:?}"),
        )?;
        Ok(self.dir.join(TABLES_DIR).join(name))
    }

    async fn read_record<T: for<'de> Deserialize<'de> + Send + 'static>(
        path: PathBuf,
    ) -> Result<Option<T>> {
        let display = path.display().to_string();
        let bytes = match tokio::fs::read(&path).await {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => {
                return Err(unexpected(
                    format!("read catalog record '{display}'"),
                    error,
                ));
            }
        };
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|e| unexpected(format!("parse catalog record '{display}'"), e))
    }

    async fn write_record<T: Serialize + Sync>(path: PathBuf, record: &T) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(record)
            .map_err(|e| unexpected("serialize catalog record".to_owned(), e))?;
        blocking(
            format!("write catalog record '{}'", path.display()),
            move || write_file_atomically(&path, &bytes),
        )
        .await
    }

    async fn remove_record(path: PathBuf) -> Result<()> {
        blocking(
            format!("remove catalog record '{}'", path.display()),
            move || {
                std::fs::remove_file(&path)?;
                path.parent().map_or(Ok(()), sync_directory)
            },
        )
        .await
    }

    async fn list_records<T: for<'de> Deserialize<'de> + Send + 'static>(
        &self,
        subdir: &'static str,
    ) -> Result<Vec<T>> {
        let dir = self.dir.join(subdir);
        let paths = blocking(
            format!("list catalog records in '{}'", dir.display()),
            move || {
                let mut paths = Vec::new();
                for entry in std::fs::read_dir(&dir)? {
                    let path = entry?.path();
                    if is_record_file(&path) {
                        paths.push(path);
                    }
                }
                paths.sort();
                Ok(paths)
            },
        )
        .await?;
        let mut records = Vec::with_capacity(paths.len());
        for path in paths {
            if let Some(record) = Self::read_record(path).await? {
                records.push(record);
            }
        }
        Ok(records)
    }

    /// The stored record for `namespace`, if any. The stored identifier is
    /// checked against the requested one, so a file-name collision is an error
    /// rather than the wrong namespace.
    async fn find_namespace(&self, namespace: &NamespaceIdent) -> Result<Option<NamespaceRecord>> {
        let path = self.namespace_path(namespace)?;
        let Some(record) = Self::read_record::<NamespaceRecord>(path.clone()).await? else {
            return Ok(None);
        };
        if !record.namespace.iter().eq(namespace.iter()) {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "catalog record '{}' holds namespace {:?}, not {namespace:?}",
                    path.display(),
                    record.namespace
                ),
            ));
        }
        Ok(Some(record))
    }

    async fn read_namespace(&self, namespace: &NamespaceIdent) -> Result<NamespaceRecord> {
        self.find_namespace(namespace)
            .await?
            .ok_or_else(|| namespace_not_found(namespace))
    }

    async fn find_pointer(&self, table: &TableIdent) -> Result<Option<TablePointer>> {
        let path = self.table_path(table)?;
        let Some(pointer) = Self::read_record::<TablePointer>(path.clone()).await? else {
            return Ok(None);
        };
        if !pointer.namespace.iter().eq(table.namespace().iter()) || pointer.name != table.name {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!(
                    "catalog record '{}' holds table {:?}.{}, not {table:?}",
                    path.display(),
                    pointer.namespace,
                    pointer.name
                ),
            ));
        }
        Ok(Some(pointer))
    }

    async fn read_pointer(&self, table: &TableIdent) -> Result<TablePointer> {
        self.find_pointer(table)
            .await?
            .ok_or_else(|| table_not_found(table))
    }

    async fn table_from_location(
        &self,
        identifier: &TableIdent,
        metadata_location: &str,
        metadata: Option<TableMetadata>,
    ) -> Result<Table> {
        let metadata = match metadata {
            Some(metadata) => metadata,
            None => TableMetadata::read_from(&self.file_io, metadata_location).await?,
        };
        Table::builder()
            .identifier(identifier.clone())
            .metadata(metadata)
            .metadata_location(metadata_location.to_owned())
            .file_io(self.file_io.clone())
            .runtime(self.runtime.clone())
            .build()
    }

    async fn load_table_from_pointer(&self, identifier: &TableIdent) -> Result<Table> {
        let pointer = self.read_pointer(identifier).await?;
        self.table_from_location(identifier, &pointer.metadata_location, None)
            .await
    }

    /// Apply `commit` to the table at its current pointer and write the new
    /// metadata JSON, without moving the pointer. The caller holds `write_lock`.
    async fn stage_commit(&self, commit: TableCommit) -> Result<(Table, Table)> {
        let current = self.load_table_from_pointer(commit.identifier()).await?;
        let staged = commit.apply(current.clone())?;
        let location = MetadataLocation::from_str(staged.metadata_location_result()?)?;
        write_metadata(staged.metadata(), staged.file_io(), &location).await?;
        Ok((current, staged))
    }

    /// Point the table at the metadata file of `staged`. The caller holds `write_lock`.
    async fn swap_pointer(&self, staged: &Table) -> Result<()> {
        let identifier = staged.identifier();
        let mut pointer = self.read_pointer(identifier).await?;
        pointer.metadata_location = staged.metadata_location_result()?.to_owned();
        Self::write_record(self.table_path(identifier)?, &pointer).await
    }

    async fn table_pointers(&self) -> Result<Vec<TablePointer>> {
        self.list_records(TABLES_DIR).await
    }

    async fn namespace_records(&self) -> Result<Vec<NamespaceRecord>> {
        self.list_records(NAMESPACES_DIR).await
    }
}

fn unsupported(operation: &str) -> Error {
    Error::new(
        ErrorKind::FeatureUnsupported,
        format!("FileCatalog does not support {operation}: no caller needs it yet"),
    )
}

#[async_trait]
impl Catalog for FileCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Vec<NamespaceIdent>> {
        if let Some(parent) = parent {
            self.read_namespace(parent).await?;
        }
        let depth = parent.map_or(0, |p| p.len());
        let mut found = Vec::new();
        for record in self.namespace_records().await? {
            let ident = NamespaceIdent::from_vec(record.namespace)?;
            let is_child = ident.len() == depth + 1
                && parent.is_none_or(|p| ident.iter().zip(p.iter()).all(|(a, b)| a == b));
            if is_child {
                found.push(ident);
            }
        }
        Ok(found)
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<Namespace> {
        let _guard = self.write_lock.lock().await;
        if let Some(parent) = namespace.parent() {
            self.read_namespace(&parent).await?;
        }
        if self.find_namespace(namespace).await?.is_some() {
            return Err(Error::new(
                ErrorKind::NamespaceAlreadyExists,
                format!("Cannot create namespace {namespace:?}. Namespace already exists."),
            ));
        }
        let record = NamespaceRecord {
            namespace: namespace.iter().cloned().collect(),
            properties: properties.clone(),
        };
        Self::write_record(self.namespace_path(namespace)?, &record).await?;
        Ok(Namespace::with_properties(namespace.clone(), properties))
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        let record = self.read_namespace(namespace).await?;
        Ok(Namespace::with_properties(
            namespace.clone(),
            record.properties,
        ))
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool> {
        Ok(self.find_namespace(namespace).await?.is_some())
    }

    /// The properties must be the full set of namespace properties.
    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        let _guard = self.write_lock.lock().await;
        let mut record = self.read_namespace(namespace).await?;
        record.properties = properties;
        Self::write_record(self.namespace_path(namespace)?, &record).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        let _guard = self.write_lock.lock().await;
        self.read_namespace(namespace).await?;
        let has_children = self
            .namespace_records()
            .await?
            .iter()
            .any(|r| r.namespace.len() > namespace.len() && r.namespace.starts_with(namespace));
        let has_tables = self
            .table_pointers()
            .await?
            .iter()
            .any(|p| p.namespace.iter().eq(namespace.iter()));
        if has_children || has_tables {
            return Err(Error::new(
                ErrorKind::DataInvalid,
                format!("Cannot drop namespace {namespace:?}: it still has tables or namespaces"),
            ));
        }
        Self::remove_record(self.namespace_path(namespace)?).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        self.read_namespace(namespace).await?;
        Ok(self
            .table_pointers()
            .await?
            .into_iter()
            .filter(|p| p.namespace.iter().eq(namespace.iter()))
            .map(|p| TableIdent::new(namespace.clone(), p.name))
            .collect())
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> Result<Table> {
        let _guard = self.write_lock.lock().await;
        let namespace_record = self.read_namespace(namespace).await?;
        let identifier = TableIdent::new(namespace.clone(), creation.name.clone());
        if self.find_pointer(&identifier).await?.is_some() {
            return Err(Error::new(
                ErrorKind::TableAlreadyExists,
                format!("Cannot create table {identifier:?}. Table already exists."),
            ));
        }
        let creation = if creation.location.is_some() {
            creation
        } else {
            let prefix = namespace_record
                .properties
                .get(LOCATION)
                .cloned()
                .unwrap_or_else(|| format!("{}/{}", self.warehouse, namespace.join("/")));
            TableCreation {
                location: Some(format!("{prefix}/{}", identifier.name())),
                ..creation
            }
        };
        let metadata = TableMetadataBuilder::from_table_creation(creation)?
            .build()?
            .metadata;
        let location = MetadataLocation::try_new_with_metadata(&metadata)?;
        write_metadata(&metadata, &self.file_io, &location).await?;
        let pointer = TablePointer {
            namespace: namespace.iter().cloned().collect(),
            name: identifier.name().to_owned(),
            metadata_location: location.to_string(),
        };
        Self::write_record(self.table_path(&identifier)?, &pointer).await?;
        self.table_from_location(&identifier, &pointer.metadata_location, Some(metadata))
            .await
    }

    async fn load_table(&self, table: &TableIdent) -> Result<Table> {
        self.load_table_from_pointer(table).await
    }

    async fn drop_table(&self, table: &TableIdent) -> Result<()> {
        let _guard = self.write_lock.lock().await;
        self.read_pointer(table).await?;
        Self::remove_record(self.table_path(table)?).await
    }

    async fn purge_table(&self, _table: &TableIdent) -> Result<()> {
        Err(unsupported("purge_table"))
    }

    async fn table_exists(&self, table: &TableIdent) -> Result<bool> {
        self.read_namespace(table.namespace()).await?;
        Ok(self.find_pointer(table).await?.is_some())
    }

    async fn rename_table(&self, _src: &TableIdent, _dest: &TableIdent) -> Result<()> {
        Err(unsupported("rename_table"))
    }

    async fn register_table(
        &self,
        _table: &TableIdent,
        _metadata_location: String,
    ) -> Result<Table> {
        Err(unsupported("register_table"))
    }

    async fn unregister_table(&self, _table: &TableIdent) -> Result<Table> {
        Err(unsupported("unregister_table"))
    }

    async fn update_table(&self, commit: TableCommit) -> Result<UpdateTableResult> {
        let guard = self.write_lock.lock().await;
        let (base, staged) = self.stage_commit(commit).await?;
        self.swap_pointer(&staged).await?;
        drop(guard);
        // Metadata versions that left the log, where the table asks for their
        // deletion, as a REST catalog server does. The commit does not wait.
        let (file_io, committed) = (self.file_io.clone(), staged.metadata_ref());
        tokio::spawn(async move {
            iceberg::delete_removed_metadata_files(&file_io, base.metadata(), &committed).await;
        });
        Ok(UpdateTableResult::builder()
            .metadata_location(staged.metadata_location_result()?)
            .metadata(staged.metadata_ref())
            .build())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use datafusion::arrow::record_batch::RecordBatch;
    use iceberg::io::{FileIOBuilder, LocalFsStorageFactory};
    use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
    use iceberg::transaction::{ApplyTransactionAction, Transaction};
    use tempfile::TempDir;

    use super::*;
    use crate::iceberg_sink::{
        CommittedSegmentInfo, IcebergSink, OffsetWatermark, SegmentCommit, SegmentWriteConfig,
    };
    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

    fn local_file_io() -> FileIO {
        FileIOBuilder::new(Arc::new(LocalFsStorageFactory)).build()
    }

    fn warehouse_of(dir: &TempDir) -> String {
        dir.path()
            .join("warehouse")
            .to_str()
            .expect("utf8 path")
            .to_owned()
    }

    fn open(dir: &TempDir) -> anyhow::Result<FileCatalog> {
        FileCatalog::open(
            &dir.path().join("catalog"),
            warehouse_of(dir),
            local_file_io(),
        )
    }

    /// The real file catalog with two test seams: `load_table` returns `base`
    /// (the view a transaction was built from) and `update_table` captures the
    /// commit a transaction would send instead of applying it. Everything else
    /// delegates, so the commit is exactly what the normal path produces.
    #[derive(Debug)]
    struct CapturingCatalog {
        inner: FileCatalog,
        base: Table,
        captured: std::sync::Mutex<Option<TableCommit>>,
    }

    impl CapturingCatalog {
        fn new(inner: FileCatalog, base: Table) -> Self {
            Self {
                inner,
                base,
                captured: std::sync::Mutex::new(None),
            }
        }

        fn take(&self) -> Option<TableCommit> {
            self.captured.lock().expect("captured commit").take()
        }

        fn inner(&self) -> &FileCatalog {
            &self.inner
        }
    }

    #[async_trait]
    impl Catalog for CapturingCatalog {
        async fn list_namespaces(
            &self,
            parent: Option<&NamespaceIdent>,
        ) -> Result<Vec<NamespaceIdent>> {
            self.inner.list_namespaces(parent).await
        }

        async fn create_namespace(
            &self,
            namespace: &NamespaceIdent,
            properties: HashMap<String, String>,
        ) -> Result<Namespace> {
            self.inner.create_namespace(namespace, properties).await
        }

        async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
            self.inner.get_namespace(namespace).await
        }

        async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool> {
            self.inner.namespace_exists(namespace).await
        }

        async fn update_namespace(
            &self,
            namespace: &NamespaceIdent,
            properties: HashMap<String, String>,
        ) -> Result<()> {
            self.inner.update_namespace(namespace, properties).await
        }

        async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
            self.inner.drop_namespace(namespace).await
        }

        async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
            self.inner.list_tables(namespace).await
        }

        async fn create_table(
            &self,
            namespace: &NamespaceIdent,
            creation: TableCreation,
        ) -> Result<Table> {
            self.inner.create_table(namespace, creation).await
        }

        async fn load_table(&self, _table: &TableIdent) -> Result<Table> {
            Ok(self.base.clone())
        }

        async fn drop_table(&self, table: &TableIdent) -> Result<()> {
            self.inner.drop_table(table).await
        }

        async fn purge_table(&self, table: &TableIdent) -> Result<()> {
            self.inner.purge_table(table).await
        }

        async fn table_exists(&self, table: &TableIdent) -> Result<bool> {
            self.inner.table_exists(table).await
        }

        async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> Result<()> {
            self.inner.rename_table(src, dest).await
        }

        async fn register_table(
            &self,
            table: &TableIdent,
            metadata_location: String,
        ) -> Result<Table> {
            self.inner.register_table(table, metadata_location).await
        }

        async fn unregister_table(&self, table: &TableIdent) -> Result<Table> {
            self.inner.unregister_table(table).await
        }

        async fn update_table(&self, commit: TableCommit) -> Result<UpdateTableResult> {
            *self.captured.lock().expect("captured commit") = Some(commit);
            Ok(UpdateTableResult::builder()
                .metadata_location(self.base.metadata_location_result()?)
                .metadata(self.base.metadata_ref())
                .build())
        }
    }

    fn creation(name: &str, properties: &[(&str, &str)]) -> TableCreation {
        TableCreation::builder()
            .name(name.to_owned())
            .schema(
                Schema::builder()
                    .with_fields(vec![
                        NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                    ])
                    .build()
                    .expect("schema"),
            )
            .properties(
                properties
                    .iter()
                    .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                    .collect::<HashMap<_, _>>(),
            )
            .build()
    }

    async fn set_property(catalog: &FileCatalog, table: &Table, key: &str, value: &str) -> Table {
        let tx = Transaction::new(table);
        tx.update_table_properties()
            .set(key.to_owned(), value.to_owned())
            .apply(tx)
            .expect("apply")
            .commit(catalog)
            .await
            .expect("commit")
    }

    #[tokio::test]
    async fn namespaces_tables_and_properties_round_trip() {
        let dir = TempDir::new().unwrap();
        let catalog = open(&dir).unwrap();
        let ns = NamespaceIdent::new("db".to_owned());
        catalog
            .create_namespace(&ns, HashMap::from([("owner".to_owned(), "x".to_owned())]))
            .await
            .unwrap();
        assert!(catalog.namespace_exists(&ns).await.unwrap());
        assert_eq!(
            catalog
                .get_namespace(&ns)
                .await
                .unwrap()
                .properties()
                .get("owner"),
            Some(&"x".to_owned())
        );
        assert_eq!(
            catalog.list_namespaces(None).await.unwrap(),
            vec![ns.clone()]
        );
        let duplicate = catalog.create_namespace(&ns, HashMap::new()).await;
        assert_eq!(
            duplicate.unwrap_err().kind(),
            ErrorKind::NamespaceAlreadyExists
        );

        let created = catalog
            .create_table(&ns, creation("t", &[("a", "1")]))
            .await
            .unwrap();
        assert_eq!(
            created.metadata().properties().get("a"),
            Some(&"1".to_owned())
        );
        let ident = TableIdent::new(ns.clone(), "t".to_owned());
        assert!(catalog.table_exists(&ident).await.unwrap());
        assert_eq!(catalog.list_tables(&ns).await.unwrap(), vec![ident.clone()]);
        assert_eq!(
            catalog
                .create_table(&ns, creation("t", &[]))
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::TableAlreadyExists
        );
        assert_eq!(
            catalog.drop_namespace(&ns).await.unwrap_err().kind(),
            ErrorKind::DataInvalid,
            "a namespace with tables cannot be dropped"
        );

        catalog.drop_table(&ident).await.unwrap();
        assert!(!catalog.table_exists(&ident).await.unwrap());
        assert_eq!(
            catalog.load_table(&ident).await.unwrap_err().kind(),
            ErrorKind::TableNotFound
        );
        catalog.drop_namespace(&ns).await.unwrap();
        assert!(!catalog.namespace_exists(&ns).await.unwrap());
    }

    #[tokio::test]
    async fn nested_namespaces_need_their_parent() {
        let dir = TempDir::new().unwrap();
        let catalog = open(&dir).unwrap();
        let child = NamespaceIdent::from_strs(["a", "b"]).unwrap();
        assert_eq!(
            catalog
                .create_namespace(&child, HashMap::new())
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::NamespaceNotFound
        );
        let parent = NamespaceIdent::new("a".to_owned());
        catalog
            .create_namespace(&parent, HashMap::new())
            .await
            .unwrap();
        catalog
            .create_namespace(&child, HashMap::new())
            .await
            .unwrap();
        assert_eq!(
            catalog.list_namespaces(Some(&parent)).await.unwrap(),
            vec![child]
        );
        assert_eq!(catalog.list_namespaces(None).await.unwrap(), vec![parent]);
    }

    #[tokio::test]
    async fn appended_data_and_property_changes_survive_reload() {
        let dir = TempDir::new().unwrap();
        let catalog = open(&dir).unwrap();
        let ns = NamespaceIdent::new("db".to_owned());
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
        let table = catalog.create_table(&ns, creation("t", &[])).await.unwrap();
        let ident = table.identifier().clone();

        // A fast_append carrying snapshot properties produces a snapshot commit
        // (real data files are committed in the sink restart test).
        let tx = Transaction::new(&table);
        let table = tx
            .fast_append()
            .set_snapshot_properties(HashMap::from([("seg".to_owned(), "1".to_owned())]))
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();
        assert!(table.metadata().current_snapshot_id().is_some());
        let snapshot = table.metadata().current_snapshot_id();

        let table = set_property(&catalog, &table, "k", "v").await;
        let tx = Transaction::new(&table);
        let table = tx
            .update_table_properties()
            .set("other".to_owned(), "o".to_owned())
            .remove("k".to_owned())
            .apply(tx)
            .unwrap()
            .commit(&catalog)
            .await
            .unwrap();
        assert!(table.metadata().properties().get("k").is_none());

        let reloaded = catalog.load_table(&ident).await.unwrap();
        assert_eq!(reloaded.metadata().current_snapshot_id(), snapshot);
        assert_eq!(
            reloaded.metadata().properties().get("other"),
            Some(&"o".to_owned())
        );
        assert!(reloaded.metadata().properties().get("k").is_none());
        assert_eq!(
            reloaded.metadata_location(),
            table.metadata_location(),
            "load_table follows the pointer to the last commit"
        );
    }

    async fn append(catalog: &FileCatalog, table: &Table) -> Table {
        let tx = Transaction::new(table);
        tx.fast_append()
            .set_snapshot_properties(HashMap::from([("seg".to_owned(), "1".to_owned())]))
            .apply(tx)
            .unwrap()
            .commit(catalog)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_commit_built_from_a_stale_table_is_rejected() {
        let dir = TempDir::new().unwrap();
        let catalog = open(&dir).unwrap();
        let ns = NamespaceIdent::new("db".to_owned());
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
        let created = catalog.create_table(&ns, creation("t", &[])).await.unwrap();
        let stale = append(&catalog, &created).await;
        let first = stale.metadata().current_snapshot_id().unwrap();
        let current = append(&catalog, &stale).await;
        let second = current.metadata().current_snapshot_id().unwrap();
        assert_ne!(first, second);

        // The transaction is built over the stale view, so its requirement is
        // "main is still the first snapshot"; the capture is the exact commit the
        // normal transaction path would send to the catalog.
        let capturing = CapturingCatalog::new(catalog, stale.clone());
        let transaction = Transaction::new(&stale);
        let transaction = transaction
            .fast_append()
            .set_snapshot_properties(HashMap::from([("seg".to_owned(), "2".to_owned())]))
            .apply(transaction)
            .unwrap();
        transaction.commit(&capturing).await.unwrap();
        let commit = capturing.take().expect("transaction commit");

        // Against the current pointer that requirement fails.
        let error = capturing.inner().update_table(commit).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::CatalogCommitConflicts, "{error}");
        let reloaded = capturing
            .inner()
            .load_table(stale.identifier())
            .await
            .unwrap();
        assert_eq!(reloaded.metadata().current_snapshot_id(), Some(second));
    }

    #[tokio::test]
    async fn a_crash_before_the_pointer_swap_leaves_the_previous_snapshot() {
        let dir = TempDir::new().unwrap();
        let ns = NamespaceIdent::new("db".to_owned());
        let ident = TableIdent::new(ns.clone(), "t".to_owned());
        let (before, snapshot, staged_location) = {
            let catalog = open(&dir).unwrap();
            catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
            let table = catalog.create_table(&ns, creation("t", &[])).await.unwrap();
            let table = append(&catalog, &table).await;
            let snapshot = table.metadata().current_snapshot_id().unwrap();
            let before = table.metadata_location().unwrap().to_owned();

            // Capture what the normal transaction path would commit.
            let capturing = CapturingCatalog::new(catalog, table.clone());
            let transaction = Transaction::new(&table);
            let transaction = transaction
                .fast_append()
                .set_snapshot_properties(HashMap::from([("seg".to_owned(), "2".to_owned())]))
                .apply(transaction)
                .unwrap();
            transaction.commit(&capturing).await.unwrap();
            let commit = capturing.take().expect("transaction commit");

            // Drive the first half of update_table only: the new metadata file is
            // written, the pointer is not swapped.
            let (_, staged) = capturing.inner().stage_commit(commit).await.unwrap();
            let staged_location = staged.metadata_location().unwrap().to_owned();
            assert_ne!(staged_location, before);
            assert_ne!(staged.metadata().current_snapshot_id(), Some(snapshot));
            (before, snapshot, staged_location)
        };
        assert!(
            Path::new(&staged_location).exists(),
            "the unreferenced metadata file was written"
        );

        let reopened = open(&dir).unwrap();
        let table = reopened.load_table(&ident).await.unwrap();
        assert_eq!(table.metadata_location().unwrap(), before);
        assert_eq!(table.metadata().current_snapshot_id(), Some(snapshot));
    }

    #[tokio::test]
    async fn a_second_catalog_on_the_same_directory_is_refused_until_the_first_is_dropped() {
        let dir = TempDir::new().unwrap();
        let first = open(&dir).unwrap();
        let error = open(&dir).unwrap_err().to_string();
        assert!(
            error.contains("another FlareDB process") && error.contains("catalog"),
            "{error}"
        );
        assert!(
            error.contains(dir.path().join("catalog").to_str().unwrap()),
            "the message names the directory: {error}"
        );
        drop(first);
        open(&dir).expect("lock is released when the catalog is dropped");
    }

    fn id_batch(schema: &Arc<ArrowSchema>, ids: Vec<i64>) -> RecordBatch {
        RecordBatch::try_new(Arc::clone(schema), vec![Arc::new(Int64Array::from(ids))]).unwrap()
    }

    async fn commit_segment(
        sink: &IcebergSink,
        schema: &Arc<ArrowSchema>,
        offset: i64,
    ) -> CommittedSegmentInfo {
        sink.commit_segment(SegmentCommit {
            table: "events",
            arrow_schema: schema,
            batches: &[id_batch(schema, vec![offset, offset + 1])],
            segment_id: &format!("events__p0__o{offset}"),
            watermark: &OffsetWatermark::new("source", vec![(0, offset)]),
            schema_id: 0,
            write_config: SegmentWriteConfig::default(),
        })
        .await
        .unwrap()
        .expect("segment is new")
    }

    #[tokio::test]
    async fn sink_state_survives_a_restart_and_data_urls_are_local_absolute_paths() {
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            false,
        )]));
        let (dir, sink) = crate::test_utils::file_catalog_sink("flaredb").await;
        let star_tree = StarTreeConfig {
            dimensions_split_order: vec!["id".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            }],
            max_leaf_records: 100,
        };
        sink.create_iceberg_table(
            "events",
            &schema,
            &crate::table_settings::TableSettings {
                star_tree: Some(star_tree.clone()),
                ..Default::default()
            },
            "native-uuid",
        )
        .await
        .unwrap();
        let first = commit_segment(&sink, &schema, 10).await;
        let second = commit_segment(&sink, &schema, 20).await;
        let expected_files: Vec<_> = first
            .data_files
            .iter()
            .chain(&second.data_files)
            .map(|f| (f.id.clone(), f.url.clone(), f.record_count))
            .collect();
        drop(sink);

        let file_io = local_file_io();
        let reopened = IcebergSink::open_file_catalog(
            &dir.path().join("catalog"),
            &warehouse_of(&dir),
            file_io,
            "flaredb",
        )
        .await
        .unwrap();
        let files = reopened.committed_data_files("events").await.unwrap();
        let mut actual: Vec<_> = files
            .iter()
            .map(|f| (f.id.clone(), f.url.clone(), f.record_count))
            .collect();
        actual.sort();
        let mut expected = expected_files;
        expected.sort();
        assert_eq!(actual, expected);
        assert_eq!(
            reopened.current_watermark("events").await,
            Some(OffsetWatermark::new("source", vec![(0, 20)]))
        );
        assert_eq!(
            reopened
                .table_definition("events")
                .await
                .unwrap()
                .1
                .star_tree,
            Some(star_tree)
        );
        assert_eq!(reopened.committed_segment_ids("events").await.len(), 2);

        for file in &files {
            assert!(
                Path::new(&file.url).is_absolute() && Path::new(&file.url).exists(),
                "data file url is an existing absolute path: {}",
                file.url
            );
            assert_eq!(
                crate::table_provider::object_store_url_for_url(&file.url)
                    .unwrap()
                    .as_str(),
                datafusion::execution::object_store::ObjectStoreUrl::local_filesystem().as_str()
            );
        }
    }

    #[tokio::test]
    async fn namespaces_whose_parts_differ_only_by_separator_do_not_collide() {
        let dir = TempDir::new().unwrap();
        let catalog = open(&dir).unwrap();
        let nested = NamespaceIdent::from_strs(["a", "b"]).unwrap();
        let joined = NamespaceIdent::new("a\u{1f}b".to_owned());
        let dash = NamespaceIdent::new("a-b".to_owned());
        catalog
            .create_namespace(&NamespaceIdent::new("a".to_owned()), HashMap::new())
            .await
            .unwrap();
        for (ns, owner) in [(&nested, "nested"), (&joined, "joined"), (&dash, "dash")] {
            catalog
                .create_namespace(ns, HashMap::from([("owner".to_owned(), owner.to_owned())]))
                .await
                .unwrap();
        }
        for (ns, owner) in [(&nested, "nested"), (&joined, "joined"), (&dash, "dash")] {
            let found = catalog.get_namespace(ns).await.unwrap();
            assert_eq!(
                found.properties().get("owner").map(String::as_str),
                Some(owner)
            );
            catalog.create_table(ns, creation("t", &[])).await.unwrap();
            assert_eq!(catalog.list_tables(ns).await.unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn a_record_that_does_not_match_its_file_name_is_an_error() {
        let dir = TempDir::new().unwrap();
        let catalog = open(&dir).unwrap();
        let ns = NamespaceIdent::new("db".to_owned());
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
        let other = NamespaceIdent::new("other".to_owned());
        std::fs::copy(
            catalog.namespace_path(&ns).unwrap(),
            catalog.namespace_path(&other).unwrap(),
        )
        .unwrap();
        let error = catalog.get_namespace(&other).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DataInvalid, "{error}");
        let error = catalog
            .create_namespace(&other, HashMap::new())
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DataInvalid, "{error}");
    }

    #[tokio::test]
    async fn an_over_long_table_name_is_rejected_before_anything_is_written() {
        let dir = TempDir::new().unwrap();
        let catalog = open(&dir).unwrap();
        let ns = NamespaceIdent::new("db".to_owned());
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
        let name = "t".repeat(120);
        let error = catalog
            .create_table(&ns, creation(&name, &[]))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DataInvalid);
        assert!(error.to_string().contains("too long"), "{error}");
        assert!(
            !dir.path().join("warehouse").exists(),
            "no metadata was written for the rejected table"
        );
        // A name just inside the limit works.
        catalog
            .create_table(&ns, creation(&"t".repeat(90), &[]))
            .await
            .unwrap();
    }

    #[test]
    fn opening_outside_a_tokio_runtime_is_an_error_not_a_panic() {
        let dir = TempDir::new().unwrap();
        let error = open(&dir).unwrap_err();
        assert!(format!("{error:#}").contains("tokio runtime"), "{error:#}");
    }

    #[tokio::test]
    async fn metadata_is_fsynced_through_its_file_and_directory() {
        let dir = TempDir::new().unwrap();
        let catalog = open(&dir).unwrap();
        let ns = NamespaceIdent::new("db".to_owned());
        catalog.create_namespace(&ns, HashMap::new()).await.unwrap();
        let table = catalog.create_table(&ns, creation("t", &[])).await.unwrap();
        let location = table.metadata_location().unwrap();
        // The durability step addresses exactly the file that was written, and
        // it fails loudly if that file is missing.
        let path = local_path_of(location).expect("local warehouse path");
        assert!(path.is_absolute() && path.exists());
        fsync_file_and_parent(&path).unwrap();
        assert!(fsync_file_and_parent(&path.with_extension("missing")).is_err());
        assert_eq!(local_path_of("s3://bucket/x.metadata.json"), None);
        assert_eq!(local_path_of("relative/x.metadata.json"), None);
    }

    #[tokio::test]
    async fn unsupported_operations_say_so() {
        let dir = TempDir::new().unwrap();
        let catalog = open(&dir).unwrap();
        let ident = TableIdent::new(NamespaceIdent::new("db".to_owned()), "t".to_owned());
        for error in [
            catalog.purge_table(&ident).await.unwrap_err(),
            catalog.rename_table(&ident, &ident).await.unwrap_err(),
            catalog
                .register_table(&ident, "x".to_owned())
                .await
                .unwrap_err(),
        ] {
            assert_eq!(error.kind(), ErrorKind::FeatureUnsupported);
        }
    }
}
