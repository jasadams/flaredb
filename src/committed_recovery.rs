//! The startup step that makes Iceberg the source of every table.
//!
//! First the in-memory catalog is made to hold exactly the tables Iceberg holds,
//! each with the schema and settings its Iceberg table declares.
//!
//! Before any query is served, each table's in-memory segment list is rebuilt
//! from the Iceberg snapshot the writer's sink holds: one entry per committed
//! data file, in commit order. For an upsert table the primary-key index and the
//! validity bitmaps are rebuilt from the same files. The only local state read is
//! each segment's `indexes.json`, and only while it still describes the same
//! committed file; the startup index plan (`recovery.rs`) rebuilds any recorded index
//! whose file is gone.

use std::collections::HashSet;
use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result};

use crate::catalog::{Catalog, SegmentMetadata};
use crate::iceberg_sink::{CommittedDataFile, CommittedSnapshot, IcebergSink};
use crate::index_cache::{
    BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
};
use crate::index_state::{INDEXES_FILENAME, IndexRecord, SegmentIndexes};
use crate::parquet_metadata_cache::ParquetMetadataCache;
use crate::upsert::manager::PartitionUpsertManager;
use crate::upsert::{PkIndexRegistry, UpsertConfig};

/// Name of the file in a table's local directory that names the Iceberg table
/// generation its index state belongs to.
pub const TABLE_UUID_FILENAME: &str = ".flaredb-table-uuid";

/// Record `table_uuid` in a table's local directory.
///
/// The write is atomic so a startup sweep never reads half a UUID and mistakes
/// current local state for a dropped generation's leftovers.
///
/// # Errors
/// The directory cannot be created or the file cannot be written.
pub fn record_table_uuid(table_dir: &Path, table_uuid: &str) -> Result<()> {
    std::fs::create_dir_all(table_dir)
        .with_context(|| format!("create table directory '{}'", table_dir.display()))?;
    crate::durable_file::write_file_atomically(
        &table_dir.join(TABLE_UUID_FILENAME),
        table_uuid.as_bytes(),
    )
    .with_context(|| format!("record table generation in '{}'", table_dir.display()))
}

/// The Iceberg table generation recorded in a local table directory, if any.
///
/// # Errors
/// The marker exists but cannot be read.
pub fn read_table_uuid(table_dir: &Path) -> Result<Option<String>> {
    match std::fs::read_to_string(table_dir.join(TABLE_UUID_FILENAME)) {
        Ok(table_uuid) => Ok(Some(table_uuid)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error)
            .with_context(|| format!("read table generation of '{}'", table_dir.display())),
    }
}

/// The process state the startup step fills or invalidates.
#[derive(Debug, Clone, Copy)]
pub struct RecoveryTargets<'a> {
    /// The writer's sink, where every table's committed state lives.
    pub sink: &'a IcebergSink,
    /// Receives the validity of every committed segment of an upsert table.
    pub bitmap_registry: &'a crate::bitmap_registry::BitmapRegistry,
    /// Receives each upsert table's primary-key index.
    pub pk_index_registry: &'a PkIndexRegistry,
    /// Caches holding entries for index files that a stale binding retires.
    pub parquet_metadata_cache: &'a ParquetMetadataCache,
    pub star_tree_cache: &'a StarTreeIndexCache,
    pub inverted_cache: &'a InvertedIndexCache,
    pub bloom_cache: &'a BloomFilterCache,
    pub range_cache: Option<&'a RangeIndexCache>,
}

/// A table whose committed state could not be rebuilt.
#[derive(Debug)]
pub struct TableRecoveryFailure {
    pub table: String,
    pub error: anyhow::Error,
}

/// What the catalog holds for one table that the committed state is checked
/// against.
struct TableInputs {
    upsert: Option<UpsertConfig>,
    uuid: String,
}

/// Make the in-memory catalog hold exactly the tables Iceberg holds.
///
/// Each table gets the schema and settings its Iceberg table declares. A table
/// the catalog holds that Iceberg does not is dropped from memory, one line each
/// naming it. A table whose definition cannot be read
/// is not installed and is returned in the failures.
///
/// # Errors
/// Iceberg cannot be listed or the catalog lock is poisoned.
pub async fn load_catalog_from_iceberg(
    catalog: &RwLock<Catalog>,
    sink: &IcebergSink,
) -> Result<Vec<TableRecoveryFailure>> {
    let names = sink.list_owned_tables().await?;
    let mut failures = Vec::new();
    let mut installed = HashSet::new();
    for name in &names {
        let loaded = async {
            let (schema, settings, uuid) = sink.table_definition_with_uuid(name).await?;
            catalog
                .write()
                .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
                .install_iceberg_table(name, schema, settings, &uuid)
        }
        .await;
        match loaded {
            Ok(()) => {
                installed.insert(name.clone());
            }
            Err(error) => failures.push(TableRecoveryFailure {
                table: name.clone(),
                error,
            }),
        }
    }
    let held: HashSet<String> = names.into_iter().collect();
    let removed = catalog
        .write()
        .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
        .retain_tables(&installed)?;
    for name in removed.iter().filter(|name| !held.contains(*name)) {
        eprintln!(
            "Table '{name}' is in the catalog but not in Iceberg, so it is dropped from memory"
        );
    }
    Ok(failures)
}

/// Rebuild every table's committed state from Iceberg.
///
/// A table whose committed state cannot be read serves no segments and is
/// returned in the failures; the other tables are unaffected.
///
/// # Errors
/// The catalog cannot be read.
pub async fn recover_committed_tables(
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    targets: RecoveryTargets<'_>,
) -> Result<Vec<TableRecoveryFailure>> {
    let names: Vec<String> = catalog
        .read()
        .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
        .list_tables()
        .into_iter()
        .map(str::to_owned)
        .collect();
    let mut failures = Vec::new();
    for name in names {
        if let Err(error) = recover_table(data_dir, catalog, targets, &name).await {
            // What this table's segments are is not known, so it serves none.
            catalog
                .write()
                .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
                .replace_segments(&name, Vec::new())?;
            failures.push(TableRecoveryFailure { table: name, error });
        }
    }
    Ok(failures)
}

async fn recover_table(
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    targets: RecoveryTargets<'_>,
    table: &str,
) -> Result<()> {
    let committed = targets.sink.capture_committed_snapshot(table).await?;
    let files: &[CommittedDataFile] = committed.as_ref().map_or(&[], |view| &view.data_files);
    let inputs = table_inputs(catalog, table)?;

    let table_dir = data_dir.join("tables").join(table);
    let mut segments = Vec::with_capacity(files.len());
    for file in files {
        let segment_dir = table_dir.join(&file.segment_id);
        let indexes = match IndexRecord::read(&segment_dir)? {
            Some(record)
                if record.parquet_location == file.url
                    && u64::try_from(record.row_count)? == file.record_count =>
            {
                record.indexes
            }
            _ => {
                retire_sidecars(targets, &segment_dir)?;
                SegmentIndexes::default()
            }
        };
        segments.push(SegmentMetadata {
            id: file.segment_id.clone(),
            row_count: usize::try_from(file.record_count)
                .context("committed row count exceeds usize")?,
            size_bytes: file.size_bytes,
            parquet_location: file.url.clone(),
            indexes,
        });
    }
    remove_uncommitted_segment_dirs(&table_dir, files)?;
    for segment in &segments {
        std::fs::create_dir_all(table_dir.join(&segment.id))?;
    }
    if table_dir.exists() {
        // The local state now belongs to this Iceberg generation. A startup
        // sweep compares this marker so a reused table name never inherits the
        // previous generation's sidecars.
        record_table_uuid(&table_dir, &inputs.uuid)?;
    }

    if let Some(upsert) = inputs.upsert.as_ref() {
        install_upsert_state(targets, table, upsert, committed.as_ref(), files).await?;
    }

    catalog
        .write()
        .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
        .replace_segments(table, segments)
}

/// What the catalog holds for `table`, read under one short lock.
fn table_inputs(catalog: &Arc<RwLock<Catalog>>, table: &str) -> Result<TableInputs> {
    let catalog = catalog
        .read()
        .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?;
    let metadata = catalog.get_table(table).context("recovery table missing")?;
    let inputs = TableInputs {
        upsert: metadata.upsert_config().cloned(),
        uuid: metadata.table_uuid().to_owned(),
    };
    drop(catalog);
    Ok(inputs)
}

/// Remove the index files of a segment directory that belonged to another
/// physical file, so no index is ever bound to a file it was not built from.
fn retire_sidecars(targets: RecoveryTargets<'_>, segment_dir: &Path) -> Result<()> {
    if !segment_dir.exists() {
        return Ok(());
    }
    for entry in std::fs::read_dir(segment_dir)? {
        let path = entry?.path();
        if path.extension().is_some_and(|extension| extension == "idx")
            || path
                .file_name()
                .is_some_and(|name| name == "data.parquet" || name == INDEXES_FILENAME)
        {
            targets.parquet_metadata_cache.invalidate(&path);
            targets.star_tree_cache.invalidate(&path);
            targets.inverted_cache.invalidate(&path);
            targets.bloom_cache.invalidate(&path);
            if let Some(cache) = targets.range_cache {
                cache.invalidate(&path);
            }
            std::fs::remove_file(&path).with_context(|| {
                format!(
                    "failed to retire stale physical index binding {}",
                    path.display()
                )
            })?;
        }
    }
    Ok(())
}

/// Sidecar directories of segments Iceberg does not hold are cache; remove them.
fn remove_uncommitted_segment_dirs(table_dir: &Path, files: &[CommittedDataFile]) -> Result<()> {
    if !table_dir.exists() {
        return Ok(());
    }
    for entry in std::fs::read_dir(table_dir)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let name = entry.file_name();
        if !files
            .iter()
            .any(|file| std::ffi::OsStr::new(&file.segment_id) == name)
        {
            std::fs::remove_dir_all(entry.path()).with_context(|| {
                format!(
                    "failed to remove the sidecars of uncommitted segment {}",
                    entry.path().display()
                )
            })?;
        }
    }
    Ok(())
}

/// Rebuild the primary-key index and the validity of every committed segment
/// from the committed rows, in commit order, and publish them for queries and
/// for the ingestion that follows.
async fn install_upsert_state(
    targets: RecoveryTargets<'_>,
    table: &str,
    upsert: &UpsertConfig,
    committed: Option<&CommittedSnapshot>,
    files: &[CommittedDataFile],
) -> Result<()> {
    let (manager, validity) = match committed {
        Some(view) => {
            let state = view.rebuild_upsert(&upsert.primary_key_columns).await?;
            (state.manager, state.validity)
        }
        None => (
            PartitionUpsertManager::new(upsert.primary_key_columns.clone()),
            Vec::new(),
        ),
    };
    anyhow::ensure!(
        validity.len() == files.len(),
        "committed validity must cover every committed segment"
    );
    // Publish the rebuilt table's validity as one generation: a reader never
    // observes half a recovered table.
    crate::bitmap_registry::register_bitmaps(targets.bitmap_registry, table, validity)?;
    println!(
        "Rebuilt PK index for '{table}': {} entries from {} segments",
        manager.len(),
        files.len(),
    );
    targets
        .pk_index_registry
        .write()
        .map_err(|error| anyhow::anyhow!("pk registry lock: {error}"))?
        .insert(table.to_owned(), Arc::new(std::sync::Mutex::new(manager)));
    Ok(())
}
