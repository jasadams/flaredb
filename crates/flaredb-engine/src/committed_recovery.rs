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
use crate::engine::notice::Notices;
use crate::iceberg_sink::{CommittedDataFile, CommittedSnapshot, IcebergSink};
use crate::index_cache::{
    BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
};
use crate::index_state::{
    INDEXES_FILENAME, IndexRecord, IndexRecordState, SegmentIndexes, SidecarKind,
};
use crate::ingestion::live_table::LiveTable;
use crate::upsert::manager::PartitionUpsertManager;
use crate::upsert::{PkIndexRegistry, UpsertConfig};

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
    pub star_tree_cache: &'a StarTreeIndexCache,
    pub inverted_cache: &'a InvertedIndexCache,
    pub bloom_cache: &'a BloomFilterCache,
    pub range_cache: Option<&'a RangeIndexCache>,
    /// Hears of each primary-key index rebuilt.
    pub notices: &'a Notices,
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
}

/// The complete Iceberg table listing and the tables whose definitions could
/// not be installed.
#[derive(Debug)]
pub struct CatalogLoad {
    /// Every table the Iceberg catalog listed. The listing succeeded completely;
    /// a table here keeps its local state even when its definition failed.
    pub iceberg_tables: Vec<String>,
    pub failures: Vec<TableRecoveryFailure>,
    /// Tables dropped from memory because Iceberg does not hold them.
    pub not_in_iceberg: Vec<String>,
}

/// Make the in-memory catalog hold exactly the tables Iceberg holds, returning
/// the complete listing for startup's local-state sweep.
///
/// Each table gets the schema and settings its Iceberg table declares. A table
/// the catalog holds that Iceberg does not is dropped from memory and named in
/// [`CatalogLoad::not_in_iceberg`]. A table whose definition cannot be read
/// is not installed and is returned in the failures.
///
/// # Errors
/// Iceberg cannot be listed or the catalog lock is poisoned.
pub async fn load_catalog_from_iceberg(
    catalog: &RwLock<Catalog>,
    sink: &IcebergSink,
) -> Result<CatalogLoad> {
    let iceberg_tables = sink.list_owned_tables().await?;
    let mut failures = Vec::new();
    let mut installed = HashSet::new();
    for name in &iceberg_tables {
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
    let held: HashSet<&String> = iceberg_tables.iter().collect();
    let removed = catalog
        .write()
        .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
        .retain_tables(&installed)?;
    let not_in_iceberg = removed
        .into_iter()
        .filter(|name| !held.contains(name))
        .collect();
    Ok(CatalogLoad {
        iceberg_tables,
        failures,
        not_in_iceberg,
    })
}

/// Rebuild one table's committed state from Iceberg, as startup does for every
/// table. Used after an aborted DROP's in-flight seal may have committed.
///
/// # Errors
/// The table's committed state cannot be read or the catalog cannot be updated.
pub async fn recover_committed_table(
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    targets: RecoveryTargets<'_>,
    table: &str,
) -> Result<()> {
    match recover_table(data_dir, catalog, targets, table, None).await {
        Ok(()) => Ok(()),
        Err(error) => Err(with_no_segments(error, serve_no_segments(catalog, table))),
    }
}

/// What a table's segments are is not known after a failed rebuild, so it serves
/// none.
fn serve_no_segments(catalog: &RwLock<Catalog>, table: &str) -> Result<()> {
    catalog
        .write()
        .map_err(|poison| anyhow::anyhow!("catalog lock poisoned: {poison}"))?
        .replace_segments(table, Vec::new())
}

fn with_no_segments(error: anyhow::Error, emptied: Result<()>) -> anyhow::Error {
    match emptied {
        Ok(()) => error,
        Err(emptying) => anyhow::anyhow!("{error:#}; serving no segments failed: {emptying:#}"),
    }
}

/// Put an upsert table back to its committed rows after a stop that failed.
///
/// The discarded rows had superseded committed ones in the key index and the
/// validity bitmaps, so both are rebuilt from Iceberg. The old key index is
/// released first: it holds the discarded segments, whose memory the caller stops
/// accounting whether or not the rebuild succeeds.
///
/// Queries keep reading the published snapshot until the rebuild is done. The
/// rebuilt segments and validity are installed and published under the
/// provider's writer lock, with the mutable sources removed, so no publication
/// can pair the rebuilt validity with the discarded rows. A failed rebuild
/// publishes nothing: the caller refuses the table's queries and then calls
/// [`publish_no_segments`].
///
/// # Errors
/// The table's committed state cannot be rebuilt or published.
pub async fn recover_after_failed_stop(
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    targets: RecoveryTargets<'_>,
    provider: &LiveTable,
    table: &str,
) -> Result<()> {
    targets.pk_index_registry.release_table(table)?;
    recover_table(data_dir, catalog, targets, table, Some(provider)).await
}

/// Publish a table that serves nothing: no mutable sources and no segments.
///
/// # Errors
/// The table is missing or a lock is poisoned.
pub fn publish_no_segments(
    catalog: &Arc<RwLock<Catalog>>,
    provider: &LiveTable,
    table: &str,
) -> Result<()> {
    provider.with_publication(catalog, table, || {
        provider.remove_mutable_sources_locked()?;
        serve_no_segments(catalog, table)
    })
}

/// Rebuild every table's committed state from Iceberg.
///
/// A table whose committed state cannot be read serves no segments and is
/// returned in the failures; the other tables are unaffected.
///
/// # Errors
/// The catalog cannot be read, or the shared pool cannot cover the working
/// memory of an upsert table's key rebuild (startup refuses).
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
        if let Err(error) = recover_committed_table(data_dir, catalog, targets, &name).await {
            // The pool cannot cover the working memory to rebuild this table's keys:
            // startup refuses, naming the numbers, rather than serving without it.
            if error
                .root_cause()
                .is::<crate::upsert::key_store::PoolRefusal>()
            {
                return Err(error.context(format!("recover upsert table '{name}'")));
            }
            failures.push(TableRecoveryFailure { table: name, error });
        }
    }
    sweep_index_files(data_dir, catalog)?;
    Ok(failures)
}

/// Delete index files no current record names, and staging directories a crashed
/// rebuild left behind.
///
/// This runs only from [`recover_committed_tables`] at startup, before any
/// listener or indexer starts, so no query can hold a superseded name. Runtime
/// recovery (a refused DROP restoring one table) must not sweep: it calls
/// [`recover_committed_table`] directly.
fn sweep_index_files(data_dir: &Path, catalog: &Arc<RwLock<Catalog>>) -> Result<()> {
    crate::index_staging::cleanup_interrupted_index_builds(data_dir)
        .with_context(|| format!("remove interrupted index builds in {}", data_dir.display()))?;
    let segments: Vec<(String, Vec<SegmentMetadata>)> = {
        let catalog = catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?;
        catalog
            .list_tables()
            .into_iter()
            .filter_map(|name| {
                catalog
                    .get_table(name)
                    .map(|table| (name.to_owned(), table.segments().to_vec()))
            })
            .collect()
    };
    for (table, segments) in segments {
        for segment in segments {
            // `recover_committed_table` classified the record and set this
            // segment's indexes: current record, legacy (default), or retired
            // (default). Never re-read a file the indexer may be replacing.
            let segment_dir = data_dir.join("tables").join(&table).join(&segment.id);
            crate::index_state::remove_unreferenced_index_files(&segment_dir, &segment.indexes)?;
        }
    }
    Ok(())
}

async fn recover_table(
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    targets: RecoveryTargets<'_>,
    table: &str,
    provider: Option<&LiveTable>,
) -> Result<()> {
    let mut committed = targets.sink.capture_committed_snapshot(table).await?;
    // What a merge needs to know of each file, so that choosing files to merge
    // opens none.
    if let Some(view) = committed.as_mut()
        && view.settings.upsert.is_none()
        && let Some(column) = view.settings.sorted_column.clone()
    {
        view.mark_sorted(&column).await?;
    }
    let files: &[CommittedDataFile] = committed.as_ref().map_or(&[], |view| &view.data_files);
    let inputs = table_inputs(catalog, table)?;
    let upsert = match inputs.upsert.as_ref() {
        Some(upsert) => {
            Some(rebuild_upsert_state(targets, table, upsert, committed.as_ref(), files).await?)
        }
        None => None,
    };
    let install = || install_committed_state(data_dir, catalog, targets, table, files, upsert);
    match provider {
        None => install(),
        Some(provider) => provider.with_publication(catalog, table, || {
            provider.remove_mutable_sources_locked()?;
            install()
        }),
    }
}

/// Install one catalog entry per committed data file, with the indexes its local
/// record describes, and an upsert table's rebuilt validity and key index.
///
/// The catalog stays write-locked from reading the records to installing them,
/// so an index build cannot attach in between and be lost or have its file
/// retired.
fn install_committed_state(
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    targets: RecoveryTargets<'_>,
    table: &str,
    files: &[CommittedDataFile],
    upsert: Option<RebuiltUpsertState>,
) -> Result<()> {
    // Before the lock: no index build touches the directory of a segment the
    // catalog does not hold. A committed segment may have none (its seal could
    // not create it); the build of its first index does.
    let table_dir = data_dir.join("tables").join(table);
    remove_uncommitted_segment_dirs(&table_dir, files)?;
    let mut catalog = catalog
        .write()
        .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?;
    let mut segments = Vec::with_capacity(files.len());
    for file in files {
        let segment_dir = table_dir.join(&file.id);
        let indexes = match IndexRecord::read_state(&segment_dir)? {
            IndexRecordState::Current(record)
                if record.parquet_location == file.url
                    && u64::try_from(record.row_count)? == file.record_count =>
            {
                // A record can outlive a file that never reached the disk:
                // such an index is not there, and is rebuilt.
                let mut indexes = record.indexes;
                for kind in [
                    SidecarKind::StarTree,
                    SidecarKind::Inverted,
                    SidecarKind::Range,
                ] {
                    if indexes
                        .get(kind)
                        .is_some_and(|state| !state.files_exist(&segment_dir))
                    {
                        indexes.set(kind, None);
                    }
                }
                indexes
            }
            IndexRecordState::Legacy(_) => {
                // A record from an older server names no generation. The
                // startup sweep removes its index files after recovery; its
                // indexes are rebuilt under new names. There is no migration.
                SegmentIndexes::default()
            }
            // Exactly the pre-FLA-242 behaviour for a missing, corrupt or
            // mismatched record: retire every sidecar and rebuild.
            IndexRecordState::Current(_)
            | IndexRecordState::Missing
            | IndexRecordState::Unreadable => {
                retire_sidecars(targets, &segment_dir)?;
                SegmentIndexes::default()
            }
        };
        segments.push(SegmentMetadata {
            id: file.id.clone(),
            row_count: usize::try_from(file.record_count)
                .context("committed row count exceeds usize")?,
            size_bytes: file.size_bytes,
            parquet_location: file.url.clone(),
            indexes,
            sorted: file.sorted.clone(),
        });
    }
    let Some(upsert) = upsert else {
        return catalog.replace_segments(table, segments);
    };
    // Publish the rebuilt table's validity as one generation: a reader never
    // observes half a recovered table.
    crate::bitmap_registry::register_bitmaps(targets.bitmap_registry, table, upsert.validity)?;
    catalog.replace_segments(table, segments)?;
    drop(catalog);
    targets.notices.info(format_args!(
        "Rebuilt PK index for '{table}': {} entries from {} segments",
        upsert.manager.len(),
        files.len(),
    ));
    targets.pk_index_registry.insert(table, upsert.manager)
}

/// What the catalog holds for `table`, read under one short lock.
fn table_inputs(catalog: &Arc<RwLock<Catalog>>, table: &str) -> Result<TableInputs> {
    let catalog = catalog
        .read()
        .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?;
    let metadata = catalog.get_table(table).context("recovery table missing")?;
    let inputs = TableInputs {
        upsert: metadata.upsert_config().cloned(),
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
    let committed: HashSet<&std::ffi::OsStr> = files.iter().map(|file| file.id.as_ref()).collect();
    for entry in std::fs::read_dir(table_dir)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        if !committed.contains(entry.file_name().as_os_str()) {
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

/// An upsert table's key index and validity, rebuilt and not yet installed.
struct RebuiltUpsertState {
    manager: PartitionUpsertManager,
    validity: Vec<(String, roaring::RoaringBitmap)>,
}

/// Rebuild the primary-key index and the validity of every committed segment
/// from the committed rows, in commit order.
async fn rebuild_upsert_state(
    targets: RecoveryTargets<'_>,
    table: &str,
    upsert: &UpsertConfig,
    committed: Option<&CommittedSnapshot>,
    files: &[CommittedDataFile],
) -> Result<RebuiltUpsertState> {
    // A table that is already registered (a refused DROP rebuilding it) has its
    // keyspace deleted first, so the rebuild does not hold two.
    targets.pk_index_registry.release_table(table)?;
    let (manager, validity) = match committed {
        Some(view) => {
            let state = view
                .rebuild_upsert(
                    &upsert.primary_key_columns,
                    targets.pk_index_registry.store(),
                )
                .await?;
            (state.manager, state.validity)
        }
        None => (
            PartitionUpsertManager::new(
                targets.pk_index_registry.store(),
                upsert.primary_key_columns.clone(),
            )?,
            Vec::new(),
        ),
    };
    anyhow::ensure!(
        validity.len() == files.len(),
        "committed validity must cover every committed segment"
    );
    Ok(RebuiltUpsertState { manager, validity })
}
