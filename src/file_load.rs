// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Load a CSV or Parquet file, or a folder or glob of them, into a table, one
//! sealed segment per file.
//!
//! The file is read into memory (transforms applied) and sealed by
//! [`seal_segment`], the one seal every segment goes through: one Iceberg commit,
//! with the star-tree, inverted and range indexes built at load and the bloom
//! filters written into the data file. Only an index that could not be built is
//! left for the background indexer; the rows are loaded either way.

use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;

use crate::catalog::{BloomFilterColumnConfig, Catalog, SegmentMetadata, TableMetadata};
use crate::iceberg_sink::{IcebergSink, OffsetWatermark, SegmentWriteConfig};
use crate::indexer::IndexQueue;
use crate::ingestion::flush::{
    IndexFailure, SealIndexConfig, SealInput, SealedSegment, seal_segment,
};
use crate::ingestion::mutable_table_provider::MutableTableProvider;
use crate::ingestion::transform::TransformConfig;
use crate::load_source::align_to_table;
use crate::segment::read_source_batches_as;
use crate::star_tree::StarTreeConfig;
use crate::table_settings::TableSettings;
use crate::upsert::key_store::StoredLocation;
use crate::upsert::manager::SegmentRef;
use crate::upsert::{PkIndexRegistry, UpsertConfig};

/// The in-memory state a load into an upsert table updates: the primary-key
/// index and the validity registry, the same ones the streaming seal updates.
#[derive(Clone, Debug)]
pub struct LoadRegistries {
    /// Primary-key index of every upsert table.
    pub pk_index: PkIndexRegistry,
    /// Validity bitmaps, the one validity store.
    pub bitmaps: crate::bitmap_registry::BitmapRegistry,
    /// The live table providers: a table that is being streamed into has one, and
    /// the load publishes through it.
    pub providers: crate::ingestion::mutable_table_provider::TableProviderRegistry,
    /// The shared pool a load's star-tree build is counted in.
    pub memory_pool: Arc<dyn MemoryPool>,
    /// Where an index a load could not build is queued.
    pub index_queue: IndexQueue,
}

impl LoadRegistries {
    /// Empty registries over a temporary key store, for tests and tools that have
    /// no data directory.
    ///
    /// # Errors
    /// The temporary store cannot be created.
    pub fn temporary() -> Result<Self> {
        Ok(Self {
            pk_index: crate::upsert::new_temporary_pk_index_registry()?,
            bitmaps: crate::bitmap_registry::new_bitmap_registry(),
            providers: crate::ingestion::mutable_table_provider::new_table_provider_registry(),
            memory_pool: Arc::new(UnboundedMemoryPool::default()),
            index_queue: IndexQueue::default(),
        })
    }
}

/// Where a load publishes: the table, its registries and its live provider.
struct LoadTarget<'a> {
    catalog: &'a Arc<RwLock<Catalog>>,
    registries: &'a LoadRegistries,
    table_name: &'a str,
    native_uuid: &'a str,
    provider: Option<&'a MutableTableProvider>,
}

/// What `.load` reads from the table's configuration, owned so the catalog lock
/// is not held across the read and the seal.
struct TableIndexConfig {
    /// The table's schema, or `None` when the load creates the table.
    schema: Option<SchemaRef>,
    transforms: Option<Vec<TransformConfig>>,
    star_tree: Option<StarTreeConfig>,
    inverted_index_columns: Option<Vec<String>>,
    range_index_columns: Option<Vec<String>>,
    bloom_filter_columns: Option<Vec<BloomFilterColumnConfig>>,
    sorted_column: Option<String>,
    no_dictionary_columns: Option<Vec<String>>,
}

/// The table's index and write configuration, read under a brief catalog lock.
fn read_index_config(catalog: &Arc<RwLock<Catalog>>, table_name: &str) -> Result<TableIndexConfig> {
    let cat = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
    let table = cat.get_table(table_name);
    let config = TableIndexConfig {
        schema: table.map(|t| Arc::clone(t.schema())),
        transforms: table.and_then(|t| t.transform_configs().map(<[_]>::to_vec)),
        star_tree: table.and_then(|t| t.star_tree_config().cloned()),
        inverted_index_columns: table.and_then(|t| t.inverted_index_columns().map(<[_]>::to_vec)),
        range_index_columns: table.and_then(|t| t.range_index_columns().map(<[_]>::to_vec)),
        bloom_filter_columns: table.and_then(|t| t.bloom_filter_columns().map(<[_]>::to_vec)),
        sorted_column: table.and_then(|t| t.sorted_column().map(String::from)),
        no_dictionary_columns: table.and_then(|t| t.no_dictionary_columns().map(<[_]>::to_vec)),
    };
    drop(cat);
    Ok(config)
}

/// Load `source_path` (CSV or Parquet) into `table_name` as one sealed segment,
/// creating the table from the file's schema when it does not exist. Returns the
/// number of rows loaded.
///
/// An index that cannot be built does not fail the load: see
/// [`load_file_reporting`].
///
/// Loading into an upsert table behaves like a streaming seal: the loaded rows
/// enter the primary-key index, a validity bitmap is registered for the segment
/// and the rows they overwrite (in earlier segments, the mutable tier, or earlier
/// in the same file) are invalidated.
///
/// The segment id is a ULID and its commit records no Kafka offsets.
///
/// # Errors
/// The file is missing, unreadable or empty, its schema does not match the
/// table, a `NOT NULL` column has nulls, the Iceberg commit fails, or the
/// segment cannot be published. A schema mismatch or a null is found before the seal, so it leaves no
/// Iceberg commit behind.
pub async fn load_file(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    source_path: &Path,
    table_name: &str,
    sink: &IcebergSink,
    registries: &LoadRegistries,
) -> Result<usize> {
    load_file_reporting(catalog, data_dir, source_path, table_name, sink, registries)
        .await
        .map(|(rows, _)| rows)
}

/// [`load_file`], also returning the indexes that were not built. Each is queued
/// for the background indexer.
///
/// # Errors
/// As [`load_file`].
pub async fn load_file_reporting(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    source_path: &Path,
    table_name: &str,
    sink: &IcebergSink,
    registries: &LoadRegistries,
) -> Result<(usize, Vec<IndexFailure>)> {
    if !source_path.exists() {
        bail!("File not found: {}", source_path.display());
    }

    let config = read_index_config(catalog, table_name)?;

    let table_schema = config.schema.as_deref();
    let (mut schema, mut batches) =
        read_source_batches_as(source_path, table_schema, config.transforms.as_deref()).await?;
    if let Some(table_schema) = table_schema {
        (schema, batches) = align_to_table(table_schema, &schema, batches, source_path)?;
    }

    // Checked before the seal: the Iceberg commit cannot be taken back.
    catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?
        .validate_schema(table_name, &schema)?;

    // A table being streamed into has one seal at a time: this load's Iceberg
    // commit and publication are ordered against every flush of the table.
    let provider = crate::ingestion::mutable_table_provider::get_table_provider(
        &registries.providers,
        table_name,
    );
    let _seal = match &provider {
        Some(provider) => Some(provider.seal_lock().lock_owned().await),
        None => None,
    };

    anyhow::ensure!(
        batches.iter().any(|batch| batch.num_rows() > 0),
        "{} has no rows to load",
        source_path.display()
    );

    let (previous, native_uuid) = target_table(catalog, table_name, &schema, sink).await?;

    let sealed = seal_loaded(
        sink,
        LoadedSegment {
            batches,
            table_name,
            data_dir,
            schema: Arc::clone(&schema),
            indexes: SealIndexConfig {
                star_tree: config.star_tree.as_ref(),
                inverted_index_columns: config.inverted_index_columns.as_deref(),
                range_index_columns: config.range_index_columns.as_deref(),
            },
            native_uuid: Some(&native_uuid),
            write_config: SegmentWriteConfig {
                bloom_filter_columns: config.bloom_filter_columns.as_deref(),
                sorted_column: config.sorted_column.as_deref(),
                no_dictionary_columns: config.no_dictionary_columns.as_deref(),
            },
            memory_pool: &registries.memory_pool,
            key_columns: previous
                .upsert_config()
                .map(|upsert| upsert.primary_key_columns.as_slice()),
        },
    )
    .await;
    let sealed = match sealed {
        Ok(Some(sealed)) => sealed,
        failed => {
            return Err(match failed {
                Err(error) => error,
                _ => anyhow::anyhow!("{} has no rows to load", source_path.display()),
            });
        }
    };
    let SealedSegment {
        metadata: segment,
        index_failures,
        key_hashes,
    } = sealed;
    let row_count = segment.row_count;
    let segment_id = segment.id.clone();

    let target = LoadTarget {
        catalog,
        registries,
        table_name,
        native_uuid: &native_uuid,
        provider: provider.as_deref(),
    };
    publish_loaded(&target, &previous, segment, key_hashes)?;
    // Queued only now: a job exists only for a segment the catalog holds.
    registries.index_queue.submit_unbuilt(
        catalog,
        data_dir,
        table_name,
        &segment_id,
        &index_failures,
    )?;

    Ok((row_count, index_failures))
}

/// The table a load seals into, and its Iceberg generation.
///
/// A new table is created first, in Iceberg and in memory: the seal needs its
/// native generation, which the sink fences after a drop of an earlier table of
/// the same name. A seal that fails leaves the empty table.
async fn target_table(
    catalog: &Arc<RwLock<Catalog>>,
    table_name: &str,
    schema: &SchemaRef,
    sink: &IcebergSink,
) -> Result<(TableMetadata, String)> {
    let exists = {
        let cat = catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        cat.get_table(table_name).is_some()
    };
    if !exists {
        sink.create_table(catalog, table_name, schema, TableSettings::default())
            .await?;
    }
    let previous = catalog
        .read()
        .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?
        .get_table(table_name)
        .cloned()
        .with_context(|| format!("table '{table_name}' vanished during load"))?;
    let uuid = previous.table_uuid().to_owned();
    Ok((previous, uuid))
}

/// The files a `.load` path names, in name order (byte-wise: `hits_10` sorts
/// before `hits_2`).
///
/// That is the file itself, every `.parquet` and `.csv` file directly in a
/// directory (no recursion; Hive-style `key=value/` directories are not read as
/// columns), or every file a glob pattern matches. A leading `~` or `~/` is the
/// home directory. Names starting with `.` (such as macOS `._` files) are skipped
/// in a directory and by a glob wildcard.
///
/// # Errors
/// The path does not exist, the directory holds no `.parquet` or `.csv` file,
/// the glob pattern is invalid or matches no file, `~` is used with no home
/// directory, or a directory entry cannot be read.
pub fn resolve_load_sources(path: &str) -> Result<Vec<PathBuf>> {
    Ok(resolve_sources(path, home_dir().as_deref())?.files)
}

/// The home directory, from `HOME`.
fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME").map(PathBuf::from)
}

/// The files a path resolved to, and whether the path named one file itself.
#[derive(Debug)]
struct ResolvedSources {
    files: Vec<PathBuf>,
    named_file: bool,
}

/// `path` with a leading `~` or `~/` replaced by `home`.
fn expand_home(path: &str, home: Option<&Path>) -> Result<PathBuf> {
    let rest = if path == "~" {
        Some("")
    } else {
        path.strip_prefix("~/")
    };
    match rest {
        Some(rest) => {
            let home = home.context("the path starts with ~ but HOME is not set")?;
            Ok(home.join(rest))
        }
        None => Ok(PathBuf::from(path)),
    }
}

fn resolve_sources(path: &str, home: Option<&Path>) -> Result<ResolvedSources> {
    let expanded = expand_home(path, home)?;
    let literal = expanded.as_path();
    let shown = literal.display();
    let mut files = if literal.is_dir() {
        let mut files = Vec::new();
        for entry in
            std::fs::read_dir(literal).with_context(|| format!("cannot read directory {shown}"))?
        {
            let entry_path = entry
                .with_context(|| format!("cannot read directory {shown}"))?
                .path();
            let hidden = entry_path
                .file_name()
                .is_some_and(|name| name.as_encoded_bytes().starts_with(b"."));
            let supported = entry_path
                .extension()
                .is_some_and(|ext| ext == "parquet" || ext == "csv");
            if supported && !hidden && entry_path.is_file() {
                files.push(entry_path);
            }
        }
        anyhow::ensure!(
            !files.is_empty(),
            "directory {shown} has no .parquet or .csv files"
        );
        files
    } else if literal.exists() {
        return Ok(ResolvedSources {
            files: vec![expanded],
            named_file: true,
        });
    } else if path.contains(['*', '?', '[']) {
        let pattern = literal.to_str().context("the path is not valid UTF-8")?;
        let options = glob::MatchOptions {
            require_literal_leading_dot: true,
            ..glob::MatchOptions::new()
        };
        let mut files = Vec::new();
        for entry in glob::glob_with(pattern, options)
            .with_context(|| format!("invalid glob pattern {pattern}"))?
        {
            let entry_path = entry.with_context(|| format!("cannot read a match of {pattern}"))?;
            if entry_path.is_file() {
                files.push(entry_path);
            }
        }
        anyhow::ensure!(!files.is_empty(), "no files match {pattern}");
        files
    } else {
        bail!("File not found: {shown}");
    };
    files.sort();
    Ok(ResolvedSources {
        files,
        named_file: false,
    })
}

/// One loaded file, reported to the progress callback of [`load_files`].
#[derive(Debug)]
pub struct LoadedFile<'a> {
    /// The file's position in the load, from 1.
    pub number: usize,
    /// The number of files in the load.
    pub total: usize,
    /// The file.
    pub path: &'a Path,
    /// The rows it added.
    pub rows: usize,
    /// The indexes its segment does not have, and why.
    pub index_failures: &'a [IndexFailure],
}

/// Load every file `path` names into `table_name`, in name order. Returns the
/// total rows loaded.
///
/// Files are loaded one at a time (see [`resolve_load_sources`]): each is read,
/// sealed and published before the next is read, so the memory held is one file's,
/// not the folder's. `progress` is called after each file.
///
/// Each file is a segment published as [`load_file`] publishes it, so for an
/// upsert table a later file's rows win over an earlier file's for the same key.
///
/// # Errors
/// As [`resolve_load_sources`], and as [`load_file`] for the first file that
/// fails. That error names the file and how many files were already loaded; those
/// stay loaded, and no later file is read.
pub async fn load_files(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    path: &str,
    table_name: &str,
    sink: &IcebergSink,
    registries: &LoadRegistries,
    mut progress: impl FnMut(&LoadedFile<'_>),
) -> Result<usize> {
    let ResolvedSources { files, named_file } = resolve_sources(path, home_dir().as_deref())?;
    let total = files.len();
    let mut rows_total = 0_usize;
    for (index, file) in files.iter().enumerate() {
        let loaded =
            load_file_reporting(catalog, data_dir, file, table_name, sink, registries).await;
        // A file the user named keeps `load_file`'s own error; a directory's or a
        // glob's error names the file, even when it matched only one.
        let (rows, index_failures) = if named_file {
            loaded?
        } else {
            loaded.with_context(|| {
                format!(
                    "{} failed ({index} of {total} files were loaded before it)",
                    file.display()
                )
            })?
        };
        rows_total += rows;
        progress(&LoadedFile {
            number: index + 1,
            total,
            path: file,
            rows,
            index_failures: &index_failures,
        });
    }
    Ok(rows_total)
}

/// Publish the sealed segment: through the upsert registries for an upsert table,
/// else as plain catalog membership. `key_hashes` are the upsert keys of the
/// committed rows, from the seal: nothing is read back after the commit.
fn publish_loaded(
    target: &LoadTarget<'_>,
    previous: &crate::catalog::TableMetadata,
    segment: SegmentMetadata,
    key_hashes: Option<Vec<u64>>,
) -> Result<()> {
    let table_name = target.table_name;
    if let Some(upsert) = previous.upsert_config() {
        let key_hashes = key_hashes.context("the seal of an upsert table returned no keys")?;
        anyhow::ensure!(
            key_hashes.len() == segment.row_count,
            "{} keys for a segment of {} rows",
            key_hashes.len(),
            segment.row_count
        );
        crate::blocking::in_place(|| publish_loaded_upsert(target, upsert, segment, &key_hashes))?;
    } else {
        // A table being streamed into publishes through its provider, so the
        // new segment is visible at once instead of at the next flush.
        let add = || -> Result<()> {
            let mut cat = target
                .catalog
                .write()
                .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
            cat.add_segment(table_name, segment)?;
            drop(cat);
            Ok(())
        };
        if let Some(provider) = target.provider {
            provider.with_publication(target.catalog, table_name, add)?;
        } else {
            add()?;
        }
    }
    Ok(())
}

/// The last row of each key in the loaded file (earlier ones are invalid at
/// birth) and the segment's initial validity.
fn loaded_winners(
    key_hashes: &[u64],
) -> Result<(std::collections::HashMap<u64, u32>, roaring::RoaringBitmap)> {
    let mut winners: std::collections::HashMap<u64, u32> = std::collections::HashMap::new();
    let mut initial = roaring::RoaringBitmap::new();
    for (row, &hash) in key_hashes.iter().enumerate() {
        let doc_id = u32::try_from(row).context("loaded segment row count exceeds u32::MAX")?;
        initial.insert(doc_id);
        if let Some(earlier) = winners.insert(hash, doc_id) {
            initial.remove(earlier);
        }
    }
    Ok((winners, initial))
}

/// Publish a loaded segment of an upsert table: membership, its initial validity
/// bitmap and the invalidation of every sealed row a loaded row overwrites are one
/// catalog+registry critical section, then the primary-key index entries move.
/// Holds the table's manager throughout, as the streaming seal does, so a
/// concurrent upsert cannot interleave.
fn publish_loaded_upsert(
    target: &LoadTarget<'_>,
    upsert: &UpsertConfig,
    segment: SegmentMetadata,
    key_hashes: &[u64],
) -> Result<()> {
    let LoadTarget {
        catalog,
        registries,
        table_name,
        native_uuid,
        provider,
    } = *target;
    // The flush's order: the table's writer lock, then the key index manager.
    let change = || -> Result<()> {
        let manager = registries.pk_index.shared_manager(table_name)?;
        let mut manager = manager
            .lock()
            .map_err(|e| anyhow::anyhow!("upsert manager poisoned during load: {e}"))?;
        let segment_id = segment.id.clone();
        let (winners, initial) = loaded_winners(key_hashes)?;
        // Collect every prior immutable row the loaded rows supersede before
        // anything is published. They are applied in the same catalog+registry
        // critical section as the new segment, so a reader can never observe the
        // new row without the invalidations that hide the old one; the registry
        // validates every touched segment there before membership changes.
        let mut invalidations: std::collections::HashMap<String, roaring::RoaringBitmap> =
            std::collections::HashMap::new();
        let mut priors: std::collections::HashMap<u64, Option<StoredLocation>> =
            std::collections::HashMap::with_capacity(winners.len());
        for hash in winners.keys() {
            let prior = manager.lookup_stored(*hash)?;
            if let Some(StoredLocation::Immutable { segment_id, doc_id }) = &prior {
                invalidations
                    .entry(segment_id.clone())
                    .or_default()
                    .insert(*doc_id);
            }
            priors.insert(*hash, prior);
        }
        // Everything that can fail happens before the publication: the hot rows
        // the loaded keys supersede are resolved and invalidated, then the key
        // index moves; the publication is last, and a failed one puts both back.
        let mut writes = Vec::with_capacity(winners.len());
        let mut undo = Vec::with_capacity(winners.len());
        let mut hot: Vec<crate::upsert::manager::HotRows> = Vec::new();
        let mut added = 0_u64;
        for (hash, doc_id) in winners {
            let prior = priors.remove(&hash).flatten();
            match &prior {
                None => added += 1,
                Some(previous @ StoredLocation::Mutable { .. }) => {
                    // A retired segment's row is gone: nothing to invalidate.
                    if let Some(location) = manager.resolve(previous.clone())
                        && let SegmentRef::Mutable(mutable) = &location.segment_ref
                    {
                        crate::upsert::manager::push_hot_invalidation(
                            &mut hot,
                            mutable,
                            location.doc_id,
                        );
                    }
                }
                Some(StoredLocation::Immutable { .. }) => {}
            }
            undo.push((hash, prior));
            writes.push((
                hash,
                StoredLocation::Immutable {
                    segment_id: segment_id.clone(),
                    doc_id,
                },
            ));
        }
        let applied = crate::upsert::manager::invalidate_hot_rows(hot)?;
        if let Err(error) = manager.write_stored(writes, added) {
            crate::upsert::manager::restore_hot_rows(&applied)?;
            return Err(error);
        }
        if let Err(error) = crate::bitmap_registry::publish_segment(
            catalog,
            &registries.bitmaps,
            table_name,
            native_uuid,
            segment,
            Some(initial),
            invalidations,
        ) {
            let restored = manager.restore_stored(undo, added);
            crate::upsert::manager::restore_hot_rows(&applied)?;
            restored.context("restore the key index after an unpublished load")?;
            return Err(error);
        }
        // Only the cap remains after the publication; it fails only when fjall is
        // poisoned, which stops every later write too.
        manager.enforce_max_entries(upsert.max_entries, table_name)?;
        drop(manager);
        Ok(())
    };
    // The new segment and the rows it replaced become visible in one snapshot.
    if let Some(provider) = provider {
        provider.with_publication(catalog, table_name, change)
    } else {
        change()
    }
}

/// Rows read from a file, ready to seal as one segment that has no source
/// offsets.
#[derive(Debug)]
pub struct LoadedSegment<'a> {
    /// The rows, with transforms applied.
    pub batches: Vec<RecordBatch>,
    /// The table the segment belongs to.
    pub table_name: &'a str,
    /// Where the segment directory with the sidecar indexes goes.
    pub data_dir: &'a Path,
    /// The schema of `batches`, derived columns included.
    pub schema: SchemaRef,
    /// Sidecar indexes to build.
    pub indexes: SealIndexConfig<'a>,
    /// The table's native generation, when the table already exists.
    pub native_uuid: Option<&'a str>,
    /// Parquet write tuning (bloom, sorted and no-dictionary columns).
    pub write_config: SegmentWriteConfig<'a>,
    /// The shared pool the star-tree build is counted in.
    pub memory_pool: &'a Arc<dyn MemoryPool>,
    /// As [`SealInput::key_columns`]; a loaded segment's id is never replayed.
    pub key_columns: Option<&'a [String]>,
}

/// Seal `segment` through [`seal_segment`] as a segment with a ULID id and an
/// empty offset watermark. Returns `None` when there are no rows. Registers
/// nothing in the catalog.
///
/// # Errors
/// As [`seal_segment`].
pub async fn seal_loaded(
    sink: &IcebergSink,
    segment: LoadedSegment<'_>,
) -> Result<Option<SealedSegment>> {
    let LoadedSegment {
        batches,
        table_name,
        data_dir,
        schema,
        indexes,
        native_uuid,
        write_config,
        memory_pool,
        key_columns,
    } = segment;
    seal_segment(
        sink,
        SealInput {
            batches,
            table_name,
            data_dir,
            schema,
            indexes,
            segment_id: ulid::Ulid::new().to_string(),
            watermark: &OffsetWatermark::new(table_name, Vec::new()),
            native_uuid,
            write_config,
            memory_pool,
            key_columns,
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn touch(path: &Path) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, "x").unwrap();
    }

    fn names(sources: &ResolvedSources) -> Vec<String> {
        sources
            .files
            .iter()
            .map(|file| file.file_name().unwrap().to_string_lossy().into_owned())
            .collect()
    }

    #[test]
    fn a_leading_tilde_is_the_home_directory_for_files_directories_and_globs() {
        let home = tempfile::tempdir().unwrap();
        touch(&home.path().join("data/a.parquet"));
        touch(&home.path().join("data/b.csv"));
        let home = Some(home.path());

        let file = resolve_sources("~/data/a.parquet", home).unwrap();
        assert!(file.named_file);
        assert_eq!(names(&file), ["a.parquet"]);
        let dir = resolve_sources("~/data", home).unwrap();
        assert!(!dir.named_file);
        assert_eq!(names(&dir), ["a.parquet", "b.csv"]);
        let glob = resolve_sources("~/data/*.parquet", home).unwrap();
        assert_eq!(names(&glob), ["a.parquet"]);
        assert!(
            resolve_sources("~/data", None)
                .unwrap_err()
                .to_string()
                .contains("HOME")
        );
    }

    #[test]
    fn hidden_files_are_skipped_by_a_directory_and_a_wildcard_and_names_sort_bytewise() {
        let dir = tempfile::tempdir().unwrap();
        for name in [
            "hits_2.parquet",
            "hits_10.parquet",
            ".hidden.parquet",
            "._hits_0.parquet",
        ] {
            touch(&dir.path().join(name));
        }
        let path = dir.path().to_str().unwrap();
        let listed = resolve_sources(path, None).unwrap();
        assert_eq!(names(&listed), ["hits_10.parquet", "hits_2.parquet"]);
        let globbed = resolve_sources(&format!("{path}/*.parquet"), None).unwrap();
        assert_eq!(names(&globbed), ["hits_10.parquet", "hits_2.parquet"]);
    }
}
