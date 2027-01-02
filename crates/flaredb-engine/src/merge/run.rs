//! One merge: choose the files, write their rows as one data file, merge their
//! indexes, commit, and swap the catalog in one step. It coordinates; reading
//! and writing rows and indexes belong to the modules it calls.

use std::collections::HashMap;
use std::fs::File;
use std::io::{BufWriter, Write as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use roaring::RoaringBitmap;
use tokio_util::sync::CancellationToken;

use super::control::{MergeControl, Running};
use super::plan::{Input, InputCost, Plan, plan};
use super::rows::{RowMap, merge_rows};
use super::select::{Candidate, Limits, select};
use crate::catalog::{
    Catalog, SegmentMetadata, TableMetadata, compute_inverted_index_hash, compute_range_index_hash,
};
use crate::iceberg_sink::{CommittedDataFile, IcebergSink, MergeRefused, SegmentWriteConfig};
use crate::index_build::IndexBuild;
use crate::index_memory::BuildMemory;
use crate::index_parts::PartLimits;
use crate::index_staging::{INDEX_BUILD_DIR, IndexStaging};
use crate::index_state::{
    INDEX_RECORD_VERSION, IndexRecord, IndexState, SegmentIndexes, SidecarKind,
};
use crate::indexer::{index_source_rows, needs_build};
use crate::ingestion::live_table::{LiveTableRegistry, get_live_table};
use crate::inverted_index::{InvertedInput, merge_inverted_indexes};
use crate::object_storage::ObjectStorageConfig;
use crate::star_tree::StarTreeConfig;
use crate::star_tree::builder::StarTreeIndex;
use crate::star_tree::merge::merge_star_trees;

/// The first and longest wait before a commit of unknown outcome is repeated.
const RETRY_FIRST: Duration = Duration::from_secs(1);
const RETRY_MOST: Duration = Duration::from_secs(300);
/// Bytes of an input in object storage copied at a time.
const COPY_BYTES: u64 = 8 * 1024 * 1024;

/// What merging needs of the engine.
#[derive(Debug, Clone)]
pub(crate) struct Merger {
    pub catalog: Arc<RwLock<Catalog>>,
    pub data_dir: PathBuf,
    pub sink: Arc<IcebergSink>,
    pub providers: Option<LiveTableRegistry>,
    pub object_store_config: Option<Arc<ObjectStorageConfig>>,
    pub memory_pool: Arc<dyn MemoryPool>,
    pub control: Arc<MergeControl>,
    /// The most inputs of each table that fitted the memory share, where that
    /// limited a run.
    pub input_limits: Arc<Mutex<HashMap<String, usize>>>,
}

/// The indexes a table asks of each file, with the hash of each configuration.
#[derive(Debug, Clone)]
struct Wanted {
    star_tree: Option<(StarTreeConfig, String)>,
    inverted: Option<(Vec<String>, String)>,
    range: Option<(Vec<String>, String)>,
}

impl Wanted {
    fn of(table: &TableMetadata) -> Result<Self> {
        let columns = |names: Option<&[String]>, hash: fn(&[String]) -> String| {
            names
                .filter(|names| !names.is_empty())
                .map(|names| (names.to_vec(), hash(names)))
        };
        Ok(Self {
            star_tree: table
                .star_tree_config()
                .map(|config| {
                    let hash = config.config_hash(table.schema())?;
                    anyhow::Ok((config.clone(), hash))
                })
                .transpose()?,
            inverted: columns(table.inverted_index_columns(), compute_inverted_index_hash),
            range: columns(table.range_index_columns(), compute_range_index_hash),
        })
    }

    /// Whether every index is built for `segment` and matches the settings.
    fn built(&self, segment: &SegmentMetadata, table_dir: &Path) -> bool {
        let directory = table_dir.join(&segment.id);
        let indexes = &segment.indexes;
        [
            (
                self.star_tree.as_ref().map(|(_, hash)| hash),
                &indexes.star_tree,
            ),
            (
                self.inverted.as_ref().map(|(_, hash)| hash),
                &indexes.inverted,
            ),
            (self.range.as_ref().map(|(_, hash)| hash), &indexes.range),
        ]
        .into_iter()
        .all(|(hash, state)| hash.is_none_or(|hash| !needs_build(state.as_ref(), hash, &directory)))
    }
}

/// A table as a merge of it started.
struct View {
    table: TableMetadata,
    wanted: Wanted,
    table_dir: PathBuf,
}

/// The files chosen, and how they will be merged.
struct Chosen {
    segments: Vec<SegmentMetadata>,
    /// Each input on local disk, in the order of `segments`.
    paths: Vec<PathBuf>,
    /// The column the inputs are all in the order of.
    sorted_column: Option<String>,
    plan: Plan,
    /// Holds the copies of inputs that are in object storage.
    copies: IndexStaging,
}

impl Chosen {
    fn rows(&self) -> u64 {
        self.segments.iter().map(|s| s.row_count as u64).sum()
    }
}

/// The merged file and its index folder, before any commit holds them.
struct Prepared {
    file: iceberg::spec::DataFile,
    segment: SegmentMetadata,
    folder: PathBuf,
}

impl Merger {
    /// Merge one run of `table`'s files. Returns the merged segment's id, or
    /// `None` when there is nothing to merge or the merge was called off.
    ///
    /// # Errors
    /// The merge failed or was refused memory. The table is as it was.
    pub(crate) async fn merge_table(&self, table: &str) -> Result<Option<String>> {
        let Some(running) = self.control.begin(table).await else {
            return Ok(None);
        };
        let result = self.run(table, &running).await;
        match result {
            // Whatever failed once the merge was called off is of no account.
            Err(_) if running.cancel.is_cancelled() => Ok(None),
            result => result,
        }
    }

    async fn run(&self, name: &str, running: &Running<'_>) -> Result<Option<String>> {
        let table = {
            let catalog = self
                .catalog
                .read()
                .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?;
            match catalog.get_table(name) {
                // Upsert tables are not merged.
                Some(table) if table.upsert_config().is_none() => table.clone(),
                _ => return Ok(None),
            }
        };
        let view = View {
            wanted: Wanted::of(&table)?,
            table_dir: self.data_dir.join("tables").join(name),
            table,
        };
        let Some(chosen) = self.choose(name, &view).await? else {
            return Ok(None);
        };

        let memory = MemoryConsumer::new("merge").register(&self.memory_pool);
        reserve(&memory, chosen.plan.rows_bytes)?;
        tracing::info!(
            table = name,
            files = chosen.segments.len(),
            rows = chosen.rows(),
            planned_bytes = chosen.plan.rows_bytes.max(chosen.plan.index_bytes),
            "merging files",
        );
        let started = std::time::Instant::now();
        let (file, maps) = self
            .write_rows(name, &view, &chosen, &running.cancel)
            .await?;
        let url = file.file_path().to_owned();
        let replaced: Vec<String> = chosen
            .segments
            .iter()
            .map(|segment| segment.parquet_location.clone())
            .collect();
        let replaced_ids: Vec<String> = chosen
            .segments
            .iter()
            .map(|segment| segment.id.clone())
            .collect();
        let prepared = match self
            .prepare(name, &view, chosen, file, maps, &memory, &running.cancel)
            .await
        {
            Ok(prepared) => prepared,
            Err(error) => {
                self.sink.remove_data_file(name, &url).await?;
                return Err(error);
            }
        };
        drop(memory);

        if running.cancel.is_cancelled() || !self.unchanged(name, &view.table)? {
            self.discard(name, &prepared).await?;
            return Ok(None);
        }
        if !self
            .commit(name, &view, &replaced, &prepared, running)
            .await?
        {
            return Ok(None);
        }
        let id = prepared.segment.id.clone();
        self.swap(name, &replaced_ids, prepared.segment)?;
        tracing::info!(
            table = name,
            segment = id,
            files = replaced_ids.len(),
            seconds = started.elapsed().as_secs_f64(),
            "merged files",
        );
        Ok(Some(id))
    }

    /// Choose the files to merge, as many as fit the memory share.
    async fn choose(&self, name: &str, view: &View) -> Result<Option<Chosen>> {
        let settings = view.table.settings();
        let limits = {
            let merge = settings.merge.unwrap_or_default();
            Limits {
                // A row's position in a file is held in 32 bits.
                rows: merge.max_file_rows().min(u64::from(u32::MAX)),
                bytes: merge.max_file_bytes(),
            }
        };
        let column = view.table.sorted_column();
        let segments = view.table.segments();
        let candidates: Vec<_> = segments
            .iter()
            .map(|segment| Candidate {
                rows: segment.row_count as u64,
                bytes: segment.size_bytes,
                ready: view.wanted.built(segment, &view.table_dir),
                order: segment
                    .sorted
                    .as_ref()
                    .filter(|sorted| Some(sorted.column.as_str()) == column)
                    .map(|sorted| sorted.lower.clone()),
            })
            .collect();
        let share = match self.memory_pool.memory_limit() {
            MemoryLimit::Finite(limit) => Some(limit as u64 / 5),
            MemoryLimit::Infinite | MemoryLimit::Unknown => None,
        };
        let limit_of = || {
            self.input_limits
                .lock()
                .map_err(|error| anyhow::anyhow!("merge limits poisoned: {error}"))
        };
        let mut max_inputs = limit_of()?.get(name).copied().unwrap_or(usize::MAX);
        let copies = IndexStaging::new_in(&self.data_dir.join(INDEX_BUILD_DIR))?;
        let mut opened: HashMap<String, (PathBuf, InputCost)> = HashMap::new();
        loop {
            let Some(run) = select(&candidates, limits, max_inputs) else {
                return Ok(None);
            };
            let mut inputs = Vec::with_capacity(run.len());
            let mut paths = Vec::with_capacity(run.len());
            for &position in &run {
                let segment = &segments[position];
                if !opened.contains_key(&segment.id) {
                    let path = match segment.local_parquet_path() {
                        Some(path) => path,
                        None => self.copy_input(name, segment, copies.path()).await?,
                    };
                    let file =
                        File::open(&path).with_context(|| format!("open {}", path.display()))?;
                    let footer = ArrowReaderMetadata::load(&file, ArrowReaderOptions::new())
                        .with_context(|| format!("read the footer of {}", path.display()))?;
                    let cost = InputCost::from_footer(footer.metadata())?;
                    opened.insert(segment.id.clone(), (path, cost));
                }
                let (path, cost) = &opened[&segment.id];
                paths.push(path.clone());
                inputs.push(Input {
                    rows: *cost,
                    star_tree: view.wanted.star_tree.as_ref().map_or(0, |_| {
                        segment
                            .indexes
                            .star_tree
                            .as_ref()
                            .and_then(|state| state.size_bytes)
                            .unwrap_or(0)
                    }),
                });
            }
            let sorted = candidates[run[0]].order.is_some();
            let total = run.iter().map(|&position| candidates[position].rows).sum();
            let (plan, fit) = plan(&inputs, total, share, sorted);
            if fit < run.len() {
                max_inputs = fit;
                limit_of()?.insert(name.to_owned(), fit);
                continue;
            }
            if run.len() < max_inputs {
                limit_of()?.remove(name);
            }
            return Ok(Some(Chosen {
                segments: run
                    .iter()
                    .map(|&position| segments[position].clone())
                    .collect(),
                paths,
                sorted_column: column.filter(|_| sorted).map(str::to_owned),
                plan,
                copies,
            }));
        }
    }

    /// Copy an input that is in object storage into `directory`.
    async fn copy_input(
        &self,
        table: &str,
        segment: &SegmentMetadata,
        directory: &Path,
    ) -> Result<PathBuf> {
        let loaded = self.sink.load_owned_table(table).await?;
        let input = loaded.file_io().new_input(&segment.parquet_location)?;
        let size = input.metadata().await?.size;
        let reader = input.reader().await?;
        let path = directory.join(format!("{}.parquet", segment.id));
        let mut file = File::create(&path)?;
        let mut start = 0;
        while start < size {
            let end = size.min(start + COPY_BYTES);
            let bytes = iceberg::io::FileRead::read(&reader, start..end).await?;
            file.write_all(&bytes)?;
            start = end;
        }
        Ok(path)
    }

    /// Write the inputs' rows as one data file, streaming them through.
    async fn write_rows(
        &self,
        name: &str,
        view: &View,
        chosen: &Chosen,
        cancel: &CancellationToken,
    ) -> Result<(iceberg::spec::DataFile, Vec<RowMap>)> {
        let schema: SchemaRef = self.sink.data_file_schema(name).await?;
        let settings = view.table.settings();
        let bloom = settings.bloom_columns.clone();
        let no_dictionary = view.table.no_dictionary_columns().map(<[String]>::to_vec);
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        let paths = chosen.paths.clone();
        let sorted_column = chosen.sorted_column.clone();
        let cancel = cancel.clone();
        let reading = tokio::task::spawn_blocking(move || {
            let merged = merge_rows(&paths, &schema, sorted_column.as_deref(), |batch| {
                anyhow::ensure!(!cancel.is_cancelled(), "the merge was called off");
                sender
                    .blocking_send(Ok(batch))
                    .map_err(|_| anyhow::anyhow!("the merged file is no longer written"))
            });
            if let Err(error) = &merged {
                // The writer fails on it; it may already have failed itself.
                let _ = sender.blocking_send(Err(anyhow::anyhow!("{error:#}")));
            }
            merged
        });
        let batches = Box::pin(futures::stream::unfold(
            receiver,
            |mut receiver| async move { receiver.recv().await.map(|batch| (batch, receiver)) },
        ));
        let written = self
            .sink
            .write_data_file(
                name,
                batches,
                SegmentWriteConfig {
                    bloom_filter_columns: bloom.as_deref(),
                    sorted_column: chosen.sorted_column.as_deref(),
                    no_dictionary_columns: no_dictionary.as_deref(),
                },
                chosen.plan.row_group,
            )
            .await;
        let maps = reading.await.context("reading the merged rows panicked")?;
        let file = written?;
        match maps {
            Ok(maps) if file.record_count() == chosen.rows() => Ok((file, maps)),
            outcome => {
                self.sink.remove_data_file(name, file.file_path()).await?;
                outcome?;
                anyhow::bail!(
                    "the merged file of '{name}' holds {} rows, not {}",
                    file.record_count(),
                    chosen.rows()
                )
            }
        }
    }

    /// Merge the inputs' indexes and put the merged file's index folder in
    /// place.
    #[allow(clippy::too_many_arguments)]
    async fn prepare(
        &self,
        name: &str,
        view: &View,
        chosen: Chosen,
        file: iceberg::spec::DataFile,
        maps: Vec<RowMap>,
        memory: &MemoryReservation,
        cancel: &CancellationToken,
    ) -> Result<Prepared> {
        let Chosen {
            segments,
            sorted_column,
            plan,
            copies,
            ..
        } = chosen;
        drop(copies);
        memory.free();
        reserve(memory, plan.index_bytes)?;

        let CommittedDataFile {
            id,
            url,
            record_count,
            size_bytes,
            sorted,
        } = self
            .sink
            .sorted_data_file(name, &file, sorted_column.as_deref())
            .await?;
        let mut segment = SegmentMetadata {
            id,
            row_count: usize::try_from(record_count).context("row count")?,
            size_bytes,
            parquet_location: url,
            indexes: SegmentIndexes::default(),
            sorted,
        };
        let staging = IndexStaging::new_in(&self.data_dir.join(INDEX_BUILD_DIR))?;
        let rows = index_source_rows(&segment, self.object_store_config.as_deref())?;
        let folder = view.table_dir.join(&segment.id);
        let scratch = self.data_dir.join(INDEX_BUILD_DIR);
        let table = view.table.clone();
        let wanted = view.wanted.clone();
        let table_dir = view.table_dir.clone();
        let pool = Arc::clone(&self.memory_pool);
        let cancel = cancel.clone();
        let destination = folder.clone();
        let indexes = tokio::task::spawn_blocking(move || {
            let build_memory = BuildMemory::limited(&pool);
            let called_off = || {
                anyhow::ensure!(!cancel.is_cancelled(), "the merge was called off");
                anyhow::Ok(())
            };
            let mut indexes = SegmentIndexes::default();
            called_off()?;
            if let Some((config, hash)) = &wanted.star_tree {
                let trees = segments
                    .iter()
                    .map(|input| {
                        let file = input_index(&table_dir, input, SidecarKind::StarTree)?;
                        StarTreeIndex::read_from(&file)
                    })
                    .collect::<Result<Vec<_>>>()?;
                let file_name = SidecarKind::StarTree.file_name(None, 1);
                let output = staging.path().join(&file_name);
                merge_star_trees(
                    &trees.iter().collect::<Vec<_>>(),
                    config,
                    table.schema(),
                    &output,
                    &scratch,
                    &build_memory,
                )?;
                let size = sync(&output)?;
                indexes.set(
                    SidecarKind::StarTree,
                    Some(IndexState::built_now(
                        hash.clone(),
                        Some(size),
                        1,
                        vec![file_name],
                    )),
                );
            }
            called_off()?;
            if let Some((_, hash)) = &wanted.inverted {
                let files = segments
                    .iter()
                    .map(|input| input_index(&table_dir, input, SidecarKind::Inverted))
                    .collect::<Result<Vec<_>>>()?;
                let moves: Vec<_> = maps
                    .iter()
                    .map(|map| move |rows: RoaringBitmap| moved(map, &rows))
                    .collect();
                let inputs: Vec<_> = files
                    .iter()
                    .zip(&moves)
                    .map(|(path, rows)| InvertedInput { path, rows })
                    .collect();
                let file_name = SidecarKind::Inverted.file_name(None, 1);
                let output = staging.path().join(&file_name);
                let mut writer = BufWriter::new(File::create(&output)?);
                merge_inverted_indexes(&inputs, &mut writer, &build_memory)?;
                writer.flush()?;
                drop(writer);
                sync(&output)?;
                indexes.set(
                    SidecarKind::Inverted,
                    Some(IndexState::built_now(
                        hash.clone(),
                        None,
                        1,
                        vec![file_name],
                    )),
                );
            }
            drop(maps);
            called_off()?;
            if let Some((columns, hash)) = &wanted.range {
                // A range index is built from the merged file, a column at a
                // time: it holds no more than merging would.
                IndexBuild {
                    rows,
                    schema: table.schema(),
                    transforms: table.transform_configs(),
                    limits: PartLimits::for_table(table.settings())?,
                    scratch: &scratch,
                    memory: &build_memory,
                }
                .range(columns, staging.path(), 1)?;
                indexes.set(
                    SidecarKind::Range,
                    Some(IndexState::built_now(
                        hash.clone(),
                        None,
                        1,
                        SidecarKind::Range.file_names(columns, 1),
                    )),
                );
            }
            Ok::<_, anyhow::Error>((staging, indexes))
        })
        .await
        .context("merging the indexes panicked")??;
        let (staging, indexes) = indexes;
        segment.indexes = indexes;
        IndexRecord {
            version: INDEX_RECORD_VERSION,
            parquet_location: segment.parquet_location.clone(),
            row_count: segment.row_count,
            table_uuid: Some(view.table.table_uuid().to_owned()),
            indexes: segment.indexes.clone(),
        }
        .write(staging.path())?;
        std::fs::create_dir_all(&view.table_dir)?;
        std::fs::rename(staging.path(), &destination)
            .with_context(|| format!("put the index folder at {}", destination.display()))?;
        File::open(&view.table_dir).and_then(|directory| directory.sync_all())?;
        Ok(Prepared {
            file,
            segment,
            folder,
        })
    }

    /// Whether the table is still the one the merge was prepared for, with the
    /// settings that shape a file and its indexes. New merge limits apply to
    /// later merges.
    fn unchanged(&self, name: &str, before: &TableMetadata) -> Result<bool> {
        let catalog = self
            .catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?;
        let Some(now) = catalog.get_table(name) else {
            return Ok(false);
        };
        let shaping = |table: &TableMetadata| {
            let mut settings = table.settings().clone();
            settings.merge = None;
            settings.to_properties()
        };
        Ok(now.table_uuid() == before.table_uuid() && shaping(now)? == shaping(before)?)
    }

    /// Remove a merge that will not be committed.
    async fn discard(&self, name: &str, prepared: &Prepared) -> Result<()> {
        self.sink
            .remove_data_file(name, prepared.file.file_path())
            .await?;
        std::fs::remove_dir_all(&prepared.folder)
            .with_context(|| format!("remove {}", prepared.folder.display()))
    }

    /// Commit the merge, repeating a commit whose outcome is unknown until it
    /// is known. `false` when the merge was called off first: whether it landed
    /// is then left for the next read of the table from Iceberg, and its file
    /// and index folder stay.
    async fn commit(
        &self,
        name: &str,
        view: &View,
        replaced: &[String],
        prepared: &Prepared,
        running: &Running<'_>,
    ) -> Result<bool> {
        let segment_id = format!("{name}__merge__{}", uuid::Uuid::now_v7());
        let mut wait = RETRY_FIRST;
        loop {
            let commit = self.sink.commit_merge(
                name,
                replaced,
                prepared.file.clone(),
                &segment_id,
                Some(view.table.table_uuid()),
            );
            let outcome = tokio::select! {
                outcome = commit => outcome,
                () = running.cancel.cancelled() => break,
            };
            let error = match outcome {
                Ok(_) => return Ok(true),
                Err(error) => error,
            };
            if error.is::<MergeRefused>() {
                // The file is already removed.
                std::fs::remove_dir_all(&prepared.folder)
                    .with_context(|| format!("remove {}", prepared.folder.display()))?;
                return Err(error);
            }
            tracing::warn!(
                table = name,
                "the outcome of a merge's commit is unknown; trying again in {wait:?}: {error:#}"
            );
            tokio::select! {
                () = tokio::time::sleep(wait) => {}
                () = running.cancel.cancelled() => break,
            }
            wait = (wait * 2).min(RETRY_MOST);
        }
        running.leave_unresolved();
        Ok(false)
    }

    /// Put the merged segment in the place of its inputs, in one step for
    /// queries. Index folders of the inputs stay: a running query may read
    /// them.
    fn swap(&self, name: &str, replaced: &[String], merged: SegmentMetadata) -> Result<()> {
        let provider = self
            .providers
            .as_ref()
            .and_then(|providers| get_live_table(providers, name));
        let change = || -> Result<()> {
            self.catalog
                .write()
                .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?
                .swap_segments(name, replaced, merged)
        };
        match provider {
            Some(provider) => provider.with_publication(&self.catalog, name, change),
            None => change(),
        }
    }
}

/// The index file of `kind` that `input` records.
fn input_index(table_dir: &Path, input: &SegmentMetadata, kind: SidecarKind) -> Result<PathBuf> {
    let file = input
        .indexes
        .get(kind)
        .and_then(|state| state.files.first())
        .with_context(|| format!("segment '{}' records no {kind:?} index file", input.id))?;
    Ok(table_dir.join(&input.id).join(file))
}

/// An input's rows where they are in the merged file.
fn moved(map: &RowMap, rows: &RoaringBitmap) -> RoaringBitmap {
    rows.iter().map(|row| map.position(row)).collect()
}

/// Make `file` durable and return its size.
fn sync(file: &Path) -> Result<u64> {
    let file = File::open(file)?;
    file.sync_all()?;
    Ok(file.metadata()?.len())
}

/// Count `bytes` for a merge in the shared pool, or refuse it.
fn reserve(memory: &MemoryReservation, bytes: u64) -> Result<()> {
    let bytes = usize::try_from(bytes).context("merge memory")?;
    memory
        .try_resize(bytes)
        .context("not enough memory to merge")
}
