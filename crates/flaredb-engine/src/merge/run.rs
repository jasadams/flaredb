//! One merge: choose the files, write their rows as one data file, merge their
//! indexes, commit, and swap the catalog in one step. It coordinates; reading
//! and writing rows and indexes belong to the modules it calls.

use std::collections::HashMap;
use std::fs::File;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Instant;

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use tokio_util::sync::CancellationToken;

use super::control::{MergeControl, Running};
use super::indexes::IndexMerge;
use super::plan::{Input, InputCost, Plan, plan};
use super::rows::{RowMap, merge_rows};
use super::select::{Candidate, Limits, Lowest, select};
use crate::catalog::{Catalog, SegmentMetadata, TableMetadata};
use crate::durable_file::sync_directory;
use crate::iceberg_sink::{CommittedDataFile, IcebergSink, MergeRefused, SegmentWriteConfig};
use crate::index_staging::{INDEX_BUILD_DIR, IndexStaging};
use crate::index_state::{INDEX_RECORD_VERSION, IndexRecord, SegmentIndexes};
use crate::indexer::{Wanted, index_source_rows, retry_delay};
use crate::ingestion::live_table::{LiveTableRegistry, get_live_table};
use crate::object_storage::ObjectStorageConfig;
use crate::write::record_segment_count;

/// Bytes of an input in object storage copied at a time.
const COPY_BYTES: u64 = 8 * 1024 * 1024;

/// What merging needs of the engine.
#[derive(Debug, Clone)]
pub struct Merger {
    pub catalog: Arc<RwLock<Catalog>>,
    pub data_dir: PathBuf,
    pub sink: Arc<IcebergSink>,
    pub providers: Option<LiveTableRegistry>,
    pub object_store_config: Option<Arc<ObjectStorageConfig>>,
    pub memory_pool: Arc<dyn MemoryPool>,
    pub control: Arc<MergeControl>,
}

/// A table as a merge of it started.
struct View {
    name: String,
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

/// What a look at a table for files to merge did.
pub enum MergeOutcome {
    /// The segment that took the place of the files merged.
    Merged(String),
    /// There was nothing to merge, or the merge was called off.
    Nothing,
    /// The table's settings changed while the merge ran; it was thrown away.
    Outdated,
    /// The merge is prepared and the outcome of its commit is unknown. It still
    /// holds the right to merge until [`UnsettledCommit::settle`] ends.
    CommitUnknown(Box<UnsettledCommit>),
}

/// A merge on its way into the table.
pub struct UnsettledCommit {
    merger: Merger,
    view: View,
    /// The data files and segments the merged file replaces.
    replaced: Vec<String>,
    replaced_ids: Vec<String>,
    prepared: Prepared,
    segment_id: String,
    running: Running,
    started: Instant,
    attempts: u32,
}

impl UnsettledCommit {
    /// Repeat the commit, after a growing wait, until its outcome is known.
    ///
    /// When the merge is called off first, whether it landed is left for the
    /// next read of the table from Iceberg, and its file and index folder stay.
    ///
    /// # Errors
    /// The commit was refused. The table is as it was.
    pub(crate) async fn settle(mut self: Box<Self>) -> Result<MergeOutcome> {
        loop {
            let wait = retry_delay(self.attempts);
            tokio::select! {
                () = tokio::time::sleep(wait) => {}
                () = self.running.cancel.cancelled() => break,
            }
            let attempt = self.attempt().await?;
            match attempt {
                Attempt::Committed => return self.finish(),
                Attempt::CalledOff => break,
                Attempt::Unknown => {}
            }
        }
        self.leave();
        Ok(MergeOutcome::Nothing)
    }

    /// Give up on a commit whose outcome is unknown. Its file is named in the
    /// log: if the commit did not land, no snapshot ever names it and the
    /// removal of old history cannot find it.
    fn leave(&mut self) {
        tracing::warn!(
            table = self.view.name,
            called_off_file = self.prepared.file.file_path(),
            "a merge was called off before the outcome of its commit was known; its file stays"
        );
        self.running.leave_unresolved();
    }

    /// Send the commit once.
    async fn attempt(&mut self) -> Result<Attempt> {
        let name = &self.view.name;
        let commit = self.merger.sink.commit_merge(
            name,
            &self.replaced,
            self.prepared.file.clone(),
            &self.segment_id,
            Some(self.view.table.table_uuid()),
        );
        let outcome = tokio::select! {
            outcome = commit => outcome,
            () = self.running.cancel.cancelled() => return Ok(Attempt::CalledOff),
        };
        let Err(error) = outcome else {
            return Ok(Attempt::Committed);
        };
        if error.is::<MergeRefused>() {
            // The file is already removed.
            std::fs::remove_dir_all(&self.prepared.folder)
                .with_context(|| format!("remove {}", self.prepared.folder.display()))?;
            return Err(error);
        }
        self.attempts += 1;
        tracing::warn!(
            table = name,
            attempts = self.attempts,
            "the outcome of a merge's commit is unknown and it will be tried again: {error:#}"
        );
        Ok(Attempt::Unknown)
    }

    /// Put the committed merge in the place of its inputs.
    fn finish(self) -> Result<MergeOutcome> {
        let name = &self.view.name;
        let id = self.prepared.segment.id.clone();
        self.merger
            .swap(name, &self.replaced_ids, self.prepared.segment)?;
        tracing::info!(
            table = name,
            segment = id,
            files = self.replaced_ids.len(),
            seconds = self.started.elapsed().as_secs_f64(),
            "merged files",
        );
        Ok(MergeOutcome::Merged(id))
    }
}

enum Attempt {
    Committed,
    Unknown,
    CalledOff,
}

impl Merger {
    /// Merge one run of `table`'s files.
    ///
    /// # Errors
    /// The merge failed or was refused memory. The table is as it was.
    pub(crate) async fn merge_table(&self, table: &str) -> Result<MergeOutcome> {
        let Some(running) = self.control.begin(table).await else {
            return Ok(MergeOutcome::Nothing);
        };
        let cancel = running.cancel.clone();
        match self.run(table, running).await {
            // Whatever failed once the merge was called off is of no account.
            Err(_) if cancel.is_cancelled() => Ok(MergeOutcome::Nothing),
            result => result,
        }
    }

    async fn run(&self, name: &str, running: Running) -> Result<MergeOutcome> {
        let table = {
            let catalog = self
                .catalog
                .read()
                .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?;
            match catalog.get_table(name) {
                // Upsert tables are not merged.
                Some(table) if table.upsert_config().is_none() => table.clone(),
                _ => return Ok(MergeOutcome::Nothing),
            }
        };
        let view = View {
            name: name.to_owned(),
            wanted: Wanted::of(name, &table),
            table_dir: self.data_dir.join("tables").join(name),
            table,
        };
        let Some(chosen) = self.choose(name, &view, &running.cancel).await? else {
            return Ok(MergeOutcome::Nothing);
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
        let started = Instant::now();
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
            .prepare(&view, chosen, file, maps, &memory, &running.cancel)
            .await
        {
            Ok(prepared) => prepared,
            Err(error) => {
                self.sink.remove_data_file(name, &url).await?;
                return Err(error);
            }
        };
        drop(memory);

        if running.cancel.is_cancelled() {
            self.discard(name, &prepared).await?;
            return Ok(MergeOutcome::Nothing);
        }
        if !self.unchanged(name, &view.table)? {
            self.discard(name, &prepared).await?;
            return Ok(MergeOutcome::Outdated);
        }
        let mut commit = Box::new(UnsettledCommit {
            merger: self.clone(),
            segment_id: format!("{name}__merge__{}", uuid::Uuid::now_v7()),
            view,
            replaced,
            replaced_ids,
            prepared,
            running,
            started,
            attempts: 0,
        });
        let attempt = commit.attempt().await?;
        match attempt {
            Attempt::Committed => commit.finish(),
            Attempt::Unknown => Ok(MergeOutcome::CommitUnknown(commit)),
            Attempt::CalledOff => {
                commit.leave();
                Ok(MergeOutcome::Nothing)
            }
        }
    }

    /// Choose the files to merge, as many as fit the memory share.
    async fn choose(
        &self,
        name: &str,
        view: &View,
        cancel: &CancellationToken,
    ) -> Result<Option<Chosen>> {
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
                    .map(|sorted| Lowest(sorted.lower.clone())),
            })
            .collect();
        let share = match self.memory_pool.memory_limit() {
            MemoryLimit::Finite(limit) => Some(limit as u64 / 5),
            MemoryLimit::Infinite | MemoryLimit::Unknown => None,
        };
        let mut max_inputs = usize::MAX;
        let copies = IndexStaging::new_in(&self.data_dir.join(INDEX_BUILD_DIR))?;
        let mut opened: HashMap<String, (PathBuf, InputCost)> = HashMap::new();
        'select: loop {
            let Some(run) = select(&candidates, limits, max_inputs) else {
                return Ok(None);
            };
            let sorted = candidates[run[0]].order.is_some();
            let mut inputs = Vec::with_capacity(run.len());
            let mut paths = Vec::with_capacity(run.len());
            let mut total = 0;
            let mut planned = None;
            // Files are opened one at a time, so that none is opened past
            // those that fit the memory share.
            for &position in &run {
                let segment = &segments[position];
                if !opened.contains_key(&segment.id) {
                    let path = if let Some(path) = segment.local_parquet_path() {
                        path
                    } else {
                        tokio::select! {
                            path = self.copy_input(name, segment, copies.path()) => path?,
                            () = cancel.cancelled() => return Ok(None),
                        }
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
                total += candidates[position].rows;
                let (plan, fit) = plan(&inputs, total, share, sorted);
                if fit < inputs.len() {
                    max_inputs = fit;
                    continue 'select;
                }
                planned = Some(plan);
            }
            return Ok(Some(Chosen {
                segments: run
                    .iter()
                    .map(|&position| segments[position].clone())
                    .collect(),
                paths,
                sorted_column: column.filter(|_| sorted).map(str::to_owned),
                plan: planned.context("a merge of no files")?,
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
        let batch_rows = chosen.plan.batch_rows;
        let cancel = cancel.clone();
        let reading = tokio::task::spawn_blocking(move || {
            let merged = merge_rows(
                &paths,
                &schema,
                sorted_column.as_deref(),
                batch_rows,
                |batch| {
                    anyhow::ensure!(!cancel.is_cancelled(), "the merge was called off");
                    sender
                        .blocking_send(Ok(batch))
                        .map_err(|_| anyhow::anyhow!("the merged file is no longer written"))
                },
            );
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
    async fn prepare(
        &self,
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
        reserve(memory, plan.map_bytes)?;

        let CommittedDataFile {
            id,
            url,
            record_count,
            size_bytes,
            sorted,
        } = self
            .sink
            .sorted_data_file(&view.name, &file, sorted_column.as_deref())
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
        let merging = IndexMerge {
            segments,
            maps,
            wanted: view.wanted.clone(),
            table: view.table.clone(),
            table_dir: view.table_dir.clone(),
            rows,
            scratch,
            pool: Arc::clone(&self.memory_pool),
            cancel: cancel.clone(),
        };
        let (staging, indexes) = tokio::task::spawn_blocking(move || {
            let indexes = merging.write(staging.path())?;
            anyhow::Ok((staging, indexes))
        })
        .await
        .context("merging the indexes panicked")??;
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
        std::fs::rename(staging.path(), &folder)
            .with_context(|| format!("put the index folder at {}", folder.display()))?;
        sync_directory(&view.table_dir)?;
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
        let now = self
            .catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?
            .get_table(name)
            .cloned();
        let Some(now) = now else {
            return Ok(false);
        };
        let shaping = |table: &TableMetadata| {
            let mut settings = table.settings().clone();
            settings.merge = None;
            settings.to_properties()
        };
        Ok(now.table_uuid() == before.table_uuid() && shaping(&now)? == shaping(before)?)
    }

    /// Remove a merge that will not be committed.
    async fn discard(&self, name: &str, prepared: &Prepared) -> Result<()> {
        self.sink
            .remove_data_file(name, prepared.file.file_path())
            .await?;
        std::fs::remove_dir_all(&prepared.folder)
            .with_context(|| format!("remove {}", prepared.folder.display()))
    }

    /// Put the merged segment in the place of its inputs, in one step for
    /// queries. Index folders of the inputs stay, for the queries running now;
    /// they go with the data files a day later (`crate::expiry`).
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
        match &provider {
            Some(provider) => provider.with_publication(&self.catalog, name, change),
            None => change(),
        }?;
        // A provider registered while the swap ran may have been built before
        // it; see `register_live_table`.
        if let Some(registered) = self
            .providers
            .as_ref()
            .and_then(|providers| get_live_table(providers, name))
            && !provider.is_some_and(|provider| Arc::ptr_eq(&provider, &registered))
        {
            registered.refresh_from_catalog(&self.catalog, name)?;
        }
        let segments = self
            .catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog poisoned: {error}"))?
            .get_table(name)
            .map(|table| table.segments().len());
        if let Some(segments) = segments {
            record_segment_count(name, segments);
        }
        Ok(())
    }
}

/// Count `bytes` for a merge in the shared pool, or refuse it.
fn reserve(memory: &MemoryReservation, bytes: u64) -> Result<()> {
    let bytes = usize::try_from(bytes).context("merge memory")?;
    memory
        .try_resize(bytes)
        .context("not enough memory to merge")
}
