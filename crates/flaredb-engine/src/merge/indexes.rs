//! The indexes of a merged file, made from those of its inputs without
//! building them from rows again.

use std::fs::File;
use std::io::{BufWriter, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::execution::memory_pool::MemoryPool;
use roaring::RoaringBitmap;
use tokio_util::sync::CancellationToken;

use super::rows::RowMap;
use crate::catalog::{
    SegmentMetadata, TableMetadata, compute_inverted_index_hash, compute_range_index_hash,
};
use crate::index_build::IndexBuild;
use crate::index_memory::BuildMemory;
use crate::index_parts::{PartLimits, SegmentRows};
use crate::index_state::{IndexState, SegmentIndexes, SidecarKind};
use crate::indexer::needs_build;
use crate::inverted_index::{InvertedInput, merge_inverted_indexes};
use crate::star_tree::StarTreeConfig;
use crate::star_tree::builder::StarTreeIndex;
use crate::star_tree::merge::merge_star_trees;

/// The indexes a table asks of each file, with the hash of each configuration.
#[derive(Debug, Clone)]
pub(super) struct Wanted {
    pub star_tree: Option<(StarTreeConfig, String)>,
    pub inverted: Option<(Vec<String>, String)>,
    pub range: Option<(Vec<String>, String)>,
}

impl Wanted {
    pub(super) fn of(table: &TableMetadata) -> Result<Self> {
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
    pub(super) fn built(&self, segment: &SegmentMetadata, table_dir: &Path) -> bool {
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

/// The generation of a merged file's index files: it has had no others.
const GENERATION: u64 = 1;

/// What merging one file's indexes needs.
pub(super) struct IndexMerge {
    /// The inputs, in the order of `maps`.
    pub segments: Vec<SegmentMetadata>,
    pub maps: Vec<RowMap>,
    pub wanted: Wanted,
    pub table: TableMetadata,
    pub table_dir: PathBuf,
    /// The merged file's rows.
    pub rows: SegmentRows<'static>,
    pub scratch: PathBuf,
    pub pool: Arc<dyn MemoryPool>,
    pub cancel: CancellationToken,
}

impl IndexMerge {
    /// Write the merged file's index files into `directory` and return what to
    /// record of them.
    pub(super) fn write(mut self, directory: &Path) -> Result<SegmentIndexes> {
        let memory = BuildMemory::limited(&self.pool);
        let mut indexes = SegmentIndexes::default();
        self.called_off()?;
        self.star_tree(directory, &memory, &mut indexes)?;
        self.called_off()?;
        self.inverted(directory, &memory, &mut indexes)?;
        // Only the inverted index moves rows.
        self.maps = Vec::new();
        self.called_off()?;
        self.range(directory, &memory, &mut indexes)?;
        Ok(indexes)
    }

    fn called_off(&self) -> Result<()> {
        anyhow::ensure!(!self.cancel.is_cancelled(), "the merge was called off");
        Ok(())
    }

    /// The index file of `kind` of each input.
    fn inputs(&self, kind: SidecarKind) -> Result<Vec<PathBuf>> {
        self.segments
            .iter()
            .map(|input| {
                let file = input
                    .indexes
                    .get(kind)
                    .and_then(|state| state.files.first())
                    .with_context(|| {
                        format!("segment '{}' records no {kind:?} index file", input.id)
                    })?;
                Ok(self.table_dir.join(&input.id).join(file))
            })
            .collect()
    }

    fn star_tree(
        &self,
        directory: &Path,
        memory: &BuildMemory,
        indexes: &mut SegmentIndexes,
    ) -> Result<()> {
        let Some((config, hash)) = &self.wanted.star_tree else {
            return Ok(());
        };
        let trees = self
            .inputs(SidecarKind::StarTree)?
            .iter()
            .map(|file| StarTreeIndex::read_from(file))
            .collect::<Result<Vec<_>>>()?;
        let file_name = SidecarKind::StarTree.file_name(None, GENERATION);
        let output = directory.join(&file_name);
        merge_star_trees(
            &trees.iter().collect::<Vec<_>>(),
            config,
            self.table.schema(),
            &output,
            &self.scratch,
            memory,
        )?;
        let size = sync(&output)?;
        record(
            indexes,
            SidecarKind::StarTree,
            hash,
            Some(size),
            vec![file_name],
        );
        Ok(())
    }

    fn inverted(
        &self,
        directory: &Path,
        memory: &BuildMemory,
        indexes: &mut SegmentIndexes,
    ) -> Result<()> {
        let Some((_, hash)) = &self.wanted.inverted else {
            return Ok(());
        };
        let files = self.inputs(SidecarKind::Inverted)?;
        let moves: Vec<_> = self
            .maps
            .iter()
            .map(|map| move |rows: RoaringBitmap| moved(map, &rows))
            .collect();
        let inputs: Vec<_> = files
            .iter()
            .zip(&moves)
            .map(|(path, rows)| InvertedInput { path, rows })
            .collect();
        let file_name = SidecarKind::Inverted.file_name(None, GENERATION);
        let output = directory.join(&file_name);
        let mut writer = BufWriter::new(File::create(&output)?);
        merge_inverted_indexes(&inputs, &mut writer, memory)?;
        writer.flush()?;
        drop(writer);
        sync(&output)?;
        record(indexes, SidecarKind::Inverted, hash, None, vec![file_name]);
        Ok(())
    }

    /// A range index is built from the merged file, a column at a time: it
    /// holds no more than merging would.
    fn range(
        self,
        directory: &Path,
        memory: &BuildMemory,
        indexes: &mut SegmentIndexes,
    ) -> Result<()> {
        let Some((columns, hash)) = &self.wanted.range else {
            return Ok(());
        };
        IndexBuild {
            rows: self.rows,
            schema: self.table.schema(),
            transforms: self.table.transform_configs(),
            limits: PartLimits::for_table(self.table.settings())?,
            scratch: &self.scratch,
            memory,
        }
        .range(columns, directory, GENERATION)?;
        let files = SidecarKind::Range.file_names(columns, GENERATION);
        record(indexes, SidecarKind::Range, hash, None, files);
        Ok(())
    }
}

fn record(
    indexes: &mut SegmentIndexes,
    kind: SidecarKind,
    hash: &str,
    size: Option<u64>,
    files: Vec<String>,
) {
    let state = IndexState::built_now(hash.to_owned(), size, GENERATION, files);
    indexes.set(kind, Some(state));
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
