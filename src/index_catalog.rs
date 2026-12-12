// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! The `IndexCatalog` seam: the one question the optimizer asks about an index.
//!
//! Today the prune/optimizer path resolves an index by joining a local
//! `PathBuf` with a hardcoded filename and calling a per-type LRU cache. Index
//! identity, discovery, and storage location all collapse into "a file next to
//! `data.parquet` in a segment dir." This module inserts a single layer of
//! indirection — [`IndexCatalog`] — between [`crate::segment_indexes::SegmentIndexes`]
//! (which still owns the FLA-119 column-membership gate) and
//! [`crate::index_cache::IndexLruCache`] (which still turns an artifact handle
//! into a resident `Arc<T>`).
//!
//! Phase 1 is the **binding** phase, not the **bytes** phase: the artifact
//! format (`startree.{generation}.idx`, `inverted.{generation}.idx`,
//! `range_{col}.{generation}.idx`, bloom-in-Parquet)
//! is byte-identical, and the only Phase-1 implementation
//! ([`ManifestIndexCatalog`]) reproduces today's path-joining + `Path::exists`
//! discovery exactly. The trait exists so a Phase-6 `IcebergIndexCatalog` is a
//! new `impl`, not a rewrite.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Result;

use crate::catalog::TableMetadata;

// ─── Binding key ───────────────────────────────────────────────────────────

/// Identifies the immutable data a set of indexes is bound to.
///
/// An index is *structurally* never stale because it is bound to immutable
/// data: today a sealed local segment, tomorrow an Iceberg snapshot's data
/// file. A new snapshot with a new data-file path is simply unindexed work to
/// do lazily — never a "rebuild because the bytes under me changed" event.
///
/// Mirrors Iceberg field names (`snapshot_id`, `data_file_path`) so the
/// Phase-6 `IcebergIndexCatalog` adapter is near-mechanical.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DataBinding {
    /// The table this data belongs to (`FlareDB` table name now; Iceberg
    /// `namespace.table` later — opaque to the catalog seam).
    pub table: Arc<str>,

    /// The immutable data file the indexes cover. Reuses the exact local-vs-remote
    /// split that [`crate::parquet_segment::ParquetSegment`]'s `parquet_location`
    /// already encodes.
    pub data_file: DataFileRef,

    /// Iceberg snapshot id, when the data came from an Iceberg snapshot.
    ///
    /// `None` for today's native sealed segments. The catalog treats `None` as
    /// "owned native segment, identity is the `data_file` path." When Phase 3
    /// lands, sealed segments carry a snapshot id and this becomes `Some`.
    pub snapshot: Option<SnapshotId>,

    /// The segment's recorded index files (`indexes.json`). Artifact resolution
    /// uses the recorded generation's name; a kind with no record has no file.
    pub indexes: crate::index_state::SegmentIndexes,
}

impl DataBinding {
    /// Construct a binding for a local (owned, on-disk) segment directory.
    #[must_use]
    pub fn local(table: Arc<str>, segment_dir: PathBuf) -> Self {
        Self {
            table,
            data_file: DataFileRef::Local { segment_dir },
            snapshot: None,
            indexes: crate::index_state::SegmentIndexes::default(),
        }
    }

    /// Construct a binding for a segment whose data file is a local file other
    /// than `{segment_dir}/data.parquet`: the Iceberg data file a seal committed
    /// to a local warehouse. The index sidecars stay in `segment_dir`; the bloom
    /// filters are read from `data_file`.
    #[must_use]
    pub fn local_file(table: Arc<str>, segment_dir: PathBuf, data_file: PathBuf) -> Self {
        Self {
            table,
            data_file: DataFileRef::LocalFile {
                segment_dir,
                data_file,
            },
            snapshot: None,
            indexes: crate::index_state::SegmentIndexes::default(),
        }
    }

    /// Construct a binding for an object-store-backed (owned-but-remote) data
    /// file. The local sidecar directory is still carried because Phase-1
    /// index artifacts (`startree.{generation}.idx`, …) live next to the local `segment_dir`
    /// even when `data.parquet` is remote.
    #[must_use]
    pub fn object(table: Arc<str>, segment_dir: PathBuf, url: Arc<str>) -> Self {
        Self {
            table,
            data_file: DataFileRef::Object { segment_dir, url },
            snapshot: None,
            indexes: crate::index_state::SegmentIndexes::default(),
        }
    }

    /// Construct a binding for a foreign Iceberg snapshot (Phase 2a).
    ///
    /// `data_files` are the snapshot's live data-file URLs; they are sorted so
    /// the binding hashes and compares deterministically regardless of manifest
    /// enumeration order.
    #[must_use]
    pub fn iceberg_snapshot(
        catalog: Arc<str>,
        namespace: Arc<str>,
        table: Arc<str>,
        snapshot: SnapshotId,
        mut data_files: Vec<String>,
    ) -> Self {
        data_files.sort_unstable();
        // The `table` field of the binding is the fully-qualified reference so
        // it never collides with an owned single-name table.
        let qualified: Arc<str> = Arc::from(format!("{catalog}.{namespace}.{table}").as_str());
        Self {
            table: qualified,
            data_file: DataFileRef::IcebergSnapshot {
                catalog,
                namespace,
                table,
                data_files: Arc::from(data_files),
            },
            snapshot: Some(snapshot),
            indexes: crate::index_state::SegmentIndexes::default(),
        }
    }

    /// Attach the segment's recorded index files, so artifact resolution uses the
    /// generation each kind recorded instead of a fixed file name.
    #[must_use]
    pub fn with_indexes(mut self, indexes: crate::index_state::SegmentIndexes) -> Self {
        self.indexes = indexes;
        self
    }

    /// The local segment directory that holds this binding's index sidecars, or
    /// `None` for bindings with no local sidecar dir (foreign Iceberg snapshots,
    /// whose artifacts live remotely in the separate index store).
    ///
    /// In Phase 1 the index artifacts are always local sidecars next to the
    /// (possibly remote) `data.parquet`, so the local/object variants carry the
    /// local directory.
    #[must_use]
    pub fn segment_dir(&self) -> Option<&Path> {
        match &self.data_file {
            DataFileRef::Local { segment_dir }
            | DataFileRef::LocalFile { segment_dir, .. }
            | DataFileRef::Object { segment_dir, .. } => Some(segment_dir),
            DataFileRef::IcebergSnapshot { .. } => None,
        }
    }
}

/// Locates the immutable data file. Unifies today's local-dir model and the
/// remote/object-store model that already exists for S3 segments.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DataFileRef {
    /// Local segment directory containing `data.parquet` (+ today's sidecars).
    Local { segment_dir: PathBuf },
    /// A local data file outside the segment directory (the Iceberg data file of
    /// a segment sealed into a local warehouse); sidecars are in `segment_dir`.
    LocalFile {
        segment_dir: PathBuf,
        data_file: PathBuf,
    },
    /// Object-store-backed `data.parquet` (`s3://…`). The `segment_dir` still
    /// locates the local index sidecars (Phase 1 keeps them on disk).
    Object { segment_dir: PathBuf, url: Arc<str> },
    /// A foreign Iceberg snapshot's data-file set (Phase 2a).
    ///
    /// Unlike [`Self::Local`]/[`Self::Object`], there is **no local segment
    /// directory**: foreign Iceberg data lives in the user's warehouse bucket
    /// (which we never write to) and the star-tree artifact lives remotely in
    /// `FlareDB`'s separate index store. This makes "no local dir, remote
    /// artifact" a first-class binding shape rather than overloading `Object`
    /// with an optional sidecar dir (Phase-2 design Decision 2).
    ///
    /// The `data_files` set, paired with the binding's `snapshot`, is the
    /// immutable identity the index is bound to: a new snapshot produces new
    /// data-file paths, so the binding for it is simply absent (scan fallback +
    /// lazy rebuild) rather than a "bytes changed under me" invalidation.
    IcebergSnapshot {
        /// The catalog the table was attached under (first part of the
        /// fully-qualified `catalog.namespace.table`).
        catalog: Arc<str>,
        /// The Iceberg namespace.
        namespace: Arc<str>,
        /// The Iceberg table name.
        table: Arc<str>,
        /// The snapshot's live data-file URLs (`s3://…`). Sorted at
        /// construction so the binding hashes/compares deterministically.
        data_files: Arc<[String]>,
    },
}

/// Iceberg snapshot id (`i64` to match Iceberg). Newtype so it can't be
/// confused with a row count or offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SnapshotId(pub i64);

// ─── Index identity / artifact types ────────────────────────────────────────

/// The kinds of index the overlay tracks.
///
/// Stats (Parquet footer min/max) are deliberately NOT here — they are not an
/// overlay artifact. Bloom is included for uniformity even though its bytes live
/// inside the Parquet file today (the artifact handle just points at
/// `data.parquet`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IndexKind {
    StarTree,
    Inverted,
    Range,
    Bloom,
}

impl IndexKind {
    /// Human-readable name for log/test messages.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StarTree => "star-tree",
            Self::Inverted => "inverted",
            Self::Range => "range",
            Self::Bloom => "bloom",
        }
    }

    /// The `indexes.json` slot that records this kind's sidecar files. Bloom
    /// filters live inside the Parquet file, so they have no sidecar slot.
    const fn sidecar_kind(self) -> Option<crate::index_state::SidecarKind> {
        match self {
            Self::StarTree => Some(crate::index_state::SidecarKind::StarTree),
            Self::Inverted => Some(crate::index_state::SidecarKind::Inverted),
            Self::Range => Some(crate::index_state::SidecarKind::Range),
            Self::Bloom => None,
        }
    }
}

/// Build/validity lifecycle of a bound index. Mirrors the Iceberg
/// secondary-index notion of an index version having a state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexStatus {
    /// Built and bound to the data — usable now.
    Ready,
    /// Known to be wanted (config says so) but not yet built for this binding.
    /// The query path treats this exactly like "absent": scan fallback.
    Pending,
}

/// Where the index bytes live. A *stable handle*, not necessarily a local path
/// — for Phase 5/6 this is an object-store URL into the separate index store.
///
/// The catalog returns this (not a bare `PathBuf`) precisely so the
/// `PathBuf`-keyed cache is not locked into the trait surface.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ArtifactLocation {
    /// Local sidecar file (today's model). The cache loads it via the existing
    /// `CacheableIndex::load_from_path`.
    LocalFile(PathBuf),
    /// Object-store artifact (Phase 5+ separate index store). Not loaded in
    /// Phase 1; included so the type is migration-stable.
    Object(Arc<str>),
}

impl ArtifactLocation {
    /// The local file path, if this artifact lives on local disk. Phase 1
    /// artifacts are always [`ArtifactLocation::LocalFile`].
    #[must_use]
    pub fn as_local_file(&self) -> Option<&Path> {
        match self {
            Self::LocalFile(path) => Some(path),
            Self::Object(_) => None,
        }
    }
}

/// Mirrors Iceberg `IndexVersion`.
///
/// Phase 1 stubs this at `IndexVersion(0)` for every artifact (path-keyed
/// caching + the existing `invalidate(path)` stays the rebuild path); real
/// version issuance is revisited at Phase 5.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct IndexVersion(pub u64);

/// A resolved, usable index artifact.
///
/// Carries everything the cache needs to load the bytes, with NO knowledge of
/// how the catalog found it.
#[derive(Debug, Clone)]
pub struct IndexArtifact {
    pub kind: IndexKind,
    /// The columns this artifact covers. Lets the optimizer answer "covering
    /// columns C" without loading the bytes (the catalog-side source of the
    /// FLA-119 covered-column sets). Empty when the catalog does not track a
    /// covered-column set for this kind (e.g. star-tree, whose coverage is
    /// answered by `can_use_star_tree` above the seam).
    pub columns: Arc<[String]>,
    /// Where the bytes live. A stable handle, not necessarily a local path.
    pub location: ArtifactLocation,
    pub status: IndexStatus,
    /// Phase 1: always version `0` (see [`IndexVersion`]).
    pub version: IndexVersion,
}

// ─── The trait ──────────────────────────────────────────────────────────────

/// The one question the optimizer asks.
///
/// Implementations: [`ManifestIndexCatalog`] (Phase 1), `IcebergIndexCatalog`
/// (Phase 6). The optimizer NEVER downcasts or branches on which impl it has —
/// swapping the impl IS the migration.
pub trait IndexCatalog: Send + Sync + std::fmt::Debug {
    /// Resolve the artifact for an index of `kind` bound to `binding`.
    ///
    /// Returns `Ok(None)` when no such index is tracked OR it is `Pending` (not
    /// yet built) — both mean "scan fallback," matching today's missing-file ⇒
    /// `Ok(None)` semantics. For `Range`, `column` names the predicate column
    /// (`range_{column}.{generation}.idx`); it is ignored for the other kinds.
    fn resolve(
        &self,
        binding: &DataBinding,
        kind: IndexKind,
        column: Option<&str>,
    ) -> Result<Option<IndexArtifact>>;

    /// The covered-column set for `kind` at `binding`, WITHOUT resolving/loading
    /// the artifact. The catalog-backed source for the FLA-119 gate
    /// (`should_probe_*`). `None` ⇒ unknown ⇒ caller preserves pre-FLA-119
    /// always-probe behavior. Cheap: answered from the manifest, never the bytes.
    fn covered_columns(&self, binding: &DataBinding, kind: IndexKind) -> Option<Arc<[String]>>;
}

// ─── ManifestIndexCatalog (Phase 1) ──────────────────────────────────────────

/// Per-table index configuration the manifest needs to answer `resolve` and
/// `covered_columns`. Derived from [`TableMetadata`]; holds only the cheap
/// "which kinds are configured + which columns they cover" facts, never bytes.
#[derive(Debug, Clone, Default)]
struct TableIndexConfig {
    /// Whether the table has a star-tree config (gates star-tree resolution,
    /// mirroring `ParquetSegment::new`'s `star_tree_config.is_some()` check).
    has_star_tree: bool,
    /// Inverted-index covered columns. `None` ⇒ unknown (pre-FLA-119
    /// always-probe); `Some` ⇒ the exact set (possibly empty).
    inverted_columns: Option<Arc<[String]>>,
    /// Bloom-filter covered columns. Same `None`/`Some` semantics.
    bloom_columns: Option<Arc<[String]>>,
    /// Range-index covered columns. Same `None`/`Some` semantics.
    range_columns: Option<Arc<[String]>>,
}

/// Backs [`IndexCatalog`] with `FlareDB`'s own state.
///
/// **Rebuildable from ground truth — never a source of truth** (PK-index
/// philosophy): the manifest is a pure function of (catalog config, on-disk
/// sidecar existence), rebuilt on load, NOT persisted in Phase 1.
///
/// Per the resolved design decision, this is a GLOBAL, table-qualified catalog:
/// one shared instance for the engine, holding per-table config internally and
/// keyed by the `DataBinding`'s `table`. Resolution checks `Path::exists` on the
/// binding's `segment_dir` — exactly the check today's accessors do.
#[derive(Debug, Default)]
pub struct ManifestIndexCatalog {
    /// Per-table index config, keyed by table name. Empty ⇒ "no config known"
    /// (the test/eager fallback), in which case resolution is governed purely
    /// by sidecar existence and covered-column sets are unknown.
    tables: HashMap<String, TableIndexConfig>,
}

impl ManifestIndexCatalog {
    /// An empty catalog with no per-table config. Resolution falls back to pure
    /// sidecar existence (any kind whose file exists resolves); covered-column
    /// sets are unknown (`None`). Used by the test/eager `SegmentIndexes` path
    /// where the cache presence already gates by config.
    #[must_use]
    pub fn empty() -> Self {
        Self::default()
    }

    /// Build the overlay config for one table from catalog metadata. Pure
    /// function of [`TableMetadata`] — re-runnable any time, which is what makes
    /// "rebuildable, never a source of truth" hold. Registers the table's index
    /// config so subsequent `resolve`/`covered_columns` for any of its bindings
    /// answer from it.
    #[must_use]
    pub fn from_table(table_name: &str, table: &TableMetadata) -> Self {
        let mut catalog = Self::default();
        catalog.register_table(table_name, table);
        catalog
    }

    /// Register (or replace) one table's index config from catalog metadata.
    pub fn register_table(&mut self, table_name: &str, table: &TableMetadata) {
        let inverted_columns = table
            .inverted_index_columns()
            .map(|cols| Arc::<[String]>::from(cols.to_vec()));
        let bloom_columns = Some(Arc::<[String]>::from(table.bloom_filter_column_names()));
        let range_columns = table
            .range_index_columns()
            .map(|cols| Arc::<[String]>::from(cols.to_vec()));
        self.tables.insert(
            table_name.to_owned(),
            TableIndexConfig {
                has_star_tree: table.star_tree_config().is_some(),
                inverted_columns,
                bloom_columns,
                range_columns,
            },
        );
    }

    /// The per-table config for a binding, or the all-default config when the
    /// table is not registered (the test/eager fallback path).
    fn config_for<'a>(&'a self, binding: &DataBinding) -> std::borrow::Cow<'a, TableIndexConfig> {
        self.tables.get(binding.table.as_ref()).map_or_else(
            || std::borrow::Cow::Owned(TableIndexConfig::default()),
            std::borrow::Cow::Borrowed,
        )
    }

    /// The on-disk sidecar path for `kind` under `binding`'s segment dir,
    /// matching today's accessor filename conventions exactly.
    ///
    /// Returns `None` for bindings with no local sidecar dir (foreign Iceberg
    /// snapshots): the manifest catalog only governs owned local sidecars, so a
    /// non-local binding resolves to nothing here and is handled by the foreign
    /// index catalog instead.
    /// The recorded file of `kind` under `binding`'s segment directory.
    ///
    /// `indexes.json` is the one naming authority: a kind with no record has no
    /// artifact. A rebuild records a new generation, so this never resolves a
    /// name whose bytes a later build replaces.
    fn sidecar_path(
        binding: &DataBinding,
        kind: IndexKind,
        column: Option<&str>,
    ) -> Option<PathBuf> {
        let dir = binding.segment_dir()?;
        if kind == IndexKind::Bloom {
            return Some(match &binding.data_file {
                DataFileRef::LocalFile { data_file, .. } => data_file.clone(),
                _ => dir.join("data.parquet"),
            });
        }
        let sidecar = kind.sidecar_kind()?;
        let state = binding.indexes.get(sidecar)?;
        let filename = sidecar.file_name(column, state.generation);
        if !state.files.iter().any(|file| file == &filename) {
            return None;
        }
        Some(dir.join(filename))
    }

    /// Whether the table's config permits `kind` to resolve at all, BEFORE the
    /// sidecar-existence check.
    ///
    /// Only the star-tree is config-gated here, mirroring exactly the
    /// `star_tree_config.is_some()` check in `ParquetSegment::new`
    /// (`has_star_tree_file = star_tree_config.is_some() && …exists()`). When the
    /// table is unregistered (`empty()` fallback), the star-tree is permitted so
    /// the eager accessor path — where star-tree-cache presence is the real
    /// config gate — stays byte-identical.
    ///
    /// Inverted/bloom/range are NOT config-gated: their resolution hinges solely
    /// on sidecar existence (matching the pre-seam accessors, which checked only
    /// `Path::exists`). The FLA-119 column-membership gate lives ABOVE the seam
    /// on `SegmentIndexes::should_probe_*`, not here.
    const fn kind_permitted(cfg: &TableIndexConfig, kind: IndexKind, registered: bool) -> bool {
        match kind {
            IndexKind::StarTree => !registered || cfg.has_star_tree,
            IndexKind::Inverted | IndexKind::Bloom | IndexKind::Range => true,
        }
    }
}

impl IndexCatalog for ManifestIndexCatalog {
    fn resolve(
        &self,
        binding: &DataBinding,
        kind: IndexKind,
        column: Option<&str>,
    ) -> Result<Option<IndexArtifact>> {
        let registered = self.tables.contains_key(binding.table.as_ref());
        let cfg = self.config_for(binding);

        if !Self::kind_permitted(&cfg, kind, registered) {
            return Ok(None);
        }

        let Some(path) = Self::sidecar_path(binding, kind, column) else {
            // Non-local binding (foreign Iceberg snapshot): the manifest catalog
            // governs only owned local sidecars. Scan fallback from here.
            return Ok(None);
        };
        if !path.exists() {
            return Ok(None);
        }

        let columns = match kind {
            IndexKind::Inverted => cfg.inverted_columns.clone().unwrap_or_default(),
            IndexKind::Bloom => cfg.bloom_columns.clone().unwrap_or_default(),
            IndexKind::Range => cfg.range_columns.clone().unwrap_or_default(),
            IndexKind::StarTree => Arc::from([]),
        };

        Ok(Some(IndexArtifact {
            kind,
            columns,
            location: ArtifactLocation::LocalFile(path),
            status: IndexStatus::Ready,
            version: IndexVersion(0),
        }))
    }

    fn covered_columns(&self, binding: &DataBinding, kind: IndexKind) -> Option<Arc<[String]>> {
        let cfg = self.config_for(binding);
        match kind {
            IndexKind::Inverted => cfg.inverted_columns.clone(),
            IndexKind::Bloom => cfg.bloom_columns.clone(),
            IndexKind::Range => cfg.range_columns.clone(),
            // Star-tree coverage is answered by `can_use_star_tree` above the
            // seam, not via covered-column membership.
            IndexKind::StarTree => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use tempfile::TempDir;

    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

    fn star_tree_config() -> StarTreeConfig {
        StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 1,
        }
    }

    fn write_test_csv(dir: &std::path::Path) -> std::path::PathBuf {
        let csv_path = dir.join("cities.csv");
        std::fs::write(
            &csv_path,
            "city,country,population\n\
             NYC,US,8000000\n\
             Berlin,DE,3700000\n\
             Tokyo,JP,14000000\n",
        )
        .expect("write CSV");
        csv_path
    }

    /// Build a segment dir with a Parquet file, a star-tree index, and an
    /// inverted index. Returns (guard, segment_dir, sealed data file).
    async fn setup_segment() -> (TempDir, PathBuf, PathBuf) {
        let tmp = TempDir::new().expect("temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("csv dir");
        let csv_path = write_test_csv(&csv_dir);

        let config = star_tree_config();
        let (_schema, seg_meta) = crate::test_utils::seal_csv_segment(
            &data_dir,
            "cities",
            &csv_path,
            crate::ingestion::flush::SealIndexConfig {
                star_tree: Some(&config),
                inverted_index_columns: Some(&["city".to_owned(), "country".to_owned()]),
                ..Default::default()
            },
            Default::default(),
        )
        .await;

        let segment_dir = crate::test_utils::segment_dir(&data_dir, "cities", &seg_meta);
        let data_file = crate::test_utils::sealed_data_file(&seg_meta);
        (tmp, segment_dir, data_file)
    }

    fn local_binding(segment_dir: &Path) -> DataBinding {
        let indexes = crate::index_state::IndexRecord::read(segment_dir)
            .expect("read index record")
            .map(|record| record.indexes)
            .unwrap_or_default();
        DataBinding::local(Arc::from("cities"), segment_dir.to_path_buf()).with_indexes(indexes)
    }

    #[test]
    fn empty_catalog_resolves_a_recorded_sidecar() {
        // Unregistered table ⇒ resolution governed by the binding's record.
        let tmp = TempDir::new().expect("temp dir");
        let seg = tmp.path().join("seg");
        std::fs::create_dir_all(&seg).expect("seg dir");
        let filename = crate::index_state::SidecarKind::StarTree.file_name(None, 1);
        std::fs::write(seg.join(&filename), b"x").expect("write idx");
        let indexes = crate::index_state::SegmentIndexes {
            star_tree: Some(crate::index_state::IndexState::built_now(
                "config".to_owned(),
                None,
                1,
                vec![filename.clone()],
            )),
            ..Default::default()
        };

        let catalog = ManifestIndexCatalog::empty();
        let binding = local_binding(&seg).with_indexes(indexes);
        let artifact = catalog
            .resolve(&binding, IndexKind::StarTree, None)
            .expect("resolve ok")
            .expect("recorded sidecar resolves");
        assert_eq!(
            artifact.location,
            ArtifactLocation::LocalFile(seg.join(filename))
        );
        assert_eq!(artifact.status, IndexStatus::Ready);
        assert_eq!(artifact.version, IndexVersion(0));
    }

    #[test]
    fn resolve_returns_none_for_absent_sidecar() {
        let tmp = TempDir::new().expect("temp dir");
        let seg = tmp.path().join("seg");
        std::fs::create_dir_all(&seg).expect("seg dir");

        let catalog = ManifestIndexCatalog::empty();
        let binding = local_binding(&seg);
        assert!(
            catalog
                .resolve(&binding, IndexKind::Inverted, None)
                .expect("resolve ok")
                .is_none(),
            "absent inverted sidecar ⇒ Ok(None) ⇒ scan fallback"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn resolve_matches_accessor_paths() {
        // The "pure indirection" proof: resolve yields the SAME local paths the
        // pre-refactor SegmentIndexes accessors compute.
        let (_tmp, seg, data_file) = setup_segment().await;
        let catalog = ManifestIndexCatalog::empty();
        let binding = local_binding(&seg);

        let record = crate::index_state::IndexRecord::read(&seg)
            .expect("read index record")
            .expect("the seal records its indexes")
            .indexes;
        let st = catalog
            .resolve(&binding, IndexKind::StarTree, None)
            .expect("resolve ok")
            .expect("star-tree present");
        assert_eq!(
            st.location.as_local_file(),
            Some(
                seg.join(&record.star_tree.expect("star-tree state").files[0])
                    .as_path()
            )
        );

        let inv = catalog
            .resolve(&binding, IndexKind::Inverted, None)
            .expect("resolve ok")
            .expect("inverted present");
        assert_eq!(
            inv.location.as_local_file(),
            Some(
                seg.join(&record.inverted.expect("inverted state").files[0])
                    .as_path()
            )
        );

        // Bloom filters live in the sealed data file the binding names.
        let sealed = DataBinding::local_file(Arc::from("cities"), seg.clone(), data_file.clone());
        let bloom = catalog
            .resolve(&sealed, IndexKind::Bloom, None)
            .expect("resolve ok")
            .expect("bloom (sealed data file) present");
        assert_eq!(bloom.location.as_local_file(), Some(data_file.as_path()));

        // Range sidecar for a specific column matches range_{col}.{generation}.idx.
        assert!(
            catalog
                .resolve(&binding, IndexKind::Range, Some("population"))
                .expect("resolve ok")
                .is_none(),
            "no range index built for this segment ⇒ None"
        );
    }

    /// Build a real `Catalog` with one table named `cities` whose schema
    /// covers the test CSV, returning the temp guard + catalog. Ground-truth
    /// `TableMetadata` is pulled from this rather than fabricated.
    fn catalog_with_cities() -> (TempDir, crate::catalog::Catalog) {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        let tmp = TempDir::new().expect("temp dir");
        let mut catalog = crate::catalog::Catalog::new(tmp.path());
        let schema = Arc::new(Schema::new(vec![
            Field::new("city", DataType::Utf8, true),
            Field::new("country", DataType::Utf8, true),
            Field::new("population", DataType::Int64, true),
        ]));
        catalog
            .create_table("cities", schema)
            .expect("create table");
        (tmp, catalog)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn from_table_gates_star_tree_on_config() {
        let (_tmp, seg, _data_file) = setup_segment().await;

        // A table registered WITHOUT a star-tree config must not resolve the
        // star-tree sidecar even though the file exists on disk — mirroring the
        // `star_tree_config.is_some()` gate in `new`.
        let (_cat_tmp, cat) = catalog_with_cities();
        let table = cat.get_table("cities").expect("table present");
        let catalog = ManifestIndexCatalog::from_table("cities", table);
        let binding = local_binding(&seg);

        assert!(
            catalog
                .resolve(&binding, IndexKind::StarTree, None)
                .expect("resolve ok")
                .is_none(),
            "no star-tree config ⇒ star-tree never resolves (config gate)"
        );

        // And with a star-tree config registered, the same on-disk sidecar
        // DOES resolve — proving the gate is the config, not the file.
        let (_cat_tmp2, mut cat2) = catalog_with_cities();
        cat2.apply_config("cities", |s| s.star_tree = Some(star_tree_config()))
            .expect("set star-tree config");
        let table2 = cat2.get_table("cities").expect("table present");
        let catalog2 = ManifestIndexCatalog::from_table("cities", table2);
        assert!(
            catalog2
                .resolve(&binding, IndexKind::StarTree, None)
                .expect("resolve ok")
                .is_some(),
            "star-tree config + present sidecar ⇒ resolves"
        );
    }

    #[test]
    fn covered_columns_matches_table_metadata() {
        let (_tmp, mut cat) = catalog_with_cities();
        cat.apply_config("cities", |s| {
            s.inverted_columns = Some(vec!["country".to_owned()])
        })
        .expect("set inverted columns");
        let table = cat.get_table("cities").expect("table present");
        let catalog = ManifestIndexCatalog::from_table("cities", table);
        let binding = DataBinding::local(Arc::from("cities"), PathBuf::from("/tmp/seg"));

        assert_eq!(
            catalog
                .covered_columns(&binding, IndexKind::Inverted)
                .as_deref(),
            Some(["country".to_owned()].as_slice()),
        );
        // Bloom columns default to an empty (known) set when unconfigured.
        assert_eq!(
            catalog
                .covered_columns(&binding, IndexKind::Bloom)
                .as_deref(),
            Some([].as_slice())
        );
        // Star-tree coverage is not answered by covered_columns.
        assert!(
            catalog
                .covered_columns(&binding, IndexKind::StarTree)
                .is_none()
        );
    }

    #[test]
    fn covered_columns_unknown_for_unregistered_table() {
        let catalog = ManifestIndexCatalog::empty();
        let binding = DataBinding::local(Arc::from("absent"), PathBuf::from("/tmp/seg"));
        assert!(
            catalog
                .covered_columns(&binding, IndexKind::Inverted)
                .is_none(),
            "unregistered table ⇒ unknown covered set ⇒ pre-FLA-119 always-probe"
        );
    }

    #[test]
    fn object_binding_resolves_local_sidecar() {
        // S3 data file, local sidecars: resolve still finds the on-disk index.
        let tmp = TempDir::new().expect("temp dir");
        let seg = tmp.path().join("seg");
        std::fs::create_dir_all(&seg).expect("seg dir");
        let filename = crate::index_state::SidecarKind::Inverted.file_name(None, 1);
        std::fs::write(seg.join(&filename), b"x").expect("write idx");
        let indexes = crate::index_state::SegmentIndexes {
            inverted: Some(crate::index_state::IndexState::built_now(
                "config".to_owned(),
                None,
                1,
                vec![filename.clone()],
            )),
            ..Default::default()
        };

        let catalog = ManifestIndexCatalog::empty();
        let binding = DataBinding::object(
            Arc::from("t"),
            seg.clone(),
            Arc::from("s3://bucket/tables/t/seg/data.parquet"),
        )
        .with_indexes(indexes);
        let artifact = catalog
            .resolve(&binding, IndexKind::Inverted, None)
            .expect("resolve ok")
            .expect("object binding resolves local sidecar");
        assert_eq!(
            artifact.location,
            ArtifactLocation::LocalFile(seg.join(filename))
        );
        assert_eq!(binding.snapshot, None);
    }

    #[test]
    fn snapshot_round_trips() {
        let with = DataBinding {
            table: Arc::from("t"),
            data_file: DataFileRef::Local {
                segment_dir: PathBuf::from("/tmp/s"),
            },
            snapshot: Some(SnapshotId(42)),
            indexes: crate::index_state::SegmentIndexes::default(),
        };
        assert_eq!(with.snapshot, Some(SnapshotId(42)));
        let without = DataBinding::local(Arc::from("t"), PathBuf::from("/tmp/s"));
        assert_eq!(without.snapshot, None);
    }
}
