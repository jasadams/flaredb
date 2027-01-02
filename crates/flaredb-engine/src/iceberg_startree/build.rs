// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Building a star-tree artifact over a foreign Iceberg snapshot's data files.
//!
//! The build path is almost entirely reuse:
//! 1. Resolve the snapshot's data files via the Iceberg table scan (which also
//!    surfaces any delete files — the `MoR` gate).
//! 2. Stream the columns the star-tree reads from each data file, with ranged
//!    reads (no download to local disk — compute/storage separation).
//! 3. Build the index a part at a time and merge the parts
//!    ([`crate::star_tree::merge::StarTreeParts`]).
//! 4. Serialize and write the artifact to `FlareDB`'s **separate** index store
//!    via [`crate::object_storage::put_object_bytes`] — never the user's data
//!    bucket.
//! 5. Register the binding so the optimizer (SEAM 1) and source (SEAM 2) can
//!    serve it.
//!
//! ## Merge-on-read (2b): build from POST-DELETE rows, fail closed otherwise
//!
//! A snapshot may carry delete files. [`classify_delete`] is the **fail-closed**
//! gate: a star-tree is supported over position deletes in Parquet and equality
//! deletes on scalar columns. It is not supported over a table with Puffin
//! deletion vectors (queries on the table itself still apply them) or with
//! equality deletes on list/map columns (iceberg-rust raises an error). For a
//! supported snapshot the build reads POST-DELETE rows via
//! [`iceberg::scan::TableScan::to_arrow`] so the star-tree never aggregates a
//! deleted row; otherwise the build is REFUSED (no artifact is written). This is
//! the build-time layer of the three-layer gate (DDL-time, build-time,
//! query-time).
//! Append-only snapshots take the unchanged raw-streaming path.

use crate::index_memory::BuildMemory;
use crate::index_parts::{Batches, Columns, PartLimits, converted, for_each_part, open_object};
use crate::index_staging::{INDEX_BUILD_DIR, IndexStaging};
use datafusion::execution::memory_pool::MemoryPool;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use futures::StreamExt as _;
use iceberg::arrow::ArrowReaderOptions;
use iceberg::scan::FileScanTaskDeleteFile;
use iceberg::spec::DataContentType;
use iceberg::{Catalog, NamespaceIdent, TableIdent};

use crate::iceberg_startree::registry::{IcebergStarTreeRegistry, IndexStore};
use crate::object_storage::ObjectStorageConfig;
use crate::star_tree::config::StarTreeConfig;
use crate::star_tree::merge::StarTreeParts;

/// A foreign Iceberg table's current snapshot, resolved for star-tree building:
/// its id, its live data-file URLs, and whether it is merge-on-read.
#[derive(Debug, Clone)]
pub struct SnapshotPlan {
    pub snapshot_id: i64,
    pub data_files: Vec<String>,
    /// `true` when the snapshot carries at least one delete file that
    /// iceberg-rust applies (position-Parquet / scalar-equality). The build must
    /// then read POST-DELETE rows via `to_arrow()` rather than the raw data
    /// files. `false` for an append-only (delete-free) snapshot.
    pub is_merge_on_read: bool,
}

/// One delete file as the star-tree gate sees it — the Phase-2b safety
/// classification.
///
/// A deleted row left in the index would give a silently wrong aggregate. The
/// gate therefore **fails closed**: a star-tree is built only over the delete
/// kinds it supports; every other kind refuses the build.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeleteKind {
    /// Position delete stored in a Parquet file — applied as a `RowSelection`.
    PositionParquet,
    /// Equality delete keyed entirely on scalar (primitive) columns — applied as
    /// a row-filter predicate.
    EqualityScalar,
    /// A Puffin deletion vector (Iceberg V3). A star-tree over a table with one
    /// is not supported, though queries on the table itself apply it. Refused.
    DeletionVector,
    /// Equality delete keyed on a list/map column (or with no verifiable
    /// equality ids) — iceberg-rust raises `FeatureUnsupported`. Refused so the
    /// failure is a clean DDL message, not a mid-build error.
    EqualityUnsupported,
    /// A delete-file kind we do not recognize (including a `Data`-typed entry in
    /// a task's deletes list). Fail closed.
    Unknown,
}

impl DeleteKind {
    /// Whether a star-tree can be built over a snapshot with this delete.
    pub(crate) const fn is_applied(self) -> bool {
        matches!(self, Self::PositionParquet | Self::EqualityScalar)
    }

    /// A short reason a refused kind is unsupported (for the gate's error).
    /// `None` for supported kinds.
    pub(crate) const fn refusal_reason(self) -> Option<&'static str> {
        match self {
            Self::PositionParquet | Self::EqualityScalar => None,
            Self::DeletionVector => {
                Some("a star-tree over a table with Puffin deletion vectors is not supported")
            }
            Self::EqualityUnsupported => {
                Some("equality deletes on non-scalar/unverifiable columns are unsupported")
            }
            Self::Unknown => Some("unrecognized delete-file kind"),
        }
    }
}

/// Classify a single delete file. `is_scalar_column(field_id)` reports whether
/// an equality-id column is a primitive (non-list/map) type in the table schema.
///
/// Pure and fail-closed: any shape not known to be supported maps to a refused
/// kind.
pub(crate) fn classify_delete(
    delete: &FileScanTaskDeleteFile,
    is_scalar_column: impl Fn(i32) -> bool,
) -> DeleteKind {
    match delete.file_type() {
        // A Puffin deletion vector surfaces as a position-delete entry whose path
        // is a `.puffin` blob. Only a Parquet position-delete file is supported.
        DataContentType::PositionDeletes => {
            if delete.file_path().ends_with(".parquet") {
                DeleteKind::PositionParquet
            } else {
                DeleteKind::DeletionVector
            }
        }
        DataContentType::EqualityDeletes => match delete.equality_ids() {
            Some(ids) if !ids.is_empty() && ids.iter().all(|id| is_scalar_column(*id)) => {
                DeleteKind::EqualityScalar
            }
            _ => DeleteKind::EqualityUnsupported,
        },
        // A `Data` content file must never appear in a task's deletes list.
        DataContentType::Data => DeleteKind::Unknown,
    }
}

/// Resolve a foreign Iceberg table's current snapshot for star-tree building.
///
/// Enumerates the snapshot's data files and **gates its delete files** through
/// [`classify_delete`] — the Phase-2b fail-closed gate. Refuses any snapshot
/// carrying a delete kind a star-tree does not support (deletion vectors,
/// list/map equality deletes); accepts append-only and supported merge-on-read
/// (`MoR`) snapshots.
///
/// Used at DDL time (validate + gate before registering) and re-used at build
/// time (re-check before writing an artifact).
///
/// # Errors
/// - The table has no current snapshot (empty table).
/// - The snapshot carries an unsupported delete kind — refused with a clear
///   message naming the offending files.
/// - The scan/manifest enumeration fails.
pub async fn resolve_supported_snapshot(
    catalog: &Arc<dyn Catalog>,
    namespace: &str,
    table: &str,
) -> Result<SnapshotPlan> {
    let ident = TableIdent::new(NamespaceIdent::new(namespace.to_owned()), table.to_owned());
    let loaded = catalog
        .load_table(&ident)
        .await
        .with_context(|| format!("failed to load Iceberg table '{namespace}.{table}'"))?;

    let snapshot_id = loaded.metadata().current_snapshot_id().with_context(|| {
        format!("Iceberg table '{namespace}.{table}' has no current snapshot (empty table)")
    })?;

    // Equality-delete columns are gated on being scalar; resolve their types from
    // the snapshot's schema.
    let schema = loaded.metadata().current_schema().clone();
    let is_scalar = |field_id: i32| {
        schema
            .field_by_id(field_id)
            .is_some_and(|f| f.field_type.is_primitive())
    };

    let scan = loaded
        .scan()
        .snapshot_id(snapshot_id)
        .build()
        .with_context(|| format!("failed to build scan for '{namespace}.{table}'"))?;
    let mut tasks = scan
        .plan_files()
        .await
        .with_context(|| format!("failed to plan files for '{namespace}.{table}'"))?;

    let mut data_files = Vec::new();
    let mut has_applied_delete = false;
    let mut refusals: Vec<String> = Vec::new();
    while let Some(task) = tasks.next().await {
        let task = task.with_context(|| format!("scan task error for '{namespace}.{table}'"))?;
        for delete in task.deletes() {
            let kind = classify_delete(delete, is_scalar);
            if kind.is_applied() {
                has_applied_delete = true;
            } else if let Some(reason) = kind.refusal_reason() {
                refusals.push(format!("{} ({reason})", delete.file_path()));
            }
        }
        data_files.push(task.data_file_path().to_owned());
    }

    if !refusals.is_empty() {
        bail!(
            "star-tree over Iceberg table '{namespace}.{table}' (snapshot {snapshot_id}) is not \
             supported: {} delete file(s) of an unsupported merge-on-read kind: {}",
            refusals.len(),
            refusals.join("; ")
        );
    }

    // Deduplicate (a manifest may list a data file across overlapping tasks) and
    // sort for a deterministic binding identity.
    data_files.sort_unstable();
    data_files.dedup();

    Ok(SnapshotPlan {
        snapshot_id,
        data_files,
        is_merge_on_read: has_applied_delete,
    })
}

/// Stream a snapshot's POST-DELETE rows of `columns` via iceberg-rust's
/// delete-applying reader ([`iceberg::scan::TableScan::to_arrow`]). Used for
/// merge-on-read snapshots, where reading the raw data files would include rows
/// the snapshot's delete files remove. Streams from object storage through
/// iceberg-rust's `FileIO` — no local copy, consistent with the split
/// index/data model.
fn postdelete_batches<'a>(
    catalog: &Arc<dyn Catalog>,
    namespace: &str,
    table: &str,
    snapshot_id: i64,
    columns: &'a Columns,
    names: &[String],
    runtime: tokio::runtime::Handle,
) -> Result<Batches<'a>> {
    let ident = TableIdent::new(NamespaceIdent::new(namespace.to_owned()), table.to_owned());
    let mut stream = runtime.block_on(async {
        let loaded = catalog
            .load_table(&ident)
            .await
            .with_context(|| format!("failed to load Iceberg table '{namespace}.{table}'"))?;
        let scan = loaded
            .scan()
            .snapshot_id(snapshot_id)
            .select(names.iter().map(String::as_str))
            .build()
            .with_context(|| {
                format!("failed to build post-delete scan for '{namespace}.{table}'")
            })?;
        scan.to_arrow(ArrowReaderOptions::default())
            .await
            .with_context(|| {
                format!("failed to open post-delete Arrow stream for '{namespace}.{table}'")
            })
    })?;
    let shown = format!("{namespace}.{table}");
    let batches = std::iter::from_fn(move || {
        runtime.block_on(stream.next()).map(|batch| {
            batch.with_context(|| format!("error reading post-delete batch for '{shown}'"))
        })
    });
    Ok(converted(batches, columns))
}

/// Derive an [`ObjectStorageConfig`] for reading a specific `s3://bucket/key`
/// data file, reusing the catalog's S3 creds/endpoint but targeting the data
/// file's own bucket.
///
/// Iceberg data files live in the user's warehouse bucket, which generally
/// differs from `FlareDB`'s own segment bucket; the existing
/// [`crate::object_storage::record_batch_stream`] keys off `config.bucket`, so
/// we point a per-file config at the data file's bucket while keeping the single
/// shared credential source (the auth bridge from Phase 0).
fn read_config_for_url(base: &ObjectStorageConfig, url: &str) -> Result<ObjectStorageConfig> {
    let rest = url
        .strip_prefix("s3://")
        .with_context(|| format!("Iceberg data file is not an s3:// URL: {url}"))?;
    let (bucket, _key) = rest
        .split_once('/')
        .with_context(|| format!("Iceberg data file URL has no key: {url}"))?;
    Ok(ObjectStorageConfig {
        bucket: bucket.to_owned(),
        ..base.clone()
    })
}

/// Stream `columns` of every data file of a snapshot, one file after another.
///
/// No data file is copied to local disk.
fn snapshot_batches<'a>(
    base_config: &'a ObjectStorageConfig,
    data_files: &'a [String],
    columns: &'a Columns,
    runtime: tokio::runtime::Handle,
) -> Batches<'a> {
    Box::new(data_files.iter().flat_map(move |url| {
        read_config_for_url(base_config, url)
            .and_then(|config| open_object(&config, url, columns, runtime.clone()))
            .with_context(|| format!("failed to stream Iceberg data file '{url}' for star-tree"))
            .unwrap_or_else(|error| Box::new(std::iter::once(Err(error))))
    }))
}

/// The object-store key under which one build's artifact is written.
///
/// `config_hash` fingerprints the config the bytes were built under and
/// `build_id` makes every build unique, so a rebuild never overwrites another
/// build's object and no reader can reuse stale bytes at the same URL.
#[must_use]
pub fn artifact_key(
    prefix: &str,
    catalog: &str,
    namespace: &str,
    table: &str,
    snapshot_id: i64,
    config_hash: &str,
    build_id: &str,
) -> String {
    let prefix = prefix.trim_matches('/');
    let tail = format!("{snapshot_id}/{config_hash}/{build_id}/startree-v1.idx");
    if prefix.is_empty() {
        format!("iceberg/{catalog}/{namespace}/{table}/{tail}")
    } else {
        format!("{prefix}/iceberg/{catalog}/{namespace}/{table}/{tail}")
    }
}

/// The `s3://` URL for an artifact key in the index store.
#[must_use]
pub fn artifact_url(store: &IndexStore, key: &str) -> String {
    format!("s3://{}/{}", store.config.bucket, key)
}

/// What a build of a foreign table's index uses of this server.
#[derive(Debug, Clone)]
pub struct BuildResources {
    /// The data directory, for the build's temporary files.
    pub data_dir: PathBuf,
    /// The shared pool the build is counted in and can be refused by.
    pub memory_pool: Arc<dyn MemoryPool>,
}

/// A self-contained build job for a foreign Iceberg star-tree.
///
/// Spawned (async, queryable-before-indexed) by the DDL handler. On success it
/// flips the registry entry for `(qualified, snapshot)` to `Ready`.
#[derive(Debug, Clone)]
pub struct IcebergStarTreeBuildJob {
    pub catalog_name: String,
    pub namespace: String,
    pub table: String,
    pub config: StarTreeConfig,
    pub resources: BuildResources,
}

impl IcebergStarTreeBuildJob {
    /// The fully-qualified `catalog.namespace.table` key.
    #[must_use]
    pub fn qualified(&self) -> String {
        format!("{}.{}.{}", self.catalog_name, self.namespace, self.table)
    }

    /// Run the build end-to-end: resolve+gate snapshot, stream, build, write,
    /// register. Returns the snapshot id that was indexed.
    ///
    /// # Errors
    /// Propagates `MoR` refusal, missing index store / catalog / object-store
    /// config, and any streaming/build/write failure. On error nothing is marked
    /// `Ready`, so the table keeps scanning (correct, unaccelerated).
    pub async fn run(&self, registry: &Arc<IcebergStarTreeRegistry>) -> Result<i64> {
        let qualified = self.qualified();

        let store = registry.index_store()?.with_context(|| {
            format!(
                "cannot build star-tree for '{qualified}': no FlareDB index store configured \
                 (set one before CREATE STARTREE INDEX so artifacts are never written to the \
                 user's data bucket)"
            )
        })?;

        let (catalog, object_store) = registry
            .catalog(&self.catalog_name)?
            .with_context(|| format!("Iceberg catalog '{}' is not attached", self.catalog_name))?;
        let object_store = object_store.with_context(|| {
            format!(
                "cannot read Iceberg data files for '{qualified}': no object-store config for \
                 catalog '{}'",
                self.catalog_name
            )
        })?;

        // 1. Resolve + delete-gate (build-time re-check). Refuses any snapshot
        //    with a delete kind a star-tree does not support (fail closed).
        let snapshot = resolve_supported_snapshot(&catalog, &self.namespace, &self.table).await?;
        if snapshot.data_files.is_empty() {
            bail!(
                "Iceberg table '{qualified}' snapshot {} has no data files",
                snapshot.snapshot_id
            );
        }

        // 2 and 3. Read the columns the tree needs and build it.
        let snapshot_id = snapshot.snapshot_id;
        let (staging, artifact, schema) =
            self.build_artifact(catalog, object_store, snapshot).await?;

        // 4. Upload to the SEPARATE index store.
        let config_hash = self.config.config_hash(&schema)?;
        let build_id = uuid::Uuid::new_v4().to_string();
        let key = artifact_key(
            &store.prefix,
            &self.catalog_name,
            &self.namespace,
            &self.table,
            snapshot_id,
            &config_hash,
            &build_id,
        );
        crate::object_storage::put_object_file(&store.config, &key, &artifact)
            .await
            .with_context(|| format!("failed to write star-tree artifact for '{qualified}'"))?;
        drop(staging);

        // 5. Publish only if the config this build started under is still the
        //    registered one. A later CREATE/change invalidates this build; its
        //    object is unique and now unreferenced, so delete it.
        let url = artifact_url(&store, &key);
        if !registry.mark_ready(
            &qualified,
            snapshot_id,
            &self.config,
            Arc::from(url.as_str()),
        ) {
            crate::object_storage::delete_object(&store.config, &key)
                .await
                .with_context(|| {
                    format!("failed to delete superseded star-tree artifact for '{qualified}'")
                })?;
            tracing::info!(
                table = %qualified,
                snapshot = snapshot_id,
                build_id = %build_id,
                "discarded star-tree build: its config was replaced while building"
            );
        }

        Ok(snapshot_id)
    }

    /// Read the columns the tree needs from `snapshot` and build it, a part at a
    /// time, into a file under the data directory (off the async runtime:
    /// CPU-heavy). Merge-on-read snapshots stream POST-DELETE rows through
    /// iceberg-rust's delete-applying reader so a deleted row never reaches the
    /// index; append-only snapshots read the data files. Returns the directory
    /// that holds the file, the file and the schema of the rows.
    async fn build_artifact(
        &self,
        catalog: Arc<dyn Catalog>,
        object_store: Arc<ObjectStorageConfig>,
        snapshot: SnapshotPlan,
    ) -> Result<(IndexStaging, PathBuf, SchemaRef)> {
        let qualified = self.qualified();
        let config = self.config.clone();
        let staging = IndexStaging::new_in(&self.resources.data_dir.join(INDEX_BUILD_DIR))?;
        let memory = BuildMemory::limited(&self.resources.memory_pool);
        let limits = PartLimits::node_default()?;
        let namespace = self.namespace.clone();
        let table = self.table.clone();
        let runtime = tokio::runtime::Handle::current();
        let shown = qualified.clone();
        tokio::task::spawn_blocking(move || {
            let names: Vec<String> = Columns::star_tree_names(&config).collect();
            let columns = Columns::new(names.clone(), None, None);
            let batches = if snapshot.is_merge_on_read {
                postdelete_batches(
                    &catalog,
                    &namespace,
                    &table,
                    snapshot.snapshot_id,
                    &columns,
                    &names,
                    runtime,
                )?
            } else {
                snapshot_batches(&object_store, &snapshot.data_files, &columns, runtime)
            };
            let artifact = staging.path().join("star-tree.idx");
            let mut parts = StarTreeParts::new(&config, staging.path(), &memory)?;
            let mut schema = None;
            for_each_part(batches, limits, &memory, |part| {
                if schema.is_none() {
                    schema = part.first().map(RecordBatch::schema);
                }
                parts.add(part)
            })?;
            let schema = schema
                .with_context(|| format!("Iceberg table '{shown}' produced no rows to index"))?;
            parts.finish(&artifact)?;
            Ok::<_, anyhow::Error>((staging, artifact, schema))
        })
        .await
        .context("star-tree build task panicked")?
        .with_context(|| format!("star-tree build failed for '{qualified}'"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Build a synthetic delete file for the classifier tests.
    fn delete_file(
        path: &str,
        file_type: DataContentType,
        equality_ids: Option<Vec<i32>>,
    ) -> FileScanTaskDeleteFile {
        FileScanTaskDeleteFile::builder()
            .with_file_path(path.to_owned())
            .with_file_size_in_bytes(0)
            .with_file_type(file_type)
            .with_file_format(if path.ends_with(".puffin") {
                iceberg::spec::DataFileFormat::Puffin
            } else {
                iceberg::spec::DataFileFormat::Parquet
            })
            .with_partition_spec_id(0)
            .with_equality_ids(equality_ids)
            // Iceberg refuses a deletion vector that does not say which rows of
            // which data file it holds.
            .with_referenced_data_file(path.ends_with(".puffin").then(|| "s3://w/d/data.parquet".to_owned()))
            .with_content_offset(path.ends_with(".puffin").then_some(4))
            .with_content_size_in_bytes(path.ends_with(".puffin").then_some(1))
            .with_record_count(path.ends_with(".puffin").then_some(1))
            .build()
            .expect("delete file task")
    }

    #[test]
    fn position_parquet_delete_is_applied() {
        let d = delete_file(
            "s3://w/d/pos-deletes.parquet",
            DataContentType::PositionDeletes,
            None,
        );
        let kind = classify_delete(&d, |_| true);
        assert_eq!(kind, DeleteKind::PositionParquet);
        assert!(kind.is_applied());
        assert!(kind.refusal_reason().is_none());
    }

    #[test]
    fn position_puffin_delete_is_refused_as_deletion_vector() {
        // A Puffin deletion vector surfaces as a position delete with a non-Parquet
        // path; a star-tree does not support it, so it must be refused.
        let d = delete_file("s3://w/d/dv.puffin", DataContentType::PositionDeletes, None);
        let kind = classify_delete(&d, |_| true);
        assert_eq!(kind, DeleteKind::DeletionVector);
        assert!(!kind.is_applied());
        assert!(kind.refusal_reason().unwrap().contains("deletion vector"));
    }

    #[test]
    fn equality_delete_on_scalar_columns_is_applied() {
        let d = delete_file(
            "s3://w/d/eq.parquet",
            DataContentType::EqualityDeletes,
            Some(vec![1, 2]),
        );
        let kind = classify_delete(&d, |_| true);
        assert_eq!(kind, DeleteKind::EqualityScalar);
        assert!(kind.is_applied());
    }

    #[test]
    fn equality_delete_on_nonscalar_column_is_refused() {
        // Field 9 is a list/map column (not scalar) → iceberg-rust would error.
        let d = delete_file(
            "s3://w/d/eq.parquet",
            DataContentType::EqualityDeletes,
            Some(vec![1, 9]),
        );
        let kind = classify_delete(&d, |id| id != 9);
        assert_eq!(kind, DeleteKind::EqualityUnsupported);
        assert!(!kind.is_applied());
    }

    #[test]
    fn equality_delete_without_verifiable_ids_is_refused() {
        let none = delete_file(
            "s3://w/d/eq.parquet",
            DataContentType::EqualityDeletes,
            None,
        );
        assert_eq!(
            classify_delete(&none, |_| true),
            DeleteKind::EqualityUnsupported
        );
        let empty = delete_file(
            "s3://w/d/eq.parquet",
            DataContentType::EqualityDeletes,
            Some(vec![]),
        );
        assert_eq!(
            classify_delete(&empty, |_| true),
            DeleteKind::EqualityUnsupported
        );
    }

    #[test]
    fn data_typed_entry_in_deletes_is_unknown() {
        // A `Data` content file must never appear in a deletes list — fail closed.
        let d = delete_file("s3://w/d/x.parquet", DataContentType::Data, None);
        let kind = classify_delete(&d, |_| true);
        assert_eq!(kind, DeleteKind::Unknown);
        assert!(!kind.is_applied());
    }

    fn base_config() -> ObjectStorageConfig {
        ObjectStorageConfig {
            endpoint: "http://minio:9000".to_owned(),
            bucket: "flaredb-index".to_owned(),
            access_key_id: "key".to_owned(),
            secret_access_key: "secret".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: true,
        }
    }

    #[test]
    fn read_config_targets_data_file_bucket() {
        let cfg = read_config_for_url(
            &base_config(),
            "s3://warehouse/wh/demo/events/data/f.parquet",
        )
        .expect("derive config");
        // Bucket comes from the data file URL, creds/endpoint from the base.
        assert_eq!(cfg.bucket, "warehouse");
        assert_eq!(cfg.endpoint, "http://minio:9000");
        assert_eq!(cfg.access_key_id, "key");
    }

    #[test]
    fn read_config_rejects_non_s3_url() {
        assert!(read_config_for_url(&base_config(), "file:///tmp/x.parquet").is_err());
        assert!(read_config_for_url(&base_config(), "s3://no-key").is_err());
    }

    #[test]
    fn artifact_key_layout() {
        assert_eq!(
            artifact_key("flaredb-idx", "lake", "demo", "events", 42, "cfg", "b1"),
            "flaredb-idx/iceberg/lake/demo/events/42/cfg/b1/startree-v1.idx"
        );
        // Empty prefix still produces a clean key.
        assert_eq!(
            artifact_key("", "lake", "demo", "events", 42, "cfg", "b1"),
            "iceberg/lake/demo/events/42/cfg/b1/startree-v1.idx"
        );
        // Slashes in the prefix are normalized; every build is a new key.
        assert_eq!(
            artifact_key("/p/", "lake", "demo", "events", 42, "cfg", "b2"),
            "p/iceberg/lake/demo/events/42/cfg/b2/startree-v1.idx"
        );
    }

    #[test]
    fn artifact_url_uses_index_store_bucket() {
        let store = IndexStore {
            config: Arc::new(base_config()),
            prefix: Arc::from("p"),
        };
        let key = artifact_key(&store.prefix, "lake", "demo", "events", 1, "cfg", "b1");
        assert_eq!(
            artifact_url(&store, &key),
            "s3://flaredb-index/p/iceberg/lake/demo/events/1/cfg/b1/startree-v1.idx"
        );
    }
}
