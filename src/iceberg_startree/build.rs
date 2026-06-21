// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Building a star-tree artifact over a foreign Iceberg snapshot's data files.
//!
//! The build path is almost entirely reuse:
//! 1. Resolve the snapshot's data files via the Iceberg table scan (which also
//!    surfaces any delete files — the `MoR` gate).
//! 2. Stream each data file into Arrow batches with the existing
//!    [`crate::object_storage::read_record_batches`] ranged reader (no download
//!    to local disk — compute/storage separation).
//! 3. Build the index with the existing [`crate::star_tree::builder::StarTreeBuilder`].
//! 4. Serialize and write the artifact to `FlareDB`'s **separate** index store
//!    via [`crate::object_storage::put_object_bytes`] — never the user's data
//!    bucket.
//! 5. Register the binding so the optimizer (SEAM 1) and source (SEAM 2) can
//!    serve it.
//!
//! ## Scope guard (2a): append-only only
//!
//! Before building, every data file's delete-file set is inspected. If ANY
//! data file carries a position/equality delete (merge-on-read), the build is
//! REFUSED — we never write an artifact for a delete-bearing snapshot, so a
//! star-tree can never serve rows that should have been deleted. This is the
//! build-time half of the three-layer `MoR` gate (DDL-time, build-time,
//! query-time).

use std::sync::Arc;

use anyhow::{Context, Result, bail};
use datafusion::arrow::record_batch::RecordBatch;
use futures::StreamExt as _;
use iceberg::{Catalog, NamespaceIdent, TableIdent};

use crate::iceberg_startree::registry::{IcebergStarTreeRegistry, IndexStore};
use crate::object_storage::ObjectStorageConfig;
use crate::star_tree::builder::StarTreeBuilder;
use crate::star_tree::config::StarTreeConfig;

/// The data files (and snapshot id) of a foreign Iceberg table's current
/// snapshot, after confirming it is append-only (delete-free).
#[derive(Debug, Clone)]
pub struct SnapshotDataFiles {
    pub snapshot_id: i64,
    pub data_files: Vec<String>,
}

/// Resolve a foreign Iceberg table's current snapshot, enumerate its data
/// files, and **reject merge-on-read** (any delete file) — the Phase-2a gate.
///
/// Used at DDL time (validate + reject `MoR` before registering) and re-used at
/// build time (re-check before writing an artifact).
///
/// # Errors
/// - The table has no current snapshot (empty table).
/// - The snapshot is merge-on-read (has delete files) — refused with a clear
///   message naming the count.
/// - The scan/manifest enumeration fails.
pub async fn resolve_append_only_snapshot(
    catalog: &Arc<dyn Catalog>,
    namespace: &str,
    table: &str,
) -> Result<SnapshotDataFiles> {
    let ident = TableIdent::new(NamespaceIdent::new(namespace.to_owned()), table.to_owned());
    let loaded = catalog
        .load_table(&ident)
        .await
        .with_context(|| format!("failed to load Iceberg table '{namespace}.{table}'"))?;

    let snapshot_id = loaded.metadata().current_snapshot_id().with_context(|| {
        format!("Iceberg table '{namespace}.{table}' has no current snapshot (empty table)")
    })?;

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
    let mut delete_files = 0usize;
    while let Some(task) = tasks.next().await {
        let task = task.with_context(|| format!("scan task error for '{namespace}.{table}'"))?;
        if !task.deletes.is_empty() {
            delete_files += task.deletes.len();
        }
        data_files.push(task.data_file_path.clone());
    }

    if delete_files > 0 {
        bail!(
            "star-tree over merge-on-read Iceberg tables is not yet supported; \
             table '{namespace}.{table}' has {delete_files} delete file(s) at snapshot \
             {snapshot_id} (append-only required in Phase 2a)"
        );
    }

    // Deduplicate (a manifest may list a data file across overlapping tasks) and
    // sort for a deterministic binding identity.
    data_files.sort_unstable();
    data_files.dedup();

    Ok(SnapshotDataFiles {
        snapshot_id,
        data_files,
    })
}

/// Derive an [`ObjectStorageConfig`] for reading a specific `s3://bucket/key`
/// data file, reusing the catalog's S3 creds/endpoint but targeting the data
/// file's own bucket.
///
/// Iceberg data files live in the user's warehouse bucket, which generally
/// differs from `FlareDB`'s own segment bucket; the existing
/// [`crate::object_storage::read_record_batches`] keys off `config.bucket`, so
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

/// Stream every data file of `snapshot` into Arrow batches.
///
/// Reuses the owned indexer's ranged-read streaming verbatim — no data file is
/// copied to local disk.
async fn stream_snapshot_batches(
    base_config: &ObjectStorageConfig,
    data_files: &[String],
) -> Result<Vec<RecordBatch>> {
    let mut all = Vec::new();
    for url in data_files {
        let cfg = read_config_for_url(base_config, url)?;
        let (_schema, batches) = crate::object_storage::read_record_batches(&cfg, url, None)
            .await
            .with_context(|| format!("failed to stream Iceberg data file '{url}' for star-tree"))?;
        all.extend(batches);
    }
    Ok(all)
}

/// The object-store key under which a snapshot's artifact is written, e.g.
/// `{prefix}/iceberg/{catalog}/{namespace}/{table}/{snapshot}/startree-v1.idx`.
#[must_use]
pub fn artifact_key(
    prefix: &str,
    catalog: &str,
    namespace: &str,
    table: &str,
    snapshot_id: i64,
) -> String {
    let prefix = prefix.trim_matches('/');
    if prefix.is_empty() {
        format!("iceberg/{catalog}/{namespace}/{table}/{snapshot_id}/startree-v1.idx")
    } else {
        format!("{prefix}/iceberg/{catalog}/{namespace}/{table}/{snapshot_id}/startree-v1.idx")
    }
}

/// The `s3://` URL for an artifact key in the index store.
#[must_use]
pub fn artifact_url(store: &IndexStore, key: &str) -> String {
    format!("s3://{}/{}", store.config.bucket, key)
}

/// Serialize a built [`crate::star_tree::builder::StarTreeIndex`] to bytes,
/// reusing the on-disk format writer through a temp file (the format only
/// exposes a path-based writer today; an in-memory variant is a later cleanup).
fn serialize_index(index: &crate::star_tree::builder::StarTreeIndex) -> Result<Vec<u8>> {
    let tmp = tempfile::Builder::new()
        .prefix("flaredb-iceberg-startree-")
        .suffix(".idx")
        .tempfile()
        .context("failed to create temp file for star-tree serialization")?;
    index
        .write_to(tmp.path())
        .context("failed to serialize star-tree index")?;
    std::fs::read(tmp.path()).context("failed to read back serialized star-tree index")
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

        // 1. Resolve + `MoR`-gate (build-time re-check).
        let snapshot = resolve_append_only_snapshot(&catalog, &self.namespace, &self.table).await?;
        if snapshot.data_files.is_empty() {
            bail!(
                "Iceberg table '{qualified}' snapshot {} has no data files",
                snapshot.snapshot_id
            );
        }

        // 2. Stream data files → batches (no local copy).
        let batches = stream_snapshot_batches(&object_store, &snapshot.data_files).await?;
        if batches.is_empty() {
            bail!("Iceberg table '{qualified}' produced no rows to index");
        }

        // 3. Build the star-tree off the async runtime (CPU-heavy).
        let config = self.config.clone();
        let index = tokio::task::spawn_blocking(move || StarTreeBuilder::build(&batches, &config))
            .await
            .context("star-tree build task panicked")?
            .with_context(|| format!("star-tree build failed for '{qualified}'"))?;

        // 4. Serialize + write to the SEPARATE index store.
        let bytes = tokio::task::spawn_blocking(move || serialize_index(&index))
            .await
            .context("star-tree serialization task panicked")??;
        let key = artifact_key(
            &store.prefix,
            &self.catalog_name,
            &self.namespace,
            &self.table,
            snapshot.snapshot_id,
        );
        crate::object_storage::put_object_bytes(&store.config, &key, bytes)
            .await
            .with_context(|| format!("failed to write star-tree artifact for '{qualified}'"))?;

        // 5. Register the binding so SEAM 1/2 serve it.
        let url = artifact_url(&store, &key);
        registry.mark_ready(&qualified, snapshot.snapshot_id, Arc::from(url.as_str()));
        registry.observe_current_snapshot(&qualified, snapshot.snapshot_id);

        Ok(snapshot.snapshot_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
            artifact_key("flaredb-idx", "lake", "demo", "events", 42),
            "flaredb-idx/iceberg/lake/demo/events/42/startree-v1.idx"
        );
        // Empty prefix still produces a clean key.
        assert_eq!(
            artifact_key("", "lake", "demo", "events", 42),
            "iceberg/lake/demo/events/42/startree-v1.idx"
        );
        // Slashes in the prefix are normalized.
        assert_eq!(
            artifact_key("/p/", "lake", "demo", "events", 42),
            "p/iceberg/lake/demo/events/42/startree-v1.idx"
        );
    }

    #[test]
    fn artifact_url_uses_index_store_bucket() {
        let store = IndexStore {
            config: Arc::new(base_config()),
            prefix: Arc::from("p"),
        };
        let key = artifact_key(&store.prefix, "lake", "demo", "events", 1);
        assert_eq!(
            artifact_url(&store, &key),
            "s3://flaredb-index/p/iceberg/lake/demo/events/1/startree-v1.idx"
        );
    }
}
