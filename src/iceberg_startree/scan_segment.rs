// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Phase 5d: serve an owned table's **committed** cold tier from Iceberg with a
//! plain scan — no star-tree required.
//!
//! [`IcebergScanSegment`] scans a committed snapshot's data files
//! (`TableScan::to_arrow`, streaming from object storage — no local copy) and
//! aggregates them through the **same** scan-aggregation path the local Parquet
//! scan uses ([`crate::query_exec::execute_scan_query_public`]). It is the cold
//! tier's fallback when no Ready owned star-tree is bound to the current
//! snapshot, so the committed set is **always** servable from Iceberg by any
//! node — the structural step that lets `catalog.json` stop being the source of
//! truth for committed data (Decision E5: indexed-local → Iceberg-scan on the
//! cold tier, a perf-for-correctness trade).
//!
//! ## Scope: append-only
//!
//! `to_arrow` applies Iceberg position/equality deletes but NOT the upsert
//! validity bitmap (which is not an Iceberg delete — it lives in the shared
//! index store, Phase 5c.2). So this segment is correct only for **append-only**
//! committed data; the caller gates it to non-upsert tables. A validity-aware
//! cold scan (apply the shared bitmap to the scanned rows) is a follow-up.

use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::{Schema as ArrowSchema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::MemTable;
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use iceberg::{Catalog, NamespaceIdent, TableIdent};

use crate::index_catalog::SnapshotId;
use crate::segment_query::{AggregationRequest, Segment};

/// A cold-tier segment that serves an owned table's committed data by scanning a
/// committed Iceberg snapshot directly (no star-tree).
pub struct IcebergScanSegment {
    catalog: Arc<dyn Catalog>,
    namespace: String,
    table: String,
    snapshot_id: SnapshotId,
    /// `catalog.namespace.table`, for logs / the registered scan-view name.
    qualified: Arc<str>,
}

// `Arc<dyn Catalog>` has no `Debug`; the segment is otherwise trivial.
impl std::fmt::Debug for IcebergScanSegment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergScanSegment")
            .field("qualified", &self.qualified)
            .field("snapshot_id", &self.snapshot_id)
            .finish_non_exhaustive()
    }
}

impl IcebergScanSegment {
    /// Build a scan segment bound to `snapshot_id` of the owned table.
    #[must_use]
    pub fn new(
        catalog: Arc<dyn Catalog>,
        namespace: String,
        table: String,
        snapshot_id: SnapshotId,
        qualified: Arc<str>,
    ) -> Self {
        Self {
            catalog,
            namespace,
            table,
            snapshot_id,
            qualified,
        }
    }

    /// Stream the committed snapshot's rows into Arrow batches (post-Iceberg-delete),
    /// plus the table's Arrow schema (for an empty-result `MemTable`).
    async fn scan_batches(&self) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let ident = TableIdent::new(
            NamespaceIdent::new(self.namespace.clone()),
            self.table.clone(),
        );
        let loaded = self
            .catalog
            .load_table(&ident)
            .await
            .with_context(|| format!("failed to load owned table '{}'", self.qualified))?;
        // Iceberg stores µs; reconstruct FlareDB's declared timestamp precision
        // (ms) from the ts_units property so the aggregation sees the same schema
        // as the local scan path. (The native `SELECT *` path auto-casts via the
        // ParquetSource schema adapter; this `to_arrow`→MemTable path has none, so
        // cast explicitly.)
        let arrow_schema: SchemaRef = {
            let s: ArrowSchema = loaded
                .metadata()
                .current_schema()
                .as_ref()
                .try_into()
                .with_context(|| {
                    format!("failed to derive Arrow schema for '{}'", self.qualified)
                })?;
            let declared = match loaded
                .metadata()
                .properties()
                .get(crate::iceberg_sink::PROP_TS_UNITS)
            {
                Some(units) => crate::iceberg_schema::denormalize_arrow_schema(&s, units),
                None => s,
            };
            Arc::new(declared)
        };
        let scan = loaded
            .scan()
            .snapshot_id(self.snapshot_id.0)
            .build()
            .with_context(|| format!("failed to build scan for '{}'", self.qualified))?;
        let mut stream = scan
            .to_arrow()
            .await
            .with_context(|| format!("failed to open Arrow stream for '{}'", self.qualified))?;
        let mut batches = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch =
                batch.with_context(|| format!("error reading batch for '{}'", self.qualified))?;
            // µs→ms cast to the declared schema (no-op for non-timestamp columns).
            let batch = crate::iceberg_schema::cast_batch_to_schema(&batch, &arrow_schema)
                .with_context(|| format!("cast cold batch for '{}'", self.qualified))?;
            batches.push(batch);
        }
        Ok((arrow_schema, batches))
    }
}

#[async_trait::async_trait]
impl Segment for IcebergScanSegment {
    fn query(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        // Sync entry (the rayon/fallback path): bridge to the async scan. Runs on
        // the multi-threaded runtime worker, where block_in_place is valid.
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(self.query_async(request))
        })
    }

    async fn query_async(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        let (schema, batches) = self.scan_batches().await?;
        // Aggregate through the SAME path the local Parquet scan uses: register
        // the scanned rows as an in-memory view, then run the request's
        // predicates/aggregates over it. The batches' own schema is authoritative
        // (matches the request's column names); fall back to the table schema for
        // an empty snapshot so the empty view still has the right columns.
        let view_schema = batches.first().map_or(schema, RecordBatch::schema);
        let mem = MemTable::try_new(view_schema, vec![batches])
            .with_context(|| format!("failed to build scan view for '{}'", self.qualified))?;
        let ctx = SessionContext::new();
        let view = "iceberg_cold_scan";
        ctx.register_table(view, Arc::new(mem))
            .with_context(|| format!("failed to register scan view for '{}'", self.qualified))?;
        crate::query_exec::execute_scan_query_public(&ctx, view, request)
            .await
            .with_context(|| format!("failed to aggregate cold scan for '{}'", self.qualified))
    }

    /// A plain scan never answers from an index — it always reads data.
    fn can_use_index(&self, _request: &AggregationRequest) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field};
    use iceberg::CatalogBuilder;
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};

    use super::*;
    use crate::iceberg_sink::{IcebergSink, OffsetWatermark};
    use crate::segment_query::{AggFunction, AggregateExpr};

    /// Contract: a committed append-only segment with NO star-tree is served by
    /// scanning the Iceberg snapshot directly and aggregating it — proving the
    /// cold tier no longer depends on a local star-tree (Phase 5d). Container-free
    /// (`MemoryCatalog` + a tempdir warehouse: `commit_segment` writes a real data
    /// file, `to_arrow` reads it back).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scans_committed_append_only_data_from_iceberg() {
        let tmp = tempfile::tempdir().expect("tmp");
        let warehouse = tmp.path().to_str().expect("utf8").to_owned();
        let memcat: Arc<dyn Catalog> = Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "owned",
                    HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_owned(), warehouse)]),
                )
                .await
                .expect("memory catalog"),
        );
        let sink = IcebergSink::with_catalog(Arc::clone(&memcat), "flaredb");

        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("country", DataType::Utf8, true),
            Field::new("v", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["US", "DE", "US"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![10, 20, 30])) as ArrayRef,
            ],
        )
        .expect("batch");
        sink.commit_segment(crate::iceberg_sink::SegmentCommit {
            table: "events",
            arrow_schema: &schema,
            batches: std::slice::from_ref(&batch),
            segment_id: "events__p0__o0",
            watermark: &OffsetWatermark::new("events", vec![(0, 0)]),
            schema_id: 0,
            write_config: crate::iceberg_sink::SegmentWriteConfig::default(),
        })
        .await
        .expect("commit")
        .expect("snapshot");

        let snapshot_id = sink
            .current_snapshot_id("events")
            .await
            .expect("current snapshot");
        let seg = IcebergScanSegment::new(
            Arc::clone(&memcat),
            "flaredb".to_owned(),
            "events".to_owned(),
            SnapshotId(snapshot_id),
            Arc::from("flaredb-owned.flaredb.events"),
        );

        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "v".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        let result = seg
            .query_async(&request)
            .await
            .expect("cold scan + aggregate");

        // Column 0 = group key (country), column 1 = SUM(v).
        let countries = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country col");
        let sums = result
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("sum col");
        let mut by: HashMap<String, i64> = HashMap::new();
        for i in 0..result.num_rows() {
            by.insert(countries.value(i).to_owned(), sums.value(i));
        }
        assert_eq!(by.get("US"), Some(&40), "US = 10 + 30, served from Iceberg");
        assert_eq!(by.get("DE"), Some(&20), "DE = 20, served from Iceberg");
        assert_eq!(by.len(), 2, "exactly the two committed groups");
    }
}
