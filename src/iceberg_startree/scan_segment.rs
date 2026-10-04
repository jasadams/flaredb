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
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{DataFusionError, Result as DataFusionResult};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, PlanProperties};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, SendableRecordBatchStream,
};
use futures::{StreamExt, TryStreamExt};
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

    /// Resolve storage metadata once; the returned provider remains bound to this
    /// immutable snapshot even if the catalog advances before execution.
    pub async fn scan_provider(&self) -> Result<IcebergScanProvider> {
        let ident = TableIdent::new(
            NamespaceIdent::new(self.namespace.clone()),
            self.table.clone(),
        );
        let loaded = self
            .catalog
            .load_table(&ident)
            .await
            .with_context(|| format!("failed to load owned table '{}'", self.qualified))?;
        IcebergScanProvider::new(loaded, self.snapshot_id)
    }
    /// Execute worker-local operators with the invoking query's runtime and
    /// memory budget. Snapshot/FileIO ownership stays in the storage adapter.
    async fn query_with_execution(
        &self,
        request: &AggregationRequest,
        execution: Option<&crate::query_exec::ScanExecutionContext>,
    ) -> Result<RecordBatch> {
        let provider = self.scan_provider().await?;
        let ctx = crate::query_exec::local_scan_context(execution, None)?;
        let view = "iceberg_cold_scan";
        ctx.register_table(view, Arc::new(provider))
            .with_context(|| format!("failed to register scan view for '{}'", self.qualified))?;
        crate::query_exec::execute_scan_query_public(&ctx, view, request)
            .await
            .with_context(|| format!("failed to aggregate cold scan for '{}'", self.qualified))
    }
}

#[async_trait::async_trait]
impl Segment for IcebergScanSegment {
    async fn prepare_scan_provider(
        self: Arc<Self>,
        _request: &AggregationRequest,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        Ok(Some(Arc::new(Self::scan_provider(&self).await?)))
    }

    fn query(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        // Sync entry (the rayon/fallback path): bridge to the async scan. Runs on
        // the multi-threaded runtime worker, where block_in_place is valid.
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(self.query_async(request))
        })
    }

    async fn query_async(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        self.query_with_execution(request, None).await
    }

    async fn query_async_with_execution(
        &self,
        request: &AggregationRequest,
        execution: &crate::query_exec::ScanExecutionContext,
    ) -> Result<RecordBatch> {
        self.query_with_execution(request, Some(execution)).await
    }

    /// A plain scan never answers from an index — it always reads data.
    fn can_use_index(&self, _request: &AggregationRequest) -> bool {
        false
    }
}

/// Snapshot-bound Iceberg storage adapter.
///
/// Iceberg owns manifest planning, `FileIO` and position/equality delete
/// application; `DataFusion` owns predicates,
/// limits, ordering and aggregation above the emitted Arrow stream.
#[derive(Debug)]
pub struct IcebergScanProvider {
    table: Arc<iceberg::table::Table>,
    snapshot_id: SnapshotId,
    schema: SchemaRef,
}

impl IcebergScanProvider {
    /// Retain the loaded metadata rather than resolving the current snapshot
    /// again when a worker begins consuming batches.
    pub fn new(table: iceberg::table::Table, snapshot_id: SnapshotId) -> Result<Self> {
        let snapshot = table
            .metadata()
            .snapshot_by_id(snapshot_id.0)
            .context("Iceberg scan snapshot is absent from loaded metadata")?;
        let iceberg_schema = snapshot.schema(table.metadata())?;
        let schema: ArrowSchema = iceberg_schema.as_ref().try_into()?;
        let declared = match table
            .metadata()
            .properties()
            .get(crate::iceberg_sink::PROP_TS_UNITS)
        {
            Some(units) => crate::iceberg_schema::denormalize_arrow_schema(&schema, units),
            None => schema,
        };
        Ok(Self {
            table: Arc::new(table),
            snapshot_id,
            schema: Arc::new(declared),
        })
    }
}

#[async_trait::async_trait]
impl TableProvider for IcebergScanProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let projection = projection
            .cloned()
            .unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let schema = Arc::new(self.schema.project(&projection)?);
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let context = state.task_ctx();
        let hooks = storage_hooks(&context);
        let columns = schema.fields().iter().map(|field| field.name().clone());
        let prepared = self
            .table
            .scan()
            .snapshot_id(self.snapshot_id.0)
            .with_batch_size(Some(state.config().batch_size()))
            .select(columns)
            .build()
            .map_err(|error| DataFusionError::External(Box::new(error)))?
            .prepare_with_hooks(hooks)
            .await
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        Ok(Arc::new(IcebergScanExec {
            prepared: Arc::new(prepared),
            snapshot_id: self.snapshot_id,
            source_schema: Arc::clone(&schema),
            properties,
        }))
    }
}

/// Worker-local stream leaf; no query-wide batch collection or `MemTable`.
#[derive(Debug)]
pub struct IcebergScanExec {
    prepared: Arc<iceberg::scan::PreparedTableScan>,
    snapshot_id: SnapshotId,
    source_schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl DisplayAs for IcebergScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "IcebergScanExec: snapshot={}", self.snapshot_id.0)
    }
}

impl ExecutionPlan for IcebergScanExec {
    fn name(&self) -> &'static str {
        "IcebergScanExec"
    }
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        )
            -> DataFusionResult<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> DataFusionResult<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Plan("Iceberg scan is a leaf".into()));
        }
        Ok(self)
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Execution(
                "Iceberg scan has one partition".into(),
            ));
        }
        let hooks = storage_hooks(&context);
        let prepared = Arc::clone(&self.prepared);
        let source_schema = Arc::clone(&self.source_schema);
        // Iceberg's reader loads equality-delete keys independently of the
        // output projection, then applies deletes before returning batches.
        let stream = futures::stream::once(async move {
            let stream = prepared
                .to_arrow_with_hooks(hooks)
                .await
                .map_err(|error| DataFusionError::External(Box::new(error)))?;
            Ok::<_, DataFusionError>(stream.map(move |batch| {
                let batch = batch.map_err(|e| DataFusionError::External(Box::new(e)))?;
                if batch.num_columns() == 0 {
                    return Ok(batch);
                }
                crate::iceberg_schema::cast_batch_to_schema(&batch, &source_schema)
                    .map_err(|e| DataFusionError::External(e.into()))
            }))
        })
        .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

fn storage_hooks(context: &TaskContext) -> Arc<dyn iceberg::arrow::ParquetReadHooks> {
    if let Some(factory) = context
        .session_config()
        .get_extension::<iceberg_datafusion::IcebergParquetReadHooksFactory>()
    {
        return (factory.0)(context);
    }
    if let Some(hooks) = context
        .session_config()
        .get_extension::<iceberg_datafusion::IcebergParquetReadHooks>()
    {
        return Arc::clone(&hooks.0);
    }
    Arc::new(super::cache_hooks::WorkerIcebergReadHooks::new(
        crate::query_exec::ScanExecutionContext {
            config: context.session_config().clone(),
            runtime: context.runtime_env(),
        },
        Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0)),
        Arc::new(crate::column_cache::DecodedColumnCache::new(0)),
    ))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray, TimestampMillisecondArray};
    use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
    use datafusion::prelude::SessionContext;
    use iceberg::CatalogBuilder;
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};

    use super::*;
    use crate::iceberg_sink::{IcebergSink, OffsetWatermark};
    use crate::segment_query::{AggFunction, AggregateExpr};

    async fn verify_stream_and_snapshot(
        sink: &IcebergSink,
        seg: &IcebergScanSegment,
        schema: &SchemaRef,
        batch: &RecordBatch,
        snapshot_id: i64,
    ) {
        let provider = seg.scan_provider().await.expect("snapshot provider");
        let ctx = SessionContext::new();
        let plan = provider
            .scan(&ctx.state(), Some(&vec![2, 1]), &[], None)
            .await
            .expect("scan plan");
        let scan = plan
            .downcast_ref::<IcebergScanExec>()
            .expect("typed Iceberg storage path");
        assert_eq!(scan.snapshot_id, SnapshotId(snapshot_id));
        assert_eq!(
            plan.schema().field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, None)
        );
        let mut stream = plan.execute(0, ctx.task_ctx()).expect("lazy stream");
        let projected = stream.next().await.expect("batch").expect("read batch");
        assert_eq!(projected.num_columns(), 2);
        assert_eq!(
            projected
                .column(0)
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .expect("declared precision")
                .values()
                .as_ref(),
            &[1001, 2002, 3003]
        );
        drop(stream);

        // Advance the catalog after provider resolution. Its immutable snapshot
        // must still return only the original rows, including LIMIT/ORDER BY
        // implemented as DataFusion operators above the typed stream leaf.
        sink.commit_segment(crate::iceberg_sink::SegmentCommit {
            table: "events",
            arrow_schema: schema,
            batches: std::slice::from_ref(batch),
            segment_id: "events__p0__o1",
            watermark: &OffsetWatermark::new("events", vec![(0, 1)]),
            schema_id: 0,
            write_config: crate::iceberg_sink::SegmentWriteConfig::default(),
        })
        .await
        .expect("second commit")
        .expect("second snapshot");
        ctx.register_table("snapshot_rows", Arc::new(provider))
            .expect("register streaming storage");
        let df = ctx
            .sql("SELECT v FROM snapshot_rows WHERE v > 10 ORDER BY v DESC LIMIT 1")
            .await
            .expect("SQL");
        let result = df.collect().await.expect("collect selected output");
        assert_eq!(
            result[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("v")
                .value(0),
            30
        );
        let count = ctx
            .sql("SELECT COUNT(*) FROM snapshot_rows")
            .await
            .expect("count")
            .collect()
            .await
            .expect("count output");
        assert_eq!(
            count[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("count")
                .value(0),
            3,
            "catalog advance must not change pinned snapshot"
        );
    }

    async fn verify_invoking_execution_context(seg: &IcebergScanSegment) {
        let config = crate::default_session_config()
            .with_batch_size(2)
            .with_target_partitions(3);
        let invoking = SessionContext::new_with_config(config.clone());
        let execution = crate::query_exec::ScanExecutionContext {
            config,
            runtime: Arc::clone(&invoking.runtime_env()),
        };
        let local = crate::query_exec::local_scan_context(Some(&execution), None)
            .expect("local execution context");
        assert!(Arc::ptr_eq(&local.runtime_env(), &execution.runtime));
        assert_eq!(local.copied_config().batch_size(), 2);
        assert_eq!(local.copied_config().target_partitions(), 3);
        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "v".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };
        let batch = seg
            .query_async_with_execution(&request, &execution)
            .await
            .expect("aggregate with invoking execution options");
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("sum")
                .value(0),
            60
        );
    }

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
            Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec!["US", "DE", "US"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![10, 20, 30])) as ArrayRef,
                Arc::new(TimestampMillisecondArray::from(vec![1001, 2002, 3003])) as ArrayRef,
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

        verify_stream_and_snapshot(&sink, &seg, &schema, &batch, snapshot_id).await;
        verify_invoking_execution_context(&seg).await;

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
