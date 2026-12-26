// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Snapshot-bound `DataFusion` scan of an Iceberg table: the provider behind
//! attached foreign tables, and the raw-scan fallback of their star-tree
//! segments.
//!
//! Iceberg plans the files and applies position and equality deletes;
//! `DataFusion` owns predicates, limits, ordering and aggregation above the
//! emitted Arrow stream.

use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::{Schema as ArrowSchema, SchemaRef};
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

use crate::index_catalog::SnapshotId;

/// Snapshot-bound Iceberg storage adapter.
///
/// Iceberg owns manifest planning, `FileIO` and position/equality delete
/// application; `DataFusion` owns predicates,
/// limits, ordering and aggregation above the emitted Arrow stream.
#[derive(Debug)]
pub struct IcebergScanProvider {
    table: Arc<iceberg::table::Table>,
    /// The pinned snapshot. `None` pins an empty table that had no snapshot
    /// when the statement resolved it: it can never gain rows inside that
    /// statement, so it scans as empty rather than reloading the catalog.
    snapshot_id: Option<SnapshotId>,
    schema: SchemaRef,
}

impl IcebergScanProvider {
    /// Retain the loaded metadata rather than resolving the current snapshot
    /// again when a worker begins consuming batches.
    pub fn new(table: iceberg::table::Table, snapshot_id: SnapshotId) -> Result<Self> {
        Self::pinned(table, Some(snapshot_id))
    }

    /// Pin a table that has no current snapshot. A statement that resolved it
    /// sees the empty table for its whole life, even if a commit lands before
    /// physical planning, so it never reloads the catalog.
    pub fn new_empty(table: iceberg::table::Table) -> Result<Self> {
        Self::pinned(table, None)
    }

    fn pinned(table: iceberg::table::Table, snapshot_id: Option<SnapshotId>) -> Result<Self> {
        let iceberg_schema = match snapshot_id {
            Some(snapshot_id) => table
                .metadata()
                .snapshot_by_id(snapshot_id.0)
                .context("Iceberg scan snapshot is absent from loaded metadata")?
                .schema(table.metadata())?,
            None => Arc::clone(table.metadata().current_schema()),
        };
        let schema: ArrowSchema = iceberg_schema.as_ref().try_into()?;
        let declared = crate::iceberg_schema::declared_schema_if_recorded(
            &schema,
            table.metadata().properties(),
        )?;
        Ok(Self {
            table: Arc::new(table),
            snapshot_id,
            schema: Arc::new(declared),
        })
    }

    /// The pinned snapshot id, or `None` for a table pinned while empty.
    #[must_use]
    pub const fn snapshot_id(&self) -> Option<SnapshotId> {
        self.snapshot_id
    }

    /// The loaded table this provider pinned when the statement resolved it.
    #[must_use]
    pub const fn table(&self) -> &Arc<iceberg::table::Table> {
        &self.table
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
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let projection = projection.map_or_else(
            || (0..self.schema.fields().len()).collect(),
            <[usize]>::to_vec,
        );
        let schema = Arc::new(self.schema.project(&projection)?);
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        let Some(snapshot_id) = self.snapshot_id else {
            // An empty table pinned at resolution: no scan, and no reload.
            return Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
                schema,
            )));
        };
        let columns = schema.fields().iter().map(|field| field.name().clone());
        let scan = self
            .table
            .scan()
            .snapshot_id(snapshot_id.0)
            .select(columns)
            .build()
            .map_err(|error| DataFusionError::External(Box::new(error)))?;
        Ok(Arc::new(IcebergScanExec {
            table: self.table.clone(),
            batch_size: state.config().batch_size(),
            scan: Arc::new(scan),
            snapshot_id,
            source_schema: Arc::clone(&schema),
            properties,
        }))
    }
}

/// Worker-local stream leaf; no query-wide batch collection or `MemTable`.
#[derive(Debug)]
pub struct IcebergScanExec {
    /// The pinned table, which builds the reader for `scan`'s files.
    table: Arc<iceberg::table::Table>,
    batch_size: usize,
    scan: Arc<iceberg::scan::TableScan>,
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
        let scan = Arc::clone(&self.scan);
        let reader = self
            .table
            .reader_builder()
            .with_options(
                iceberg::arrow::ArrowReaderOptions::builder()
                    .with_batch_size(self.batch_size)
                    .build(),
            )
            .with_parquet_read_hooks(hooks)
            .build();
        let source_schema = Arc::clone(&self.source_schema);
        // Iceberg's reader loads equality-delete keys independently of the
        // output projection, then applies deletes before returning batches.
        let stream = futures::stream::once(async move {
            let refusal = |error: iceberg::Error| {
                crate::cache_memory_pool::surface_decoder_refusal(DataFusionError::External(
                    Box::new(error),
                ))
            };
            let tasks = scan.plan_files().await.map_err(refusal)?;
            let stream = reader.read(tasks).map_err(refusal)?.stream();
            Ok::<_, DataFusionError>(stream.map(move |batch| {
                let batch = batch.map_err(|error| {
                    crate::cache_memory_pool::surface_decoder_refusal(DataFusionError::External(
                        Box::new(error),
                    ))
                })?;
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
        .get_extension::<super::cache_hooks::IcebergParquetReadHooksFactory>()
    {
        return (factory.0)(context);
    }
    Arc::new(super::cache_hooks::WorkerIcebergReadHooks::new(
        crate::query_exec::ScanExecutionContext {
            config: context.session_config().clone(),
            runtime: context.runtime_env(),
        },
        Arc::new(crate::column_cache::DecodedColumnCache::new(0)),
    ))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use datafusion::arrow::array::{ArrayRef, Int64Array, StringArray, TimestampMillisecondArray};
    use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
    use datafusion::prelude::SessionContext;
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableIdent};

    use super::*;
    use crate::iceberg_sink::{IcebergSink, OffsetWatermark};
    use datafusion::arrow::record_batch::RecordBatch;

    async fn verify_stream_and_snapshot(
        sink: &IcebergSink,
        provider: IcebergScanProvider,
        schema: &SchemaRef,
        batch: &RecordBatch,
        snapshot_id: i64,
    ) {
        let ctx = SessionContext::new_with_config(crate::default_session_config());
        let plan = provider
            .scan(&ctx.state(), Some(&vec![2, 1]), &[], None)
            .await
            .expect("scan plan");
        fn iceberg_leaf(plan: &dyn ExecutionPlan) -> Option<&IcebergScanExec> {
            plan.downcast_ref::<IcebergScanExec>().or_else(|| {
                plan.children()
                    .into_iter()
                    .find_map(|child| iceberg_leaf(child.as_ref()))
            })
        }
        let scan = iceberg_leaf(plan.as_ref()).expect("typed Iceberg storage path");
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

    /// The provider reads the snapshot it was built over, with the declared
    /// types, whatever is committed afterwards.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn provider_reads_the_pinned_snapshot() {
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
        sink.create_iceberg_table(
            "events",
            &schema,
            &crate::table_settings::TableSettings::default(),
            "native-uuid",
        )
        .await
        .expect("create the table");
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
        let ident = TableIdent::new(
            NamespaceIdent::new("flaredb".to_owned()),
            "events".to_owned(),
        );
        let loaded = memcat.load_table(&ident).await.expect("load owned table");
        let provider =
            IcebergScanProvider::new(loaded, SnapshotId(snapshot_id)).expect("snapshot provider");
        verify_stream_and_snapshot(&sink, provider, &schema, &batch, snapshot_id).await;
    }
}
