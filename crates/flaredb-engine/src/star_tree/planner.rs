//! Plans an aggregate that a table's indexes answer in part or in whole.
//!
//! `DataFusion` plans the aggregate as it always does, a partial one below a
//! final one, with [`PendingScan`](super::scan::PendingScan) standing for the
//! table. Here each segment is given to the star-tree, to an inverted or range
//! index's row count, or to the scan, and the plan becomes
//! `Final(StarTreeStatsExec(Union[Partial(scan of the rest), StarTreeStateExec]))`.

use std::fmt;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNode as _;
use datafusion::common::{DFSchemaRef, DataFusionError, Result, TableReference};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{
    Expr, LogicalPlan, UserDefinedLogicalNode, UserDefinedLogicalNodeCore,
};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::{ChildrenPropertiesMode, ExecutionPlan, ReplaceChildrenOptions};
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use tokio_util::sync::CancellationToken;

use super::scan::{
    Coverage, PendingScanExec, SegmentScan, StarTreeStateExec, StarTreeStatsExec, StateSource,
    Stored, pending_scan,
};
use super::serve::can_serve_star_tree;
use crate::catalog::Catalog;
use crate::iceberg_startree::IcebergSegmentSource;
use crate::iceberg_startree::source::IcebergTableRef;
use crate::parquet_segment::{ParquetSegment, SegmentAnswer};
use crate::query_exec::QueryStatsSlot;
use crate::segment_query::{AggregationRequest, Segment as _, is_filtered_count_star};
use crate::table_provider::ScanPredicate;
use crate::table_snapshot::TableSnapshot;

/// A foreign Iceberg table pinned when the statement resolved it, together with
/// the exact registry artifact the optimizer chose. Physical planning uses
/// these; there is no catalog load or second registry lookup.
#[derive(Debug, Clone)]
pub(crate) struct ForeignPinnedTable {
    pub(crate) snapshot_id: i64,
    pub(crate) artifact: crate::iceberg_startree::registry::ReadyArtifact,
}

/// The one table view a statement resolved.
#[derive(Debug, Clone)]
pub(crate) enum SegmentCapture {
    /// One of the table's own snapshots.
    Native(Arc<TableSnapshot>),
    /// A foreign table pinned by our Iceberg scan provider.
    Foreign(Arc<ForeignPinnedTable>),
}

/// An aggregate over one table that the table's indexes take part in.
///
/// Its input is the aggregate itself, with the table's scan left to be planned.
///
/// The reference is **bare** for owned native tables (`events`) and **fully
/// qualified** (`lake.demo.events`) for foreign Iceberg tables.
#[derive(Debug, Clone)]
pub(crate) struct StarTreeAggregate {
    table_ref: TableReference,
    input: LogicalPlan,
    request: Arc<AggregationRequest>,
    /// The one view resolution captured for this statement, so a writer
    /// publication cannot give the logical and physical sides different rows.
    capture: SegmentCapture,
}

impl StarTreeAggregate {
    pub(crate) fn new(
        table_ref: TableReference,
        input: LogicalPlan,
        request: AggregationRequest,
        capture: SegmentCapture,
    ) -> Self {
        Self {
            table_ref,
            input,
            request: Arc::new(request),
            capture,
        }
    }
}

impl PartialEq for StarTreeAggregate {
    fn eq(&self, other: &Self) -> bool {
        self.table_ref == other.table_ref
            && self.request == other.request
            && self.input == other.input
    }
}
impl Eq for StarTreeAggregate {}
impl std::hash::Hash for StarTreeAggregate {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.table_ref.hash(state);
        self.request.hash(state);
        self.input.hash(state);
    }
}

impl PartialOrd for StarTreeAggregate {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        self.table_ref
            .to_string()
            .partial_cmp(&other.table_ref.to_string())
    }
}

impl UserDefinedLogicalNodeCore for StarTreeAggregate {
    fn name(&self) -> &'static str {
        "StarTreeAggregate"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "StarTreeAggregate: table={}", self.table_ref)
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        let input = inputs.pop().ok_or_else(|| {
            DataFusionError::Internal("StarTreeAggregate has one input".to_owned())
        })?;
        Ok(Self {
            input,
            ..self.clone()
        })
    }
}

/// What each part of the answer comes from.
#[derive(Default)]
struct Parts {
    sources: Vec<StateSource>,
    /// Rows counted from inverted or range indexes, and in how many segments.
    count: i64,
    counted: usize,
    scanned: Vec<Arc<ParquetSegment>>,
    /// Groups of rows in memory that can match, which are always scanned.
    in_memory: usize,
}

/// Converts [`StarTreeAggregate`] nodes into physical plans.
#[derive(Clone, Debug)]
pub struct StarTreePlanner {
    /// Consulted only to refuse a table dropped and re-created since the
    /// statement resolved it.
    catalog: Arc<RwLock<Catalog>>,
    object_store_config: Option<Arc<crate::object_storage::ObjectStorageConfig>>,
    /// Loads the star-tree of a foreign Iceberg snapshot. `None` until an
    /// Iceberg catalog is attached.
    iceberg_segment_source: Option<Arc<IcebergSegmentSource>>,
}

impl StarTreePlanner {
    /// Create a new `StarTreePlanner`.
    #[must_use]
    pub const fn new(catalog: Arc<RwLock<Catalog>>) -> Self {
        Self {
            catalog,
            object_store_config: None,
            iceberg_segment_source: None,
        }
    }

    /// Load the star-trees of foreign tables from this source.
    #[must_use]
    pub fn with_iceberg_segment_source(mut self, source: Arc<IcebergSegmentSource>) -> Self {
        self.iceberg_segment_source = Some(source);
        self
    }

    /// The S3 configuration the session reads remote segments with.
    #[must_use]
    pub fn with_object_store_config(
        mut self,
        config: Arc<crate::object_storage::ObjectStorageConfig>,
    ) -> Self {
        self.object_store_config = Some(config);
        self
    }

    fn require_same_table(&self, name: &str, snapshot: &TableSnapshot) -> Result<()> {
        let catalog = self
            .catalog
            .read()
            .map_err(|error| DataFusionError::Execution(format!("catalog poisoned: {error}")))?;
        let table = catalog
            .get_table(name)
            .ok_or_else(|| DataFusionError::Plan(format!("table '{name}' not found")))?;
        let same_table = snapshot.table_uuid() == Some(table.table_uuid());
        drop(catalog);
        if !same_table {
            return Err(DataFusionError::Plan(format!(
                "native table generation changed before physical planning (table '{name}')"
            )));
        }
        Ok(())
    }

    /// Ask every segment of the snapshot how it answers. Index files are read
    /// here to prune and to count, off the async threads.
    async fn native_parts(
        &self,
        table: &str,
        request: &Arc<AggregationRequest>,
        snapshot: &Arc<TableSnapshot>,
    ) -> Result<Parts> {
        self.require_same_table(table, snapshot)?;
        // Dropping this future (a statement timeout) stops the work between
        // segments.
        let cancel = CancellationToken::new();
        let _cancel_on_drop = cancel.clone().drop_guard();
        let segments = snapshot.sealed_segments();
        let snapshot = Arc::clone(snapshot);
        let request = Arc::clone(request);
        let has_object_store = self.object_store_config.is_some();
        let table = table.to_owned();
        tokio::task::spawn_blocking(move || {
            let mut parts = Parts {
                in_memory: snapshot
                    .mutable()
                    .iter()
                    .filter(|view| !view.segment().can_prune(&request))
                    .count(),
                ..Parts::default()
            };
            for segment in segments {
                if cancel.is_cancelled() {
                    return Err(DataFusionError::Execution("query cancelled".to_owned()));
                }
                match segment
                    .answer(&request)
                    .map_err(|error| DataFusionError::External(error.into()))?
                {
                    SegmentAnswer::Pruned => {}
                    SegmentAnswer::StarTree(request) => {
                        parts.sources.push(StateSource::Segment(segment, request));
                    }
                    SegmentAnswer::Count(rows) => {
                        parts.count = i64::try_from(rows)
                            .ok()
                            .and_then(|rows| parts.count.checked_add(rows))
                            .ok_or_else(|| {
                                DataFusionError::Execution("row count overflow".to_owned())
                            })?;
                        parts.counted += 1;
                    }
                    SegmentAnswer::Scan => {
                        // Failing here names the flags; failing at read time
                        // would not.
                        if !has_object_store && segment.is_remote() {
                            return Err(DataFusionError::Plan(format!(
                                "segment '{}' in table '{table}' has a remote parquet_location \
                                 but no S3 config is available — restart FlareDB with \
                                 --s3-endpoint and --s3-bucket",
                                segment.catalog_segment_id().unwrap_or_default()
                            )));
                        }
                        parts.scanned.push(segment);
                    }
                }
            }
            Ok(parts)
        })
        .await
        .map_err(|error| DataFusionError::External(Box::new(error)))?
    }

    /// A foreign snapshot has one star-tree, over all of its rows.
    async fn foreign_parts(
        &self,
        table_ref: &TableReference,
        request: &Arc<AggregationRequest>,
        pinned: &ForeignPinnedTable,
    ) -> Result<Parts> {
        let (Some(source), Some(catalog), Some(namespace)) = (
            self.iceberg_segment_source.as_ref(),
            table_ref.catalog(),
            table_ref.schema(),
        ) else {
            return Err(DataFusionError::Plan(format!(
                "foreign star-tree capture for '{table_ref}' has no segment source"
            )));
        };
        let foreign = IcebergTableRef {
            catalog: catalog.to_owned(),
            namespace: namespace.to_owned(),
            table: table_ref.table().to_owned(),
        };
        if !can_serve_star_tree(&pinned.artifact.config, request) {
            return Err(DataFusionError::Internal(format!(
                "the star-tree of '{table_ref}' cannot answer the query planned for it"
            )));
        }
        let index = source
            .index_for_artifact(&foreign, &pinned.artifact)
            .await
            .map_err(|error| {
                DataFusionError::Execution(format!(
                    "failed to resolve Iceberg star-tree segment for '{}' (snapshot {}): {error:#}",
                    foreign.qualified(),
                    pinned.snapshot_id,
                ))
            })?;
        Ok(Parts {
            sources: vec![StateSource::Loaded(index, Arc::clone(request))],
            ..Parts::default()
        })
    }

    async fn plan(
        &self,
        session: &dyn Session,
        node: &StarTreeAggregate,
        aggregate: &Arc<dyn ExecutionPlan>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // The filters are optimised after the node is made, and ones no row can
        // pass take the scan out: the plan is `DataFusion`'s over no rows.
        if !aggregate.exists(|plan| Ok(plan.downcast_ref::<PendingScanExec>().is_some()))? {
            return Ok(Arc::clone(aggregate));
        }
        let partial = partial_of(aggregate)?;
        let partial_schema = partial.schema();
        let request = &node.request;
        let parts = match &node.capture {
            SegmentCapture::Native(snapshot) => {
                self.native_parts(node.table_ref.table(), request, snapshot)
                    .await?
            }
            SegmentCapture::Foreign(pinned) => {
                self.foreign_parts(&node.table_ref, request, pinned).await?
            }
        };

        let indexed = parts.sources.len() + parts.counted;
        let coverage = Coverage {
            table: node.table_ref.to_string(),
            segments: indexed + parts.scanned.len() + parts.in_memory,
            indexed,
            counts_only: is_filtered_count_star(request)
                && parts.sources.is_empty()
                && parts.scanned.is_empty()
                && parts.in_memory == 0,
        };

        let scan = match &node.capture {
            SegmentCapture::Native(snapshot) => Some(Arc::new(SegmentScan {
                partial: Arc::clone(aggregate.children()[0]),
                snapshot: Arc::clone(snapshot),
            })),
            SegmentCapture::Foreign(_) => None,
        };
        // The partial aggregate over what no index covers.
        let scanned = match &scan {
            Some(scan) if !parts.scanned.is_empty() || parts.in_memory > 0 => {
                // Part of the physical plan, so the optimizer rules run on it.
                Some(
                    scan.plan(
                        session,
                        parts.scanned,
                        true,
                        ScanPredicate::PushedByOptimizer,
                    )
                    .await?,
                )
            }
            _ => None,
        };

        let group_count = request.group_by.len();
        let states = Arc::new(StarTreeStateExec::new(
            Stored {
                sources: parts.sources,
                count: (parts.counted > 0).then_some(parts.count),
                scan,
            },
            group_count,
            coverage,
            partial_schema,
            session.config().target_partitions(),
        ));
        let below = match scanned {
            Some(scanned) => UnionExec::try_new(vec![scanned, Arc::clone(&states) as _])?,
            None => Arc::clone(&states) as _,
        };
        let below = StarTreeStatsExec::new(below, &states, QueryStatsSlot::current());
        replace_child(aggregate, Arc::new(below))
    }
}

/// `plan` over `child` instead of its own.
fn replace_child(
    plan: &Arc<dyn ExecutionPlan>,
    child: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    Arc::clone(plan).replace_children(
        vec![child],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )
}

/// The partial aggregate under `aggregate`, over a scan still to be planned.
///
/// `DataFusion`'s planner makes every aggregate a final one over a partial one,
/// and nothing the optimizer rule accepts plans otherwise.
fn partial_of(aggregate: &Arc<dyn ExecutionPlan>) -> Result<&AggregateExec> {
    let shape = || {
        DataFusionError::Internal(format!(
            "unexpected plan for a star-tree aggregate: {}",
            datafusion::physical_plan::displayable(aggregate.as_ref()).indent(false)
        ))
    };
    let last = aggregate
        .downcast_ref::<AggregateExec>()
        .filter(|exec| {
            matches!(
                exec.mode(),
                AggregateMode::Final | AggregateMode::FinalPartitioned
            )
        })
        .ok_or_else(shape)?;
    let partial = last
        .input()
        .downcast_ref::<AggregateExec>()
        .filter(|exec| *exec.mode() == AggregateMode::Partial)
        .ok_or_else(shape)?;
    pending_scan(partial.input()).map_err(|_| shape())?;
    Ok(partial)
}

#[async_trait]
impl ExtensionPlanner for StarTreePlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(node) = node.as_any().downcast_ref::<StarTreeAggregate>() else {
            return Ok(None);
        };
        let [aggregate] = physical_inputs else {
            return Err(DataFusionError::Internal(
                "StarTreeAggregate has one input".to_owned(),
            ));
        };
        self.plan(session, node, aggregate).await.map(Some)
    }
}
