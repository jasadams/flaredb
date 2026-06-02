//! PK index optimizer — rewrites equality-on-all-PK-columns queries on upsert
//! tables into direct hash lookups via the in-memory PK index.
//!
//! Architecture follows the star-tree optimizer pattern:
//! 1. [`PkIndexOptimizer`] (`OptimizerRule`) matches `Filter → TableScan` where
//!    the table has an upsert config and ALL PK columns have equality predicates.
//! 2. Rewrites to a [`PkLookupNode`] extension in the logical plan.
//! 3. [`PkLookupPlanner`] (`ExtensionPlanner`) converts to [`PkLookupExec`].
//! 4. [`PkLookupExec`] (`ExecutionPlan`) hashes the PK values, looks up the
//!    row in the PK index, reads it from the Parquet segment, verifies the
//!    actual column values, and returns a single-row batch (or empty).

use std::any::Any;
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use datafusion::arrow::array::Array;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchemaRef, DataFusionError, Result, ScalarValue};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::UserDefinedLogicalNodeCore;
use datafusion::logical_expr::{Expr, Extension, LogicalPlan, Operator};
use datafusion::optimizer::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, PlanProperties};
use datafusion::physical_plan::memory::MemoryStream;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, SendableRecordBatchStream,
};

use crate::catalog::Catalog;
use crate::parquet_segment::ParquetSegment;
use crate::upsert::PkIndexRegistry;
use crate::upsert::manager::SegmentRef;

// ─── Predicate extraction ──────────────────────────────────────────────

/// A single equality predicate: `column = 'value'`.
#[derive(Debug, Clone)]
struct EqualityPred {
    column: String,
    value: ScalarValue,
}

/// Recursively extract equality predicates from a filter expression.
///
/// Only supports `col = literal` (and `literal = col`) joined by `AND`.
/// Returns `None` if the expression contains OR, ranges, or unsupported
/// forms — the optimizer will fall through to the normal scan path.
fn extract_equality_predicates(expr: &Expr) -> Option<Vec<EqualityPred>> {
    match expr {
        Expr::BinaryExpr(binary) if binary.op == Operator::Eq => {
            // col = literal
            if let (Some(col), Some(val)) = (
                extract_column_name(&binary.left),
                extract_scalar(&binary.right),
            ) {
                return Some(vec![EqualityPred {
                    column: col,
                    value: val,
                }]);
            }
            // literal = col
            if let (Some(col), Some(val)) = (
                extract_column_name(&binary.right),
                extract_scalar(&binary.left),
            ) {
                return Some(vec![EqualityPred {
                    column: col,
                    value: val,
                }]);
            }
            None
        }
        Expr::BinaryExpr(binary) if binary.op == Operator::And => {
            let mut left = extract_equality_predicates(&binary.left)?;
            let right = extract_equality_predicates(&binary.right)?;
            left.extend(right);
            Some(left)
        }
        _ => None,
    }
}

fn extract_column_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Column(col) => Some(col.name.clone()),
        _ => None,
    }
}

fn extract_scalar(expr: &Expr) -> Option<ScalarValue> {
    match expr {
        Expr::Literal(scalar, _) => Some(scalar.clone()),
        _ => None,
    }
}

/// Serialize a `ScalarValue` to the same byte representation used by
/// `append_value_to_buf` in the upsert manager's `hash_primary_key`.
///
/// This ensures that `hash_pk_bytes` produces identical hashes to what
/// was computed during ingestion from `RecordBatch` columns.
fn scalar_to_pk_bytes(scalar: &ScalarValue) -> Option<Vec<u8>> {
    /// Convert a numeric value to its little-endian byte representation.
    macro_rules! le_bytes {
        ($v:expr) => {
            Some($v.to_le_bytes().to_vec())
        };
    }

    match scalar {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => Some(s.as_bytes().to_vec()),
        ScalarValue::Int8(Some(v)) => le_bytes!(v),
        ScalarValue::UInt8(Some(v)) => le_bytes!(v),
        ScalarValue::Int16(Some(v)) => le_bytes!(v),
        ScalarValue::UInt16(Some(v)) => le_bytes!(v),
        ScalarValue::Int32(Some(v)) | ScalarValue::Date32(Some(v)) => le_bytes!(v),
        ScalarValue::UInt32(Some(v)) => le_bytes!(v),
        ScalarValue::Float32(Some(v)) => le_bytes!(v),
        ScalarValue::Int64(Some(v))
        | ScalarValue::Date64(Some(v))
        | ScalarValue::TimestampSecond(Some(v), _)
        | ScalarValue::TimestampMillisecond(Some(v), _)
        | ScalarValue::TimestampMicrosecond(Some(v), _)
        | ScalarValue::TimestampNanosecond(Some(v), _) => le_bytes!(v),
        ScalarValue::UInt64(Some(v)) => le_bytes!(v),
        ScalarValue::Float64(Some(v)) => le_bytes!(v),
        ScalarValue::Boolean(Some(v)) => Some(vec![u8::from(*v)]),
        _ => None, // NULL or unsupported type
    }
}

// ─── PkLookupNode (custom logical plan node) ──────────────────────────

/// Logical plan node for a PK lookup on an upsert table.
///
/// Carries the table name, PK column→value pairs, the output schema, and
/// any remaining non-PK predicates from the original WHERE clause.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub(crate) struct PkLookupNode {
    table_name: String,
    /// (`column_name`, `ScalarValue`) for each PK column, in PK column order.
    pk_values: Vec<(String, ScalarValue)>,
    /// Additional filter predicates on non-PK columns. Applied after the
    /// row is fetched from the segment.
    remaining_predicates: Vec<(String, ScalarValue)>,
    schema: DFSchemaRef,
}

impl PkLookupNode {
    pub(crate) fn table_name(&self) -> &str {
        &self.table_name
    }

    pub(crate) fn pk_values(&self) -> &[(String, ScalarValue)] {
        &self.pk_values
    }

    pub(crate) fn remaining_predicates(&self) -> &[(String, ScalarValue)] {
        &self.remaining_predicates
    }
}

impl PartialOrd for PkLookupNode {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        self.table_name.partial_cmp(&other.table_name)
    }
}

impl datafusion::logical_expr::UserDefinedLogicalNodeCore for PkLookupNode {
    fn name(&self) -> &'static str {
        "PkLookup"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![] // Leaf node.
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![] // Query info stored in node fields.
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "PkLookup: table={}, pk_cols=[{}], remaining_preds={}",
            self.table_name,
            self.pk_values
                .iter()
                .map(|(c, _)| c.as_str())
                .collect::<Vec<_>>()
                .join(", "),
            self.remaining_predicates.len(),
        )
    }

    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(self.clone())
    }
}

// ─── PkIndexOptimizer (OptimizerRule) ──────────────────────────────────

/// Optimizer rule that rewrites point queries on upsert tables to use the
/// in-memory PK index for O(1) row lookup instead of scanning all segments.
///
/// Pattern matched:
///   `Filter(col1 = v1 AND col2 = v2 AND ...) → TableScan(upsert_table)`
///
/// where ALL PK columns have equality predicates. Any additional non-PK
/// equality predicates are passed through as `remaining_predicates`.
///
/// Non-equality predicates (ranges, OR, etc.) cause the rule to bail out
/// and let the normal scan path handle the query.
#[derive(Debug)]
pub struct PkIndexOptimizer {
    catalog: Arc<RwLock<Catalog>>,
}

impl PkIndexOptimizer {
    pub const fn new(catalog: Arc<RwLock<Catalog>>) -> Self {
        Self { catalog }
    }

    /// Try to rewrite a `Filter` → `TableScan` into a `PkLookupNode`.
    fn try_rewrite_filter(
        &self,
        filter: &datafusion::logical_expr::Filter,
    ) -> Result<Option<LogicalPlan>> {
        // Step 1: Extract the TableScan from below the Filter.
        let LogicalPlan::TableScan(scan) = filter.input.as_ref() else {
            return Ok(None);
        };

        let table_name = scan.table_name.table();

        // Step 2: Check if this table has upsert config with PK columns.
        let pk_columns = {
            let catalog = self.catalog.read().map_err(|_| {
                DataFusionError::Internal("failed to acquire catalog read lock".to_owned())
            })?;

            let Some(table_meta) = catalog.get_table(table_name) else {
                return Ok(None);
            };

            let Some(upsert_config) = table_meta.upsert_config() else {
                return Ok(None); // Not an upsert table.
            };

            let columns = upsert_config.primary_key_columns.clone();
            drop(catalog);
            columns
        };

        // Step 3: Extract equality predicates from the filter.
        let Some(predicates) = extract_equality_predicates(&filter.predicate) else {
            return Ok(None); // Contains OR, ranges, etc.
        };

        // Step 4: Check that ALL PK columns have equality predicates.
        let mut pk_values: Vec<(String, ScalarValue)> = Vec::with_capacity(pk_columns.len());
        let mut remaining_predicates: Vec<(String, ScalarValue)> = Vec::new();

        for pk_col in &pk_columns {
            let pred = predicates.iter().find(|p| &p.column == pk_col);
            match pred {
                Some(p) => pk_values.push((p.column.clone(), p.value.clone())),
                None => return Ok(None), // Missing PK column — fall through.
            }
        }

        // Collect non-PK predicates as remaining filters.
        for pred in &predicates {
            if !pk_columns.contains(&pred.column) {
                remaining_predicates.push((pred.column.clone(), pred.value.clone()));
            }
        }

        // Step 5: Build the output schema from the TableScan.
        let output_schema = Arc::clone(filter.input.schema());

        tracing::debug!(
            table = table_name,
            pk_cols = ?pk_columns,
            remaining = remaining_predicates.len(),
            "PK lookup optimizer: rewriting to PkLookupNode"
        );

        let node = PkLookupNode {
            table_name: table_name.to_owned(),
            pk_values,
            remaining_predicates,
            schema: output_schema,
        };

        Ok(Some(LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        })))
    }
}

impl OptimizerRule for PkIndexOptimizer {
    fn name(&self) -> &'static str {
        "pk_index_optimizer"
    }

    fn supports_rewrite(&self) -> bool {
        true
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if let LogicalPlan::Filter(ref filter) = plan
            && let Some(rewritten) = self.try_rewrite_filter(filter)?
        {
            return Ok(Transformed::yes(rewritten));
        }
        Ok(Transformed::no(plan))
    }
}

// ─── PkLookupExec (physical execution plan) ───────────────────────────

/// Physical execution plan for a PK lookup.
///
/// 1. Computes the PK hash using `hash_pk_bytes` (lock-free).
/// 2. Locks the PK registry, finds the manager for the table.
/// 3. Looks up the hash in the PK index.
/// 4. If found: reads the specific row from the Parquet segment.
/// 5. Verifies the actual PK column values (hash collision guard).
/// 6. Applies any remaining non-PK predicates.
/// 7. Returns the row as a single-row batch, or empty if not found.
pub(crate) struct PkLookupExec {
    table_name: String,
    /// PK column values in PK column order, serialized to bytes for hashing.
    pk_byte_values: Vec<Vec<u8>>,
    /// PK column values as `ScalarValue` for collision verification.
    pk_values: Vec<(String, ScalarValue)>,
    /// Non-PK equality predicates to apply after row fetch.
    remaining_predicates: Vec<(String, ScalarValue)>,
    schema: SchemaRef,
    pk_registry: PkIndexRegistry,
    data_dir: PathBuf,
    properties: Arc<PlanProperties>,
}

impl fmt::Debug for PkLookupExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PkLookupExec")
            .field("table_name", &self.table_name)
            .field("pk_cols", &self.pk_values.len())
            .finish_non_exhaustive()
    }
}

impl PkLookupExec {
    fn new(
        table_name: String,
        pk_byte_values: Vec<Vec<u8>>,
        pk_values: Vec<(String, ScalarValue)>,
        remaining_predicates: Vec<(String, ScalarValue)>,
        schema: SchemaRef,
        pk_registry: PkIndexRegistry,
        data_dir: PathBuf,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));

        Self {
            table_name,
            pk_byte_values,
            pk_values,
            remaining_predicates,
            schema,
            pk_registry,
            data_dir,
            properties,
        }
    }

    /// Read a single row from a Parquet segment file by `doc_id`.
    ///
    /// Reads only the row groups that contain the target row, then filters
    /// to the exact row offset within that group.
    fn read_row_from_parquet(
        parquet_path: &std::path::Path,
        doc_id: u32,
        bitmap: Option<&roaring::RoaringBitmap>,
    ) -> std::result::Result<Option<RecordBatch>, DataFusionError> {
        use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        // Check validity bitmap: if the row has been invalidated, return None.
        if let Some(bm) = bitmap
            && !bm.contains(doc_id)
        {
            return Ok(None);
        }

        let file = std::fs::File::open(parquet_path).map_err(|e| {
            DataFusionError::Execution(format!(
                "failed to open parquet file {}: {e}",
                parquet_path.display()
            ))
        })?;

        let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| {
            DataFusionError::Execution(format!(
                "failed to create parquet reader for {}: {e}",
                parquet_path.display()
            ))
        })?;

        // Determine which row group contains our doc_id.
        let metadata = builder.metadata();
        let mut cumulative_rows: u64 = 0;
        let mut target_rg: Option<usize> = None;
        let mut row_offset_in_rg: u64 = 0;

        for (i, rg) in metadata.row_groups().iter().enumerate() {
            let rg_rows = u64::try_from(rg.num_rows()).map_err(|e| {
                DataFusionError::Execution(format!(
                    "row group row count conversion failed for {}: {e}",
                    parquet_path.display()
                ))
            })?;
            let doc_id_u64 = u64::from(doc_id);
            if doc_id_u64 >= cumulative_rows && doc_id_u64 < cumulative_rows + rg_rows {
                target_rg = Some(i);
                row_offset_in_rg = doc_id_u64 - cumulative_rows;
                break;
            }
            cumulative_rows += rg_rows;
        }

        let Some(rg_idx) = target_rg else {
            return Ok(None); // doc_id beyond file bounds.
        };

        // Read only the target row group.
        let reader = builder.with_row_groups(vec![rg_idx]).build().map_err(|e| {
            DataFusionError::Execution(format!(
                "failed to build parquet reader for {}: {e}",
                parquet_path.display()
            ))
        })?;

        // Iterate batches within the row group to find the exact row.
        let mut cumulative_in_rg: u64 = 0;
        for batch_result in reader {
            let batch = batch_result.map_err(|e| {
                DataFusionError::Execution(format!(
                    "failed to read parquet batch from {}: {e}",
                    parquet_path.display()
                ))
            })?;
            let batch_rows = batch.num_rows() as u64;
            if row_offset_in_rg >= cumulative_in_rg
                && row_offset_in_rg < cumulative_in_rg + batch_rows
            {
                let row_in_batch =
                    usize::try_from(row_offset_in_rg - cumulative_in_rg).map_err(|e| {
                        DataFusionError::Execution(format!(
                            "row offset conversion failed for {}: {e}",
                            parquet_path.display()
                        ))
                    })?;
                let sliced = batch.slice(row_in_batch, 1);
                return Ok(Some(sliced));
            }
            cumulative_in_rg += batch_rows;
        }

        Ok(None)
    }

    /// Verify that the fetched row actually matches the PK values (collision guard).
    fn verify_pk_match(batch: &RecordBatch, pk_values: &[(String, ScalarValue)]) -> bool {
        for (col_name, expected_value) in pk_values {
            let Ok(col_idx) = batch.schema().index_of(col_name) else {
                return false;
            };
            let array = batch.column(col_idx);
            if !scalar_matches_array(expected_value, array.as_ref(), 0) {
                return false;
            }
        }
        true
    }

    /// Apply remaining non-PK predicates to the fetched row.
    fn apply_remaining_predicates(
        batch: &RecordBatch,
        predicates: &[(String, ScalarValue)],
    ) -> bool {
        for (col_name, expected_value) in predicates {
            let Ok(col_idx) = batch.schema().index_of(col_name) else {
                return false;
            };
            let array = batch.column(col_idx);
            if !scalar_matches_array(expected_value, array.as_ref(), 0) {
                return false;
            }
        }
        true
    }
}

/// Check if a `ScalarValue` matches a specific row in an Arrow array.
fn scalar_matches_array(scalar: &ScalarValue, array: &dyn Array, row: usize) -> bool {
    if array.is_null(row) {
        return scalar.is_null();
    }

    match scalar {
        ScalarValue::Utf8(Some(s)) => {
            if let Some(arr) = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringArray>()
            {
                return arr.value(row) == s.as_str();
            }
            // Try Utf8View (DataFusion sometimes uses StringViewArray).
            if let Some(arr) = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringViewArray>()
            {
                return arr.value(row) == s.as_str();
            }
            false
        }
        ScalarValue::Int64(Some(v)) => array
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .is_some_and(|arr| arr.value(row) == *v),
        ScalarValue::Int32(Some(v)) => array
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int32Array>()
            .is_some_and(|arr| arr.value(row) == *v),
        ScalarValue::Float64(Some(v)) => array
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Float64Array>()
            .is_some_and(|arr| (arr.value(row) - *v).abs() < f64::EPSILON),
        _ => {
            // For types we haven't specialized, fall back to ScalarValue
            // comparison via Arrow's scalar extraction.
            ScalarValue::try_from_array(array, row).is_ok_and(|actual| &actual == scalar)
        }
    }
}

impl DisplayAs for PkLookupExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "PkLookupExec: table={}, pk_cols={}",
            self.table_name,
            self.pk_values.len(),
        )
    }
}

impl ExecutionPlan for PkLookupExec {
    fn name(&self) -> &'static str {
        "PkLookupExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![] // Leaf node.
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self) // Leaf node.
    }

    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let query_start = std::time::Instant::now();

        // Step 1: Compute the PK hash (free function — no lock needed).
        let byte_refs: Vec<&[u8]> = self.pk_byte_values.iter().map(Vec::as_slice).collect();
        let pk_hash = crate::upsert::manager::hash_pk_bytes(&byte_refs);

        // Step 2: Lock the PK registry and find the manager for this table.
        let registry = self
            .pk_registry
            .read()
            .map_err(|_| DataFusionError::Internal("PK index registry lock poisoned".to_owned()))?;

        let Some(manager_arc) = registry.get(&self.table_name) else {
            // No PK manager registered — return empty result.
            let empty = RecordBatch::new_empty(Arc::clone(&self.schema));
            let stream = MemoryStream::try_new(vec![empty], Arc::clone(&self.schema), None)?;
            return Ok(Box::pin(stream));
        };

        let manager = manager_arc
            .lock()
            .map_err(|_| DataFusionError::Internal("PK manager lock poisoned".to_owned()))?;

        // Step 3: Look up the hash in the PK index.
        let location = manager.lookup(pk_hash).cloned();

        // Release locks early — we have the RecordLocation.
        drop(manager);
        drop(registry);

        let Some(loc) = location else {
            // PK not found — return empty result.
            let elapsed = query_start.elapsed();
            tracing::debug!(
                table = %self.table_name,
                elapsed = ?elapsed,
                "PK_LOOKUP | not found"
            );
            let empty = RecordBatch::new_empty(Arc::clone(&self.schema));
            let stream = MemoryStream::try_new(vec![empty], Arc::clone(&self.schema), None)?;
            return Ok(Box::pin(stream));
        };

        // Step 4: Read the row from the segment.
        let result_batch = match &loc.segment_ref {
            SegmentRef::Immutable { segment_id } => {
                let seg_dir = self
                    .data_dir
                    .join("tables")
                    .join(&self.table_name)
                    .join(segment_id);
                let parquet_path = seg_dir.join("data.parquet");

                // Load validity bitmap for collision verification and validity check.
                let bitmap = ParquetSegment::load_bitmap(&seg_dir).map_err(|e| {
                    DataFusionError::Execution(format!(
                        "failed to load bitmap for segment '{segment_id}': {e}"
                    ))
                })?;

                Self::read_row_from_parquet(&parquet_path, loc.doc_id, bitmap.as_ref())?
            }
            SegmentRef::Mutable(mutable_seg) => {
                // Read from the in-memory mutable segment.
                mutable_seg.read_row(loc.doc_id).map_err(|e| {
                    DataFusionError::Execution(format!(
                        "failed to read row {} from mutable segment: {e}",
                        loc.doc_id
                    ))
                })?
            }
        };

        let result = match result_batch {
            Some(batch) => {
                // Step 5: Verify PK values match (hash collision guard).
                if !Self::verify_pk_match(&batch, &self.pk_values) {
                    RecordBatch::new_empty(Arc::clone(&self.schema))
                } else if !self.remaining_predicates.is_empty()
                    && !Self::apply_remaining_predicates(&batch, &self.remaining_predicates)
                {
                    // Step 6: Remaining predicates didn't match.
                    RecordBatch::new_empty(Arc::clone(&self.schema))
                } else {
                    // Project to the output schema (in case the scan had column pruning).
                    project_to_schema(&batch, &self.schema)?
                }
            }
            None => RecordBatch::new_empty(Arc::clone(&self.schema)),
        };

        let elapsed = query_start.elapsed();
        let found = result.num_rows() > 0;
        tracing::info!(
            "PK_LOOKUP | {table:<16} | {elapsed:>5.0?} | {status}",
            table = self.table_name,
            elapsed = elapsed,
            status = if found { "found" } else { "not found" },
        );

        let stream = MemoryStream::try_new(vec![result], Arc::clone(&self.schema), None)?;
        Ok(Box::pin(stream))
    }
}

/// Project a `RecordBatch` to match a target schema, selecting columns by name.
///
/// This handles the case where the Parquet file has more columns than the
/// query needs (`DataFusion` may have pruned the scan schema).
fn project_to_schema(batch: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch> {
    let source_schema = batch.schema();

    // If schemas already match, return as-is.
    if source_schema == *target {
        return Ok(batch.clone());
    }

    let mut columns = Vec::with_capacity(target.fields().len());
    for field in target.fields() {
        let col_idx = source_schema.index_of(field.name()).map_err(|_| {
            DataFusionError::Execution(format!(
                "column '{}' not found in fetched row",
                field.name()
            ))
        })?;
        let col = batch.column(col_idx);
        // Cast if needed (e.g., Utf8 → Utf8View).
        if col.data_type() == field.data_type() {
            columns.push(Arc::clone(col));
        } else {
            let casted = datafusion::arrow::compute::cast(col.as_ref(), field.data_type())
                .map_err(|e| {
                    DataFusionError::Execution(format!(
                        "failed to cast column '{}' from {} to {}: {e}",
                        field.name(),
                        col.data_type(),
                        field.data_type()
                    ))
                })?;
            columns.push(casted);
        }
    }

    RecordBatch::try_new(Arc::clone(target), columns).map_err(|e| {
        DataFusionError::Execution(format!("failed to project row to output schema: {e}"))
    })
}

// ─── PkLookupPlanner (ExtensionPlanner) ────────────────────────────────

/// Converts [`PkLookupNode`] logical nodes into [`PkLookupExec`] physical
/// execution plans.
#[derive(Debug)]
pub struct PkLookupPlanner {
    pk_registry: PkIndexRegistry,
    data_dir: PathBuf,
}

impl PkLookupPlanner {
    pub const fn new(pk_registry: PkIndexRegistry, data_dir: PathBuf) -> Self {
        Self {
            pk_registry,
            data_dir,
        }
    }
}

#[async_trait]
impl datafusion::physical_planner::ExtensionPlanner for PkLookupPlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn datafusion::physical_planner::PhysicalPlanner,
        node: &dyn datafusion::logical_expr::UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        _physical_inputs: &[Arc<dyn ExecutionPlan>],
        _session_state: &datafusion::execution::SessionState,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(pk_node) = node.as_any().downcast_ref::<PkLookupNode>() else {
            return Ok(None); // Not our node.
        };

        // Serialize PK values to bytes for hashing.
        let mut pk_byte_values = Vec::with_capacity(pk_node.pk_values().len());
        for (_, scalar) in pk_node.pk_values() {
            let bytes = scalar_to_pk_bytes(scalar).ok_or_else(|| {
                DataFusionError::Plan(format!("cannot convert PK value {scalar:?} to hash bytes"))
            })?;
            pk_byte_values.push(bytes);
        }

        let output_schema = Arc::clone(pk_node.schema().inner());

        let exec = PkLookupExec::new(
            pk_node.table_name().to_owned(),
            pk_byte_values,
            pk_node.pk_values().to_vec(),
            pk_node.remaining_predicates().to_vec(),
            output_schema,
            Arc::clone(&self.pk_registry),
            self.data_dir.clone(),
        );

        Ok(Some(Arc::new(exec)))
    }
}

// ─── Tests ─────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_single_equality() {
        let expr = datafusion::prelude::col("id").eq(Expr::Literal(
            ScalarValue::Utf8(Some("abc".to_owned())),
            None,
        ));
        let result = extract_equality_predicates(&expr);
        assert!(result.is_some());
        let preds = result.unwrap();
        assert_eq!(preds.len(), 1);
        assert_eq!(preds[0].column, "id");
        assert_eq!(preds[0].value, ScalarValue::Utf8(Some("abc".to_owned())));
    }

    #[test]
    fn extract_compound_and() {
        let expr = datafusion::prelude::col("tenant")
            .eq(Expr::Literal(
                ScalarValue::Utf8(Some("t1".to_owned())),
                None,
            ))
            .and(datafusion::prelude::col("user").eq(Expr::Literal(
                ScalarValue::Utf8(Some("u1".to_owned())),
                None,
            )));
        let result = extract_equality_predicates(&expr);
        assert!(result.is_some());
        let preds = result.unwrap();
        assert_eq!(preds.len(), 2);
    }

    #[test]
    fn extract_rejects_or() {
        let expr = datafusion::prelude::col("id")
            .eq(Expr::Literal(ScalarValue::Utf8(Some("a".to_owned())), None))
            .or(datafusion::prelude::col("id")
                .eq(Expr::Literal(ScalarValue::Utf8(Some("b".to_owned())), None)));
        assert!(extract_equality_predicates(&expr).is_none());
    }

    #[test]
    fn extract_rejects_range() {
        let expr =
            datafusion::prelude::col("age").gt(Expr::Literal(ScalarValue::Int64(Some(18)), None));
        assert!(extract_equality_predicates(&expr).is_none());
    }

    #[test]
    fn scalar_to_pk_bytes_utf8() {
        let scalar = ScalarValue::Utf8(Some("hello".to_owned()));
        let bytes = scalar_to_pk_bytes(&scalar).unwrap();
        assert_eq!(bytes, b"hello");
    }

    #[test]
    fn scalar_to_pk_bytes_int64() {
        let scalar = ScalarValue::Int64(Some(42));
        let bytes = scalar_to_pk_bytes(&scalar).unwrap();
        assert_eq!(bytes, 42i64.to_le_bytes());
    }

    #[test]
    fn scalar_to_pk_bytes_null_returns_none() {
        let scalar = ScalarValue::Utf8(None);
        assert!(scalar_to_pk_bytes(&scalar).is_none());
    }
}
