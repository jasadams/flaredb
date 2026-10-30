use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, BinaryArray, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::*;

use crate::hll::HyperLogLog;
use crate::segment_query::{AggFunction, AggregateExpr, AggregationRequest};

const AGG_MASK_COLUMN: &str = "_agg_mask";

#[derive(Debug)]
pub struct CubeQuerier;

impl CubeQuerier {
    /// Query a cube index parquet file using the given aggregation request.
    ///
    /// Computes the correct `_agg_mask` value from the request's group-by and
    /// predicate dimensions, builds an internal `DataFusion` query, and returns
    /// a [`RecordBatch`] with the same interface as star-tree results (group-by
    /// columns as `Utf8`, metric columns with standard names).
    pub fn query(
        cube_path: &Path,
        request: &AggregationRequest,
        dimensions: &[String],
    ) -> Result<RecordBatch> {
        Self::query_with_count_proofs(cube_path, request, dimensions, &HashSet::new())
    }

    pub(crate) fn query_with_count_proofs(
        cube_path: &Path,
        request: &AggregationRequest,
        dimensions: &[String],
        proofs: &HashSet<String>,
    ) -> Result<RecordBatch> {
        let handle = tokio::runtime::Handle::try_current()
            .context("CubeQuerier::query requires an active tokio runtime")?;
        tokio::task::block_in_place(|| {
            handle.block_on(Self::query_async_with_count_proofs(
                cube_path, request, dimensions, None, proofs,
            ))
        })
    }

    pub(crate) async fn query_async_with_count_proofs(
        cube_path: &Path,
        request: &AggregationRequest,
        dimensions: &[String],
        execution: Option<&crate::query_exec::ScanExecutionContext>,
        proofs: &HashSet<String>,
    ) -> Result<RecordBatch> {
        let count_lease = acquire_count_lease(cube_path, request).await?;
        let cube_path = match &count_lease {
            Some(lease) => lease
                .path()
                .context("cube count lease missing immutable path")?,
            None => cube_path,
        };
        let cube_str = cube_path
            .to_str()
            .context("cube parquet path is not valid UTF-8")?;

        let ctx = cube_scan_context(execution)?;
        ctx.register_parquet("cube", cube_str, cube_read_options())
            .await
            .with_context(|| format!("failed to register cube parquet: {cube_str}"))?;

        let proof_map = HashMap::from([("cube".to_owned(), proofs.clone())]);
        let dataframe = scan_cube_states_with_count_proofs(
            &ctx,
            &["cube".to_owned()],
            request,
            dimensions,
            &proof_map,
        )
        .await?;
        let state_schema = Arc::new(dataframe.schema().as_arrow().clone());
        let batches = dataframe
            .collect()
            .await
            .context("failed to collect cube aggregate states")?;

        if batches.iter().all(|batch| batch.num_rows() == 0) {
            return Ok(build_empty_result(request, &state_schema));
        }

        let request = request.clone();
        tokio::task::spawn_blocking(move || {
            let result = crate::segment_query::reaggregate(&batches, &request)?;
            reshape_result(&result, &request, &state_schema)
        })
        .await?
    }
}

async fn acquire_count_lease(
    path: &Path,
    request: &AggregationRequest,
) -> Result<Option<Arc<crate::file_lifetime::FileLease>>> {
    if !request.has_column_count() {
        return Ok(None);
    }
    let path = path.to_path_buf();
    Ok(Some(
        tokio::task::spawn_blocking(move || crate::file_lifetime::acquire_local(&path)).await??,
    ))
}

/// Cube capability metadata is part of the stored aggregate-state contract.
/// `DataFusion`'s raw-Parquet default strips it during schema inference.
pub(crate) fn cube_read_options() -> ParquetReadOptions<'static> {
    ParquetReadOptions::default().skip_metadata(false)
}

pub(crate) fn cube_scan_context(
    execution: Option<&crate::query_exec::ScanExecutionContext>,
) -> Result<SessionContext> {
    crate::query_exec::local_scan_context(execution, None)
}

/// Compute the `_agg_mask` value for a query.
///
/// Start with all bits set (all dimensions rolled up). For each group-by
/// dimension, clear its bit. For each predicate dimension, clear its bit.
pub fn compute_agg_mask_public(request: &AggregationRequest, dimensions: &[String]) -> i32 {
    compute_agg_mask(request, dimensions)
}

fn compute_agg_mask(request: &AggregationRequest, dimensions: &[String]) -> i32 {
    let num_dims = dimensions.len();

    #[allow(clippy::cast_possible_truncation)]
    let mut mask: i32 = (1i32 << num_dims) - 1;

    for gb in &request.group_by {
        if let Some(pos) = dimensions.iter().position(|d| d == gb) {
            mask &= !(1i32 << pos);
        }
    }

    for pred in &request.predicates {
        if let Some(pos) = dimensions.iter().position(|d| d == &pred.column) {
            mask &= !(1i32 << pos);
        }
    }

    mask
}

fn cube_metric_name(column: &str, function: AggFunction) -> String {
    let func_name = match function {
        AggFunction::Sum => "SUM",
        AggFunction::Count => "COUNT",
        AggFunction::Min => "MIN",
        AggFunction::Max => "MAX",
        AggFunction::DistinctCountHll => "DISTINCTCOUNTHLL",
    };
    format!("{column}_{func_name}")
}

/// Project immutable cube states with shared mask/predicate semantics. Numeric
/// states and Binary HLL sketches are merged by the existing final aggregator.
#[cfg(test)]
pub(crate) async fn scan_cube_states(
    ctx: &SessionContext,
    tables: &[String],
    request: &AggregationRequest,
    dimensions: &[String],
) -> Result<datafusion::dataframe::DataFrame> {
    scan_cube_states_with_count_proofs(ctx, tables, request, dimensions, &HashMap::new()).await
}

pub(crate) async fn scan_cube_states_with_count_proofs(
    ctx: &SessionContext,
    tables: &[String],
    request: &AggregationRequest,
    dimensions: &[String],
    proofs: &HashMap<String, HashSet<String>>,
) -> Result<datafusion::dataframe::DataFrame> {
    let mask = compute_agg_mask(request, dimensions);
    let mut union: Option<datafusion::dataframe::DataFrame> = None;
    let no_proofs = HashSet::new();
    for table in tables {
        let source = ctx.table(table).await?;
        anyhow::ensure!(
            super::capabilities::supports_count_columns_with_proofs(
                source.schema().as_arrow(),
                request,
                proofs.get(table).unwrap_or(&no_proofs),
            )?,
            "cube artifact has legacy COUNT(column) states; rebuild is required"
        );
        let df = source.filter(col(AGG_MASK_COLUMN).eq(lit(mask)))?;
        let mut projection: Vec<Expr> = request
            .group_by
            .iter()
            .map(crate::segment_query::storage_column)
            .collect();
        for aggregate in &request.aggregates {
            let name = cube_metric_name(&aggregate.column, aggregate.function);
            let expression = crate::segment_query::storage_column(&name);
            let expression = if aggregate.function == AggFunction::DistinctCountHll {
                use datafusion::logical_expr::ExprSchemable as _;
                expression
                    .cast_to(&DataType::Binary, df.schema())?
                    .alias(name)
            } else {
                expression
            };
            projection.push(expression);
        }
        let df = crate::query_exec::filter_scan_dataframe(df, request)?.select(projection)?;
        union = Some(match union {
            None => df,
            Some(previous) => previous.union(df)?,
        });
    }
    union.context("cube state scan requires a provider")
}

/// Reshape the `DataFusion` result to match the expected output schema.
///
/// `DataFusion` names aggregate columns like `sum(col)` — we need to rename
/// them to match the standard output convention used by star-tree and scan
/// paths (e.g. `sum(duration_ms)`, `count(Int64(1))`).
fn reshape_result(
    batch: &RecordBatch,
    request: &AggregationRequest,
    state_schema: &Schema,
) -> Result<RecordBatch> {
    let num_gb = request.group_by.len();
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(num_gb + request.aggregates.len());
    let mut fields: Vec<Field> = Vec::with_capacity(num_gb + request.aggregates.len());

    for (i, gb) in request.group_by.iter().enumerate() {
        let col = batch.column(i);
        let string_col = ensure_utf8(col.as_ref())?;
        columns.push(string_col);
        fields.push(Field::new(gb, DataType::Utf8, true));
    }

    for (m_idx, agg) in request.aggregates.iter().enumerate() {
        let col_idx = num_gb + m_idx;
        let col = batch.column(col_idx);

        if agg.function == AggFunction::DistinctCountHll {
            let bin_col = col
                .as_any()
                .downcast_ref::<BinaryArray>()
                .context("expected Binary column for HLL metric in cube")?;

            if request.group_by.is_empty() {
                let mut merged = HyperLogLog::deserialize(bin_col.value(0))
                    .context("failed to deserialize HLL sketch")?;
                for row in 1..bin_col.len() {
                    let sketch = HyperLogLog::deserialize(bin_col.value(row))
                        .context("failed to deserialize HLL sketch")?;
                    merged.merge(&sketch)?;
                }
                let serialized = merged.serialize();
                columns.push(Arc::new(BinaryArray::from(vec![serialized.as_slice()])));
            } else {
                columns.push(Arc::clone(col));
            }

            let col_name = format!("distinctcounthll({})", agg.column);
            fields.push(Field::new(col_name, DataType::Binary, true));
        } else {
            let (col_name, default_type) = output_column_spec(agg);
            let data_type = if agg.function == AggFunction::Count {
                default_type
            } else {
                state_schema.field(col_idx).data_type().clone()
            };
            let cast_col = if col.data_type() == &data_type {
                Arc::clone(col)
            } else {
                datafusion::arrow::compute::cast(col.as_ref(), &data_type)
                    .unwrap_or_else(|_| Arc::clone(col))
            };
            columns.push(cast_col);
            fields.push(Field::new(col_name, data_type, true));
        }
    }

    let schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new(schema, columns).context("failed to build reshaped cube result")
}

fn output_column_spec(agg: &AggregateExpr) -> (String, DataType) {
    match agg.function {
        AggFunction::Count => {
            let name = if agg.column == "*" {
                "count(Int64(1))".to_owned()
            } else {
                format!("count({})", agg.column)
            };
            (name, DataType::Int64)
        }
        AggFunction::Sum => (format!("sum({})", agg.column), DataType::Int64),
        AggFunction::Min => (format!("min({})", agg.column), DataType::Int64),
        AggFunction::Max => (format!("max({})", agg.column), DataType::Int64),
        AggFunction::DistinctCountHll => (
            format!("distinctcounthll({})", agg.column),
            DataType::Binary,
        ),
    }
}

fn ensure_utf8(col: &dyn Array) -> Result<ArrayRef> {
    match col.data_type() {
        DataType::Utf8 => Ok(Arc::new(
            col.as_any()
                .downcast_ref::<StringArray>()
                .context("expected StringArray")?
                .clone(),
        )),
        DataType::Utf8View => {
            let view = col.as_string_view();
            let strings: Vec<&str> = (0..view.len()).map(|i| view.value(i)).collect();
            Ok(Arc::new(StringArray::from(strings)))
        }
        other => bail!("expected string column, got {other}"),
    }
}

fn build_empty_result(request: &AggregationRequest, state_schema: &Schema) -> RecordBatch {
    let mut fields = Vec::with_capacity(request.group_by.len() + request.aggregates.len());

    for gb in &request.group_by {
        fields.push(Field::new(gb, DataType::Utf8, true));
    }

    for (index, agg) in request.aggregates.iter().enumerate() {
        let (name, default_type) = output_column_spec(agg);
        let data_type = if matches!(
            agg.function,
            AggFunction::Count | AggFunction::DistinctCountHll
        ) {
            default_type
        } else {
            state_schema
                .field(request.group_by.len() + index)
                .data_type()
                .clone()
        };
        fields.push(Field::new(name, data_type, true));
    }

    RecordBatch::new_empty(Arc::new(Schema::new(fields)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compute_agg_mask_total() {
        let dims = vec!["country".to_owned(), "city".to_owned(), "device".to_owned()];
        let request = AggregationRequest {
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        assert_eq!(compute_agg_mask(&request, &dims), 7);
    }

    #[test]
    fn compute_agg_mask_group_by_country() {
        let dims = vec!["country".to_owned(), "city".to_owned(), "device".to_owned()];
        let request = AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        // country=bit0 cleared, city=bit1 set, device=bit2 set → 0b110 = 6
        assert_eq!(compute_agg_mask(&request, &dims), 6);
    }

    #[test]
    fn compute_agg_mask_with_predicate() {
        let dims = vec!["country".to_owned(), "city".to_owned(), "device".to_owned()];
        let request = AggregationRequest {
            group_by: vec!["device".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![crate::segment_query::EqualityPredicate {
                column: "country".to_owned(),
                value: "US".to_owned(),
            }],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        // country=bit0 cleared (predicate), city=bit1 set, device=bit2 cleared (group by) → 0b010 = 2
        assert_eq!(compute_agg_mask(&request, &dims), 2);
    }

    #[test]
    fn compute_agg_mask_full_detail() {
        let dims = vec!["country".to_owned(), "city".to_owned(), "device".to_owned()];
        let request = AggregationRequest {
            group_by: vec!["country".to_owned(), "city".to_owned(), "device".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "*".to_owned(),
                function: AggFunction::Count,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
        };

        assert_eq!(compute_agg_mask(&request, &dims), 0);
    }

    #[test]
    fn cube_metric_name_format() {
        assert_eq!(
            cube_metric_name("duration_ms", AggFunction::Sum),
            "duration_ms_SUM"
        );
        assert_eq!(cube_metric_name("*", AggFunction::Count), "*_COUNT");
        assert_eq!(cube_metric_name("revenue", AggFunction::Min), "revenue_MIN");
    }
}
