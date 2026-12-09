use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{ArrayRef, BinaryArray, Float64Array, Int64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;

use super::builder::{
    DOCS_PER_CHUNK, FileMetricReader, METRIC_TAG_BINARY, METRIC_TAG_FLOAT64, METRIC_TAG_INT64,
    MetricStore, StarTreeIndex,
};
use super::config::AggregationFunction;
use super::dictionary::STAR_VALUE;
use super::format::metric_column_name_for_spec;
use crate::hll::HyperLogLog;

// ─── Public types ────────────────────────────────────────────────────────

/// An equality predicate on a dimension: `dimension = value`.
///
/// The `value` field is the raw string value (not dictionary-encoded).
/// The querier will encode it using the dimension's dictionary at query time.
#[derive(Debug, Clone)]
pub struct DimensionPredicate {
    pub dimension: String,
    pub value: String,
}

/// A range predicate on a dimension for star-tree querying.
///
/// Bounds are string values that will be compared against the dimension's
/// sorted dictionary. The querier resolves these to a contiguous range
/// of dictionary IDs using binary search.
#[derive(Debug, Clone)]
pub struct DimensionRangePredicate {
    pub dimension: String,
    pub lower: Option<String>,
    pub lower_inclusive: bool,
    pub upper: Option<String>,
    pub upper_inclusive: bool,
}

/// An exclusion predicate on a dimension for star-tree querying.
///
/// Contains the raw string values to exclude. The querier resolves
/// these to a set of dict IDs and builds the "matching" set (all
/// dict IDs minus the excluded ones).
#[derive(Debug, Clone)]
pub struct DimensionExclusionPredicate {
    pub dimension: String,
    pub values: Vec<String>,
}

/// An inclusion predicate on a dimension: `dimension IN (v1, v2, ...)`.
///
/// Values are the text form of literals of the dimension's type; the
/// querier parses each once against the dimension's dictionary. A value that
/// is not in the dictionary matches nothing.
#[derive(Debug, Clone)]
pub struct DimensionInPredicate {
    pub dimension: String,
    pub values: Vec<String>,
}

/// Queries a deserialized [`StarTreeIndex`] using tree traversal to return
/// pre-computed aggregation results.
///
/// The querier walks the star-tree matching predicates against dimension
/// values, follows star nodes for non-filtered non-grouped dimensions,
/// and collects `aggregated_doc_id`s from terminal nodes. It then reads
/// pre-computed metric values from the `MetricStore` and decodes dimension
/// dictionaries back to string values in the output.
#[derive(Debug)]
pub struct StarTreeQuerier<'a> {
    index: &'a StarTreeIndex,
    count_proofs: Option<&'a HashSet<String>>,
}

impl<'a> StarTreeQuerier<'a> {
    /// Create a new querier wrapping the given star-tree index.
    pub const fn new(index: &'a StarTreeIndex) -> Self {
        Self {
            index,
            count_proofs: None,
        }
    }

    pub(crate) const fn with_count_proofs(
        index: &'a StarTreeIndex,
        proofs: &'a HashSet<String>,
    ) -> Self {
        Self {
            index,
            count_proofs: Some(proofs),
        }
    }

    /// Execute a query against the star-tree index.
    ///
    /// # Arguments
    ///
    /// - `predicates`: Equality filters on dimension columns (WHERE clauses).
    /// - `range_predicates`: Range filters on dimension columns.
    /// - `in_predicates`: Inclusion filters (IN) on dimension columns.
    /// - `exclusion_predicates`: Exclusion filters (NOT IN / !=) on dimension columns.
    /// - `group_by`: Dimension columns to group results by.
    /// - `agg_funcs`: `(column_name, function)` pairs specifying which
    ///   pre-computed metrics to extract. Each pair must match an entry in
    ///   the index's `metric_specs`.
    ///
    /// # Returns
    ///
    /// A `RecordBatch` with:
    /// - One column per `group_by` dimension, in the dimension's own Arrow type
    ///   (decoded from its dictionary)
    /// - One metric column per `agg_funcs` entry (Int64 or Float64)
    /// - If no `group_by`: a single row with just the metric columns
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - A predicate references a dimension not in the index
    /// - A predicate value is not found in the dimension's dictionary
    /// - A `group_by` dimension is not in the index
    /// - A requested `(column, function)` pair is not in the index's `metric_specs`
    #[allow(clippy::cast_sign_loss)]
    pub fn query(
        &self,
        predicates: &[DimensionPredicate],
        range_predicates: &[DimensionRangePredicate],
        in_predicates: &[DimensionInPredicate],
        exclusion_predicates: &[DimensionExclusionPredicate],
        group_by: &[String],
        agg_funcs: &[(String, AggregationFunction)],
    ) -> Result<RecordBatch> {
        anyhow::ensure!(
            agg_funcs.iter().all(|(column, function)| {
                self.index.supports_metric(column, *function)
                    || (*function == AggregationFunction::Count
                        && self
                            .count_proofs
                            .is_some_and(|proofs| proofs.contains(column)))
            }),
            "star-tree artifact has legacy COUNT(column) states; rebuild is required"
        );
        let t_total = std::time::Instant::now();
        let num_dimensions = self.index.dictionaries.len();

        // Every predicate on a dimension is combined into ONE constraint
        // (equality, else IN/exclusion set, else range) before traversal,
        // because traversal applies a single constraint per dimension.
        let Some(Constraints {
            equalities: resolved_predicates,
            ranges: resolved_ranges,
            sets: resolved_sets,
        }) = self.resolve_constraints(
            predicates,
            range_predicates,
            in_predicates,
            exclusion_predicates,
            num_dimensions,
        )?
        else {
            return self.empty_result(group_by, agg_funcs);
        };

        let resolved_group_by = self.resolve_group_by(group_by, num_dimensions)?;
        let resolved_metrics = self.resolve_metrics(agg_funcs)?;

        // Phase 1: traverse tree, collecting pre-aggregated row IDs and
        // leaf ranges. No per-row iteration for leaf nodes — just record
        // the (start, end) range with the key prefix from ancestor nodes.
        let t0 = std::time::Instant::now();
        let ctx = TraversalContext {
            predicates: &resolved_predicates,
            range_predicates: &resolved_ranges,
            set_predicates: &resolved_sets,
            group_by_dims: &resolved_group_by,
        };
        let mut collected = Vec::new();
        self.traverse_node(
            &ctx,
            0,
            &mut Vec::with_capacity(num_dimensions),
            &mut collected,
        )?;
        let traverse_us = t0.elapsed().as_micros();

        // Phase 2: process collected items into final output.
        let t0 = std::time::Instant::now();
        let result =
            self.aggregate_collected(&collected, &ctx, &resolved_group_by, &resolved_metrics)?;
        let agg_us = t0.elapsed().as_micros();

        let total_collected: usize = collected
            .iter()
            .map(|item| match item {
                CollectedItem::PreAggregated { .. } => 1,
                CollectedItem::LeafRange { start, end, .. } => (end - start) as usize,
            })
            .sum();

        tracing::debug!(
            target: "query_profile",
            traverse_us,
            agg_us,
            collected = total_collected,
            items = collected.len(),
            output_rows = result.num_rows(),
            total_us = t_total.elapsed().as_micros(),
            "star-tree querier traverse+agg"
        );

        Ok(result)
    }

    /// Resolve predicate dimension names to dimension indices and
    /// dictionary-encode the filter values.
    /// Returns `None` if any predicate value is absent from its dimension's
    /// dictionary — meaning zero rows can match in this segment.
    fn resolve_predicates(
        &self,
        predicates: &[DimensionPredicate],
        num_dimensions: usize,
    ) -> Result<Option<Vec<ResolvedPredicate>>> {
        let mut resolved = Vec::with_capacity(predicates.len());

        for pred in predicates {
            let dim_idx = self.find_dimension_index(&pred.dimension, num_dimensions)?;
            let Some(encoded_value) = self.index.dictionaries[dim_idx].lookup(&pred.value)? else {
                return Ok(None);
            };

            resolved.push(ResolvedPredicate {
                dimension_idx: dim_idx,
                encoded_value,
            });
        }

        Ok(Some(resolved))
    }

    /// Resolve range predicates to contiguous dictionary ID ranges using
    /// binary search on the sorted dimension dictionaries.
    ///
    /// Returns `None` if any range predicate resolves to an empty range (no
    /// values match), signalling the query is unsatisfiable.
    fn resolve_range_predicates(
        &self,
        range_predicates: &[DimensionRangePredicate],
        num_dimensions: usize,
    ) -> Result<Option<Vec<ResolvedRangePredicate>>> {
        let mut resolved = Vec::with_capacity(range_predicates.len());

        for rp in range_predicates {
            let dim_idx = self.find_dimension_index(&rp.dimension, num_dimensions)?;
            let dict = &self.index.dictionaries[dim_idx];

            let range = dict.resolve_range(
                rp.lower.as_deref().map(|v| (v, rp.lower_inclusive)),
                rp.upper.as_deref().map(|v| (v, rp.upper_inclusive)),
            )?;
            if range.is_empty() {
                return Ok(None);
            }

            resolved.push(ResolvedRangePredicate {
                dimension_idx: dim_idx,
                start_dict_id: i32::try_from(range.start)?,
                end_dict_id: i32::try_from(range.end)?,
            });
        }

        Ok(Some(resolved))
    }

    /// Resolve every predicate and combine those on the same dimension.
    /// `None` means no row can match.
    fn resolve_constraints(
        &self,
        predicates: &[DimensionPredicate],
        range_predicates: &[DimensionRangePredicate],
        in_predicates: &[DimensionInPredicate],
        exclusion_predicates: &[DimensionExclusionPredicate],
        num_dimensions: usize,
    ) -> Result<Option<Constraints>> {
        let Some(equalities) = self.resolve_predicates(predicates, num_dimensions)? else {
            return Ok(None);
        };
        let Some(ranges) = self.resolve_range_predicates(range_predicates, num_dimensions)? else {
            return Ok(None);
        };
        let sets =
            self.resolve_set_predicates(in_predicates, exclusion_predicates, num_dimensions)?;
        Ok(Constraints::combine(equalities, ranges, sets))
    }

    /// Resolve IN and exclusion predicates to sets of matching dict IDs.
    ///
    /// An IN predicate's set is the dict IDs of its values that exist in the
    /// dictionary. Predicates on the same dimension are merged by
    /// intersection (AND semantics), so IN and NOT IN on one dimension work.
    ///
    /// For each exclusion predicate, builds the set of excluded dict IDs
    /// from the dimension's dictionary, then computes the complement
    /// (all dict IDs minus excluded ones) as the "matching" set.
    /// Multiple predicates on the same dimension are merged by
    /// intersecting their matching sets (AND semantics).
    fn resolve_set_predicates(
        &self,
        in_predicates: &[DimensionInPredicate],
        exclusions: &[DimensionExclusionPredicate],
        num_dimensions: usize,
    ) -> Result<Vec<ResolvedSetPredicate>> {
        let mut by_dim: HashMap<usize, HashSet<i32>> = HashMap::new();

        for ip in in_predicates {
            let dim_idx = self.find_dimension_index(&ip.dimension, num_dimensions)?;
            let dict = &self.index.dictionaries[dim_idx];
            let matching = dict_ids(dict, &ip.values)?;
            by_dim
                .entry(dim_idx)
                .and_modify(|existing| {
                    *existing = existing.intersection(&matching).copied().collect();
                })
                .or_insert(matching);
        }

        for ep in exclusions {
            let dim_idx = self.find_dimension_index(&ep.dimension, num_dimensions)?;
            let dict = &self.index.dictionaries[dim_idx];

            let excluded_ids = dict_ids(dict, &ep.values)?;
            let matching: HashSet<i32> = (0..i32::try_from(dict.len())?)
                .filter(|id| !excluded_ids.contains(id))
                .collect();

            by_dim
                .entry(dim_idx)
                .and_modify(|existing| {
                    *existing = existing.intersection(&matching).copied().collect();
                })
                .or_insert(matching);
        }

        Ok(by_dim
            .into_iter()
            .map(|(dimension_idx, matching_dict_ids)| ResolvedSetPredicate {
                dimension_idx,
                matching_dict_ids,
            })
            .collect())
    }

    /// Resolve group-by dimension names to dimension indices.
    /// Build an empty `RecordBatch` with the correct output schema.
    /// Used when a predicate value is absent from the dictionary.
    fn empty_result(
        &self,
        group_by: &[String],
        agg_funcs: &[(String, AggregationFunction)],
    ) -> Result<RecordBatch> {
        let num_dimensions = self.index.dictionaries.len();
        let resolved_group_by = self.resolve_group_by(group_by, num_dimensions)?;
        let resolved_metrics = self.resolve_metrics(agg_funcs)?;
        self.build_single_row_output(&[], &resolved_group_by, &resolved_metrics)
    }

    fn resolve_group_by(&self, group_by: &[String], num_dimensions: usize) -> Result<Vec<usize>> {
        group_by
            .iter()
            .map(|dim_name| self.find_dimension_index(dim_name, num_dimensions))
            .collect()
    }

    /// Resolve requested `(column, function)` pairs to metric column indices
    /// and their data types.
    fn resolve_metrics(
        &self,
        agg_funcs: &[(String, AggregationFunction)],
    ) -> Result<Vec<ResolvedMetric>> {
        agg_funcs
            .iter()
            .map(|(col_name, func)| {
                let metric_offset = self
                    .index
                    .metric_specs
                    .iter()
                    .position(|(spec_col, spec_func)| spec_col == col_name && *spec_func == *func)
                    .with_context(|| {
                        format!(
                            "requested metric ({col_name}, {func:?}) not found in index metric_specs"
                        )
                    })?;

                // Determine data type from the metric store.
                let data_type = self.metric_data_type(metric_offset)?;

                Ok(ResolvedMetric {
                    metric_col_idx: metric_offset,
                    data_type,
                    function: *func,
                    col_name: col_name.clone(),
                })
            })
            .collect()
    }

    /// Determine the data type of a metric column by index.
    fn metric_data_type(&self, metric_col_idx: usize) -> Result<DataType> {
        match &self.index.metric_store {
            MetricStore::InMemory(im) => {
                match im.columns[metric_col_idx]
                    .first()
                    .context("empty metric column")?
                {
                    super::builder::MetricValue::Int64(_) => Ok(DataType::Int64),
                    super::builder::MetricValue::Float64(_) => Ok(DataType::Float64),
                    super::builder::MetricValue::Binary(_) => Ok(DataType::Binary),
                }
            }
            MetricStore::File(fr) => match fr.columns[metric_col_idx].tag {
                METRIC_TAG_INT64 => Ok(DataType::Int64),
                METRIC_TAG_FLOAT64 => Ok(DataType::Float64),
                METRIC_TAG_BINARY => Ok(DataType::Binary),
                other => bail!("unknown metric tag: {other}"),
            },
        }
    }

    /// Find the dimension index for a given dimension name.
    fn find_dimension_index(&self, dim_name: &str, num_dimensions: usize) -> Result<usize> {
        (0..num_dimensions)
            .find(|&i| self.index.dictionaries[i].column_name() == dim_name)
            .with_context(|| format!("dimension '{dim_name}' not found in star-tree index"))
    }

    /// Handle traversal for a dimension with a range predicate: visit only
    /// children whose dict ID falls in `[start, end)`. Uses the star node
    /// when the range covers all non-star children (Pinot optimization).
    #[allow(clippy::too_many_arguments)]
    fn traverse_range_children(
        &self,
        ctx: &TraversalContext<'_>,
        range: &ResolvedRangePredicate,
        first_child: usize,
        last_child: usize,
        is_group_by: bool,
        dim_values_so_far: &mut Vec<i32>,
        collected: &mut Vec<CollectedItem>,
    ) -> Result<()> {
        let non_star_count = (first_child..last_child)
            .filter(|&idx| self.index.nodes[idx].dimension_value != STAR_VALUE)
            .count();
        let matching_count = (first_child..last_child)
            .filter(|&idx| {
                let dv = self.index.nodes[idx].dimension_value;
                dv != STAR_VALUE && dv >= range.start_dict_id && dv < range.end_dict_id
            })
            .count();

        // If range covers all non-star children, use star node (Pinot optimization).
        if matching_count == non_star_count && non_star_count > 0 && !is_group_by {
            let star_idx = (first_child..last_child)
                .find(|&idx| self.index.nodes[idx].dimension_value == STAR_VALUE);
            if let Some(star) = star_idx {
                self.traverse_node(ctx, star, dim_values_so_far, collected)?;
                return Ok(());
            }
        }

        for idx in first_child..last_child {
            let child = &self.index.nodes[idx];
            if child.dimension_value == STAR_VALUE {
                continue;
            }
            if child.dimension_value >= range.start_dict_id
                && child.dimension_value < range.end_dict_id
            {
                if is_group_by {
                    dim_values_so_far.push(child.dimension_value);
                }
                self.traverse_node(ctx, idx, dim_values_so_far, collected)?;
                if is_group_by {
                    dim_values_so_far.pop();
                }
            }
        }
        Ok(())
    }

    /// Recursively traverse the star-tree, collecting pre-aggregated row
    /// IDs and leaf ranges. For leaf nodes with remaining group-by or
    /// predicate dimensions, records the range `[start_doc_id, end_doc_id)`
    /// instead of iterating per row.
    #[allow(clippy::too_many_lines)]
    fn traverse_node(
        &self,
        ctx: &TraversalContext<'_>,
        node_idx: usize,
        dim_values_so_far: &mut Vec<i32>,
        collected: &mut Vec<CollectedItem>,
    ) -> Result<()> {
        let node = &self.index.nodes[node_idx];

        if node.first_child_id == -1 {
            // Leaf node: check if group-by or predicate dimensions remain
            // unprocessed (the tree didn't split deep enough).
            #[allow(clippy::cast_sign_loss)]
            let next_dim = if node.dimension_id < 0 {
                0
            } else {
                (node.dimension_id as usize) + 1
            };

            let has_remaining = ctx.group_by_dims.iter().any(|&d| d >= next_dim)
                || ctx.predicates.iter().any(|p| p.dimension_idx >= next_dim)
                || ctx
                    .range_predicates
                    .iter()
                    .any(|rp| rp.dimension_idx >= next_dim)
                || ctx
                    .set_predicates
                    .iter()
                    .any(|ep| ep.dimension_idx >= next_dim);

            if has_remaining {
                collected.push(CollectedItem::LeafRange {
                    start: node.start_doc_id,
                    end: node.end_doc_id,
                    key_prefix: dim_values_so_far.clone(),
                    next_dim,
                });
            } else {
                collected.push(CollectedItem::PreAggregated {
                    row_id: node.aggregated_doc_id,
                    group_key: dim_values_so_far.clone(),
                });
            }
            return Ok(());
        }

        #[allow(clippy::cast_sign_loss)]
        let first_child = node.first_child_id as usize;
        #[allow(clippy::cast_sign_loss)]
        let last_child = node.last_child_id as usize;

        let child_dim_id = self.index.nodes[first_child].dimension_id;
        #[allow(clippy::cast_sign_loss)]
        let child_dim_level = child_dim_id as usize;

        // Early exit: all group-by and predicate dimensions are already
        // resolved (above child_dim_level). Use this node's pre-aggregated
        // value instead of descending through star nodes to the leaves.
        let all_resolved = ctx.group_by_dims.iter().all(|&d| d < child_dim_level)
            && ctx
                .predicates
                .iter()
                .all(|p| p.dimension_idx < child_dim_level)
            && ctx
                .range_predicates
                .iter()
                .all(|rp| rp.dimension_idx < child_dim_level)
            && ctx
                .set_predicates
                .iter()
                .all(|ep| ep.dimension_idx < child_dim_level);
        if all_resolved {
            collected.push(CollectedItem::PreAggregated {
                row_id: node.aggregated_doc_id,
                group_key: dim_values_so_far.clone(),
            });
            return Ok(());
        }

        let predicate_for_dim = ctx
            .predicates
            .iter()
            .find(|p| p.dimension_idx == child_dim_level);
        let range_for_dim = ctx
            .range_predicates
            .iter()
            .find(|rp| rp.dimension_idx == child_dim_level);
        let exclusion_for_dim = ctx
            .set_predicates
            .iter()
            .find(|ep| ep.dimension_idx == child_dim_level);
        let is_group_by = ctx.group_by_dims.contains(&child_dim_level);

        if let Some(pred) = predicate_for_dim {
            // Equality predicate — existing logic.
            for idx in first_child..last_child {
                let child = &self.index.nodes[idx];
                if child.dimension_value == pred.encoded_value {
                    if is_group_by {
                        dim_values_so_far.push(child.dimension_value);
                    }
                    self.traverse_node(ctx, idx, dim_values_so_far, collected)?;
                    if is_group_by {
                        dim_values_so_far.pop();
                    }
                    return Ok(());
                }
            }
        } else if let Some(range) = range_for_dim {
            self.traverse_range_children(
                ctx,
                range,
                first_child,
                last_child,
                is_group_by,
                dim_values_so_far,
                collected,
            )?;
        } else if let Some(exclusion) = exclusion_for_dim {
            // Exclusion: visit children whose dict ID is in the matching set.
            // Skip star nodes — they aggregate across ALL values including
            // excluded ones.
            for idx in first_child..last_child {
                let child = &self.index.nodes[idx];
                if child.dimension_value == STAR_VALUE {
                    continue;
                }
                if exclusion.matching_dict_ids.contains(&child.dimension_value) {
                    if is_group_by {
                        dim_values_so_far.push(child.dimension_value);
                    }
                    self.traverse_node(ctx, idx, dim_values_so_far, collected)?;
                    if is_group_by {
                        dim_values_so_far.pop();
                    }
                }
            }
        } else if is_group_by {
            // No predicate, is group-by — existing logic.
            for idx in first_child..last_child {
                let child = &self.index.nodes[idx];
                if child.dimension_value == STAR_VALUE {
                    continue;
                }
                dim_values_so_far.push(child.dimension_value);
                self.traverse_node(ctx, idx, dim_values_so_far, collected)?;
                dim_values_so_far.pop();
            }
        } else {
            // No predicate or group-by on the current child dimension.
            //
            // Pinot's rule (StarTreeFilterOperator line 276-278): only
            // skip the star node when the IMMEDIATE child dimension has a
            // predicate or group-by. Star nodes aggregate across their
            // dimension, but their subtree still has properly split
            // children at deeper levels — group-by and predicates on
            // deeper dimensions are handled correctly by recursion.
            //
            // NOTE: the previous check used `> child_dim_level` (any
            // remaining column below), which was overly conservative and
            // caused the traversal to fan out across all values of
            // intermediate dimensions (e.g. all tenants × all dates for
            // GROUP BY hour). Pinot uses `.contains(childDimension)` —
            // only the immediate child, not deeper ones.
            let child_dim_has_remaining = ctx
                .predicates
                .iter()
                .any(|p| p.dimension_idx == child_dim_level)
                || ctx
                    .range_predicates
                    .iter()
                    .any(|rp| rp.dimension_idx == child_dim_level)
                || ctx
                    .set_predicates
                    .iter()
                    .any(|ep| ep.dimension_idx == child_dim_level)
                || ctx.group_by_dims.contains(&child_dim_level);

            if child_dim_has_remaining {
                // Child dimension needs filtering or grouping — iterate
                // all non-star children to preserve per-value scoping.
                for idx in first_child..last_child {
                    let child = &self.index.nodes[idx];
                    if child.dimension_value == STAR_VALUE {
                        continue;
                    }
                    self.traverse_node(ctx, idx, dim_values_so_far, collected)?;
                }
            } else {
                // All predicates and group-by are resolved above this level.
                // Safe to use the star node (or single child).
                let star_idx = (first_child..last_child)
                    .find(|&idx| self.index.nodes[idx].dimension_value == STAR_VALUE);

                if let Some(star) = star_idx {
                    self.traverse_node(ctx, star, dim_values_so_far, collected)?;
                } else if last_child - first_child == 1 {
                    self.traverse_node(ctx, first_child, dim_values_so_far, collected)?;
                } else {
                    // Multiple non-star children, no star node, nothing
                    // remaining — use each child's aggregated doc.
                    for idx in first_child..last_child {
                        self.traverse_node(ctx, idx, dim_values_so_far, collected)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Process all collected items (pre-aggregated rows + leaf ranges) into
    /// a final `RecordBatch`. Uses inline aggregation with packed integer
    /// keys — no per-row heap allocation.
    #[allow(clippy::cast_sign_loss)]
    fn aggregate_collected(
        &self,
        collected: &[CollectedItem],
        ctx: &TraversalContext<'_>,
        resolved_group_by: &[usize],
        resolved_metrics: &[ResolvedMetric],
    ) -> Result<RecordBatch> {
        if collected.is_empty() {
            return self.build_single_row_output(&[], resolved_group_by, resolved_metrics);
        }

        // Fast path: all items are pre-aggregated with unique keys.
        let has_leaf_ranges = collected
            .iter()
            .any(|item| matches!(item, CollectedItem::LeafRange { .. }));

        if !has_leaf_ranges {
            let pre_agg: Vec<(i32, &[i32])> = collected
                .iter()
                .map(|item| match item {
                    CollectedItem::PreAggregated { row_id, group_key } => {
                        (*row_id, group_key.as_slice())
                    }
                    CollectedItem::LeafRange { .. } => unreachable!(),
                })
                .collect();

            let all_unique = pre_agg.len() <= 1 || pre_agg.windows(2).all(|w| w[0].1 != w[1].1);

            if all_unique {
                return self.build_output_from_rows(&pre_agg, resolved_group_by, resolved_metrics);
            }
        }

        // General path: inline aggregation with packed integer keys.
        // Inline aggregation: accumulate metrics directly per group.
        //
        // Chunk-sweep optimization: pre-aggregated items are grouped by
        // chunk index and metric chunks are fetched once per chunk, then
        // values read directly from the buffer. This turns N per-item
        // Mutex acquisitions into ~N/DOCS_PER_CHUNK chunk fetches.
        let metric_tags: Vec<u8> = resolved_metrics
            .iter()
            .map(|rm| self.index.metric_store.metric_tag(rm.metric_col_idx))
            .collect::<Result<_>>()?;

        let mut groups: HashMap<u128, GroupAccumulator> = HashMap::new();

        // Separate pre-aggregated items from leaf ranges.
        let mut pre_agg_items: Vec<(i32, Vec<i32>)> = Vec::new();
        let mut leaf_ranges: Vec<(i32, i32, Vec<i32>, usize)> = Vec::new();

        for item in collected {
            match item {
                CollectedItem::PreAggregated { row_id, group_key } => {
                    pre_agg_items.push((*row_id, group_key.clone()));
                }
                CollectedItem::LeafRange {
                    start,
                    end,
                    key_prefix,
                    next_dim,
                } => {
                    leaf_ranges.push((*start, *end, key_prefix.clone(), *next_dim));
                }
            }
        }

        // Process pre-aggregated items with chunk-sweep: sort by row_id so
        // items in the same chunk are adjacent, then fetch each chunk once.
        if !pre_agg_items.is_empty() {
            pre_agg_items.sort_unstable_by_key(|(row_id, _)| *row_id);

            let mut chunk_idx = usize::MAX;
            let mut metric_chunks: Vec<Arc<[u8]>> = Vec::new();

            for (row_id, group_key) in &pre_agg_items {
                #[allow(clippy::cast_sign_loss)]
                let doc = *row_id as usize;
                let this_chunk = doc / DOCS_PER_CHUNK;

                if this_chunk != chunk_idx {
                    chunk_idx = this_chunk;
                    metric_chunks = resolved_metrics
                        .iter()
                        .map(|rm| {
                            self.index
                                .metric_store
                                .get_chunk(rm.metric_col_idx, chunk_idx)
                        })
                        .collect::<Result<_>>()?;
                }

                let packed = pack_key(group_key);
                let acc = groups.entry(packed).or_insert_with(|| {
                    GroupAccumulator::new(group_key.clone(), resolved_metrics.len())
                });
                let doc_in_chunk = doc % DOCS_PER_CHUNK;
                acc.add_row_from_chunks(
                    doc_in_chunk,
                    &metric_chunks,
                    &metric_tags,
                    resolved_metrics,
                )?;
            }
        }

        // Process leaf ranges (already chunk-sweep optimized).
        for (start, end, key_prefix, next_dim) in &leaf_ranges {
            self.process_leaf_range(
                *start,
                *end,
                key_prefix,
                *next_dim,
                ctx,
                resolved_group_by,
                resolved_metrics,
                &mut groups,
            )?;
        }

        self.build_output_from_accumulators(&groups, resolved_group_by, resolved_metrics)
    }

    /// Process a single `LeafRange` item by sweeping docs chunk-by-chunk.
    ///
    /// Instead of calling `store.read_*(col, doc_id)` per doc per metric
    /// (which locks the cache and fetches the chunk on each call), this
    /// method groups the doc range by chunk index, fetches each metric
    /// column's chunk once, and reads values directly from the buffer.
    #[allow(clippy::too_many_arguments, clippy::cast_sign_loss)]
    fn process_leaf_range(
        &self,
        start: i32,
        end: i32,
        key_prefix: &[i32],
        next_dim: usize,
        ctx: &TraversalContext<'_>,
        resolved_group_by: &[usize],
        resolved_metrics: &[ResolvedMetric],
        groups: &mut HashMap<u128, GroupAccumulator>,
    ) -> Result<()> {
        let remaining_preds: Vec<&ResolvedPredicate> = ctx
            .predicates
            .iter()
            .filter(|p| p.dimension_idx >= next_dim)
            .collect();

        let remaining_ranges: Vec<&ResolvedRangePredicate> = ctx
            .range_predicates
            .iter()
            .filter(|rp| rp.dimension_idx >= next_dim)
            .collect();

        let remaining_exclusions: Vec<&ResolvedSetPredicate> = ctx
            .set_predicates
            .iter()
            .filter(|ep| ep.dimension_idx >= next_dim)
            .collect();

        let remaining_gb_indices: Vec<usize> = resolved_group_by
            .iter()
            .enumerate()
            .filter(|&(_, &dim_idx)| dim_idx >= next_dim)
            .map(|(pos, _)| pos)
            .collect();

        let prefix_gb_count = resolved_group_by.len() - remaining_gb_indices.len();

        let range_start = start as usize;
        let range_end = end as usize;

        if range_start >= range_end {
            return Ok(());
        }

        // Pre-resolve metric tags so we don't look them up per chunk.
        let metric_tags: Vec<u8> = resolved_metrics
            .iter()
            .map(|rm| self.index.metric_store.metric_tag(rm.metric_col_idx))
            .collect::<Result<_>>()?;

        // Group docs by chunk index and sweep each chunk.
        let first_chunk = range_start / DOCS_PER_CHUNK;
        let last_chunk = (range_end - 1) / DOCS_PER_CHUNK;

        for chunk_idx in first_chunk..=last_chunk {
            // Fetch each metric column's chunk once.
            let metric_chunks: Vec<Arc<[u8]>> = resolved_metrics
                .iter()
                .map(|rm| {
                    self.index
                        .metric_store
                        .get_chunk(rm.metric_col_idx, chunk_idx)
                })
                .collect::<Result<_>>()?;

            // Determine the doc range within this chunk.
            let chunk_start = chunk_idx * DOCS_PER_CHUNK;
            let chunk_end = (chunk_idx + 1) * DOCS_PER_CHUNK;
            let scan_start = range_start.max(chunk_start);
            let scan_end = range_end.min(chunk_end);

            for row in scan_start..scan_end {
                // Check equality predicates using dim_columns.
                if remaining_preds
                    .iter()
                    .any(|p| self.index.dim_columns[p.dimension_idx].value(row) != p.encoded_value)
                {
                    continue;
                }
                // Check range predicates.
                if remaining_ranges.iter().any(|rp| {
                    let v = self.index.dim_columns[rp.dimension_idx].value(row);
                    v < rp.start_dict_id || v >= rp.end_dict_id
                }) {
                    continue;
                }
                // Check exclusion predicates.
                if remaining_exclusions.iter().any(|ep| {
                    let v = self.index.dim_columns[ep.dimension_idx].value(row);
                    !ep.matching_dict_ids.contains(&v)
                }) {
                    continue;
                }

                // Build packed key inline.
                let packed = pack_key_inline(
                    &key_prefix[..prefix_gb_count],
                    &remaining_gb_indices,
                    resolved_group_by,
                    row,
                    &self.index.dim_columns,
                );

                let acc = groups.entry(packed).or_insert_with(|| {
                    let mut key = Vec::with_capacity(resolved_group_by.len());
                    key.extend_from_slice(&key_prefix[..prefix_gb_count]);
                    for &gb_pos in &remaining_gb_indices {
                        let dim_idx = resolved_group_by[gb_pos];
                        key.push(self.index.dim_columns[dim_idx].value(row));
                    }
                    GroupAccumulator::new(key, resolved_metrics.len())
                });

                let doc_in_chunk = row % DOCS_PER_CHUNK;
                acc.add_row_from_chunks(
                    doc_in_chunk,
                    &metric_chunks,
                    &metric_tags,
                    resolved_metrics,
                )?;
            }
        }
        Ok(())
    }

    /// Build output `RecordBatch` from accumulated groups.
    #[allow(clippy::cast_sign_loss)]
    fn build_output_from_accumulators(
        &self,
        groups: &HashMap<u128, GroupAccumulator>,
        resolved_group_by: &[usize],
        resolved_metrics: &[ResolvedMetric],
    ) -> Result<RecordBatch> {
        if groups.is_empty() {
            return self.build_single_row_output(&[], resolved_group_by, resolved_metrics);
        }

        let mut sorted_groups: Vec<&GroupAccumulator> = groups.values().collect();
        sorted_groups.sort_by(|a, b| a.dim_key.cmp(&b.dim_key));

        let mut fields: Vec<Field> =
            Vec::with_capacity(resolved_group_by.len() + resolved_metrics.len());
        let mut columns: Vec<ArrayRef> =
            Vec::with_capacity(resolved_group_by.len() + resolved_metrics.len());

        for (key_pos, &dim_idx) in resolved_group_by.iter().enumerate() {
            let dict = &self.index.dictionaries[dim_idx];
            fields.push(Field::new(
                dict.column_name(),
                dict.data_type(),
                dict.has_null(),
            ));
            columns.push(dict.decode_array(sorted_groups.iter().map(|acc| acc.dim_key[key_pos]))?);
        }

        for (m_idx, rm) in resolved_metrics.iter().enumerate() {
            let field_name = metric_column_name_for_spec(&rm.col_name, rm.function);
            fields.push(Field::new(&field_name, rm.data_type.clone(), false));

            let array: ArrayRef = match rm.data_type {
                DataType::Int64 => {
                    let values: Vec<i64> = sorted_groups
                        .iter()
                        .map(|acc| acc.i64_values[m_idx])
                        .collect();
                    Arc::new(Int64Array::from(values))
                }
                DataType::Float64 => {
                    let values: Vec<f64> = sorted_groups
                        .iter()
                        .map(|acc| acc.f64_values[m_idx])
                        .collect();
                    Arc::new(Float64Array::from(values))
                }
                DataType::Binary => {
                    let values: Vec<Vec<u8>> = sorted_groups
                        .iter()
                        .map(|acc| {
                            acc.hll_values[m_idx].as_ref().map_or_else(
                                || HyperLogLog::new(crate::hll::DEFAULT_LOG2M).serialize(),
                                HyperLogLog::serialize,
                            )
                        })
                        .collect();
                    let refs: Vec<&[u8]> = values.iter().map(Vec::as_slice).collect();
                    Arc::new(BinaryArray::from(refs))
                }
                ref other => bail!("unexpected metric data type: {other}"),
            };
            columns.push(array);
        }

        let schema = Arc::new(Schema::new(fields));
        RecordBatch::try_new(schema, columns)
            .context("failed to construct query output RecordBatch")
    }

    /// Build output directly from a list of `(row_id, group_key)` pairs
    /// where every key is unique (no grouping needed).
    #[allow(clippy::cast_sign_loss)]
    fn build_output_from_rows(
        &self,
        rows: &[(i32, &[i32])],
        resolved_group_by: &[usize],
        resolved_metrics: &[ResolvedMetric],
    ) -> Result<RecordBatch> {
        let mut fields: Vec<Field> =
            Vec::with_capacity(resolved_group_by.len() + resolved_metrics.len());
        let mut columns: Vec<ArrayRef> =
            Vec::with_capacity(resolved_group_by.len() + resolved_metrics.len());

        for (key_pos, &dim_idx) in resolved_group_by.iter().enumerate() {
            let dict = &self.index.dictionaries[dim_idx];
            fields.push(Field::new(
                dict.column_name(),
                dict.data_type(),
                dict.has_null(),
            ));
            columns.push(dict.decode_array(rows.iter().map(|&(_, key)| key[key_pos]))?);
        }

        for rm in resolved_metrics {
            let field_name = metric_column_name_for_spec(&rm.col_name, rm.function);
            fields.push(Field::new(&field_name, rm.data_type.clone(), false));

            let array: ArrayRef = match rm.data_type {
                DataType::Int64 => {
                    let values: Vec<i64> = rows
                        .iter()
                        .map(|&(row_id, _)| {
                            self.index
                                .metric_store
                                .read_i64(rm.metric_col_idx, row_id as usize)
                                .expect("read i64 metric")
                        })
                        .collect();
                    Arc::new(Int64Array::from(values))
                }
                DataType::Float64 => {
                    let values: Vec<f64> = rows
                        .iter()
                        .map(|&(row_id, _)| {
                            self.index
                                .metric_store
                                .read_f64(rm.metric_col_idx, row_id as usize)
                                .expect("read f64 metric")
                        })
                        .collect();
                    Arc::new(Float64Array::from(values))
                }
                DataType::Binary => {
                    let values: Vec<Vec<u8>> = rows
                        .iter()
                        .map(|&(row_id, _)| {
                            self.index
                                .metric_store
                                .read_bytes(rm.metric_col_idx, row_id as usize)
                                .expect("read binary metric")
                        })
                        .collect();
                    let refs: Vec<&[u8]> = values.iter().map(Vec::as_slice).collect();
                    Arc::new(BinaryArray::from(refs))
                }
                ref other => bail!("unexpected metric data type: {other}"),
            };
            columns.push(array);
        }

        let schema = Arc::new(Schema::new(fields));
        RecordBatch::try_new(schema, columns)
            .context("failed to construct query output RecordBatch")
    }

    /// Build an empty or single-row output (used for empty results).
    #[allow(clippy::cast_sign_loss)]
    fn build_single_row_output(
        &self,
        rows: &[(i32, &[i32])],
        resolved_group_by: &[usize],
        resolved_metrics: &[ResolvedMetric],
    ) -> Result<RecordBatch> {
        self.build_output_from_rows(rows, resolved_group_by, resolved_metrics)
    }
}

// ─── Key packing ────────────────────────────────────────────────────────

/// Pack a slice of `i32` dimension values into a `u128` for `HashMap` key.
/// Supports up to 4 dimensions (32 bits each). For >4 dims, the extra
/// values are truncated — collisions are resolved by storing the full
/// key in the accumulator.
fn pack_key(values: &[i32]) -> u128 {
    let mut packed: u128 = 0;
    for (i, &v) in values.iter().take(4).enumerate() {
        #[allow(clippy::cast_sign_loss)]
        let bits = u128::from(v as u32);
        packed |= bits << (i * 32);
    }
    packed
}

/// Pack a key inline from a prefix and remaining dimension values read
/// from `BitPackedColumn`s.
fn pack_key_inline(
    prefix: &[i32],
    remaining_gb_indices: &[usize],
    resolved_group_by: &[usize],
    row: usize,
    dim_columns: &[super::builder::BitPackedColumn],
) -> u128 {
    let mut packed: u128 = 0;
    let mut slot = 0;
    for &v in prefix {
        if slot < 4 {
            #[allow(clippy::cast_sign_loss)]
            let bits = u128::from(v as u32);
            packed |= bits << (slot * 32);
        }
        slot += 1;
    }
    for &gb_pos in remaining_gb_indices {
        if slot < 4 {
            let dim_idx = resolved_group_by[gb_pos];
            #[allow(clippy::cast_sign_loss)]
            let bits = u128::from(dim_columns[dim_idx].value(row) as u32);
            packed |= bits << (slot * 32);
        }
        slot += 1;
    }
    packed
}

// ─── Inline accumulation ───────────────────────────────────────────────

struct GroupAccumulator {
    dim_key: Vec<i32>,
    i64_values: Vec<i64>,
    f64_values: Vec<f64>,
    hll_values: Vec<Option<HyperLogLog>>,
    initialized: bool,
}

impl GroupAccumulator {
    fn new(dim_key: Vec<i32>, num_metrics: usize) -> Self {
        Self {
            dim_key,
            i64_values: vec![0; num_metrics],
            f64_values: vec![0.0; num_metrics],
            hll_values: vec![None; num_metrics],
            initialized: false,
        }
    }

    /// Accumulate metrics from pre-fetched chunk buffers. This avoids
    /// per-row cache lookups by reading values directly from the chunk.
    fn add_row_from_chunks(
        &mut self,
        doc_in_chunk: usize,
        metric_chunks: &[Arc<[u8]>],
        metric_tags: &[u8],
        metrics: &[ResolvedMetric],
    ) -> Result<()> {
        for (i, rm) in metrics.iter().enumerate() {
            let chunk = &metric_chunks[i];
            match metric_tags[i] {
                METRIC_TAG_INT64 => {
                    let v = FileMetricReader::read_i64_from_chunk(chunk, doc_in_chunk)?;
                    self.accumulate_i64(i, v, rm.function);
                }
                METRIC_TAG_FLOAT64 => {
                    let v = FileMetricReader::read_f64_from_chunk(chunk, doc_in_chunk)?;
                    self.accumulate_f64(i, v, rm.function);
                }
                METRIC_TAG_BINARY => {
                    let bytes = FileMetricReader::read_bytes_from_chunk(chunk, doc_in_chunk)?;
                    self.accumulate_binary(i, bytes);
                }
                _ => {}
            }
        }
        self.initialized = true;
        Ok(())
    }

    /// Accumulate an i64 value for metric slot `i`.
    fn accumulate_i64(&mut self, i: usize, v: i64, function: AggregationFunction) {
        if self.initialized {
            match function {
                AggregationFunction::Sum | AggregationFunction::Count => {
                    self.i64_values[i] += v;
                }
                AggregationFunction::Min => {
                    self.i64_values[i] = self.i64_values[i].min(v);
                }
                AggregationFunction::Max => {
                    self.i64_values[i] = self.i64_values[i].max(v);
                }
                AggregationFunction::DistinctCountHll => {}
            }
        } else {
            self.i64_values[i] = v;
        }
    }

    /// Accumulate an f64 value for metric slot `i`.
    fn accumulate_f64(&mut self, i: usize, v: f64, function: AggregationFunction) {
        if self.initialized {
            match function {
                AggregationFunction::Sum | AggregationFunction::Count => {
                    self.f64_values[i] += v;
                }
                AggregationFunction::Min => {
                    self.f64_values[i] = self.f64_values[i].min(v);
                }
                AggregationFunction::Max => {
                    self.f64_values[i] = self.f64_values[i].max(v);
                }
                AggregationFunction::DistinctCountHll => {}
            }
        } else {
            self.f64_values[i] = v;
        }
    }

    /// Accumulate a binary (HLL sketch) value for metric slot `i`.
    fn accumulate_binary(&mut self, i: usize, bytes: &[u8]) {
        if let Ok(sketch) = HyperLogLog::deserialize(bytes) {
            match self.hll_values[i] {
                Some(ref mut m) => {
                    let _ = m.merge(&sketch);
                }
                None => self.hll_values[i] = Some(sketch),
            }
        }
    }
}

// ─── Internal types ──────────────────────────────────────────────────────

/// Immutable context for tree traversal, avoiding parameter threading.
struct TraversalContext<'a> {
    predicates: &'a [ResolvedPredicate],
    range_predicates: &'a [ResolvedRangePredicate],
    set_predicates: &'a [ResolvedSetPredicate],
    group_by_dims: &'a [usize],
}

/// The IDs of the literals that are in the dictionary. A literal that is
/// well-formed but absent matches nothing; a malformed one is an error.
fn dict_ids(
    dict: &super::dictionary::DimensionDictionary,
    values: &[String],
) -> Result<HashSet<i32>> {
    let mut ids = HashSet::with_capacity(values.len());
    for value in values {
        if let Some(id) = dict.lookup(value)? {
            ids.insert(id);
        }
    }
    Ok(ids)
}

/// A query's constraints after combining all predicates on each dimension:
/// every dimension has at most one equality, range or set.
struct Constraints {
    equalities: Vec<ResolvedPredicate>,
    ranges: Vec<ResolvedRangePredicate>,
    sets: Vec<ResolvedSetPredicate>,
}

impl Constraints {
    /// Intersect everything said about each dimension: an equality must lie
    /// in the dimension's range and set; a set is narrowed to the range; with
    /// neither, the (intersected) range stands alone. `None` if some dimension
    /// ends up with no matching ID.
    fn combine(
        equalities: Vec<ResolvedPredicate>,
        ranges: Vec<ResolvedRangePredicate>,
        sets: Vec<ResolvedSetPredicate>,
    ) -> Option<Self> {
        #[derive(Default)]
        struct PerDimension {
            equality: Option<i32>,
            range: Option<(i32, i32)>,
            set: Option<HashSet<i32>>,
        }
        let mut by_dim: std::collections::BTreeMap<usize, PerDimension> =
            std::collections::BTreeMap::new();

        for eq in equalities {
            let slot = by_dim.entry(eq.dimension_idx).or_default();
            if slot
                .equality
                .is_some_and(|existing| existing != eq.encoded_value)
            {
                return None;
            }
            slot.equality = Some(eq.encoded_value);
        }
        for range in ranges {
            let slot = by_dim.entry(range.dimension_idx).or_default();
            let (start, end) = slot
                .range
                .map_or((range.start_dict_id, range.end_dict_id), |(start, end)| {
                    (start.max(range.start_dict_id), end.min(range.end_dict_id))
                });
            if start >= end {
                return None;
            }
            slot.range = Some((start, end));
        }
        for set in sets {
            let slot = by_dim.entry(set.dimension_idx).or_default();
            slot.set = Some(match slot.set.take() {
                None => set.matching_dict_ids,
                Some(existing) => existing
                    .intersection(&set.matching_dict_ids)
                    .copied()
                    .collect(),
            });
        }

        let mut combined = Self {
            equalities: Vec::new(),
            ranges: Vec::new(),
            sets: Vec::new(),
        };
        for (dimension_idx, slot) in by_dim {
            let in_range = |id: i32| {
                slot.range
                    .is_none_or(|(start, end)| id >= start && id < end)
            };
            match (slot.equality, slot.set, slot.range) {
                (Some(id), set, _) => {
                    if !in_range(id) || set.is_some_and(|set| !set.contains(&id)) {
                        return None;
                    }
                    combined.equalities.push(ResolvedPredicate {
                        dimension_idx,
                        encoded_value: id,
                    });
                }
                (None, Some(set), _) => {
                    let matching: HashSet<i32> =
                        set.into_iter().filter(|id| in_range(*id)).collect();
                    if matching.is_empty() {
                        return None;
                    }
                    combined.sets.push(ResolvedSetPredicate {
                        dimension_idx,
                        matching_dict_ids: matching,
                    });
                }
                (None, None, Some((start, end))) => combined.ranges.push(ResolvedRangePredicate {
                    dimension_idx,
                    start_dict_id: start,
                    end_dict_id: end,
                }),
                (None, None, None) => {}
            }
        }
        Some(combined)
    }
}

/// A predicate resolved to dimension index and dictionary-encoded value.
struct ResolvedPredicate {
    dimension_idx: usize,
    encoded_value: i32,
}

/// A range predicate resolved to a contiguous range of dictionary IDs.
/// Because dictionaries are sorted, a string range always maps to a
/// contiguous range of IDs.
struct ResolvedRangePredicate {
    dimension_idx: usize,
    /// Inclusive start of matching dict ID range.
    start_dict_id: i32,
    /// Exclusive end of matching dict ID range.
    end_dict_id: i32,
}

/// An IN or exclusion predicate resolved to a set of matching dict IDs.
///
/// The "matching" set contains all dict IDs EXCEPT those corresponding
/// to the excluded values. During traversal, only children whose dict
/// ID is in this set are visited.
struct ResolvedSetPredicate {
    dimension_idx: usize,
    /// Dict IDs that MATCH (i.e., all IDs minus excluded ones).
    matching_dict_ids: HashSet<i32>,
}

/// A resolved metric: metric column index in the `MetricStore`, its
/// data type, the aggregation function for merging duplicates, and the
/// original column name for output schema construction.
struct ResolvedMetric {
    metric_col_idx: usize,
    data_type: DataType,
    function: AggregationFunction,
    col_name: String,
}

/// Items collected during tree traversal.
enum CollectedItem {
    /// A pre-aggregated node where all group-by and predicate dimensions
    /// are resolved. Points to a single row in the records table.
    PreAggregated { row_id: i32, group_key: Vec<i32> },
    /// A leaf node range where some group-by or predicate dimensions
    /// remain unresolved. The `key_prefix` contains dimension values
    /// from ancestor nodes; remaining values are read from the records
    /// table during the aggregation phase.
    LeafRange {
        start: i32,
        end: i32,
        key_prefix: Vec<i32>,
        next_dim: usize,
    },
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{AsArray, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema};
    use datafusion::arrow::record_batch::RecordBatch;

    use super::*;
    use crate::star_tree::builder::StarTreeBuilder;
    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

    // ─── Test helpers ────────────────────────────────────────────────────

    fn test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("population", DataType::Int64, false),
        ]))
    }

    fn make_batch(countries: &[&str], cities: &[&str], populations: &[i64]) -> RecordBatch {
        RecordBatch::try_new(
            test_schema(),
            vec![
                Arc::new(StringArray::from(countries.to_vec())),
                Arc::new(StringArray::from(cities.to_vec())),
                Arc::new(Int64Array::from(populations.to_vec())),
            ],
        )
        .expect("test batch should be valid")
    }

    fn simple_config() -> StarTreeConfig {
        StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        }
    }

    fn build_city_index() -> StarTreeIndex {
        // Data: 3 countries, multiple cities per country.
        //   DE: Berlin (3_700_000), Munich (1_500_000) = 5_200_000
        //   JP: Tokyo (14_000_000) = 14_000_000
        //   US: NYC (8_000_000), LA (4_000_000), Chicago (2_700_000) = 14_700_000
        //   Total = 33_900_000
        let batch = make_batch(
            &["US", "US", "US", "DE", "DE", "JP"],
            &["NYC", "LA", "Chicago", "Berlin", "Munich", "Tokyo"],
            &[
                8_000_000, 4_000_000, 2_700_000, 3_700_000, 1_500_000, 14_000_000,
            ],
        );

        StarTreeBuilder::build(&[batch], &simple_config()).expect("build should succeed")
    }

    /// Reproduction: a node aggregating MANY dimension-tuples but FEW
    /// distinct session_ids must report ~the distinct sessions, not the
    /// number of tuples/docs. High-cardinality dims (many tuples) with a
    /// low-cardinality HLL column (sessions repeat across tuples) exposes a
    /// build-time aggregation that counts docs instead of unioning sketches.
    #[test]
    fn hll_aggregates_distinct_sessions_not_doc_count() {
        use crate::hll::HyperLogLog;
        use datafusion::arrow::array::BinaryArray;

        // tenant=A, bucket=0..2000 (each unique → 2000 dim-tuples/docs),
        // session = s{bucket % 50} → only 50 distinct sessions overall.
        let n = 2000usize;
        let tenant: Vec<&str> = vec!["A"; n];
        let bucket: Vec<String> = (0..n).map(|i| format!("b{i}")).collect();
        let session: Vec<String> = (0..n).map(|i| format!("s{}", i % 50)).collect();
        // canonical: unique per row (high cardinality), mirrors the real
        // config's second HLL metric (canonical_id).
        let canonical: Vec<String> = (0..n).map(|i| format!("c{i}")).collect();

        let schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, false),
            Field::new("bucket", DataType::Utf8, false),
            Field::new("session", DataType::Utf8, false),
            Field::new("canonical", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(tenant)),
                Arc::new(StringArray::from(
                    bucket.iter().map(String::as_str).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    session.iter().map(String::as_str).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    canonical.iter().map(String::as_str).collect::<Vec<_>>(),
                )),
            ],
        )
        .expect("batch valid");

        // Test both shapes:
        //  - max_leaf=10:      tenant=A splits on bucket → aggregate via the
        //    MERGE-of-child-docs path (create_aggregate_from_docs / star).
        //  - max_leaf=1_000_000: tenant=A stays ONE leaf with 2000 raw docs →
        //    aggregate via create_single_aggregate over the raw range. This is
        //    the path the real index hits (max_leaf_records=10000, big leaves).
        for max_leaf in [10usize, 1_000_000usize] {
            // Three metrics, matching the real events config layout:
            // COUNT(*), HLL(session), HLL(canonical). The HLL(session) column
            // is the MIDDLE metric — a column-index slip would read COUNT or
            // the (high-cardinality) canonical sketch instead.
            let config = StarTreeConfig {
                dimensions_split_order: vec!["tenant".to_owned(), "bucket".to_owned()],
                metric_aggregations: vec![
                    MetricAggregation {
                        column: "*".to_owned(),
                        functions: vec![AggregationFunction::Count],
                    },
                    MetricAggregation {
                        column: "session".to_owned(),
                        functions: vec![AggregationFunction::DistinctCountHll],
                    },
                    MetricAggregation {
                        column: "canonical".to_owned(),
                        functions: vec![AggregationFunction::DistinctCountHll],
                    },
                ],
                max_leaf_records: max_leaf,
            };
            let index =
                StarTreeBuilder::build(&[batch.clone()], &config).expect("build should succeed");
            let q = StarTreeQuerier::new(&index);

            // Query tenant=A (aggregates across all 2000 buckets). True
            // distinct sessions = 50.
            let result = q
                .query(
                    &[DimensionPredicate {
                        dimension: "tenant".to_owned(),
                        value: "A".to_owned(),
                    }],
                    &[],
                    &[],
                    &[],
                    &[],
                    &[("session".to_owned(), AggregationFunction::DistinctCountHll)],
                )
                .expect("query should succeed");
            let col = result
                .column(result.num_columns() - 1)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .expect("HLL Binary");
            let est = HyperLogLog::deserialize(col.value(0))
                .expect("deserialize")
                .count();
            assert!(
                est < 80,
                "max_leaf={max_leaf}: tenant=A distinct sessions should be ~50, \
                 got {est} (≈2000 means it counted dim-tuples/docs, not distinct)"
            );
        }
    }

    /// Reproduction: DISTINCTCOUNTHLL must scope to a predicate on a DEEP
    /// dimension, not read a broader node's sketch. Tests both the
    /// PreAggregated path (small max_leaf → tree splits to `device`) and the
    /// LeafRange path (large max_leaf → `(A,US)` is a leaf with `device`
    /// remaining). Truth: A/US/mobile has 2 distinct users; A/US has 52.
    #[test]
    fn hll_respects_deep_predicate() {
        use crate::hll::HyperLogLog;
        use datafusion::arrow::array::BinaryArray;

        // Mirror the real events shape: 6 dims, predicates on a GAPPY subset
        // (tenant=0, hour=2, country=3, device=5) with UNFILTERED dims
        // (date=1, etype=4) carrying multiple values between them.
        let mut tenant: Vec<&str> = Vec::new();
        let mut date: Vec<&str> = Vec::new();
        let mut hour: Vec<&str> = Vec::new();
        let mut country: Vec<&str> = Vec::new();
        let mut etype: Vec<&str> = Vec::new();
        let mut device: Vec<&str> = Vec::new();
        let mut user: Vec<String> = Vec::new();
        let mut push = |t: &'static str,
                        dt: &'static str,
                        h: &'static str,
                        c: &'static str,
                        e: &'static str,
                        dv: &'static str,
                        u: String| {
            tenant.push(t);
            date.push(dt);
            hour.push(h);
            country.push(c);
            etype.push(e);
            device.push(dv);
            user.push(u);
        };
        // Target cell A/h1/US/mobile across dates {d1,d2} and etypes {click,view}:
        // 2 distinct users (u0,u1).
        for dt in ["d1", "d2"] {
            for e in ["click", "view"] {
                for u in 0..2 {
                    push("A", dt, "h1", "US", e, "mobile", format!("u{u}"));
                }
            }
        }
        // A/h1/US/desktop: 50 distinct users (u10..u59) — same hour/country,
        // different device. These must NOT count for device=mobile.
        for dt in ["d1", "d2"] {
            for e in ["click", "view"] {
                for u in 10..60 {
                    push("A", dt, "h1", "US", e, "desktop", format!("u{u}"));
                }
            }
        }
        // Other tenants, same hour — must NOT count for tenant=A.
        for u in 1000..1050 {
            push("B", "d1", "h1", "US", "click", "mobile", format!("u{u}"));
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, false),
            Field::new("date", DataType::Utf8, false),
            Field::new("hour", DataType::Utf8, false),
            Field::new("country", DataType::Utf8, false),
            Field::new("etype", DataType::Utf8, false),
            Field::new("device", DataType::Utf8, false),
            Field::new("user", DataType::Utf8, false),
        ]));
        let user_refs: Vec<&str> = user.iter().map(String::as_str).collect();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(tenant.clone())),
                Arc::new(StringArray::from(date.clone())),
                Arc::new(StringArray::from(hour.clone())),
                Arc::new(StringArray::from(country.clone())),
                Arc::new(StringArray::from(etype.clone())),
                Arc::new(StringArray::from(device.clone())),
                Arc::new(StringArray::from(user_refs)),
            ],
        )
        .expect("batch valid");

        for max_leaf in [1usize, 100_000usize] {
            let config = StarTreeConfig {
                dimensions_split_order: vec![
                    "tenant".to_owned(),
                    "date".to_owned(),
                    "hour".to_owned(),
                    "country".to_owned(),
                    "etype".to_owned(),
                    "device".to_owned(),
                ],
                metric_aggregations: vec![MetricAggregation {
                    column: "user".to_owned(),
                    functions: vec![AggregationFunction::DistinctCountHll],
                }],
                max_leaf_records: max_leaf,
            };
            let index =
                StarTreeBuilder::build(&[batch.clone()], &config).expect("build should succeed");
            let q = StarTreeQuerier::new(&index);

            let preds = vec![
                DimensionPredicate {
                    dimension: "tenant".to_owned(),
                    value: "A".to_owned(),
                },
                DimensionPredicate {
                    dimension: "hour".to_owned(),
                    value: "h1".to_owned(),
                },
                DimensionPredicate {
                    dimension: "country".to_owned(),
                    value: "US".to_owned(),
                },
                DimensionPredicate {
                    dimension: "device".to_owned(),
                    value: "mobile".to_owned(),
                },
            ];
            let result = q
                .query(
                    &preds,
                    &[],
                    &[],
                    &[],
                    &[],
                    &[("user".to_owned(), AggregationFunction::DistinctCountHll)],
                )
                .expect("query should succeed");

            let col = result
                .column(result.num_columns() - 1)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .expect("HLL output should be Binary");
            let est = HyperLogLog::deserialize(col.value(0))
                .expect("deserialize sketch")
                .count();

            assert!(
                est <= 5,
                "max_leaf={max_leaf}: A/US/mobile HLL should be ~2, got {est} \
                 (52 = A/US ignoring the device predicate)"
            );
        }
    }

    // ─── Acceptance test 1: no predicates, no group-by → total ──────────

    #[test]
    fn query_no_predicates_no_group_by_returns_total() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);

        let result = querier
            .query(
                &[],
                &[],
                &[],
                &[],
                &[],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            1,
            "no predicates, no group-by should return a single row"
        );

        // Schema should have just the metric column (no group-by columns).
        assert_eq!(
            result.num_columns(),
            1,
            "should have 1 column (population_SUM)"
        );

        let pop_col = result.column(0).as_primitive::<Int64Type>();
        assert_eq!(
            pop_col.value(0),
            33_900_000,
            "total population should be 33,900,000"
        );
    }

    // ─── Acceptance test 2: GROUP BY country ────────────────────────────

    #[test]
    fn query_group_by_country_returns_per_country() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);

        let result = querier
            .query(
                &[],
                &[],
                &[],
                &[],
                &["country".to_owned()],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            3,
            "GROUP BY country should return 3 rows (DE, JP, US)"
        );

        // Schema: [country (Utf8), population_SUM (Int64)].
        assert_eq!(result.num_columns(), 2);
        assert_eq!(result.schema().field(0).name(), "country");
        assert_eq!(result.schema().field(0).data_type(), &DataType::Utf8);

        // Collect results into a map for order-independent verification.
        let country_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country column should be StringArray");
        let pop_col = result.column(1).as_primitive::<Int64Type>();

        let mut results: Vec<(&str, i64)> = (0..result.num_rows())
            .map(|i| (country_col.value(i), pop_col.value(i)))
            .collect();
        results.sort_by_key(|(country, _)| country.to_owned());

        assert_eq!(
            results,
            vec![("DE", 5_200_000), ("JP", 14_000_000), ("US", 14_700_000)],
            "each country should have the correct aggregated population"
        );
    }

    // ─── Acceptance test 3: WHERE country='Japan' ───────────────────────

    #[test]
    fn query_where_country_japan_returns_filtered() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);

        let result = querier
            .query(
                &[DimensionPredicate {
                    dimension: "country".to_owned(),
                    value: "JP".to_owned(),
                }],
                &[],
                &[],
                &[],
                &[],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            1,
            "WHERE country='JP' with no group-by should return a single row"
        );

        let pop_col = result.column(0).as_primitive::<Int64Type>();
        assert_eq!(
            pop_col.value(0),
            14_000_000,
            "JP population should be 14,000,000"
        );
    }

    // ─── Acceptance test 4: WHERE country='Japan' GROUP BY city ─────────

    #[test]
    fn query_where_country_japan_group_by_city() {
        let batch = make_batch(
            &["US", "US", "US", "DE", "DE", "JP", "JP"],
            &["NYC", "LA", "Chicago", "Berlin", "Munich", "Tokyo", "Osaka"],
            &[
                8_000_000, 4_000_000, 2_700_000, 3_700_000, 1_500_000, 14_000_000, 2_000_000,
            ],
        );

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 1,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");
        let querier = StarTreeQuerier::new(&index);

        let result = querier
            .query(
                &[DimensionPredicate {
                    dimension: "country".to_owned(),
                    value: "JP".to_owned(),
                }],
                &[],
                &[],
                &[],
                &["city".to_owned()],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            2,
            "WHERE country='JP' GROUP BY city should return 2 rows (Osaka, Tokyo)"
        );

        assert_eq!(result.num_columns(), 2);
        assert_eq!(result.schema().field(0).name(), "city");
        assert_eq!(result.schema().field(0).data_type(), &DataType::Utf8);

        let city_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("city column should be StringArray");
        let pop_col = result.column(1).as_primitive::<Int64Type>();

        let mut results: Vec<(&str, i64)> = (0..result.num_rows())
            .map(|i| (city_col.value(i), pop_col.value(i)))
            .collect();
        results.sort_by_key(|(city, _)| city.to_owned());

        assert_eq!(
            results,
            vec![("Osaka", 2_000_000), ("Tokyo", 14_000_000)],
            "each JP city should have the correct population"
        );
    }

    // ─── Edge case: filter returns no results ───────────────────────────

    #[test]
    fn query_nonexistent_predicate_value_returns_empty() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);

        let result = querier
            .query(
                &[DimensionPredicate {
                    dimension: "country".to_owned(),
                    value: "FR".to_owned(),
                }],
                &[],
                &[],
                &[],
                &[],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("missing predicate value should return empty, not error");

        assert_eq!(
            result.num_rows(),
            0,
            "predicate value not in dictionary should yield zero rows"
        );
    }

    // ─── Edge case: nonexistent dimension ───────────────────────────────

    #[test]
    fn query_nonexistent_dimension_returns_error() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);

        let err = querier
            .query(
                &[DimensionPredicate {
                    dimension: "region".to_owned(),
                    value: "APAC".to_owned(),
                }],
                &[],
                &[],
                &[],
                &[],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect_err("should fail for nonexistent dimension");

        assert!(
            err.to_string().contains("not found in star-tree index"),
            "error should mention missing dimension, got: {err}"
        );
    }

    // ─── Edge case: nonexistent metric spec ─────────────────────────────

    #[test]
    fn query_nonexistent_metric_returns_error() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);

        let err = querier
            .query(
                &[],
                &[],
                &[],
                &[],
                &[],
                &[("population".to_owned(), AggregationFunction::Max)],
            )
            .expect_err("should fail for metric not in index");

        assert!(
            err.to_string().contains("not found in index metric_specs"),
            "error should mention missing metric spec, got: {err}"
        );
    }

    // ─── GROUP BY city (without country filter) ─────────────────────────

    #[test]
    fn query_group_by_city_across_all_countries() {
        let batch = make_batch(
            &["US", "US", "DE", "DE"],
            &["NYC", "LA", "Berlin", "Munich"],
            &[100, 200, 300, 400],
        );

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 1,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");
        let querier = StarTreeQuerier::new(&index);

        let result = querier
            .query(
                &[],
                &[],
                &[],
                &[],
                &["city".to_owned()],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            4,
            "GROUP BY city should return 4 rows (one per city)"
        );

        let city_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("city column should be StringArray");
        let pop_col = result.column(1).as_primitive::<Int64Type>();

        let mut results: Vec<(&str, i64)> = (0..result.num_rows())
            .map(|i| (city_col.value(i), pop_col.value(i)))
            .collect();
        results.sort_by_key(|(city, _)| city.to_owned());

        assert_eq!(
            results,
            vec![("Berlin", 300), ("LA", 200), ("Munich", 400), ("NYC", 100),],
            "each city should have the correct population"
        );
    }

    // ─── Multiple aggregation functions ─────────────────────────────────

    #[test]
    fn query_with_multiple_agg_functions() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("revenue", DataType::Float64, false),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["US", "US", "DE"])),
                Arc::new(datafusion::arrow::array::Float64Array::from(vec![
                    100.0, 300.0, 200.0,
                ])),
            ],
        )
        .expect("batch should be valid");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "revenue".to_owned(),
                    functions: vec![
                        AggregationFunction::Sum,
                        AggregationFunction::Min,
                        AggregationFunction::Max,
                    ],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 10_000,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");
        let querier = StarTreeQuerier::new(&index);

        let result = querier
            .query(
                &[],
                &[],
                &[],
                &[],
                &[],
                &[
                    ("revenue".to_owned(), AggregationFunction::Sum),
                    ("revenue".to_owned(), AggregationFunction::Min),
                    ("revenue".to_owned(), AggregationFunction::Max),
                    ("*".to_owned(), AggregationFunction::Count),
                ],
            )
            .expect("query should succeed");

        assert_eq!(result.num_rows(), 1);
        assert_eq!(result.num_columns(), 4);

        let rev_sum = result.column(0).as_primitive::<Float64Type>();
        assert!(
            (rev_sum.value(0) - 600.0).abs() < f64::EPSILON,
            "total revenue SUM should be 600.0, got {}",
            rev_sum.value(0)
        );

        let rev_min = result.column(1).as_primitive::<Float64Type>();
        assert!(
            (rev_min.value(0) - 100.0).abs() < f64::EPSILON,
            "total revenue MIN should be 100.0, got {}",
            rev_min.value(0)
        );

        let rev_max = result.column(2).as_primitive::<Float64Type>();
        assert!(
            (rev_max.value(0) - 300.0).abs() < f64::EPSILON,
            "total revenue MAX should be 300.0, got {}",
            rev_max.value(0)
        );

        let star_count = result.column(3).as_primitive::<Int64Type>();
        assert_eq!(
            star_count.value(0),
            3,
            "total *_COUNT should be 3, got {}",
            star_count.value(0)
        );
    }

    // ─── WHERE with GROUP BY on same dimension ──────────────────────────

    #[test]
    fn query_where_and_group_by_on_same_dimension() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);

        let result = querier
            .query(
                &[DimensionPredicate {
                    dimension: "country".to_owned(),
                    value: "US".to_owned(),
                }],
                &[],
                &[],
                &[],
                &["country".to_owned()],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            1,
            "WHERE country='US' GROUP BY country should return 1 row"
        );

        let country_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country column should be StringArray");
        assert_eq!(country_col.value(0), "US");

        let pop_col = result.column(1).as_primitive::<Int64Type>();
        assert_eq!(
            pop_col.value(0),
            14_700_000,
            "US population should be 14,700,000"
        );
    }

    // ─── Single dimension tree ──────────────────────────────────────────

    #[test]
    fn query_single_dimension_group_by() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["US", "DE", "JP"])),
                Arc::new(Int64Array::from(vec![100, 200, 300])),
            ],
        )
        .expect("batch should be valid");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "value".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");
        let querier = StarTreeQuerier::new(&index);

        // Total.
        let total = querier
            .query(
                &[],
                &[],
                &[],
                &[],
                &[],
                &[("value".to_owned(), AggregationFunction::Sum)],
            )
            .expect("total query should succeed");
        assert_eq!(total.num_rows(), 1);
        let total_val = total.column(0).as_primitive::<Int64Type>();
        assert_eq!(total_val.value(0), 600, "total should be 600");

        // Group by country.
        let grouped = querier
            .query(
                &[],
                &[],
                &[],
                &[],
                &["country".to_owned()],
                &[("value".to_owned(), AggregationFunction::Sum)],
            )
            .expect("grouped query should succeed");
        assert_eq!(grouped.num_rows(), 3);

        let country_col = grouped
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country column should be StringArray");
        let val_col = grouped.column(1).as_primitive::<Int64Type>();

        let mut results: Vec<(&str, i64)> = (0..grouped.num_rows())
            .map(|i| (country_col.value(i), val_col.value(i)))
            .collect();
        results.sort_by_key(|(c, _)| c.to_owned());

        assert_eq!(
            results,
            vec![("DE", 200), ("JP", 300), ("US", 100)],
            "each country should have the correct value"
        );

        // Filter: WHERE country='DE'.
        let filtered = querier
            .query(
                &[DimensionPredicate {
                    dimension: "country".to_owned(),
                    value: "DE".to_owned(),
                }],
                &[],
                &[],
                &[],
                &[],
                &[("value".to_owned(), AggregationFunction::Sum)],
            )
            .expect("filtered query should succeed");
        assert_eq!(filtered.num_rows(), 1);
        let filtered_val = filtered.column(0).as_primitive::<Int64Type>();
        assert_eq!(filtered_val.value(0), 200, "DE value should be 200");
    }

    // ─── GROUP BY both dimensions ───────────────────────────────────────

    #[test]
    fn query_group_by_country_and_city() {
        let batch = make_batch(
            &["US", "US", "DE", "DE"],
            &["NYC", "LA", "Berlin", "Munich"],
            &[100, 200, 300, 400],
        );

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "population".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 1,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");
        let querier = StarTreeQuerier::new(&index);

        let result = querier
            .query(
                &[],
                &[],
                &[],
                &[],
                &["country".to_owned(), "city".to_owned()],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            4,
            "GROUP BY country, city should return 4 rows"
        );

        let country_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country column");
        let city_col = result
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("city column");
        let pop_col = result.column(2).as_primitive::<Int64Type>();

        let mut results: Vec<(&str, &str, i64)> = (0..result.num_rows())
            .map(|i| (country_col.value(i), city_col.value(i), pop_col.value(i)))
            .collect();
        results.sort_by(|a, b| a.0.cmp(b.0).then(a.1.cmp(b.1)));

        assert_eq!(
            results,
            vec![
                ("DE", "Berlin", 300),
                ("DE", "Munich", 400),
                ("US", "LA", 200),
                ("US", "NYC", 100),
            ]
        );
    }

    // ─── Leaf scanning tests ─────────────────────────────────────────────
    // (remaining tests from the original file are preserved as-is since
    //  they use the public query() API which hasn't changed its signature)

    #[test]
    fn query_predicate_on_earlier_dim_group_by_later_dim_at_leaf() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("device", DataType::Utf8, false),
            Field::new("browser", DataType::Utf8, false),
            Field::new("duration_ms", DataType::Int64, false),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["US", "US", "US", "DE", "DE"])),
                Arc::new(StringArray::from(vec![
                    "mobile", "desktop", "mobile", "desktop", "mobile",
                ])),
                Arc::new(StringArray::from(vec![
                    "Chrome", "Firefox", "Safari", "Chrome", "Firefox",
                ])),
                Arc::new(Int64Array::from(vec![100, 200, 300, 400, 500])),
            ],
        )
        .expect("batch should be valid");

        let config = StarTreeConfig {
            dimensions_split_order: vec![
                "country".to_owned(),
                "device".to_owned(),
                "browser".to_owned(),
            ],
            metric_aggregations: vec![MetricAggregation {
                column: "duration_ms".to_owned(),
                functions: vec![AggregationFunction::Sum, AggregationFunction::Count],
            }],
            max_leaf_records: 100,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");
        let querier = StarTreeQuerier::new(&index);

        let result = querier
            .query(
                &[DimensionPredicate {
                    dimension: "country".to_owned(),
                    value: "US".to_owned(),
                }],
                &[],
                &[],
                &[],
                &["device".to_owned()],
                &[("duration_ms".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(result.num_rows(), 2, "US has 2 devices (desktop, mobile)");

        let device_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("device column should be StringArray");
        let sum_col = result.column(1).as_primitive::<Int64Type>();

        let mut results: Vec<(&str, i64)> = (0..result.num_rows())
            .map(|i| (device_col.value(i), sum_col.value(i)))
            .collect();
        results.sort_by_key(|(d, _)| d.to_owned());

        assert_eq!(
            results,
            vec![("desktop", 200), ("mobile", 400)],
            "device-level aggregation should be correct"
        );
    }

    #[test]
    fn query_group_by_deeper_dim_no_predicate_at_leaf() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("device", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["US", "US", "DE", "DE"])),
                Arc::new(StringArray::from(vec![
                    "mobile", "desktop", "mobile", "desktop",
                ])),
                Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
            ],
        )
        .expect("batch should be valid");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "device".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "value".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 100,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");
        let querier = StarTreeQuerier::new(&index);

        let result = querier
            .query(
                &[],
                &[],
                &[],
                &[],
                &["device".to_owned()],
                &[("value".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(result.num_rows(), 2, "should have 2 devices");

        let device_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("device column");
        let val_col = result.column(1).as_primitive::<Int64Type>();

        let mut results: Vec<(&str, i64)> = (0..result.num_rows())
            .map(|i| (device_col.value(i), val_col.value(i)))
            .collect();
        results.sort_by_key(|(d, _)| d.to_owned());

        assert_eq!(
            results,
            vec![("desktop", 60), ("mobile", 40)],
            "device aggregation across all countries should be correct"
        );
    }

    #[test]
    fn query_predicate_on_deeper_dim_at_leaf() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("device", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["US", "US", "DE", "DE"])),
                Arc::new(StringArray::from(vec![
                    "mobile", "desktop", "mobile", "desktop",
                ])),
                Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
            ],
        )
        .expect("batch should be valid");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "device".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "value".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 100,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");
        let querier = StarTreeQuerier::new(&index);

        let result = querier
            .query(
                &[DimensionPredicate {
                    dimension: "device".to_owned(),
                    value: "mobile".to_owned(),
                }],
                &[],
                &[],
                &[],
                &[],
                &[("value".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(result.num_rows(), 1);
        let val_col = result.column(0).as_primitive::<Int64Type>();
        assert_eq!(
            val_col.value(0),
            40,
            "SUM for mobile across all countries should be 10 + 30 = 40"
        );
    }

    // ─── Range and exclusion predicate tests ────────────────────────────
    // (These tests all use the public query() API and don't need changes)

    #[test]
    fn query_range_predicate_lower_bound() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);
        let result = querier
            .query(
                &[],
                &[DimensionRangePredicate {
                    dimension: "country".to_owned(),
                    lower: Some("JP".to_owned()),
                    lower_inclusive: true,
                    upper: None,
                    upper_inclusive: false,
                }],
                &[],
                &[],
                &[],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");
        assert_eq!(result.num_rows(), 1);
        let pop = result.column(0).as_primitive::<Int64Type>();
        assert_eq!(pop.value(0), 28_700_000);
    }

    #[test]
    fn query_exclusion_not_eq_single_value() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);
        let result = querier
            .query(
                &[],
                &[],
                &[],
                &[DimensionExclusionPredicate {
                    dimension: "country".to_owned(),
                    values: vec!["DE".to_owned()],
                }],
                &[],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");
        assert_eq!(result.num_rows(), 1);
        let pop = result.column(0).as_primitive::<Int64Type>();
        assert_eq!(pop.value(0), 28_700_000);
    }

    // ─── HLL correctness on filtered/grouped queries ──────────────────

    /// Build an index with HLL that spans star nodes.
    /// 3 countries × 4 cities × many sessions. max_leaf_records=10 so
    /// the tree creates star nodes at the country level.
    fn build_hll_index() -> StarTreeIndex {
        // 120 rows: 3 countries × 4 cities × 10 sessions each.
        // Each session is unique to its (country, city) — no overlap.
        let mut countries = Vec::new();
        let mut cities = Vec::new();
        let mut sessions = Vec::new();

        for (c_idx, country) in ["DE", "JP", "US"].iter().enumerate() {
            for (ci_idx, city) in ["A", "B", "C", "D"].iter().enumerate() {
                for s in 0..10 {
                    countries.push(*country);
                    cities.push(*city);
                    // Session ID encodes country+city so they're disjoint across groups.
                    sessions.push(format!("s_{c_idx}_{ci_idx}_{s}"));
                }
            }
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("session_id", DataType::Utf8, false),
        ]));

        let s_refs: Vec<&str> = sessions.iter().map(String::as_str).collect();

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(countries)),
                Arc::new(StringArray::from(cities)),
                Arc::new(StringArray::from(s_refs)),
            ],
        )
        .expect("batch");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
                MetricAggregation {
                    column: "session_id".to_owned(),
                    functions: vec![AggregationFunction::DistinctCountHll],
                },
            ],
            max_leaf_records: 10,
        };

        StarTreeBuilder::build(&[batch], &config).expect("build with HLL")
    }

    #[test]
    fn hll_where_country_scoped_correctly() {
        let index = build_hll_index();
        let querier = StarTreeQuerier::new(&index);

        // US has 4 cities × 10 sessions = 40 distinct sessions.
        let result = querier
            .query(
                &[DimensionPredicate {
                    dimension: "country".to_owned(),
                    value: "US".to_owned(),
                }],
                &[],
                &[],
                &[],
                &[],
                &[
                    ("*".to_owned(), AggregationFunction::Count),
                    (
                        "session_id".to_owned(),
                        AggregationFunction::DistinctCountHll,
                    ),
                ],
            )
            .expect("query should succeed");

        assert_eq!(result.num_rows(), 1);
        let count = result.column(0).as_primitive::<Int64Type>().value(0);
        assert_eq!(count, 40, "US has 40 rows");

        let hll_bytes = result
            .column(1)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("HLL column");
        let sketch =
            crate::hll::HyperLogLog::deserialize(hll_bytes.value(0)).expect("deserialize HLL");
        let hll_count = sketch.count();

        // Must be within ~30% of 40 (log2m=8 with only 40 values has high
        // variance, but must NOT be ~120 which would indicate reading the
        // whole-table sketch).
        let error_ratio = (hll_count as f64 - 40.0).abs() / 40.0;
        assert!(
            error_ratio < 0.5,
            "WHERE country='US' HLL should be ~40 (got {hll_count}, error {:.0}%). \
             If ~120, the sketch is from the whole table — scoping is broken.",
            error_ratio * 100.0
        );
    }

    #[test]
    fn hll_group_by_country_scoped_correctly() {
        let index = build_hll_index();
        let querier = StarTreeQuerier::new(&index);

        // GROUP BY country: each country has 40 distinct sessions.
        let result = querier
            .query(
                &[],
                &[],
                &[],
                &[],
                &["country".to_owned()],
                &[
                    ("*".to_owned(), AggregationFunction::Count),
                    (
                        "session_id".to_owned(),
                        AggregationFunction::DistinctCountHll,
                    ),
                ],
            )
            .expect("query should succeed");

        assert_eq!(result.num_rows(), 3, "should have 3 countries");

        let count_col = result.column(1).as_primitive::<Int64Type>();
        let hll_col = result
            .column(2)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("HLL column");

        for row in 0..3 {
            let count = count_col.value(row);
            assert_eq!(count, 40, "each country should have 40 rows");

            let sketch =
                crate::hll::HyperLogLog::deserialize(hll_col.value(row)).expect("deserialize HLL");
            let hll_count = sketch.count();

            let error_ratio = (hll_count as f64 - 40.0).abs() / 40.0;
            assert!(
                error_ratio < 0.5,
                "GROUP BY country row {row}: HLL should be ~40 (got {hll_count}, \
                 error {:.0}%). If ~120, the sketch is from the whole table.",
                error_ratio * 100.0
            );
        }
    }

    #[test]
    fn hll_group_by_deep_dim_with_star_node_above() {
        // Reproduce the production bug: GROUP BY on a dimension below the
        // tree's split depth, where the traversal follows star nodes at
        // higher levels. This is the exact shape of the events table:
        // split order = [tenant, date], GROUP BY event_hour (level 2).
        //
        // 3 tenants × 5 dates × 4 hours = 60 combos, 20 sessions each = 1200 rows.
        // max_leaf_records=100 so the tree splits at tenant (level 0), and
        // each tenant has 100 records → star node created at date level 1.
        // GROUP BY hour follows star at tenant → star at date → leaf scan.

        let mut tenants = Vec::new();
        let mut dates = Vec::new();
        let mut hours = Vec::new();
        let mut sessions = Vec::new();

        for (t_idx, tenant) in ["acme", "beta", "corp"].iter().enumerate() {
            for (d_idx, date) in ["d1", "d2", "d3", "d4", "d5"].iter().enumerate() {
                for (h_idx, hour) in ["h1", "h2", "h3", "h4"].iter().enumerate() {
                    for s in 0..20 {
                        tenants.push(*tenant);
                        dates.push(*date);
                        hours.push(*hour);
                        // Sessions unique per (tenant, date, hour).
                        sessions.push(format!("s_{t_idx}_{d_idx}_{h_idx}_{s}"));
                    }
                }
            }
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, false),
            Field::new("date", DataType::Utf8, false),
            Field::new("hour", DataType::Utf8, false),
            Field::new("session_id", DataType::Utf8, false),
        ]));

        let s_refs: Vec<&str> = sessions.iter().map(String::as_str).collect();

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(tenants)),
                Arc::new(StringArray::from(dates)),
                Arc::new(StringArray::from(hours)),
                Arc::new(StringArray::from(s_refs)),
            ],
        )
        .expect("batch");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["tenant".to_owned(), "date".to_owned(), "hour".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
                MetricAggregation {
                    column: "session_id".to_owned(),
                    functions: vec![AggregationFunction::DistinctCountHll],
                },
            ],
            max_leaf_records: 100,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build");
        let querier = StarTreeQuerier::new(&index);

        // GROUP BY hour: each hour has 3 tenants × 5 dates × 20 sessions
        // = 300 rows and 300 distinct sessions.
        let result = querier
            .query(
                &[],
                &[],
                &[],
                &[],
                &["hour".to_owned()],
                &[
                    ("*".to_owned(), AggregationFunction::Count),
                    (
                        "session_id".to_owned(),
                        AggregationFunction::DistinctCountHll,
                    ),
                ],
            )
            .expect("GROUP BY hour");

        assert_eq!(result.num_rows(), 4, "4 hours");

        let count_col = result.column(1).as_primitive::<Int64Type>();
        let hll_col = result
            .column(2)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("HLL column");

        for row in 0..4 {
            let count = count_col.value(row);
            assert_eq!(count, 300, "each hour has 300 rows");

            let sketch =
                crate::hll::HyperLogLog::deserialize(hll_col.value(row)).expect("deserialize HLL");
            let hll_count = sketch.count();

            // 300 distinct sessions. HLL with log2m=8 has ~6.5% std error.
            // Allow up to 30% to be safe, but must NOT be ~1200 (whole table).
            let error_ratio = (hll_count as f64 - 300.0).abs() / 300.0;
            assert!(
                error_ratio < 0.35,
                "GROUP BY hour row {row}: HLL should be ~300 (got {hll_count}, \
                 error {:.0}%). If ~1200, star node HLL is too broad.",
                error_ratio * 100.0
            );
        }

        // Filtered: WHERE tenant='acme' → 5 dates × 4 hours × 20 = 400
        // sessions, 400 distinct.
        let result = querier
            .query(
                &[DimensionPredicate {
                    dimension: "tenant".to_owned(),
                    value: "acme".to_owned(),
                }],
                &[],
                &[],
                &[],
                &[],
                &[
                    ("*".to_owned(), AggregationFunction::Count),
                    (
                        "session_id".to_owned(),
                        AggregationFunction::DistinctCountHll,
                    ),
                ],
            )
            .expect("WHERE tenant=acme");

        let count = result.column(0).as_primitive::<Int64Type>().value(0);
        assert_eq!(count, 400, "acme has 400 rows");

        let hll_bytes = result
            .column(1)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("HLL");
        let sketch = crate::hll::HyperLogLog::deserialize(hll_bytes.value(0)).expect("deserialize");
        let hll_count = sketch.count();
        let error_ratio = (hll_count as f64 - 400.0).abs() / 400.0;
        assert!(
            error_ratio < 0.35,
            "WHERE tenant='acme' HLL should be ~400 (got {hll_count}, error {:.0}%). \
             If ~1200, scoping is broken.",
            error_ratio * 100.0
        );
    }

    #[test]
    fn hll_group_by_deep_dim_via_file_reader() {
        // Same as above but round-trips through write_to/read_from to
        // exercise the FileMetricReader path (the production code path).
        use tempfile::TempDir;

        let mut tenants = Vec::new();
        let mut dates = Vec::new();
        let mut hours = Vec::new();
        let mut sessions = Vec::new();

        for (t_idx, tenant) in ["acme", "beta", "corp"].iter().enumerate() {
            for (d_idx, date) in ["d1", "d2", "d3", "d4", "d5"].iter().enumerate() {
                for (h_idx, hour) in ["h1", "h2", "h3", "h4"].iter().enumerate() {
                    for s in 0..20 {
                        tenants.push(*tenant);
                        dates.push(*date);
                        hours.push(*hour);
                        sessions.push(format!("s_{t_idx}_{d_idx}_{h_idx}_{s}"));
                    }
                }
            }
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, false),
            Field::new("date", DataType::Utf8, false),
            Field::new("hour", DataType::Utf8, false),
            Field::new("session_id", DataType::Utf8, false),
        ]));

        let s_refs: Vec<&str> = sessions.iter().map(String::as_str).collect();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(tenants)),
                Arc::new(StringArray::from(dates)),
                Arc::new(StringArray::from(hours)),
                Arc::new(StringArray::from(s_refs)),
            ],
        )
        .expect("batch");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["tenant".to_owned(), "date".to_owned(), "hour".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
                MetricAggregation {
                    column: "session_id".to_owned(),
                    functions: vec![AggregationFunction::DistinctCountHll],
                },
            ],
            max_leaf_records: 100,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build");

        // Write to disk and read back (exercises FileMetricReader).
        let tmp_dir = TempDir::new().expect("temp dir");
        let path = tmp_dir.path().join("startree.idx");
        index.write_to(&path).expect("write_to");
        let loaded = StarTreeIndex::read_from(&path).expect("read_from");
        let querier = StarTreeQuerier::new(&loaded);

        // GROUP BY hour: each hour should have ~300 distinct sessions.
        let result = querier
            .query(
                &[],
                &[],
                &[],
                &[],
                &["hour".to_owned()],
                &[
                    ("*".to_owned(), AggregationFunction::Count),
                    (
                        "session_id".to_owned(),
                        AggregationFunction::DistinctCountHll,
                    ),
                ],
            )
            .expect("GROUP BY hour via file reader");

        assert_eq!(result.num_rows(), 4, "4 hours");

        let count_col = result.column(1).as_primitive::<Int64Type>();
        let hll_col = result
            .column(2)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("HLL");

        for row in 0..4 {
            let count = count_col.value(row);
            assert_eq!(count, 300, "hour {row} should have 300 rows");

            let sketch =
                crate::hll::HyperLogLog::deserialize(hll_col.value(row)).expect("deserialize");
            let hll_count = sketch.count();
            let error_ratio = (hll_count as f64 - 300.0).abs() / 300.0;
            assert!(
                error_ratio < 0.35,
                "GROUP BY hour row {row} (FILE path): HLL should be ~300 \
                 (got {hll_count}, error {:.0}%). If ~1200, file reader scoping broken.",
                error_ratio * 100.0
            );
        }
    }

    // ─── Doc-set invariant: metric choice must not change matched docs ────

    #[test]
    fn doc_set_invariant_count_and_hll_see_same_rows() {
        // The matched doc-id set for a query must be identical regardless
        // of which aggregation is requested. Run the same predicate+group-by
        // once with COUNT and once with HLL, assert the row counts match.
        // This structurally forbids per-metric scope drift.
        use tempfile::TempDir;

        let mut tenants = Vec::new();
        let mut dates = Vec::new();
        let mut hours = Vec::new();
        let mut sessions = Vec::new();

        for (t_idx, tenant) in ["acme", "beta", "corp"].iter().enumerate() {
            for (d_idx, date) in ["d1", "d2", "d3"].iter().enumerate() {
                for (h_idx, hour) in ["h1", "h2", "h3"].iter().enumerate() {
                    for s in 0..30 {
                        tenants.push(*tenant);
                        dates.push(*date);
                        hours.push(*hour);
                        sessions.push(format!("s_{t_idx}_{d_idx}_{h_idx}_{s}"));
                    }
                }
            }
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, false),
            Field::new("date", DataType::Utf8, false),
            Field::new("hour", DataType::Utf8, false),
            Field::new("session_id", DataType::Utf8, false),
        ]));
        let s_refs: Vec<&str> = sessions.iter().map(String::as_str).collect();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(tenants)),
                Arc::new(StringArray::from(dates)),
                Arc::new(StringArray::from(hours)),
                Arc::new(StringArray::from(s_refs)),
            ],
        )
        .expect("batch");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["tenant".to_owned(), "date".to_owned(), "hour".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
                MetricAggregation {
                    column: "session_id".to_owned(),
                    functions: vec![AggregationFunction::DistinctCountHll],
                },
            ],
            max_leaf_records: 50,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build");

        // Also test via file reader.
        let tmp_dir = TempDir::new().expect("temp dir");
        let path = tmp_dir.path().join("startree.idx");
        index.write_to(&path).expect("write_to");
        let loaded = StarTreeIndex::read_from(&path).expect("read_from");

        for (label, idx) in [("in-memory", &index), ("file-backed", &loaded)] {
            let querier = StarTreeQuerier::new(idx);

            // Query 1: COUNT only.
            let count_result = querier
                .query(
                    &[DimensionPredicate {
                        dimension: "tenant".to_owned(),
                        value: "acme".to_owned(),
                    }],
                    &[],
                    &[],
                    &[],
                    &["hour".to_owned()],
                    &[("*".to_owned(), AggregationFunction::Count)],
                )
                .expect("COUNT query");

            // Query 2: HLL only (same predicates + group-by).
            let hll_result = querier
                .query(
                    &[DimensionPredicate {
                        dimension: "tenant".to_owned(),
                        value: "acme".to_owned(),
                    }],
                    &[],
                    &[],
                    &[],
                    &["hour".to_owned()],
                    &[(
                        "session_id".to_owned(),
                        AggregationFunction::DistinctCountHll,
                    )],
                )
                .expect("HLL query");

            // Same number of output rows (same group-by keys).
            assert_eq!(
                count_result.num_rows(),
                hll_result.num_rows(),
                "[{label}] COUNT and HLL must produce same number of groups"
            );

            // For each hour group, COUNT should be 90 (3 dates × 30 sessions).
            // HLL should be ~90 (not ~270 which would indicate star-node scope drift).
            let count_col = count_result.column(1).as_primitive::<Int64Type>();
            let hll_col = hll_result
                .column(1)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .expect("HLL column");

            for row in 0..count_result.num_rows() {
                let count = count_col.value(row);
                assert_eq!(count, 90, "[{label}] hour row {row} should have 90 rows");

                let sketch =
                    crate::hll::HyperLogLog::deserialize(hll_col.value(row)).expect("deserialize");
                let hll_count = sketch.count();
                let error = (hll_count as f64 - 90.0).abs() / 90.0;
                assert!(
                    error < 0.35,
                    "[{label}] hour row {row}: HLL ~90 (got {hll_count}, {:.0}% error). \
                     If ~270, star-node scope drift — COUNT and HLL see different docs.",
                    error * 100.0
                );
            }
        }
    }

    #[test]
    fn query_exclusion_all_values_excluded_returns_empty() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);
        let result = querier
            .query(
                &[],
                &[],
                &[],
                &[DimensionExclusionPredicate {
                    dimension: "country".to_owned(),
                    values: vec!["DE".to_owned(), "JP".to_owned(), "US".to_owned()],
                }],
                &[],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("excluding all values should return empty, not error");
        assert_eq!(result.num_rows(), 0);
    }

    /// Mirrors the production events table shape: GROUP BY on a mid-level
    /// dimension (hour at level 2) with multiple dimensions above it
    /// (tenant at 0, date at 1). Tests COUNT and HLL correctness.
    ///
    /// Ground truth (computed from raw data):
    ///   4 hours, each with 3 tenants × 5 dates × 20 sessions = 300 rows.
    ///   COUNT per hour = 300.
    ///   Distinct sessions per hour = 300 (each session is unique to
    ///   its (tenant, date, hour) combination).
    #[test]
    fn group_by_mid_dim_count_and_hll_correctness() {
        use crate::hll::HyperLogLog;
        use datafusion::arrow::array::BinaryArray;

        let mut tenants = Vec::new();
        let mut dates = Vec::new();
        let mut hours = Vec::new();
        let mut sessions = Vec::new();

        for (t_idx, tenant) in ["acme", "beta", "corp"].iter().enumerate() {
            for (d_idx, date) in ["d1", "d2", "d3", "d4", "d5"].iter().enumerate() {
                for (h_idx, hour) in ["h1", "h2", "h3", "h4"].iter().enumerate() {
                    for s in 0..20 {
                        tenants.push(*tenant);
                        dates.push(*date);
                        hours.push(*hour);
                        sessions.push(format!("s_{t_idx}_{d_idx}_{h_idx}_{s}"));
                    }
                }
            }
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, false),
            Field::new("date", DataType::Utf8, false),
            Field::new("hour", DataType::Utf8, false),
            Field::new("session_id", DataType::Utf8, false),
        ]));

        let s_refs: Vec<&str> = sessions.iter().map(String::as_str).collect();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(tenants)),
                Arc::new(StringArray::from(dates)),
                Arc::new(StringArray::from(hours)),
                Arc::new(StringArray::from(s_refs)),
            ],
        )
        .expect("batch");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["tenant".to_owned(), "date".to_owned(), "hour".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
                MetricAggregation {
                    column: "session_id".to_owned(),
                    functions: vec![AggregationFunction::DistinctCountHll],
                },
            ],
            max_leaf_records: 100,
        };

        // Test both in-memory and file-backed (round-trip) paths.
        let index = StarTreeBuilder::build(&[batch], &config).expect("build");

        let tmp_dir = tempfile::TempDir::new().expect("temp dir");
        let path = tmp_dir.path().join("startree.idx");
        index.write_to(&path).expect("write_to");
        let loaded = StarTreeIndex::read_from(&path).expect("read_from");

        for (label, idx) in [("in-memory", &index), ("file-backed", &loaded)] {
            let querier = StarTreeQuerier::new(idx);

            let result = querier
                .query(
                    &[],
                    &[],
                    &[],
                    &[],
                    &["hour".to_owned()],
                    &[
                        ("*".to_owned(), AggregationFunction::Count),
                        (
                            "session_id".to_owned(),
                            AggregationFunction::DistinctCountHll,
                        ),
                    ],
                )
                .expect("GROUP BY hour");

            assert_eq!(result.num_rows(), 4, "[{label}] should have 4 hours");

            let count_col = result.column(1).as_primitive::<Int64Type>();
            let hll_col = result
                .column(2)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .expect("HLL column");

            for row in 0..4 {
                let count = count_col.value(row);
                assert_eq!(count, 300, "[{label}] hour row {row} COUNT should be 300");

                let sketch = HyperLogLog::deserialize(hll_col.value(row)).expect("deserialize HLL");
                let hll_count = sketch.count();
                let error_ratio = (hll_count as f64 - 300.0).abs() / 300.0;
                assert!(
                    error_ratio < 0.35,
                    "[{label}] hour row {row}: HLL should be ~300 (got {hll_count}, \
                     error {:.0}%). If ~1200, star-node scoping is wrong.",
                    error_ratio * 100.0
                );
            }
        }
    }

    // ─── Querier: ungrouped range predicate on native dimension ──────

    /// Range predicates on a native dimension must filter correctly even
    /// without GROUP BY. The optimizer translation path (non-dimension
    /// source column → derived dimension) is covered separately in
    /// `optimizer.rs` unit tests and `query_path_e2e.rs`.
    #[test]
    fn querier_native_dimension_range_filter_ungrouped() {
        let mut categories = Vec::new();
        let mut hours = Vec::new();
        let mut values = Vec::new();

        // category=A with hours h01..h10, one row each
        for i in 1..=10 {
            categories.push("A");
            hours.push(format!("h{i:02}"));
            values.push(1_i64);
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("category", DataType::Utf8, false),
            Field::new("hour", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));

        let hour_refs: Vec<&str> = hours.iter().map(String::as_str).collect();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(categories)),
                Arc::new(StringArray::from(hour_refs)),
                Arc::new(Int64Array::from(values)),
            ],
        )
        .expect("batch should be valid");

        let config = StarTreeConfig {
            dimensions_split_order: vec!["category".to_owned(), "hour".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "*".to_owned(),
                functions: vec![AggregationFunction::Count],
            }],
            max_leaf_records: 1,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build star-tree");
        let querier = StarTreeQuerier::new(&index);

        // Ungrouped query with range predicate: COUNT(*) WHERE category='A' AND hour >= 'h06'
        let result = querier
            .query(
                &[DimensionPredicate {
                    dimension: "category".to_owned(),
                    value: "A".to_owned(),
                }],
                &[DimensionRangePredicate {
                    dimension: "hour".to_owned(),
                    lower: Some("h06".to_owned()),
                    lower_inclusive: true,
                    upper: None,
                    upper_inclusive: false,
                }],
                &[],
                &[],
                &[], // no GROUP BY
                &[("*".to_owned(), AggregationFunction::Count)],
            )
            .expect("query should succeed");

        assert_eq!(result.num_rows(), 1, "ungrouped query should return 1 row");

        let count = result.column(0).as_primitive::<Int64Type>().value(0);
        assert_eq!(
            count, 5,
            "COUNT(*) WHERE hour >= 'h06' should be 5 (h06..h10), \
             got {count}. If 10, range predicate was ignored in ungrouped path."
        );
    }

    // ─── Typed (integer, date, boolean) dimensions ───────────────────────

    use datafusion::arrow::array::{
        ArrayRef, BooleanArray, Date32Array, Date64Array, Int8Array, Int16Array, Int32Array,
        UInt8Array, UInt16Array, UInt32Array, UInt64Array,
    };
    use datafusion::arrow::util::display::array_value_to_string;

    /// One row per entry of `dim`, metric `v` = 1, 2, 4, 8, ...
    fn typed_index(dim: ArrayRef) -> StarTreeIndex {
        let n = dim.len();
        let metric: Vec<i64> = (0..n).map(|i| 1_i64 << i).collect();
        let schema = Arc::new(Schema::new(vec![
            Field::new("d", dim.data_type().clone(), true),
            Field::new("v", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(schema, vec![dim, Arc::new(Int64Array::from(metric))])
            .expect("batch");
        let config = StarTreeConfig {
            dimensions_split_order: vec!["d".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "v".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 1,
        };
        StarTreeBuilder::build(&[batch], &config).expect("build")
    }

    fn sum_where(
        index: &StarTreeIndex,
        eq: &[&str],
        in_values: &[&str],
        range: (Option<(&str, bool)>, Option<(&str, bool)>),
        not_in: &[&str],
    ) -> Vec<(String, i64)> {
        let q = StarTreeQuerier::new(index);
        let predicates: Vec<DimensionPredicate> = eq
            .iter()
            .map(|v| DimensionPredicate {
                dimension: "d".to_owned(),
                value: (*v).to_owned(),
            })
            .collect();
        let ranges: Vec<DimensionRangePredicate> = if range.0.is_some() || range.1.is_some() {
            vec![DimensionRangePredicate {
                dimension: "d".to_owned(),
                lower: range.0.map(|(v, _)| v.to_owned()),
                lower_inclusive: range.0.is_some_and(|(_, i)| i),
                upper: range.1.map(|(v, _)| v.to_owned()),
                upper_inclusive: range.1.is_some_and(|(_, i)| i),
            }]
        } else {
            vec![]
        };
        let ins: Vec<DimensionInPredicate> = if in_values.is_empty() {
            vec![]
        } else {
            vec![DimensionInPredicate {
                dimension: "d".to_owned(),
                values: in_values.iter().map(|v| (*v).to_owned()).collect(),
            }]
        };
        let excl: Vec<DimensionExclusionPredicate> = if not_in.is_empty() {
            vec![]
        } else {
            vec![DimensionExclusionPredicate {
                dimension: "d".to_owned(),
                values: not_in.iter().map(|v| (*v).to_owned()).collect(),
            }]
        };
        let result = q
            .query(
                &predicates,
                &ranges,
                &ins,
                &excl,
                &["d".to_owned()],
                &[("v".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query");
        let sums = result.column(1).as_primitive::<Int64Type>();
        (0..result.num_rows())
            .map(|i| {
                (
                    array_value_to_string(result.column(0), i).unwrap(),
                    sums.value(i),
                )
            })
            .collect()
    }

    /// Check a typed dimension end to end. `values` are the rows' dimension
    /// values as text, in ascending order, one per row of `dim` (rows are
    /// given already sorted so the metric of row `i` is `1 << i`).
    fn check_typed_dimension(dim: ArrayRef, values: &[&str]) {
        let index = typed_index(Arc::clone(&dim));
        let dict_type = index.dictionaries[0].data_type();
        assert_eq!(dict_type, *dim.data_type());
        let row = |i: usize| (values[i].to_owned(), 1_i64 << i);

        // GROUP BY keeps the real type and orders by value.
        let all = sum_where(&index, &[], &[], (None, None), &[]);
        assert_eq!(all, (0..values.len()).map(row).collect::<Vec<_>>());
        let q = StarTreeQuerier::new(&index);
        let batch = q
            .query(
                &[],
                &[],
                &[],
                &[],
                &["d".to_owned()],
                &[("v".to_owned(), AggregationFunction::Sum)],
            )
            .unwrap();
        assert_eq!(batch.column(0).data_type(), dim.data_type());
        assert_eq!(batch.schema().field(0).data_type(), dim.data_type());

        let last = values.len() - 1;
        // Equality, first and last (type extremes), and an absent value.
        assert_eq!(
            sum_where(&index, &[values[0]], &[], (None, None), &[]),
            vec![row(0)]
        );
        assert_eq!(
            sum_where(&index, &[values[last]], &[], (None, None), &[]),
            vec![row(last)]
        );
        assert!(sum_where(&index, &["777777777777777777777"], &[], (None, None), &[]).is_empty());
        // IN with present and absent values.
        assert_eq!(
            sum_where(
                &index,
                &[],
                &[values[last], "777777777777777777777", values[0]],
                (None, None),
                &[]
            ),
            vec![row(0), row(last)]
        );
        // Range: strictly between first and last.
        assert_eq!(
            sum_where(
                &index,
                &[],
                &[],
                (Some((values[0], false)), Some((values[last], false))),
                &[]
            ),
            (1..last).map(row).collect::<Vec<_>>()
        );
        // Range inclusive on both ends is everything.
        assert_eq!(
            sum_where(
                &index,
                &[],
                &[],
                (Some((values[0], true)), Some((values[last], true))),
                &[]
            )
            .len(),
            values.len()
        );
        // NOT IN.
        assert_eq!(
            sum_where(&index, &[], &[], (None, None), &[values[0], values[last]]),
            (1..last).map(row).collect::<Vec<_>>()
        );

        // Round trip through the on-disk format answers the same.
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("typed.idx");
        index.write_to(&path).unwrap();
        let loaded = StarTreeIndex::read_from(&path).unwrap();
        assert_eq!(loaded.dictionaries[0].data_type(), *dim.data_type());
        assert_eq!(
            sum_where(&loaded, &[], &[values[last]], (None, None), &[]),
            vec![row(last)]
        );
        assert_eq!(sum_where(&loaded, &[], &[], (None, None), &[]), all);
    }

    #[test]
    fn typed_dimension_int8() {
        check_typed_dimension(
            Arc::new(Int8Array::from(vec![i8::MIN, -1, 0, 7, i8::MAX])),
            &["-128", "-1", "0", "7", "127"],
        );
    }

    #[test]
    fn typed_dimension_int16() {
        check_typed_dimension(
            Arc::new(Int16Array::from(vec![i16::MIN, -2, 3, i16::MAX])),
            &["-32768", "-2", "3", "32767"],
        );
    }

    #[test]
    fn typed_dimension_int32() {
        check_typed_dimension(
            Arc::new(Int32Array::from(vec![i32::MIN, -9, 9, 10, i32::MAX])),
            &["-2147483648", "-9", "9", "10", "2147483647"],
        );
    }

    #[test]
    fn typed_dimension_int64() {
        check_typed_dimension(
            Arc::new(Int64Array::from(vec![i64::MIN, -1, 0, 9, 10, i64::MAX])),
            &[
                "-9223372036854775808",
                "-1",
                "0",
                "9",
                "10",
                "9223372036854775807",
            ],
        );
    }

    #[test]
    fn typed_dimension_unsigned() {
        check_typed_dimension(
            Arc::new(UInt8Array::from(vec![0u8, 9, 10, u8::MAX])),
            &["0", "9", "10", "255"],
        );
        check_typed_dimension(
            Arc::new(UInt16Array::from(vec![0u16, 9, 10, u16::MAX])),
            &["0", "9", "10", "65535"],
        );
        check_typed_dimension(
            Arc::new(UInt32Array::from(vec![0u32, 9, 10, u32::MAX])),
            &["0", "9", "10", "4294967295"],
        );
        check_typed_dimension(
            Arc::new(UInt64Array::from(vec![0u64, 9, 1 << 63, u64::MAX])),
            &["0", "9", "9223372036854775808", "18446744073709551615"],
        );
    }

    #[test]
    fn typed_dimension_date_and_boolean() {
        // Date32 and Date64 render as dates; equality literals are the raw
        // day / millisecond counts the optimizer emits.
        let d32 = typed_index(Arc::new(Date32Array::from(vec![-1, 0, 19_000])));
        let rows = sum_where(&d32, &["19000"], &[], (None, None), &[]);
        assert_eq!(rows, vec![("2022-01-08".to_owned(), 4)]);
        let d64 = typed_index(Arc::new(Date64Array::from(vec![0, 86_400_000, i64::MAX])));
        assert_eq!(
            sum_where(&d64, &[], &["86400000"], (None, None), &[])
                .into_iter()
                .map(|(_, v)| v)
                .collect::<Vec<_>>(),
            vec![2]
        );
        let flags = typed_index(Arc::new(BooleanArray::from(vec![false, true])));
        assert_eq!(
            sum_where(&flags, &["true"], &[], (None, None), &[]),
            vec![("true".to_owned(), 2)]
        );
        assert_eq!(
            sum_where(&flags, &[], &[], (None, None), &["true"]),
            vec![("false".to_owned(), 1)]
        );
        assert_eq!(
            sum_where(&flags, &[], &[], (Some(("false", false)), None), &[]),
            vec![("true".to_owned(), 2)]
        );
        // "1" is not a boolean literal: an error, not "no match".
        let error = StarTreeQuerier::new(&flags)
            .query(
                &[DimensionPredicate {
                    dimension: "d".to_owned(),
                    value: "1".to_owned(),
                }],
                &[],
                &[],
                &[],
                &["d".to_owned()],
                &[("v".to_owned(), AggregationFunction::Sum)],
            )
            .expect_err("malformed boolean literal");
        assert!(error.to_string().contains("not a valid Boolean"), "{error}");
    }

    #[test]
    fn typed_dimension_malformed_range_bound_is_an_error() {
        let index = typed_index(Arc::new(Int32Array::from(vec![1, 2, 3])));
        let q = StarTreeQuerier::new(&index);
        let error = q
            .query(
                &[],
                &[DimensionRangePredicate {
                    dimension: "d".to_owned(),
                    lower: Some("1.5".to_owned()),
                    lower_inclusive: true,
                    upper: None,
                    upper_inclusive: false,
                }],
                &[],
                &[],
                &["d".to_owned()],
                &[("v".to_owned(), AggregationFunction::Sum)],
            )
            .expect_err("a non-integer bound must not be ignored");
        assert!(error.to_string().contains("not a valid"), "{error}");
    }

    /// NULL is a group of its own and matches no comparison. Rows: 1 (v=1),
    /// NULL (v=2), 3 (v=4), NULL (v=8).
    fn check_null_group(dim: ArrayRef, first: &str, third: &str) {
        let index = typed_index(dim);
        let q = StarTreeQuerier::new(&index);
        let run = |ranges: &[DimensionRangePredicate],
                   ins: &[DimensionInPredicate],
                   excl: &[DimensionExclusionPredicate]| {
            let batch = q
                .query(
                    &[],
                    ranges,
                    ins,
                    excl,
                    &["d".to_owned()],
                    &[("v".to_owned(), AggregationFunction::Sum)],
                )
                .unwrap();
            let sums = batch.column(1).as_primitive::<Int64Type>();
            (0..batch.num_rows())
                .map(|i| {
                    (
                        (!batch.column(0).is_null(i))
                            .then(|| array_value_to_string(batch.column(0), i).unwrap()),
                        sums.value(i),
                    )
                })
                .collect::<Vec<_>>()
        };
        let named = |name: &str| Some(name.to_owned());
        assert_eq!(
            run(&[], &[], &[]),
            vec![(named(first), 1), (named(third), 4), (None, 10)],
            "NULL is its own group, not merged into the smallest value"
        );
        // IN and equality never match NULL.
        let in_both = DimensionInPredicate {
            dimension: "d".to_owned(),
            values: vec![first.to_owned(), third.to_owned()],
        };
        assert_eq!(
            run(&[], &[in_both], &[]),
            vec![(named(first), 1), (named(third), 4)]
        );
        // NOT IN excludes NULL too (NULL != x is not true).
        let not_first = DimensionExclusionPredicate {
            dimension: "d".to_owned(),
            values: vec![first.to_owned()],
        };
        assert_eq!(run(&[], &[], &[not_first]), vec![(named(third), 4)]);
        // An unbounded range does not match NULL.
        let at_least_first = DimensionRangePredicate {
            dimension: "d".to_owned(),
            lower: Some(first.to_owned()),
            lower_inclusive: true,
            upper: None,
            upper_inclusive: false,
        };
        assert_eq!(
            run(&[at_least_first], &[], &[]),
            vec![(named(first), 1), (named(third), 4)]
        );
        // The field is nullable and survives the file format.
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("nulls.idx");
        index.write_to(&path).unwrap();
        let loaded = StarTreeIndex::read_from(&path).unwrap();
        assert!(loaded.dictionaries[0].has_null());
        let batch = StarTreeQuerier::new(&loaded)
            .query(
                &[],
                &[],
                &[],
                &[],
                &["d".to_owned()],
                &[("v".to_owned(), AggregationFunction::Sum)],
            )
            .unwrap();
        assert!(batch.schema().field(0).is_nullable());
        assert_eq!(batch.column(0).null_count(), 1);
    }

    #[test]
    fn null_dimension_values_are_their_own_group() {
        check_null_group(
            Arc::new(Int32Array::from(vec![Some(1), None, Some(3), None])),
            "1",
            "3",
        );
        check_null_group(
            Arc::new(StringArray::from(vec![Some("a"), None, Some("c"), None])),
            "a",
            "c",
        );
        check_null_group(
            Arc::new(UInt64Array::from(vec![Some(1), None, Some(3), None])),
            "1",
            "3",
        );
    }

    /// Every predicate on a dimension applies, not just one per kind: an IN or
    /// NOT IN beside a range or an equality used to be ignored.
    #[test]
    fn predicates_on_one_dimension_combine() {
        // Rows d = 1..=5 with metric 1, 2, 4, 8, 16.
        let index = typed_index(Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])));
        let sums = |eq: &[&str],
                    ranges: &[(Option<(&str, bool)>, Option<(&str, bool)>)],
                    in_values: &[&str],
                    not_in: &[&str]| {
            let q = StarTreeQuerier::new(&index);
            let predicates: Vec<DimensionPredicate> = eq
                .iter()
                .map(|v| DimensionPredicate {
                    dimension: "d".to_owned(),
                    value: (*v).to_owned(),
                })
                .collect();
            let ranges: Vec<DimensionRangePredicate> = ranges
                .iter()
                .map(|(lower, upper)| DimensionRangePredicate {
                    dimension: "d".to_owned(),
                    lower: lower.map(|(v, _)| v.to_owned()),
                    lower_inclusive: lower.is_some_and(|(_, i)| i),
                    upper: upper.map(|(v, _)| v.to_owned()),
                    upper_inclusive: upper.is_some_and(|(_, i)| i),
                })
                .collect();
            let ins: Vec<DimensionInPredicate> = (!in_values.is_empty())
                .then(|| DimensionInPredicate {
                    dimension: "d".to_owned(),
                    values: in_values.iter().map(|v| (*v).to_owned()).collect(),
                })
                .into_iter()
                .collect();
            let excl: Vec<DimensionExclusionPredicate> = (!not_in.is_empty())
                .then(|| DimensionExclusionPredicate {
                    dimension: "d".to_owned(),
                    values: not_in.iter().map(|v| (*v).to_owned()).collect(),
                })
                .into_iter()
                .collect();
            let batch = q
                .query(
                    &predicates,
                    &ranges,
                    &ins,
                    &excl,
                    &[],
                    &[("v".to_owned(), AggregationFunction::Sum)],
                )
                .unwrap();
            if batch.num_rows() == 0 {
                None
            } else {
                Some(batch.column(0).as_primitive::<Int64Type>().value(0))
            }
        };
        let gt = |v| (Some((v, false)), None);
        // IN (2,3,4) AND d > 2 => 3, 4
        assert_eq!(sums(&[], &[gt("2")], &["2", "3", "4"], &[]), Some(4 + 8));
        // d != 3 AND d > 2 => 4, 5
        assert_eq!(sums(&[], &[gt("2")], &[], &["3"]), Some(8 + 16));
        // d = 3 AND d > 2 => 3; d = 3 AND d > 3 => nothing
        assert_eq!(sums(&["3"], &[gt("2")], &[], &[]), Some(4));
        assert_eq!(sums(&["3"], &[gt("3")], &[], &[]), None);
        // d = 3 AND IN (2) => nothing; d = 3 AND IN (3, 4) => 3
        assert_eq!(sums(&["3"], &[], &["2"], &[]), None);
        assert_eq!(sums(&["3"], &[], &["3", "4"], &[]), Some(4));
        // two ranges on one dimension intersect: d > 1 AND d < 5 => 2,3,4
        let lt5 = (None, Some(("5", false)));
        assert_eq!(sums(&[], &[gt("1"), lt5], &[], &[]), Some(2 + 4 + 8));
        // IN + NOT IN + range
        assert_eq!(
            sums(&[], &[gt("1")], &["2", "3", "4", "5"], &["3"]),
            Some(2 + 8 + 16)
        );
        // an equality that the range excludes
        assert_eq!(sums(&["1"], &[gt("1")], &[], &[]), None);
    }
}
