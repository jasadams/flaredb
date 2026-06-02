use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{
    ArrayRef, BinaryArray, Float64Array, Int32Array, Int64Array, StringArray,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;

use super::builder::StarTreeIndex;
use super::config::AggregationFunction;
use super::dictionary::STAR_VALUE;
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

/// Queries a deserialized [`StarTreeIndex`] using tree traversal to return
/// pre-computed aggregation results.
///
/// The querier walks the star-tree matching predicates against dimension
/// values, follows star nodes for non-filtered non-grouped dimensions,
/// and collects `aggregated_doc_id`s from terminal nodes. It then indexes
/// into the aggregated `RecordBatch` to extract pre-computed values and
/// decodes dimension dictionaries back to string values in the output.
#[derive(Debug)]
pub struct StarTreeQuerier<'a> {
    index: &'a StarTreeIndex,
}

impl<'a> StarTreeQuerier<'a> {
    /// Create a new querier wrapping the given star-tree index.
    pub const fn new(index: &'a StarTreeIndex) -> Self {
        Self { index }
    }

    /// Execute a query against the star-tree index.
    ///
    /// # Arguments
    ///
    /// - `predicates`: Equality filters on dimension columns (WHERE clauses).
    /// - `range_predicates`: Range filters on dimension columns.
    /// - `exclusion_predicates`: Exclusion filters (NOT IN / !=) on dimension columns.
    /// - `group_by`: Dimension columns to group results by.
    /// - `agg_funcs`: `(column_name, function)` pairs specifying which
    ///   pre-computed metrics to extract. Each pair must match an entry in
    ///   the index's `metric_specs`.
    ///
    /// # Returns
    ///
    /// A `RecordBatch` with:
    /// - One `Utf8` column per `group_by` dimension (decoded from dictionary)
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
    pub fn query(
        &self,
        predicates: &[DimensionPredicate],
        range_predicates: &[DimensionRangePredicate],
        exclusion_predicates: &[DimensionExclusionPredicate],
        group_by: &[String],
        agg_funcs: &[(String, AggregationFunction)],
    ) -> Result<RecordBatch> {
        let t_total = std::time::Instant::now();
        let num_dimensions = self.index.dictionaries.len();

        let Some(resolved_predicates) = self.resolve_predicates(predicates, num_dimensions)? else {
            return self.empty_result(group_by, agg_funcs);
        };

        let resolved_ranges = self.resolve_range_predicates(range_predicates, num_dimensions)?;
        // If resolve returned empty vec for a non-empty input, range is unsatisfiable.
        if !range_predicates.is_empty() && resolved_ranges.is_empty() {
            return self.empty_result(group_by, agg_funcs);
        }

        let resolved_exclusions =
            self.resolve_exclusion_predicates(exclusion_predicates, num_dimensions)?;
        // If any exclusion predicate has zero matching dict IDs, the
        // exclusion eliminates ALL values — query is unsatisfiable.
        if resolved_exclusions
            .iter()
            .any(|ep| ep.matching_dict_ids.is_empty())
        {
            return self.empty_result(group_by, agg_funcs);
        }

        let resolved_group_by = self.resolve_group_by(group_by, num_dimensions)?;
        let resolved_metrics = self.resolve_metrics(agg_funcs)?;

        // Phase 1: traverse tree, collecting pre-aggregated row IDs and
        // leaf ranges. No per-row iteration for leaf nodes — just record
        // the (start, end) range with the key prefix from ancestor nodes.
        let t0 = std::time::Instant::now();
        let ctx = TraversalContext {
            predicates: &resolved_predicates,
            range_predicates: &resolved_ranges,
            exclusion_predicates: &resolved_exclusions,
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
            let Some(encoded_value) = self.index.dictionaries[dim_idx].encode(&pred.value) else {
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
    /// Returns an empty `Vec` if any range predicate resolves to an empty
    /// range (no values match), signalling the query is unsatisfiable.
    fn resolve_range_predicates(
        &self,
        range_predicates: &[DimensionRangePredicate],
        num_dimensions: usize,
    ) -> Result<Vec<ResolvedRangePredicate>> {
        let mut resolved = Vec::with_capacity(range_predicates.len());

        for rp in range_predicates {
            let dim_idx = self.find_dimension_index(&rp.dimension, num_dimensions)?;
            let dict = &self.index.dictionaries[dim_idx];
            let values = dict.values();

            // Binary search for lower bound.
            let start = match &rp.lower {
                Some(lower) => {
                    let pos = values.partition_point(|v| v.as_str() < lower.as_str());
                    if rp.lower_inclusive {
                        pos
                    } else {
                        // Exclusive: skip the exact match if present.
                        if pos < values.len() && values[pos] == *lower {
                            pos + 1
                        } else {
                            pos
                        }
                    }
                }
                None => 0,
            };

            // Binary search for upper bound.
            let end = match &rp.upper {
                Some(upper) => {
                    if rp.upper_inclusive {
                        // partition_point gives first > upper, which is our exclusive end.
                        values.partition_point(|v| v.as_str() <= upper.as_str())
                    } else {
                        // Exclusive: stop before the exact match.
                        values.partition_point(|v| v.as_str() < upper.as_str())
                    }
                }
                None => values.len(),
            };

            if start >= end {
                // Empty range — no values match. Return empty vec which
                // will produce an empty result (same as equality predicate
                // not found in dictionary).
                return Ok(vec![]);
            }

            #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
            resolved.push(ResolvedRangePredicate {
                dimension_idx: dim_idx,
                start_dict_id: start as i32,
                end_dict_id: end as i32,
            });
        }

        Ok(resolved)
    }

    /// Resolve exclusion predicates to sets of matching dict IDs.
    ///
    /// For each exclusion predicate, builds the set of excluded dict IDs
    /// from the dimension's dictionary, then computes the complement
    /// (all dict IDs minus excluded ones) as the "matching" set.
    /// Multiple predicates on the same dimension are merged by
    /// intersecting their matching sets (AND semantics).
    fn resolve_exclusion_predicates(
        &self,
        exclusions: &[DimensionExclusionPredicate],
        num_dimensions: usize,
    ) -> Result<Vec<ResolvedExclusionPredicate>> {
        let mut by_dim: HashMap<usize, HashSet<i32>> = HashMap::new();

        for ep in exclusions {
            let dim_idx = self.find_dimension_index(&ep.dimension, num_dimensions)?;
            let dict = &self.index.dictionaries[dim_idx];

            let excluded_ids: HashSet<i32> =
                ep.values.iter().filter_map(|v| dict.encode(v)).collect();

            #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
            let matching: HashSet<i32> = (0..dict.len())
                .map(|i| i as i32)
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
            .map(
                |(dimension_idx, matching_dict_ids)| ResolvedExclusionPredicate {
                    dimension_idx,
                    matching_dict_ids,
                },
            )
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

    /// Resolve requested `(column, function)` pairs to column indices in the
    /// aggregated `RecordBatch`.
    fn resolve_metrics(
        &self,
        agg_funcs: &[(String, AggregationFunction)],
    ) -> Result<Vec<ResolvedMetric>> {
        let num_dimensions = self.index.dictionaries.len();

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

                let col_idx = num_dimensions + metric_offset;
                let data_type = self.index.records.schema().field(col_idx).data_type().clone();

                Ok(ResolvedMetric {
                    col_idx,
                    data_type,
                    function: *func,
                })
            })
            .collect()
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
                    .exclusion_predicates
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
                .exclusion_predicates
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
            .exclusion_predicates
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
            // No predicate, not group-by — follow star node.
            for idx in first_child..last_child {
                let child = &self.index.nodes[idx];
                if child.dimension_value == STAR_VALUE {
                    self.traverse_node(ctx, idx, dim_values_so_far, collected)?;
                    return Ok(());
                }
            }
            if last_child - first_child == 1 {
                self.traverse_node(ctx, first_child, dim_values_so_far, collected)?;
            } else {
                bail!(
                    "node {node_idx}: no star node found and {} children (expected 1)",
                    last_child - first_child
                );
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
        // Dimension values are dictionary-encoded i32s. We pack up to 4
        // into a u128 key to avoid Vec allocation per row.
        let dim_arrays: Vec<&Int32Array> = resolved_group_by
            .iter()
            .map(|&dim_idx| {
                self.index
                    .records
                    .column(dim_idx)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("dimension column should be Int32")
            })
            .collect();

        let pred_arrays: Vec<(usize, i32, &Int32Array)> = ctx
            .predicates
            .iter()
            .map(|p| {
                let arr = self
                    .index
                    .records
                    .column(p.dimension_idx)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("dimension column should be Int32");
                (p.dimension_idx, p.encoded_value, arr)
            })
            .collect();

        // Range predicate arrays for leaf scanning: (dim_idx, start_id, end_id, array).
        let range_pred_arrays: Vec<(usize, i32, i32, &Int32Array)> = ctx
            .range_predicates
            .iter()
            .map(|rp| {
                let arr = self
                    .index
                    .records
                    .column(rp.dimension_idx)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("dimension column should be Int32");
                (rp.dimension_idx, rp.start_dict_id, rp.end_dict_id, arr)
            })
            .collect();

        // Exclusion predicate arrays for leaf scanning: (dim_idx, matching_ids, array).
        let exclusion_pred_arrays: Vec<(usize, &HashSet<i32>, &Int32Array)> = ctx
            .exclusion_predicates
            .iter()
            .map(|ep| {
                let arr = self
                    .index
                    .records
                    .column(ep.dimension_idx)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("dimension column should be Int32");
                (ep.dimension_idx, &ep.matching_dict_ids, arr)
            })
            .collect();

        // Build metric source arrays once.
        let metric_sources = self.prepare_metric_sources(resolved_metrics)?;

        // Inline aggregation: accumulate metrics directly per group.
        let mut groups: HashMap<u128, GroupAccumulator> = HashMap::new();

        for item in collected {
            match item {
                CollectedItem::PreAggregated { row_id, group_key } => {
                    let packed = pack_key(group_key);
                    let acc = groups.entry(packed).or_insert_with(|| {
                        GroupAccumulator::new(group_key.clone(), resolved_metrics.len())
                    });
                    acc.add_row(*row_id as usize, &metric_sources, resolved_metrics);
                }
                CollectedItem::LeafRange {
                    start,
                    end,
                    key_prefix,
                    next_dim,
                } => {
                    let remaining_preds: Vec<&(usize, i32, &Int32Array)> = pred_arrays
                        .iter()
                        .filter(|(dim_idx, _, _)| *dim_idx >= *next_dim)
                        .collect();

                    // Range predicate arrays for remaining dimensions.
                    let remaining_range_arrays: Vec<&(usize, i32, i32, &Int32Array)> =
                        range_pred_arrays
                            .iter()
                            .filter(|(dim_idx, _, _, _)| *dim_idx >= *next_dim)
                            .collect();

                    // Exclusion predicate arrays for remaining dimensions.
                    let remaining_exclusion_arrays: Vec<&(usize, &HashSet<i32>, &Int32Array)> =
                        exclusion_pred_arrays
                            .iter()
                            .filter(|(dim_idx, _, _)| *dim_idx >= *next_dim)
                            .collect();

                    let remaining_gb_indices: Vec<usize> = resolved_group_by
                        .iter()
                        .enumerate()
                        .filter(|&(_, &dim_idx)| dim_idx >= *next_dim)
                        .map(|(pos, _)| pos)
                        .collect();

                    let prefix_gb_count = resolved_group_by.len() - remaining_gb_indices.len();

                    for row in (*start as usize)..(*end as usize) {
                        // Check equality predicates.
                        if remaining_preds
                            .iter()
                            .any(|(_, val, arr)| arr.value(row) != *val)
                        {
                            continue;
                        }
                        // Check range predicates on remaining dimensions.
                        if remaining_range_arrays
                            .iter()
                            .any(|(_, start_id, end_id, arr)| {
                                let v = arr.value(row);
                                v < *start_id || v >= *end_id
                            })
                        {
                            continue;
                        }
                        // Check exclusion predicates on remaining dimensions.
                        if remaining_exclusion_arrays
                            .iter()
                            .any(|(_, matching_ids, arr)| {
                                let v = arr.value(row);
                                !matching_ids.contains(&v)
                            })
                        {
                            continue;
                        }

                        // Build packed key inline — no heap allocation.
                        let packed = pack_key_inline(
                            &key_prefix[..prefix_gb_count],
                            &remaining_gb_indices,
                            &dim_arrays,
                            row,
                        );

                        let acc = groups.entry(packed).or_insert_with(|| {
                            let mut key = Vec::with_capacity(resolved_group_by.len());
                            key.extend_from_slice(&key_prefix[..prefix_gb_count]);
                            for &gb_pos in &remaining_gb_indices {
                                key.push(dim_arrays[gb_pos].value(row));
                            }
                            GroupAccumulator::new(key, resolved_metrics.len())
                        });
                        acc.add_row(row, &metric_sources, resolved_metrics);
                    }
                }
            }
        }

        self.build_output_from_accumulators(&groups, resolved_group_by, resolved_metrics)
    }

    fn prepare_metric_sources(
        &self,
        resolved_metrics: &[ResolvedMetric],
    ) -> Result<Vec<MetricSource<'a>>> {
        resolved_metrics
            .iter()
            .map(|rm| {
                let col = self.index.records.column(rm.col_idx);
                match rm.data_type {
                    DataType::Int64 => {
                        let arr = col
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .context("expected Int64Array")?;
                        Ok(MetricSource::Int64(arr))
                    }
                    DataType::Float64 => {
                        let arr = col
                            .as_any()
                            .downcast_ref::<Float64Array>()
                            .context("expected Float64Array")?;
                        Ok(MetricSource::Float64(arr))
                    }
                    DataType::Binary => {
                        let arr = col
                            .as_any()
                            .downcast_ref::<BinaryArray>()
                            .context("expected BinaryArray")?;
                        Ok(MetricSource::Binary(arr))
                    }
                    ref other => bail!("unexpected metric type: {other}"),
                }
            })
            .collect()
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

        let num_output = sorted_groups.len();
        let mut fields: Vec<Field> =
            Vec::with_capacity(resolved_group_by.len() + resolved_metrics.len());
        let mut columns: Vec<ArrayRef> =
            Vec::with_capacity(resolved_group_by.len() + resolved_metrics.len());

        for (key_pos, &dim_idx) in resolved_group_by.iter().enumerate() {
            let dim_name = self.index.dictionaries[dim_idx].column_name();
            fields.push(Field::new(dim_name, DataType::Utf8, false));

            let mut values: Vec<String> = Vec::with_capacity(num_output);
            for acc in &sorted_groups {
                let decoded = self.index.dictionaries[dim_idx]
                    .decode(acc.dim_key[key_pos])
                    .with_context(|| {
                        format!(
                            "failed to decode value {} for dimension '{dim_name}'",
                            acc.dim_key[key_pos]
                        )
                    })?;
                values.push(decoded.to_owned());
            }
            columns.push(Arc::new(StringArray::from(values)));
        }

        for (m_idx, rm) in resolved_metrics.iter().enumerate() {
            let field_name = self.index.records.schema().field(rm.col_idx).name().clone();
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

    /// Build output directly from a list of (row_id, group_key) pairs
    /// where every key is unique (no grouping needed).
    #[allow(clippy::cast_sign_loss)]
    fn build_output_from_rows(
        &self,
        rows: &[(i32, &[i32])],
        resolved_group_by: &[usize],
        resolved_metrics: &[ResolvedMetric],
    ) -> Result<RecordBatch> {
        let num_rows = rows.len();
        let mut fields: Vec<Field> =
            Vec::with_capacity(resolved_group_by.len() + resolved_metrics.len());
        let mut columns: Vec<ArrayRef> =
            Vec::with_capacity(resolved_group_by.len() + resolved_metrics.len());

        for (key_pos, &dim_idx) in resolved_group_by.iter().enumerate() {
            let dim_name = self.index.dictionaries[dim_idx].column_name();
            fields.push(Field::new(dim_name, DataType::Utf8, false));

            let mut values: Vec<String> = Vec::with_capacity(num_rows);
            for &(_, key) in rows {
                let encoded = key[key_pos];
                let decoded = self.index.dictionaries[dim_idx]
                    .decode(encoded)
                    .with_context(|| {
                        format!("failed to decode value {encoded} for dimension '{dim_name}'")
                    })?;
                values.push(decoded.to_owned());
            }
            columns.push(Arc::new(StringArray::from(values)));
        }

        for rm in resolved_metrics {
            let source_col = self.index.records.column(rm.col_idx);
            let field_name = self.index.records.schema().field(rm.col_idx).name().clone();
            fields.push(Field::new(&field_name, rm.data_type.clone(), false));

            let array: ArrayRef = match rm.data_type {
                DataType::Int64 => {
                    let src = source_col
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .context("expected Int64Array")?;
                    let values: Vec<i64> = rows
                        .iter()
                        .map(|&(row_id, _)| src.value(row_id as usize))
                        .collect();
                    Arc::new(Int64Array::from(values))
                }
                DataType::Float64 => {
                    let src = source_col
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .context("expected Float64Array")?;
                    let values: Vec<f64> = rows
                        .iter()
                        .map(|&(row_id, _)| src.value(row_id as usize))
                        .collect();
                    Arc::new(Float64Array::from(values))
                }
                DataType::Binary => {
                    let src = source_col
                        .as_any()
                        .downcast_ref::<BinaryArray>()
                        .context("expected BinaryArray")?;
                    let values: Vec<&[u8]> = rows
                        .iter()
                        .map(|&(row_id, _)| src.value(row_id as usize))
                        .collect();
                    Arc::new(BinaryArray::from(values))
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

/// Pack a slice of i32 dimension values into a u128 for HashMap key.
/// Supports up to 4 dimensions (32 bits each). For >4 dims, the extra
/// values are truncated — collisions are resolved by storing the full
/// key in the accumulator.
fn pack_key(values: &[i32]) -> u128 {
    let mut packed: u128 = 0;
    for (i, &v) in values.iter().take(4).enumerate() {
        #[allow(clippy::cast_sign_loss)]
        let bits = v as u32 as u128;
        packed |= bits << (i * 32);
    }
    packed
}

/// Pack a key inline from a prefix and remaining dimension array values.
fn pack_key_inline(
    prefix: &[i32],
    remaining_gb_indices: &[usize],
    dim_arrays: &[&Int32Array],
    row: usize,
) -> u128 {
    let mut packed: u128 = 0;
    let mut slot = 0;
    for &v in prefix {
        if slot < 4 {
            #[allow(clippy::cast_sign_loss)]
            let bits = v as u32 as u128;
            packed |= bits << (slot * 32);
        }
        slot += 1;
    }
    for &gb_pos in remaining_gb_indices {
        if slot < 4 {
            #[allow(clippy::cast_sign_loss)]
            let bits = dim_arrays[gb_pos].value(row) as u32 as u128;
            packed |= bits << (slot * 32);
        }
        slot += 1;
    }
    packed
}

// ─── Metric sources and inline accumulation ─────────────────────────────

enum MetricSource<'a> {
    Int64(&'a Int64Array),
    Float64(&'a Float64Array),
    Binary(&'a BinaryArray),
}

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

    fn add_row(&mut self, row: usize, sources: &[MetricSource<'_>], metrics: &[ResolvedMetric]) {
        for (i, (src, rm)) in sources.iter().zip(metrics).enumerate() {
            match src {
                MetricSource::Int64(arr) => {
                    let v = arr.value(row);
                    if !self.initialized {
                        self.i64_values[i] = v;
                    } else {
                        match rm.function {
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
                    }
                }
                MetricSource::Float64(arr) => {
                    let v = arr.value(row);
                    if !self.initialized {
                        self.f64_values[i] = v;
                    } else {
                        match rm.function {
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
                    }
                }
                MetricSource::Binary(arr) => {
                    let bytes = arr.value(row);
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
        }
        self.initialized = true;
    }
}

// ─── Internal types ──────────────────────────────────────────────────────

/// Immutable context for tree traversal, avoiding parameter threading.
struct TraversalContext<'a> {
    predicates: &'a [ResolvedPredicate],
    range_predicates: &'a [ResolvedRangePredicate],
    exclusion_predicates: &'a [ResolvedExclusionPredicate],
    group_by_dims: &'a [usize],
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

/// An exclusion predicate resolved to a set of matching dict IDs.
///
/// The "matching" set contains all dict IDs EXCEPT those corresponding
/// to the excluded values. During traversal, only children whose dict
/// ID is in this set are visited.
struct ResolvedExclusionPredicate {
    dimension_idx: usize,
    /// Dict IDs that MATCH (i.e., all IDs minus excluded ones).
    matching_dict_ids: HashSet<i32>,
}

/// A resolved metric: column index in the aggregated `RecordBatch`, its
/// data type, and the aggregation function for merging duplicates.
struct ResolvedMetric {
    col_idx: usize,
    data_type: DataType,
    function: AggregationFunction,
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
        // For this test we need a deeper tree. Build with max_leaf_records=1
        // so the tree splits down to the city level.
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
                &["city".to_owned()],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            2,
            "WHERE country='JP' GROUP BY city should return 2 rows (Osaka, Tokyo)"
        );

        // Schema: [city (Utf8), population_SUM (Int64)].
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
        // Build with small threshold so city-level nodes exist.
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

        // GROUP BY city with no country filter → follow star for country,
        // then iterate non-star children at city level.
        let result = querier
            .query(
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

        // Total aggregation: no predicates, no group-by.
        let result = querier
            .query(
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

        // WHERE country='US' GROUP BY country → single row for US.
        let result = querier
            .query(
                &[DimensionPredicate {
                    dimension: "country".to_owned(),
                    value: "US".to_owned(),
                }],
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

    // ─── Leaf scanning: predicate on earlier dim, GROUP BY later dim ────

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

        // WHERE country='US' GROUP BY device — country node is a leaf
        let result = querier
            .query(
                &[DimensionPredicate {
                    dimension: "country".to_owned(),
                    value: "US".to_owned(),
                }],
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

        // GROUP BY device (no predicate) — follow star node, which is a leaf
        let result = querier
            .query(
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

        // SUM WHERE device='mobile' — predicate on deeper dimension at leaf
        let result = querier
            .query(
                &[DimensionPredicate {
                    dimension: "device".to_owned(),
                    value: "mobile".to_owned(),
                }],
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

    // ─── Range predicate tests ─────────────────────────────────────────

    #[test]
    fn query_range_predicate_lower_bound() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);
        // WHERE country >= 'JP' → JP and US (DE excluded)
        // Dictionary: DE=0, JP=1, US=2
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
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");
        assert_eq!(result.num_rows(), 1);
        let pop = result.column(0).as_primitive::<Int64Type>();
        // JP (14M) + US (14.7M) = 28.7M
        assert_eq!(pop.value(0), 28_700_000);
    }

    #[test]
    fn query_range_predicate_both_bounds() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);
        // WHERE country >= 'DE' AND country < 'US' → DE and JP
        // Dictionary: DE=0, JP=1, US=2
        let result = querier
            .query(
                &[],
                &[DimensionRangePredicate {
                    dimension: "country".to_owned(),
                    lower: Some("DE".to_owned()),
                    lower_inclusive: true,
                    upper: Some("US".to_owned()),
                    upper_inclusive: false,
                }],
                &[],
                &[],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");
        assert_eq!(result.num_rows(), 1);
        let pop = result.column(0).as_primitive::<Int64Type>();
        // DE (5.2M) + JP (14M) = 19.2M
        assert_eq!(pop.value(0), 19_200_000);
    }

    #[test]
    fn query_range_predicate_with_group_by() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);
        // WHERE country >= 'JP' GROUP BY country → JP, US as separate rows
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
                &["country".to_owned()],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");
        assert_eq!(
            result.num_rows(),
            2,
            "range >= 'JP' GROUP BY country should return JP and US"
        );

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
            vec![("JP", 14_000_000), ("US", 14_700_000)],
            "each country in range should have correct population"
        );
    }

    #[test]
    fn query_range_predicate_no_match_returns_empty() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);
        // WHERE country > 'ZZ' → no values above ZZ in dictionary
        let result = querier
            .query(
                &[],
                &[DimensionRangePredicate {
                    dimension: "country".to_owned(),
                    lower: Some("ZZ".to_owned()),
                    lower_inclusive: false,
                    upper: None,
                    upper_inclusive: false,
                }],
                &[],
                &[],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("empty range should return empty result, not error");
        assert_eq!(
            result.num_rows(),
            0,
            "range with no matching values should yield zero rows"
        );
    }

    #[test]
    fn query_range_predicate_combined_with_equality() {
        // Range on country, equality on city — different dimensions.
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

        // WHERE country >= 'JP' AND city = 'Tokyo'
        // Range resolves to JP, US; equality filters to Tokyo only (which is in JP).
        let result = querier
            .query(
                &[DimensionPredicate {
                    dimension: "city".to_owned(),
                    value: "Tokyo".to_owned(),
                }],
                &[DimensionRangePredicate {
                    dimension: "country".to_owned(),
                    lower: Some("JP".to_owned()),
                    lower_inclusive: true,
                    upper: None,
                    upper_inclusive: false,
                }],
                &[],
                &[],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");
        assert_eq!(result.num_rows(), 1);
        let pop = result.column(0).as_primitive::<Int64Type>();
        assert_eq!(
            pop.value(0),
            14_000_000,
            "only Tokyo in JP/US range should match"
        );
    }

    // ─── Range predicate at leaf level (aggregate_collected path) ───────

    #[test]
    fn query_range_predicate_at_leaf_level() {
        // Build a tree with high max_leaf_records so city-level nodes
        // are never split — forcing range predicates on city to be
        // resolved in the aggregate_collected leaf scan path.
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
            max_leaf_records: 100,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");
        let querier = StarTreeQuerier::new(&index);

        // Range on city (deeper dimension at leaf level).
        // city dict: Berlin=0, LA=1, Munich=2, NYC=3
        // WHERE city >= 'LA' AND city < 'NYC' → LA and Munich
        let result = querier
            .query(
                &[],
                &[DimensionRangePredicate {
                    dimension: "city".to_owned(),
                    lower: Some("LA".to_owned()),
                    lower_inclusive: true,
                    upper: Some("NYC".to_owned()),
                    upper_inclusive: false,
                }],
                &[],
                &["city".to_owned()],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(result.num_rows(), 2, "should have LA and Munich");

        let city_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("city column should be StringArray");
        let pop_col = result.column(1).as_primitive::<Int64Type>();

        let mut results: Vec<(&str, i64)> = (0..result.num_rows())
            .map(|i| (city_col.value(i), pop_col.value(i)))
            .collect();
        results.sort_by_key(|(c, _)| c.to_owned());

        assert_eq!(
            results,
            vec![("LA", 200), ("Munich", 400)],
            "leaf-level range should filter to LA and Munich only"
        );
    }

    // ─── Exclusion predicate tests ────────────────────────────────────

    #[test]
    fn query_exclusion_not_eq_single_value() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);

        // WHERE country != 'DE' → JP (14M) + US (14.7M) = 28.7M
        let result = querier
            .query(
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
        assert_eq!(
            pop.value(0),
            28_700_000,
            "excluding DE should give JP + US = 28,700,000"
        );
    }

    #[test]
    fn query_exclusion_not_eq_empty_string() {
        // Build an index where one city is an empty string — the dashboard
        // use case for filtering out "blank" dimension values.
        let batch = make_batch(
            &["US", "US", "DE"],
            &["NYC", "", "Berlin"],
            &[100, 200, 300],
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

        // WHERE city != '' → NYC (100) + Berlin (300) = 400
        let result = querier
            .query(
                &[],
                &[],
                &[DimensionExclusionPredicate {
                    dimension: "city".to_owned(),
                    values: vec![String::new()],
                }],
                &[],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(result.num_rows(), 1);
        let pop = result.column(0).as_primitive::<Int64Type>();
        assert_eq!(
            pop.value(0),
            400,
            "excluding empty-string city should give NYC + Berlin = 400"
        );
    }

    #[test]
    fn query_exclusion_with_group_by() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);

        // WHERE country != 'DE' GROUP BY country → JP, US as separate rows
        let result = querier
            .query(
                &[],
                &[],
                &[DimensionExclusionPredicate {
                    dimension: "country".to_owned(),
                    values: vec!["DE".to_owned()],
                }],
                &["country".to_owned()],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            2,
            "excluding DE with GROUP BY country should return JP and US"
        );

        let country_col = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("country column should be StringArray");
        let pop_col = result.column(1).as_primitive::<Int64Type>();

        let mut results: Vec<(&str, i64)> = (0..result.num_rows())
            .map(|i| (country_col.value(i), pop_col.value(i)))
            .collect();
        results.sort_by_key(|(c, _)| c.to_owned());

        assert_eq!(
            results,
            vec![("JP", 14_000_000), ("US", 14_700_000)],
            "each non-excluded country should have the correct population"
        );
    }

    #[test]
    fn query_exclusion_combined_with_equality() {
        // WHERE country = 'US' AND city != 'NYC'
        // US cities: NYC (8M), LA (4M), Chicago (2.7M)
        // Excluding NYC → LA + Chicago = 6.7M
        let batch = make_batch(
            &["US", "US", "US", "DE", "DE", "JP"],
            &["NYC", "LA", "Chicago", "Berlin", "Munich", "Tokyo"],
            &[
                8_000_000, 4_000_000, 2_700_000, 3_700_000, 1_500_000, 14_000_000,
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
                    value: "US".to_owned(),
                }],
                &[],
                &[DimensionExclusionPredicate {
                    dimension: "city".to_owned(),
                    values: vec!["NYC".to_owned()],
                }],
                &[],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(result.num_rows(), 1);
        let pop = result.column(0).as_primitive::<Int64Type>();
        assert_eq!(
            pop.value(0),
            6_700_000,
            "US minus NYC should be LA + Chicago = 6,700,000"
        );
    }

    #[test]
    fn query_exclusion_not_in_multiple_values() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);

        // WHERE country NOT IN ('DE', 'JP') → US only = 14.7M
        let result = querier
            .query(
                &[],
                &[],
                &[DimensionExclusionPredicate {
                    dimension: "country".to_owned(),
                    values: vec!["DE".to_owned(), "JP".to_owned()],
                }],
                &[],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(result.num_rows(), 1);
        let pop = result.column(0).as_primitive::<Int64Type>();
        assert_eq!(
            pop.value(0),
            14_700_000,
            "excluding DE and JP should give US = 14,700,000"
        );
    }

    #[test]
    fn query_exclusion_all_values_excluded_returns_empty() {
        let index = build_city_index();
        let querier = StarTreeQuerier::new(&index);

        // WHERE country NOT IN ('DE', 'JP', 'US') → all excluded → empty
        let result = querier
            .query(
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

        assert_eq!(
            result.num_rows(),
            0,
            "excluding every value in the dictionary should yield zero rows"
        );
    }

    #[test]
    fn query_exclusion_at_leaf_level() {
        // Build a tree with high max_leaf_records so city-level nodes
        // are never split — forcing exclusion predicates on city to be
        // resolved in the aggregate_collected leaf scan path.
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
            max_leaf_records: 100,
        };

        let index = StarTreeBuilder::build(&[batch], &config).expect("build should succeed");
        let querier = StarTreeQuerier::new(&index);

        // Exclusion on city (deeper dimension at leaf level).
        // city dict: Berlin=0, LA=1, Munich=2, NYC=3
        // WHERE city != 'NYC' GROUP BY city → Berlin, LA, Munich
        let result = querier
            .query(
                &[],
                &[],
                &[DimensionExclusionPredicate {
                    dimension: "city".to_owned(),
                    values: vec!["NYC".to_owned()],
                }],
                &["city".to_owned()],
                &[("population".to_owned(), AggregationFunction::Sum)],
            )
            .expect("query should succeed");

        assert_eq!(
            result.num_rows(),
            3,
            "excluding NYC should leave Berlin, LA, Munich"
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
        results.sort_by_key(|(c, _)| c.to_owned());

        assert_eq!(
            results,
            vec![("Berlin", 300), ("LA", 200), ("Munich", 400)],
            "leaf-level exclusion should filter out NYC only"
        );
    }
}
