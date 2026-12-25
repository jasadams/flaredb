use std::collections::{HashMap, HashSet};

use anyhow::{Context, Result};
use datafusion::arrow::array::{ArrayRef, UInt32Array};
use datafusion::arrow::compute::{concat, take};

use super::builder::{DOCS_PER_CHUNK, StarTreeIndex};
use super::dictionary::STAR_VALUE;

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
}

impl<'a> StarTreeQuerier<'a> {
    /// Create a new querier wrapping the given star-tree index.
    pub const fn new(index: &'a StarTreeIndex) -> Self {
        Self { index }
    }

    /// Find the documents that answer a query: rows of the tree, each holding
    /// the partial state of the raw rows it stands for. Their states, merged
    /// per group, are the query's aggregates over this index.
    ///
    /// # Arguments
    ///
    /// - `predicates`: Equality filters on dimension columns (WHERE clauses).
    /// - `range_predicates`: Range filters on dimension columns.
    /// - `in_predicates`: Inclusion filters (IN) on dimension columns.
    /// - `exclusion_predicates`: Exclusion filters (NOT IN / !=) on dimension columns.
    /// - `group_by`: Dimension columns to group results by.
    ///
    /// # Errors
    ///
    /// A predicate or `group_by` names a dimension not in the index, or a
    /// literal is malformed for its dimension.
    pub fn select(
        &self,
        predicates: &[DimensionPredicate],
        range_predicates: &[DimensionRangePredicate],
        in_predicates: &[DimensionInPredicate],
        exclusion_predicates: &[DimensionExclusionPredicate],
        group_by: &[String],
    ) -> Result<Selection> {
        let num_dimensions = self.index.dictionaries.len();
        // The tree yields group values in split order; the columns are put in
        // the requested order when they are decoded.
        let requested_group_by = self.resolve_group_by(group_by, num_dimensions)?;
        let mut group_dims = requested_group_by.clone();
        group_dims.sort_unstable();
        group_dims.dedup();
        let order = requested_group_by
            .iter()
            .map(|&dimension| group_dims.partition_point(|&candidate| candidate < dimension))
            .collect();

        // Every predicate on a dimension is combined into ONE constraint
        // (equality, else IN/exclusion set, else range) before traversal,
        // because traversal applies a single constraint per dimension.
        let mut selection = Selection {
            constraints: Constraints {
                equalities: Vec::new(),
                ranges: Vec::new(),
                sets: Vec::new(),
            },
            group_dims,
            order,
            collected: Vec::new(),
            item: 0,
            row: 0,
        };
        let Some(constraints) = self.resolve_constraints(
            predicates,
            range_predicates,
            in_predicates,
            exclusion_predicates,
            num_dimensions,
        )?
        else {
            return Ok(selection);
        };

        let ctx = TraversalContext {
            predicates: &constraints.equalities,
            range_predicates: &constraints.ranges,
            set_predicates: &constraints.sets,
            group_by_dims: &selection.group_dims,
        };
        let mut collected = Vec::new();
        self.traverse_node(
            &ctx,
            0,
            &mut Vec::with_capacity(num_dimensions),
            &mut collected,
        )?;
        selection.constraints = constraints;
        selection.collected = collected;
        Ok(selection)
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
    fn resolve_group_by(&self, group_by: &[String], num_dimensions: usize) -> Result<Vec<usize>> {
        group_by
            .iter()
            .map(|dim_name| self.find_dimension_index(dim_name, num_dimensions))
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
}

// ─── Selected documents ──────────────────────────────────────────────────

/// The documents [`StarTreeQuerier::select`] found, handed out a batch at a
/// time.
#[derive(Debug)]
pub struct Selection {
    constraints: Constraints,
    /// The grouped dimensions, in split order.
    group_dims: Vec<usize>,
    /// For each requested group column, its place in `group_dims`.
    order: Vec<usize>,
    collected: Vec<CollectedItem>,
    /// The next item, and the next document of it if it is a leaf range.
    item: usize,
    row: usize,
}

/// Selected documents: their group values and partial states.
#[derive(Debug)]
pub struct SelectedRows {
    pub rows: usize,
    /// One column per requested group column, in the dimension's own type.
    pub groups: Vec<ArrayRef>,
    /// The state columns of each requested metric, side by side.
    pub states: Vec<ArrayRef>,
}

impl Selection {
    /// The next documents, at most `max_rows` of them, with the states of
    /// `metrics` (positions in the index's metric specs). `None` when all have
    /// been handed out.
    ///
    /// # Errors
    ///
    /// A metric chunk cannot be read.
    pub fn next_rows(
        &mut self,
        index: &StarTreeIndex,
        metrics: &[usize],
        max_rows: usize,
    ) -> Result<Option<SelectedRows>> {
        let width = self.group_dims.len();
        let mut docs: Vec<u32> = Vec::new();
        // `keys[doc * width + group]`.
        let mut keys: Vec<i32> = Vec::new();
        while docs.len() < max_rows
            && let Some(item) = self.collected.get(self.item)
        {
            match item {
                CollectedItem::PreAggregated { row_id, group_key } => {
                    docs.push(u32::try_from(*row_id).context("negative document ID")?);
                    keys.extend_from_slice(group_key);
                    self.item += 1;
                }
                CollectedItem::LeafRange {
                    start,
                    end,
                    key_prefix,
                    next_dim,
                } => {
                    let end = usize::try_from(*end)?;
                    let mut row = self.row.max(usize::try_from(*start)?);
                    while row < end && docs.len() < max_rows {
                        if self.matches(index, row, *next_dim) {
                            docs.push(u32::try_from(row)?);
                            for (position, &dimension) in self.group_dims.iter().enumerate() {
                                keys.push(if dimension < *next_dim {
                                    key_prefix[position]
                                } else {
                                    index.dim_columns[dimension].value(row)
                                });
                            }
                        }
                        row += 1;
                    }
                    if row < end {
                        self.row = row;
                    } else {
                        self.row = 0;
                        self.item += 1;
                    }
                }
            }
        }
        if docs.is_empty() {
            return Ok(None);
        }

        // Documents are read chunk by chunk, so in document order.
        let mut order: Vec<u32> = (0..u32::try_from(docs.len())?).collect();
        order.sort_unstable_by_key(|&position| docs[position as usize]);

        let mut groups = Vec::with_capacity(self.order.len());
        for &position in &self.order {
            let dictionary = &index.dictionaries[self.group_dims[position]];
            groups.push(
                dictionary.decode_array(
                    order
                        .iter()
                        .map(|&doc| keys[doc as usize * width + position]),
                )?,
            );
        }

        // Per state column, the pieces taken from each chunk.
        let mut pieces: Vec<Vec<ArrayRef>> = Vec::new();
        let sorted: Vec<u32> = order.iter().map(|&doc| docs[doc as usize]).collect();
        for run in
            sorted.chunk_by(|&a, &b| a as usize / DOCS_PER_CHUNK == b as usize / DOCS_PER_CHUNK)
        {
            let chunk = run[0] as usize / DOCS_PER_CHUNK;
            let within = UInt32Array::from_iter_values(
                run.iter()
                    .map(|&doc| doc % u32::try_from(DOCS_PER_CHUNK).unwrap_or(u32::MAX)),
            );
            let mut column = 0;
            for &metric in metrics {
                let batch = index.metric_store.chunk(metric, chunk)?;
                for array in batch.columns() {
                    if pieces.len() == column {
                        pieces.push(Vec::new());
                    }
                    pieces[column].push(take(array, &within, None)?);
                    column += 1;
                }
            }
        }
        let states = pieces
            .into_iter()
            .map(|column| {
                let column: Vec<&dyn datafusion::arrow::array::Array> =
                    column.iter().map(AsRef::as_ref).collect();
                Ok(concat(&column)?)
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(Some(SelectedRows {
            rows: docs.len(),
            groups,
            states,
        }))
    }

    /// Whether document `row` of a leaf satisfies the constraints on the
    /// dimensions the tree had not split on.
    fn matches(&self, index: &StarTreeIndex, row: usize, next_dim: usize) -> bool {
        let value = |dimension: usize| index.dim_columns[dimension].value(row);
        self.constraints
            .equalities
            .iter()
            .filter(|p| p.dimension_idx >= next_dim)
            .all(|p| value(p.dimension_idx) == p.encoded_value)
            && self
                .constraints
                .ranges
                .iter()
                .filter(|p| p.dimension_idx >= next_dim)
                .all(|p| {
                    let v = value(p.dimension_idx);
                    v >= p.start_dict_id && v < p.end_dict_id
                })
            && self
                .constraints
                .sets
                .iter()
                .filter(|p| p.dimension_idx >= next_dim)
                .all(|p| p.matching_dict_ids.contains(&value(p.dimension_idx)))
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
#[derive(Debug)]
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
#[derive(Debug)]
struct ResolvedPredicate {
    dimension_idx: usize,
    encoded_value: i32,
}

/// A range predicate resolved to a contiguous range of dictionary IDs.
/// Because dictionaries are sorted, a string range always maps to a
/// contiguous range of IDs.
#[derive(Debug)]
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
#[derive(Debug)]
struct ResolvedSetPredicate {
    dimension_idx: usize,
    /// Dict IDs that MATCH (i.e., all IDs minus excluded ones).
    matching_dict_ids: HashSet<i32>,
}

/// Items collected during tree traversal.
#[derive(Debug)]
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
    use datafusion::arrow::array::BinaryArray;
    use std::sync::Arc;

    use datafusion::arrow::array::{ArrayRef, RecordBatchOptions, UInt32Array};
    use datafusion::arrow::array::{AsArray, Int64Array, StringArray};
    use datafusion::arrow::compute::SortOptions;
    use datafusion::arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::arrow::row::{RowConverter, SortField};
    use datafusion::logical_expr::EmitTo;

    use super::*;
    use crate::star_tree::builder::StarTreeBuilder;
    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

    // ─── Test helpers ────────────────────────────────────────────────────

    /// The merged answer of a selection, as `DataFusion`'s final aggregate
    /// gives it over the selected states: group columns, then one column per
    /// requested metric (a distinct count as its sketch), ordered by group.
    trait Query {
        #[allow(clippy::too_many_arguments)]
        fn query(
            &self,
            predicates: &[DimensionPredicate],
            range_predicates: &[DimensionRangePredicate],
            in_predicates: &[DimensionInPredicate],
            exclusion_predicates: &[DimensionExclusionPredicate],
            group_by: &[String],
            agg_funcs: &[(String, AggregationFunction)],
        ) -> Result<RecordBatch>;
    }

    impl Query for StarTreeQuerier<'_> {
        fn query(
            &self,
            predicates: &[DimensionPredicate],
            range_predicates: &[DimensionRangePredicate],
            in_predicates: &[DimensionInPredicate],
            exclusion_predicates: &[DimensionExclusionPredicate],
            group_by: &[String],
            agg_funcs: &[(String, AggregationFunction)],
        ) -> Result<RecordBatch> {
            let metrics = agg_funcs
                .iter()
                .map(|(column, function)| {
                    self.index
                        .metric_specs
                        .iter()
                        .position(|(c, f)| c == column && f == function)
                        .with_context(|| {
                            format!(
                                "metric ({column}, {function:?}) not found in index metric_specs"
                            )
                        })
                })
                .collect::<Result<Vec<_>>>()?;
            let mut selection = self.select(
                predicates,
                range_predicates,
                in_predicates,
                exclusion_predicates,
                group_by,
            )?;
            let mut parts = Vec::new();
            while let Some(rows) = selection.next_rows(self.index, &metrics, 8192)? {
                parts.push(rows);
            }

            let group_types: Vec<DataType> = group_by
                .iter()
                .map(|name| {
                    let i = self.find_dimension_index(name, self.index.dictionaries.len())?;
                    Ok(self.index.dictionaries[i].data_type())
                })
                .collect::<Result<_>>()?;
            let width = group_by.len();
            let concat_column = |column: Vec<&ArrayRef>, data_type: &DataType| -> ArrayRef {
                if column.is_empty() {
                    return datafusion::arrow::array::new_empty_array(data_type);
                }
                let column: Vec<&dyn datafusion::arrow::array::Array> =
                    column.iter().map(|a| a.as_ref()).collect();
                concat(&column).expect("concat")
            };
            let groups: Vec<ArrayRef> = (0..width)
                .map(|i| {
                    concat_column(
                        parts.iter().map(|p| &p.groups[i]).collect(),
                        &group_types[i],
                    )
                })
                .collect();
            let total: usize = parts.iter().map(|p| p.rows).sum();

            let mut ids = vec![0usize; total];
            let mut firsts: Vec<u32> = Vec::new();
            if width == 0 {
                firsts.extend((total > 0).then_some(0));
            } else {
                let converter = RowConverter::new(
                    group_types
                        .iter()
                        .map(|t| {
                            SortField::new_with_options(
                                t.clone(),
                                SortOptions {
                                    descending: false,
                                    nulls_first: false,
                                },
                            )
                        })
                        .collect(),
                )?;
                let keys = converter.convert_columns(&groups)?;
                let mut by_key = std::collections::BTreeMap::new();
                for row in 0..total {
                    by_key.entry(keys.row(row)).or_insert(row);
                }
                firsts.extend(by_key.values().map(|&row| row as u32));
                let numbers: HashMap<_, _> =
                    by_key.keys().enumerate().map(|(n, k)| (*k, n)).collect();
                for row in 0..total {
                    ids[row] = numbers[&keys.row(row)];
                }
            }

            let mut fields = Vec::new();
            let mut columns = Vec::new();
            for (name, array) in group_by.iter().zip(&groups) {
                let column = take(array, &UInt32Array::from(firsts.clone()), None)?;
                fields.push(Field::new(name, column.data_type().clone(), true));
                columns.push(column);
            }
            let mut state_column = 0;
            for (column, function) in agg_funcs {
                let state_type = self.index.state_schema.field(
                    self.index
                        .metric_specs
                        .iter()
                        .position(|(c, f)| c == column && f == function)
                        .expect("resolved above"),
                );
                let states = concat_column(
                    parts.iter().map(|p| &p.states[state_column]).collect(),
                    state_type.data_type(),
                );
                state_column += 1;
                // A count of counts is their sum.
                let merge = if *function == AggregationFunction::Count {
                    AggregationFunction::Sum
                } else {
                    *function
                };
                let schema = Arc::new(Schema::new(vec![Field::new(
                    "s",
                    states.data_type().clone(),
                    true,
                )]));
                let config = StarTreeConfig {
                    dimensions_split_order: vec!["s".to_owned()],
                    metric_aggregations: vec![MetricAggregation {
                        column: "s".to_owned(),
                        functions: vec![merge],
                    }],
                    max_leaf_records: 1,
                };
                let metric = crate::star_tree::state::metrics(&config, &schema)?.remove(0);
                let mut accumulator = crate::star_tree::state::accumulator(&metric.expr)?;
                let array = if total == 0 {
                    datafusion::arrow::array::new_empty_array(states.data_type())
                } else if merge == AggregationFunction::DistinctCountHll {
                    accumulator.merge_batch(&[states], &ids, firsts.len())?;
                    accumulator.state(EmitTo::All)?.remove(0)
                } else {
                    accumulator.update_batch(&[states], &ids, None, firsts.len())?;
                    accumulator.evaluate(EmitTo::All)?
                };
                fields.push(Field::new(
                    format!("{column}_{function:?}"),
                    array.data_type().clone(),
                    true,
                ));
                columns.push(array);
            }
            Ok(RecordBatch::try_new_with_options(
                Arc::new(Schema::new(fields)),
                columns,
                &RecordBatchOptions::new().with_row_count(Some(firsts.len())),
            )?)
        }
    }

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
            let index = StarTreeBuilder::build(std::slice::from_ref(&batch), &config)
                .expect("build should succeed");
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
            let index = StarTreeBuilder::build(std::slice::from_ref(&batch), &config)
                .expect("build should succeed");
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
        // Same as above but round-trips through the file format to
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

        // Write to disk and read back (exercises FileMetricReader).
        let tmp_dir = TempDir::new().expect("temp dir");
        let path = tmp_dir.path().join("startree.idx");
        StarTreeBuilder::build_to(
            &[batch],
            &config,
            &path,
            path.parent().unwrap(),
            &crate::star_tree::memory::BuildMemory::unbounded(),
        )
        .unwrap();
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

        let index = StarTreeBuilder::build(std::slice::from_ref(&batch), &config).expect("build");

        // Also test via file reader.
        let tmp_dir = TempDir::new().expect("temp dir");
        let path = tmp_dir.path().join("startree.idx");
        StarTreeBuilder::build_to(
            &[batch],
            &config,
            &path,
            path.parent().unwrap(),
            &crate::star_tree::memory::BuildMemory::unbounded(),
        )
        .unwrap();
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
        let index = StarTreeBuilder::build(std::slice::from_ref(&batch), &config).expect("build");

        let tmp_dir = tempfile::TempDir::new().expect("temp dir");
        let path = tmp_dir.path().join("startree.idx");
        StarTreeBuilder::build_to(
            &[batch],
            &config,
            &path,
            path.parent().unwrap(),
            &crate::star_tree::memory::BuildMemory::unbounded(),
        )
        .unwrap();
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
        BooleanArray, Date32Array, Date64Array, Int8Array, Int16Array, Int32Array, UInt8Array,
        UInt16Array, UInt64Array,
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
        // The field is nullable after the file format round trip.
        assert!(index.dictionaries[0].has_null());
        let batch = StarTreeQuerier::new(&index)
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
