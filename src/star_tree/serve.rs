// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Shared star-tree serve path: the pure `(StarTreeConfig, StarTreeIndex,
//! AggregationRequest)` logic that decides serviceability and answers an
//! aggregation from a resident in-memory [`StarTreeIndex`].
//!
//! **Why this module exists (DRY).** Both the owned
//! [`crate::parquet_segment::ParquetSegment`] and the foreign-Iceberg
//! [`crate::iceberg_startree::segment::IcebergStarTreeSegment`] must answer an
//! `AggregationRequest` from a star-tree with *identical* semantics —
//! provenance collapse: a star-tree is a star-tree regardless of where its data
//! came from. These functions are the single source of that logic so the
//! foreign path can never fork the owned star-tree query semantics.
//!
//! Nothing here touches the segment, the catalog, an on-disk sidecar, or any
//! object store: input is a resident `&StarTreeIndex` plus a request, output is
//! a `RecordBatch`. Loading the index (cache/disk/object) and the upsert
//! validity gate (`has_invalidated_rows`) stay with the caller, which knows its
//! own provenance.

use std::collections::HashSet;

use anyhow::{Context, Result};

use crate::segment_query::AggregationRequest;
use crate::star_tree::builder::StarTreeIndex;
use crate::star_tree::config::{AggregationFunction, StarTreeConfig};
use crate::star_tree::query::{
    DimensionExclusionPredicate, DimensionInPredicate, DimensionPredicate, DimensionRangePredicate,
    Selection, StarTreeQuerier,
};

/// Whether `config` covers every aggregate function in `request`.
#[must_use]
fn all_aggs_covered(request: &AggregationRequest, config: &StarTreeConfig) -> bool {
    let configured: HashSet<(&str, AggregationFunction)> = config
        .metric_aggregations
        .iter()
        .flat_map(|ma| ma.functions.iter().map(move |f| (ma.column.as_str(), *f)))
        .collect();

    request.aggregates.iter().all(|agg| {
        let func: AggregationFunction = agg.function.into();
        configured.contains(&(agg.column.as_str(), func))
    })
}

/// Whether every GROUP BY column in `request` is a star-tree dimension.
#[must_use]
fn all_group_by_covered(request: &AggregationRequest, config: &StarTreeConfig) -> bool {
    let dims = dimension_set(config);
    request
        .group_by
        .iter()
        .all(|col| dims.contains(col.as_str()))
}

/// Whether every equality predicate column in `request` is a star-tree dimension.
#[must_use]
fn all_predicates_covered(request: &AggregationRequest, config: &StarTreeConfig) -> bool {
    let dims = dimension_set(config);
    request
        .predicates
        .iter()
        .all(|p| dims.contains(p.column.as_str()))
}

/// Whether every range predicate column in `request` is a star-tree dimension.
#[must_use]
pub fn all_range_predicates_covered(request: &AggregationRequest, config: &StarTreeConfig) -> bool {
    let dims = dimension_set(config);
    request
        .range_predicates
        .iter()
        .all(|rp| dims.contains(rp.column.as_str()))
}

/// Whether every IN predicate column in `request` is a star-tree dimension.
#[must_use]
pub fn all_in_predicates_covered(request: &AggregationRequest, config: &StarTreeConfig) -> bool {
    let dims = dimension_set(config);
    request
        .in_predicates
        .iter()
        .all(|ip| dims.contains(ip.column.as_str()))
}

/// Whether every exclusion predicate column in `request` is a star-tree dimension.
#[must_use]
pub fn all_exclusion_predicates_covered(
    request: &AggregationRequest,
    config: &StarTreeConfig,
) -> bool {
    let dims = dimension_set(config);
    request
        .exclusion_predicates
        .iter()
        .all(|ep| dims.contains(ep.column.as_str()))
}

/// The set of dimension columns declared by `config`.
fn dimension_set(config: &StarTreeConfig) -> HashSet<&str> {
    config
        .dimensions_split_order
        .iter()
        .map(String::as_str)
        .collect()
}

/// Whether a star-tree built from `config` can fully answer `request`.
///
/// This is the provenance-independent serviceability gate: every aggregate,
/// GROUP BY, equality, range, and exclusion column the request references must
/// be covered by the config. It does NOT consider data-side concerns the caller
/// owns (the upsert validity bitmap, vacuous-range elision, sidecar existence) —
/// those gates stay with the segment that knows its own provenance.
#[must_use]
pub fn can_serve_star_tree(config: &StarTreeConfig, request: &AggregationRequest) -> bool {
    all_aggs_covered(request, config)
        && all_group_by_covered(request, config)
        && all_predicates_covered(request, config)
        && all_range_predicates_covered(request, config)
        && all_in_predicates_covered(request, config)
        && all_exclusion_predicates_covered(request, config)
}

/// Find the documents of `index` whose states answer `request`.
///
/// The caller is responsible for having already confirmed serviceability (via
/// [`can_serve_star_tree`]).
///
/// # Errors
/// Propagates any error from [`StarTreeQuerier::select`] (e.g. a predicate
/// referencing a dimension not present in the index).
pub fn select_star_tree(index: &StarTreeIndex, request: &AggregationRequest) -> Result<Selection> {
    let querier = StarTreeQuerier::new(index);

    let predicates: Vec<DimensionPredicate> = request
        .predicates
        .iter()
        .map(|p| DimensionPredicate {
            dimension: p.column.clone(),
            value: p.value.clone(),
        })
        .collect();

    let range_predicates: Vec<DimensionRangePredicate> = request
        .range_predicates
        .iter()
        .map(|rp| DimensionRangePredicate {
            dimension: rp.column.clone(),
            lower: rp.lower.clone(),
            lower_inclusive: rp.lower_inclusive,
            upper: rp.upper.clone(),
            upper_inclusive: rp.upper_inclusive,
        })
        .collect();

    let in_predicates: Vec<DimensionInPredicate> = request
        .in_predicates
        .iter()
        .map(|ip| DimensionInPredicate {
            dimension: ip.column.clone(),
            values: ip.values.to_vec(),
        })
        .collect();

    let exclusion_predicates: Vec<DimensionExclusionPredicate> = request
        .exclusion_predicates
        .iter()
        .map(|ep| DimensionExclusionPredicate {
            dimension: ep.column.clone(),
            values: ep.values.clone(),
        })
        .collect();

    querier
        .select(
            &predicates,
            &range_predicates,
            &in_predicates,
            &exclusion_predicates,
            &request.group_by,
        )
        .context("star-tree query failed")
}

/// Where each aggregate of `request` is in the metric specs of `index`.
///
/// # Errors
/// The index does not hold one of them.
pub fn metric_positions(index: &StarTreeIndex, request: &AggregationRequest) -> Result<Vec<usize>> {
    request
        .aggregates
        .iter()
        .map(|aggregate| {
            let function: AggregationFunction = aggregate.function.into();
            index
                .metric_specs
                .iter()
                .position(|(column, f)| *column == aggregate.column && *f == function)
                .with_context(|| {
                    format!(
                        "requested metric ({}, {function:?}) not found in index metric_specs",
                        aggregate.column
                    )
                })
        })
        .collect()
}
