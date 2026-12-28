// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Index pruning of one segment.
//!
//! Every index answers one question about one predicate through
//! [`SegmentIndex`]: the segment holds no match, only these rows can match, or
//! nothing is known. [`prune`] asks the indexes in order of cost, so scans,
//! counts and aggregates prune the same way, on sealed and in-memory segments,
//! whether a condition is written `=` or `IN`.
//!
//! An answer of rows is exact: the rows are those whose column satisfies the
//! predicate, before upsert validity. A count may therefore be read off them
//! when every predicate has one.

use anyhow::Result;
use roaring::RoaringBitmap;

use crate::segment_indexes::{ColumnStats, stats_rule_out};
use crate::segment_query::{AggregationRequest, EqualityPredicate, InPredicate, RangePredicate};

/// One conjunct an index can be asked about.
#[derive(Debug, Clone, Copy)]
pub enum Predicate<'a> {
    Equals(&'a EqualityPredicate),
    In(&'a InPredicate),
    Range(&'a RangePredicate),
}

impl<'a> Predicate<'a> {
    pub fn column(&self) -> &'a str {
        match self {
            Self::Equals(predicate) => &predicate.column,
            Self::In(predicate) => &predicate.column,
            Self::Range(predicate) => &predicate.column,
        }
    }

    /// Whether the predicate asks for particular values (`=` or `IN`).
    pub const fn names_values(&self) -> bool {
        matches!(self, Self::Equals(_) | Self::In(_))
    }
}

/// The predicates of `request` that indexes can be asked about. Exclusions
/// prune nothing.
pub fn predicates(request: &AggregationRequest) -> impl Iterator<Item = Predicate<'_>> {
    request
        .predicates
        .iter()
        .map(Predicate::Equals)
        .chain(request.in_predicates.iter().map(Predicate::In))
        .chain(request.range_predicates.iter().map(Predicate::Range))
}

/// What an index knows about one predicate on one segment.
#[derive(Debug, PartialEq, Eq)]
pub enum Pruned {
    /// No row of the segment can match.
    Skip,
    /// Exactly these rows match.
    Rows(RoaringBitmap),
    /// The index does not cover the predicate, or cannot rule anything out.
    NoOpinion,
}

impl Pruned {
    /// Rows, or `Skip` when there are none.
    pub fn rows(rows: RoaringBitmap) -> Self {
        if rows.is_empty() {
            Self::Skip
        } else {
            Self::Rows(rows)
        }
    }
}

pub trait SegmentIndex {
    /// # Errors
    /// The index is there but cannot be read.
    fn prune(&self, predicate: &Predicate<'_>) -> Result<Pruned>;

    /// [`Self::prune`] for a predicate that is one of those of `request`, all
    /// of which a matching row passes.
    fn prune_within(
        &self,
        predicate: &Predicate<'_>,
        _request: &AggregationRequest,
    ) -> Result<Pruned> {
        self.prune(predicate)
    }
}

/// Min/max statistics, looked up by column name. In memory, so asked first.
pub struct StatisticsIndex<F>(pub F);

impl<'a, F: Fn(&str) -> Option<&'a ColumnStats>> StatisticsIndex<F> {
    fn rule_out(&self, predicate: &Predicate<'_>, nan_excluded: bool) -> Pruned {
        if (self.0)(predicate.column())
            .is_some_and(|stats| stats_rule_out(stats, predicate, nan_excluded))
        {
            Pruned::Skip
        } else {
            Pruned::NoOpinion
        }
    }
}

impl<'a, F: Fn(&str) -> Option<&'a ColumnStats>> SegmentIndex for StatisticsIndex<F> {
    fn prune(&self, predicate: &Predicate<'_>) -> Result<Pruned> {
        Ok(self.rule_out(predicate, false))
    }

    fn prune_within(
        &self,
        predicate: &Predicate<'_>,
        request: &AggregationRequest,
    ) -> Result<Pruned> {
        Ok(self.rule_out(predicate, excludes_nan(request, predicate.column())))
    }
}

/// Whether no NaN of either sign passes all of `request`'s predicates on
/// `column`: they name its values, or bound it above and below. NaN sorts above
/// every number and -NaN below, so one bound rejects only one of them.
fn excludes_nan(request: &AggregationRequest, column: &str) -> bool {
    let number = |value: &String| !value.parse::<f64>().is_ok_and(f64::is_nan);
    let named = request
        .predicates
        .iter()
        .any(|p| p.column == column && number(&p.value))
        || request
            .in_predicates
            .iter()
            .any(|p| p.column == column && p.values.iter().all(number));
    let bounded = |side: fn(&RangePredicate) -> Option<&String>| {
        request
            .range_predicates
            .iter()
            .any(|p| p.column == column && side(p).is_some_and(number))
    };
    named || (bounded(|p| p.lower.as_ref()) && bounded(|p| p.upper.as_ref()))
}

/// What the indexes together know about a segment.
#[derive(Debug, PartialEq, Eq)]
pub struct SegmentPruning {
    /// The rows matching every predicate an index listed rows for. `None` when
    /// none did.
    pub rows: Option<RoaringBitmap>,
    /// Whether rows were listed for every predicate, so `rows` is the exact
    /// match of all of them.
    pub exact: bool,
}

/// Ask `indexes`, cheapest first, about every predicate of `request`. `None`
/// means the segment holds no matching row.
///
/// A predicate stops being asked about once an index has listed its rows.
///
/// # Errors
/// An index it asks cannot be read.
pub fn prune(
    indexes: &[&dyn SegmentIndex],
    request: &AggregationRequest,
) -> Result<Option<SegmentPruning>> {
    let mut pending: Vec<Predicate<'_>> = predicates(request).collect();
    let mut rows: Option<RoaringBitmap> = None;
    for index in indexes {
        let mut unanswered = Vec::with_capacity(pending.len());
        for predicate in pending {
            match index.prune_within(&predicate, request)? {
                Pruned::Skip => return Ok(None),
                Pruned::Rows(matching) => {
                    let narrowed = match rows.take() {
                        Some(mut current) => {
                            current &= matching;
                            current
                        }
                        None => matching,
                    };
                    if narrowed.is_empty() {
                        return Ok(None);
                    }
                    rows = Some(narrowed);
                }
                Pruned::NoOpinion => unanswered.push(predicate),
            }
        }
        pending = unanswered;
    }
    Ok(Some(SegmentPruning {
        exact: pending.is_empty() && request.exclusion_predicates.is_empty(),
        rows,
    }))
}
