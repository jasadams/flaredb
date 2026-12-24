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
    fn prune(&self, predicate: &Predicate<'_>) -> Pruned;
}

/// Min/max statistics, looked up by column name. In memory, so asked first.
pub struct StatisticsIndex<F>(pub F);

impl<'a, F: Fn(&str) -> Option<&'a ColumnStats>> SegmentIndex for StatisticsIndex<F> {
    fn prune(&self, predicate: &Predicate<'_>) -> Pruned {
        if (self.0)(predicate.column()).is_some_and(|stats| stats_rule_out(stats, predicate)) {
            Pruned::Skip
        } else {
            Pruned::NoOpinion
        }
    }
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
pub fn prune(
    indexes: &[&dyn SegmentIndex],
    request: &AggregationRequest,
) -> Option<SegmentPruning> {
    let mut pending: Vec<Predicate<'_>> = predicates(request).collect();
    let mut rows: Option<RoaringBitmap> = None;
    for index in indexes {
        let mut unanswered = Vec::with_capacity(pending.len());
        for predicate in pending {
            match index.prune(&predicate) {
                Pruned::Skip => return None,
                Pruned::Rows(matching) => {
                    let narrowed = match rows.take() {
                        Some(mut current) => {
                            current &= matching;
                            current
                        }
                        None => matching,
                    };
                    if narrowed.is_empty() {
                        return None;
                    }
                    rows = Some(narrowed);
                }
                Pruned::NoOpinion => unanswered.push(predicate),
            }
        }
        pending = unanswered;
    }
    Some(SegmentPruning {
        exact: pending.is_empty() && request.exclusion_predicates.is_empty(),
        rows,
    })
}
