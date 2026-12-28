// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Per-segment handle for accessing all index types through shared LRU caches.
//!
//! Each `ParquetSegment` owns one `SegmentIndexes` instance. The query path
//! calls accessor methods ([`SegmentIndexes::star_tree`],
//! [`SegmentIndexes::inverted`], [`SegmentIndexes::bloom`]) which delegate to
//! the appropriate shared cache. The segment never opens index files directly
//! — all I/O goes through the caches.

use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::stats::Precision;
use datafusion::common::{ColumnStatistics, ScalarValue};

use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};

use crate::bloom_filter::BloomFilterSet;
use crate::index_cache::{
    BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
};
use crate::index_catalog::{
    ArtifactLocation, DataBinding, IndexCatalog, IndexKind, ManifestIndexCatalog,
};
use crate::inverted_index::InvertedIndexReader;
use crate::range_bitmap::RangeBitmap;
use crate::segment_index::Predicate;
use crate::star_tree::builder::StarTreeIndex;

// ─── Column statistics types ───────────────────────────────────────────

/// A typed min/max value from Parquet column statistics.
#[derive(Debug, Clone)]
pub enum ColumnStatValue {
    Int64(i64),
    /// `UINT_64` columns: values above `i64::MAX` have no `Int64` form, and a
    /// signed read would turn `u64::MAX` into -1 and invert the [min, max].
    UInt64(u64),
    /// `Float32` columns. A literal is compared in the column's own width: the
    /// `f32` written as `0.1` is not the `f64` written as `0.1`.
    Float32(f32),
    Double(f64),
    Bytes(Vec<u8>),
    /// Immutable managed dictionary backing; stats retain its owner.
    SharedBytes(bytes::Bytes),
}

impl PartialEq for ColumnStatValue {
    fn eq(&self, other: &Self) -> bool {
        self.partial_cmp(other) == Some(std::cmp::Ordering::Equal)
    }
}
impl PartialOrd for ColumnStatValue {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        match (self, other) {
            (Self::Int64(a), Self::Int64(b)) => a.partial_cmp(b),
            (Self::UInt64(a), Self::UInt64(b)) => a.partial_cmp(b),
            (Self::Float32(a), Self::Float32(b)) => a.partial_cmp(b),
            (Self::Double(a), Self::Double(b)) => a.partial_cmp(b),
            (Self::Bytes(a), Self::Bytes(b)) => a.partial_cmp(b),
            (Self::SharedBytes(a), Self::SharedBytes(b)) => a.partial_cmp(b),
            (Self::SharedBytes(a), Self::Bytes(b)) => a.as_ref().partial_cmp(b.as_slice()),
            (Self::Bytes(a), Self::SharedBytes(b)) => a.as_slice().partial_cmp(b.as_ref()),
            _ => None,
        }
    }
}

impl ColumnStatValue {
    pub(crate) fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Bytes(value) => Some(value),
            Self::SharedBytes(value) => Some(value),
            Self::Int64(_) | Self::UInt64(_) | Self::Float32(_) | Self::Double(_) => None,
        }
    }

    /// A `NaN` bound, which orders against no value and so proves nothing.
    pub(crate) const fn is_nan(&self) -> bool {
        match self {
            Self::Float32(value) => value.is_nan(),
            Self::Double(value) => value.is_nan(),
            _ => false,
        }
    }

    pub fn parse_predicate(&self, value: &str) -> Option<Self> {
        match self {
            Self::Int64(_) => value.parse::<i64>().ok().map(Self::Int64),
            // A negative or non-numeric literal does not parse: no pruning.
            Self::UInt64(_) => value.parse::<u64>().ok().map(Self::UInt64),
            Self::Float32(_) => value.parse::<f32>().ok().map(Self::Float32),
            Self::Double(_) => value.parse::<f64>().ok().map(Self::Double),
            Self::Bytes(_) | Self::SharedBytes(_) => Some(Self::Bytes(value.as_bytes().to_vec())),
        }
    }

    /// Name of the stat's type, for log messages.
    const fn type_name(&self) -> &'static str {
        match self {
            Self::Int64(_) => "Int64",
            Self::UInt64(_) => "UInt64",
            Self::Float32(_) => "Float32",
            Self::Double(_) => "Double",
            Self::Bytes(_) | Self::SharedBytes(_) => "Bytes",
        }
    }
}

/// Per-column min/max statistics for a single segment.
#[derive(Debug, Clone)]
pub struct ColumnStats {
    pub min: ColumnStatValue,
    pub max: ColumnStatValue,
    /// Number of NULL values in the column across the whole segment.
    ///
    /// `Some(n)` is a PROOF: every row group contributed statistics for the
    /// column AND reported a null count, so `min`/`max` are known to cover
    /// every row in the file and exactly `n` rows are NULL. `None` means
    /// unknown (a row group lacked statistics or a null count, or the
    /// source doesn't track nulls — e.g. the mutable segment).
    ///
    /// Consumers that promote stats from a pruning hint to a row-filter
    /// substitute (vacuous-predicate elision, FLA-106) must require
    /// `Some(0)`: NULL values never satisfy a range bound, but min/max
    /// statistics ignore them, so eliding a predicate over a column with
    /// NULLs (or unknown null counts) would silently include those rows.
    pub null_count: Option<u64>,
    /// A float column of a saved file, unless every row group records a NaN
    /// count of zero (or is all NULL). Parquet bounds leave NaN out, and a NaN
    /// of either sign sorts
    /// outside them, so `min`/`max` then rule out a range only when the other
    /// conditions on the column let no NaN through. They still rule out `=` and
    /// `IN` of numbers, which a NaN never matches.
    ///
    /// Always `false` for rows in memory, whose bounds take NaN in.
    pub may_hold_nan: bool,
}

impl ColumnStats {
    /// These statistics of a saved file's column for `DataFusion`, as the
    /// `declared` type. `DataFusion` skips files by the values marked exact, and
    /// reads a column whose min equals its max as that constant, so a value is
    /// exact only when no row of the file lies outside it. A bound need not be a
    /// value a row holds.
    pub(crate) fn datafusion_statistics(&self, declared: &DataType) -> ColumnStatistics {
        let mut statistics = ColumnStatistics::new_unknown();
        // `None` leaves open that a row group added nothing to `min` and `max`.
        let Some(nulls) = self
            .null_count
            .and_then(|nulls| usize::try_from(nulls).ok())
        else {
            return statistics;
        };
        statistics.null_count = Precision::Exact(nulls);
        if self.may_hold_nan {
            return statistics;
        }
        if let Some(min) = self.min.to_bound(declared, BoundSide::Lower) {
            statistics.min_value = Precision::Exact(min);
        }
        if let Some(max) = self.max.to_bound(declared, BoundSide::Upper) {
            statistics.max_value = Precision::Exact(max);
        }
        statistics
    }
}

#[derive(Debug, Clone, Copy)]
enum BoundSide {
    Lower,
    Upper,
}

impl ColumnStatValue {
    /// This bound as a value of the `declared` type, rounded away from the rows
    /// when the type is coarser. `None` when it cannot be one.
    fn to_bound(&self, declared: &DataType, side: BoundSide) -> Option<ScalarValue> {
        Some(match (declared, self) {
            // Epoch milliseconds. A file timestamp without a zone is shifted
            // when read as a zone other than UTC, so its bounds would not hold.
            (DataType::Timestamp(unit, zone), Self::Int64(millis))
                if zone
                    .as_deref()
                    .is_none_or(|zone| matches!(zone, "UTC" | "+00:00")) =>
            {
                let millis = *millis;
                let zone = zone.clone();
                match unit {
                    TimeUnit::Second => ScalarValue::TimestampSecond(
                        Some(match side {
                            BoundSide::Lower => millis.div_euclid(1_000),
                            BoundSide::Upper => div_ceil_i64(millis, 1_000),
                        }),
                        zone,
                    ),
                    TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(Some(millis), zone),
                    TimeUnit::Microsecond => {
                        ScalarValue::TimestampMicrosecond(Some(millis.checked_mul(1_000)?), zone)
                    }
                    TimeUnit::Nanosecond => {
                        ScalarValue::TimestampNanosecond(Some(millis.checked_mul(1_000_000)?), zone)
                    }
                }
            }
            (DataType::Int8, Self::Int64(v)) => ScalarValue::Int8(Some(i8::try_from(*v).ok()?)),
            (DataType::Int16, Self::Int64(v)) => ScalarValue::Int16(Some(i16::try_from(*v).ok()?)),
            (DataType::Int32, Self::Int64(v)) => ScalarValue::Int32(Some(i32::try_from(*v).ok()?)),
            (DataType::Int64, Self::Int64(v)) => ScalarValue::Int64(Some(*v)),
            (DataType::UInt8, Self::Int64(v)) => ScalarValue::UInt8(Some(u8::try_from(*v).ok()?)),
            (DataType::UInt16, Self::Int64(v)) => {
                ScalarValue::UInt16(Some(u16::try_from(*v).ok()?))
            }
            (DataType::UInt32, Self::Int64(v)) => {
                ScalarValue::UInt32(Some(u32::try_from(*v).ok()?))
            }
            (DataType::UInt64, Self::UInt64(v)) => ScalarValue::UInt64(Some(*v)),
            (DataType::Date32, Self::Int64(v)) => {
                ScalarValue::Date32(Some(i32::try_from(*v).ok()?))
            }
            (DataType::Float32, Self::Float32(v)) => ScalarValue::Float32(Some(*v)),
            (DataType::Float64, Self::Float32(v)) => ScalarValue::Float64(Some(f64::from(*v))),
            (DataType::Float64, Self::Double(v)) => ScalarValue::Float64(Some(*v)),
            // Parquet shortens a long minimum downwards and a long maximum
            // upwards, so both remain bounds.
            (DataType::Utf8, _) => ScalarValue::Utf8(Some(self.as_utf8()?)),
            (DataType::LargeUtf8, _) => ScalarValue::LargeUtf8(Some(self.as_utf8()?)),
            (DataType::Utf8View, _) => ScalarValue::Utf8View(Some(self.as_utf8()?)),
            _ => return None,
        })
    }

    fn as_utf8(&self) -> Option<String> {
        std::str::from_utf8(self.as_bytes()?)
            .ok()
            .map(str::to_owned)
    }
}

/// Whether a column's `[min, max]` proves that no value of it matches.
///
/// Sealed and in-memory segments both prune with this. Timestamp values on
/// both sides are epoch milliseconds: the predicate extractor and the
/// statistics loaders both normalize to millis. A value that does not parse as
/// the statistics' type is logged and prunes nothing.
///
/// `nan_excluded`: no NaN passes all the conditions on the column that
/// `predicate` is one of.
pub fn stats_rule_out(stats: &ColumnStats, predicate: &Predicate<'_>, nan_excluded: bool) -> bool {
    match predicate {
        // Equality: value outside [min, max].
        Predicate::Equals(pred) => {
            let Some(pred_val) = stats.min.parse_predicate(&pred.value) else {
                tracing::warn!(
                    column = %pred.column,
                    value = %pred.value,
                    stat_type = stats.min.type_name(),
                    "stats pruning skipped: equality predicate value does not \
                     parse as the column's stat type — stats/predicate mismatch"
                );
                return false;
            };
            pred_val < stats.min || pred_val > stats.max
        }
        // IN: every value outside [min, max].
        Predicate::In(pred) => pred.values.within(stats).is_empty(),
        // Range: no overlap with [min, max].
        Predicate::Range(rp) => {
            if stats.may_hold_nan && !nan_excluded {
                return false;
            }
            range_bound_rules_out(stats, rp, rp.lower.as_deref(), Bound::Lower)
                || range_bound_rules_out(stats, rp, rp.upper.as_deref(), Bound::Upper)
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Bound {
    Lower,
    Upper,
}

fn range_bound_rules_out(
    stats: &ColumnStats,
    rp: &crate::segment_query::RangePredicate,
    value: Option<&str>,
    bound: Bound,
) -> bool {
    let Some(value) = value else {
        return false;
    };
    let Some(parsed) = stats.min.parse_predicate(value) else {
        tracing::warn!(
            column = %rp.column,
            value = %value,
            stat_type = stats.min.type_name(),
            ?bound,
            "stats pruning skipped: range bound does not parse as the \
             column's stat type — stats/predicate mismatch"
        );
        return false;
    };
    match bound {
        // Query's lower bound > segment's max.
        Bound::Lower if rp.lower_inclusive => parsed > stats.max,
        Bound::Lower => parsed >= stats.max,
        // Query's upper bound < segment's min.
        Bound::Upper if rp.upper_inclusive => parsed < stats.min,
        Bound::Upper => parsed <= stats.min,
    }
}

/// Returns `true` if the column statistics PROVE that every row in the
/// segment satisfies the range predicate.
///
/// A proven-vacuous predicate may be dropped from a per-segment request
/// (FLA-106 vacuous-predicate elision).
///
/// Mirror image of [`stats_rule_out`], with a stricter posture:
/// elision promotes stats from a pruning hint (wrong ⇒ slow) to a
/// row-filter substitute (wrong ⇒ wrong results). Any doubt returns
/// `false` (keep the raw predicate — status quo):
/// - no stats for the column,
/// - the column has NULLs or an unknown null count (NULLs never satisfy a
///   range bound but are invisible to min/max stats; `Some(0)` also proves
///   every row group contributed stats, per [`ColumnStats::null_count`]),
/// - a bound does not parse as the column's stat type (logged loudly,
///   matching the statistics pruning refusal posture),
/// - the values are incomparable (e.g. NaN).
///
/// Vacuity per bound (timestamp bounds and stats are both normalized to
/// epoch milliseconds; stat widening — floored min / ceiled max — can only
/// make vacuity HARDER to prove, which is the safe direction):
/// - `>= L` vacuous iff `seg.min >= L`; `> L` iff `seg.min > L`
/// - `<= U` vacuous iff `seg.max <= U`; `< U` iff `seg.max < U`
///
/// A predicate with no bounds at all is trivially vacuous.
pub fn stats_prove_all_match<S: std::hash::BuildHasher>(
    stats: &HashMap<String, ColumnStats, S>,
    rp: &crate::segment_query::RangePredicate,
) -> bool {
    use std::cmp::Ordering;

    let Some(col_stats) = stats.get(&rp.column) else {
        return false;
    };

    if col_stats.null_count != Some(0) || col_stats.may_hold_nan {
        return false;
    }

    if let Some(ref lower) = rp.lower {
        let Some(lower_val) = col_stats.min.parse_predicate(lower) else {
            tracing::warn!(
                column = %rp.column,
                value = %lower,
                stat_type = col_stats.min.type_name(),
                "vacuity check skipped: range lower bound does not parse \
                 as the column's stat type — stats/predicate mismatch"
            );
            return false;
        };
        let vacuous = match col_stats.min.partial_cmp(&lower_val) {
            Some(Ordering::Greater) => true,
            Some(Ordering::Equal) => rp.lower_inclusive,
            _ => false,
        };
        if !vacuous {
            return false;
        }
    }

    if let Some(ref upper) = rp.upper {
        let Some(upper_val) = col_stats.max.parse_predicate(upper) else {
            tracing::warn!(
                column = %rp.column,
                value = %upper,
                stat_type = col_stats.max.type_name(),
                "vacuity check skipped: range upper bound does not parse \
                 as the column's stat type — stats/predicate mismatch"
            );
            return false;
        };
        let vacuous = match col_stats.max.partial_cmp(&upper_val) {
            Some(Ordering::Less) => true,
            Some(Ordering::Equal) => rp.upper_inclusive,
            _ => false,
        };
        if !vacuous {
            return false;
        }
    }

    true
}

/// Per-column accumulator across row groups for
/// [`SegmentIndexes::load_column_stats`].
struct StatsAccumulator {
    min: Option<ColumnStatValue>,
    max: Option<ColumnStatValue>,
    /// Sum of per-row-group null counts; `None` once any row group fails to
    /// report one.
    null_count: Option<u64>,
    /// Row groups that contributed statistics for this column. Only when
    /// this equals the file's row-group count are min/max (and the null
    /// count) proven to cover every row — see [`ColumnStats::null_count`].
    row_groups_with_stats: usize,
    /// A row group's statistics cannot be compared with a predicate bound, so
    /// the other row groups' bounds do not cover the column.
    unusable: bool,
    /// See [`ColumnStats::may_hold_nan`].
    may_hold_nan: bool,
}

impl StatsAccumulator {
    const fn new() -> Self {
        Self {
            min: None,
            max: None,
            null_count: Some(0),
            row_groups_with_stats: 0,
            unusable: false,
            may_hold_nan: false,
        }
    }
}

// ─── SegmentIndexes ────────────────────────────────────────────────────

/// Per-segment handle for accessing all index types through shared LRU caches.
///
/// Cache references are `Option` so segments without a particular index type
/// (or running without caches in tests) can express that statically.
#[derive(Clone)]
pub struct SegmentIndexes {
    segment_dir: PathBuf,
    /// The index catalog seam (FLA Phase 1). Resolves "which artifact of kind T
    /// covers this segment, and where" — replacing the per-accessor
    /// `segment_dir.join(filename)` + `Path::exists` discovery. The LRU caches
    /// below still turn the resolved [`ArtifactLocation`] into a resident
    /// `Arc<T>`, so caching / lazy-load / `miss_count` semantics are unchanged.
    ///
    /// Defaults to a [`ManifestIndexCatalog::empty`] (sidecar-existence-only)
    /// when no catalog is supplied (the test/eager path), so resolution stays
    /// byte-identical to the pre-seam filename-joining behavior there.
    catalog: Arc<dyn IndexCatalog>,
    /// The immutable data this segment's indexes are bound to. Carries the
    /// table name + local/remote data-file location; the catalog keys off it.
    binding: DataBinding,
    star_tree_cache: Option<Arc<StarTreeIndexCache>>,
    inverted_cache: Option<Arc<InvertedIndexCache>>,
    bloom_cache: Option<Arc<BloomFilterCache>>,
    range_cache: Option<Arc<RangeIndexCache>>,
    column_stats: Option<HashMap<String, ColumnStats>>,
    /// Names of the columns covered by this segment's inverted index, sourced
    /// cheaply from the catalog table metadata at construction time.
    ///
    /// This lets the pruning path decide whether a predicate column could
    /// possibly be pruned by the inverted index WITHOUT deserializing the
    /// (multi-MB) index file first (FLA-119). `None` means "unknown" — the
    /// construction site did not supply the list — in which case
    /// [`Self::should_probe_inverted`] conservatively returns `true` to
    /// preserve the pre-FLA-119 behavior (load and probe). A column absent from
    /// a `Some(..)` set genuinely has no inverted index, so probing it could
    /// never prune anyway.
    inverted_columns: Option<Arc<[String]>>,
    /// Names of the columns covered by this segment's bloom filters, sourced
    /// cheaply from the catalog table metadata at construction time. See
    /// [`Self::inverted_columns`] for the `None`/`Some` semantics.
    bloom_columns: Option<Arc<[String]>>,
}

impl SegmentIndexes {
    /// Create a new `SegmentIndexes` for the given segment directory.
    ///
    /// Pass `None` for any cache that the segment does not need (e.g., if the
    /// table has no star-tree config, pass `None` for `star_tree_cache`).
    #[must_use]
    pub fn new(
        segment_dir: PathBuf,
        star_tree_cache: Option<Arc<StarTreeIndexCache>>,
        inverted_cache: Option<Arc<InvertedIndexCache>>,
        bloom_cache: Option<Arc<BloomFilterCache>>,
        range_cache: Option<Arc<RangeIndexCache>>,
        column_stats: Option<HashMap<String, ColumnStats>>,
    ) -> Self {
        // Default seam: an empty manifest (sidecar-existence-only) bound to the
        // local segment dir. This makes resolution byte-identical to the
        // pre-seam filename-joining behavior for the test/eager path.
        let binding = DataBinding::local(Arc::from("__local__"), segment_dir.clone());
        let catalog: Arc<dyn IndexCatalog> = Arc::new(ManifestIndexCatalog::empty());
        Self {
            segment_dir,
            catalog,
            binding,
            star_tree_cache,
            inverted_cache,
            bloom_cache,
            range_cache,
            column_stats,
            inverted_columns: None,
            bloom_columns: None,
        }
    }

    /// Override the index catalog + data binding for this segment (FLA Phase 1).
    ///
    /// Production callers pass the engine's shared [`IndexCatalog`] and the
    /// segment's [`DataBinding`] so artifact resolution is answered by the
    /// catalog (and, in a later phase, can be swapped for an Iceberg-backed
    /// implementation) instead of the default sidecar-existence manifest.
    #[must_use]
    pub fn with_catalog(mut self, catalog: Arc<dyn IndexCatalog>, binding: DataBinding) -> Self {
        self.catalog = catalog;
        self.binding = binding;
        self
    }

    /// Attach the indexed-column name sets sourced from the catalog table
    /// metadata so the pruning path can gate index-file loads on column
    /// membership (FLA-119).
    ///
    /// Pass `inverted_columns` / `bloom_columns` straight from
    /// [`crate::catalog::TableMetadata::inverted_index_columns`] /
    /// [`crate::catalog::TableMetadata::bloom_filter_column_names`]. Leaving
    /// either `None` keeps the conservative pre-FLA-119 behavior (always probe)
    /// for that index type.
    #[must_use]
    pub fn with_index_columns(
        mut self,
        inverted_columns: Option<Arc<[String]>>,
        bloom_columns: Option<Arc<[String]>>,
    ) -> Self {
        self.inverted_columns = inverted_columns;
        self.bloom_columns = bloom_columns;
        self
    }

    /// Whether the inverted index should be probed for the given equality
    /// predicate columns.
    ///
    /// Returns `true` only when at least one predicate column is known to be
    /// covered by this segment's inverted index, or when the covered-column set
    /// is unknown (`None`). When the set is known and disjoint from the
    /// predicate columns, returns `false` — probing would deserialize the index
    /// file only to find no entry for the column, which can never prune
    /// (FLA-119).
    pub fn should_probe_inverted<'a, I>(&self, predicate_columns: I) -> bool
    where
        I: IntoIterator<Item = &'a str>,
    {
        Self::should_probe(self.inverted_columns.as_deref(), predicate_columns)
    }

    /// Whether the bloom filters should be probed for the given equality
    /// predicate columns. Mirror of [`Self::should_probe_inverted`].
    pub fn should_probe_bloom<'a, I>(&self, predicate_columns: I) -> bool
    where
        I: IntoIterator<Item = &'a str>,
    {
        Self::should_probe(self.bloom_columns.as_deref(), predicate_columns)
    }

    /// Whether the bloom column set is explicitly known (not `None`).
    ///
    /// When `bloom_columns` is `None`, the construction site did not supply the
    /// list and `should_probe_bloom` conservatively returns `true` for any
    /// predicate. The FLA-129 selectivity gate needs to distinguish "bloom is
    /// known to be available" from "we don't know, so we conservatively probe":
    /// skipping the inverted probe when bloom might not exist would lose pruning.
    /// This method returns `true` only when the column set is explicitly known.
    #[must_use]
    pub const fn bloom_columns_are_known(&self) -> bool {
        self.bloom_columns.is_some()
    }

    fn should_probe<'a, I>(covered: Option<&[String]>, predicate_columns: I) -> bool
    where
        I: IntoIterator<Item = &'a str>,
    {
        let Some(covered) = covered else {
            // Unknown covered-column set: preserve pre-FLA-119 behavior.
            return true;
        };
        predicate_columns
            .into_iter()
            .any(|col| covered.iter().any(|c| c == col))
    }

    /// Return the star-tree index for this segment, loading it through the
    /// shared cache on first access.
    ///
    /// Returns `Ok(None)` when:
    /// - No star-tree cache is configured (cache is `None`)
    /// - The star-tree index file does not exist on disk
    ///
    /// The file existence check avoids unnecessary error logging from the cache
    /// when the segment simply does not have a star-tree index.
    pub fn star_tree(&self) -> Result<Option<Arc<StarTreeIndex>>> {
        let Some(cache) = &self.star_tree_cache else {
            return Ok(None);
        };

        let Some(idx_path) = self.resolve_local(IndexKind::StarTree, None)? else {
            return Ok(None);
        };

        let index = cache
            .get_or_load(&idx_path)
            .context("failed to load star-tree index through cache")?;

        Ok(Some(index))
    }

    /// Resolve the local artifact path for `kind` through the index catalog.
    ///
    /// Returns `Ok(None)` when the catalog has no such artifact (absent / not
    /// configured / Pending) — matching today's missing-file ⇒ `Ok(None)`
    /// scan-fallback semantics. In Phase 1 every resolved artifact is a
    /// [`ArtifactLocation::LocalFile`]; a non-local artifact is treated as
    /// absent (no remote index load path exists yet).
    fn resolve_local(&self, kind: IndexKind, column: Option<&str>) -> Result<Option<PathBuf>> {
        let Some(artifact) = self.catalog.resolve(&self.binding, kind, column)? else {
            return Ok(None);
        };
        match artifact.location {
            ArtifactLocation::LocalFile(path) => Ok(Some(path)),
            ArtifactLocation::Object(_) => Ok(None),
        }
    }

    /// Whether a resolved star-tree sidecar currently exists on disk, without
    /// loading its bytes. Availability is the recorded generation's file, never a
    /// fixed name.
    pub fn star_tree_file_is_present(&self) -> bool {
        self.resolve_local(IndexKind::StarTree, None)
            .ok()
            .flatten()
            .is_some_and(|path| path.is_file())
    }

    /// Open this segment's inverted index, for the lookups of one predicate.
    /// Its block lists come from the shared cache.
    ///
    /// Returns `Ok(None)` when no inverted cache is configured or the inverted
    /// index file does not exist on disk.
    ///
    /// # Errors
    /// The file is there but cannot be read, or is damaged.
    pub fn inverted(&self) -> Result<Option<InvertedIndexReader>> {
        let Some(cache) = &self.inverted_cache else {
            return Ok(None);
        };

        let Some(idx_path) = self.resolve_local(IndexKind::Inverted, None)? else {
            return Ok(None);
        };

        InvertedIndexReader::open(&idx_path, cache)
    }

    /// The bloom filter cache, which also holds those read from object storage.
    pub(crate) fn bloom_cache(&self) -> Option<&BloomFilterCache> {
        self.bloom_cache.as_deref()
    }

    /// Return the bloom filter set for this segment, loading it through the
    /// shared cache on first access.
    ///
    /// Bloom filters are embedded in the Parquet file metadata, so this checks
    /// for `data.parquet` rather than a separate index file.
    ///
    /// Returns `Ok(None)` when no bloom cache is configured or the Parquet file
    /// does not exist on disk.
    pub fn bloom(&self) -> Result<Option<Arc<BloomFilterSet>>> {
        let Some(cache) = &self.bloom_cache else {
            return Ok(None);
        };

        let Some(parquet_path) = self.resolve_local(IndexKind::Bloom, None)? else {
            return Ok(None);
        };

        let filters = cache
            .get_or_load(&parquet_path)
            .context("failed to load bloom filters through cache")?;

        Ok(Some(filters))
    }

    /// Return the range index for a specific column, loading it through the
    /// shared cache on first access.
    ///
    /// Range index files are stored as `range_{column}.{generation}.idx` in the
    /// segment directory, as `indexes.json` records.
    ///
    /// Returns `Ok(None)` when no range cache is configured or the range
    /// index file does not exist on disk.
    pub fn range(&self, column: &str) -> Result<Option<Arc<RangeBitmap>>> {
        let Some(cache) = &self.range_cache else {
            return Ok(None);
        };

        let Some(idx_path) = self.resolve_local(IndexKind::Range, Some(column))? else {
            return Ok(None);
        };

        let bitmap = cache
            .get_or_load(&idx_path)
            .with_context(|| format!("failed to load range index for column '{column}'"))?;

        Ok(Some(bitmap))
    }

    /// Load per-column min/max statistics from the Parquet file in the given
    /// segment directory.
    ///
    /// Opens `data.parquet`, iterates over all row groups and column chunks,
    /// and merges min/max values across row groups to produce global statistics.
    ///
    /// Returns `None` if the file does not exist or contains no statistics.
    pub fn load_column_stats(segment_dir: &Path) -> Option<HashMap<String, ColumnStats>> {
        let file = std::fs::File::open(segment_dir.join("data.parquet")).ok()?;
        let reader = SerializedFileReader::new(file).ok()?;
        Self::column_stats_from_metadata(reader.metadata())
    }

    /// [`Self::load_column_stats`] for a data file that is not
    /// `{segment_dir}/data.parquet` (the Iceberg data file of a sealed segment),
    /// keeping only the statistics that are comparable with the `declared` type
    /// of their column (see [`Self::column_stats_for_declared`]).
    pub fn load_column_stats_from_file(
        parquet_path: &Path,
        declared: &datafusion::arrow::datatypes::Schema,
    ) -> Option<HashMap<String, ColumnStats>> {
        let file = std::fs::File::open(parquet_path).ok()?;
        let reader = SerializedFileReader::new(file).ok()?;
        Self::column_stats_for_declared(reader.metadata(), declared)
    }

    /// [`Self::column_stats_from_metadata`], keeping only the columns whose
    /// statistics are comparable with predicates on the `declared` column type.
    ///
    /// A sealed segment's data file stores some declared types as another
    /// Iceberg type (`UInt64` as decimal bytes, `Date64` as days); comparing the
    /// raw statistics with a literal of the declared type would prune wrongly. A
    /// column whose file type is not in the same statistics domain as its
    /// declared type gets no statistics, so it is never pruned.
    pub(crate) fn column_stats_for_declared(
        metadata: &datafusion::parquet::file::metadata::ParquetMetaData,
        declared: &datafusion::arrow::datatypes::Schema,
    ) -> Option<HashMap<String, ColumnStats>> {
        let mut stats = Self::column_stats_from_metadata(metadata)?;
        let file = datafusion::parquet::arrow::parquet_to_arrow_schema(
            metadata.file_metadata().schema_descr(),
            metadata.file_metadata().key_value_metadata(),
        )
        .ok()?;
        stats.retain(|name, _| {
            match (declared.field_with_name(name), file.field_with_name(name)) {
                (Ok(declared), Ok(file)) => {
                    stats_domain_matches(declared.data_type(), file.data_type())
                }
                _ => false,
            }
        });
        // A column widened to `Float64` since its file was written is compared
        // as `f64`, like its values.
        for (name, column) in &mut stats {
            if declared.field_with_name(name).is_ok_and(|field| {
                *field.data_type() == datafusion::arrow::datatypes::DataType::Float64
            }) {
                for bound in [&mut column.min, &mut column.max] {
                    if let ColumnStatValue::Float32(value) = *bound {
                        *bound = ColumnStatValue::Double(f64::from(value));
                    }
                }
            }
        }
        (!stats.is_empty()).then_some(stats)
    }

    /// Compute per-column min/max statistics from already-loaded Parquet footer
    /// metadata.
    ///
    /// This is the shared core of statistics extraction: [`load_column_stats`]
    /// opens the local `data.parquet` and delegates here, while S3-backed
    /// segments call this directly on footer metadata fetched via a ranged read
    /// (so split-storage segments get the same stats pruning as local ones —
    /// FLA-124). Iterates all row groups and column chunks, merging min/max
    /// across row groups to produce global statistics.
    ///
    /// The timestamp/arrow-type normalization (FLA-93) lives here and must be
    /// preserved exactly: it is correctness-critical for predicate bounds.
    ///
    /// Returns `None` if the metadata contains no row groups or no usable
    /// statistics.
    ///
    /// [`load_column_stats`]: Self::load_column_stats
    pub(crate) fn column_stats_from_metadata(
        metadata: &datafusion::parquet::file::metadata::ParquetMetaData,
    ) -> Option<HashMap<String, ColumnStats>> {
        let num_row_groups = metadata.num_row_groups();

        if num_row_groups == 0 {
            return None;
        }

        let mut stats_map: HashMap<String, StatsAccumulator> = HashMap::new();

        // The embedded Arrow schema resolves timestamp units that parquet's
        // logical types cannot represent: second-granularity Arrow timestamps
        // are written as plain INT64 with NO logical type, so the divisor
        // lookup below would otherwise leave their stats in seconds while
        // predicate bounds are epoch millis (FLA-93).
        let arrow_types: HashMap<String, datafusion::arrow::datatypes::DataType> =
            datafusion::parquet::arrow::parquet_to_arrow_schema(
                metadata.file_metadata().schema_descr(),
                metadata.file_metadata().key_value_metadata(),
            )
            .ok()
            .map(|schema| {
                schema
                    .fields()
                    .iter()
                    .map(|f| (f.name().clone(), f.data_type().clone()))
                    .collect()
            })
            .unwrap_or_default();

        for rg_idx in 0..num_row_groups {
            let rg_meta = metadata.row_group(rg_idx);

            for col_idx in 0..rg_meta.num_columns() {
                accumulate_column_stats(&mut stats_map, rg_meta.column(col_idx), &arrow_types);
            }
        }

        // Convert accumulators into ColumnStats, dropping columns that have
        // no valid statistics. The null count is only kept when every row
        // group contributed statistics, per the ColumnStats contract.
        let result: HashMap<String, ColumnStats> = stats_map
            .into_iter()
            .filter_map(|(name, acc)| {
                if acc.unusable {
                    return None;
                }
                let null_count = if acc.row_groups_with_stats == num_row_groups {
                    acc.null_count
                } else {
                    None
                };
                Some((
                    name,
                    ColumnStats {
                        min: acc.min?,
                        max: acc.max?,
                        null_count,
                        may_hold_nan: acc.may_hold_nan,
                    },
                ))
            })
            .collect();

        if result.is_empty() {
            None
        } else {
            Some(result)
        }
    }

    /// Access the pre-loaded column statistics for this segment.
    pub const fn column_stats(&self) -> Option<&HashMap<String, ColumnStats>> {
        self.column_stats.as_ref()
    }
}

/// Fold one column chunk's statistics into the per-column accumulators.
///
/// A column with no statistics, or whose statistics no predicate bound can be
/// compared with (a decimal that is not a non-negative integer fitting `u64`),
/// adds nothing and so never prunes.
fn accumulate_column_stats(
    stats_map: &mut HashMap<String, StatsAccumulator>,
    col_meta: &datafusion::parquet::file::metadata::ColumnChunkMetaData,
    arrow_types: &HashMap<String, datafusion::arrow::datatypes::DataType>,
) {
    let col_name = col_meta.column_descr().name().to_owned();

    if may_hold_nan(col_meta) {
        stats_map
            .entry(col_name.clone())
            .or_insert_with(StatsAccumulator::new)
            .may_hold_nan = true;
    }

    let Some(statistics) = col_meta.statistics() else {
        return;
    };
    let logical_type = col_meta.column_descr().logical_type_ref();
    let converted = col_meta.column_descr().converted_type();
    let (rg_min, rg_max) = match arrow_types.get(&col_name) {
        // A scale-0 decimal is an integer (the Iceberg form of a `UInt64`
        // column): compare its statistics as `u64` when they fit.
        Some(datafusion::arrow::datatypes::DataType::Decimal128(_, 0)) => {
            let datafusion::parquet::file::statistics::Statistics::FixedLenByteArray(bounds) =
                statistics
            else {
                return;
            };
            let bound = |value: Option<&datafusion::parquet::data_type::FixedLenByteArray>| {
                value
                    .and_then(|v| decimal_bytes_as_u64(v.data()))
                    .map(ColumnStatValue::UInt64)
            };
            let (min, max) = (bound(bounds.min_opt()), bound(bounds.max_opt()));
            if min.is_none() || max.is_none() {
                stats_map
                    .entry(col_name)
                    .or_insert_with(StatsAccumulator::new)
                    .unusable = true;
                return;
            }
            (min, max)
        }
        // Other decimal statistics are big-endian two's-complement bytes that
        // no predicate bound compares with: never prune on them.
        Some(
            datafusion::arrow::datatypes::DataType::Decimal128(..)
            | datafusion::arrow::datatypes::DataType::Decimal256(..),
        ) => return,
        arrow_type => extract_min_max(statistics, logical_type, arrow_type, converted),
    };

    let entry = stats_map
        .entry(col_name)
        .or_insert_with(StatsAccumulator::new);
    entry.row_groups_with_stats += 1;
    entry.null_count = match (entry.null_count, statistics.null_count_opt()) {
        (Some(acc), Some(n)) => acc.checked_add(n),
        _ => None,
    };

    // Merge: global min = min(all rg mins)
    if let Some(new_min) = rg_min {
        entry.min = Some(match entry.min.take() {
            Some(existing) if existing.partial_cmp(&new_min) == Some(std::cmp::Ordering::Less) => {
                existing
            }
            Some(existing) if existing.partial_cmp(&new_min).is_none() => existing,
            _ => new_min,
        });
    }

    // Merge: global max = max(all rg maxes)
    if let Some(new_max) = rg_max {
        entry.max = Some(match entry.max.take() {
            Some(existing)
                if existing.partial_cmp(&new_max) == Some(std::cmp::Ordering::Greater) =>
            {
                existing
            }
            Some(existing) if existing.partial_cmp(&new_max).is_none() => existing,
            _ => new_max,
        });
    }
}

/// Whether a float column chunk may hold NaN: it records no NaN count of zero
/// and is not all NULL (a writer records no count for a chunk without values).
fn may_hold_nan(col_meta: &datafusion::parquet::file::metadata::ColumnChunkMetaData) -> bool {
    use datafusion::parquet::basic::Type;
    if !matches!(
        col_meta.column_descr().physical_type(),
        Type::FLOAT | Type::DOUBLE
    ) {
        return false;
    }
    let all_null = |nulls| u64::try_from(col_meta.num_values()) == Ok(nulls);
    col_meta.statistics().is_none_or(|statistics| {
        statistics.nan_count_opt() != Some(0) && !statistics.null_count_opt().is_some_and(all_null)
    })
}

/// A decimal statistic (big-endian two's-complement bytes) as a `u64`, when it is
/// a non-negative integer that fits.
fn decimal_bytes_as_u64(bytes: &[u8]) -> Option<u64> {
    if bytes.is_empty() || bytes.len() > 16 {
        return None;
    }
    let mut widened = if bytes[0] & 0x80 == 0 {
        [0; 16]
    } else {
        [0xff; 16]
    };
    widened[16 - bytes.len()..].copy_from_slice(bytes);
    u64::try_from(i128::from_be_bytes(widened)).ok()
}

/// Whether min/max statistics of a column stored as `file` compare correctly
/// with a literal of the `declared` type: the same type, integers of any width
/// (statistics are widened to Int64), a `UInt64` stored as a scale-0 decimal
/// (statistics are read as `u64`), strings, a `Float32` file column declared
/// `Float64`, or timestamps (the file's unit is converted to milliseconds when
/// the statistics are read).
fn stats_domain_matches(
    declared: &datafusion::arrow::datatypes::DataType,
    file: &datafusion::arrow::datatypes::DataType,
) -> bool {
    use datafusion::arrow::datatypes::DataType::{
        Decimal128, Float32, Float64, Int8, Int16, Int32, Int64, LargeUtf8, Timestamp, UInt8,
        UInt16, UInt32, UInt64, Utf8, Utf8View,
    };
    if declared == file {
        return true;
    }
    let integer = |t: &datafusion::arrow::datatypes::DataType| {
        matches!(t, Int8 | Int16 | Int32 | Int64 | UInt8 | UInt16 | UInt32)
    };
    let string =
        |t: &datafusion::arrow::datatypes::DataType| matches!(t, Utf8 | LargeUtf8 | Utf8View);
    (integer(declared) && integer(file))
        || (matches!(declared, UInt64) && matches!(file, Decimal128(_, 0)))
        || (string(declared) && string(file))
        || (matches!(declared, Float64) && matches!(file, Float32))
        || (matches!(declared, Timestamp(..)) && matches!(file, Timestamp(..)))
}

/// `(multiplier, divisor)` pair that converts a raw Int64 timestamp stat in
/// the column's own unit to epoch milliseconds. `(1, 1)` for non-timestamp
/// columns and millisecond timestamps.
///
/// The Arrow type (from the embedded `ARROW:schema` metadata) takes
/// precedence: parquet has no SECONDS timestamp unit, so second-granularity
/// Arrow timestamps carry no parquet logical type at all. Files without
/// Arrow metadata resolve through the parquet logical type.
const fn timestamp_millis_conversion(
    arrow_type: Option<&datafusion::arrow::datatypes::DataType>,
    logical_type: Option<&datafusion::parquet::basic::LogicalType>,
) -> (i64, i64) {
    use datafusion::arrow::datatypes::{DataType, TimeUnit as ArrowTimeUnit};
    use datafusion::parquet::basic::{LogicalType, TimeUnit as ParquetTimeUnit};

    if let Some(DataType::Timestamp(unit, _)) = arrow_type {
        return match unit {
            ArrowTimeUnit::Second => (1_000, 1),
            ArrowTimeUnit::Millisecond => (1, 1),
            ArrowTimeUnit::Microsecond => (1, 1_000),
            ArrowTimeUnit::Nanosecond => (1, 1_000_000),
        };
    }
    match logical_type {
        Some(LogicalType::Timestamp(timestamp)) => match timestamp.unit {
            ParquetTimeUnit::MILLIS => (1, 1),
            ParquetTimeUnit::MICROS => (1, 1_000),
            ParquetTimeUnit::NANOS => (1, 1_000_000),
        },
        _ => (1, 1),
    }
}

/// Ceiling division for the max-stat normalization.
const fn div_ceil_i64(v: i64, d: i64) -> i64 {
    -((-v).div_euclid(d))
}

/// Extract typed min/max values from Parquet column statistics.
///
/// Int64 stats on Timestamp columns are normalized to epoch MILLISECONDS so
/// they compare in the same unit as predicate bounds (the optimizer
/// normalizes all Timestamp literals to millis). The min is floored and the
/// max is ceiled, so sub-millisecond truncation can only WIDEN the stats
/// range — pruning stays sound.
fn extract_min_max(
    stats: &datafusion::parquet::file::statistics::Statistics,
    logical_type: Option<&datafusion::parquet::basic::LogicalType>,
    arrow_type: Option<&datafusion::arrow::datatypes::DataType>,
    converted: datafusion::parquet::basic::ConvertedType,
) -> (Option<ColumnStatValue>, Option<ColumnStatValue>) {
    use datafusion::parquet::file::statistics::Statistics;
    let (ts_mul, ts_divisor) = timestamp_millis_conversion(arrow_type, logical_type);
    let unsigned_32 = converted == datafusion::parquet::basic::ConvertedType::UINT_32;
    let unsigned_64 = converted == datafusion::parquet::basic::ConvertedType::UINT_64;
    match stats {
        Statistics::Int32(s) => {
            // UINT_32 is stored as the INT32 bit pattern; widen as unsigned.
            let widen = |v: i32| {
                if unsigned_32 {
                    i64::from(v.cast_unsigned())
                } else {
                    i64::from(v)
                }
            };
            (
                s.min_opt().map(|v| ColumnStatValue::Int64(widen(*v))),
                s.max_opt().map(|v| ColumnStatValue::Int64(widen(*v))),
            )
        }
        // UINT_64 is stored as the INT64 bit pattern: read it unsigned.
        Statistics::Int64(s) if unsigned_64 => (
            s.min_opt()
                .map(|v| ColumnStatValue::UInt64(v.cast_unsigned())),
            s.max_opt()
                .map(|v| ColumnStatValue::UInt64(v.cast_unsigned())),
        ),
        Statistics::Int64(s) => (
            s.min_opt()
                .map(|v| ColumnStatValue::Int64(v.saturating_mul(ts_mul).div_euclid(ts_divisor))),
            s.max_opt().map(|v| {
                ColumnStatValue::Int64(div_ceil_i64(v.saturating_mul(ts_mul), ts_divisor))
            }),
        ),
        Statistics::Float(s) => (
            s.min_opt().map(|v| ColumnStatValue::Float32(*v)),
            s.max_opt().map(|v| ColumnStatValue::Float32(*v)),
        ),
        Statistics::Double(s) => (
            s.min_opt().map(|v| ColumnStatValue::Double(*v)),
            s.max_opt().map(|v| ColumnStatValue::Double(*v)),
        ),
        Statistics::ByteArray(s) => (
            s.min_opt()
                .map(|v| ColumnStatValue::Bytes(v.data().to_vec())),
            s.max_opt()
                .map(|v| ColumnStatValue::Bytes(v.data().to_vec())),
        ),
        Statistics::FixedLenByteArray(s) => (
            s.min_opt()
                .map(|v| ColumnStatValue::Bytes(v.data().to_vec())),
            s.max_opt()
                .map(|v| ColumnStatValue::Bytes(v.data().to_vec())),
        ),
        _ => (None, None),
    }
}

impl fmt::Debug for SegmentIndexes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SegmentIndexes")
            .field("segment_dir", &self.segment_dir)
            .field("catalog", &self.catalog)
            .field("binding", &self.binding)
            .field(
                "star_tree_cache",
                &self.star_tree_cache.as_ref().map(|_| "configured"),
            )
            .field(
                "inverted_cache",
                &self.inverted_cache.as_ref().map(|_| "configured"),
            )
            .field(
                "bloom_cache",
                &self.bloom_cache.as_ref().map(|_| "configured"),
            )
            .field(
                "range_cache",
                &self.range_cache.as_ref().map(|_| "configured"),
            )
            .field(
                "column_stats",
                &self
                    .column_stats
                    .as_ref()
                    .map(|s| format!("{} columns", s.len())),
            )
            .field("inverted_columns", &self.inverted_columns)
            .field("bloom_columns", &self.bloom_columns)
            .finish()
    }
}

// ─── Tests ──────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tempfile::TempDir;

    use super::*;
    use crate::index_cache::{BloomFilterCache, InvertedIndexCache, StarTreeIndexCache};
    use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

    fn test_star_tree_config() -> StarTreeConfig {
        StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "city".to_owned()],
            metric_aggregations: vec![
                MetricAggregation {
                    column: "population".to_owned(),
                    functions: vec![AggregationFunction::Sum],
                },
                MetricAggregation {
                    column: "*".to_owned(),
                    functions: vec![AggregationFunction::Count],
                },
            ],
            max_leaf_records: 1,
        }
    }

    fn write_test_csv(dir: &std::path::Path) -> std::path::PathBuf {
        let csv_path = dir.join("cities.csv");
        std::fs::write(
            &csv_path,
            "city,country,population\n\
             NYC,US,8000000\n\
             LA,US,4000000\n\
             Chicago,US,2700000\n\
             Berlin,DE,3700000\n\
             Munich,DE,1500000\n\
             Tokyo,JP,14000000\n",
        )
        .expect("write CSV");
        csv_path
    }

    /// Set up a segment directory with a Parquet file and a star-tree index.
    /// Returns (tmp_dir_guard, segment_dir, sealed data file).
    async fn setup_indexed_segment() -> (TempDir, PathBuf, PathBuf) {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = write_test_csv(&csv_dir);

        let config = test_star_tree_config();
        let (_schema, seg_meta) = crate::test_utils::seal_csv_segment(
            &data_dir,
            "cities",
            &csv_path,
            crate::ingestion::flush::SealIndexConfig {
                star_tree: Some(&config),
                ..Default::default()
            },
            Default::default(),
        )
        .await;

        let segment_dir = crate::test_utils::segment_dir(&data_dir, "cities", &seg_meta);
        let idx_path = crate::index_state::recorded_sidecar(
            &crate::test_utils::segment_dir(&data_dir, "cities", &seg_meta),
            &seg_meta.indexes,
            crate::index_state::SidecarKind::StarTree,
            None,
        )
        .expect("the seal records its star-tree");
        assert!(
            idx_path.exists(),
            "the recorded star-tree index should exist"
        );

        let data_file = crate::test_utils::sealed_data_file(&seg_meta);
        (tmp, segment_dir, data_file)
    }

    /// Set up a segment directory with a Parquet file and an inverted index.
    /// Returns (tmp_dir_guard, segment_dir).
    async fn setup_inverted_indexed_segment() -> (TempDir, PathBuf) {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");

        let csv_path = write_test_csv(&csv_dir);

        let (_schema, seg_meta) = crate::test_utils::seal_csv_segment(
            &data_dir,
            "cities",
            &csv_path,
            crate::ingestion::flush::SealIndexConfig {
                inverted_index_columns: Some(&["city".to_owned(), "country".to_owned()]),
                ..Default::default()
            },
            Default::default(),
        )
        .await;

        let segment_dir = crate::test_utils::segment_dir(&data_dir, "cities", &seg_meta);
        let idx_path = crate::index_state::recorded_sidecar(
            &crate::test_utils::segment_dir(&data_dir, "cities", &seg_meta),
            &seg_meta.indexes,
            crate::index_state::SidecarKind::Inverted,
            None,
        )
        .expect("the seal records its inverted index");
        assert!(
            idx_path.exists(),
            "the recorded inverted index should exist"
        );

        (tmp, segment_dir)
    }

    // ─── None-cache tests ─────────────────────────────────────────────

    #[test]
    fn star_tree_returns_none_when_cache_is_none() {
        let indexes = SegmentIndexes::new(
            PathBuf::from("/nonexistent/segment"),
            None,
            None,
            None,
            None,
            None,
        );
        let result = indexes.star_tree().expect("should not error");
        assert!(
            result.is_none(),
            "star_tree() should return None when cache is None"
        );
    }

    #[test]
    fn inverted_returns_none_when_cache_is_none() {
        let indexes = SegmentIndexes::new(
            PathBuf::from("/nonexistent/segment"),
            None,
            None,
            None,
            None,
            None,
        );
        let result = indexes.inverted().expect("should not error");
        assert!(
            result.is_none(),
            "inverted() should return None when cache is None"
        );
    }

    #[test]
    fn bloom_returns_none_when_cache_is_none() {
        let indexes = SegmentIndexes::new(
            PathBuf::from("/nonexistent/segment"),
            None,
            None,
            None,
            None,
            None,
        );
        let result = indexes.bloom().expect("should not error");
        assert!(
            result.is_none(),
            "bloom() should return None when cache is None"
        );
    }

    // ─── Missing-file tests ──────────────────────────────────────────

    #[test]
    fn star_tree_returns_none_when_file_missing() {
        let tmp = TempDir::new().expect("create temp dir");
        let cache = Arc::new(StarTreeIndexCache::new(100 * 1024 * 1024));
        let indexes = SegmentIndexes::new(
            tmp.path().to_path_buf(),
            Some(cache),
            None,
            None,
            None,
            None,
        );
        let result = indexes.star_tree().expect("should not error");
        assert!(
            result.is_none(),
            "star_tree() should return None when index file doesn't exist"
        );
    }

    #[test]
    fn inverted_returns_none_when_file_missing() {
        let tmp = TempDir::new().expect("create temp dir");
        let cache = Arc::new(InvertedIndexCache::new(100 * 1024 * 1024));
        let indexes = SegmentIndexes::new(
            tmp.path().to_path_buf(),
            None,
            Some(cache),
            None,
            None,
            None,
        );
        let result = indexes.inverted().expect("should not error");
        assert!(
            result.is_none(),
            "inverted() should return None when index file doesn't exist"
        );
    }

    #[test]
    fn bloom_returns_none_when_file_missing() {
        let tmp = TempDir::new().expect("create temp dir");
        let cache = Arc::new(BloomFilterCache::new(100 * 1024 * 1024));
        let indexes = SegmentIndexes::new(
            tmp.path().to_path_buf(),
            None,
            None,
            Some(cache),
            None,
            None,
        );
        let result = indexes.bloom().expect("should not error");
        assert!(
            result.is_none(),
            "bloom() should return None when data.parquet doesn't exist"
        );
    }

    // ─── Happy-path tests ────────────────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn star_tree_returns_some_when_cache_and_file_exist() {
        let (_tmp, segment_dir, _data_file) = setup_indexed_segment().await;
        let record = crate::index_state::IndexRecord::read(&segment_dir)
            .unwrap()
            .expect("the seal records its indexes")
            .indexes;
        let binding =
            DataBinding::local(Arc::from("cities"), segment_dir.clone()).with_indexes(record);

        let cache = Arc::new(StarTreeIndexCache::new(100 * 1024 * 1024));
        let indexes = SegmentIndexes::new(
            segment_dir,
            Some(Arc::clone(&cache)),
            None,
            None,
            None,
            None,
        )
        .with_catalog(Arc::new(ManifestIndexCatalog::empty()), binding);

        let result = indexes.star_tree().expect("should not error");
        assert!(
            result.is_some(),
            "star_tree() should return Some when cache and file exist"
        );

        let index = result.expect("already checked is_some");
        assert!(
            !index.nodes.is_empty(),
            "loaded star-tree index should have tree nodes"
        );

        assert_eq!(
            cache.entry_count(),
            1,
            "cache should have one entry after loading"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn inverted_returns_some_when_cache_and_file_exist() {
        let (_tmp, segment_dir) = setup_inverted_indexed_segment().await;
        let record = crate::index_state::IndexRecord::read(&segment_dir)
            .unwrap()
            .expect("the seal records its indexes")
            .indexes;
        let binding =
            DataBinding::local(Arc::from("cities"), segment_dir.clone()).with_indexes(record);

        let cache = Arc::new(InvertedIndexCache::new(100 * 1024 * 1024));
        let indexes = SegmentIndexes::new(
            segment_dir,
            None,
            Some(Arc::clone(&cache)),
            None,
            None,
            None,
        )
        .with_catalog(Arc::new(ManifestIndexCatalog::empty()), binding);

        let result = indexes.inverted().expect("should not error");
        assert!(
            result.is_some(),
            "inverted() should return Some when cache and file exist"
        );

        let index = result.expect("already checked is_some");
        assert!(
            index.covers("city"),
            "loaded inverted index should contain city=NYC"
        );

        assert_eq!(
            cache.entry_count(),
            1,
            "cache should have one entry after loading"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bloom_returns_some_when_cache_and_file_exist() {
        let (_tmp, segment_dir, data_file) = setup_indexed_segment().await;

        // The segment's sealed data file is named by its binding, so bloom
        // filters should load.
        let cache = Arc::new(BloomFilterCache::new(100 * 1024 * 1024));
        let indexes = SegmentIndexes::new(
            segment_dir.clone(),
            None,
            None,
            Some(Arc::clone(&cache)),
            None,
            None,
        )
        .with_catalog(
            Arc::new(crate::index_catalog::ManifestIndexCatalog::empty()),
            crate::index_catalog::DataBinding::local_file(
                Arc::from("cities"),
                segment_dir,
                data_file,
            ),
        );

        let result = indexes.bloom().expect("should not error");
        assert!(
            result.is_some(),
            "bloom() should return Some when cache and the sealed data file exist"
        );

        assert_eq!(
            cache.entry_count(),
            1,
            "cache should have one entry after loading"
        );
    }

    // ─── Debug impl test ─────────────────────────────────────────────

    #[test]
    fn debug_shows_configured_caches() {
        let indexes = SegmentIndexes::new(
            PathBuf::from("/tmp/test-segment"),
            Some(Arc::new(StarTreeIndexCache::new(1024))),
            None,
            Some(Arc::new(BloomFilterCache::new(1024))),
            None,
            None,
        );
        let debug = format!("{indexes:?}");
        assert!(
            debug.contains("star_tree_cache: Some(\"configured\")"),
            "debug output should show star_tree_cache as configured: {debug}"
        );
        assert!(
            debug.contains("inverted_cache: None"),
            "debug output should show inverted_cache as None: {debug}"
        );
        assert!(
            debug.contains("bloom_cache: Some(\"configured\")"),
            "debug output should show bloom_cache as configured: {debug}"
        );
    }

    // ─── should_probe gate (FLA-119) ────────────────────────────────────

    fn indexes_with_columns(
        inverted: Option<Vec<&str>>,
        bloom: Option<Vec<&str>>,
    ) -> SegmentIndexes {
        let to_arc = |v: Vec<&str>| -> Arc<[String]> {
            v.into_iter().map(str::to_owned).collect::<Vec<_>>().into()
        };
        SegmentIndexes::new(PathBuf::from("/tmp/seg"), None, None, None, None, None)
            .with_index_columns(inverted.map(to_arc), bloom.map(to_arc))
    }

    #[test]
    fn should_probe_skips_when_column_not_covered() {
        let idx = indexes_with_columns(Some(vec!["country"]), Some(vec!["country"]));
        assert!(
            !idx.should_probe_inverted(["city"]),
            "a non-inverted predicate column must NOT trigger an inverted probe"
        );
        assert!(
            !idx.should_probe_bloom(["city"]),
            "a non-bloom predicate column must NOT trigger a bloom probe"
        );
    }

    #[test]
    fn should_probe_when_any_column_covered() {
        let idx = indexes_with_columns(Some(vec!["country"]), Some(vec!["country"]));
        assert!(
            idx.should_probe_inverted(["country"]),
            "an inverted predicate column must trigger a probe"
        );
        assert!(
            idx.should_probe_inverted(["city", "country"]),
            "any one covered column among the predicates must trigger a probe"
        );
        assert!(idx.should_probe_bloom(["country"]));
    }

    #[test]
    fn should_probe_when_columns_unknown() {
        let idx = indexes_with_columns(None, None);
        assert!(
            idx.should_probe_inverted(["anything"]),
            "unknown inverted set falls back to always-probe (pre-FLA-119)"
        );
        assert!(
            idx.should_probe_bloom(["anything"]),
            "unknown bloom set falls back to always-probe (pre-FLA-119)"
        );
    }

    #[test]
    fn should_probe_skips_when_covered_set_empty() {
        let idx = indexes_with_columns(Some(vec![]), Some(vec![]));
        assert!(
            !idx.should_probe_inverted(["country"]),
            "an empty (known) covered set means no column is indexed — never probe"
        );
        assert!(!idx.should_probe_bloom(["country"]));
    }

    // ─── ColumnStatValue tests ──────────────────────────────────────────

    #[test]
    fn column_stat_value_int64_ordering() {
        let a = ColumnStatValue::Int64(10);
        let b = ColumnStatValue::Int64(20);
        assert!(a < b);
        assert!(b > a);
        assert_eq!(a, ColumnStatValue::Int64(10));
    }

    #[test]
    fn column_stat_value_uint64_orders_above_i64_max_and_parses_unsigned() {
        let small = ColumnStatValue::UInt64(5);
        let huge = ColumnStatValue::UInt64(u64::MAX);
        assert!(small < huge);
        assert_eq!(small.parse_predicate("18446744073709551615"), Some(huge));
        // negative / non-numeric literals do not parse: no pruning.
        assert_eq!(small.parse_predicate("-1"), None);
        assert_eq!(small.parse_predicate("x"), None);
        // never comparable with a signed stat.
        assert_eq!(small.partial_cmp(&ColumnStatValue::Int64(5)), None);
    }

    #[test]
    fn column_stat_value_double_ordering() {
        let a = ColumnStatValue::Double(1.5);
        let b = ColumnStatValue::Double(2.5);
        assert!(a < b);
        assert!(b > a);
        assert_eq!(a, ColumnStatValue::Double(1.5));
    }

    #[test]
    fn column_stat_value_bytes_ordering() {
        let a = ColumnStatValue::Bytes(b"abc".to_vec());
        let b = ColumnStatValue::Bytes(b"def".to_vec());
        assert!(a < b);
        assert!(b > a);
        assert_eq!(a, ColumnStatValue::Bytes(b"abc".to_vec()));
    }

    #[test]
    fn column_stat_value_type_mismatch_is_none() {
        let int_val = ColumnStatValue::Int64(42);
        let double_val = ColumnStatValue::Double(42.0);
        assert_eq!(
            int_val.partial_cmp(&double_val),
            None,
            "comparing Int64 and Double should return None"
        );
    }

    #[test]
    fn parse_predicate_int64() {
        let template = ColumnStatValue::Int64(0);
        assert_eq!(
            template.parse_predicate("42"),
            Some(ColumnStatValue::Int64(42))
        );
        assert_eq!(
            template.parse_predicate("abc"),
            None,
            "non-numeric string should fail to parse as Int64"
        );
    }

    #[test]
    fn parse_predicate_double() {
        let template = ColumnStatValue::Double(0.0);
        assert_eq!(
            template.parse_predicate("3.5"),
            Some(ColumnStatValue::Double(3.5))
        );
    }

    #[test]
    fn parse_predicate_bytes() {
        let template = ColumnStatValue::Bytes(Vec::new());
        assert_eq!(
            template.parse_predicate("hello"),
            Some(ColumnStatValue::Bytes(b"hello".to_vec()))
        );
    }

    // ─── Column stats loading test ──────────────────────────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn load_column_stats_from_parquet() {
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_path = write_test_csv(tmp.path());
        let (schema, seg_meta) = crate::test_utils::seal_csv_segment(
            &data_dir,
            "cities",
            &csv_path,
            crate::ingestion::flush::SealIndexConfig::default(),
            Default::default(),
        )
        .await;

        let stats = SegmentIndexes::load_column_stats_from_file(
            &crate::test_utils::sealed_data_file(&seg_meta),
            &schema,
        )
        .expect("should load column stats from the sealed data file");

        // The CSV has: city (string), country (string), population (int64).
        // population values: 8000000, 4000000, 2700000, 3700000, 1500000, 14000000
        assert!(
            stats.contains_key("population"),
            "column stats should contain 'population'"
        );

        let pop_stats = &stats["population"];
        assert_eq!(
            pop_stats.min,
            ColumnStatValue::Int64(1_500_000),
            "population min should be 1,500,000 (Munich)"
        );
        assert_eq!(
            pop_stats.max,
            ColumnStatValue::Int64(14_000_000),
            "population max should be 14,000,000 (Tokyo)"
        );
        assert_eq!(
            pop_stats.null_count,
            Some(0),
            "population has no NULLs; the loader must prove it (Some(0)), \
             not report unknown — elision (FLA-106) depends on this proof"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn load_column_stats_counts_nulls() {
        // CSV with two empty population cells → 2 NULLs in the Int64 column.
        let tmp = TempDir::new().expect("create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("create csv dir");
        let csv_path = csv_dir.join("cities.csv");
        std::fs::write(
            &csv_path,
            "city,country,population\n\
             NYC,US,8000000\n\
             LA,US,\n\
             Berlin,DE,\n\
             Tokyo,JP,14000000\n",
        )
        .expect("write CSV");

        let (schema, seg_meta) = crate::test_utils::seal_csv_segment(
            &data_dir,
            "cities",
            &csv_path,
            crate::ingestion::flush::SealIndexConfig::default(),
            Default::default(),
        )
        .await;

        let stats = SegmentIndexes::load_column_stats_from_file(
            &crate::test_utils::sealed_data_file(&seg_meta),
            &schema,
        )
        .expect("should load column stats from the sealed data file");
        let pop_stats = &stats["population"];
        assert_eq!(
            pop_stats.null_count,
            Some(2),
            "two empty CSV cells must surface as a proven null count of 2"
        );
        // And the vacuity check must refuse to elide on a column with NULLs
        // even when the bounds are otherwise vacuous.
        let rp = range_pred(Some(("0", true)), None);
        assert!(
            !stats_prove_all_match(&stats, &rp),
            "elision must be refused when the column has NULLs"
        );
    }

    // ─── stats_prove_all_match (FLA-106 vacuity) ────────────────────────

    /// Stats map with a single Int64 column `ts` covering [100, 200] and a
    /// proven-zero null count.
    fn int_stats(min: i64, max: i64) -> HashMap<String, ColumnStats> {
        HashMap::from([(
            "ts".to_owned(),
            ColumnStats {
                min: ColumnStatValue::Int64(min),
                max: ColumnStatValue::Int64(max),
                null_count: Some(0),
                may_hold_nan: false,
            },
        )])
    }

    fn range_pred(
        lower: Option<(&str, bool)>,
        upper: Option<(&str, bool)>,
    ) -> crate::segment_query::RangePredicate {
        crate::segment_query::RangePredicate {
            column: "ts".to_owned(),
            lower: lower.map(|(v, _)| v.to_owned()),
            lower_inclusive: lower.is_some_and(|(_, inc)| inc),
            upper: upper.map(|(v, _)| v.to_owned()),
            upper_inclusive: upper.is_some_and(|(_, inc)| inc),
        }
    }

    /// Inclusivity boundary matrix at exact stat values — the off-by-one
    /// surface called out as risk #1 in the FLA-106 design. Stats: [100, 200].
    #[test]
    fn vacuity_lower_bound_inclusive_boundary_matrix() {
        let stats = int_stats(100, 200);
        // >= L: vacuous iff min >= L
        assert!(stats_prove_all_match(
            &stats,
            &range_pred(Some(("99", true)), None)
        ));
        assert!(
            stats_prove_all_match(&stats, &range_pred(Some(("100", true)), None)),
            ">= min is satisfied by the row AT min — vacuous"
        );
        assert!(
            !stats_prove_all_match(&stats, &range_pred(Some(("101", true)), None)),
            ">= min+1 excludes the row at min — NOT vacuous"
        );
    }

    #[test]
    fn vacuity_lower_bound_exclusive_boundary_matrix() {
        let stats = int_stats(100, 200);
        // > L: vacuous iff min > L
        assert!(stats_prove_all_match(
            &stats,
            &range_pred(Some(("99", false)), None)
        ));
        assert!(
            !stats_prove_all_match(&stats, &range_pred(Some(("100", false)), None)),
            "> min excludes the row AT min — NOT vacuous"
        );
        assert!(!stats_prove_all_match(
            &stats,
            &range_pred(Some(("101", false)), None)
        ));
    }

    #[test]
    fn vacuity_upper_bound_inclusive_boundary_matrix() {
        let stats = int_stats(100, 200);
        // <= U: vacuous iff max <= U
        assert!(stats_prove_all_match(
            &stats,
            &range_pred(None, Some(("201", true)))
        ));
        assert!(
            stats_prove_all_match(&stats, &range_pred(None, Some(("200", true)))),
            "<= max is satisfied by the row AT max — vacuous"
        );
        assert!(
            !stats_prove_all_match(&stats, &range_pred(None, Some(("199", true)))),
            "<= max-1 excludes the row at max — NOT vacuous"
        );
    }

    #[test]
    fn vacuity_upper_bound_exclusive_boundary_matrix() {
        let stats = int_stats(100, 200);
        // < U: vacuous iff max < U
        assert!(stats_prove_all_match(
            &stats,
            &range_pred(None, Some(("201", false)))
        ));
        assert!(
            !stats_prove_all_match(&stats, &range_pred(None, Some(("200", false)))),
            "< max excludes the row AT max — NOT vacuous"
        );
        assert!(!stats_prove_all_match(
            &stats,
            &range_pred(None, Some(("199", false)))
        ));
    }

    #[test]
    fn vacuity_between_requires_both_bounds_vacuous() {
        let stats = int_stats(100, 200);
        // Both vacuous → vacuous.
        assert!(stats_prove_all_match(
            &stats,
            &range_pred(Some(("100", true)), Some(("200", true)))
        ));
        // Lower vacuous, upper not → NOT vacuous.
        assert!(!stats_prove_all_match(
            &stats,
            &range_pred(Some(("100", true)), Some(("150", true)))
        ));
        // Upper vacuous, lower not → NOT vacuous.
        assert!(!stats_prove_all_match(
            &stats,
            &range_pred(Some(("150", true)), Some(("200", true)))
        ));
    }

    #[test]
    fn vacuity_no_bounds_is_trivially_vacuous() {
        let stats = int_stats(100, 200);
        assert!(stats_prove_all_match(&stats, &range_pred(None, None)));
    }

    #[test]
    fn vacuity_refused_without_column_stats() {
        let stats: HashMap<String, ColumnStats> = HashMap::new();
        assert!(
            !stats_prove_all_match(&stats, &range_pred(Some(("0", true)), None)),
            "no stats for the column → never elide"
        );
    }

    /// A file may hold NaN as soon as one of its row groups may.
    #[test]
    fn one_row_group_without_a_nan_count_makes_the_file_unknown() {
        use datafusion::parquet::basic::Type as PhysicalType;
        use datafusion::parquet::file::metadata::ColumnChunkMetaData;
        use datafusion::parquet::file::statistics::{Statistics, ValueStatistics};
        use datafusion::parquet::schema::types::{ColumnDescriptor, ColumnPath, Type};

        let column = Arc::new(ColumnDescriptor::new(
            Arc::new(
                Type::primitive_type_builder("x", PhysicalType::DOUBLE)
                    .build()
                    .expect("type"),
            ),
            0,
            0,
            ColumnPath::from("x"),
        ));
        let row_group = |nan_count| {
            ColumnChunkMetaData::builder(Arc::clone(&column))
                .set_num_values(2)
                .set_statistics(Statistics::Double(
                    ValueStatistics::new(Some(1.0), Some(2.0), None, Some(0), false)
                        .with_nan_count(nan_count),
                ))
                .build()
                .expect("column chunk")
        };
        for (counts, expected) in [
            ([Some(0), Some(0)], false),
            ([Some(0), None], true),
            ([None, Some(0)], true),
            ([Some(1), Some(0)], true),
        ] {
            let mut stats = HashMap::new();
            for count in counts {
                accumulate_column_stats(&mut stats, &row_group(count), &HashMap::new());
            }
            assert_eq!(stats["x"].may_hold_nan, expected, "{counts:?}");
        }
    }

    #[test]
    fn vacuity_refused_with_nonzero_or_unknown_null_count() {
        for null_count in [Some(1), None] {
            let stats = HashMap::from([(
                "ts".to_owned(),
                ColumnStats {
                    min: ColumnStatValue::Int64(100),
                    max: ColumnStatValue::Int64(200),
                    null_count,
                    may_hold_nan: false,
                },
            )]);
            assert!(
                !stats_prove_all_match(&stats, &range_pred(Some(("0", true)), None)),
                "null_count={null_count:?} must refuse elision even with a \
                 vacuous bound — NULL rows fail the raw predicate but would \
                 be included by the star-tree"
            );
        }
    }

    /// NaN rows fail the bound, but the bounds leave them out.
    #[test]
    fn datafusion_bounds_round_outwards_and_need_proof_of_coverage() {
        use datafusion::arrow::datatypes::{DataType, TimeUnit};
        use datafusion::common::ScalarValue;
        use datafusion::common::stats::Precision;

        let stats = ColumnStats {
            min: ColumnStatValue::Int64(-1_500),
            max: ColumnStatValue::Int64(1_500),
            null_count: Some(2),
            may_hold_nan: false,
        };
        let seconds = |zone: Option<&str>| {
            stats
                .datafusion_statistics(&DataType::Timestamp(TimeUnit::Second, zone.map(Into::into)))
        };
        let bounds = seconds(None);
        assert_eq!(
            (bounds.min_value, bounds.max_value),
            (
                Precision::Exact(ScalarValue::TimestampSecond(Some(-2), None)),
                Precision::Exact(ScalarValue::TimestampSecond(Some(2), None)),
            )
        );
        // A zoneless file time read in another zone is shifted.
        assert_eq!(seconds(Some("+07:00")).min_value, Precision::Absent);

        let unproven = ColumnStats {
            null_count: None,
            ..stats
        };
        assert_eq!(
            unproven.datafusion_statistics(&DataType::Int64),
            datafusion::common::ColumnStatistics::new_unknown()
        );
    }

    #[test]
    fn vacuity_refused_when_the_column_may_hold_nan() {
        let mut stats = int_stats(100, 200);
        for column in stats.values_mut() {
            column.may_hold_nan = true;
        }
        assert!(!stats_prove_all_match(
            &stats,
            &range_pred(Some(("0", true)), None)
        ));
    }

    #[test]
    fn vacuity_refused_for_unparseable_bound() {
        let stats = int_stats(100, 200);
        assert!(
            !stats_prove_all_match(&stats, &range_pred(Some(("not-a-number", true)), None)),
            "stats/predicate type mismatch → never elide"
        );
        assert!(!stats_prove_all_match(
            &stats,
            &range_pred(None, Some(("2026-06-05 13:30:00", true)))
        ));
    }

    #[test]
    fn vacuity_double_and_bytes_stat_types() {
        let dstats = HashMap::from([(
            "ts".to_owned(),
            ColumnStats {
                min: ColumnStatValue::Double(1.5),
                max: ColumnStatValue::Double(9.5),
                null_count: Some(0),
                may_hold_nan: false,
            },
        )]);
        assert!(stats_prove_all_match(
            &dstats,
            &range_pred(Some(("1.5", true)), None)
        ));
        assert!(!stats_prove_all_match(
            &dstats,
            &range_pred(Some(("1.5", false)), None)
        ));

        let bstats = HashMap::from([(
            "ts".to_owned(),
            ColumnStats {
                min: ColumnStatValue::Bytes(b"bbb".to_vec()),
                max: ColumnStatValue::Bytes(b"yyy".to_vec()),
                null_count: Some(0),
                may_hold_nan: false,
            },
        )]);
        assert!(stats_prove_all_match(
            &bstats,
            &range_pred(Some(("aaa", false)), None)
        ));
        assert!(!stats_prove_all_match(
            &bstats,
            &range_pred(None, Some(("xxx", true)))
        ));
    }

    /// FLA-228: a `UInt64` column sealed into Iceberg is a scale-0 decimal; its
    /// statistics are read as `u64` so a value outside `[min, max]` prunes, and a
    /// column holding a value that is not a `u64` has no statistics at all.
    #[test]
    fn decimal_bridged_unsigned_statistics_are_read_as_u64() {
        use datafusion::arrow::array::Decimal128Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::parquet::arrow::ArrowWriter;
        use datafusion::parquet::file::properties::WriterProperties;

        let declared = Schema::new(vec![Field::new("u64", DataType::UInt64, false)]);
        let file_schema = Arc::new(Schema::new(vec![Field::new(
            "u64",
            DataType::Decimal128(20, 0),
            false,
        )]));
        let stats_of = |row_groups: &[Vec<i128>]| {
            let tmp = tempfile::tempdir().unwrap();
            let path = tmp.path().join("t.parquet");
            let props = WriterProperties::builder()
                .set_max_row_group_row_count(Some(2))
                .build();
            let mut writer = ArrowWriter::try_new(
                std::fs::File::create(&path).unwrap(),
                Arc::clone(&file_schema),
                Some(props),
            )
            .unwrap();
            for values in row_groups {
                let column = Decimal128Array::from(values.clone())
                    .with_precision_and_scale(20, 0)
                    .unwrap();
                writer
                    .write(
                        &RecordBatch::try_new(Arc::clone(&file_schema), vec![Arc::new(column)])
                            .unwrap(),
                    )
                    .unwrap();
                writer.flush().unwrap();
            }
            writer.close().unwrap();
            SegmentIndexes::load_column_stats_from_file(&path, &declared)
        };

        let stats = stats_of(&[vec![7, 9], vec![5, i128::from(u64::MAX)]]).expect("statistics");
        let column = &stats["u64"];
        assert_eq!(column.min, ColumnStatValue::UInt64(5));
        assert_eq!(column.max, ColumnStatValue::UInt64(u64::MAX));
        // One row group holds a value no `u64` can: no bound covers the column.
        assert!(stats_of(&[vec![7, 9], vec![-1, 5]]).is_none());
        assert!(stats_of(&[vec![7, 9], vec![5, i128::from(u64::MAX) + 1]]).is_none());
    }
}
