// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Index filter trait and implementations for bitmap-driven query optimization.
//!
//! Provides a composable abstraction over different index types (inverted index
//! posting lists, upsert validity bitmaps) so the query execution layer can
//! uniformly ask "how many rows match?" and "which rows match?" without coupling
//! to any specific index implementation.

use std::fmt::Debug;
use std::sync::Arc;

use roaring::RoaringBitmap;

use crate::range_bitmap::RangeBitmap;

/// A filter backed by a pre-computed index structure.
///
/// Implementations wrap different index types (inverted index posting lists,
/// upsert validity bitmaps, etc.) behind a uniform interface. Filters can be
/// composed via [`AndFilter`] to intersect multiple index results.
pub trait IndexFilter: Send + Sync + Debug {
    /// Whether this filter can answer `COUNT(*)` without scanning rows.
    fn can_optimize_count(&self) -> bool {
        false
    }

    /// Return the exact row count if the filter can compute it cheaply.
    fn count(&self) -> Option<usize> {
        None
    }

    /// Whether this filter can produce a bitmap of matching row IDs.
    fn can_produce_bitmap(&self) -> bool {
        false
    }

    /// Return the bitmap of matching row IDs, if available.
    fn bitmap(&self) -> Option<RoaringBitmap> {
        None
    }
}

// ---------------------------------------------------------------------------
// InvertedIndexFilter
// ---------------------------------------------------------------------------

/// Wraps a pre-computed posting list from an inverted index.
///
/// Both count and bitmap are available — the posting list already contains the
/// exact set of matching row IDs.
#[derive(Debug)]
pub struct InvertedIndexFilter {
    posting_list: RoaringBitmap,
}

impl InvertedIndexFilter {
    #[must_use]
    pub const fn new(posting_list: RoaringBitmap) -> Self {
        Self { posting_list }
    }
}

impl IndexFilter for InvertedIndexFilter {
    fn can_optimize_count(&self) -> bool {
        true
    }

    fn count(&self) -> Option<usize> {
        usize::try_from(self.posting_list.len()).ok()
    }

    fn can_produce_bitmap(&self) -> bool {
        true
    }

    fn bitmap(&self) -> Option<RoaringBitmap> {
        Some(self.posting_list.clone())
    }
}

// ---------------------------------------------------------------------------
// ValidDocIdsFilter
// ---------------------------------------------------------------------------

/// Wraps the upsert validity bitmap — the set of row IDs that have not been
/// deleted or superseded by a newer version.
///
/// On its own this filter cannot answer `COUNT(*)` because it represents
/// validity, not a predicate match. It must be composed with a predicate
/// filter (e.g. via [`AndFilter`]) to produce a count.
#[derive(Debug)]
pub struct ValidDocIdsFilter {
    valid_bitmap: RoaringBitmap,
}

impl ValidDocIdsFilter {
    #[must_use]
    pub const fn new(valid_bitmap: RoaringBitmap) -> Self {
        Self { valid_bitmap }
    }
}

impl IndexFilter for ValidDocIdsFilter {
    fn can_produce_bitmap(&self) -> bool {
        true
    }

    fn bitmap(&self) -> Option<RoaringBitmap> {
        Some(self.valid_bitmap.clone())
    }
}

// ---------------------------------------------------------------------------
// AndFilter
// ---------------------------------------------------------------------------

/// Composes multiple [`IndexFilter`]s by intersecting (AND-ing) their bitmaps.
///
/// All children must be able to produce bitmaps for the composite to produce
/// a bitmap or count. An `AndFilter` with no children is considered inert
/// (cannot optimize or produce bitmaps).
#[derive(Debug)]
pub struct AndFilter {
    children: Vec<Box<dyn IndexFilter>>,
}

impl AndFilter {
    #[must_use]
    pub fn new(children: Vec<Box<dyn IndexFilter>>) -> Self {
        Self { children }
    }
}

impl IndexFilter for AndFilter {
    fn can_optimize_count(&self) -> bool {
        !self.children.is_empty() && self.children.iter().all(|c| c.can_produce_bitmap())
    }

    fn count(&self) -> Option<usize> {
        let combined = self.bitmap()?;
        usize::try_from(combined.len()).ok()
    }

    fn can_produce_bitmap(&self) -> bool {
        !self.children.is_empty() && self.children.iter().all(|c| c.can_produce_bitmap())
    }

    fn bitmap(&self) -> Option<RoaringBitmap> {
        self.children
            .iter()
            .try_fold(None::<RoaringBitmap>, |acc, child| {
                let child_bitmap = child.bitmap()?;
                Some(match acc {
                    None => Some(child_bitmap),
                    Some(existing) => Some(existing & child_bitmap),
                })
            })
            .flatten()
    }
}

// ---------------------------------------------------------------------------
// RangeIndexFilter
// ---------------------------------------------------------------------------

/// Wraps a [`RangeBitmap`] to answer range predicates (`<=`, `<`, `>=`, `>`,
/// `between`) using the bit-sliced index.
///
/// Bounds are `i64` column values; NULL rows satisfy no bound.
#[derive(Debug)]
pub struct RangeIndexFilter {
    range_bitmap: Arc<RangeBitmap>,
    lower: Option<i64>,
    lower_inclusive: bool,
    upper: Option<i64>,
    upper_inclusive: bool,
}

impl RangeIndexFilter {
    #[must_use]
    pub const fn new(
        range_bitmap: Arc<RangeBitmap>,
        lower: Option<i64>,
        lower_inclusive: bool,
        upper: Option<i64>,
        upper_inclusive: bool,
    ) -> Self {
        Self {
            range_bitmap,
            lower,
            lower_inclusive,
            upper,
            upper_inclusive,
        }
    }

    /// The index offsets the bounds cover, `None` when nothing can match.
    fn offsets(&self) -> Option<(u64, u64)> {
        self.range_bitmap.offset_bounds(
            self.lower.map(|value| (value, self.lower_inclusive)),
            self.upper.map(|value| (value, self.upper_inclusive)),
        )
    }

    /// Compute the matching bitmap from the range bounds.
    fn compute_bitmap(&self) -> RoaringBitmap {
        self.offsets()
            .map_or_else(RoaringBitmap::new, |(min, max)| {
                self.range_bitmap.between(min, max)
            })
    }

    /// Compute the matching cardinality without materializing the bitmap.
    fn compute_cardinality(&self) -> u64 {
        self.offsets().map_or(0, |(min, max)| {
            self.range_bitmap.between_cardinality(min, max)
        })
    }
}

impl IndexFilter for RangeIndexFilter {
    fn can_optimize_count(&self) -> bool {
        true
    }

    fn count(&self) -> Option<usize> {
        usize::try_from(self.compute_cardinality()).ok()
    }

    fn can_produce_bitmap(&self) -> bool {
        true
    }

    fn bitmap(&self) -> Option<RoaringBitmap> {
        Some(self.compute_bitmap())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inverted_filter_count() {
        let mut bm = RoaringBitmap::new();
        bm.insert(1);
        bm.insert(5);
        bm.insert(42);

        let filter = InvertedIndexFilter::new(bm.clone());

        assert!(
            filter.can_optimize_count(),
            "should be able to optimize count"
        );
        assert_eq!(
            filter.count(),
            Some(3),
            "count should match bitmap cardinality"
        );
        assert!(
            filter.can_produce_bitmap(),
            "should be able to produce bitmap"
        );
        assert_eq!(
            filter.bitmap(),
            Some(bm),
            "bitmap should match the original posting list"
        );
    }

    #[test]
    fn valid_doc_ids_filter_no_count() {
        let mut bm = RoaringBitmap::new();
        bm.insert(0);
        bm.insert(3);
        bm.insert(7);

        let filter = ValidDocIdsFilter::new(bm.clone());

        assert!(
            !filter.can_optimize_count(),
            "validity filter alone cannot optimize count"
        );
        assert_eq!(
            filter.count(),
            None,
            "count should be None for validity filter"
        );
        assert!(
            filter.can_produce_bitmap(),
            "validity filter should produce a bitmap"
        );
        assert_eq!(
            filter.bitmap(),
            Some(bm),
            "bitmap should match the original validity bitmap"
        );
    }

    #[test]
    fn and_filter_intersects() {
        // Child A: rows {1, 2, 3, 4}
        let mut a = RoaringBitmap::new();
        a.insert_range(1..=4);
        // Child B: rows {3, 4, 5, 6}
        let mut b = RoaringBitmap::new();
        b.insert_range(3..=6);

        let filter = AndFilter::new(vec![
            Box::new(InvertedIndexFilter::new(a)),
            Box::new(InvertedIndexFilter::new(b)),
        ]);

        assert!(filter.can_optimize_count());
        assert_eq!(
            filter.count(),
            Some(2),
            "intersection of {{1..=4}} and {{3..=6}} should be {{3, 4}}"
        );

        let bm = filter.bitmap().expect("should produce a bitmap");
        assert!(bm.contains(3));
        assert!(bm.contains(4));
        assert!(!bm.contains(2));
        assert!(!bm.contains(5));
    }

    #[test]
    fn and_filter_empty_children() {
        let filter = AndFilter::new(vec![]);

        assert!(
            !filter.can_optimize_count(),
            "empty AndFilter cannot optimize count"
        );
        assert_eq!(filter.count(), None, "empty AndFilter has no count");
        assert!(
            !filter.can_produce_bitmap(),
            "empty AndFilter cannot produce bitmap"
        );
        assert_eq!(filter.bitmap(), None, "empty AndFilter has no bitmap");
    }

    #[test]
    fn and_filter_with_validity() {
        // Posting list: rows {10, 20, 30, 40, 50}
        let mut posting = RoaringBitmap::new();
        for &id in &[10, 20, 30, 40, 50] {
            posting.insert(id);
        }

        // Validity bitmap: rows {20, 30, 60, 70} (only 20 and 30 overlap)
        let mut valid = RoaringBitmap::new();
        for &id in &[20, 30, 60, 70] {
            valid.insert(id);
        }

        let filter = AndFilter::new(vec![
            Box::new(InvertedIndexFilter::new(posting)),
            Box::new(ValidDocIdsFilter::new(valid)),
        ]);

        assert!(
            filter.can_optimize_count(),
            "all children can produce bitmaps, so AND can optimize count"
        );
        assert_eq!(
            filter.count(),
            Some(2),
            "only rows 20 and 30 are in both posting list and validity bitmap"
        );

        let bm = filter.bitmap().expect("should produce a bitmap");
        assert!(bm.contains(20));
        assert!(bm.contains(30));
        assert!(!bm.contains(10), "row 10 is not valid");
        assert!(!bm.contains(60), "row 60 is not in posting list");
    }

    // ─── RangeIndexFilter tests ─────────────────────────────────────

    #[test]
    fn range_filter_lte() {
        use crate::range_bitmap::RangeBitmapBuilder;

        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let bitmap = Arc::new(b.build());

        let filter = RangeIndexFilter::new(bitmap, None, false, Some(3), true);
        assert!(filter.can_optimize_count());
        assert_eq!(filter.count(), Some(4), "lte(3) should have 4 rows");

        let bm = filter.bitmap().expect("should produce bitmap");
        assert!(bm.contains(0));
        assert!(bm.contains(3));
        assert!(!bm.contains(4));
    }

    #[test]
    fn range_filter_gte() {
        use crate::range_bitmap::RangeBitmapBuilder;

        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let bitmap = Arc::new(b.build());

        let filter = RangeIndexFilter::new(bitmap, Some(5), true, None, false);
        assert_eq!(filter.count(), Some(3), "gte(5) should have 3 rows");

        let bm = filter.bitmap().expect("should produce bitmap");
        assert!(bm.contains(5));
        assert!(bm.contains(7));
        assert!(!bm.contains(4));
    }

    #[test]
    fn range_filter_between() {
        use crate::range_bitmap::RangeBitmapBuilder;

        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let bitmap = Arc::new(b.build());

        let filter = RangeIndexFilter::new(bitmap, Some(2), true, Some(5), true);
        assert_eq!(filter.count(), Some(4), "between(2, 5) should have 4 rows");

        let bm = filter.bitmap().expect("should produce bitmap");
        for i in 2..=5 {
            assert!(bm.contains(i), "should contain row {i}");
        }
        assert!(!bm.contains(1));
        assert!(!bm.contains(6));
    }

    #[test]
    fn range_filter_exclusive_bounds() {
        use crate::range_bitmap::RangeBitmapBuilder;

        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let bitmap = Arc::new(b.build());

        // exclusive lower (2, ...] and exclusive upper [..., 5)
        // effectively between(3, 4)
        let filter = RangeIndexFilter::new(bitmap, Some(2), false, Some(5), false);
        assert_eq!(
            filter.count(),
            Some(2),
            "exclusive(2, 5) should have 2 rows"
        );

        let bm = filter.bitmap().expect("should produce bitmap");
        assert!(bm.contains(3));
        assert!(bm.contains(4));
        assert!(!bm.contains(2));
        assert!(!bm.contains(5));
    }

    #[test]
    fn range_filter_no_bounds_returns_all() {
        use crate::range_bitmap::RangeBitmapBuilder;

        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let bitmap = Arc::new(b.build());

        let filter = RangeIndexFilter::new(bitmap, None, false, None, false);
        assert_eq!(filter.count(), Some(8), "no bounds should return all rows");
    }

    #[test]
    fn range_filter_inverted_range_is_empty() {
        use crate::range_bitmap::RangeBitmapBuilder;

        let mut b = RangeBitmapBuilder::new(7);
        for v in 0..=7 {
            b.add(v);
        }
        let bitmap = Arc::new(b.build());

        // lower > upper → empty
        let filter = RangeIndexFilter::new(bitmap, Some(5), true, Some(2), true);
        assert_eq!(filter.count(), Some(0), "inverted range should be empty");
    }
}
