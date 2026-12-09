// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! [`IcebergStarTreeSegment`] — an index-only [`Segment`] backed by a star-tree
//! built over a foreign Iceberg snapshot.
//!
//! It serves aggregations **purely** from a resident
//! [`StarTreeIndex`] via the shared [`crate::star_tree::serve`] path — the same
//! code the owned `ParquetSegment` uses. The Iceberg Parquet data files are
//! NEVER read on this path: that is the whole point of the split index/data
//! model (index local-ish + microsecond reads; raw data stays in the user's
//! object store, untouched).
//!
//! Because it is index-only, it has no Parquet fallback. The optimizer
//! guarantees (SEAM 1) that it is only planned when a `Ready` artifact is bound
//! to the resolved snapshot, and [`Segment::can_use_index`] re-confirms
//! serviceability per request.

use std::collections::HashSet;
use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider as _;

use crate::index_catalog::SnapshotId;
use crate::segment_query::{AggregationRequest, Segment};
use crate::star_tree::builder::StarTreeIndex;
use crate::star_tree::config::StarTreeConfig;
use crate::star_tree::serve::can_serve_star_tree;

/// An index-only segment serving a foreign Iceberg snapshot's aggregations from
/// a resident star-tree.
#[derive(Debug)]
pub struct IcebergStarTreeSegment {
    /// Fully-qualified `catalog.namespace.table`, for diagnostics.
    table: Arc<str>,
    /// The snapshot this index is bound to. Carried for provenance/logging; the
    /// binding correctness gate lives in the registry/source, not here.
    snapshot: SnapshotId,
    /// The resident star-tree, loaded once from the artifact (via the shared
    /// LRU cache) by the segment source.
    star_tree: Arc<StarTreeIndex>,
    /// The config this star-tree was built with — the serviceability oracle.
    config: StarTreeConfig,
    fallback: Option<Arc<super::scan_segment::IcebergScanProvider>>,
    lifetime: Option<Arc<crate::read_lifetime::ReadLifetime>>,
}

impl IcebergStarTreeSegment {
    #[must_use]
    pub fn with_lifetime(
        mut self,
        lifetime: Option<Arc<crate::read_lifetime::ReadLifetime>>,
    ) -> Self {
        self.lifetime = lifetime;
        self
    }
    #[must_use]
    pub fn with_fallback(
        mut self,
        provider: Arc<super::scan_segment::IcebergScanProvider>,
    ) -> Self {
        self.fallback = Some(provider);
        self
    }
    /// Construct from an already-loaded star-tree index and its config.
    #[must_use]
    pub const fn new(
        table: Arc<str>,
        snapshot: SnapshotId,
        star_tree: Arc<StarTreeIndex>,
        config: StarTreeConfig,
    ) -> Self {
        Self {
            table,
            snapshot,
            star_tree,
            config,
            fallback: None,
            lifetime: None,
        }
    }
}

#[async_trait::async_trait]
impl Segment for IcebergStarTreeSegment {
    async fn prepare_scan_provider(
        self: Arc<Self>,
        _request: &AggregationRequest,
    ) -> Result<Option<Arc<dyn datafusion::catalog::TableProvider>>> {
        Ok(self
            .fallback
            .as_ref()
            .map(|provider| Arc::clone(provider) as Arc<dyn datafusion::catalog::TableProvider>))
    }
    fn count_column_proofs(&self, request: &AggregationRequest) -> HashSet<String> {
        let Some(fallback) = &self.fallback else {
            return HashSet::new();
        };
        let schema = fallback.schema();
        request
            .aggregates
            .iter()
            .filter(|aggregate| {
                aggregate.function == crate::segment_query::AggFunction::Count
                    && aggregate.column != "*"
                    && schema
                        .field_with_name(&aggregate.column)
                        .is_ok_and(|field| !field.is_nullable())
            })
            .map(|aggregate| aggregate.column.clone())
            .collect()
    }

    fn can_use_index(&self, request: &AggregationRequest) -> bool {
        // Append-only Iceberg snapshot: no validity bitmap, no vacuous-range
        // elision needed (the optimizer already classified range predicates).
        // Re-confirm serviceability against the config via the shared gate.
        can_serve_star_tree(&self.config, request)
            && crate::star_tree::serve::index_supports_request(
                &self.star_tree,
                request,
                &self.count_column_proofs(request),
            )
    }

    fn query(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        if let Some(token) = &self.lifetime {
            token.check()?;
        }
        if !self.can_use_index(request) {
            // The optimizer marked this servable but the request doesn't match
            // the config — fail loudly rather than scan (we have no Parquet
            // fallback, and a silent empty result would be wrong).
            return Err(anyhow::anyhow!(
                "iceberg star-tree segment for '{}' (snapshot {}) cannot serve this request \
                 (optimizer/segment serviceability disagreement)",
                self.table,
                self.snapshot.0,
            ));
        }
        let result = crate::star_tree::serve::query_star_tree_index_with_count_proofs(
            &self.star_tree,
            request,
            &self.count_column_proofs(request),
        )
        .with_context(|| {
            format!(
                "iceberg star-tree query failed for '{}' (snapshot {})",
                self.table, self.snapshot.0
            )
        });
        if let Some(token) = &self.lifetime {
            token.check()?;
        }
        result
    }

    // parquet_path()/parquet_size_bytes()/row_count() default to None: this
    // segment is index-only — no Iceberg Parquet is ever read on the star-tree
    // path, and it must never be included in a batched scan plan.
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Array, Int32Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;

    use super::*;
    use crate::segment_query::{AggFunction, AggregateExpr};
    use crate::star_tree::builder::StarTreeBuilder;
    use crate::star_tree::config::{AggregationFunction, MetricAggregation};

    fn config() -> StarTreeConfig {
        StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "device".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "duration_ms".to_owned(),
                functions: vec![AggregationFunction::Sum, AggregationFunction::Count],
            }],
            max_leaf_records: 1,
        }
    }

    /// Build a tiny in-memory star-tree from hand-rolled batches.
    fn build_index() -> Arc<StarTreeIndex> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("device", DataType::Utf8, false),
            Field::new("duration_ms", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["US", "US", "DE", "US"])),
                Arc::new(StringArray::from(vec!["ios", "web", "ios", "ios"])),
                Arc::new(Int32Array::from(vec![10, 20, 30, 40])),
            ],
        )
        .expect("batch");
        Arc::new(StarTreeBuilder::build(&[batch], &config()).expect("build star-tree"))
    }

    fn sum_request() -> AggregationRequest {
        AggregationRequest {
            group_by: vec!["country".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "duration_ms".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        }
    }

    #[test]
    fn serves_aggregation_from_star_tree() {
        let seg = IcebergStarTreeSegment::new(
            Arc::from("lake.demo.events"),
            SnapshotId(7),
            build_index(),
            config(),
        );
        assert!(seg.can_use_index(&sum_request()));
        let batch = seg.query(&sum_request()).expect("query");

        // country GROUP BY: US = 10+20+40 = 70, DE = 30.
        let countries: Vec<String> = {
            let col = batch.column(0);
            let arr = col
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("utf8 group key");
            (0..arr.len()).map(|i| arr.value(i).to_owned()).collect()
        };
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int64 sum");
        let mut got: Vec<(String, i64)> = countries
            .into_iter()
            .enumerate()
            .map(|(i, c)| (c, sums.value(i)))
            .collect();
        got.sort();
        assert_eq!(
            got,
            vec![("DE".to_owned(), 30), ("US".to_owned(), 70)],
            "star-tree must answer the SUM(duration_ms) GROUP BY country"
        );
    }

    #[test]
    fn index_only_segment_has_no_parquet_path() {
        let seg = IcebergStarTreeSegment::new(
            Arc::from("lake.demo.events"),
            SnapshotId(7),
            build_index(),
            config(),
        );
        assert!(
            seg.parquet_path().is_none(),
            "index-only segment must never expose a Parquet path"
        );
        assert!(seg.row_count().is_none());
    }

    #[test]
    fn uncovered_request_is_not_servable() {
        let seg = IcebergStarTreeSegment::new(
            Arc::from("lake.demo.events"),
            SnapshotId(7),
            build_index(),
            config(),
        );
        // GROUP BY a non-dimension column → not servable.
        let bad = AggregationRequest {
            group_by: vec!["browser".to_owned()],
            aggregates: vec![AggregateExpr {
                column: "duration_ms".to_owned(),
                function: AggFunction::Sum,
            }],
            predicates: vec![],
            range_predicates: vec![],
            exclusion_predicates: vec![],
            in_predicates: vec![],
        };
        assert!(!seg.can_use_index(&bad));
        assert!(
            seg.query(&bad).is_err(),
            "uncovered request must error, not scan"
        );
    }
}
