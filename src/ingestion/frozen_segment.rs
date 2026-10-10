// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
// SPDX-License-Identifier: Apache-2.0

//! Request-specific hot storage captured under the table publication barrier.

use std::sync::Arc;

use anyhow::{Result, bail};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;

use crate::cache_memory_pool::WorkerMemoryReservation;
use crate::query_exec::ScanExecutionContext;
use crate::segment_query::{AggregationRequest, Segment};

/// Exact clone-owned vector/string representations of one request.
pub fn request_allocation_bytes(request: &AggregationRequest) -> Result<usize> {
    use crate::segment_query::{
        AggregateExpr, EqualityPredicate, ExclusionPredicate, RangePredicate,
    };
    use anyhow::Context as _;
    let mut bytes = 0usize;
    for (count, width) in [
        (request.group_by.len(), std::mem::size_of::<String>()),
        (
            request.aggregates.len(),
            std::mem::size_of::<AggregateExpr>(),
        ),
        (
            request.predicates.len(),
            std::mem::size_of::<EqualityPredicate>(),
        ),
        (
            request.range_predicates.len(),
            std::mem::size_of::<RangePredicate>(),
        ),
        (
            request.exclusion_predicates.len(),
            std::mem::size_of::<ExclusionPredicate>(),
        ),
    ] {
        bytes = count
            .checked_mul(width)
            .and_then(|slots| bytes.checked_add(slots))
            .context("aggregation request allocation overflow")?;
    }
    let strings = request
        .group_by
        .iter()
        .map(String::as_str)
        .chain(
            request
                .aggregates
                .iter()
                .map(|aggregate| aggregate.column.as_str()),
        )
        .chain(
            request
                .predicates
                .iter()
                .flat_map(|predicate| [predicate.column.as_str(), predicate.value.as_str()]),
        )
        .chain(request.range_predicates.iter().flat_map(|predicate| {
            std::iter::once(predicate.column.as_str())
                .chain(predicate.lower.as_deref())
                .chain(predicate.upper.as_deref())
        }))
        .chain(request.exclusion_predicates.iter().flat_map(|predicate| {
            std::iter::once(predicate.column.as_str())
                .chain(predicate.values.iter().map(String::as_str))
        }));
    for string in strings {
        bytes = bytes
            .checked_add(string.len())
            .context("aggregation request string extent overflow")?;
    }
    for predicate in &request.exclusion_predicates {
        bytes = predicate
            .values
            .len()
            .checked_mul(std::mem::size_of::<String>())
            .and_then(|slots| bytes.checked_add(slots))
            .context("aggregation request value slots overflow")?;
    }
    Ok(bytes)
}

#[derive(Debug)]
pub struct FrozenAggregationInput {
    pub request: AggregationRequest,
    pub provider: Arc<dyn TableProvider>,
    pub row_count: usize,
    pub filtered_count: Option<usize>,
    pub can_prune: bool,
    pub has_validity_bitmap: bool,
    pub _allocation: Option<WorkerMemoryReservation>,
}

#[derive(Debug)]
pub struct FrozenSegment {
    input: FrozenAggregationInput,
}

impl FrozenSegment {
    pub const fn new(input: FrozenAggregationInput) -> Self {
        Self { input }
    }

    fn validate(&self, request: &AggregationRequest) -> Result<()> {
        if request != &self.input.request {
            bail!("captured mutable generation belongs to a different aggregation request");
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Segment for FrozenSegment {
    fn scan_provider(&self) -> Option<Arc<dyn TableProvider>> {
        Some(Arc::clone(&self.input.provider))
    }

    async fn prepare_scan_provider(
        self: Arc<Self>,
        request: &AggregationRequest,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        self.validate(request)?;
        Ok(self.scan_provider())
    }

    fn query(&self, request: &AggregationRequest) -> Result<RecordBatch> {
        self.validate(request)?;
        bail!("captured mutable generation requires worker-local asynchronous execution")
    }

    async fn query_async_with_execution(
        &self,
        request: &AggregationRequest,
        execution: &ScanExecutionContext,
    ) -> Result<RecordBatch> {
        self.validate(request)?;
        let context = crate::query_exec::local_scan_context(Some(execution), None)?;
        context.register_table("captured_mutable", Arc::clone(&self.input.provider))?;
        crate::query_exec::execute_scan_query_public(&context, "captured_mutable", request).await
    }

    fn can_use_index(&self, _request: &AggregationRequest) -> bool {
        false
    }

    fn row_count(&self) -> Option<usize> {
        Some(self.input.row_count)
    }

    fn filtered_count(&self, request: &AggregationRequest) -> Result<Option<usize>> {
        self.validate(request)?;
        Ok(self.input.filtered_count)
    }

    fn has_validity_bitmap(&self) -> bool {
        self.input.has_validity_bitmap
    }

    fn can_prune(&self, request: &AggregationRequest) -> bool {
        request == &self.input.request && self.input.can_prune
    }
}
