// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! `DataFusion` UDAF for `DISTINCTCOUNTHLL` — approximate distinct count using
//! `HyperLogLog`.
//!
//! Registers as `distinctcounthll(column)` and returns an `Int64` cardinality
//! estimate. Internally, the accumulator state is a serialized HLL sketch
//! (`Binary`), enabling correct merge across partitions and segments.

use std::any::Any;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, BinaryArray};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::Result;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{AggregateUDFImpl, Signature, Volatility};
use datafusion::scalar::ScalarValue;

use crate::hll::{self, HyperLogLog};

/// Create a shared `AggregateUDF` instance for `DISTINCTCOUNTHLL`.
///
/// Used when building `Expr::AggregateFunction` in query plans.
pub fn distinctcounthll_udaf() -> Arc<datafusion::logical_expr::AggregateUDF> {
    Arc::new(datafusion::logical_expr::AggregateUDF::from(
        DistinctCountHllUdaf::new(),
    ))
}

/// Create an owned `AggregateUDF` for registration with `SessionContext`.
pub fn distinctcounthll_udaf_owned() -> datafusion::logical_expr::AggregateUDF {
    datafusion::logical_expr::AggregateUDF::from(DistinctCountHllUdaf::new())
}

/// The UDAF implementation struct.
#[derive(Debug, PartialEq, Eq, Hash)]
struct DistinctCountHllUdaf {
    signature: Signature,
}

impl DistinctCountHllUdaf {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for DistinctCountHllUdaf {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &'static str {
        "distinctcounthll"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    fn state_fields(&self, _args: StateFieldsArgs) -> Result<Vec<Arc<Field>>> {
        Ok(vec![Arc::new(Field::new(
            "hll_sketch",
            DataType::Binary,
            true,
        ))])
    }

    fn accumulator(
        &self,
        _acc_args: AccumulatorArgs,
    ) -> Result<Box<dyn datafusion::physical_plan::Accumulator>> {
        Ok(Box::new(DistinctCountHllAccumulator {
            sketch: HyperLogLog::new(hll::DEFAULT_LOG2M),
        }))
    }
}

/// The accumulator that maintains a running HLL sketch.
#[derive(Debug)]
struct DistinctCountHllAccumulator {
    sketch: HyperLogLog,
}

impl datafusion::physical_plan::Accumulator for DistinctCountHllAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let array = &values[0];
        for row in 0..array.len() {
            if array.is_null(row) {
                continue;
            }
            let str_val = hll::value_at_as_string(array.as_ref(), row);
            self.sketch.insert_value(&str_val);
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let binary_array = states[0]
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| {
                datafusion::common::DataFusionError::Internal(
                    "expected BinaryArray for HLL state".to_owned(),
                )
            })?;

        for row in 0..binary_array.len() {
            if binary_array.is_null(row) {
                continue;
            }
            let bytes = binary_array.value(row);
            let other = HyperLogLog::deserialize(bytes).map_err(|e| {
                datafusion::common::DataFusionError::Internal(format!(
                    "failed to deserialize HLL sketch: {e}"
                ))
            })?;
            self.sketch.merge(&other).map_err(|e| {
                datafusion::common::DataFusionError::Internal(format!(
                    "failed to merge HLL sketch: {e}"
                ))
            })?;
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let bytes = self.sketch.serialize();
        Ok(vec![ScalarValue::Binary(Some(bytes))])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        #[allow(clippy::cast_possible_wrap)]
        let count = self.sketch.count() as i64;
        Ok(ScalarValue::Int64(Some(count)))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.sketch.serialized_size()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::prelude::*;

    use super::*;

    #[tokio::test]
    async fn distinctcounthll_basic_query() {
        let ctx = SessionContext::new();
        ctx.register_udaf(distinctcounthll_udaf_owned());

        let schema = Arc::new(Schema::new(vec![
            Field::new("city", DataType::Utf8, false),
            Field::new("country", DataType::Utf8, false),
        ]));

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![
                    "NYC", "LA", "NYC", "Berlin", "LA", "Tokyo",
                ])),
                Arc::new(StringArray::from(vec!["US", "US", "US", "DE", "US", "JP"])),
            ],
        )
        .expect("batch should be valid");

        ctx.register_batch("test_table", batch)
            .expect("register batch");

        // Total distinct cities: NYC, LA, Berlin, Tokyo = 4
        let df = ctx
            .sql("SELECT DISTINCTCOUNTHLL(city) AS hll_count FROM test_table")
            .await
            .expect("SQL should parse");
        let results = df.collect().await.expect("collect");
        let col = results[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64");
        let estimate = col.value(0);
        // HLL is approximate — allow reasonable tolerance.
        assert!(
            (2..=6).contains(&estimate),
            "expected ~4 distinct cities, got {estimate}"
        );
    }

    #[tokio::test]
    async fn distinctcounthll_group_by() {
        let ctx = SessionContext::new();
        ctx.register_udaf(distinctcounthll_udaf_owned());

        let schema = Arc::new(Schema::new(vec![
            Field::new("city", DataType::Utf8, false),
            Field::new("country", DataType::Utf8, false),
        ]));

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![
                    "NYC", "LA", "NYC", "Berlin", "Munich", "Tokyo",
                ])),
                Arc::new(StringArray::from(vec!["US", "US", "US", "DE", "DE", "JP"])),
            ],
        )
        .expect("batch should be valid");

        ctx.register_batch("test_table", batch)
            .expect("register batch");

        let df = ctx
            .sql("SELECT country, DISTINCTCOUNTHLL(city) AS hll_count FROM test_table GROUP BY country ORDER BY country")
            .await
            .expect("SQL should parse");
        let results = df.collect().await.expect("collect");

        let country_col = results[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray");
        let count_col = results[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64Array");

        // DE: Berlin, Munich = 2 distinct
        // JP: Tokyo = 1 distinct
        // US: NYC, LA = 2 distinct
        for i in 0..results[0].num_rows() {
            let country = country_col.value(i);
            let estimate = count_col.value(i);
            match country {
                "DE" => assert!(
                    (1..=3).contains(&estimate),
                    "DE should have ~2 distinct cities, got {estimate}"
                ),
                "JP" => assert!(
                    (1..=2).contains(&estimate),
                    "JP should have ~1 distinct city, got {estimate}"
                ),
                "US" => assert!(
                    (1..=3).contains(&estimate),
                    "US should have ~2 distinct cities, got {estimate}"
                ),
                other => panic!("unexpected country: {other}"),
            }
        }
    }
}
