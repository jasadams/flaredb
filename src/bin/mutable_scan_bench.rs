#![allow(clippy::cast_possible_wrap, clippy::cast_precision_loss)]
// Benchmark: MutableSegment query_async with projected vs full snapshot.
//
// Builds a 17-column schema with 14K rows, then runs COUNT(*) GROUP BY
// through the Segment::query() path and reports latency.

use std::sync::Arc;
use std::time::Instant;

use datafusion::arrow::array::{Float64Array, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};

use rust_olap::ingestion::mutable_segment::MutableSegment;
use rust_olap::segment_query::{AggFunction, AggregateExpr, AggregationRequest, Segment};

fn arcstream_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("event_time", DataType::Int64, false),
        Field::new("session_id", DataType::Utf8, true),
        Field::new("user_id", DataType::Utf8, true),
        Field::new("canonical_id", DataType::Utf8, true),
        Field::new("event_type", DataType::Utf8, true),
        Field::new("page_url", DataType::Utf8, true),
        Field::new("referrer", DataType::Utf8, true),
        Field::new("device_type", DataType::Utf8, true),
        Field::new("browser", DataType::Utf8, true),
        Field::new("os", DataType::Utf8, true),
        Field::new("country", DataType::Utf8, true),
        Field::new("region", DataType::Utf8, true),
        Field::new("city", DataType::Utf8, true),
        Field::new("utm_source", DataType::Utf8, true),
        Field::new("utm_medium", DataType::Utf8, true),
        Field::new("duration_ms", DataType::Int64, true),
        Field::new("revenue", DataType::Float64, true),
    ]))
}

fn make_batch(schema: &SchemaRef, n: usize, offset: i64) -> RecordBatch {
    let timestamps: Vec<i64> = (0..n).map(|i| offset + i as i64 * 1000).collect();
    let strings: Vec<Option<&str>> = (0..n)
        .map(|i| {
            Some(if i % 3 == 0 {
                "alpha"
            } else if i % 3 == 1 {
                "beta"
            } else {
                "gamma"
            })
        })
        .collect();
    let ints: Vec<Option<i64>> = (0..n).map(|i| Some(i as i64 * 100)).collect();
    let floats: Vec<Option<f64>> = (0..n).map(|i| Some(i as f64 * 1.5)).collect();

    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(timestamps)),
            Arc::new(StringArray::from(strings.clone())),
            Arc::new(StringArray::from(strings.clone())),
            Arc::new(StringArray::from(strings.clone())),
            Arc::new(StringArray::from(strings.clone())),
            Arc::new(StringArray::from(strings.clone())),
            Arc::new(StringArray::from(strings.clone())),
            Arc::new(StringArray::from(strings.clone())),
            Arc::new(StringArray::from(strings.clone())),
            Arc::new(StringArray::from(strings.clone())),
            Arc::new(StringArray::from(strings.clone())),
            Arc::new(StringArray::from(strings.clone())),
            Arc::new(StringArray::from(strings.clone())),
            Arc::new(StringArray::from(strings.clone())),
            Arc::new(StringArray::from(strings)),
            Arc::new(Int64Array::from(ints)),
            Arc::new(Float64Array::from(floats)),
        ],
    )
    .unwrap()
}

#[tokio::main]
async fn main() {
    let schema = arcstream_schema();
    let seg = MutableSegment::new(Arc::clone(&schema), 0, 0);

    let batch = make_batch(&schema, 14_000, 1_700_000_000_000);
    seg.append(batch, 1).expect("append should succeed");

    println!(
        "MutableSegment: {} rows, {} columns",
        seg.num_rows(),
        schema.fields().len()
    );

    let request = AggregationRequest {
        group_by: vec!["country".to_string()],
        aggregates: vec![AggregateExpr {
            function: AggFunction::Count,
            column: "*".to_string(),
        }],
        predicates: vec![],
        range_predicates: vec![],
        exclusion_predicates: vec![],
    };

    // Warmup
    for _ in 0..3 {
        let _ = seg.query(&request).unwrap();
    }

    // Timed runs
    let iterations = 20;
    let mut times = Vec::with_capacity(iterations);
    for _ in 0..iterations {
        let t = Instant::now();
        let _ = seg.query(&request).unwrap();
        times.push(t.elapsed());
    }

    let avg_us = times
        .iter()
        .map(std::time::Duration::as_micros)
        .sum::<u128>()
        / iterations as u128;
    let min_us = times
        .iter()
        .map(std::time::Duration::as_micros)
        .min()
        .unwrap();
    let max_us = times
        .iter()
        .map(std::time::Duration::as_micros)
        .max()
        .unwrap();

    println!("Query: COUNT(*) GROUP BY country (projected snapshot)");
    println!("  avg: {avg_us}us  min: {min_us}us  max: {max_us}us");
    println!("  target: <2000us");

    if avg_us < 2000 {
        println!("  PASS: avg {avg_us}us < 2000us target");
    } else {
        println!("  WARN: avg {avg_us}us >= 2000us target");
    }
}
