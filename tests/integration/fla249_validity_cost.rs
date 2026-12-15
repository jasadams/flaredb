// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! FLA-249: the per-batch publish and per-capture cost of upsert validity as
//! the sealed-segment count grows.
//!
//! # What is measured
//!
//! An upsert table's sealed-row validity is one `TableValidity` generation: a
//! map from segment id to an immutable validity bitmap. Two operations must stay
//! flat as the table grows from tens to thousands of sealed segments:
//!
//! - **capture** — a reader takes the current generation
//!   (`bitmap_registry::current_table_validity` then `Arc::new`, which is what
//!   `TableSnapshot::capture_catalog` and `MutableTableProvider::capture_validity`
//!   do), looks one segment up, and drops it.
//! - **publish** — a writer invalidates a batch touching sealed segments
//!   (`bitmap_registry::invalidate_rows`) and captures the next generation for
//!   the snapshot it publishes (`publish_mutable_locked_with`). A reader holds
//!   the previous generation across the call, so the touched bitmap is
//!   copy-on-write exactly as it is in production.
//!
//! The fixture registers 10, 100, 1,000 and 5,000 segments, each with a
//! 1,000-row all-valid bitmap, and reports the median of 100 warmed iterations.
//! This is an in-process reproduction of the registry cost; it does not build
//! Parquet files, because the ticket's question is the publish/capture cost of
//! the validity structure itself.
//!
//! Run with:
//!
//! ```text
//! scripts/dev-build cargo test --locked --release \
//!     --test integration fla249_validity_cost:: -- --ignored --nocapture
//! ```

use std::collections::HashMap;
use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

use roaring::RoaringBitmap;
use rust_olap::bitmap_registry::{
    current_table_validity, invalidate_rows, new_bitmap_registry, register_bitmap, table_validity,
};

const ROWS_PER_SEGMENT: u32 = 1_000;
const WARMUP_ITERATIONS: usize = 5;
const MEASURED_ITERATIONS: usize = 100;

fn segment_ids(count: usize) -> Vec<String> {
    (0..count).map(|index| format!("seg_{index:05}")).collect()
}

fn registry_with_segments(
    count: usize,
) -> (rust_olap::bitmap_registry::BitmapRegistry, Vec<String>) {
    let registry = new_bitmap_registry();
    let ids = segment_ids(count);
    for id in &ids {
        register_bitmap(
            &registry,
            "events",
            id,
            (0..ROWS_PER_SEGMENT).collect::<RoaringBitmap>(),
        )
        .expect("register segment validity");
    }
    (registry, ids)
}

/// Median wall time of `iterations` warmed calls to `operation`.
fn median_duration(mut operation: impl FnMut(), iterations: usize) -> Duration {
    for _ in 0..WARMUP_ITERATIONS {
        operation();
    }
    let mut samples = Vec::with_capacity(iterations);
    for _ in 0..iterations {
        let start = Instant::now();
        operation();
        samples.push(start.elapsed());
    }
    samples.sort_unstable();
    samples[samples.len() / 2]
}

/// A reader's capture: take the current generation, wrap it as the snapshot
/// does, and resolve one segment.
fn measure_capture(count: usize) -> Duration {
    let (registry, ids) = registry_with_segments(count);
    let probe = &ids[count / 2];
    median_duration(
        || {
            let captured = Arc::new(
                current_table_validity(Some(&registry), "events")
                    .expect("capture generation")
                    .expect("upsert table has validity"),
            );
            black_box(captured.segment(black_box(probe)));
        },
        MEASURED_ITERATIONS,
    )
}

/// One batch's publish: invalidate one sealed row, then capture the generation
/// the provider publishes. The held previous generation forces the touched
/// bitmap's copy-on-write.
fn measure_publish(count: usize) -> Duration {
    let (registry, ids) = registry_with_segments(count);
    let touched = &ids[count / 2];
    let mut held = Arc::new(
        table_validity(&registry, "events")
            .expect("capture initial generation")
            .expect("upsert table has validity"),
    );
    let mut invalidations = HashMap::new();
    let next = median_duration(
        || {
            invalidations.clear();
            invalidations.insert(
                touched.clone(),
                RoaringBitmap::from_iter([black_box(0_u32)]),
            );
            invalidate_rows(&registry, "events", &invalidations).expect("publish invalidation");
            let captured = Arc::new(
                current_table_validity(Some(&registry), "events")
                    .expect("capture published generation")
                    .expect("upsert table has validity"),
            );
            // Replacing the held generation drops the previous one only after
            // the invalidation and capture above, so the reader's old bitmap
            // stays alive across the publish.
            held = captured;
            black_box(&held);
        },
        MEASURED_ITERATIONS,
    );
    drop(held);
    next
}

#[test]
#[ignore = "timing measurement: run explicitly with --ignored --nocapture"]
fn validity_publish_and_capture_cost_by_sealed_segment_count() {
    println!("FLA-249 validity cost (median of {MEASURED_ITERATIONS} warmed iterations)");
    println!("segments\tcapture\tpublish");
    for count in [10, 100, 1_000, 5_000] {
        let capture = measure_capture(count);
        let publish = measure_publish(count);
        println!("{count}\t{capture:?}\t{publish:?}");
    }
}
