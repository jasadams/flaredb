//! FLA-18: decoded Arrow buffers and `DataFusion` operators share one memory budget.

use std::num::NonZeroUsize;
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use rust_olap::cache_memory_pool::SharedCacheMemoryPool;
use rust_olap::column_cache::DecodedColumnCache;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]))
}

fn batch() -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![Arc::new(Int64Array::from_iter_values(0..128))],
    )
    .unwrap()
}

fn cache(limit: usize) -> (Arc<SharedCacheMemoryPool>, Arc<DecodedColumnCache>) {
    let pool = Arc::new(SharedCacheMemoryPool::new(limit));
    let cache = DecodedColumnCache::with_memory_pool(
        limit.saturating_mul(2),
        Arc::clone(&pool),
        NonZeroUsize::new(2).unwrap(),
    );
    (pool, cache)
}

fn query(pool: &Arc<SharedCacheMemoryPool>) -> MemoryReservation {
    let pool: Arc<dyn MemoryPool> = Arc::clone(pool) as Arc<dyn MemoryPool>;
    MemoryConsumer::new("test query operator").register(&pool)
}

fn allocation_bytes() -> usize {
    let (pool, cache) = cache(1 << 20);
    let charged = cache.claim_batch(batch()).unwrap();
    let bytes = pool.reserved();
    assert!(bytes > 0, "decoded buffers must consume the shared budget");
    drop(charged);
    assert_eq!(pool.reserved(), 0, "last buffer owner releases its charge");
    bytes
}

async fn fill(cache: &DecodedColumnCache, key: &str) -> Vec<RecordBatch> {
    cache
        .get_or_load(key, schema(), &[0], |_| async { Ok(vec![batch()]) })
        .await
        .unwrap()
}

#[tokio::test]
async fn operator_growth_reclaims_idle_decoded_columns() {
    let limit = allocation_bytes() * 2;
    let (pool, cache) = cache(limit);
    drop(fill(&cache, "idle").await);
    assert!(cache.contains_columns("idle", &[0]));
    assert!(pool.reserved() > 0);

    let reservation = query(&pool);
    reservation.try_grow(limit).unwrap();
    assert_eq!(reservation.size(), limit);
    assert_eq!(pool.reserved(), limit);
    assert!(!cache.contains_columns("idle", &[0]));
    drop(reservation);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn sliced_buffers_remain_charged_after_cache_retirement() {
    let limit = allocation_bytes() * 2;
    let (pool, cache) = cache(limit);
    let batches = fill(&cache, "pinned").await;
    let slice = batches[0].column(0).slice(1, 1);
    let second_owner = Arc::clone(&slice);
    let charged = pool.reserved();
    drop(batches);
    cache.invalidate_location("pinned");
    assert_eq!(cache.stats().entries, 0);
    assert_eq!(pool.reserved(), charged);

    let reservation = query(&pool);
    assert!(reservation.try_grow(limit).is_err());
    assert_eq!(reservation.size(), 0, "failed growth must be atomic");
    drop(slice);
    assert_eq!(
        pool.reserved(),
        charged,
        "another slice still pins the buffer"
    );
    drop(second_owner);
    assert_eq!(pool.reserved(), 0);
    reservation.try_grow(limit).unwrap();
    assert_eq!(pool.reserved(), limit);
    drop(reservation);
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn repeated_and_sliced_claims_charge_one_backing_allocation() {
    let (pool, cache) = cache(1 << 20);
    let original = batch();
    let backing_bytes = original.column(0).to_data().buffers()[0].capacity();
    let first = cache.claim_batch(original.clone()).unwrap();
    let first_charge = pool.snapshot();
    assert_eq!(first_charge.cache_bytes, backing_bytes);
    assert_eq!(
        first_charge.total_bytes,
        backing_bytes + first_charge.metadata_bytes
    );
    let slice = original.slice(2, 1);
    assert_eq!(pool.unclaimed_batch_bytes(&slice), 0);
    let second = cache.claim_batch(slice).unwrap();
    drop(original);
    let both_charge = pool.snapshot();
    assert_eq!(
        both_charge.cache_bytes, backing_bytes,
        "one canonical backing reservation"
    );
    assert_eq!(
        both_charge.total_bytes,
        backing_bytes + both_charge.metadata_bytes
    );
    assert!(
        both_charge.metadata_bytes > first_charge.metadata_bytes,
        "independent wrapper/layout and alias storage are admitted separately"
    );
    assert_eq!(
        both_charge.total_bytes - first_charge.total_bytes,
        both_charge.metadata_bytes - first_charge.metadata_bytes,
        "the second claim adds ownership metadata, not decoded backing bytes"
    );
    drop(first);
    let slice_charge = pool.snapshot();
    assert_eq!(
        slice_charge.cache_bytes, backing_bytes,
        "slice pins the original allocation"
    );
    assert_eq!(
        slice_charge.total_bytes,
        backing_bytes + slice_charge.metadata_bytes
    );
    assert!(
        slice_charge.metadata_bytes < both_charge.metadata_bytes,
        "dropping an independent wrapper releases its header liability"
    );
    drop(second);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn operator_reservations_and_fills_compete_for_the_same_limit() {
    let limit = allocation_bytes();
    let (pool, cache) = cache(limit);
    let reservation = query(&pool);
    reservation.try_grow(limit).unwrap();
    let failed = cache
        .get_or_load("blocked", schema(), &[0], |_| async { Ok(vec![batch()]) })
        .await;
    assert!(failed.is_err());
    assert_eq!(pool.reserved(), limit);
    assert_eq!(cache.stats().entries, 0);

    drop(reservation);
    drop(fill(&cache, "blocked").await);
    assert!(cache.contains_columns("blocked", &[0]));
    assert_eq!(pool.reserved(), limit);
    cache.invalidate_location("blocked");
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simultaneous_operator_growth_and_fill_cannot_overcommit() {
    let limit = allocation_bytes();
    let (pool, cache) = cache(limit);
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let reservation = query(&pool);
    let operator = {
        let barrier = Arc::clone(&barrier);
        tokio::spawn(async move {
            barrier.wait().await;
            let result = reservation.try_grow(limit);
            (reservation, result)
        })
    };
    let loader = {
        let cache = Arc::clone(&cache);
        tokio::spawn(async move {
            barrier.wait().await;
            cache
                .get_or_load("racing", schema(), &[0], |_| async { Ok(vec![batch()]) })
                .await
        })
    };
    let (operator, decoded) = tokio::join!(operator, loader);
    let operator = operator.unwrap();
    let decoded = decoded.unwrap();
    assert_ne!(
        operator.1.is_ok(),
        decoded.is_ok(),
        "exactly one may own the budget"
    );
    assert_eq!(pool.reserved(), limit);
    cache.invalidate_location("racing");
    drop(decoded);
    drop(operator);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_distinct_file_fills_obey_the_shared_limit() {
    let limit = allocation_bytes();
    let (pool, cache) = cache(limit);
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let first = {
        let barrier = Arc::clone(&barrier);
        let cache = Arc::clone(&cache);
        tokio::spawn(async move {
            barrier.wait().await;
            cache
                .get_or_load("first", schema(), &[0], |_| async { Ok(vec![batch()]) })
                .await
        })
    };
    let second = {
        let cache = Arc::clone(&cache);
        tokio::spawn(async move {
            barrier.wait().await;
            cache
                .get_or_load("second", schema(), &[0], |_| async { Ok(vec![batch()]) })
                .await
        })
    };
    let (first, second) = tokio::join!(first, second);
    let first = first.unwrap();
    let second = second.unwrap();
    assert_ne!(
        first.is_ok(),
        second.is_ok(),
        "one pinned fill exhausts the pool"
    );
    assert_eq!(pool.reserved(), limit);
    cache.invalidate_location("first");
    cache.invalidate_location("second");
    drop(first);
    drop(second);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn cancelled_loader_releases_claimed_buffers_and_allows_retry() {
    let limit = allocation_bytes();
    let (pool, cache) = cache(limit);
    let started = Arc::new(tokio::sync::Notify::new());
    let task = {
        let cache = Arc::clone(&cache);
        let started = Arc::clone(&started);
        tokio::spawn(async move {
            cache
                .get_or_load("cancelled", schema(), &[0], |_| async {
                    let charged = cache.claim_batch(batch())?;
                    started.notify_one();
                    futures::future::pending::<()>().await;
                    Ok(vec![charged])
                })
                .await
        })
    };
    started.notified().await;
    assert_eq!(pool.reserved(), limit);
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(pool.reserved(), 0);
    assert_eq!(cache.stats().entries, 0);
    drop(fill(&cache, "cancelled").await);
    cache.invalidate_location("cancelled");
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn failed_loader_releases_claimed_buffers_and_allows_retry() {
    let limit = allocation_bytes();
    let (pool, cache) = cache(limit);
    let result = cache
        .get_or_load("error", schema(), &[0], |_| async {
            let _charged = cache.claim_batch(batch())?;
            Err(datafusion::common::DataFusionError::Execution(
                "injected storage read failure".into(),
            ))
        })
        .await;
    assert!(result.is_err());
    assert_eq!(pool.reserved(), 0);
    assert_eq!(cache.stats().entries, 0);
    drop(fill(&cache, "error").await);
    cache.invalidate_location("error");
    assert_eq!(pool.reserved(), 0);
}
