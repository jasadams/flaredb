// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Phase 5c.2: shared, immutable, **versioned** validity bitmaps.
//!
//! The upsert validity bitmap (`valid_docs.bitmap`) is the one piece of owned
//! segment state that is **not rebuildable from the segment's Parquet** — it
//! encodes upsert invalidation history (which rows were superseded by a later
//! version of the same primary key). Star-tree / inverted / range sidecars can
//! always be rebuilt from the Parquet via the background indexer; the validity
//! bitmap cannot. For a stateless / multi-writer deployment where local disk is
//! a pure cache, this state must therefore live in the **shared index store**.
//!
//! This module stores it as **immutable, versioned blobs** (the Iceberg
//! deletion-vector model): an invalidation does not mutate a blob in place — it
//! writes a *new* version (the prior bitmap AND-NOT the newly-dead rows) at a
//! new key and advances a small `current` pointer. Immutability gives readers a
//! stable, cache-key-stable artifact (a new version is a new key ⇒ a clean cache
//! miss ⇒ a fresh load, never a "bytes changed under me" surprise) and lets a
//! superseded version be GC'd later without racing a reader.
//!
//! ## Concurrency (Decision C2a — PK-co-partitioning)
//!
//! Correctness here relies on **each segment's validity being mutated by exactly
//! one writer**. That holds when the Kafka topic is partitioned by the upsert
//! primary key: every version of a given key lands in one partition, owned by
//! one writer (Kafka guarantees exclusive partition ownership within a consumer
//! group), so all invalidations of a segment are performed by that one writer.
//! Under that invariant the `current` pointer has a single writer and the
//! read-modify-write in [`publish_next`] is race-free. Supporting arbitrary
//! partitioning (concurrent cross-writer invalidation of the same segment) would
//! require merging deletion vectors under OCC and is explicitly out of scope.

use anyhow::{Context, Result};
use roaring::RoaringBitmap;

use crate::object_storage::{
    ObjectStorageConfig, get_object_bytes, object_exists, put_object_bytes,
};

/// The object key for a specific validity version of a segment.
#[must_use]
pub fn version_key(prefix: &str, table: &str, segment_id: &str, version: u64) -> String {
    let prefix = prefix.trim_matches('/');
    let leaf = format!("owned/validity/{table}/{segment_id}/v{version}.bitmap");
    if prefix.is_empty() {
        leaf
    } else {
        format!("{prefix}/{leaf}")
    }
}

/// The object key for a segment's `current` version pointer (ASCII `u64`).
#[must_use]
pub fn pointer_key(prefix: &str, table: &str, segment_id: &str) -> String {
    let prefix = prefix.trim_matches('/');
    let leaf = format!("owned/validity/{table}/{segment_id}/current");
    if prefix.is_empty() {
        leaf
    } else {
        format!("{prefix}/{leaf}")
    }
}

/// Resolve the current validity version for a segment.
///
/// Returns `Ok(None)` only when the pointer is **genuinely absent** (the segment
/// has never had a shared validity blob published — its rows are all valid).
/// A transient store error is surfaced as `Err`, NOT swallowed as "absent":
/// mistaking a reachability failure for "no invalidations" would resurrect
/// deleted rows. (Hence the [`object_exists`] probe rather than treating a failed
/// GET as missing.)
///
/// # Errors
/// Store reachability failure, or a malformed (non-`u64`) pointer body.
pub async fn current_version(
    config: &ObjectStorageConfig,
    prefix: &str,
    table: &str,
    segment_id: &str,
) -> Result<Option<u64>> {
    let key = pointer_key(prefix, table, segment_id);
    if !object_exists(config, &key).await? {
        return Ok(None);
    }
    let bytes = get_object_bytes(config, &key)
        .await
        .with_context(|| format!("failed to read validity pointer '{key}'"))?;
    let text = std::str::from_utf8(&bytes)
        .with_context(|| format!("validity pointer '{key}' is not valid UTF-8"))?;
    let version = text
        .trim()
        .parse::<u64>()
        .with_context(|| format!("validity pointer '{key}' is not a u64: '{text}'"))?;
    Ok(Some(version))
}

/// Fetch a specific immutable validity version's bitmap.
///
/// # Errors
/// Download or deserialization failure (incl. a missing version blob).
pub async fn fetch_version(
    config: &ObjectStorageConfig,
    prefix: &str,
    table: &str,
    segment_id: &str,
    version: u64,
) -> Result<RoaringBitmap> {
    let key = version_key(prefix, table, segment_id, version);
    let bytes = get_object_bytes(config, &key)
        .await
        .with_context(|| format!("failed to download validity blob '{key}'"))?;
    RoaringBitmap::deserialize_from(&bytes[..])
        .with_context(|| format!("failed to deserialize validity blob '{key}'"))
}

/// Fetch the current validity bitmap for a segment, or `None` when no version has
/// ever been published (all rows valid).
///
/// # Errors
/// Store reachability, pointer-parse, download, or deserialization failure.
pub async fn fetch_current(
    config: &ObjectStorageConfig,
    prefix: &str,
    table: &str,
    segment_id: &str,
) -> Result<Option<RoaringBitmap>> {
    let Some(version) = current_version(config, prefix, table, segment_id).await? else {
        return Ok(None);
    };
    fetch_version(config, prefix, table, segment_id, version)
        .await
        .map(Some)
}

/// Publish the next immutable validity version for a segment and return the new
/// version number.
///
/// Reads the `current` pointer, writes the bitmap as a **new** version blob
/// `current + 1` (or `0` when none exists yet), then advances the pointer.
/// **Blob first, pointer second**: a crash between the two leaves the pointer at
/// the prior (still-readable) version — the lost invalidations are simply
/// re-applied when the writer re-consumes from the Kafka watermark, never a
/// dangling pointer to a missing blob.
///
/// Race-free only under the single-writer-per-segment invariant (Decision C2a;
/// see the module docs).
///
/// # Errors
/// Pointer read, blob upload, or pointer-advance failure.
pub async fn publish_next(
    config: &ObjectStorageConfig,
    prefix: &str,
    table: &str,
    segment_id: &str,
    bitmap: &RoaringBitmap,
) -> Result<u64> {
    let next = current_version(config, prefix, table, segment_id)
        .await?
        .map_or(0, |current| current + 1);

    let mut buf = Vec::with_capacity(bitmap.serialized_size());
    bitmap
        .serialize_into(&mut buf)
        .context("failed to serialize validity bitmap")?;
    let blob_key = version_key(prefix, table, segment_id, next);
    put_object_bytes(config, &blob_key, buf)
        .await
        .with_context(|| format!("failed to upload validity blob '{blob_key}'"))?;

    let ptr_key = pointer_key(prefix, table, segment_id);
    put_object_bytes(config, &ptr_key, next.to_string().into_bytes())
        .await
        .with_context(|| format!("failed to advance validity pointer '{ptr_key}'"))?;

    Ok(next)
}

/// Publish a new immutable validity version for each just-flushed segment.
///
/// Called from the ingestion flush path after the local `valid_docs.bitmap` is
/// written, so the non-rebuildable validity is also durable in the shared store.
/// Best-effort is NOT acceptable here (a silently-dropped invalidation resurrects
/// deleted rows): any failure propagates, failing the flush so it is retried —
/// the same fail-loud policy the segment Parquet upload already uses.
///
/// # Errors
/// The first segment whose version fails to publish (the error names it).
pub async fn publish_flushed(
    config: &ObjectStorageConfig,
    prefix: &str,
    table: &str,
    flushed: &[(String, RoaringBitmap)],
) -> Result<()> {
    for (segment_id, bitmap) in flushed {
        publish_next(config, prefix, table, segment_id, bitmap)
            .await
            .with_context(|| {
                format!("failed to publish shared validity for segment '{segment_id}'")
            })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An in-memory object store config (`memory://`) — container-free.
    ///
    /// `build_object_store` caches one global `InMemory` per store-cache key
    /// (which includes the bucket), so each test passes a **unique bucket** to
    /// get an isolated store and avoid cross-test key collisions.
    fn memory_store(bucket: &str) -> ObjectStorageConfig {
        ObjectStorageConfig {
            endpoint: "memory://".to_owned(),
            bucket: bucket.to_owned(),
            access_key_id: "x".to_owned(),
            secret_access_key: "x".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: true,
        }
    }

    fn all_valid(n: u32) -> RoaringBitmap {
        let mut bm = RoaringBitmap::new();
        bm.insert_range(0..n);
        bm
    }

    const PREFIX: &str = "flaredb-index";
    const TABLE: &str = "events";
    const SEG: &str = "events__p0__o100";

    #[tokio::test]
    async fn absent_pointer_is_none_not_error() {
        let cfg = memory_store("t-absent");
        assert_eq!(
            current_version(&cfg, PREFIX, TABLE, SEG).await.unwrap(),
            None,
            "a segment with no published validity must resolve to None (all rows valid)"
        );
        assert!(
            fetch_current(&cfg, PREFIX, TABLE, SEG)
                .await
                .unwrap()
                .is_none(),
            "fetch_current must be None when nothing was ever published"
        );
    }

    #[tokio::test]
    async fn publish_then_fetch_round_trip() {
        let cfg = memory_store("t-roundtrip");
        let v0 = publish_next(&cfg, PREFIX, TABLE, SEG, &all_valid(100))
            .await
            .unwrap();
        assert_eq!(v0, 0, "first published version is 0");
        assert_eq!(
            current_version(&cfg, PREFIX, TABLE, SEG).await.unwrap(),
            Some(0)
        );
        let got = fetch_current(&cfg, PREFIX, TABLE, SEG)
            .await
            .unwrap()
            .expect("a version exists");
        assert_eq!(got.len(), 100, "round-tripped bitmap must match");
    }

    /// The headline contract: an invalidation produces a NEW immutable version
    /// = prior AND-NOT the dead rows; the prior version is untouched; the pointer
    /// advances; a fresh reader (no local state) reconstructs exactly the current
    /// validity.
    #[tokio::test]
    async fn invalidation_creates_new_immutable_version() {
        let cfg = memory_store("t-invalidation");
        // v0: all 100 rows valid.
        publish_next(&cfg, PREFIX, TABLE, SEG, &all_valid(100))
            .await
            .unwrap();

        // Invalidate rows 5 and 42 → v1 = v0 AND-NOT {5,42}.
        let mut v1_bitmap = all_valid(100);
        v1_bitmap.remove(5);
        v1_bitmap.remove(42);
        let v1 = publish_next(&cfg, PREFIX, TABLE, SEG, &v1_bitmap)
            .await
            .unwrap();
        assert_eq!(v1, 1, "second published version is 1");
        assert_eq!(
            current_version(&cfg, PREFIX, TABLE, SEG).await.unwrap(),
            Some(1),
            "pointer must advance to the new version"
        );

        // v0 is immutable: it still has all 100 rows.
        let v0_readback = fetch_version(&cfg, PREFIX, TABLE, SEG, 0).await.unwrap();
        assert_eq!(v0_readback.len(), 100, "v0 must be untouched (immutable)");
        assert!(v0_readback.contains(5) && v0_readback.contains(42));

        // A fresh reader resolves current (v1) and sees the dead rows dropped.
        let current = fetch_current(&cfg, PREFIX, TABLE, SEG)
            .await
            .unwrap()
            .expect("current exists");
        assert_eq!(current.len(), 98, "two rows invalidated");
        assert!(!current.contains(5), "row 5 must be invalidated in v1");
        assert!(!current.contains(42), "row 42 must be invalidated in v1");
        assert!(current.contains(6), "untouched rows stay valid");
    }

    /// Versions are independent per segment (the key scheme isolates them).
    #[tokio::test]
    async fn versions_are_isolated_per_segment() {
        let cfg = memory_store("t-isolation");
        publish_next(&cfg, PREFIX, TABLE, "events__p0__o0", &all_valid(10))
            .await
            .unwrap();
        publish_next(&cfg, PREFIX, TABLE, "events__p1__o0", &all_valid(20))
            .await
            .unwrap();
        // Advancing one segment does not affect the other's pointer.
        publish_next(&cfg, PREFIX, TABLE, "events__p0__o0", &all_valid(9))
            .await
            .unwrap();
        assert_eq!(
            current_version(&cfg, PREFIX, TABLE, "events__p0__o0")
                .await
                .unwrap(),
            Some(1)
        );
        assert_eq!(
            current_version(&cfg, PREFIX, TABLE, "events__p1__o0")
                .await
                .unwrap(),
            Some(0),
            "the other segment's pointer is independent"
        );
    }

    /// `publish_flushed` publishes one version per flushed segment; a fresh
    /// reader reconstructs each segment's current validity. Models the flush →
    /// shared-store → failover-recovery round trip at the seam level.
    #[tokio::test]
    async fn publish_flushed_round_trips_each_segment() {
        let cfg = memory_store("t-flushed");
        let mut s1 = all_valid(50);
        s1.remove(7); // an invalidation in segment 1
        let flushed = vec![
            ("events__p0__o0".to_owned(), all_valid(30)),
            ("events__p0__o30".to_owned(), s1),
        ];
        publish_flushed(&cfg, PREFIX, TABLE, &flushed)
            .await
            .unwrap();

        let seg0 = fetch_current(&cfg, PREFIX, TABLE, "events__p0__o0")
            .await
            .unwrap()
            .expect("seg0 published");
        assert_eq!(seg0.len(), 30);
        let seg1 = fetch_current(&cfg, PREFIX, TABLE, "events__p0__o30")
            .await
            .unwrap()
            .expect("seg1 published");
        assert_eq!(
            seg1.len(),
            49,
            "seg1's invalidation is durable in the shared store"
        );
        assert!(!seg1.contains(7));
    }

    #[test]
    fn key_scheme_is_stable_and_prefixed() {
        assert_eq!(
            version_key("flaredb-index", "events", "events__p0__o100", 3),
            "flaredb-index/owned/validity/events/events__p0__o100/v3.bitmap"
        );
        assert_eq!(
            pointer_key("flaredb-index", "events", "events__p0__o100"),
            "flaredb-index/owned/validity/events/events__p0__o100/current"
        );
        // Empty prefix is tolerated (no leading slash).
        assert_eq!(
            version_key("", "events", "seg", 0),
            "owned/validity/events/seg/v0.bitmap"
        );
    }
}
