// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Star-tree pre-aggregation over **foreign, append-only Iceberg tables**
//! (Phase 2a of the Pinot-on-Iceberg migration).
//!
//! This is the "point at any Iceberg catalog, define a star-tree, get
//! Pinot-class acceleration with no data copy" differentiator. It reuses the
//! existing `StarTreeOptimizer` rewrite and `SegmentQueryExec` node verbatim;
//! the only foreign-specific pieces are:
//!
//! - [`IcebergStarTreeRegistry`] — SEAM 1's config + per-snapshot status source,
//!   keyed by the fully-qualified `catalog.namespace.table`. The optimizer
//!   consults it on an owned-catalog miss.
//! - [`source::IcebergSegmentSource`] — SEAM 2's segment resolver, which turns a
//!   foreign table + current snapshot into index-only
//!   [`segment::IcebergStarTreeSegment`]s that serve aggregations purely from a
//!   resident [`crate::star_tree::builder::StarTreeIndex`] (the foreign Parquet
//!   is never read on the star-tree path).
//! - [`build::IcebergStarTreeBuildJob`] — streams the snapshot's data files,
//!   builds the index via the existing [`crate::star_tree::builder::StarTreeBuilder`],
//!   and writes the artifact to `FlareDB`'s **separate** index store (never the
//!   user's data bucket).
//!
//! **Scope guard (2a):** append-only only. Merge-on-read tables (position /
//! equality deletes, deletion vectors) are detected and **refused** — never
//! served — so we can never emit a silently-wrong aggregate over deleted rows.
//! `MoR` is Phase 2b.

pub mod build;
pub mod cache_hooks;
pub mod ddl;
pub mod metadata_hooks;
pub mod registry;
pub mod scan_segment;
pub mod segment;
pub mod source;

pub use registry::{IcebergStarTreeRegistry, IcebergStarTreeStatus};
pub use scan_segment::IcebergScanSegment;
pub use source::IcebergSegmentSource;
