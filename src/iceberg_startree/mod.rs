// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Star-tree pre-aggregation over **foreign, append-only Iceberg tables**
//! (Phase 2a of the Pinot-on-Iceberg migration).
//!
//! This is the "point at any Iceberg catalog, define a star-tree, get
//! Pinot-class acceleration with no data copy" differentiator. It reuses the
//! existing `StarTreeOptimizer` rewrite and `StarTreeStateExec` operator verbatim;
//! the only foreign-specific pieces are:
//!
//! - [`IcebergStarTreeRegistry`] — SEAM 1's config + per-snapshot status source,
//!   keyed by the fully-qualified `catalog.namespace.table`. The optimizer
//!   consults it on an owned-catalog miss.
//! - [`source::IcebergSegmentSource`] — SEAM 2's segment resolver, which turns a
//!   foreign table + current snapshot into index-only
//!   resident [`crate::star_tree::builder::StarTreeIndex`] (the foreign Parquet
//!   is never read on the star-tree path).
//! - [`build::IcebergStarTreeBuildJob`] — streams the snapshot's data files,
//!   builds the index via the existing [`crate::star_tree::builder::StarTreeBuilder`],
//!   and writes the artifact to `FlareDB`'s **separate** index store (never the
//!   user's data bucket).
//!
//! **Delete files:** position deletes in Parquet and equality deletes on scalar
//! columns are applied by the build. A star-tree over a table with deletion
//! vectors or list/map equality deletes is not supported: it is **refused**, and
//! queries on the table itself still apply the deletes.

pub mod build;
pub mod cache_hooks;
pub mod ddl;
pub mod metadata_hooks;
pub mod registry;
pub mod scan_segment;
pub mod source;

pub use registry::{IcebergStarTreeRegistry, IcebergStarTreeStatus};
pub use source::IcebergSegmentSource;
