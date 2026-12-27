// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! Hand parser + executor for the `CREATE/DROP STARTREE INDEX` DDL over foreign
//! Iceberg tables.
//!
//! `DataFusion`'s SQL grammar has no `STARTREE INDEX` verb, so — exactly like
//! `ATTACH ICEBERG CATALOG` (Phase 0) — this is intercepted in the REPL command
//! layer before the SQL fall-through. Keeping parse and execute separate makes
//! the grammar unit-testable without a live catalog.
//!
//! Grammar (case-insensitive keywords):
//! ```text
//! CREATE STARTREE INDEX ON <catalog>.<namespace>.<table>
//!   DIMENSIONS (col, col, ...)
//!   METRICS (SUM(col), COUNT(*), MAX(col), ...)
//!   [ MAX_LEAF_RECORDS <n> ];
//!
//! DROP STARTREE INDEX ON <catalog>.<namespace>.<table>;
//! ```

use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail};

use crate::iceberg_sink::OWNED_CATALOG_NAME;
use crate::iceberg_startree::build::{
    BuildResources, IcebergStarTreeBuildJob, resolve_supported_snapshot,
};
use crate::iceberg_startree::registry::IcebergStarTreeRegistry;
use crate::star_tree::config::{AggregationFunction, MetricAggregation, StarTreeConfig};

/// Default `max_leaf_records` when the DDL omits the clause.
const DEFAULT_MAX_LEAF_RECORDS: usize = 10_000;

/// A parsed star-tree DDL statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StarTreeDdl {
    /// `CREATE STARTREE INDEX ON cat.ns.table DIMENSIONS (...) METRICS (...)`.
    Create {
        catalog: String,
        namespace: String,
        table: String,
        config: StarTreeConfig,
    },
    /// `DROP STARTREE INDEX ON cat.ns.table`.
    Drop {
        catalog: String,
        namespace: String,
        table: String,
    },
}

/// Parse a `CREATE/DROP STARTREE INDEX` statement.
///
/// Returns `Ok(None)` when the input is not a star-tree DDL (so the caller falls
/// through to normal SQL). Returns `Err` when it *looks* like one but is
/// malformed — surfaced to the user, never silently ignored.
pub fn parse_startree_ddl(input: &str) -> Result<Option<StarTreeDdl>> {
    let trimmed = input.trim().trim_end_matches(';').trim();
    let mut words = trimmed.split_whitespace();
    let (Some(w1), Some(w2), Some(w3)) = (words.next(), words.next(), words.next()) else {
        return Ok(None);
    };

    let is_create = w1.eq_ignore_ascii_case("CREATE");
    let is_drop = w1.eq_ignore_ascii_case("DROP");
    if (!is_create && !is_drop)
        || !w2.eq_ignore_ascii_case("STARTREE")
        || !w3.eq_ignore_ascii_case("INDEX")
    {
        return Ok(None);
    }

    // Past the `CREATE/DROP STARTREE INDEX` prefix: `ON <ref> ...`.
    let Some(on_kw) = words.next() else {
        bail!("STARTREE INDEX requires `ON <catalog>.<namespace>.<table>`");
    };
    if !on_kw.eq_ignore_ascii_case("ON") {
        bail!("expected `ON` after STARTREE INDEX, got `{on_kw}`");
    }
    let Some(table_ref) = words.next() else {
        bail!("STARTREE INDEX requires a `<catalog>.<namespace>.<table>` reference after ON");
    };
    let (catalog, namespace, table) = parse_qualified_ref(table_ref)?;

    if is_drop {
        if words.next().is_some() {
            bail!("DROP STARTREE INDEX takes no clauses after the table reference");
        }
        return Ok(Some(StarTreeDdl::Drop {
            catalog,
            namespace,
            table,
        }));
    }

    // CREATE: the remainder is `DIMENSIONS (...) METRICS (...) [MAX_LEAF_RECORDS n]`.
    // Re-slice the original (case-preserving) string from after the table ref so
    // the parenthesized lists keep their original column-name casing.
    let rest_start = find_after(trimmed, table_ref)?;
    let rest = trimmed[rest_start..].trim();
    let config = parse_create_clauses(rest)?;

    Ok(Some(StarTreeDdl::Create {
        catalog,
        namespace,
        table,
        config,
    }))
}

/// Split a `catalog.namespace.table` reference into its three parts.
fn parse_qualified_ref(reference: &str) -> Result<(String, String, String)> {
    let parts: Vec<&str> = reference.split('.').collect();
    if parts.len() != 3 || parts.iter().any(|p| p.is_empty()) {
        bail!(
            "STARTREE INDEX table reference must be fully qualified \
             `<catalog>.<namespace>.<table>`, got `{reference}`"
        );
    }
    Ok((
        parts[0].to_owned(),
        parts[1].to_owned(),
        parts[2].to_owned(),
    ))
}

/// Byte offset just past the first whitespace-delimited occurrence of `needle`.
fn find_after(haystack: &str, needle: &str) -> Result<usize> {
    haystack
        .find(needle)
        .map(|i| i + needle.len())
        .with_context(|| format!("internal: `{needle}` not found in statement"))
}

/// Parse the `DIMENSIONS (...) METRICS (...) [MAX_LEAF_RECORDS n]` tail.
fn parse_create_clauses(rest: &str) -> Result<StarTreeConfig> {
    let dims_pos = find_keyword_ci(rest, "DIMENSIONS")
        .context("CREATE STARTREE INDEX requires a DIMENSIONS (...) clause")?;
    let metrics_pos = find_keyword_ci(rest, "METRICS")
        .context("CREATE STARTREE INDEX requires a METRICS (...) clause")?;
    if metrics_pos < dims_pos {
        bail!("DIMENSIONS must come before METRICS");
    }

    let dims_inner = parenthesized(&rest[dims_pos + "DIMENSIONS".len()..])?;
    let dimensions_split_order = split_idents(dims_inner.0)?;
    if dimensions_split_order.is_empty() {
        bail!("DIMENSIONS clause must name at least one column");
    }

    let metrics_inner = parenthesized(&rest[metrics_pos + "METRICS".len()..])?;
    let metric_aggregations = parse_metrics(metrics_inner.0)?;
    if metric_aggregations.is_empty() {
        bail!("METRICS clause must name at least one aggregate");
    }

    // Optional MAX_LEAF_RECORDS <n>, anywhere after METRICS.
    let max_leaf_records = match find_keyword_ci(rest, "MAX_LEAF_RECORDS") {
        Some(pos) => {
            let after = rest[pos + "MAX_LEAF_RECORDS".len()..].trim_start();
            let token = after
                .split_whitespace()
                .next()
                .context("MAX_LEAF_RECORDS requires a value")?;
            token.parse::<usize>().with_context(|| {
                format!("MAX_LEAF_RECORDS must be a positive integer, got `{token}`")
            })?
        }
        None => DEFAULT_MAX_LEAF_RECORDS,
    };
    if max_leaf_records == 0 {
        bail!("MAX_LEAF_RECORDS must be greater than zero");
    }

    Ok(StarTreeConfig {
        dimensions_split_order,
        metric_aggregations,
        max_leaf_records,
    })
}

/// Return the contents inside the first balanced `(...)` at the start of `s`
/// (after optional whitespace), plus the byte offset just past the matching
/// closing paren.
///
/// Balanced-paren aware so a `METRICS (SUM(col), COUNT(*))` clause is captured
/// whole instead of truncating at the inner `)` of `SUM(col`.
fn parenthesized(s: &str) -> Result<(&str, usize)> {
    let s_trim = s.trim_start();
    let lead = s.len() - s_trim.len();
    let open = s_trim
        .strip_prefix('(')
        .context("expected `(` to open the clause")?;

    let mut depth = 1usize;
    for (i, c) in open.char_indices() {
        match c {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    // `lead` whitespace + 1 open paren + i bytes + 1 close paren.
                    return Ok((&open[..i], lead + 1 + i + 1));
                }
            }
            _ => {}
        }
    }
    bail!("unterminated parenthesized clause (missing `)`)")
}

/// Split a comma-separated list of bare identifiers, trimming whitespace.
fn split_idents(inner: &str) -> Result<Vec<String>> {
    inner
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            if s.split_whitespace().count() != 1 {
                bail!("expected a single column identifier, got `{s}`");
            }
            Ok(s.to_owned())
        })
        .collect()
}

/// Parse the METRICS list: `FUNC(col)` or `COUNT(*)`, collapsing duplicate
/// columns into one [`MetricAggregation`] with multiple functions (matching the
/// star-tree config shape).
fn parse_metrics(inner: &str) -> Result<Vec<MetricAggregation>> {
    let mut by_column: Vec<MetricAggregation> = Vec::new();
    for raw in inner.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let open = raw
            .find('(')
            .with_context(|| format!("metric `{raw}` must look like FUNC(col)"))?;
        let func_name = raw[..open].trim();
        let arg = raw[open + 1..]
            .strip_suffix(')')
            .with_context(|| format!("metric `{raw}` is missing its closing `)`"))?
            .trim();

        let function = parse_agg_function(func_name)
            .with_context(|| format!("unsupported aggregate function `{func_name}` in `{raw}`"))?;

        // COUNT(*) is stored on the synthetic `*` column, matching how the
        // optimizer carries a COUNT(*) aggregate (column == "*").
        let column = if arg == "*" {
            if function != AggregationFunction::Count {
                bail!("`*` is only valid as the argument to COUNT, got `{raw}`");
            }
            "*".to_owned()
        } else {
            if arg.is_empty() || arg.split_whitespace().count() != 1 {
                bail!("metric `{raw}` must have a single column argument");
            }
            arg.to_owned()
        };

        match by_column.iter_mut().find(|m| m.column == column) {
            Some(existing) => {
                if !existing.functions.contains(&function) {
                    existing.functions.push(function);
                }
            }
            None => by_column.push(MetricAggregation {
                column,
                functions: vec![function],
            }),
        }
    }
    Ok(by_column)
}

/// Map a metric function name to an [`AggregationFunction`].
fn parse_agg_function(name: &str) -> Option<AggregationFunction> {
    match name.to_ascii_uppercase().as_str() {
        "SUM" => Some(AggregationFunction::Sum),
        "COUNT" => Some(AggregationFunction::Count),
        "MIN" => Some(AggregationFunction::Min),
        "MAX" => Some(AggregationFunction::Max),
        _ => None,
    }
}

/// Find the byte offset of a whitespace/paren-delimited keyword,
/// case-insensitively (no allocation of a lowercased copy).
fn find_keyword_ci(haystack: &str, keyword: &str) -> Option<usize> {
    haystack
        .char_indices()
        .filter(|&(i, _)| i == 0 || haystack[..i].ends_with(char::is_whitespace))
        .find(|&(i, _)| {
            let Some(word) = haystack[i..].get(..keyword.len()) else {
                return false;
            };
            word.eq_ignore_ascii_case(keyword)
                && haystack[i + keyword.len()..]
                    .chars()
                    .next()
                    .is_none_or(|c| c.is_whitespace() || c == '(')
        })
        .map(|(i, _)| i)
}

/// Execute a parsed [`StarTreeDdl`] against the registry.
///
/// For `Create`: validate the table exists in the attached Iceberg catalog,
/// **gate its delete files** (loud DDL-time half of the fail-closed gate —
/// refuses deletion vectors / list-map equality deletes, accepts append-only and
/// applied merge-on-read), register the config as `Pending` for the current
/// snapshot, and spawn the async build (so queries are served-by-scan until the
/// build completes — queryable-before-indexed). Returns the spawned build job's
/// qualified name on success.
///
/// For `Drop`: remove the registry entry. Idempotent.
///
/// # Errors
/// - `Create` names one of `FlareDB`'s own tables, which take `.index` instead.
/// - The named catalog is not an attached Iceberg catalog.
/// - The table is missing / empty / carries an unsupported delete kind.
/// - A named dimension or metric column is not in the table schema.
pub async fn execute_startree_ddl(
    ddl: &StarTreeDdl,
    registry: &Arc<IcebergStarTreeRegistry>,
    resources: &BuildResources,
) -> Result<String> {
    match ddl {
        StarTreeDdl::Drop {
            catalog,
            namespace,
            table,
        } => {
            let qualified = format!("{catalog}.{namespace}.{table}");
            registry.drop_config(&qualified);
            Ok(qualified)
        }
        StarTreeDdl::Create {
            catalog,
            namespace,
            table,
            config,
        } => {
            let qualified = format!("{catalog}.{namespace}.{table}");
            if catalog == OWNED_CATALOG_NAME {
                bail!(
                    "cannot define star-tree on '{qualified}': CREATE STARTREE INDEX is for \
                     attached foreign Iceberg tables. For FlareDB's own table use \
                     `.index {table} set '<json>'`"
                );
            }

            let (iceberg_catalog, _object_store) = registry
                .catalog(catalog)?
                .with_context(|| format!("Iceberg catalog '{catalog}' is not attached"))?;

            // Validate the table exists, gate its delete files (DDL-time half of
            // the fail-closed gate — refuses deletion vectors / list-map equality
            // deletes), and pin the current snapshot. Append-only and applied
            // (merge-on-read) snapshots are accepted.
            let snapshot = resolve_supported_snapshot(&iceberg_catalog, namespace, table)
                .await
                .with_context(|| format!("cannot define star-tree on '{qualified}'"))?;

            validate_columns_exist(&iceberg_catalog, namespace, table, config).await?;

            // Register Pending for the current snapshot, then spawn the build.
            registry.register_config(&qualified, config.clone(), snapshot.snapshot_id);

            let job = IcebergStarTreeBuildJob {
                catalog_name: catalog.clone(),
                namespace: namespace.clone(),
                table: table.clone(),
                config: config.clone(),
                resources: resources.clone(),
            };
            let registry = Arc::clone(registry);
            tokio::spawn(async move {
                if let Err(e) = job.run(&registry).await {
                    tracing::error!(
                        table = %job.qualified(),
                        error = %format!("{e:#}"),
                        "iceberg star-tree build failed"
                    );
                }
            });

            Ok(qualified)
        }
    }
}

/// Confirm every dimension and metric column named in `config` exists in the
/// Iceberg table's current schema (COUNT(*)'s synthetic `*` is exempt).
async fn validate_columns_exist(
    catalog: &Arc<dyn iceberg::Catalog>,
    namespace: &str,
    table: &str,
    config: &StarTreeConfig,
) -> Result<()> {
    use iceberg::{NamespaceIdent, TableIdent};
    let ident = TableIdent::new(NamespaceIdent::new(namespace.to_owned()), table.to_owned());
    let loaded = catalog
        .load_table(&ident)
        .await
        .with_context(|| format!("failed to load Iceberg table '{namespace}.{table}'"))?;
    let schema = loaded.metadata().current_schema();

    let column_exists = |name: &str| schema.field_by_name(name).is_some();

    for dim in &config.dimensions_split_order {
        if !column_exists(dim) {
            return Err(anyhow!(
                "dimension column '{dim}' does not exist in Iceberg table '{namespace}.{table}'"
            ));
        }
    }
    for metric in &config.metric_aggregations {
        if metric.column != "*" && !column_exists(&metric.column) {
            return Err(anyhow!(
                "metric column '{}' does not exist in Iceberg table '{namespace}.{table}'",
                metric.column
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn create_on_an_own_table_names_the_index_command() {
        let ddl = parse_startree_ddl(
            "CREATE STARTREE INDEX ON flaredb-owned.flaredb.events \
             DIMENSIONS (country) METRICS (COUNT(*))",
        )
        .expect("parse")
        .expect("is ddl");
        let directory = tempfile::tempdir().expect("tmp");
        let resources = BuildResources {
            data_dir: directory.path().to_owned(),
            memory_pool: Arc::new(
                datafusion::execution::memory_pool::UnboundedMemoryPool::default(),
            ),
        };
        let error =
            execute_startree_ddl(&ddl, &Arc::new(IcebergStarTreeRegistry::new()), &resources)
                .await
                .expect_err("own tables take .index");
        assert!(error.to_string().contains(".index events set"), "{error:#}");
    }

    #[test]
    fn non_startree_returns_none() {
        assert!(parse_startree_ddl("SELECT 1").expect("parse").is_none());
        assert!(
            parse_startree_ddl("CREATE TABLE t (x int)")
                .expect("parse")
                .is_none()
        );
    }

    #[test]
    fn parses_create_basic() {
        let ddl = parse_startree_ddl(
            "CREATE STARTREE INDEX ON lake.demo.events \
             DIMENSIONS (country, device) METRICS (SUM(duration_ms), COUNT(*))",
        )
        .expect("parse")
        .expect("is ddl");
        match ddl {
            StarTreeDdl::Create {
                catalog,
                namespace,
                table,
                config,
            } => {
                assert_eq!(catalog, "lake");
                assert_eq!(namespace, "demo");
                assert_eq!(table, "events");
                assert_eq!(
                    config.dimensions_split_order,
                    vec!["country".to_owned(), "device".to_owned()]
                );
                assert_eq!(config.metric_aggregations.len(), 2);
                assert_eq!(config.max_leaf_records, DEFAULT_MAX_LEAF_RECORDS);
                // COUNT(*) stored on the `*` column.
                let count = config
                    .metric_aggregations
                    .iter()
                    .find(|m| m.column == "*")
                    .expect("count metric");
                assert_eq!(count.functions, vec![AggregationFunction::Count]);
            }
            StarTreeDdl::Drop { .. } => panic!("expected Create"),
        }
    }

    #[test]
    fn parses_max_leaf_records_and_multi_func_column() {
        let ddl = parse_startree_ddl(
            "create startree index on c.n.t \
             dimensions (a) metrics (SUM(v), MAX(v)) max_leaf_records 500;",
        )
        .expect("parse")
        .expect("ddl");
        let StarTreeDdl::Create { config, .. } = ddl else {
            panic!("expected create");
        };
        assert_eq!(config.max_leaf_records, 500);
        // SUM(v) and MAX(v) collapse onto one column with two functions.
        assert_eq!(config.metric_aggregations.len(), 1);
        assert_eq!(config.metric_aggregations[0].column, "v");
        assert_eq!(
            config.metric_aggregations[0].functions,
            vec![AggregationFunction::Sum, AggregationFunction::Max]
        );
    }

    #[test]
    fn parses_drop() {
        let ddl = parse_startree_ddl("DROP STARTREE INDEX ON lake.demo.events")
            .expect("parse")
            .expect("ddl");
        assert_eq!(
            ddl,
            StarTreeDdl::Drop {
                catalog: "lake".to_owned(),
                namespace: "demo".to_owned(),
                table: "events".to_owned(),
            }
        );
    }

    #[test]
    fn unqualified_table_is_error() {
        let err =
            parse_startree_ddl("CREATE STARTREE INDEX ON events DIMENSIONS (a) METRICS (COUNT(*))")
                .expect_err("must require 3-part ref");
        assert!(err.to_string().contains("fully qualified"), "got: {err}");
    }

    #[test]
    fn missing_dimensions_is_error() {
        let err = parse_startree_ddl("CREATE STARTREE INDEX ON c.n.t METRICS (COUNT(*))")
            .expect_err("must require DIMENSIONS");
        assert!(err.to_string().contains("DIMENSIONS"), "got: {err}");
    }

    #[test]
    fn missing_metrics_is_error() {
        let err = parse_startree_ddl("CREATE STARTREE INDEX ON c.n.t DIMENSIONS (a)")
            .expect_err("must require METRICS");
        assert!(err.to_string().contains("METRICS"), "got: {err}");
    }

    #[test]
    fn star_only_valid_for_count() {
        let err =
            parse_startree_ddl("CREATE STARTREE INDEX ON c.n.t DIMENSIONS (a) METRICS (SUM(*))")
                .expect_err("SUM(*) invalid");
        assert!(err.to_string().contains("COUNT"), "got: {err}");
    }

    #[test]
    fn unsupported_function_is_error() {
        let err =
            parse_startree_ddl("CREATE STARTREE INDEX ON c.n.t DIMENSIONS (a) METRICS (MEDIAN(v))")
                .expect_err("MEDIAN unsupported");
        assert!(
            err.to_string().contains("unsupported aggregate"),
            "got: {err}"
        );
    }
}
