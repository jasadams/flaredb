// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! `ATTACH ICEBERG CATALOG` — read foreign Iceberg tables through the live
//! `SessionContext` (Phase 0 of the Pinot-on-Iceberg migration).
//!
//! This module is **additive and read-only**. It registers an Iceberg REST
//! catalog as a `DataFusion` [`CatalogProvider`] alongside the native segment
//! schema, so `SELECT ... FROM <catalog>.<namespace>.<table>` resolves through
//! `DataFusion` natively. It touches none of the segment/seal/Kafka/local-catalog
//! paths.
//!
//! ## Single source of S3 config
//!
//! The REST catalog server hands back table metadata pointing at S3 data files;
//! Iceberg's `FileIO` needs credentials to read them. Rather than maintain a
//! second S3 config that could drift from the one `object_store` already uses,
//! [`file_io_props_from_object_store`] derives the `FileIO` properties **directly**
//! from `FlareDB`'s [`ObjectStorageConfig`]. There is exactly one place S3 creds
//! enter the process (the CLI), and both `object_store` and Iceberg `FileIO` read
//! from it.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::common::DataFusionError;
use datafusion::prelude::SessionContext;
use iceberg::CatalogBuilder;
use iceberg::io::{
    S3_ACCESS_KEY_ID, S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_ACCESS_KEY,
};
use iceberg::{NamespaceIdent, TableIdent};
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalogBuilder,
};
use iceberg_datafusion::IcebergCatalogProvider;

use crate::iceberg_startree::scan_segment::IcebergScanProvider;
use crate::index_catalog::SnapshotId;
use iceberg_storage_opendal::OpenDalStorageFactory;

use crate::object_storage::ObjectStorageConfig;

/// A parsed `ATTACH ICEBERG CATALOG` request.
///
/// Produced by [`parse_attach_iceberg_catalog`]; consumed by
/// [`attach_iceberg_catalog`]. Keeping parse and execute separate makes the
/// hand parser unit-testable without a live catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachIcebergRequest {
    /// Catalog name to register under in the `SessionContext` (the first part of
    /// a `catalog.namespace.table` reference).
    pub catalog_name: String,
    /// `OPTIONS (...)` key/value pairs. `uri` is required; `warehouse` and any
    /// `s3.*` / passthrough properties are optional.
    pub options: HashMap<String, String>,
}

/// Derive Iceberg `FileIO` S3 properties from `FlareDB`'s single S3 config.
///
/// This is the auth bridge (Task 4): the same [`ObjectStorageConfig`] that backs
/// `object_store` populates `FileIO`, so the two cannot drift. `MinIO` requires a
/// custom endpoint, explicit region, and **path-style addressing** (virtual-host
/// style assumes `bucket.endpoint` DNS, which `MinIO` does not provide).
///
/// Returned as Iceberg property strings (`s3.endpoint`, `s3.access-key-id`, …)
/// so they merge cleanly with the user's `OPTIONS (...)` and the REST server's
/// own config response.
pub fn file_io_props_from_object_store(config: &ObjectStorageConfig) -> HashMap<String, String> {
    let mut props = HashMap::new();
    props.insert(S3_ENDPOINT.to_owned(), config.endpoint.clone());
    props.insert(S3_REGION.to_owned(), config.region.clone());
    props.insert(S3_ACCESS_KEY_ID.to_owned(), config.access_key_id.clone());
    props.insert(
        S3_SECRET_ACCESS_KEY.to_owned(),
        config.secret_access_key.clone(),
    );
    // MinIO (and most S3-compatible stores) only serve path-style URLs. Default
    // FileIO uses virtual-host style, which would resolve `bucket.endpoint` DNS
    // that MinIO does not provide. Force path-style so the data-file reads land.
    props.insert(S3_PATH_STYLE_ACCESS.to_owned(), "true".to_owned());
    props
}

/// Parse an `ATTACH ICEBERG CATALOG <name> OPTIONS (k='v', ...)` statement.
///
/// `DataFusion`'s SQL grammar has no catalog-attach verb, so this is a small hand
/// parser intercepted in the REPL command layer — **not** a sqlparser extension.
///
/// Returns `Ok(None)` when the input is not an attach statement (so the caller
/// falls through to normal SQL). Returns `Err` when it *looks* like an attach
/// statement but is malformed — surfaced to the user, never silently ignored.
pub fn parse_attach_iceberg_catalog(input: &str) -> Result<Option<AttachIcebergRequest>> {
    let trimmed = input.trim().trim_end_matches(';').trim();

    // Match "ATTACH ICEBERG CATALOG" case-insensitively without allocating a
    // lowercased copy of the (potentially secret-bearing) full statement.
    let mut words = trimmed.split_whitespace();
    let (Some(w1), Some(w2), Some(w3)) = (words.next(), words.next(), words.next()) else {
        return Ok(None);
    };
    if !w1.eq_ignore_ascii_case("ATTACH")
        || !w2.eq_ignore_ascii_case("ICEBERG")
        || !w3.eq_ignore_ascii_case("CATALOG")
    {
        return Ok(None);
    }

    // Everything after the "ATTACH ICEBERG CATALOG" prefix: `<name> OPTIONS (...)`.
    let rest = trimmed
        .get(w1.len()..)
        .and_then(|s| s.trim_start().get(w2.len()..))
        .and_then(|s| s.trim_start().get(w3.len()..))
        .map(str::trim_start)
        .unwrap_or_default();

    let options_kw_pos = find_keyword_ci(rest, "OPTIONS").with_context(|| {
        format!("ATTACH ICEBERG CATALOG requires an OPTIONS (...) clause: `{trimmed}`")
    })?;

    let catalog_name = rest[..options_kw_pos].trim();
    if catalog_name.is_empty() {
        bail!("ATTACH ICEBERG CATALOG is missing a catalog name");
    }
    if catalog_name.split_whitespace().count() != 1 {
        bail!("ATTACH ICEBERG CATALOG name must be a single identifier, got `{catalog_name}`");
    }

    let after_options = rest[options_kw_pos + "OPTIONS".len()..].trim_start();
    let inner = after_options
        .strip_prefix('(')
        .and_then(|s| s.strip_suffix(')'))
        .with_context(|| {
            format!("OPTIONS clause must be wrapped in parentheses: `{after_options}`")
        })?;

    let options = parse_options_list(inner)?;
    if !options.contains_key(REST_CATALOG_PROP_URI) {
        bail!("ATTACH ICEBERG CATALOG OPTIONS must include uri='http://host:port'");
    }

    Ok(Some(AttachIcebergRequest {
        catalog_name: catalog_name.to_owned(),
        options,
    }))
}

/// Find the byte offset of a whitespace-delimited keyword, case-insensitively.
///
/// Used to locate the `OPTIONS` keyword without lowercasing the whole statement
/// (which may carry secrets). Returns `None` if the keyword is not present as a
/// standalone token.
fn find_keyword_ci(haystack: &str, keyword: &str) -> Option<usize> {
    haystack
        .char_indices()
        .filter(|&(i, _)| {
            // Token boundary on the left: start-of-string or whitespace.
            i == 0 || haystack[..i].ends_with(char::is_whitespace)
        })
        .find(|&(i, _)| {
            let Some(word) = haystack[i..].get(..keyword.len()) else {
                return false;
            };
            if !word.eq_ignore_ascii_case(keyword) {
                return false;
            }
            // Token boundary on the right too: end-of-string, whitespace, or '('
            // (so `OPTIONS(` with no space still matches, but `OPTIONSX` does not).
            haystack[i + keyword.len()..]
                .chars()
                .next()
                .is_none_or(|c| c.is_whitespace() || c == '(')
        })
        .map(|(i, _)| i)
}

/// Parse a comma-separated `k='v'` option list (the inside of `OPTIONS (...)`).
///
/// Values must be single-quoted. Keys are bare identifiers. Whitespace around
/// keys, the `=`, and between pairs is tolerated. Embedded `''` is an escaped
/// single quote within a value (standard SQL).
fn parse_options_list(inner: &str) -> Result<HashMap<String, String>> {
    let mut options = HashMap::new();
    let mut chars = inner.char_indices().peekable();

    loop {
        // Skip separators / whitespace before the next key.
        while let Some(&(_, c)) = chars.peek() {
            if c.is_whitespace() || c == ',' {
                chars.next();
            } else {
                break;
            }
        }
        let Some(&(key_start, _)) = chars.peek() else {
            break; // trailing whitespace / comma — done.
        };

        // Read the key up to '=' or whitespace.
        let mut key_end = key_start;
        while let Some(&(i, c)) = chars.peek() {
            if c == '=' || c.is_whitespace() {
                break;
            }
            key_end = i + c.len_utf8();
            chars.next();
        }
        let key = inner[key_start..key_end].trim();
        if key.is_empty() {
            bail!("malformed OPTIONS clause near `{}`", &inner[key_start..]);
        }

        // Skip whitespace, require '='.
        while let Some(&(_, c)) = chars.peek() {
            if c.is_whitespace() {
                chars.next();
            } else {
                break;
            }
        }
        match chars.next() {
            Some((_, '=')) => {}
            _ => bail!("OPTIONS entry `{key}` is missing `=`"),
        }
        // Skip whitespace, require opening quote.
        while let Some(&(_, c)) = chars.peek() {
            if c.is_whitespace() {
                chars.next();
            } else {
                break;
            }
        }
        match chars.next() {
            Some((_, '\'')) => {}
            _ => bail!("OPTIONS value for `{key}` must be single-quoted"),
        }

        // Read the quoted value, handling '' as an escaped quote.
        let mut value = String::new();
        loop {
            match chars.next() {
                Some((_, '\'')) => {
                    if let Some(&(_, '\'')) = chars.peek() {
                        chars.next();
                        value.push('\'');
                    } else {
                        break; // closing quote.
                    }
                }
                Some((_, c)) => value.push(c),
                None => bail!("unterminated quoted value for `{key}` in OPTIONS clause"),
            }
        }

        if options.insert(key.to_owned(), value).is_some() {
            bail!("duplicate OPTIONS key `{key}`");
        }
    }

    Ok(options)
}

/// Build the property map handed to the REST catalog builder.
///
/// Order of precedence (later wins): `FileIO` props derived from `FlareDB`'s S3
/// config (single source of config), then the user's explicit `OPTIONS (...)`.
/// This lets a user override a derived `s3.*` for a foreign catalog while still
/// defaulting to `FlareDB`'s own S3 creds. Table configuration returned by the
/// REST server is applied over these when a table is loaded.
fn build_catalog_props(
    request: &AttachIcebergRequest,
    object_store_config: Option<&ObjectStorageConfig>,
) -> HashMap<String, String> {
    let mut props = object_store_config
        .map(file_io_props_from_object_store)
        .unwrap_or_default();
    for (k, v) in &request.options {
        props.insert(k.clone(), v.clone());
    }
    props
}

/// Execute a parsed [`AttachIcebergRequest`]: build a REST catalog, wrap it in a
/// `DataFusion` [`IcebergCatalogProvider`], and register it on the live
/// `SessionContext` under the requested name.
///
/// Connection / auth failures are surfaced explicitly — there is no
/// fallback/degraded mode. After this returns `Ok`, native segment tables and
/// the Iceberg tables coexist in one context, resolvable by multi-part name.
pub async fn attach_iceberg_catalog(
    ctx: &SessionContext,
    request: &AttachIcebergRequest,
    object_store_config: Option<&ObjectStorageConfig>,
) -> Result<()> {
    attach_iceberg_catalog_with_registry(ctx, request, object_store_config, None).await
}

/// Like [`attach_iceberg_catalog`], but registry-aware.
///
/// Also registers the raw Iceberg `Catalog` handle into the foreign-Iceberg
/// star-tree registry (Phase 2a) so `CREATE STARTREE INDEX` and the segment
/// source can `load_table` without re-deriving connection props.
///
/// Registering the same `Arc<dyn Catalog>` here AND wrapping a clone of it in
/// the `DataFusion` provider keeps a single connection/credential source — the
/// star-tree path and the scan path never drift.
pub async fn attach_iceberg_catalog_with_registry(
    ctx: &SessionContext,
    request: &AttachIcebergRequest,
    object_store_config: Option<&ObjectStorageConfig>,
    registry: Option<(
        &Arc<crate::iceberg_startree::IcebergStarTreeRegistry>,
        Option<Arc<ObjectStorageConfig>>,
    )>,
) -> Result<()> {
    let props = build_catalog_props(request, object_store_config);

    let uri = props
        .get(REST_CATALOG_PROP_URI)
        .cloned()
        .context("internal: parsed request missing required uri")?;

    // The REST catalog at this rev requires an explicit StorageFactory to build
    // FileIO for the data files it points at. OpenDAL's S3 service reads the
    // `s3.*` props (endpoint, creds, region, path-style) we merged above — the
    // same single S3 config source — so FileIO and `object_store` cannot drift.
    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(OpenDalStorageFactory::S3 {
            customized_credential_load: None,
        }))
        .load(request.catalog_name.clone(), props)
        .await
        .with_context(|| {
            let warehouse = request
                .options
                .get(REST_CATALOG_PROP_WAREHOUSE)
                .map_or("<none>", String::as_str);
            format!(
                "failed to connect to Iceberg REST catalog at uri='{uri}' \
                 (warehouse={warehouse}) — check the catalog is reachable and \
                 credentials are valid"
            )
        })?;

    // Keep one shared handle: the registry and the DataFusion provider both
    // reference the same connected catalog.
    let catalog: Arc<dyn iceberg::Catalog> = Arc::new(catalog);

    if let Some((registry, store)) = registry {
        registry
            .register_catalog(&request.catalog_name, Arc::clone(&catalog), store)
            .context("failed to register Iceberg catalog into star-tree registry")?;
    }

    attach_iceberg_catalog_from_handle(ctx, &request.catalog_name, Arc::clone(&catalog))
        .await
        .with_context(|| {
            format!(
                "connected to Iceberg REST catalog at uri='{uri}' but failed to list its namespaces"
            )
        })
}

/// Register an attached Iceberg catalog handle read-only under `name`.
///
/// Every table resolution pins one snapshot: the table is loaded once when the
/// statement resolves the reference (`DataFusion` resolves each distinct table
/// reference once), and the returned provider serves that snapshot for every
/// scan of the statement, so both sides of a self-join see one table view.
pub async fn attach_iceberg_catalog_from_handle(
    ctx: &SessionContext,
    name: &str,
    catalog: Arc<dyn iceberg::Catalog>,
) -> Result<()> {
    let provider = IcebergCatalogProvider::catalog_builder(Arc::clone(&catalog))
        .build()
        .await?;
    let pinned = Arc::new(PinnedIcebergCatalogProvider {
        inner: Arc::new(provider),
        catalog,
    });
    // Additive registration: leaves the existing `datafusion`/`public` catalog
    // (native segment tables) untouched. `register_catalog` returns the prior
    // provider for this name, if any — we ignore it (re-attach replaces).
    let _ = ctx.register_catalog(name.to_owned(), pinned);
    Ok(())
}

/// One attached Iceberg catalog whose table resolution pins a snapshot.
#[derive(Debug)]
struct PinnedIcebergCatalogProvider {
    inner: Arc<dyn CatalogProvider>,
    catalog: Arc<dyn iceberg::Catalog>,
}

impl CatalogProvider for PinnedIcebergCatalogProvider {
    fn schema_names(&self) -> Vec<String> {
        self.inner.schema_names()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        self.inner.schema(name).map(|schema| {
            Arc::new(PinnedIcebergSchemaProvider {
                inner: schema,
                catalog: Arc::clone(&self.catalog),
                namespace: NamespaceIdent::new(name.to_owned()),
            }) as Arc<dyn SchemaProvider>
        })
    }
}

/// One attached namespace whose table resolution pins a snapshot.
#[derive(Debug)]
struct PinnedIcebergSchemaProvider {
    inner: Arc<dyn SchemaProvider>,
    catalog: Arc<dyn iceberg::Catalog>,
    namespace: NamespaceIdent,
}

#[async_trait]
impl SchemaProvider for PinnedIcebergSchemaProvider {
    fn table_names(&self) -> Vec<String> {
        self.inner.table_names()
    }

    fn table_exist(&self, name: &str) -> bool {
        self.inner.table_exist(name)
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> datafusion::common::Result<Option<Arc<dyn TableProvider>>> {
        self.inner.register_table(name, table)
    }

    fn deregister_table(
        &self,
        name: &str,
    ) -> datafusion::common::Result<Option<Arc<dyn TableProvider>>> {
        self.inner.deregister_table(name)
    }

    async fn table(
        &self,
        name: &str,
    ) -> datafusion::common::Result<Option<Arc<dyn TableProvider>>> {
        // Iceberg's metadata revision tables resolve to a different provider;
        // they are read-only views and are delegated unchanged.
        if name.contains('$') {
            return self.inner.table(name).await;
        }
        let ident = TableIdent::new(self.namespace.clone(), name.to_owned());
        // One load per statement resolution: the provider serves exactly this
        // table view for every scan, including a table that is empty now.
        let loaded = match self.catalog.load_table(&ident).await {
            Ok(loaded) => loaded,
            Err(error)
                if matches!(
                    error.kind(),
                    iceberg::ErrorKind::TableNotFound | iceberg::ErrorKind::NamespaceNotFound
                ) =>
            {
                return Ok(None);
            }
            Err(error) => return Err(DataFusionError::External(Box::new(error))),
        };
        let pinned = match loaded.metadata().current_snapshot_id() {
            Some(snapshot) => IcebergScanProvider::new(loaded, SnapshotId(snapshot)),
            None => IcebergScanProvider::new_empty(loaded),
        }
        .map_err(|error| DataFusionError::External(error.into()))?;
        Ok(Some(Arc::new(pinned)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|&(k, v)| (k.to_owned(), v.to_owned()))
            .collect()
    }

    #[test]
    fn parses_minimal_attach() {
        let req = parse_attach_iceberg_catalog(
            "ATTACH ICEBERG CATALOG lake OPTIONS (uri='http://localhost:8181')",
        )
        .expect("parse should succeed")
        .expect("should be an attach statement");
        assert_eq!(req.catalog_name, "lake");
        assert_eq!(
            req.options.get("uri").map(String::as_str),
            Some("http://localhost:8181")
        );
    }

    #[test]
    fn parses_warehouse_and_passthrough() {
        let req = parse_attach_iceberg_catalog(
            "ATTACH ICEBERG CATALOG warehouse_cat OPTIONS (\
             uri='http://rest:8181', warehouse='s3://bucket/wh', \
             s3.path-style-access='true');",
        )
        .expect("parse")
        .expect("attach");
        assert_eq!(req.catalog_name, "warehouse_cat");
        assert_eq!(
            req.options,
            opts(&[
                ("uri", "http://rest:8181"),
                ("warehouse", "s3://bucket/wh"),
                ("s3.path-style-access", "true"),
            ])
        );
    }

    #[test]
    fn case_insensitive_keywords() {
        let req =
            parse_attach_iceberg_catalog("attach Iceberg CaTaLoG c options (uri='http://h:1')")
                .expect("parse")
                .expect("attach");
        assert_eq!(req.catalog_name, "c");
    }

    #[test]
    fn non_attach_returns_none() {
        assert!(
            parse_attach_iceberg_catalog("SELECT 1")
                .expect("parse")
                .is_none()
        );
        assert!(
            parse_attach_iceberg_catalog("ATTACH DATABASE foo")
                .expect("parse")
                .is_none()
        );
    }

    #[test]
    fn missing_uri_is_error() {
        let err =
            parse_attach_iceberg_catalog("ATTACH ICEBERG CATALOG c OPTIONS (warehouse='s3://b/w')")
                .expect_err("must require uri");
        assert!(
            err.to_string().contains("uri"),
            "error should mention uri: {err}"
        );
    }

    #[test]
    fn missing_options_is_error() {
        let err = parse_attach_iceberg_catalog("ATTACH ICEBERG CATALOG c")
            .expect_err("must require OPTIONS");
        assert!(
            err.to_string().contains("OPTIONS"),
            "error should mention OPTIONS: {err}"
        );
    }

    #[test]
    fn missing_name_is_error() {
        let err = parse_attach_iceberg_catalog("ATTACH ICEBERG CATALOG OPTIONS (uri='http://h:1')")
            .expect_err("must require a name");
        // With no name, "OPTIONS" is consumed as the name and the real OPTIONS
        // keyword is missing — either way it is an explicit error.
        assert!(!err.to_string().is_empty());
    }

    #[test]
    fn unquoted_value_is_error() {
        let err = parse_attach_iceberg_catalog("ATTACH ICEBERG CATALOG c OPTIONS (uri=foo)")
            .expect_err("values must be quoted");
        assert!(
            err.to_string().contains("single-quoted"),
            "error should explain quoting: {err}"
        );
    }

    #[test]
    fn escaped_quote_in_value() {
        let req = parse_attach_iceberg_catalog(
            "ATTACH ICEBERG CATALOG c OPTIONS (uri='http://h:1', token='a''b')",
        )
        .expect("parse")
        .expect("attach");
        assert_eq!(req.options.get("token").map(String::as_str), Some("a'b"));
    }

    #[test]
    fn duplicate_key_is_error() {
        let err = parse_attach_iceberg_catalog(
            "ATTACH ICEBERG CATALOG c OPTIONS (uri='http://h:1', uri='http://h:2')",
        )
        .expect_err("dup key");
        assert!(err.to_string().contains("duplicate"), "got: {err}");
    }

    #[test]
    fn file_io_props_force_path_style_and_single_source() {
        let config = ObjectStorageConfig {
            endpoint: "http://minio:9000".to_owned(),
            bucket: "warehouse".to_owned(),
            access_key_id: "minioadmin".to_owned(),
            secret_access_key: "minioadmin".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: true,
        };
        let props = file_io_props_from_object_store(&config);
        assert_eq!(
            props.get("s3.endpoint").map(String::as_str),
            Some("http://minio:9000")
        );
        assert_eq!(
            props.get("s3.region").map(String::as_str),
            Some("us-east-1")
        );
        assert_eq!(
            props.get("s3.access-key-id").map(String::as_str),
            Some("minioadmin")
        );
        assert_eq!(
            props.get("s3.secret-access-key").map(String::as_str),
            Some("minioadmin")
        );
        // MinIO requires path-style addressing.
        assert_eq!(
            props.get("s3.path-style-access").map(String::as_str),
            Some("true")
        );
    }

    #[test]
    fn user_options_override_derived_s3_props() {
        let config = ObjectStorageConfig {
            endpoint: "http://minio:9000".to_owned(),
            bucket: "warehouse".to_owned(),
            access_key_id: "minioadmin".to_owned(),
            secret_access_key: "minioadmin".to_owned(),
            region: "us-east-1".to_owned(),
            allow_http: true,
        };
        let request = AttachIcebergRequest {
            catalog_name: "lake".to_owned(),
            options: opts(&[
                ("uri", "http://rest:8181"),
                ("s3.endpoint", "http://other:9000"),
            ]),
        };
        let props = build_catalog_props(&request, Some(&config));
        // User-supplied OPTIONS win over the derived FlareDB S3 config.
        assert_eq!(
            props.get("s3.endpoint").map(String::as_str),
            Some("http://other:9000")
        );
        // Non-overridden derived props remain.
        assert_eq!(
            props.get("s3.access-key-id").map(String::as_str),
            Some("minioadmin")
        );
        assert_eq!(
            props.get("uri").map(String::as_str),
            Some("http://rest:8181")
        );
    }

    /// Tables are looked up in the catalog when a statement names them, so a
    /// statement sees what another client created or dropped after `ATTACH`.
    #[tokio::test]
    async fn an_attached_table_is_looked_up_when_it_is_named() {
        use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
        use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
        use iceberg::{Catalog, TableCreation};

        let warehouse = tempfile::tempdir().expect("warehouse");
        let location = warehouse.path().to_str().expect("path").to_owned();
        let catalog: Arc<dyn Catalog> = Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "lake",
                    HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_owned(), location)]),
                )
                .await
                .expect("memory catalog"),
        );
        let namespace = NamespaceIdent::new("ns".to_owned());
        catalog
            .create_namespace(&namespace, HashMap::new())
            .await
            .expect("namespace");
        let ctx = SessionContext::new();
        attach_iceberg_catalog_from_handle(&ctx, "lake", Arc::clone(&catalog))
            .await
            .expect("attach");
        let count = async |table: &str| {
            let sql = format!("SELECT COUNT(*) FROM lake.ns.{table}");
            match ctx.sql(&sql).await {
                Ok(frame) => frame.collect().await.map(|_| ()),
                Err(error) => Err(error),
            }
        };
        let not_found = |result: datafusion::common::Result<()>, table: &str| {
            let message = result.expect_err("no such table").to_string();
            assert!(
                message.contains(&format!("table 'lake.ns.{table}' not found")),
                "{message}"
            );
        };

        not_found(count("events").await, "events");
        let schema = Schema::builder()
            .with_fields([
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .expect("schema");
        catalog
            .create_table(
                &namespace,
                TableCreation::builder()
                    .name("events".to_owned())
                    .schema(schema)
                    .build(),
            )
            .await
            .expect("table");
        count("events").await.expect("created after ATTACH");
        count("\"events$snapshots\"").await.expect("metadata table");

        let ident = TableIdent::new(namespace.clone(), "events".to_owned());
        catalog.drop_table(&ident).await.expect("drop table");
        not_found(count("events").await, "events");
        catalog
            .drop_namespace(&namespace)
            .await
            .expect("drop namespace");
        not_found(count("events").await, "events");
    }
}
