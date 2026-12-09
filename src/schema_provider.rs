use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use datafusion::catalog::{SchemaProvider, TableProvider};
use datafusion::common::DataFusionError;

use crate::catalog::Catalog;
use crate::health::{RecoveryRegistry, RecoveryStatus};
use crate::index_cache::{
    BloomFilterCache, InvertedIndexCache, RangeIndexCache, StarTreeIndexCache,
};
use crate::parquet_metadata_cache::ParquetMetadataCache;
use crate::parquet_segment::ParquetSegment;
use crate::table_provider::SegmentTable;

/// A `DataFusion` [`SchemaProvider`] backed by the OLAP catalog.
///
/// `OlapSchema` resolves table names to [`SegmentTable`] instances by reading
/// metadata from the shared [`Catalog`]. This is the glue that lets `DataFusion`'s
/// SQL engine query tables managed by rust-olap without manual per-table
/// registration.
///
/// The `overrides` map holds table providers that were explicitly registered
/// via [`SchemaProvider::register_table`] (e.g., a [`MutableTableProvider`]
/// during streaming ingestion). When a table name appears in `overrides`, the
/// override takes precedence over the catalog-backed `SegmentTable`.
pub struct OlapSchema {
    catalog: Arc<RwLock<Catalog>>,
    overrides: RwLock<HashMap<String, Arc<dyn TableProvider>>>,
    /// LRU cache for deserialized inverted indexes, keyed by `inverted.idx`
    /// file path. Indexes are loaded lazily on first query and evicted under
    /// memory pressure (least-recently-used first).
    inverted_cache: Arc<InvertedIndexCache>,
    /// LRU cache for bloom filters loaded from Parquet metadata.
    bloom_cache: Arc<BloomFilterCache>,
    /// LRU cache for range indexes.
    range_cache: Option<Arc<RangeIndexCache>>,
    parquet_metadata_cache: Arc<ParquetMetadataCache>,
    /// S3 object storage config. When set, S3-backed segments built for the
    /// `DataFusion` scan path carry their `parquet_location` + store config so a
    /// remote segment resolves correctly instead of looking for a local
    /// `data.parquet` that was removed after flush (FLA-108 bug #2).
    object_store_config: Option<Arc<crate::object_storage::ObjectStorageConfig>>,
    /// Per-table recovery status, consulted (non-blocking) at the start of
    /// [`SchemaProvider::table`] so a query against an upsert table whose
    /// PK-index rebuild has not finished returns a clear "recovering" error
    /// instead of a silently-wrong (un-deduplicated) result (FLA-121). `None`
    /// when no recovery is in flight — every table serves immediately.
    recovery_registry: Option<RecoveryRegistry>,
    /// Per-segment upsert validity bitmaps, so the native (`SELECT *`) scan path
    /// excludes upsert-invalidated (dead) rows — including a bare `SELECT *` with
    /// no predicate (single-copy step 4.4 / the F2 gap). `None` for append-only
    /// deployments (no upsert table ever registers a bitmap). Looked up
    /// registry-first, with a local `valid_docs.bitmap` disk fallback.
    bitmap_registry: Option<crate::bitmap_registry::BitmapRegistry>,
    frozen_validity: bool,
    admission_leases: HashMap<std::path::PathBuf, Arc<crate::file_lifetime::FileLease>>,
    admission_lifetime: Option<Arc<crate::read_lifetime::ReadLifetime>>,
}

impl fmt::Debug for OlapSchema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OlapSchema")
            .field("catalog", &"<locked>")
            .finish()
    }
}

/// One native table's generation and row visibility, reused by every query alias.
pub struct NativeAdmittedTable {
    pub catalog: Arc<RwLock<Catalog>>,
    pub bitmaps: crate::bitmap_registry::BitmapRegistry,
    pub provider: Arc<dyn TableProvider>,
    pub segment_cache: Arc<RwLock<HashMap<String, Arc<ParquetSegment>>>>,
    pub has_mutable_override: bool,
    /// Same immutable Arrow capture used by the admitted raw provider.
    pub(crate) hot_batches: Option<(
        datafusion::arrow::datatypes::SchemaRef,
        Arc<Vec<datafusion::arrow::record_batch::RecordBatch>>,
    )>,
    pub owned_table: Option<Arc<iceberg::table::Table>>,
    pub local_leases: HashMap<std::path::PathBuf, Arc<crate::file_lifetime::FileLease>>,
}
impl fmt::Debug for NativeAdmittedTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NativeAdmittedTable")
            .field("has_mutable_override", &self.has_mutable_override)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub(crate) struct BoundNativeProvider {
    pub(crate) metadata: crate::catalog::TableMetadata,
    inner: Arc<dyn TableProvider>,
    lifetime: Arc<crate::read_lifetime::ReadLifetime>,
}
impl BoundNativeProvider {
    pub(crate) const fn original_lifetime(&self) -> &Arc<crate::read_lifetime::ReadLifetime> {
        &self.lifetime
    }
}
#[async_trait]
impl TableProvider for BoundNativeProvider {
    fn schema(&self) -> datafusion::arrow::datatypes::SchemaRef {
        self.inner.schema()
    }
    fn table_type(&self) -> datafusion::logical_expr::TableType {
        self.inner.table_type()
    }
    fn supports_filters_pushdown(
        &self,
        filters: &[&datafusion::logical_expr::Expr],
    ) -> datafusion::common::Result<Vec<datafusion::logical_expr::TableProviderFilterPushDown>>
    {
        self.inner.supports_filters_pushdown(filters)
    }
    fn statistics(&self) -> Option<datafusion::common::Statistics> {
        self.inner.statistics()
    }
    async fn scan(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[datafusion::logical_expr::Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        self.lifetime.check()?;
        let token = state
            .config()
            .get_extension::<crate::read_lifetime::ReadLifetime>()
            .ok_or(crate::read_lifetime::ReadLifetimeError::MissingLifetime)?;
        if !Arc::ptr_eq(&token, &self.lifetime) {
            return Err(crate::read_lifetime::ReadLifetimeError::MissingLifetime.into());
        }
        let plan = self
            .lifetime
            .run(self.inner.scan(state, projection, filters, limit))
            .await??;
        self.lifetime.check()?;
        Ok(Arc::new(crate::read_lifetime::LifetimeExec::new(
            plan,
            Arc::clone(&self.lifetime),
        )))
    }
}

struct NativeCapture<'a> {
    name: &'a str,
    table: &'a crate::catalog::TableMetadata,
    data_dir: &'a std::path::Path,
    lifetime: &'a Arc<crate::read_lifetime::ReadLifetime>,
    override_provider: Option<Arc<dyn TableProvider>>,
    pins: HashMap<std::path::PathBuf, Arc<crate::file_lifetime::FileLease>>,
    hot_batches: Vec<datafusion::arrow::record_batch::RecordBatch>,
}

impl OlapSchema {
    /// Create a new `OlapSchema` wrapping the given shared catalog and
    /// index caches.
    pub fn new(
        catalog: Arc<RwLock<Catalog>>,
        inverted_cache: Arc<InvertedIndexCache>,
        bloom_cache: Arc<BloomFilterCache>,
        range_cache: Option<Arc<RangeIndexCache>>,
        parquet_metadata_cache: Arc<ParquetMetadataCache>,
    ) -> Self {
        Self {
            catalog,
            overrides: RwLock::new(HashMap::new()),
            inverted_cache,
            bloom_cache,
            range_cache,
            parquet_metadata_cache,
            object_store_config: None,
            recovery_registry: None,
            bitmap_registry: None,
            frozen_validity: false,
            admission_leases: HashMap::new(),
            admission_lifetime: None,
        }
    }

    /// Capture native catalog generation and validity before any worker reads.
    /// Blocking filesystem/bitmap work follows catalog-before-retirement lock order.
    pub async fn admit_native(
        &self,
        name: &str,
        lifetime: Arc<crate::read_lifetime::ReadLifetime>,
        timeout: std::time::Duration,
    ) -> anyhow::Result<Option<NativeAdmittedTable>> {
        self.admit_native_with_owned(name, lifetime, timeout, None)
            .await
    }

    pub async fn admit_native_with_owned(
        &self,
        name: &str,
        lifetime: Arc<crate::read_lifetime::ReadLifetime>,
        timeout: std::time::Duration,
        sink: Option<Arc<crate::iceberg_sink::IcebergSink>>,
    ) -> anyhow::Result<Option<NativeAdmittedTable>> {
        lifetime.check()?;
        if let Some(registry) = &self.recovery_registry {
            anyhow::ensure!(
                crate::health::status_nonblocking(registry, name)
                    != Some(RecoveryStatus::Recovering),
                "table '{name}' is recovering; retry shortly"
            );
        }
        let override_provider = self
            .overrides
            .read()
            .map_err(|error| anyhow::anyhow!("override lock poisoned: {error}"))?
            .get(name)
            .cloned();
        let storage = Self {
            catalog: Arc::clone(&self.catalog),
            overrides: RwLock::new(HashMap::new()),
            inverted_cache: Arc::clone(&self.inverted_cache),
            bloom_cache: Arc::clone(&self.bloom_cache),
            range_cache: self.range_cache.as_ref().map(Arc::clone),
            parquet_metadata_cache: Arc::clone(&self.parquet_metadata_cache),
            object_store_config: self.object_store_config.as_ref().map(Arc::clone),
            recovery_registry: None,
            bitmap_registry: self.bitmap_registry.as_ref().map(Arc::clone),
            frozen_validity: false,
            admission_leases: HashMap::new(),
            admission_lifetime: None,
        };
        let name = name.to_owned();
        let storage = Arc::new(storage);
        let admitted = lifetime
            .run(crate::query_exec::retry_publication_capture(|| {
                let storage = Arc::clone(&storage);
                let name = name.clone();
                let worker_lifetime = Arc::clone(&lifetime);
                let provider = override_provider.clone();
                let sink = sink.clone();
                async move {
                    let result = tokio::task::spawn_blocking(move || {
                        worker_lifetime.check()?;
                        storage.capture_native(
                            &name,
                            &worker_lifetime,
                            timeout,
                            provider,
                            sink.as_ref(),
                        )
                    })
                    .await
                    .map_err(|error| {
                        datafusion::common::DataFusionError::Execution(error.to_string())
                    })?;
                    match result {
                        Err(error) if crate::query_exec::is_retryable_admission_error(&error) => {
                            Err(crate::query_exec::capture_admission_error(error))
                        }
                        result => Ok(result),
                    }
                }
            }))
            .await???;
        lifetime.check()?;
        Ok(admitted)
    }

    fn load_matching_owned(
        name: &str,
        table: &crate::catalog::TableMetadata,
        lifetime: &Arc<crate::read_lifetime::ReadLifetime>,
        sink: Option<&Arc<crate::iceberg_sink::IcebergSink>>,
    ) -> anyhow::Result<Option<Arc<iceberg::table::Table>>> {
        let runtime = tokio::runtime::Handle::current();
        let owned_table = if let Some(sink) = sink {
            runtime.block_on(async {
                let ident = iceberg::TableIdent::new(sink.namespace().clone(), name.to_owned());
                if lifetime.run(sink.catalog().table_exists(&ident)).await?? {
                    let loaded = lifetime.run(sink.load_owned_table(name)).await??;
                    let policy = crate::read_lifetime::ReaderPolicy::from_properties(
                        loaded.metadata().properties(),
                    )?;
                    lifetime.validate_policy(&policy)?;
                    anyhow::ensure!(
                        table.reader_policy() == Some(&policy),
                        "native and owned reader policy mismatch"
                    );
                    Ok::<_, anyhow::Error>(Some(Arc::new(loaded)))
                } else {
                    Ok(None)
                }
            })?
        } else {
            None
        };
        Ok(owned_table)
    }

    fn capture_native(
        &self,
        name: &str,
        lifetime: &Arc<crate::read_lifetime::ReadLifetime>,
        timeout: std::time::Duration,
        override_provider: Option<Arc<dyn TableProvider>>,
        sink: Option<&Arc<crate::iceberg_sink::IcebergSink>>,
    ) -> anyhow::Result<Option<NativeAdmittedTable>> {
        let mutable = override_provider.as_ref().and_then(|provider| {
            provider
                .downcast_ref::<crate::ingestion::mutable_table_provider::MutableTableProvider>()
        });
        // Capacity admission precedes all publication/storage locks.
        let prefix = mutable
            .map(|provider| {
                provider.prepare_native_append_prefix(
                    &self.catalog,
                    name,
                    self.bitmap_registry.as_ref(),
                    sink.is_none(),
                )
            })
            .transpose()?
            .flatten();
        let prepared = mutable
            .map(|provider| provider.prepare_native_publication(prefix))
            .transpose()?;
        let fence = mutable.map(crate::ingestion::mutable_table_provider::MutableTableProvider::publication_fence_handle);
        let publication = fence
            .as_ref()
            .map(|fence| {
                fence.try_lock().map_err(|error| match error {
                    std::sync::TryLockError::WouldBlock => anyhow::Error::new(
                        crate::query_exec::publication_conflict("native publication busy"),
                    ),
                    std::sync::TryLockError::Poisoned(error) => {
                        anyhow::anyhow!("publication fence poisoned: {error}")
                    }
                })
            })
            .transpose()?;
        let manager = mutable
            .map(|provider| provider.admission_manager(name))
            .transpose()?
            .flatten();
        let upsert = manager
            .as_ref()
            .map(|manager| {
                manager
                    .lock()
                    .map_err(|error| anyhow::anyhow!("upsert manager lock poisoned: {error}"))
            })
            .transpose()?;
        lifetime.check()?;
        let catalog = self
            .catalog
            .read()
            .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?;
        catalog.ensure_publication_ready()?;
        let Some(mut table) = catalog.get_table(name).cloned() else {
            return Ok(None);
        };
        if table.upsert_config().is_some() && mutable.is_some() {
            anyhow::ensure!(
                manager.is_some(),
                "native upsert admission requires its shared publication manager"
            );
        }
        if let Some(policy) = table.reader_policy() {
            policy.validate_timeout(timeout)?;
            if !lifetime.is_managed() {
                return Err(crate::read_lifetime::ReadLifetimeError::MissingLifetime.into());
            }
            lifetime.validate_policy(policy)?;
        }
        let hot_batches =
            Self::capture_published_hot(mutable, prepared, name, &mut table, catalog.data_dir())?;
        let gate = sink.as_ref().map(|sink| sink.maintenance_gate());
        let maintenance = gate
            .as_ref()
            .map(|gate| {
                gate.try_lock().map_err(|_| {
                    anyhow::Error::new(crate::query_exec::publication_conflict(
                        "owned publication busy",
                    ))
                })
            })
            .transpose()?;
        lifetime.check()?;
        let mut view = self.capture_pinned_native(NativeCapture {
            name,
            table: &table,
            data_dir: catalog.data_dir(),
            lifetime,
            override_provider,
            pins: HashMap::new(),
            hot_batches,
        })?;
        drop(upsert);
        drop(publication);
        view.owned_table = Self::load_matching_owned(name, &table, lifetime, sink)?;
        drop(maintenance);
        drop(catalog);
        lifetime.check()?;
        Ok(Some(view))
    }

    fn capture_pinned_native(
        &self,
        mut capture: NativeCapture<'_>,
    ) -> anyhow::Result<NativeAdmittedTable> {
        let paths: Vec<_> = capture
            .table
            .segments()
            .iter()
            .filter_map(|segment| {
                segment.local_parquet_path(
                    &capture
                        .data_dir
                        .join("tables")
                        .join(capture.name)
                        .join(&segment.id),
                )
            })
            .collect();
        let (_, view) = crate::file_lifetime::acquire_local_snapshots(&paths, |leases| {
            capture.lifetime.check()?;
            capture.pins = paths
                .iter()
                .cloned()
                .zip(leases.iter().map(Arc::clone))
                .collect();
            self.capture_native_contents(capture)
        })?;
        Ok(view)
    }

    fn capture_published_hot(
        mutable: Option<&crate::ingestion::mutable_table_provider::MutableTableProvider>,
        prepared: Option<crate::ingestion::mutable_table_provider::PreparedNativePublication>,
        name: &str,
        table: &mut crate::catalog::TableMetadata,
        data_dir: &std::path::Path,
    ) -> anyhow::Result<Vec<datafusion::arrow::record_batch::RecordBatch>> {
        if let (Some(mutable), Some((sources, prepared, prefix))) = (mutable, prepared) {
            let published = mutable.validate_native_publication_unfenced(
                &sources,
                &prepared,
                table,
                prefix.as_ref(),
            )?;
            let mut filtered = Catalog::empty(data_dir);
            filtered.insert_table_snapshot(name.to_owned(), table.clone())?;
            for segment in table.segments() {
                if !published.contains(&segment.id) {
                    filtered.remove_segment(name, &segment.id)?;
                }
            }
            *table = filtered
                .get_table(name)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("captured native table disappeared"))?;
            Ok(prepared
                .into_iter()
                .flat_map(|(_, batches)| batches)
                .collect())
        } else {
            Ok(Vec::new())
        }
    }

    fn capture_native_contents(
        &self,
        capture: NativeCapture<'_>,
    ) -> anyhow::Result<NativeAdmittedTable> {
        use anyhow::Context as _;
        let NativeCapture {
            name,
            table,
            data_dir,
            lifetime,
            override_provider,
            pins,
            hot_batches,
        } = capture;
        let bitmaps = self.capture_bitmaps(name, table, data_dir, lifetime)?;
        let mut snapshot = Catalog::empty(data_dir);
        snapshot.insert_table_snapshot(name.to_owned(), table.clone())?;
        let snapshot = Arc::new(RwLock::new(snapshot));
        let admitted_storage = Self {
            catalog: Arc::clone(&snapshot),
            overrides: RwLock::new(HashMap::new()),
            inverted_cache: Arc::clone(&self.inverted_cache),
            bloom_cache: Arc::clone(&self.bloom_cache),
            range_cache: self.range_cache.as_ref().map(Arc::clone),
            parquet_metadata_cache: Arc::clone(&self.parquet_metadata_cache),
            object_store_config: self.object_store_config.as_ref().map(Arc::clone),
            recovery_registry: None,
            bitmap_registry: Some(Arc::clone(&bitmaps)),
            frozen_validity: true,
            admission_leases: pins.clone(),
            admission_lifetime: Some(Arc::clone(lifetime)),
        };
        let immutable = admitted_storage
            .build_native_table(name)?
            .context("captured native table disappeared")?;
        let has_mutable_override = override_provider.as_ref().is_some_and(|provider| {
            provider
                .downcast_ref::<crate::ingestion::mutable_table_provider::MutableTableProvider>()
                .is_some()
        });
        let admitted_hot_batches = override_provider
            .as_ref()
            .filter(|_| has_mutable_override)
            .map(|provider| (provider.schema(), Arc::new(hot_batches.clone())));
        let provider = if let Some(provider) = override_provider {
            if let Some(mutable) = provider
                .downcast_ref::<crate::ingestion::mutable_table_provider::MutableTableProvider>(
            ) {
                mutable.admit_with_immutable(immutable, hot_batches)?
            } else {
                anyhow::ensure!(
                    table.reader_policy().is_none()
                        || provider
                            .downcast_ref::<datafusion::datasource::MemTable>()
                            .is_some(),
                    "managed native override does not support immutable admission"
                );
                provider
            }
        } else {
            immutable
        };
        let provider = Arc::new(BoundNativeProvider {
            metadata: table.clone(),
            inner: provider,
            lifetime: Arc::clone(lifetime),
        });
        lifetime.check()?;
        Ok(NativeAdmittedTable {
            hot_batches: admitted_hot_batches,
            owned_table: None,
            catalog: snapshot,
            bitmaps,
            provider,
            segment_cache: Arc::new(RwLock::new(HashMap::new())),
            has_mutable_override,
            local_leases: pins,
        })
    }

    fn capture_bitmaps(
        &self,
        name: &str,
        table: &crate::catalog::TableMetadata,
        data_dir: &std::path::Path,
        lifetime: &crate::read_lifetime::ReadLifetime,
    ) -> anyhow::Result<crate::bitmap_registry::BitmapRegistry> {
        let bitmaps = crate::bitmap_registry::new_bitmap_registry();
        for segment in table.segments() {
            lifetime.check()?;
            let live = if let Some(registry) = &self.bitmap_registry {
                let registry = registry
                    .read()
                    .map_err(|error| anyhow::anyhow!("bitmap registry poisoned: {error}"))?;
                registry
                    .get(name)
                    .and_then(|entries| entries.get(&segment.id))
                    .cloned()
            } else {
                None
            };
            let bitmap = match live {
                Some(bitmap) => Some(
                    bitmap
                        .read()
                        .map_err(|error| anyhow::anyhow!("validity bitmap poisoned: {error}"))?
                        .clone(),
                ),
                None => ParquetSegment::load_bitmap(
                    &data_dir.join("tables").join(name).join(&segment.id),
                )?,
            };
            if let Some(bitmap) = bitmap {
                crate::bitmap_registry::register_bitmap(&bitmaps, name, &segment.id, bitmap)?;
            } else {
                // Every upsert segment gets its initial validity on disk before
                // it is published; without it, superseded rows would read as live.
                anyhow::ensure!(
                    table.upsert_config().is_none(),
                    "committed native segment '{}' has missing validity",
                    segment.id
                );
            }
        }
        lifetime.check()?;
        Ok(bitmaps)
    }

    /// Attach the per-segment upsert validity-bitmap registry so the native scan
    /// path excludes dead rows (single-copy step 4.4). When unset, the disk
    /// fallback (`valid_docs.bitmap`) is used; append-only tables have neither.
    #[must_use]
    pub fn with_bitmap_registry(
        mut self,
        registry: crate::bitmap_registry::BitmapRegistry,
    ) -> Self {
        self.bitmap_registry = Some(registry);
        self
    }

    /// Resolve a segment's validity bitmap: in-memory registry first (live upsert
    /// invalidations), else the local `valid_docs.bitmap`. `None` ⇒ all rows valid.
    ///
    /// Delegates to [`crate::bitmap_registry::resolve_validity`] so this path and
    /// the streaming `MutableTableProvider` override resolve validity identically
    /// (FLA-127 — the override previously ignored the registry and served physical
    /// counts).
    fn validity_bitmap(
        &self,
        table_name: &str,
        segment_id: &str,
        segment_dir: &std::path::Path,
    ) -> Option<Arc<RwLock<roaring::RoaringBitmap>>> {
        if self.frozen_validity {
            return self.bitmap_registry.as_ref().and_then(|registry| {
                crate::bitmap_registry::get_bitmap(registry, table_name, segment_id)
            });
        }
        crate::bitmap_registry::resolve_validity(
            self.bitmap_registry.as_ref(),
            table_name,
            segment_id,
            segment_dir,
        )
    }

    /// Attach a per-table recovery registry so the query path gates queries
    /// against not-yet-recovered upsert tables with a clear error (FLA-121).
    #[must_use]
    pub fn with_recovery_registry(mut self, registry: RecoveryRegistry) -> Self {
        self.recovery_registry = Some(registry);
        self
    }

    /// Attach an S3 object storage config so S3-backed segments served via the
    /// `DataFusion` scan path stream their Parquet from object storage.
    #[must_use]
    pub fn with_object_store_config(
        mut self,
        config: Option<Arc<crate::object_storage::ObjectStorageConfig>>,
    ) -> Self {
        self.object_store_config = config;
        self
    }
}

#[async_trait]
impl SchemaProvider for OlapSchema {
    fn table_names(&self) -> Vec<String> {
        let mut names: Vec<String> = match self.catalog.read() {
            Ok(catalog) => catalog
                .list_tables()
                .into_iter()
                .map(String::from)
                .collect(),
            Err(e) => {
                eprintln!("BUG: catalog RwLock poisoned in table_names(): {e}");
                Vec::new()
            }
        };

        // Merge in any override names not already present from the catalog.
        if let Ok(overrides) = self.overrides.read() {
            for key in overrides.keys() {
                if !names.contains(key) {
                    names.push(key.clone());
                }
            }
        }

        names
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        // Recovery gate (FLA-121): an upsert table whose PK-index rebuild has
        // not finished must NOT serve a query — without the rebuilt index the
        // dead-row dedup is incomplete, so the result would be silently wrong.
        // Reject with a clear, retryable error. The read is non-blocking and
        // holds the lock only long enough to copy one entry, so a query can
        // never wedge behind the recovery writer. Absent / Ready / Failed tables
        // proceed as normal (append/config-less tables are seeded Ready).
        if let Some(ref registry) = self.recovery_registry
            && crate::health::status_nonblocking(registry, name) == Some(RecoveryStatus::Recovering)
        {
            return Err(DataFusionError::Plan(format!(
                "table '{name}' is recovering; retry shortly"
            )));
        }

        // Check overrides first — an explicitly registered provider (e.g. a
        // MutableTableProvider during streaming ingestion) takes precedence
        // over the catalog-backed SegmentTable.
        if let Ok(overrides) = self.overrides.read()
            && let Some(provider) = overrides.get(name)
        {
            return Ok(Some(Arc::clone(provider)));
        }

        let storage = Self {
            catalog: Arc::clone(&self.catalog),
            overrides: RwLock::new(HashMap::new()),
            inverted_cache: Arc::clone(&self.inverted_cache),
            bloom_cache: Arc::clone(&self.bloom_cache),
            range_cache: self.range_cache.as_ref().map(Arc::clone),
            parquet_metadata_cache: Arc::clone(&self.parquet_metadata_cache),
            object_store_config: self.object_store_config.as_ref().map(Arc::clone),
            recovery_registry: None,
            bitmap_registry: self.bitmap_registry.as_ref().map(Arc::clone),
            frozen_validity: self.frozen_validity,
            admission_leases: self.admission_leases.clone(),
            admission_lifetime: self.admission_lifetime.as_ref().map(Arc::clone),
        };
        let name = name.to_owned();
        tokio::task::spawn_blocking(move || storage.build_native_table(&name))
            .await
            .map_err(|error| {
                DataFusionError::Execution(format!("native provider construction failed: {error}"))
            })?
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> datafusion::common::Result<Option<Arc<dyn TableProvider>>> {
        let mut overrides = self
            .overrides
            .write()
            .map_err(|e| DataFusionError::Internal(format!("overrides lock poisoned: {e}")))?;
        Ok(overrides.insert(name, table))
    }

    fn deregister_table(
        &self,
        name: &str,
    ) -> datafusion::common::Result<Option<Arc<dyn TableProvider>>> {
        let mut overrides = self
            .overrides
            .write()
            .map_err(|e| DataFusionError::Internal(format!("overrides lock poisoned: {e}")))?;
        Ok(overrides.remove(name))
    }

    fn table_exist(&self, name: &str) -> bool {
        // Check overrides first.
        if let Ok(overrides) = self.overrides.read()
            && overrides.contains_key(name)
        {
            return true;
        }

        match self.catalog.read() {
            Ok(catalog) => catalog.get_table(name).is_some(),
            Err(e) => {
                eprintln!("BUG: catalog RwLock poisoned in table_exist(): {e}");
                false
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

impl OlapSchema {
    fn build_native_table(
        &self,
        name: &str,
    ) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        let catalog = self
            .catalog
            .read()
            .map_err(|e| DataFusionError::Internal(format!("catalog lock poisoned: {e}")))?;

        catalog
            .ensure_publication_ready()
            .map_err(|error| DataFusionError::External(error.into()))?;
        let Some(table_meta) = catalog.get_table(name) else {
            return Ok(None);
        };

        let data_dir = catalog.data_dir().to_path_buf();
        let segments_meta = table_meta.segments().to_vec();
        let schema = Arc::clone(table_meta.schema());
        // Capture the indexed-column sets so can_prune() can gate inverted/bloom
        // index-file loads on column membership (FLA-119).
        let inverted_columns = table_meta
            .inverted_index_columns()
            .map(Arc::<[String]>::from);
        let bloom_columns = Arc::<[String]>::from(table_meta.bloom_filter_column_names());
        // Build the per-table index overlay from catalog ground truth so segment
        // index resolution routes through the shared catalog seam (FLA Phase 1).
        let index_catalog: Arc<dyn crate::index_catalog::IndexCatalog> = Arc::new(
            crate::index_catalog::ManifestIndexCatalog::from_table(name, table_meta),
        );

        // Build ParquetSegments with shared inverted and bloom caches.
        // Star-tree is not used via the SegmentTable path (the star-tree
        // optimizer handles that), so pass a zero-budget dummy cache.
        let segments: Vec<Arc<ParquetSegment>> = segments_meta
            .iter()
            .map(|seg| {
                if let Some(lifetime) = &self.admission_lifetime {
                    lifetime.check()?;
                }
                let seg_dir = data_dir.join("tables").join(name).join(&seg.id);
                // Upsert validity bitmap (single-copy step 4.4): so the native
                // scan excludes dead rows even for a bare `SELECT *`.
                let valid_doc_ids = self.validity_bitmap(name, &seg.id, &seg_dir);
                let ps = ParquetSegment::with_index_cache_and_location(
                    seg_dir.clone(),
                    Arc::clone(&schema),
                    None,
                    valid_doc_ids,
                    seg.row_count,
                    Arc::new(StarTreeIndexCache::new(0)),
                    Some(Arc::clone(&self.inverted_cache)),
                    Some(Arc::clone(&self.bloom_cache)),
                    self.range_cache.as_ref().map(Arc::clone),
                    seg.parquet_location.clone(),
                    seg.size_bytes,
                );
                // S3-backed segments need the store config so the scan path can
                // fetch the Parquet into the read-through cache.
                let ps = if seg
                    .parquet_location
                    .as_deref()
                    .is_some_and(|location| location.starts_with("s3://"))
                {
                    if let Some(ref osc) = self.object_store_config {
                        ps.with_object_store_config(Arc::clone(osc))
                    } else {
                        ps
                    }
                } else {
                    ps
                };
                let ps = if let Some(lease) = seg
                    .local_parquet_path(&seg_dir)
                    .as_ref()
                    .and_then(|path| self.admission_leases.get(path))
                {
                    ps.with_admission_lease(Arc::clone(lease))
                } else {
                    ps
                };
                let ps = ps.with_metadata_cache(Arc::clone(&self.parquet_metadata_cache));
                let ps = ps
                    .with_index_columns(inverted_columns.clone(), Some(Arc::clone(&bloom_columns)));
                let ps = ps.with_index_catalog(Arc::clone(&index_catalog), name);
                if let Some(lifetime) = &self.admission_lifetime {
                    lifetime.check()?;
                }
                Ok(Arc::new(ps))
            })
            .collect::<Result<Vec<_>, DataFusionError>>()?;
        let policy = table_meta.reader_policy().cloned();
        drop(catalog);
        let provider =
            SegmentTable::new(schema, segments, Arc::clone(&self.parquet_metadata_cache));
        let provider = if let Some(policy) = policy {
            provider.with_reader_policy(policy)
        } else {
            provider
        };
        let provider = if let Some(lifetime) = &self.admission_lifetime {
            provider.with_admitted_lifetime(Arc::clone(lifetime))
        } else {
            provider
        };
        Ok(Some(Arc::new(provider)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::SegmentMetadata;
    use crate::index_cache::{BloomFilterCache, InvertedIndexCache};
    use crate::parquet_metadata_cache::ParquetMetadataCache;
    use crate::segment::write_segment;
    use chrono::{TimeZone, Utc};
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::prelude::SessionContext;
    use std::path::PathBuf;
    use tempfile::TempDir;

    /// Default inverted index cache for tests (256 MB budget).
    fn test_inverted_cache() -> Arc<InvertedIndexCache> {
        Arc::new(InvertedIndexCache::new(256 * 1024 * 1024))
    }

    /// Default bloom filter cache for tests (64 MB budget).
    fn test_bloom_cache() -> Arc<BloomFilterCache> {
        Arc::new(BloomFilterCache::new(64 * 1024 * 1024))
    }

    fn no_cache() -> Arc<ParquetMetadataCache> {
        Arc::new(ParquetMetadataCache::new(0))
    }

    /// Helper: create a simple Arrow schema for testing.
    fn test_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("amount", DataType::Float64, false),
        ]))
    }

    /// Helper: create a `SegmentMetadata` for testing.
    fn test_segment(id: &str) -> SegmentMetadata {
        SegmentMetadata {
            id: id.to_owned(),
            row_count: 1000,
            size_bytes: 50_000,
            created_at: Utc.with_ymd_and_hms(2026, 5, 28, 10, 30, 0).unwrap(),
            index_config_hash: None,
            index_size_bytes: None,
            indexed_at: None,
            inverted_index_hash: None,
            bloom_filter_hash: None,
            range_index_hash: None,
            parquet_location: None,
        }
    }

    /// Helper: write a CSV file to the given directory.
    fn write_csv(dir: &std::path::Path, name: &str, content: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, content).expect("failed to write CSV file");
        path
    }

    #[tokio::test]
    async fn native_admission_keeps_original_generation_and_bitmap() {
        let directory = TempDir::new().unwrap();
        let csv = write_csv(directory.path(), "rows.csv", "id\n1\n2\n");
        let (arrow_schema, metadata) = write_segment(
            &csv,
            "items",
            directory.path(),
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        let source = directory
            .path()
            .join("tables")
            .join("items")
            .join(&metadata.id)
            .join("data.parquet");
        let mut catalog = Catalog::load(directory.path()).unwrap();
        catalog.create_table("items", arrow_schema).unwrap();
        catalog.add_segment("items", metadata.clone()).unwrap();
        let policy =
            crate::read_lifetime::ReaderPolicy::production_defaults("native-admission-test".into())
                .unwrap();
        catalog.set_reader_policy(&policy).unwrap();
        let catalog = Arc::new(RwLock::new(catalog));
        let registry = crate::bitmap_registry::new_bitmap_registry();
        crate::bitmap_registry::register_bitmap(
            &registry,
            "items",
            &metadata.id,
            roaring::RoaringBitmap::from_iter([0]),
        )
        .unwrap();
        let schema = OlapSchema::new(
            Arc::clone(&catalog),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        )
        .with_bitmap_registry(Arc::clone(&registry));
        let token =
            crate::read_lifetime::ReadLifetime::new(std::time::Duration::from_secs(30)).unwrap();
        let admitted = schema
            .admit_native(
                "items",
                Arc::clone(&token),
                std::time::Duration::from_secs(30),
            )
            .await
            .unwrap()
            .unwrap();
        let live = crate::bitmap_registry::get_bitmap(&registry, "items", &metadata.id).unwrap();
        *live.write().unwrap() = roaring::RoaringBitmap::from_iter([1]);
        {
            let mut writer = catalog.write().unwrap();
            crate::file_lifetime::with_local_mutation(|| {
                writer.remove_segment("items", &metadata.id)?;
                std::fs::remove_file(&source)?;
                Ok(())
            })
            .unwrap();
        }
        assert_eq!(
            admitted
                .catalog
                .read()
                .unwrap()
                .get_table("items")
                .unwrap()
                .segments()
                .len(),
            1
        );
        assert_eq!(
            crate::bitmap_registry::get_bitmap(&admitted.bitmaps, "items", &metadata.id)
                .unwrap()
                .read()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![0]
        );
        assert_eq!(admitted.local_leases.len(), 1);
        let ctx =
            SessionContext::new_with_config(crate::default_session_config().with_extension(token));
        ctx.register_table("items", admitted.provider).unwrap();
        let rows = ctx
            .sql("SELECT id FROM items ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            rows.iter()
                .map(datafusion::arrow::record_batch::RecordBatch::num_rows)
                .sum::<usize>(),
            1
        );
        assert_eq!(
            rows[0]
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .unwrap()
                .value(0),
            1
        );
    }

    fn append_prefix_batch(
        schema: &SchemaRef,
        ids: &[i64],
    ) -> datafusion::arrow::array::RecordBatch {
        use datafusion::arrow::array::{Int64Array, ListBuilder, StringArray, StringBuilder};
        let mut lists = ListBuilder::new(StringBuilder::new());
        let mut cities = Vec::new();
        for id in ids {
            cities.push(match id {
                0 => Some("SEA"),
                1 => Some("NY"),
                2 => None,
                3 => Some("LA"),
                _ => Some("suffix"),
            });
            match id {
                0 => {
                    lists.values().append_value("cold");
                    lists.append(true);
                }
                1 => {
                    lists.values().append_value("alpha");
                    lists.values().append_null();
                    lists.append(true);
                }
                2 => lists.append(false),
                3 => lists.append(true),
                _ => {
                    lists.values().append_value("tail");
                    lists.append(true);
                }
            }
        }
        datafusion::arrow::array::RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(cities)),
                Arc::new(lists.finish()),
            ],
        )
        .unwrap()
    }

    type AppendPrefixRow = (i64, Option<String>, Option<Vec<Option<String>>>);
    async fn append_prefix_rows(ctx: &SessionContext) -> Vec<AppendPrefixRow> {
        let rows = ctx
            .sql("SELECT id, city, tags FROM items ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        use datafusion::arrow::array::{Array, Int64Array, ListArray, StringArray};
        let mut actual = Vec::new();
        for batch in rows {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let cities = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let tags = batch
                .column(2)
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            for row in 0..batch.num_rows() {
                let values = if tags.is_null(row) {
                    None
                } else {
                    Some(
                        tags.value(row)
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .unwrap()
                            .iter()
                            .map(|v| v.map(str::to_owned))
                            .collect::<Vec<_>>(),
                    )
                };
                actual.push((
                    ids.value(row),
                    cities.is_valid(row).then(|| cities.value(row).to_owned()),
                    values,
                ));
            }
        }
        actual
    }

    #[tokio::test]
    async fn native_append_prefix_finishes_when_writer_mutates_after_every_preparation() {
        use crate::memory_budget::{Group, MemoryBudgets};
        use crate::memory_config::{
            DefaultCap, NodeEnvelope, Registration, RegistrationState, ResolveInput, RuntimeRole,
            ValueSources, resolve_profile,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};
        let limit = 32 * 1024 * 1024;
        let profile = resolve_profile(&ResolveInput {
            envelope: NodeEnvelope {
                explicit: ValueSources::fixed(limit * 6),
                ..NodeEnvelope::default()
            },
            headroom: ValueSources::fixed(0),
            role: RuntimeRole::Writer,
            registrations: std::array::from_fn(|i| {
                Some(Registration {
                    group: Group::ALL[i],
                    state: RegistrationState::Managed {
                        default: Some(DefaultCap::Fixed(limit)),
                        minimum: 1,
                    },
                })
            }),
            overrides: std::array::from_fn(|_| ValueSources::default()),
        })
        .unwrap();
        let budgets = MemoryBudgets::new(&profile);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("city", DataType::Utf8, true),
            Field::new(
                "tags",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ),
        ]));
        let directory = TempDir::new().unwrap();
        let cold_dir = directory.path().join("tables/items/cold");
        std::fs::create_dir_all(&cold_dir).unwrap();
        let cold_file = cold_dir.join("data.parquet");
        let mut writer = parquet::arrow::ArrowWriter::try_new(
            std::fs::File::create(&cold_file).unwrap(),
            schema.clone(),
            None,
        )
        .unwrap();
        writer.write(&append_prefix_batch(&schema, &[0])).unwrap();
        writer.close().unwrap();
        let mut metadata = test_segment("cold");
        metadata.row_count = 1;
        metadata.size_bytes = cold_file.metadata().unwrap().len();
        let mut catalog = Catalog::load(directory.path()).unwrap();
        catalog.create_table("items", schema.clone()).unwrap();
        catalog.add_segment("items", metadata).unwrap();
        catalog
            .create_table_with_config(
                "profiles",
                schema.clone(),
                None,
                Some(crate::upsert::UpsertConfig {
                    mode: crate::upsert::UpsertMode::Full,
                    primary_key_columns: vec!["id".into()],
                    comparison_column: None,
                    max_entries: None,
                }),
            )
            .unwrap();
        let catalog = Arc::new(RwLock::new(catalog));
        let registry = crate::bitmap_registry::new_bitmap_registry();
        // Production always has this global registry, including unrelated upserts.
        crate::bitmap_registry::register_bitmap(
            &registry,
            "profiles",
            "profile-cold",
            roaring::RoaringBitmap::from_iter([0]),
        )
        .unwrap();
        let native = OlapSchema::new(
            catalog.clone(),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        )
        .with_bitmap_registry(registry);
        let source = Arc::new(
            crate::ingestion::mutable_segment::MutableSegment::new_managed(
                schema.clone(),
                0,
                0,
                budgets.budget(Group::Ingestion).unwrap(),
                false,
            )
            .unwrap(),
        );
        source
            .append(append_prefix_batch(&schema, &[1, 2, 3]), 3)
            .unwrap();
        let immutable = native.build_native_table("items").unwrap().unwrap();
        let provider = Arc::new(
            crate::ingestion::mutable_table_provider::MutableTableProvider::new(
                schema.clone(),
                immutable,
                Arc::new(RwLock::new(vec![source.clone()])),
                no_cache(),
            )
            .unwrap(),
        );
        native
            .register_table("items".into(), provider.clone())
            .unwrap();
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<()>(1);
        let appended = Arc::new(AtomicUsize::new(0));
        let writer_source = source.clone();
        let writer_count = appended.clone();
        let writer_schema = schema.clone();
        let writer_catalog = catalog.clone();
        let writer = std::thread::spawn(move || {
            while ready_rx.recv().is_ok() {
                let id = 4 + i64::try_from(writer_count.fetch_add(1, Ordering::SeqCst)).unwrap();
                writer_source
                    .append(append_prefix_batch(&writer_schema, &[id]), id)
                    .unwrap();
                writer_catalog
                    .write()
                    .unwrap()
                    .clear_ingestion_config("profiles")
                    .unwrap();
                done_tx.send(()).unwrap();
            }
        });
        let done_rx = std::sync::Mutex::new(done_rx);
        source.set_preparation_hook(Some(Arc::new(move || {
            ready_tx.send(()).unwrap();
            done_rx
                .lock()
                .unwrap()
                .recv_timeout(std::time::Duration::from_secs(2))
                .unwrap();
        })));
        let token =
            crate::read_lifetime::ReadLifetime::new(std::time::Duration::from_secs(10)).unwrap();
        let captured = native
            .admit_native("items", token.clone(), std::time::Duration::from_secs(10))
            .await;
        source.set_preparation_hook(None);
        writer.join().unwrap();
        let view = captured.unwrap().unwrap();
        assert_eq!(
            provider.append_prefix_selections(),
            1,
            "typed append-prefix admission was not selected"
        );
        assert_eq!(
            appended.load(Ordering::SeqCst),
            1,
            "a copied append prefix must not need an idle writer"
        );
        assert_eq!(view.local_leases.len(), 1);
        let ctx =
            SessionContext::new_with_config(crate::default_session_config().with_extension(token));
        ctx.register_table("items", view.provider).unwrap();
        let initial = vec![
            (0, Some("SEA".into()), Some(vec![Some("cold".into())])),
            (1, Some("NY".into()), Some(vec![Some("alpha".into()), None])),
            (2, None, None),
            (3, Some("LA".into()), Some(vec![])),
        ];
        assert_eq!(append_prefix_rows(&ctx).await, initial);
        let fresh_token =
            crate::read_lifetime::ReadLifetime::new(std::time::Duration::from_secs(10)).unwrap();
        let fresh_view = native
            .admit_native(
                "items",
                fresh_token.clone(),
                std::time::Duration::from_secs(10),
            )
            .await
            .unwrap()
            .unwrap();
        let fresh = SessionContext::new_with_config(
            crate::default_session_config().with_extension(fresh_token),
        );
        fresh.register_table("items", fresh_view.provider).unwrap();
        let mut expected_fresh = initial.clone();
        expected_fresh.push((4, Some("suffix".into()), Some(vec![Some("tail".into())])));
        assert_eq!(append_prefix_rows(&fresh).await, expected_fresh);
        assert_eq!(provider.append_prefix_selections(), 2);
        assert_eq!(
            append_prefix_rows(&ctx).await,
            initial,
            "later appends/fresh admission must not change an older owned snapshot"
        );
    }

    #[tokio::test]
    async fn native_admission_rejects_stale_same_id_published_storage() {
        let directory = TempDir::new().unwrap();
        let csv = write_csv(directory.path(), "rows.csv", "id\n1\n2\n");
        let (schema, metadata) = write_segment(
            &csv,
            "items",
            directory.path(),
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        let mut catalog = Catalog::load(directory.path()).unwrap();
        catalog.create_table("items", Arc::clone(&schema)).unwrap();
        catalog.add_segment("items", metadata.clone()).unwrap();
        let native = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        );
        let immutable = native.build_native_table("items").unwrap().unwrap();
        let mutable = Arc::new(
            crate::ingestion::mutable_table_provider::MutableTableProvider::new(
                schema,
                immutable,
                Arc::new(RwLock::new(vec![])),
                no_cache(),
            )
            .unwrap(),
        );
        native
            .register_table("items".into(), mutable.clone())
            .unwrap();
        let token =
            crate::read_lifetime::ReadLifetime::new(std::time::Duration::from_secs(30)).unwrap();
        let view = native
            .admit_native(
                "items",
                Arc::clone(&token),
                std::time::Duration::from_secs(30),
            )
            .await
            .unwrap()
            .unwrap();
        let bound = view.provider.downcast_ref::<BoundNativeProvider>().unwrap();
        assert!(Arc::ptr_eq(&bound.lifetime, &token));
        let mut replacement = metadata.clone();
        replacement.parquet_location = Some("s3://new-generation/items/data.parquet".into());
        {
            let mut catalog = native.catalog.write().unwrap();
            catalog.remove_segment("items", &metadata.id).unwrap();
            catalog.add_segment("items", replacement).unwrap();
        }
        let error = native
            .capture_native(
                "items",
                &token,
                std::time::Duration::from_secs(30),
                Some(mutable),
                None,
            )
            .err()
            .unwrap();
        assert!(error.downcast_ref::<DataFusionError>().is_some());
        assert!(
            error
                .to_string()
                .contains("published immutable generation differs")
        );
        let context =
            SessionContext::new_with_config(crate::default_session_config().with_extension(token));
        context.register_table("items", view.provider).unwrap();
        let batches = context
            .sql("SELECT id FROM items")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            batches
                .iter()
                .map(datafusion::arrow::record_batch::RecordBatch::num_rows)
                .sum::<usize>(),
            2
        );
    }

    #[tokio::test]
    async fn native_admission_excludes_staged_catalog_segment_without_hiding_hot_rows() {
        let directory = TempDir::new().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let hot = Arc::new(crate::ingestion::mutable_segment::MutableSegment::new(
            Arc::clone(&schema),
            0,
            0,
        ));
        hot.append(
            datafusion::arrow::record_batch::RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(datafusion::arrow::array::Int64Array::from(vec![
                    1, 2,
                ]))],
            )
            .unwrap(),
            2,
        )
        .unwrap();
        let mut catalog = Catalog::load(directory.path()).unwrap();
        catalog.create_table("items", Arc::clone(&schema)).unwrap();
        // Durable staging is not provider publication. Its offset must not hide hot rows.
        catalog
            .add_segment("items", test_segment("items__p0__o2"))
            .unwrap();
        let policy =
            crate::read_lifetime::ReaderPolicy::production_defaults("staged-admission".into())
                .unwrap();
        catalog.set_reader_policy(&policy).unwrap();
        let native = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        );
        let immutable = Arc::new(crate::table_provider::SegmentTable::new(
            Arc::clone(&schema),
            vec![],
            no_cache(),
        ));
        let mutable = Arc::new(
            crate::ingestion::mutable_table_provider::MutableTableProvider::new(
                schema,
                immutable,
                Arc::new(RwLock::new(vec![hot])),
                no_cache(),
            )
            .unwrap(),
        );
        native.register_table("items".into(), mutable).unwrap();
        let token =
            crate::read_lifetime::ReadLifetime::new(std::time::Duration::from_secs(30)).unwrap();
        let view = native
            .admit_native(
                "items",
                Arc::clone(&token),
                std::time::Duration::from_secs(30),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(
            view.catalog
                .read()
                .unwrap()
                .get_table("items")
                .unwrap()
                .segments()
                .is_empty()
        );
        let context = SessionContext::new_with_config(
            crate::default_session_config().with_extension(Arc::clone(&token)),
        );
        context.register_table("items", view.provider).unwrap();
        let batches = context
            .sql("SELECT id FROM items ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let values: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(values, vec![1, 2]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn native_capture_waits_for_atomic_hot_append_and_cold_invalidation() {
        let directory = TempDir::new().unwrap();
        let csv = write_csv(directory.path(), "old.csv", "id\n1\n");
        let (arrow_schema, metadata) = write_segment(
            &csv,
            "items",
            directory.path(),
            None,
            None,
            None,
            None,
            None,
            None,
        )
        .await
        .unwrap();
        let mut catalog = Catalog::load(directory.path()).unwrap();
        catalog
            .create_table("items", Arc::clone(&arrow_schema))
            .unwrap();
        catalog.add_segment("items", metadata.clone()).unwrap();
        let bitmaps = crate::bitmap_registry::new_bitmap_registry();
        crate::bitmap_registry::register_bitmap(
            &bitmaps,
            "items",
            &metadata.id,
            roaring::RoaringBitmap::from_iter([0]),
        )
        .unwrap();
        let hot = Arc::new(crate::ingestion::mutable_segment::MutableSegment::new(
            Arc::clone(&arrow_schema),
            0,
            0,
        ));
        let managers = crate::upsert::new_pk_index_registry();
        let manager = Arc::new(std::sync::Mutex::new(
            crate::upsert::manager::PartitionUpsertManager::new(vec!["id".into()]),
        ));
        managers
            .write()
            .unwrap()
            .insert("items".into(), Arc::clone(&manager));
        let native = Arc::new(
            OlapSchema::new(
                Arc::new(RwLock::new(catalog)),
                test_inverted_cache(),
                test_bloom_cache(),
                None,
                no_cache(),
            )
            .with_bitmap_registry(Arc::clone(&bitmaps)),
        );
        let cold = native.build_native_table("items").unwrap().unwrap();
        let mutable = Arc::new(
            crate::ingestion::mutable_table_provider::MutableTableProvider::new(
                Arc::clone(&arrow_schema),
                cold,
                Arc::new(RwLock::new(vec![Arc::clone(&hot)])),
                no_cache(),
            )
            .unwrap()
            .with_upsert_registry(managers),
        );
        let fence = mutable.publication_fence_handle();
        native.register_table("items".into(), mutable).unwrap();
        let live = crate::bitmap_registry::get_bitmap(&bitmaps, "items", &metadata.id).unwrap();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (publish_tx, publish_rx) = std::sync::mpsc::channel();
        let writer = std::thread::spawn(move || {
            let batch = datafusion::arrow::record_batch::RecordBatch::try_new(
                arrow_schema,
                vec![Arc::new(datafusion::arrow::array::Int64Array::from(vec![
                    1,
                ]))],
            )
            .unwrap();
            let prepared = hot.prepare_append(batch, 1).unwrap();
            let _fence = fence.lock().unwrap();
            let _publication = manager.lock().unwrap();
            hot.append_prepared_unfenced(prepared).unwrap();
            // Pause at the formerly visible hybrid: hot replacement exists,
            // but the old cold row has not been invalidated yet.
            entered_tx.send(()).unwrap();
            publish_rx.recv().unwrap();
            live.write().unwrap().clear();
        });
        entered_rx.recv().unwrap();
        let token =
            crate::read_lifetime::ReadLifetime::new(std::time::Duration::from_secs(30)).unwrap();
        let captured_native = Arc::clone(&native);
        let captured_token = Arc::clone(&token);
        let capture = tokio::spawn(async move {
            captured_native
                .admit_native("items", captured_token, std::time::Duration::from_secs(30))
                .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert!(
            !capture.is_finished(),
            "admission exposed the hybrid upsert boundary"
        );
        publish_tx.send(()).unwrap();
        writer.join().unwrap();
        let admitted = capture.await.unwrap().unwrap().unwrap();
        let ctx = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_extension(token),
        );
        ctx.register_table("items", admitted.provider).unwrap();
        let rows = ctx
            .sql("SELECT id FROM items")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            rows.iter()
                .map(datafusion::arrow::record_batch::RecordBatch::num_rows)
                .sum::<usize>(),
            1,
            "one visible PK after atomic publication"
        );
    }

    #[tokio::test]
    async fn native_policy_validates_original_timeout_not_caller_claim() {
        let directory = TempDir::new().unwrap();
        let mut catalog = Catalog::load(directory.path()).unwrap();
        catalog.create_table("items", test_schema()).unwrap();
        catalog
            .set_reader_policy(
                &crate::read_lifetime::ReaderPolicy::production_defaults(
                    "native-policy-test".into(),
                )
                .unwrap(),
            )
            .unwrap();
        let schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        );
        let oversized =
            crate::read_lifetime::ReadLifetime::new(std::time::Duration::from_secs(60)).unwrap();
        assert!(
            schema
                .admit_native("items", oversized, std::time::Duration::from_secs(5))
                .await
                .is_err()
        );
        let error = schema
            .admit_native(
                "items",
                crate::read_lifetime::ReadLifetime::unmanaged(),
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<crate::read_lifetime::ReadLifetimeError>(),
            Some(&crate::read_lifetime::ReadLifetimeError::MissingLifetime)
        );
    }

    #[test]
    fn table_names_empty_catalog() {
        let tmp = TempDir::new().expect("should create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("should load empty catalog");
        let schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        );

        assert!(
            schema.table_names().is_empty(),
            "empty catalog should have no table names"
        );
    }

    #[test]
    fn table_names_returns_all_tables() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("alpha", test_schema())
            .expect("should create table");
        catalog
            .create_table("beta", test_schema())
            .expect("should create table");

        let schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        );
        let mut names = schema.table_names();
        names.sort();
        assert_eq!(names, vec!["alpha", "beta"]);
    }

    #[test]
    fn table_exist_returns_true_for_existing_table() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("events", test_schema())
            .expect("should create table");

        let schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        );
        assert!(schema.table_exist("events"), "existing table should exist");
        assert!(
            !schema.table_exist("nonexistent"),
            "missing table should not exist"
        );
    }

    #[tokio::test]
    async fn table_returns_none_for_missing_table() {
        let tmp = TempDir::new().expect("should create temp dir");
        let catalog = Catalog::load(tmp.path()).expect("should load");
        let schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        );

        let result = schema
            .table("nonexistent")
            .await
            .expect("should not error for missing table");
        assert!(result.is_none(), "missing table should return None");
    }

    #[tokio::test]
    async fn table_returns_segment_table_for_existing_table() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("orders", test_schema())
            .expect("should create table");
        catalog
            .add_segment("orders", test_segment("seg001"))
            .expect("should add segment");

        let schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        );

        let result = schema
            .table("orders")
            .await
            .expect("should not error for existing table");
        assert!(
            result.is_some(),
            "existing table should return Some(TableProvider)"
        );

        let provider = result.expect("already checked is_some");
        assert_eq!(
            provider.schema(),
            test_schema(),
            "returned provider should have the table's schema"
        );
    }

    #[tokio::test]
    async fn table_error_when_recovering() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("orders", test_schema())
            .expect("should create table");
        catalog
            .add_segment("orders", test_segment("seg001"))
            .expect("should add segment");

        let registry = crate::health::new_recovery_registry();
        crate::health::mark(&registry, "orders", RecoveryStatus::Recovering)
            .expect("mark recovering");

        let schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        )
        .with_recovery_registry(registry);

        let err = schema
            .table("orders")
            .await
            .expect_err("recovering table must be gated with an error");
        assert!(
            err.to_string().contains("recovering"),
            "gate error should mention recovering, got: {err}"
        );
    }

    #[test]
    fn capture_bitmaps_rejects_an_upsert_segment_without_validity() {
        let tmp = TempDir::new().expect("temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("load");
        catalog
            .create_table_with_config(
                "upserts",
                test_schema(),
                None,
                Some(crate::upsert::UpsertConfig {
                    mode: crate::upsert::UpsertMode::Full,
                    primary_key_columns: vec!["id".to_owned()],
                    comparison_column: None,
                    max_entries: None,
                }),
            )
            .expect("create upsert table");
        catalog
            .add_segment("upserts", test_segment("seg001"))
            .expect("add segment");
        catalog
            .create_table("appends", test_schema())
            .expect("create append table");
        catalog
            .add_segment("appends", test_segment("seg002"))
            .expect("add segment");
        let schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        );
        let lifetime = crate::read_lifetime::ReadLifetime::unmanaged();
        let cat = schema.catalog.read().unwrap();

        let error = schema
            .capture_bitmaps(
                "upserts",
                cat.get_table("upserts").unwrap(),
                tmp.path(),
                &lifetime,
            )
            .expect_err("an upsert segment with no bitmap must not read as all-valid");
        assert!(error.to_string().contains("missing validity"), "{error}");

        // An append-only table has no validity by design.
        schema
            .capture_bitmaps(
                "appends",
                cat.get_table("appends").unwrap(),
                tmp.path(),
                &lifetime,
            )
            .expect("append-only segments need no bitmap");
    }

    #[tokio::test]
    async fn table_passes_through_when_failed_or_absent() {
        let tmp = TempDir::new().expect("should create temp dir");
        let mut catalog = Catalog::load(tmp.path()).expect("should load");
        catalog
            .create_table("failed_table", test_schema())
            .expect("should create table");
        catalog
            .add_segment("failed_table", test_segment("seg001"))
            .expect("should add segment");
        catalog
            .create_table("absent_table", test_schema())
            .expect("should create table");
        catalog
            .add_segment("absent_table", test_segment("seg002"))
            .expect("should add segment");

        // Only failed_table is marked (Failed); absent_table is left out of the
        // registry entirely — both must serve.
        let registry = crate::health::new_recovery_registry();
        crate::health::mark(&registry, "failed_table", RecoveryStatus::Failed)
            .expect("mark failed");

        let schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        )
        .with_recovery_registry(registry);

        let failed = schema
            .table("failed_table")
            .await
            .expect("failed table must not be gated");
        assert!(
            failed.is_some(),
            "a Failed table proceeds and returns its provider"
        );

        let absent = schema
            .table("absent_table")
            .await
            .expect("absent table must not be gated");
        assert!(
            absent.is_some(),
            "a table absent from the registry proceeds and returns its provider"
        );
    }

    #[tokio::test]
    async fn integration_register_olap_schema_and_query_table() {
        let tmp = TempDir::new().expect("should create temp dir");
        let data_dir = tmp.path().join("data");
        let csv_dir = tmp.path().join("csvs");
        std::fs::create_dir_all(&csv_dir).expect("should create csv dir");

        // Write two CSV files with the same schema.
        let csv1 = write_csv(
            &csv_dir,
            "batch1.csv",
            "city,country,population\nTokyo,Japan,13960000\nDelhi,India,11030000\n",
        );
        let csv2 = write_csv(
            &csv_dir,
            "batch2.csv",
            "city,country,population\nLondon,UK,8982000\nParis,France,2161000\nBerlin,Germany,3645000\n",
        );

        // Write segments to disk using the segment writer.
        let (schema, meta1) = write_segment(
            &csv1, "cities", &data_dir, None, None, None, None, None, None,
        )
        .await
        .expect("write_segment for batch1 should succeed");
        let (_schema2, meta2) = write_segment(
            &csv2, "cities", &data_dir, None, None, None, None, None, None,
        )
        .await
        .expect("write_segment for batch2 should succeed");

        // Build a catalog with the table and both segments.
        let mut catalog = Catalog::load(&data_dir).expect("should load catalog");
        catalog
            .create_table("cities", schema)
            .expect("should create table");
        catalog
            .add_segment("cities", meta1)
            .expect("should add segment 1");
        catalog
            .add_segment("cities", meta2)
            .expect("should add segment 2");

        // Create OlapSchema and register it with DataFusion as the "public" schema.
        let olap_schema = OlapSchema::new(
            Arc::new(RwLock::new(catalog)),
            test_inverted_cache(),
            test_bloom_cache(),
            None,
            no_cache(),
        );
        let ctx = SessionContext::new_with_config(crate::default_session_config());

        let catalog_provider = ctx
            .catalog("datafusion")
            .expect("default catalog should exist");
        catalog_provider
            .register_schema("public", Arc::new(olap_schema))
            .expect("should register schema");

        // Query: COUNT(*) should return 5 (2 + 3 rows from two segments).
        let df = ctx
            .sql("SELECT COUNT(*) AS cnt FROM cities")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        assert_eq!(results.len(), 1, "should have one result batch");
        let batch = &results[0];
        let count_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .expect("count column should be Int64");
        assert_eq!(
            count_col.value(0),
            5,
            "COUNT(*) should return 5 (2 + 3 rows from two segments)"
        );

        // Query: filter by country.
        let df = ctx
            .sql("SELECT city FROM cities WHERE country = 'Japan'")
            .await
            .expect("SQL query should succeed");
        let results = df.collect().await.expect("collect should succeed");

        let row_count: usize = results.iter().map(|b| b.num_rows()).sum();
        assert_eq!(row_count, 1, "only Tokyo should match country = 'Japan'");

        let city_col = results[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .expect("city column should be StringArray");
        assert_eq!(city_col.value(0), "Tokyo");
    }
}
