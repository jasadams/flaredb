//! Coordination of bounded execution. Storage providers receive the same token;
//! local operators never select or extend the execution deadline.
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::dataframe::DataFrame;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use datafusion::prelude::SessionContext;

use crate::read_lifetime::{LifetimeExec, ReadLifetime};

#[derive(Debug, Clone)]
pub struct QuerySettings {
    pub timeout: Duration,
    pub managed_gc: bool,
}

impl Default for QuerySettings {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(30),
            managed_gc: false,
        }
    }
}

#[derive(Default, Debug)]
pub struct NativeAdmittedViews {
    pub tables: tokio::sync::Mutex<
        std::collections::HashMap<String, Arc<crate::schema_provider::NativeAdmittedTable>>,
    >,
}

/// One token begins before catalog resolution and survives planning and streams.
pub struct ManagedQuery {
    pub ctx: SessionContext,
    pub lifetime: Arc<ReadLifetime>,
}

impl ManagedQuery {
    pub fn begin(
        ctx: &SessionContext,
        timeout: Option<Duration>,
    ) -> std::future::Ready<Result<Self>> {
        std::future::ready(Self::admit(ctx, timeout))
    }

    fn admit(ctx: &SessionContext, timeout: Option<Duration>) -> Result<Self> {
        let settings = ctx.state().config().get_extension::<QuerySettings>();
        let timeout = timeout
            .or_else(|| settings.as_ref().map(|s| s.timeout))
            .unwrap_or(Duration::from_secs(30));
        let lifetime = ReadLifetime::new(timeout)?;
        let state = ctx.state();
        let tables = Arc::new(AdmittedIcebergTables::default());
        let native = Arc::new(NativeAdmittedViews::default());
        let config = state
            .config()
            .clone()
            // Catalogs are supplied explicitly below. Recreating DataFusion's
            // default catalog would replace the admitted public schema.
            .with_create_default_catalog_and_schema(false)
            .with_extension(Arc::clone(&lifetime))
            .with_extension(Arc::clone(&tables))
            .with_extension(Arc::clone(&native));
        let catalogs = freeze_catalogs(&state, &lifetime, &tables, &native, timeout)?;
        let mut builder = SessionStateBuilder::new_from_existing(state)
            .with_config(config)
            .with_catalog_list(catalogs);
        if let Some(replica) = ctx
            .state()
            .config()
            .get_extension::<crate::read_replica::ReplicaAdmission>()
        {
            lifetime.check()?;
            let admitted = replica.admit(Arc::clone(&lifetime), timeout)?;
            builder = builder.with_catalog_list(admitted.catalogs).with_config(
                ctx.state()
                    .config()
                    .clone()
                    .with_create_default_catalog_and_schema(false)
                    .with_extension(Arc::clone(&lifetime))
                    .with_extension(admitted.views),
            );
        }
        lifetime.check()?;
        Ok(Self {
            ctx: SessionContext::new_with_state(builder.build()),
            lifetime,
        })
    }
    pub async fn sql(&self, sql: &str) -> Result<DataFrame> {
        Ok(self.lifetime.run(self.ctx.sql(sql)).await??)
    }
    pub async fn plan(&self, df: DataFrame) -> Result<Arc<dyn ExecutionPlan>> {
        let plan = self.lifetime.run(df.create_physical_plan()).await??;
        Ok(Arc::new(LifetimeExec::new(
            plan,
            Arc::clone(&self.lifetime),
        )))
    }
    pub async fn collect(&self, sql: &str) -> Result<Vec<RecordBatch>> {
        let plan = self.plan(self.sql(sql).await?).await?;
        Ok(self
            .lifetime
            .run(datafusion::physical_plan::collect(
                plan,
                self.ctx.task_ctx(),
            ))
            .await??)
    }
    pub async fn stream(&self, sql: &str) -> Result<SendableRecordBatchStream> {
        let plan = self.plan(self.sql(sql).await?).await?;
        Ok(datafusion::physical_plan::execute_stream(
            plan,
            self.ctx.task_ctx(),
        )?)
    }
}

impl std::fmt::Debug for ManagedQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManagedQuery")
            .field("lifetime", &self.lifetime)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Default)]
pub struct AdmittedIcebergTables {
    pub tables: tokio::sync::Mutex<std::collections::HashMap<String, Arc<iceberg::table::Table>>>,
}

fn freeze_catalogs(
    state: &datafusion::execution::SessionState,
    lifetime: &Arc<ReadLifetime>,
    views: &Arc<AdmittedIcebergTables>,
    native: &Arc<NativeAdmittedViews>,
    timeout: Duration,
) -> Result<Arc<dyn datafusion::catalog::CatalogProviderList>> {
    use datafusion::catalog::{CatalogProvider, CatalogProviderList};
    let catalogs = Arc::new(datafusion::catalog::MemoryCatalogProviderList::new());
    for catalog_name in state.catalog_list().catalog_names() {
        let original = state
            .catalog_list()
            .catalog(&catalog_name)
            .ok_or_else(|| anyhow::anyhow!("catalog disappeared during admission"))?;
        let catalog = Arc::new(datafusion::catalog::MemoryCatalogProvider::new());
        for schema_name in original.schema_names() {
            let schema = original
                .schema(&schema_name)
                .ok_or_else(|| anyhow::anyhow!("schema disappeared during admission"))?;
            let owned = if catalog_name == "datafusion" && schema_name == "public" {
                state
                    .config()
                    .get_extension::<crate::iceberg_sink::IcebergSink>()
            } else {
                None
            };
            catalog.register_schema(
                &schema_name,
                Arc::new(AdmissionSchema {
                    original: schema,
                    lifetime: Arc::clone(lifetime),
                    views: Arc::clone(views),
                    providers: tokio::sync::Mutex::new(std::collections::HashMap::new()),
                    qualified_prefix: format!("{catalog_name}.{schema_name}"),
                    owned,
                    native: Arc::clone(native),
                    timeout,
                }),
            )?;
        }
        catalogs.register_catalog(catalog_name, catalog);
    }
    Ok(catalogs)
}

struct AdmissionSchema {
    native: Arc<NativeAdmittedViews>,
    original: Arc<dyn datafusion::catalog::SchemaProvider>,
    lifetime: Arc<ReadLifetime>,
    views: Arc<AdmittedIcebergTables>,
    providers: tokio::sync::Mutex<
        std::collections::HashMap<String, Arc<dyn datafusion::catalog::TableProvider>>,
    >,
    qualified_prefix: String,
    owned: Option<Arc<crate::iceberg_sink::IcebergSink>>,
    timeout: Duration,
}
impl std::fmt::Debug for AdmissionSchema {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdmissionSchema").finish_non_exhaustive()
    }
}
#[async_trait::async_trait]
impl datafusion::catalog::SchemaProvider for AdmissionSchema {
    fn table_names(&self) -> Vec<String> {
        self.original.table_names()
    }
    fn table_exist(&self, name: &str) -> bool {
        self.original.table_exist(name)
    }
    async fn table(
        &self,
        name: &str,
    ) -> datafusion::common::Result<Option<Arc<dyn datafusion::catalog::TableProvider>>> {
        let mut providers = self.providers.lock().await;
        self.lifetime.check()?;
        if let Some(provider) = providers.get(name) {
            return Ok(Some(Arc::clone(provider)));
        }
        let native = if let Some(storage) = self
            .original
            .downcast_ref::<crate::schema_provider::OlapSchema>()
        {
            self.lifetime
                .run(storage.admit_native_with_owned(
                    name,
                    Arc::clone(&self.lifetime),
                    self.timeout,
                    self.owned.clone(),
                ))
                .await?
                .map_err(|error| datafusion::common::DataFusionError::External(error.into()))?
        } else {
            None
        };
        let mut provider = if let Some(view) = native {
            let view = Arc::new(view);
            let provider = Arc::clone(&view.provider);
            if let Some(table) = &view.owned_table {
                self.views
                    .tables
                    .lock()
                    .await
                    .insert(name.to_owned(), Arc::clone(table));
            }
            self.native
                .tables
                .lock()
                .await
                .insert(name.to_owned(), view);
            provider
        } else if let Some(provider) = self.lifetime.run(self.original.table(name)).await?? {
            provider
        } else {
            return Ok(None);
        };
        if let Some(foreign) =
            provider.downcast_ref::<iceberg_datafusion::table::IcebergTableProvider>()
        {
            let table = self
                .lifetime
                .run(foreign.admit_current_table())
                .await?
                .map_err(|error| datafusion::common::DataFusionError::External(Box::new(error)))?;
            let table = Arc::new(table);
            if let Some(snapshot) = table.metadata().current_snapshot_id() {
                provider = Arc::new(
                    crate::iceberg_startree::scan_segment::IcebergScanProvider::new(
                        table.as_ref().clone(),
                        crate::index_catalog::SnapshotId(snapshot),
                    )
                    .map_err(|error| datafusion::common::DataFusionError::External(error.into()))?
                    .with_lifetime(Some(Arc::clone(&self.lifetime))),
                );
            }
            self.views
                .tables
                .lock()
                .await
                .insert(format!("{}.{}", self.qualified_prefix, name), table);
        } else if !self.native.tables.lock().await.contains_key(name)
            && let Some(sink) = &self.owned
        {
            // A native table without a committed cold tier may not yet exist in Iceberg.
            let ident = iceberg::TableIdent::new(sink.namespace().clone(), name.to_owned());
            let exists = self
                .lifetime
                .run(sink.catalog().table_exists(&ident))
                .await?
                .map_err(|error| datafusion::common::DataFusionError::External(Box::new(error)))?;
            if exists {
                let table = self
                    .lifetime
                    .run(sink.load_owned_table(name))
                    .await?
                    .map_err(|error| datafusion::common::DataFusionError::External(error.into()))?;
                let policy = crate::read_lifetime::ReaderPolicy::from_properties(
                    table.metadata().properties(),
                )
                .map_err(|error| datafusion::common::DataFusionError::External(error.into()))?;
                policy
                    .validate_timeout(self.timeout)
                    .map_err(|error| datafusion::common::DataFusionError::External(error.into()))?;
                self.views
                    .tables
                    .lock()
                    .await
                    .insert(name.to_owned(), Arc::new(table));
            }
        }
        self.lifetime.check()?;
        providers.insert(name.to_owned(), Arc::clone(&provider));
        drop(providers);
        Ok(Some(provider))
    }
}
