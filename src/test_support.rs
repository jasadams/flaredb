//! Test-only support shared by the binary's test modules.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use tokio::sync::Notify;

/// An Iceberg catalog wrapper whose owned `drop_table` can be made to fail once
/// before changing anything, or to pause while the caller holds the sink's
/// maintenance gate.
#[derive(Debug)]
pub struct FaultCatalog {
    inner: Arc<dyn iceberg::Catalog>,
    pub fail_drop: AtomicBool,
    pub pause_drop: AtomicBool,
    /// Fail the Nth `load_table` call (1 = the next one); 0 disables the fault.
    pub loads_before_failure: AtomicUsize,
    pub entered: Notify,
    pub resume: Notify,
    /// Pause the next `update_table` (a seal's commit) until `resume_update`.
    pub pause_update: AtomicBool,
    pub entered_update: Notify,
    pub resume_update: Notify,
}

impl FaultCatalog {
    #[must_use]
    pub fn new(inner: Arc<dyn iceberg::Catalog>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            fail_drop: AtomicBool::new(false),
            pause_drop: AtomicBool::new(false),
            loads_before_failure: AtomicUsize::new(0),
            entered: Notify::new(),
            resume: Notify::new(),
            pause_update: AtomicBool::new(false),
            entered_update: Notify::new(),
            resume_update: Notify::new(),
        })
    }
}

#[async_trait::async_trait]
impl iceberg::Catalog for FaultCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&iceberg::NamespaceIdent>,
    ) -> iceberg::Result<Vec<iceberg::NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }
    async fn create_namespace(
        &self,
        namespace: &iceberg::NamespaceIdent,
        properties: std::collections::HashMap<String, String>,
    ) -> iceberg::Result<iceberg::Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }
    async fn get_namespace(
        &self,
        namespace: &iceberg::NamespaceIdent,
    ) -> iceberg::Result<iceberg::Namespace> {
        self.inner.get_namespace(namespace).await
    }
    async fn namespace_exists(&self, namespace: &iceberg::NamespaceIdent) -> iceberg::Result<bool> {
        self.inner.namespace_exists(namespace).await
    }
    async fn update_namespace(
        &self,
        namespace: &iceberg::NamespaceIdent,
        properties: std::collections::HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.inner.update_namespace(namespace, properties).await
    }
    async fn drop_namespace(&self, namespace: &iceberg::NamespaceIdent) -> iceberg::Result<()> {
        self.inner.drop_namespace(namespace).await
    }
    async fn list_tables(
        &self,
        namespace: &iceberg::NamespaceIdent,
    ) -> iceberg::Result<Vec<iceberg::TableIdent>> {
        self.inner.list_tables(namespace).await
    }
    async fn create_table(
        &self,
        namespace: &iceberg::NamespaceIdent,
        creation: iceberg::TableCreation,
    ) -> iceberg::Result<iceberg::table::Table> {
        self.inner.create_table(namespace, creation).await
    }
    async fn load_table(
        &self,
        table: &iceberg::TableIdent,
    ) -> iceberg::Result<iceberg::table::Table> {
        if self.loads_before_failure.load(Ordering::Acquire) > 0
            && self.loads_before_failure.fetch_sub(1, Ordering::AcqRel) == 1
        {
            return Err(iceberg::Error::new(
                iceberg::ErrorKind::Unexpected,
                "table load refused for test",
            ));
        }
        self.inner.load_table(table).await
    }
    async fn purge_table(&self, table: &iceberg::TableIdent) -> iceberg::Result<()> {
        self.inner.purge_table(table).await
    }
    async fn table_exists(&self, table: &iceberg::TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(table).await
    }
    async fn rename_table(
        &self,
        src: &iceberg::TableIdent,
        dest: &iceberg::TableIdent,
    ) -> iceberg::Result<()> {
        self.inner.rename_table(src, dest).await
    }
    async fn register_table(
        &self,
        table: &iceberg::TableIdent,
        metadata_location: String,
    ) -> iceberg::Result<iceberg::table::Table> {
        self.inner.register_table(table, metadata_location).await
    }
    async fn unregister_table(
        &self,
        table: &iceberg::TableIdent,
    ) -> iceberg::Result<iceberg::table::Table> {
        self.inner.unregister_table(table).await
    }
    async fn update_table(
        &self,
        commit: iceberg::TableCommit,
    ) -> iceberg::Result<iceberg::UpdateTableResult> {
        if self.pause_update.swap(false, Ordering::SeqCst) {
            self.entered_update.notify_one();
            self.resume_update.notified().await;
        }
        self.inner.update_table(commit).await
    }
    async fn drop_table(&self, table: &iceberg::TableIdent) -> iceberg::Result<()> {
        if self.fail_drop.swap(false, Ordering::SeqCst) {
            return Err(iceberg::Error::new(
                iceberg::ErrorKind::Unexpected,
                "DROP refused before any change",
            ));
        }
        if self.pause_drop.swap(false, Ordering::SeqCst) {
            self.entered.notify_one();
            self.resume.notified().await;
        }
        self.inner.drop_table(table).await
    }
}
