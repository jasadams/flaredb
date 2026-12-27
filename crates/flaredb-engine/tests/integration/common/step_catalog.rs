//! An Iceberg catalog that runs a test's own step while a commit is in flight.

use std::sync::{Arc, Mutex};

use tokio::sync::oneshot;

/// Delegates every call to `inner`. The step given to
/// [`Self::before_next_update`] runs before the next commit reaches it.
pub struct StepCatalog {
    inner: Arc<dyn iceberg::Catalog>,
    step: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    hold: Mutex<Option<Hold>>,
}

/// Where a held commit says it has happened, and waits to be let go.
type Hold = (oneshot::Sender<()>, oneshot::Receiver<()>);

impl std::fmt::Debug for StepCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StepCatalog")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl StepCatalog {
    #[must_use]
    pub fn new(inner: Arc<dyn iceberg::Catalog>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            step: Mutex::new(None),
            hold: Mutex::new(None),
        })
    }

    pub fn before_next_update(&self, step: impl FnOnce() + Send + 'static) {
        *self.step.lock().expect("commit step lock") = Some(Box::new(step));
    }

    /// Hold the next commit after it has reached the catalog and before its
    /// caller learns of it. The receiver resolves once it is held; send, or
    /// drop the sender, to let it go.
    pub fn hold_after_next_update(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (reached, held) = oneshot::channel();
        let (release, released) = oneshot::channel();
        *self.hold.lock().expect("commit hold lock") = Some((reached, released));
        (held, release)
    }
}

#[async_trait::async_trait]
impl iceberg::Catalog for StepCatalog {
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
        self.inner.load_table(table).await
    }
    async fn drop_table(&self, table: &iceberg::TableIdent) -> iceberg::Result<()> {
        self.inner.drop_table(table).await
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
        let step = self.step.lock().expect("commit step lock").take();
        if let Some(step) = step {
            step();
        }
        let result = self.inner.update_table(commit).await;
        let hold = self.hold.lock().expect("commit hold lock").take();
        if let Some((reached, released)) = hold {
            // A test that no longer listens does not hold the commit.
            if reached.send(()).is_ok() {
                let _ = released.await;
            }
        }
        result
    }
}
