//! Read-only access to the owned catalog. Only the storage maintenance owner
//! may mutate authoritative metadata or namespace membership.
use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use iceberg::table::Table;
use iceberg::{
    Catalog, Error, ErrorKind, Namespace, NamespaceIdent, Result, TableCommit, TableCreation,
    TableIdent, UpdateTableResult,
};

#[derive(Debug)]
pub struct ReadOnlyOwnedCatalog {
    inner: Arc<dyn Catalog>,
}
impl ReadOnlyOwnedCatalog {
    pub fn new(inner: Arc<dyn Catalog>) -> Self {
        Self { inner }
    }
}
fn mutation_rejected(operation: &str) -> Error {
    Error::new(
        ErrorKind::FeatureUnsupported,
        format!(
            "Owned catalog {operation} rejected: use IcebergSink serialized maintenance APIs; direct catalog mutations bypass bounded reader admission"
        ),
    )
}

#[async_trait]
impl Catalog for ReadOnlyOwnedCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }
    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        self.inner.get_namespace(namespace).await
    }
    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool> {
        self.inner.namespace_exists(namespace).await
    }
    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        self.inner.list_tables(namespace).await
    }
    async fn load_table(&self, table: &TableIdent) -> Result<Table> {
        self.inner.load_table(table).await
    }
    async fn table_exists(&self, table: &TableIdent) -> Result<bool> {
        self.inner.table_exists(table).await
    }
    async fn create_namespace(
        &self,
        _namespace: &NamespaceIdent,
        _properties: HashMap<String, String>,
    ) -> Result<Namespace> {
        Err(mutation_rejected("create_namespace"))
    }
    async fn update_namespace(
        &self,
        _namespace: &NamespaceIdent,
        _properties: HashMap<String, String>,
    ) -> Result<()> {
        Err(mutation_rejected("update_namespace"))
    }
    async fn drop_namespace(&self, _namespace: &NamespaceIdent) -> Result<()> {
        Err(mutation_rejected("drop_namespace"))
    }
    async fn create_table(
        &self,
        _namespace: &NamespaceIdent,
        _creation: TableCreation,
    ) -> Result<Table> {
        Err(mutation_rejected("create_table"))
    }
    async fn drop_table(&self, _table: &TableIdent) -> Result<()> {
        Err(mutation_rejected("drop_table"))
    }
    async fn purge_table(&self, _table: &TableIdent) -> Result<()> {
        Err(mutation_rejected("purge_table"))
    }
    async fn rename_table(&self, _src: &TableIdent, _dest: &TableIdent) -> Result<()> {
        Err(mutation_rejected("rename_table"))
    }
    async fn register_table(
        &self,
        _table: &TableIdent,
        _metadata_location: String,
    ) -> Result<Table> {
        Err(mutation_rejected("register_table"))
    }
    async fn unregister_table(&self, _table: &TableIdent) -> Result<Table> {
        Err(mutation_rejected("unregister_table"))
    }
    async fn update_table(&self, _commit: TableCommit) -> Result<UpdateTableResult> {
        Err(mutation_rejected("update_table"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
    use iceberg::transaction::{ApplyTransactionAction as _, Transaction};
    use iceberg::{CatalogBuilder, spec::Schema};

    #[tokio::test]
    async fn owned_catalog_facade_forwards_reads_and_rejects_every_mutation() {
        let directory = tempfile::tempdir().unwrap();
        let inner: Arc<dyn Catalog> = Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "owned",
                    HashMap::from([(
                        MEMORY_CATALOG_WAREHOUSE.to_owned(),
                        directory.path().to_string_lossy().into_owned(),
                    )]),
                )
                .await
                .unwrap(),
        );
        let namespace = NamespaceIdent::new("owned".into());
        inner
            .create_namespace(&namespace, HashMap::new())
            .await
            .unwrap();
        let creation = || {
            TableCreation::builder()
                .name("table".into())
                .schema(Schema::builder().build().unwrap())
                .build()
        };
        let table = inner.create_table(&namespace, creation()).await.unwrap();
        let identifier = table.identifier();
        let read = ReadOnlyOwnedCatalog::new(Arc::clone(&inner));
        assert_eq!(
            read.list_namespaces(None).await.unwrap(),
            vec![namespace.clone()]
        );
        assert_eq!(
            read.get_namespace(&namespace).await.unwrap().name(),
            &namespace
        );
        assert!(read.namespace_exists(&namespace).await.unwrap());
        assert_eq!(
            read.list_tables(&namespace).await.unwrap(),
            vec![identifier.clone()]
        );
        assert!(read.table_exists(identifier).await.unwrap());
        assert_eq!(
            read.load_table(identifier).await.unwrap().metadata().uuid(),
            table.metadata().uuid()
        );

        let errors = vec![
            read.create_namespace(&namespace, HashMap::new())
                .await
                .unwrap_err(),
            read.update_namespace(&namespace, HashMap::new())
                .await
                .unwrap_err(),
            read.drop_namespace(&namespace).await.unwrap_err(),
            read.create_table(&namespace, creation()).await.unwrap_err(),
            read.drop_table(identifier).await.unwrap_err(),
            read.unregister_table(identifier).await.unwrap_err(),
            read.purge_table(identifier).await.unwrap_err(),
            read.rename_table(
                identifier,
                &TableIdent::new(namespace.clone(), "renamed".into()),
            )
            .await
            .unwrap_err(),
            read.register_table(identifier, "file:///unmanaged.metadata.json".into())
                .await
                .unwrap_err(),
        ];
        for error in errors {
            assert_eq!(error.kind(), ErrorKind::FeatureUnsupported);
            assert!(error.to_string().contains("serialized maintenance APIs"));
        }
        // Real Transaction::commit reaches update_table through the facade.
        let transaction = Transaction::new(&table);
        let applied = transaction
            .update_table_properties()
            .set("unsafe-property".into(), "value".into())
            .apply(transaction)
            .unwrap();
        let error = applied.commit(&read).await.unwrap_err();
        assert!(error.to_string().contains("update_table rejected"));
        assert!(inner.table_exists(identifier).await.unwrap());
        assert!(
            inner
                .load_table(identifier)
                .await
                .unwrap()
                .metadata()
                .properties()
                .get("unsafe-property")
                .is_none()
        );
    }
}
