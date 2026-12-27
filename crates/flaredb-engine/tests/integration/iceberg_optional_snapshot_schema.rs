//! Optional snapshot schemas must resolve through table metadata on cached scans.
use futures::TryStreamExt as _;
use iceberg::io::FileIO;
use iceberg::spec::{ManifestListWriter, TableMetadata};
use iceberg::table::Table;

async fn fixture(
    directory: &std::path::Path,
    schema_id: Option<i32>,
    cached: bool,
) -> (Table, std::path::PathBuf) {
    let manifest_path = directory.join("manifest-list.avro");
    let file_io = FileIO::new_with_fs();
    let output = file_io
        .new_output(manifest_path.to_str().unwrap())
        .unwrap()
        .writer()
        .await
        .unwrap();
    ManifestListWriter::v2(output, 1, None, 1)
        .close()
        .await
        .unwrap();
    let mut metadata: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../vendor/iceberg-rust/crates/iceberg/testdata/table_metadata/TableMetadataV2ValidMinimal.json"
    )).unwrap();
    let mut snapshot = serde_json::json!({
        "snapshot-id": 1, "sequence-number": 1, "timestamp-ms": 1602638573590_i64,
        "manifest-list": manifest_path.to_str().unwrap(), "summary": {"operation": "append"}
    });
    if let Some(id) = schema_id {
        snapshot["schema-id"] = serde_json::json!(id);
    }
    metadata["snapshots"] = serde_json::json!([snapshot]);
    metadata["current-snapshot-id"] = serde_json::json!(1);
    metadata["refs"] = serde_json::json!({"main": {"snapshot-id": 1, "type": "branch"}});
    metadata["snapshot-log"] = serde_json::json!([]);
    let metadata: TableMetadata = serde_json::from_value(metadata).unwrap();
    let builder = Table::builder()
        .runtime(iceberg::Runtime::try_current().unwrap())
        .file_io(file_io)
        .metadata(metadata)
        .identifier(iceberg::TableIdent::from_strs(["test", "events"]).unwrap());
    let table = if cached {
        builder
    } else {
        builder.disable_cache()
    }
    .build()
    .unwrap();
    (table, manifest_path)
}

#[tokio::test]
async fn missing_and_known_schema_ids_scan_with_and_without_manifest_cache() {
    for schema_id in [None, Some(0)] {
        for cached in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let (table, manifest_path) = fixture(directory.path(), schema_id, cached).await;
            assert_eq!(
                table.metadata().current_snapshot().unwrap().schema_id(),
                schema_id
            );
            let scan = table.scan().build().unwrap();
            let tasks: Vec<_> = scan
                .plan_files()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            assert!(tasks.is_empty());
            if cached {
                // A second scan must use the parsed cache rather than reread the file.
                std::fs::remove_file(manifest_path).unwrap();
                let tasks: Vec<_> = table
                    .scan()
                    .build()
                    .unwrap()
                    .plan_files()
                    .await
                    .unwrap()
                    .try_collect()
                    .await
                    .unwrap();
                assert!(tasks.is_empty());
            }
        }
    }
}

#[tokio::test]
async fn explicit_unknown_schema_id_remains_a_fallible_error() {
    for cached in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let (table, _) = fixture(directory.path(), Some(999), cached).await;
        // A scan of a named snapshot reads with the schema that snapshot names, as
        // every FlareDB scan does; a scan of the current state uses the table's.
        let snapshot_id = table.metadata().current_snapshot_id().unwrap();
        let Err(error) = table.scan().snapshot_id(snapshot_id).build() else {
            panic!("unknown explicit schema ID must fail");
        };
        assert!(error.to_string().contains("Schema with id 999 not found"));
    }
}
