use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::Result;

use rust_olap::catalog::Catalog;
use rust_olap::file_load::{LoadRegistries, load_file};
use rust_olap::iceberg_sink::IcebergSink;

pub async fn handle_load(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    path: &str,
    table_name: &str,
    sink: &IcebergSink,
    registries: &LoadRegistries,
) -> Result<()> {
    let row_count = load_file(
        catalog,
        data_dir,
        Path::new(path),
        table_name,
        sink,
        registries,
    )
    .await?;
    println!("Loaded {row_count} rows into '{table_name}' from {path}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use rust_olap::catalog::BloomFilterColumnConfig;

    use super::*;
    use crate::recovery::{TableIndexInfo, collect_inverted_index_jobs, collect_star_tree_jobs};

    const CSV: &str = "id,name\n1,alice\n2,bob\n3,alice\n";

    async fn local_sink(data_dir: &Path) -> IcebergSink {
        IcebergSink::open_writer_warehouse(data_dir, None, "flaredb", None)
            .await
            .expect("open local warehouse sink")
    }

    /// A table with every index kind configured, as `.create`, `.index`,
    /// `.inverted` and `.bloom` leave it.
    fn indexed_catalog(data_dir: &Path) -> Arc<RwLock<Catalog>> {
        let mut catalog = Catalog::load(data_dir).expect("load catalog");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        catalog.create_table("events", schema).expect("create");
        catalog
            .set_inverted_index_columns("events", vec!["name".to_owned()])
            .expect("inverted");
        catalog
            .set_bloom_filter_columns(
                "events",
                vec![BloomFilterColumnConfig {
                    column: "name".to_owned(),
                    fpp: 0.01,
                    ndv: None,
                }],
            )
            .expect("bloom");
        catalog
            .set_star_tree_config(
                "events",
                rust_olap::star_tree::StarTreeConfig {
                    dimensions_split_order: vec!["name".to_owned()],
                    metric_aggregations: vec![rust_olap::star_tree::config::MetricAggregation {
                        column: "id".to_owned(),
                        functions: vec![rust_olap::star_tree::config::AggregationFunction::Sum],
                    }],
                    max_leaf_records: 2,
                },
            )
            .expect("star-tree");
        catalog.save().expect("save");
        Arc::new(RwLock::new(catalog))
    }

    fn queued_jobs(catalog: &Catalog, data_dir: &Path) -> usize {
        let table = catalog.get_table("events").expect("table");
        let info = TableIndexInfo {
            name: "events".to_owned(),
            star_tree_config: table.star_tree_config().cloned(),
            inverted_columns: table.inverted_index_columns().map(<[String]>::to_vec),
            range_columns: table.range_index_columns().map(<[String]>::to_vec),
            segments: table.segments().to_vec(),
        };
        let dir = data_dir.join("tables/events");
        collect_star_tree_jobs(&info, &dir).len()
            + collect_inverted_index_jobs(&info, &dir).len()
            + crate::recovery::collect_range_index_jobs(&info, &dir).len()
    }

    #[tokio::test]
    async fn a_loaded_file_needs_no_index_rebuild_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let csv = dir.path().join("events.csv");
        std::fs::write(&csv, CSV).unwrap();
        let sink = local_sink(&data_dir).await;
        let catalog = indexed_catalog(&data_dir);

        handle_load(
            &catalog,
            &data_dir,
            csv.to_str().unwrap(),
            "events",
            &sink,
            &LoadRegistries::default(),
        )
        .await
        .unwrap();
        let location = catalog
            .read()
            .unwrap()
            .get_table("events")
            .unwrap()
            .segments()[0]
            .parquet_location
            .clone()
            .expect("the data file");
        let before = std::fs::read(&location).unwrap();
        drop(catalog);

        // Restart: reopen the data directory and look for index recovery work.
        let reopened = Catalog::load(&data_dir).expect("reopen catalog");
        assert_eq!(
            queued_jobs(&reopened, &data_dir),
            0,
            "a loaded segment has every index built at load"
        );
        assert_eq!(std::fs::read(&location).unwrap(), before);
    }

    #[tokio::test]
    async fn a_load_is_one_iceberg_commit_with_its_indexes_built() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let csv = dir.path().join("events.csv");
        std::fs::write(&csv, CSV).unwrap();
        // No S3 and no warehouse flag: the local file catalog.
        let sink = local_sink(&data_dir).await;
        let catalog = indexed_catalog(&data_dir);

        handle_load(
            &catalog,
            &data_dir,
            csv.to_str().unwrap(),
            "events",
            &sink,
            &LoadRegistries::default(),
        )
        .await
        .unwrap();

        let segment = catalog
            .read()
            .unwrap()
            .get_table("events")
            .unwrap()
            .segments()[0]
            .clone();
        assert_eq!(segment.row_count, 3);
        assert!(
            ulid::Ulid::from_string(&segment.id).is_ok(),
            "a loaded segment's id is a ULID: {}",
            segment.id
        );
        let files = sink.committed_data_files("events").await.unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(Some(&files[0].url), segment.parquet_location.as_ref());
        let table = sink.load_owned_table("events").await.unwrap();
        assert_eq!(table.metadata().snapshots().count(), 1, "one commit");
        let segment_dir = data_dir.join("tables/events").join(&segment.id);
        assert!(segment_dir.join("startree.idx").exists());
        assert!(segment_dir.join("inverted.idx").exists());
        assert!(!segment_dir.join("data.parquet").exists());
        assert!(!data_dir.join("tables/events/data.parquet").exists());
    }

    #[tokio::test]
    async fn a_schema_mismatch_leaves_no_iceberg_commit() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let csv = dir.path().join("other.csv");
        std::fs::write(&csv, "id,other\n1,x\n").unwrap();
        let sink = local_sink(&data_dir).await;
        let catalog = indexed_catalog(&data_dir);

        assert!(
            handle_load(
                &catalog,
                &data_dir,
                csv.to_str().unwrap(),
                "events",
                &sink,
                &LoadRegistries::default()
            )
            .await
            .is_err()
        );
        assert!(
            sink.committed_data_files("events")
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            catalog
                .read()
                .unwrap()
                .get_table("events")
                .unwrap()
                .segments()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_failed_seal_leaves_no_table_behind() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let csv = dir.path().join("empty.csv");
        std::fs::write(&csv, "id,name\n").unwrap();
        let sink = local_sink(&data_dir).await;
        let catalog = Arc::new(RwLock::new(Catalog::load(&data_dir).unwrap()));

        assert!(
            handle_load(
                &catalog,
                &data_dir,
                csv.to_str().unwrap(),
                "events",
                &sink,
                &LoadRegistries::default()
            )
            .await
            .is_err()
        );
        assert!(catalog.read().unwrap().get_table("events").is_none());
    }
}
