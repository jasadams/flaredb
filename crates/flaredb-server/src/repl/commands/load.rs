use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::Result;

use flaredb_engine::catalog::Catalog;
use flaredb_engine::file_load::{LoadProgress, LoadRegistries, load_files};
use flaredb_engine::iceberg_sink::IcebergSink;
use flaredb_engine::index_state::SidecarKind;
use flaredb_engine::ingestion::flush::IndexFailure;

/// `.load <path> <table_name>`: a file, a directory or a glob. Prints each file as
/// it is loaded and the total.
pub async fn handle_load(
    catalog: &Arc<RwLock<Catalog>>,
    data_dir: &Path,
    path: &str,
    table_name: &str,
    sink: &IcebergSink,
    registries: &LoadRegistries,
) -> Result<()> {
    let mut files = 0_usize;
    let row_count = load_files(
        catalog,
        data_dir,
        path,
        table_name,
        sink,
        registries,
        |progress| {
            let loaded = match progress {
                LoadProgress::Piece {
                    path,
                    saved_through,
                } => {
                    println!("{}: rows 1 to {saved_through} saved", path.display());
                    return;
                }
                LoadProgress::File(loaded) => loaded,
            };
            files = loaded.number;
            println!(
                "[{}/{}] {}: {}",
                loaded.number,
                loaded.total,
                loaded.path.display(),
                rows_loaded_message(loaded.rows, loaded.repeated_keys_left_out)
            );
            for failure in loaded.index_failures {
                println!("{}", unbuilt_index_message(loaded.path, failure));
            }
        },
    )
    .await?;
    println!("Loaded {row_count} rows in {files} file(s) into '{table_name}' from {path}");
    Ok(())
}

/// What `.load` says one file added.
fn rows_loaded_message(rows: usize, repeated_keys_left_out: usize) -> String {
    match repeated_keys_left_out {
        0 => format!("{rows} rows"),
        1 => format!("{rows} rows, 1 earlier row with a repeated key left out"),
        n => format!("{rows} rows, {n} earlier rows with a repeated key left out"),
    }
}

/// The line `.load` prints for an index it could not build.
fn unbuilt_index_message(path: &Path, failure: &IndexFailure) -> String {
    let kind = match failure.kind {
        SidecarKind::StarTree => "star-tree",
        SidecarKind::Inverted => "inverted",
        SidecarKind::Range => "range",
    };
    format!(
        "{}: the rows are loaded, but the {kind} index was not built \
         (it will be built in the background): {}",
        path.display(),
        failure.cause
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use flaredb_engine::catalog::BloomFilterColumnConfig;

    use super::*;
    use flaredb_engine::engine::recovery::{
        TableIndexInfo, collect_inverted_index_jobs, collect_star_tree_jobs,
    };

    const CSV: &str = "id,name\n1,alice\n2,bob\n3,alice\n";

    async fn local_sink(data_dir: &Path) -> IcebergSink {
        IcebergSink::open_writer_warehouse(data_dir, None, "flaredb", None)
            .await
            .expect("open local warehouse sink")
    }

    /// A table with every index kind configured, as `.create`, `.index`,
    /// `.inverted` and `.bloom` leave it.
    async fn indexed_catalog(data_dir: &Path, sink: &IcebergSink) -> Arc<RwLock<Catalog>> {
        let catalog = Arc::new(RwLock::new(Catalog::new(data_dir)));
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]);
        sink.create_table(
            &catalog,
            "events",
            &schema,
            flaredb_engine::table_settings::TableSettings {
                inverted_columns: Some(vec!["name".to_owned()]),
                bloom_columns: Some(vec![BloomFilterColumnConfig {
                    column: "name".to_owned(),
                    fpp: 0.01,
                    ndv: None,
                }]),
                star_tree: Some(flaredb_engine::star_tree::StarTreeConfig {
                    dimensions_split_order: vec!["name".to_owned()],
                    metric_aggregations: vec![
                        flaredb_engine::star_tree::config::MetricAggregation {
                            column: "id".to_owned(),
                            functions: vec![
                                flaredb_engine::star_tree::config::AggregationFunction::Sum,
                            ],
                        },
                    ],
                    max_leaf_records: 2,
                }),
                ..Default::default()
            },
        )
        .await
        .expect("create");
        catalog
    }

    fn queued_jobs(catalog: &Catalog, data_dir: &Path) -> usize {
        let table = catalog.get_table("events").expect("table");
        let info = TableIndexInfo {
            name: "events".to_owned(),
            schema: Arc::clone(table.schema()),
            star_tree_config: table.star_tree_config().cloned(),
            inverted_columns: table.inverted_index_columns().map(<[String]>::to_vec),
            range_columns: table.range_index_columns().map(<[String]>::to_vec),
            segments: table.segments().to_vec(),
        };
        let dir = data_dir.join("tables/events");
        collect_star_tree_jobs(&info, &dir).len()
            + collect_inverted_index_jobs(&info, &dir).len()
            + flaredb_engine::engine::recovery::collect_range_index_jobs(&info, &dir).len()
    }

    #[test]
    fn the_file_line_names_the_rows_left_out_only_when_there_are_some() {
        assert_eq!(rows_loaded_message(3, 0), "3 rows");
        assert_eq!(
            rows_loaded_message(3, 1),
            "3 rows, 1 earlier row with a repeated key left out"
        );
        assert_eq!(
            rows_loaded_message(3, 2),
            "3 rows, 2 earlier rows with a repeated key left out"
        );
    }

    #[test]
    fn an_index_that_was_not_built_is_reported_with_its_cause() {
        let failure = IndexFailure {
            kind: SidecarKind::StarTree,
            cause: "disk full".to_owned(),
            config_hash: String::new(),
        };
        assert_eq!(
            unbuilt_index_message(Path::new("events.csv"), &failure),
            "events.csv: the rows are loaded, but the star-tree index was not built \
             (it will be built in the background): disk full"
        );
    }

    #[tokio::test]
    async fn a_loaded_file_needs_no_index_rebuild_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let csv = dir.path().join("events.csv");
        std::fs::write(&csv, CSV).unwrap();
        let sink = local_sink(&data_dir).await;
        let catalog = indexed_catalog(&data_dir, &sink).await;

        handle_load(
            &catalog,
            &data_dir,
            csv.to_str().unwrap(),
            "events",
            &sink,
            &LoadRegistries::temporary().expect("temporary key store"),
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
            .clone();
        let before = std::fs::read(&location).unwrap();
        drop(catalog);
        drop(sink);

        // Restart: reopen the data directory and look for index recovery work.
        let reopened = Arc::new(RwLock::new(Catalog::new(&data_dir)));
        let restarted_sink = local_sink(&data_dir).await;
        flaredb_engine::committed_recovery::load_catalog_from_iceberg(&reopened, &restarted_sink)
            .await
            .expect("rebuild the tables from Iceberg");
        let reopened = reopened.read().unwrap();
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
        let catalog = indexed_catalog(&data_dir, &sink).await;

        handle_load(
            &catalog,
            &data_dir,
            csv.to_str().unwrap(),
            "events",
            &sink,
            &LoadRegistries::temporary().expect("temporary key store"),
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
        let committed = sink.committed_segment_ids("events").await;
        assert!(
            committed
                .iter()
                .all(|id| ulid::Ulid::from_string(id).is_ok()),
            "a load's commit id is a ULID: {committed:?}"
        );
        let files = sink.committed_data_files("events").await.unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].url, segment.parquet_location);
        let table = sink.load_owned_table("events").await.unwrap();
        assert_eq!(table.metadata().snapshots().count(), 1, "one commit");
        let segment_dir = data_dir.join("tables/events").join(&segment.id);
        for state in [
            segment.indexes.star_tree.as_ref(),
            segment.indexes.inverted.as_ref(),
        ] {
            let state = state.expect("the load records the index it built");
            for file in &state.files {
                assert!(segment_dir.join(file).exists(), "built {file}");
            }
        }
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
        let catalog = indexed_catalog(&data_dir, &sink).await;

        assert!(
            handle_load(
                &catalog,
                &data_dir,
                csv.to_str().unwrap(),
                "events",
                &sink,
                &LoadRegistries::temporary().expect("temporary key store")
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
        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));

        assert!(
            handle_load(
                &catalog,
                &data_dir,
                csv.to_str().unwrap(),
                "events",
                &sink,
                &LoadRegistries::temporary().expect("temporary key store")
            )
            .await
            .is_err()
        );
        assert!(catalog.read().unwrap().get_table("events").is_none());
    }

    fn write_parquet(path: &Path, ids: &[i64], name: &str) {
        use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(vec![name; ids.len()])),
            ],
        )
        .unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(
            std::fs::File::create(path).unwrap(),
            schema,
            None,
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    /// The row count of each segment of `table`, in catalog order.
    fn segment_rows(catalog: &Arc<RwLock<Catalog>>, table: &str) -> Vec<usize> {
        catalog
            .read()
            .unwrap()
            .get_table(table)
            .unwrap()
            .segments()
            .iter()
            .map(|segment| segment.row_count)
            .collect()
    }

    struct Folder {
        _dir: tempfile::TempDir,
        data_dir: std::path::PathBuf,
        folder: std::path::PathBuf,
        sink: IcebergSink,
        catalog: Arc<RwLock<Catalog>>,
    }

    async fn folder_of_three() -> Folder {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let folder = dir.path().join("parts");
        std::fs::create_dir_all(&folder).unwrap();
        write_parquet(&folder.join("part-2.parquet"), &[5, 6, 7], "c");
        write_parquet(&folder.join("part-0.parquet"), &[1], "a");
        write_parquet(&folder.join("part-1.parquet"), &[2, 3], "b");
        std::fs::write(folder.join("notes.txt"), "not data").unwrap();
        // A Hive-style directory is not entered.
        std::fs::create_dir_all(folder.join("day=1")).unwrap();
        write_parquet(&folder.join("day=1/part-9.parquet"), &[99], "z");
        let sink = local_sink(&data_dir).await;
        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
        Folder {
            _dir: dir,
            data_dir,
            folder,
            sink,
            catalog,
        }
    }

    #[tokio::test]
    async fn a_directory_loads_one_segment_per_file_in_name_order() {
        let f = folder_of_three().await;
        handle_load(
            &f.catalog,
            &f.data_dir,
            f.folder.to_str().unwrap(),
            "parts",
            &f.sink,
            &LoadRegistries::temporary().expect("temporary key store"),
        )
        .await
        .unwrap();
        // Name order: part-0 (1 row), part-1 (2 rows), part-2 (3 rows); the
        // notes file and the key=value directory are not loaded.
        assert_eq!(segment_rows(&f.catalog, "parts"), [1, 2, 3]);
        assert_eq!(f.sink.committed_data_files("parts").await.unwrap().len(), 3);
    }

    #[tokio::test]
    async fn a_glob_loads_the_matching_files() {
        let f = folder_of_three().await;
        let pattern = format!("{}/part-[01].parquet", f.folder.display());
        handle_load(
            &f.catalog,
            &f.data_dir,
            &pattern,
            "parts",
            &f.sink,
            &LoadRegistries::temporary().expect("temporary key store"),
        )
        .await
        .unwrap();
        assert_eq!(segment_rows(&f.catalog, "parts"), [1, 2]);
    }

    #[tokio::test]
    async fn a_mismatched_file_stops_the_load_and_names_the_file() {
        let f = folder_of_three().await;
        // Sorts between part-1 and part-2.
        std::fs::write(f.folder.join("part-1b.csv"), "id,other\n1,x\n").unwrap();
        let error = handle_load(
            &f.catalog,
            &f.data_dir,
            f.folder.to_str().unwrap(),
            "parts",
            &f.sink,
            &LoadRegistries::temporary().expect("temporary key store"),
        )
        .await
        .unwrap_err();
        let message = format!("{error:#}");
        assert!(message.contains("part-1b.csv"), "names the file: {message}");
        assert!(
            message.contains("2 of 4 files were loaded"),
            "says how many were loaded: {message}"
        );
        assert!(message.contains("schema mismatch"), "{message}");
        // The files before it stay loaded; none after it was read.
        assert_eq!(segment_rows(&f.catalog, "parts"), [1, 2]);
    }

    #[tokio::test]
    async fn a_directory_without_data_files_or_a_glob_without_matches_is_an_error() {
        let f = folder_of_three().await;
        let empty = f.folder.join("day=1/none");
        std::fs::create_dir_all(&empty).unwrap();
        for path in [
            empty.to_str().unwrap().to_owned(),
            format!("{}/nothing-*.parquet", f.folder.display()),
            format!("{}/missing.parquet", f.folder.display()),
        ] {
            assert!(
                handle_load(
                    &f.catalog,
                    &f.data_dir,
                    &path,
                    "parts",
                    &f.sink,
                    &LoadRegistries::temporary().expect("temporary key store")
                )
                .await
                .is_err(),
                "{path}"
            );
        }
        assert!(f.catalog.read().unwrap().get_table("parts").is_none());
    }

    #[tokio::test]
    async fn on_an_upsert_table_a_later_file_wins_for_a_repeated_key() {
        let f = folder_of_three().await;
        f.sink
            .create_table(
                &f.catalog,
                "keyed",
                &Schema::new(vec![
                    Field::new("id", DataType::Int64, true),
                    Field::new("name", DataType::Utf8View, true),
                ]),
                flaredb_engine::table_settings::TableSettings {
                    upsert: Some(flaredb_engine::upsert::UpsertConfig {
                        mode: flaredb_engine::upsert::UpsertMode::Full,
                        primary_key_columns: vec!["id".to_owned()],
                        comparison_column: None,
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        // Key 2 is in part-1 and again in the later key-overlap file.
        write_parquet(&f.folder.join("part-3.parquet"), &[2, 8], "later");
        std::fs::remove_dir_all(f.folder.join("day=1")).unwrap();
        let registries = LoadRegistries::temporary().expect("temporary key store");
        registries
            .pk_index
            .create_table_index(
                "keyed",
                &flaredb_engine::upsert::UpsertConfig {
                    mode: flaredb_engine::upsert::UpsertMode::Full,
                    primary_key_columns: vec!["id".to_owned()],
                    comparison_column: None,
                },
            )
            .unwrap();
        handle_load(
            &f.catalog,
            &f.data_dir,
            f.folder.to_str().unwrap(),
            "keyed",
            &f.sink,
            &registries,
        )
        .await
        .unwrap();

        let ids: Vec<String> = f
            .catalog
            .read()
            .unwrap()
            .get_table("keyed")
            .unwrap()
            .segments()
            .iter()
            .map(|segment| segment.id.clone())
            .collect();
        assert_eq!(ids.len(), 4);
        // part-1 (second segment) held keys 2 and 3: key 2 is now invalid there;
        // part-3 (fourth) keeps both of its rows.
        let valid = |segment: &str| -> Vec<u32> {
            flaredb_engine::bitmap_registry::get_bitmap(&registries.bitmaps, "keyed", segment)
                .unwrap()
                .iter()
                .collect()
        };
        assert_eq!(
            valid(&ids[1]),
            [1],
            "key 2 was overwritten by the later file"
        );
        assert_eq!(valid(&ids[3]), [0, 1]);
    }

    #[tokio::test]
    async fn a_glob_matching_one_file_still_names_it_in_a_mismatch_error() {
        let f = folder_of_three().await;
        let loaded = handle_load(
            &f.catalog,
            &f.data_dir,
            f.folder.join("part-0.parquet").to_str().unwrap(),
            "parts",
            &f.sink,
            &LoadRegistries::temporary().expect("temporary key store"),
        )
        .await;
        loaded.unwrap();
        std::fs::write(f.folder.join("other.csv"), "id,other\n1,x\n").unwrap();
        for (path, named) in [
            (f.folder.join("other.csv"), true),
            (f.folder.join("oth*.csv"), false),
        ] {
            let error = handle_load(
                &f.catalog,
                &f.data_dir,
                path.to_str().unwrap(),
                "parts",
                &f.sink,
                &LoadRegistries::temporary().expect("temporary key store"),
            )
            .await
            .unwrap_err();
            // A named file keeps the bare error; a glob's names the file.
            assert_eq!(error.to_string().contains("schema mismatch"), named);
            assert!(format!("{error:#}").contains("schema mismatch"));
            assert_eq!(format!("{error:#}").contains("other.csv"), !named);
        }
    }
}
