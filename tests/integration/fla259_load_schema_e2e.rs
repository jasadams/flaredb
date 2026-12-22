//! FLA-259: `.load` reads a file into the table's declared schema. Columns are
//! matched by name, CSV values are read as the declared types, and a file is
//! refused only when it actually breaks the schema, before anything is committed.

use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use rust_olap::catalog::Catalog;
use rust_olap::file_load::{LoadRegistries, load_file};
use rust_olap::iceberg_sink::IcebergSink;
use rust_olap::table_settings::TableSettings;
use rust_olap::upsert::{UpsertConfig, UpsertMode};

struct Fixture {
    dir: tempfile::TempDir,
    data_dir: PathBuf,
    sink: IcebergSink,
    catalog: Arc<RwLock<Catalog>>,
    registries: LoadRegistries,
}

impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let sink = IcebergSink::open_writer_warehouse(&data_dir, None, "flaredb", None)
            .await
            .unwrap();
        Self {
            catalog: Arc::new(RwLock::new(Catalog::new(&data_dir))),
            registries: LoadRegistries::temporary().unwrap(),
            dir,
            data_dir,
            sink,
        }
    }

    async fn create(&self, table: &str, fields: Vec<Field>, settings: TableSettings) {
        if let Some(upsert) = &settings.upsert {
            self.registries
                .pk_index
                .create_table_index(table, upsert)
                .unwrap();
        }
        self.sink
            .create_table(&self.catalog, table, &Schema::new(fields), settings)
            .await
            .unwrap();
    }

    fn file(&self, name: &str, content: &str) -> PathBuf {
        let path = self.dir.path().join(name);
        std::fs::write(&path, content).unwrap();
        path
    }

    fn parquet(&self, name: &str, batch: &RecordBatch) -> PathBuf {
        let path = self.dir.path().join(name);
        let file = std::fs::File::create(&path).unwrap();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
        path
    }

    async fn load(&self, table: &str, path: &Path) -> anyhow::Result<usize> {
        load_file(
            &self.catalog,
            &self.data_dir,
            path,
            table,
            &self.sink,
            &self.registries,
        )
        .await
    }

    /// The rows of the table's committed data files, ordered by `id`.
    async fn rows(&self, table: &str) -> String {
        let urls: Vec<String> = self
            .sink
            .committed_data_files(table)
            .await
            .unwrap()
            .into_iter()
            .map(|file| file.url)
            .collect();
        let batches = SessionContext::new()
            .read_parquet(urls, ParquetReadOptions::default())
            .await
            .unwrap()
            .sort(vec![datafusion::prelude::col("id").sort(true, false)])
            .unwrap()
            .collect()
            .await
            .unwrap();
        pretty_format_batches(&batches).unwrap().to_string()
    }

    async fn snapshots(&self, table: &str) -> usize {
        let table = self.sink.load_owned_table(table).await.unwrap();
        table.metadata().snapshots().count()
    }

    /// Load a file that must be refused, leaving the table as it was.
    async fn refused(&self, table: &str, path: &Path) -> String {
        let before = self.snapshots(table).await;
        let segments = self.segments(table);
        let error = format!("{:#}", self.load(table, path).await.unwrap_err());
        assert_eq!(
            self.snapshots(table).await,
            before,
            "nothing was committed: {error}"
        );
        assert_eq!(self.segments(table), segments, "{error}");
        error
    }

    fn segments(&self, table: &str) -> usize {
        let catalog = self.catalog.read().unwrap();
        catalog.get_table(table).unwrap().segments().len()
    }
}

fn id_name() -> Vec<Field> {
    vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]
}

fn upsert_on_id() -> TableSettings {
    TableSettings {
        upsert: Some(UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["id".to_owned()],
            comparison_column: None,
            max_entries: None,
        }),
        ..TableSettings::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_csv_loads_into_not_null_columns_and_a_real_null_is_refused_by_name() {
    let t = Fixture::new().await;
    t.create("t", id_name(), upsert_on_id()).await;

    // Digits in a text column are read as the declared text.
    let good = t.file("good.csv", "id,name\n1,007\n2,bob\n");
    assert_eq!(t.load("t", &good).await.unwrap(), 2);
    let rows = t.rows("t").await;
    assert!(rows.contains("| 1  | 007  |"), "{rows}");

    let null_key = t.file("null_key.csv", "id,name\n3,carol\n,dan\n,eve\n");
    let error = t.refused("t", &null_key).await;
    assert!(
        error.contains("column 'id' is declared NOT NULL")
            && error.contains("null_key.csv has 2 empty or null value(s)"),
        "{error}"
    );

    // A column that is empty in every row is the same refusal.
    let all_empty = t.file("all_empty.csv", "id,name\n3,\n4,\n");
    let error = t.refused("t", &all_empty).await;
    assert!(
        error.contains("column 'name' is declared NOT NULL"),
        "{error}"
    );
}

#[tokio::test]
async fn columns_are_matched_by_name_whatever_the_header_order() {
    let t = Fixture::new().await;
    t.create("t", id_name(), TableSettings::default()).await;
    let reordered = t.file("reordered.csv", "name,id\nalice,1\nbob,2\n");
    t.load("t", &reordered).await.unwrap();
    let rows = t.rows("t").await;
    assert!(
        rows.contains("| 1  | alice |") && rows.contains("| 2  | bob   |"),
        "{rows}"
    );
}

#[tokio::test]
async fn a_table_with_a_transform_loads_a_reordered_header() {
    let t = Fixture::new().await;
    let transforms =
        serde_json::from_str(r#"[{"columnName":"day","transformFunction":"substr(at, 0, 10)"}]"#)
            .unwrap();
    t.create(
        "t",
        vec![
            Field::new("id", DataType::Int64, false),
            Field::new("at", DataType::Utf8, false),
        ],
        TableSettings {
            transforms: Some(transforms),
            ..TableSettings::default()
        },
    )
    .await;
    let csv = t.file("events.csv", "at,id\n2026-12-22T10:00:00,7\n");
    t.load("t", &csv).await.unwrap();
    let rows = t.rows("t").await;
    assert!(
        rows.contains("| 7  | 2026-12-22T10:00:00 | 2026-12-22 |"),
        "{rows}"
    );

    let lacking = t.file("lacking.csv", "at\n2026-12-22T10:00:00\n");
    let error = t.refused("t", &lacking).await;
    assert!(
        error.contains("missing field 'id'") && !error.contains("missing field 'day'"),
        "{error}"
    );
    assert!(
        !error.contains("nullability mismatch for field 'at'"),
        "{error}"
    );
}

#[tokio::test]
async fn a_file_with_wrong_columns_is_not_reported_as_a_nullability_problem() {
    let t = Fixture::new().await;
    t.create("t", id_name(), TableSettings::default()).await;
    let extra = t.file("extra.csv", "id,name,extra\n1,alice,x\n");
    let error = t.refused("t", &extra).await;
    assert!(error.contains("unexpected field 'extra'"), "{error}");
    assert!(!error.contains("nullability mismatch"), "{error}");
    assert!(!error.contains("type mismatch"), "{error}");
}

#[tokio::test]
async fn a_short_row_is_reported_as_the_reader_saw_it() {
    let t = Fixture::new().await;
    t.create("t", id_name(), TableSettings::default()).await;
    let short = t.file("short.csv", "name,id\nalice,1\nbob\n");
    let error = t.refused("t", &short).await;
    assert!(
        error.starts_with("failed to read ") && error.contains("short.csv"),
        "{error}"
    );
    assert!(!error.contains("locating the bad value"), "{error}");
}

#[tokio::test]
async fn an_unreadable_value_names_the_file_column_and_value() {
    let t = Fixture::new().await;
    t.create("t", id_name(), TableSettings::default()).await;
    let bad = t.file("bad.csv", "name,id\nalice,1\nbob,twelve\n");
    let error = t.refused("t", &bad).await;
    assert!(
        error.contains("bad.csv: column 'id' is declared Int64, but data row 2 has 'twelve'"),
        "{error}"
    );
}

/// The culprit is found by the CSV reader's own rules, which refuse `yes` as a
/// Boolean.
#[tokio::test]
async fn a_value_only_the_csv_reader_refuses_names_its_column() {
    let t = Fixture::new().await;
    t.create(
        "t",
        vec![
            Field::new("id", DataType::Int64, true),
            Field::new("active", DataType::Boolean, true),
        ],
        TableSettings::default(),
    )
    .await;
    let bad = t.file("flags.csv", "id,active\n1,true\n2,yes\n");
    let error = t.refused("t", &bad).await;
    assert!(
        error.contains("column 'active' is declared Boolean, but data row 2 has 'yes'"),
        "{error}"
    );
}

/// The CSV reader accepts `1e2` as a decimal, so it is not blamed for a bad
/// value further on.
#[tokio::test]
async fn a_value_the_csv_reader_accepts_is_not_blamed() {
    let t = Fixture::new().await;
    t.create(
        "t",
        vec![
            Field::new("price", DataType::Decimal128(10, 2), true),
            Field::new("id", DataType::Int64, true),
        ],
        TableSettings::default(),
    )
    .await;
    let bad = t.file("prices.csv", "price,id\n1e2,1\n2.50,two\n");
    let error = t.refused("t", &bad).await;
    assert!(
        error.contains("column 'id' is declared Int64, but data row 2 has 'two'"),
        "{error}"
    );
}

#[tokio::test]
async fn a_repeated_header_name_and_a_type_csv_cannot_hold_are_refused() {
    let t = Fixture::new().await;
    t.create("t", id_name(), TableSettings::default()).await;
    let repeated = t.file("repeated.csv", "id,name,id\n1,a,2\n");
    let error = t.refused("t", &repeated).await;
    assert!(
        error.contains("names column 'id' more than once"),
        "{error}"
    );

    let tags = Field::new("tags", DataType::new_list(DataType::Utf8, true), true);
    t.create(
        "l",
        vec![Field::new("id", DataType::Int64, true), tags],
        TableSettings::default(),
    )
    .await;
    let csv = t.file("tags.csv", "id,tags\n1,a\n");
    let error = t.refused("l", &csv).await;
    assert!(
        error.contains("column 'tags' is declared List") && error.contains("CSV file cannot hold"),
        "{error}"
    );
}

#[tokio::test]
async fn a_parquet_file_is_checked_against_its_values_not_its_nullability() {
    let t = Fixture::new().await;
    t.create("t", id_name(), TableSettings::default()).await;
    // Optional columns, as most writers produce, in another order.
    let optional = Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, true),
        Field::new("id", DataType::Int64, true),
    ]));
    let batch = |ids: Vec<Option<i64>>| {
        let names = vec!["a"; ids.len()];
        RecordBatch::try_new(
            Arc::clone(&optional),
            vec![
                Arc::new(StringArray::from(names)),
                Arc::new(Int64Array::from(ids)),
            ],
        )
        .unwrap()
    };
    let good = t.parquet("good.parquet", &batch(vec![Some(1)]));
    t.load("t", &good).await.unwrap();
    assert!(t.rows("t").await.contains("| 1  | a    |"));

    let bad = t.parquet("bad.parquet", &batch(vec![Some(2), None]));
    let error = t.refused("t", &bad).await;
    assert!(
        error.contains("column 'id' is declared NOT NULL") && error.contains("has 1 empty or null"),
        "{error}"
    );

    // Required columns load into a nullable table too.
    t.create(
        "n",
        vec![Field::new("id", DataType::Int64, true)],
        TableSettings::default(),
    )
    .await;
    let required = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![5]))],
    )
    .unwrap();
    let file = t.parquet("required.parquet", &required);
    t.load("n", &file).await.unwrap();
}

/// A file large enough for the scan to be split into parts keeps its row order:
/// an upsert load resolves a repeated key by it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_large_file_is_read_in_file_order() {
    use std::fmt::Write as _;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("large.csv");
    let rows = 600_000_i64;
    let mut content = String::from("id,pad\n");
    for id in 0..rows {
        writeln!(content, "{id},abcdefghijklmnopqrstuvwxyz").unwrap();
    }
    std::fs::write(&path, content).unwrap();

    assert_read_in_order(&path, rows).await;
}

/// The same for a Parquet file split between parts by its row groups.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_large_parquet_file_is_read_in_file_order() {
    use datafusion::parquet::file::properties::WriterProperties;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("large.parquet");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("pad", DataType::Utf8, true),
    ]));
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(20_000))
        .set_dictionary_enabled(false)
        .build();
    let file = std::fs::File::create(&path).unwrap();
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(properties)).unwrap();
    let rows = 1_000_000_i64;
    for start in (0..rows).step_by(20_000) {
        let ids: Vec<i64> = (start..start + 20_000).collect();
        let pad = vec!["abcdefghijklmnopqrstuvwxyz"; ids.len()];
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(pad)),
            ],
        )
        .unwrap();
        writer.write(&batch).unwrap();
    }
    writer.close().unwrap();
    assert!(std::fs::metadata(&path).unwrap().len() > 20 * 1024 * 1024);

    assert_read_in_order(&path, rows).await;
}

async fn assert_read_in_order(path: &Path, rows: i64) {
    let (_, batches) = rust_olap::segment::read_source_batches(path, None)
        .await
        .unwrap();
    let ids: Vec<i64> = batches
        .iter()
        .flat_map(|batch| {
            let ids = batch.column(0).as_any().downcast_ref::<Int64Array>();
            ids.unwrap().values().iter().copied()
        })
        .collect();
    assert_eq!(ids.len(), usize::try_from(rows).unwrap());
    assert!(ids.is_sorted(), "rows were reordered by the read");
}
