//! FLA-228: `.load` seals through the one seal function. A loaded file is one
//! Iceberg commit with its indexes built at load, so the first query already
//! uses the star-tree and no indexer job is needed.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use crate::common;

use common::{CLICKSTREAM_CSV, OptimizationTestHarness, clickstream_star_tree_config};
use datafusion::arrow::array::{AsArray as _, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use flaredb_engine::catalog::Catalog;
use flaredb_engine::file_load::{LoadProgress, LoadRegistries, load_files};
use flaredb_engine::iceberg_sink::IcebergSink;
use flaredb_engine::load_reader::{LoadReader, Piece};
use flaredb_engine::table_settings::TableSettings;
use flaredb_engine::upsert::{UpsertConfig, UpsertMode};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

#[tokio::test]
async fn a_loaded_file_is_one_commit_and_a_covered_group_by_uses_the_star_tree() {
    let harness = OptimizationTestHarness::builder()
        .table("t", CLICKSTREAM_CSV)
        .star_tree_config(clickstream_star_tree_config())
        .build()
        .await;
    let data_dir = harness.tmp_dir.path().join("data");

    let segment = {
        let catalog = harness.catalog.read().unwrap();
        let segments = catalog.get_table("t").unwrap().segments().to_vec();
        assert_eq!(segments.len(), 1);
        segments[0].clone()
    };
    let location = segment.parquet_location.as_str();
    assert!(
        std::path::Path::new(location).is_file(),
        "the segment's data file is the Iceberg data file: {location}"
    );

    // The load is one Iceberg snapshot whose data file is the segment's, read back
    // through the sink the session serves from.
    let sink = harness
        .ctx
        .state()
        .config()
        .get_extension::<IcebergSink>()
        .expect("the session carries the writer's sink");
    let table = sink.load_owned_table("t").await.unwrap();
    assert_eq!(table.metadata().snapshots().count(), 1);
    let files = sink.committed_data_files("t").await.unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].url, location);

    // No native data file, and the star-tree exists when the load returns.
    let segment_dir = data_dir.join("tables/t").join(&segment.id);
    assert!(!segment_dir.join("data.parquet").exists());
    assert!(!data_dir.join("tables/t/data.parquet").exists());
    assert!(
        flaredb_engine::index_state::recorded_sidecar(
            &data_dir.join("tables").join("t").join(&segment.id),
            &segment.indexes,
            flaredb_engine::index_state::SidecarKind::StarTree,
            None,
        )
        .expect("the load records its star-tree")
        .exists()
    );
    assert!(
        segment
            .indexes
            .star_tree
            .as_ref()
            .is_some_and(|state| state.size_bytes.is_some())
    );

    // A covered GROUP BY uses the index; no indexer ran in this test.
    harness
        .assert_uses_index("SELECT country, SUM(duration_ms) FROM t GROUP BY country")
        .await;
}

/// A load into a fresh data directory, with a pool of `limit` bytes of which the
/// load may hold 30%.
struct Bounded {
    dir: tempfile::TempDir,
    data_dir: PathBuf,
    sink: IcebergSink,
    catalog: Arc<RwLock<Catalog>>,
    registries: LoadRegistries,
    pool: Arc<dyn MemoryPool>,
}

/// What a load reported: the rows saved after each piece of a split file.
struct Loaded {
    result: anyhow::Result<usize>,
    pieces: Vec<usize>,
}

impl Bounded {
    async fn new(limit: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let sink = IcebergSink::open_writer_warehouse(&data_dir, None, "flaredb", None)
            .await
            .expect("open local warehouse sink");
        let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let registries = LoadRegistries {
            memory_pool: Arc::clone(&pool),
            ..LoadRegistries::temporary().expect("temporary key store")
        };
        Self {
            dir,
            data_dir,
            sink,
            catalog,
            registries,
            pool,
        }
    }

    /// Create table `t` with a `NOT NULL` id and a name, keyed by id when
    /// `upsert`.
    async fn table(&self, upsert: bool) {
        let upsert = upsert.then(|| UpsertConfig {
            mode: UpsertMode::Full,
            primary_key_columns: vec!["id".to_owned()],
            comparison_column: None,
        });
        if let Some(config) = &upsert {
            self.registries
                .pk_index
                .create_table_index("t", config)
                .unwrap();
        }
        self.sink
            .create_table(
                &self.catalog,
                "t",
                &Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("name", DataType::Utf8View, false),
                ]),
                TableSettings {
                    upsert,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }

    fn csv(&self, name: &str, rows: impl Iterator<Item = (String, String)>) -> PathBuf {
        let path = self.dir.path().join(name);
        let mut text = String::from("id,name\n");
        for (id, value) in rows {
            writeln!(text, "{id},{value}").unwrap();
        }
        std::fs::write(&path, text).unwrap();
        path
    }

    async fn load(&self, path: &Path) -> Loaded {
        let mut pieces = Vec::new();
        let result = load_files(
            &self.catalog,
            &self.data_dir,
            path.to_str().unwrap(),
            "t",
            &self.sink,
            &self.registries,
            |progress| {
                if let LoadProgress::Piece { saved_through, .. } = progress {
                    pieces.push(*saved_through);
                }
            },
        )
        .await;
        Loaded { result, pieces }
    }

    /// The `(id, name)` rows of each segment's data file, in segment order.
    fn segments(&self) -> Vec<(String, Vec<(i64, String)>)> {
        let segments = self
            .catalog
            .read()
            .unwrap()
            .get_table("t")
            .map(|table| table.segments().to_vec())
            .unwrap_or_default();
        segments
            .iter()
            .map(|segment| {
                let file = std::fs::File::open(&segment.parquet_location).unwrap();
                let reader = ParquetRecordBatchReaderBuilder::try_new(file)
                    .unwrap()
                    .build()
                    .unwrap();
                let mut rows = Vec::new();
                for batch in reader {
                    let batch = batch.unwrap();
                    let ids = batch.column(0).as_primitive::<Int64Type>();
                    for row in 0..batch.num_rows() {
                        let name = array_value_to_string(batch.column(1), row).unwrap();
                        rows.push((ids.value(row), name));
                    }
                }
                (segment.id.clone(), rows)
            })
            .collect()
    }

    /// The rows of an upsert table that are not replaced.
    fn valid_rows(&self) -> Vec<(i64, String)> {
        self.segments()
            .iter()
            .flat_map(|(segment, rows)| {
                let bitmap = flaredb_engine::bitmap_registry::get_bitmap(
                    &self.registries.bitmaps,
                    "t",
                    segment,
                )
                .unwrap();
                rows.iter()
                    .enumerate()
                    .filter(move |(doc, _)| bitmap.contains(u32::try_from(*doc).unwrap()))
                    .map(|(_, row)| row.clone())
            })
            .collect()
    }

    /// A Parquet file of `(id, name)` rows in row groups of `group` rows.
    /// Returns it with the compressed size of its largest row group.
    fn parquet(&self, rows: &[i64], group: usize) -> (PathBuf, usize) {
        let path = self.dir.path().join("groups.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let properties = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_dictionary_enabled(false)
            .build();
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(&path).unwrap(),
            Arc::clone(&schema),
            Some(properties),
        )
        .unwrap();
        for (number, ids) in rows.chunks(group).enumerate() {
            let names = ids
                .iter()
                .enumerate()
                .map(|(row, _)| name_at(number * group + row));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(ids.to_vec())),
                    Arc::new(StringArray::from_iter_values(names)),
                ],
            )
            .unwrap();
            writer.write(&batch).unwrap();
            writer.flush().unwrap();
        }
        let largest = writer
            .close()
            .unwrap()
            .row_groups()
            .iter()
            .map(|group| usize::try_from(group.compressed_size()).unwrap())
            .max()
            .unwrap();
        (path, largest)
    }

    fn file_order_rows(&self) -> Vec<i64> {
        self.segments()
            .iter()
            .flat_map(|(_, rows)| rows.iter().map(|(id, _)| *id))
            .collect()
    }
}

const ROWS: i64 = 200_000;

/// What a load is charged for a piece's rows: twice their buffers, each once.
fn rows_charge(piece: &Piece) -> usize {
    let mut buffers = std::collections::HashMap::new();
    for batch in piece.batches() {
        for column in batch.columns() {
            for buffer in column.to_data().buffers() {
                buffers.insert(buffer.data_ptr().as_ptr() as usize, buffer.capacity());
            }
        }
    }
    2 * buffers.values().sum::<usize>()
}

/// A name that compresses poorly, so a row group stays large in the file.
fn name_at(row: usize) -> String {
    let mixed = (row as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    format!(
        "{mixed:016x}{:016x}",
        mixed.wrapping_mul(0xBF58_476D_1CE4_E5B9)
    )
}

fn numbered(rows: i64) -> impl Iterator<Item = (String, String)> {
    (0..rows).map(|id| (id.to_string(), format!("name-{id:032}")))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_over_the_share_is_saved_in_pieces_in_file_order() {
    let small = Bounded::new(20 << 20).await;
    small.table(false).await;
    let path = small.csv("rows.csv", numbered(ROWS));
    let loaded = small.load(&path).await;
    assert_eq!(loaded.result.unwrap(), 200_000);
    let segments = small.segments();
    assert!(segments.len() > 1, "{} segments", segments.len());
    assert_eq!(loaded.pieces.len(), segments.len(), "one report a piece");
    assert_eq!(loaded.pieces.last(), Some(&200_000));
    assert_eq!(small.file_order_rows(), (0..ROWS).collect::<Vec<_>>());
    assert_eq!(small.pool.reserved(), 0);
    let table = small.sink.load_owned_table("t").await.unwrap();
    assert_eq!(table.metadata().snapshots().count(), segments.len());

    // The same file in a share it fits: one segment, one commit, no piece line.
    let large = Bounded::new(1 << 30).await;
    large.table(false).await;
    let loaded = large.load(&path).await;
    assert_eq!(loaded.result.unwrap(), 200_000);
    assert_eq!(large.segments().len(), 1);
    assert!(loaded.pieces.is_empty());
    assert_eq!(large.pool.reserved(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_null_late_in_a_split_file_keeps_the_earlier_pieces_and_says_which_rows() {
    let rows = || {
        numbered(ROWS).map(|(id, name)| {
            if id == "190000" {
                (String::new(), name)
            } else {
                (id, name)
            }
        })
    };
    let small = Bounded::new(20 << 20).await;
    small.table(false).await;
    let path = small.csv("rows.csv", rows());
    let error = format!("{:#}", small.load(&path).await.result.unwrap_err());
    let saved = small.file_order_rows();
    assert!(
        !saved.is_empty() && saved.len() < 190_000,
        "{}",
        saved.len()
    );
    assert!(
        error.contains(&format!("rows 1 to {} of", saved.len())),
        "{error}"
    );
    assert!(saved.iter().copied().eq((0..).take(saved.len())));
    assert_eq!(small.pool.reserved(), 0, "released by a failed load");

    // A file that fits saves nothing.
    let large = Bounded::new(1 << 30).await;
    large.table(false).await;
    large.load(&path).await.result.unwrap_err();
    assert!(large.segments().is_empty());
    assert_eq!(large.pool.reserved(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_group_over_the_share_is_refused_before_anything_is_saved() {
    let small = Bounded::new(4 << 20).await;
    small.table(false).await;
    let path = small.dir.path().join("rows.parquet");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        Arc::clone(&schema),
        None,
    )
    .unwrap();
    // A small row group, then one of about 4 MB against a share of 1.2 MB.
    for (first, rows) in [(0_i64, 1_000_i64), (1_000, 100_000)] {
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(first..first + rows)),
                Arc::new(StringArray::from_iter_values(
                    (first..first + rows).map(|id| format!("name-{id:032}")),
                )),
            ],
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
    let error = format!("{:#}", small.load(&path).await.result.unwrap_err());
    assert!(
        error.contains("row group") && error.contains("--memory-limit"),
        "{error}"
    );
    assert!(small.segments().is_empty());
    assert_eq!(small.pool.reserved(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_over_the_share_is_refused_before_anything_is_saved() {
    let small = Bounded::new(1 << 20).await;
    small.table(false).await;
    let path = small.csv("rows.csv", numbered(ROWS));
    let error = format!("{:#}", small.load(&path).await.result.unwrap_err());
    assert!(
        error.contains("does not fit") && error.contains("--memory-limit"),
        "{error}"
    );
    assert!(small.segments().is_empty());
    assert_eq!(small.pool.reserved(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_key_repeated_in_two_pieces_keeps_only_the_later_row() {
    let small = Bounded::new(20 << 20).await;
    small.table(true).await;
    let path = small.csv(
        "rows.csv",
        numbered(ROWS).chain([("0".to_owned(), "newest".to_owned())]),
    );
    small.load(&path).await.result.unwrap();
    let segments = small.segments();
    assert!(segments.len() > 1);
    let valid = small.valid_rows();
    assert_eq!(valid.len(), 200_000);
    let zero: Vec<&str> = valid
        .iter()
        .filter(|(id, _)| *id == 0)
        .map(|(_, name)| name.as_str())
        .collect();
    assert_eq!(zero, ["newest"]);
    assert_eq!(small.pool.reserved(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_load_releases_its_memory() {
    let small = Bounded::new(20 << 20).await;
    let path = small.csv("rows.csv", numbered(ROWS));
    let mut reader = LoadReader::open(&path, None, None, &small.pool, 0)
        .await
        .unwrap();
    let piece = reader.next_piece().await.unwrap().unwrap();
    assert!(small.pool.reserved() > 0);
    // Dropped part way, with a piece held and ranges read ahead.
    drop(reader);
    drop(piece);
    assert_eq!(small.pool.reserved(), 0);
}

/// A range holds its row group while it reads, so the load charges it.
#[tokio::test(flavor = "multi_thread")]
async fn a_piece_of_a_parquet_file_is_charged_with_its_row_group() {
    let limit = 20 << 20;
    let small = Bounded::new(limit).await;
    let ids: Vec<i64> = (0..ROWS).collect();
    let (path, row_group) = small.parquet(&ids, 50_000);
    let share = limit / 100 * 30;
    assert!(
        row_group > share / 4 && row_group < share / 2,
        "{row_group}"
    );

    let mut reader = LoadReader::open(&path, None, None, &small.pool, 0)
        .await
        .unwrap();
    let mut pieces = 0;
    while let Some(piece) = reader.next_piece().await.unwrap() {
        let rows_charge = rows_charge(&piece);
        let charged = small.pool.reserved();
        assert!(charged <= share, "{charged} of {share}");
        if !piece.is_last() {
            assert!(
                charged >= rows_charge + row_group,
                "{charged} does not hold {row_group} beside {rows_charge}"
            );
        }
        pieces += 1;
    }
    assert!(pieces > 1, "{pieces} pieces");
    drop(reader);
    assert_eq!(small.pool.reserved(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_split_parquet_file_keeps_file_order_and_the_last_row_of_a_key() {
    let mut ids: Vec<i64> = (0..ROWS).collect();
    ids.push(0);

    let append = Bounded::new(20 << 20).await;
    append.table(false).await;
    let (path, _) = append.parquet(&ids, 50_000);
    assert_eq!(append.load(&path).await.result.unwrap(), ids.len());
    assert!(append.segments().len() > 1);
    assert_eq!(append.file_order_rows(), ids);
    assert_eq!(append.pool.reserved(), 0);

    let upsert = Bounded::new(20 << 20).await;
    upsert.table(true).await;
    let (path, _) = upsert.parquet(&ids, 50_000);
    upsert.load(&path).await.result.unwrap();
    assert!(upsert.segments().len() > 1);
    let zero: Vec<String> = upsert
        .valid_rows()
        .into_iter()
        .filter_map(|(id, name)| (id == 0).then_some(name))
        .collect();
    assert_eq!(zero, [name_at(200_000)]);
    assert_eq!(upsert.valid_rows().len(), 200_000);
    assert_eq!(upsert.pool.reserved(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_group_that_leaves_no_room_for_a_batch_is_refused_before_anything_is_saved() {
    let ids: Vec<i64> = (0..20_000).collect();
    let probe = Bounded::new(1 << 30).await;
    let (_, row_group) = probe.parquet(&ids, 20_000);

    // The row group fits the share, with 100 KB to spare for 8192 rows.
    let small = Bounded::new((row_group + 100_000) / 30 * 100).await;
    small.table(false).await;
    let (path, _) = small.parquet(&ids, 20_000);
    let error = format!("{:#}", small.load(&path).await.result.unwrap_err());
    assert!(
        error.contains("does not fit") && error.contains("smaller row groups"),
        "{error}"
    );
    assert!(small.segments().is_empty());
    assert_eq!(small.pool.reserved(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_parquet_load_releases_its_row_groups() {
    let small = Bounded::new(20 << 20).await;
    let ids: Vec<i64> = (0..ROWS).collect();
    let (path, _) = small.parquet(&ids, 20_000);
    let mut reader = LoadReader::open(&path, None, None, &small.pool, 0)
        .await
        .unwrap();
    let piece = reader.next_piece().await.unwrap().unwrap();
    assert!(small.pool.reserved() > 0);
    drop(reader);
    drop(piece);
    assert_eq!(small.pool.reserved(), 0);
}

/// Row groups held by reading ahead do not split a file that fits. Without giving
/// the read-ahead up this case splits in about 4 loads of 10, so ten are run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parquet_file_that_just_fits_is_one_piece() {
    let ids: Vec<i64> = (0..300_000).collect();
    let probe = Bounded::new(1 << 30).await;
    let (path, row_group) = probe.parquet(&ids, 50_000);
    let mut reader = LoadReader::open(&path, None, None, &probe.pool, 0)
        .await
        .unwrap();
    let whole = reader.next_piece().await.unwrap().unwrap();
    assert!(whole.is_last());
    let needed = rows_charge(&whole) + row_group;

    // A share 1% above the rows and one row group.
    let small = Bounded::new((needed + needed / 100) / 30 * 100 + 100).await;
    let (path, _) = small.parquet(&ids, 50_000);
    for round in 0..10 {
        let mut reader = LoadReader::open(&path, None, None, &small.pool, 0)
            .await
            .unwrap();
        let piece = reader.next_piece().await.unwrap().unwrap();
        assert!(piece.is_last(), "round {round}: {} rows", piece.num_rows());
        assert_eq!(piece.num_rows(), ids.len());
    }
    assert_eq!(small.pool.reserved(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_parquet_file_is_read_ahead_again_after_its_first_piece() {
    let small = Bounded::new(20 << 20).await;
    let ids: Vec<i64> = (0..ROWS).collect();
    let (path, row_group) = small.parquet(&ids, 20_000);
    let mut reader = LoadReader::open(&path, None, None, &small.pool, 0)
        .await
        .unwrap();
    // What is charged beyond a piece's own rows, in row groups.
    let mut beyond = Vec::new();
    while let Some(piece) = reader.next_piece().await.unwrap() {
        if !piece.is_last() {
            beyond.push((small.pool.reserved() - rows_charge(&piece)) / row_group);
        }
    }
    // The first piece ends up read alone; later ones hold up to three ranges
    // read ahead, which is what half the share allows here.
    assert_eq!(beyond[0], 1, "{beyond:?}");
    assert!(beyond[1..].iter().any(|&groups| groups >= 3), "{beyond:?}");
}
