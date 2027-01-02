//! A merge whose commit or rows go wrong, against a catalog that misbehaves.

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::memory_pool::UnboundedMemoryPool;
use iceberg::CatalogBuilder as _;
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};

use super::{MergeConfig, MergeControl, MergeOutcome, Merger};
use crate::catalog::{Catalog, SegmentMetadata};
use crate::iceberg_sink::{IcebergSink, OffsetWatermark, SegmentCommit, SegmentWriteConfig};
use crate::index_state::SegmentIndexes;
use crate::indexer::{IndexQueue, run_merge, run_removal};
use crate::ingestion::live_table::{LiveTable, new_live_table_registry, register_live_table};
use crate::table_settings::TableSettings;
use crate::test_utils::CommitFaultCatalog;
use tokio_util::sync::CancellationToken;

const TABLE: &str = "events";

struct Setup {
    directory: tempfile::TempDir,
    fault: Arc<CommitFaultCatalog>,
    merger: Merger,
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("city", DataType::Utf8, false),
    ]))
}

/// Three saved files of ten rows, which together make a full file of the
/// table's limit of thirty.
async fn setup() -> Setup {
    let directory = tempfile::tempdir().unwrap();
    let inner = MemoryCatalogBuilder::default()
        .with_storage_factory(Arc::new(iceberg::io::LocalFsStorageFactory))
        .load(
            "owned",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_owned(),
                directory
                    .path()
                    .join("warehouse")
                    .to_str()
                    .unwrap()
                    .to_owned(),
            )]),
        )
        .await
        .unwrap();
    let fault = CommitFaultCatalog::new(Arc::new(inner));
    let sink = Arc::new(IcebergSink::with_catalog(
        Arc::clone(&fault) as Arc<dyn iceberg::Catalog>,
        "merge",
    ));
    let settings = TableSettings {
        sorted_column: Some("id".to_owned()),
        merge: Some(MergeConfig {
            max_file_rows: NonZeroU64::new(30),
            max_file_bytes: None,
        }),
        ..TableSettings::default()
    };
    let uuid = uuid::Uuid::now_v7().to_string();
    sink.create_iceberg_table(TABLE, &schema(), &settings, &uuid)
        .await
        .unwrap();
    let mut catalog = Catalog::new(directory.path());
    catalog
        .create_table_with_uuid(TABLE, &schema(), settings, &uuid)
        .unwrap();
    for file in 0..3_i64 {
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    (0..10).map(|row| row * 3 + file),
                )),
                Arc::new(StringArray::from_iter_values(
                    (0..10).map(|row| format!("city-{file}-{row}")),
                )),
            ],
        )
        .unwrap();
        let committed = sink
            .commit_segment_file(
                SegmentCommit {
                    table: TABLE,
                    arrow_schema: &schema(),
                    batches: std::slice::from_ref(&batch),
                    segment_id: &format!("save-{file}"),
                    watermark: &OffsetWatermark::new(TABLE, Vec::new()),
                    schema_id: 0,
                    write_config: SegmentWriteConfig {
                        sorted_column: Some("id"),
                        ..SegmentWriteConfig::default()
                    },
                },
                &[],
                Some(&uuid),
            )
            .await
            .unwrap();
        catalog
            .add_segment(
                TABLE,
                SegmentMetadata {
                    id: committed.id,
                    row_count: 10,
                    size_bytes: committed.size_bytes,
                    parquet_location: committed.url,
                    indexes: SegmentIndexes::default(),
                    sorted: committed.sorted,
                },
            )
            .unwrap();
    }
    let merger = Merger {
        catalog: Arc::new(RwLock::new(catalog)),
        data_dir: directory.path().to_path_buf(),
        sink,
        providers: None,
        object_store_config: None,
        memory_pool: Arc::new(UnboundedMemoryPool::default()),
        control: Arc::new(MergeControl::default()),
    };
    Setup {
        directory,
        fault,
        merger,
    }
}

impl Setup {
    fn segments(&self) -> Vec<SegmentMetadata> {
        self.merger
            .catalog
            .read()
            .unwrap()
            .get_table(TABLE)
            .unwrap()
            .segments()
            .to_vec()
    }

    fn data_files(&self) -> Vec<PathBuf> {
        fn under(directory: &Path, files: &mut Vec<PathBuf>) {
            for entry in std::fs::read_dir(directory).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    under(&path, files);
                } else if path.extension().is_some_and(|e| e == "parquet") {
                    files.push(path);
                }
            }
        }
        let mut files = Vec::new();
        under(&self.directory.path().join("warehouse"), &mut files);
        files
    }

    fn index_folders(&self) -> usize {
        std::fs::read_dir(self.directory.path().join("tables").join(TABLE))
            .map_or(0, Iterator::count)
    }

    async fn live_files(&self) -> usize {
        self.merger
            .sink
            .capture_committed_snapshot(TABLE)
            .await
            .unwrap()
            .unwrap()
            .data_files
            .len()
    }

    /// The table is as the three saves left it, with nothing of a merge.
    async fn assert_untouched(&self) {
        assert_eq!(self.segments().len(), 3);
        assert_eq!(self.live_files().await, 3);
        assert_eq!(self.data_files().len(), 3);
        assert_eq!(self.index_folders(), 0);
    }

    async fn assert_merged(&self) {
        let segments = self.segments();
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].row_count, 30);
        assert_eq!(segments[0].sorted.as_ref().unwrap().column, "id");
        assert_eq!(self.live_files().await, 1);
        assert_eq!(self.index_folders(), 1);
    }

    async fn merge(&self) -> anyhow::Result<Option<String>> {
        merge(&self.merger).await
    }
}

/// One merge, followed to the end of its commit: the merged segment's id.
async fn merge(merger: &Merger) -> anyhow::Result<Option<String>> {
    let mut outcome = merger.merge_table(TABLE).await?;
    if let MergeOutcome::CommitUnknown(commit) = outcome {
        outcome = commit.settle().await?;
    }
    Ok(match outcome {
        MergeOutcome::Merged(segment) => Some(segment),
        _ => None,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_files_become_one() {
    let setup = setup().await;
    assert!(setup.merge().await.unwrap().is_some());
    setup.assert_merged().await;
    assert_eq!(setup.merge().await.unwrap(), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_commit_leaves_the_table_and_is_tried_again() {
    let setup = setup().await;
    setup
        .fault
        .fail_next_update(iceberg::ErrorKind::TableNotFound);
    setup.merge().await.unwrap_err();
    setup.assert_untouched().await;

    setup.merge().await.unwrap().unwrap();
    setup.assert_merged().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_of_unknown_outcome_is_repeated_and_adds_the_rows_once() {
    for applied in [false, true] {
        let setup = setup().await;
        if applied {
            setup.fault.lose_next_update_response();
        } else {
            setup.fault.fail_next_update(iceberg::ErrorKind::Unexpected);
        }
        setup.merge().await.unwrap().unwrap();
        setup.assert_merged().await;
        assert_eq!(setup.data_files().len(), 4, "applied {applied}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_commit_of_unknown_outcome_keeps_its_file_and_folder() {
    for applied in [false, true] {
        let setup = setup().await;
        if applied {
            setup.fault.lose_next_update_response();
        } else {
            setup.fault.fail_next_update(iceberg::ErrorKind::Unexpected);
        }
        let merger = setup.merger.clone();
        let merging = tokio::spawn(async move { merge(&merger).await });
        // The first wait before the commit is repeated is a second.
        while setup.index_folders() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
        let blocked = setup.merger.control.block(TABLE).await;

        assert_eq!(merging.await.unwrap().unwrap(), None);
        assert!(setup.merger.control.is_unresolved(TABLE));
        assert_eq!(setup.data_files().len(), 4);
        assert_eq!(setup.index_folders(), 1);
        assert_eq!(setup.segments().len(), 3);
        assert_eq!(setup.live_files().await, if applied { 1 } else { 3 });
        drop(blocked);
        // No other merge until the table is read from Iceberg again.
        assert_eq!(setup.merge().await.unwrap(), None);
    }
}

/// A merge called off while its commit is sent, which did not land: no snapshot
/// names its file, so the removal of old history cannot find it. It is left, as
/// after a kill.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_called_off_before_it_lands_leaves_a_file_no_removal_finds() {
    let setup = setup().await;
    let inputs = setup.data_files();
    let control = Arc::clone(&setup.merger.control);
    setup.fault.on_next_update(move || control.cancel_current());
    setup.fault.fail_next_update(iceberg::ErrorKind::Unexpected);
    assert_eq!(setup.merge().await.unwrap(), None);
    assert_eq!(setup.live_files().await, 3);
    let left: Vec<_> = setup
        .data_files()
        .into_iter()
        .filter(|file| !inputs.contains(file))
        .collect();
    assert_eq!(left.len(), 1);

    crate::expiry::expire(
        &setup.merger.sink,
        setup.directory.path(),
        TABLE,
        much_later(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert!(left[0].exists());
    assert_eq!(setup.data_files().len(), 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_that_cannot_read_an_input_leaves_no_file() {
    let setup = setup().await;
    let input = setup.segments()[1].parquet_location.clone();
    let mut bytes = std::fs::read(&input).unwrap();
    let good = bytes.clone();
    // The first pages; the footer still reads.
    bytes[4..40].fill(0xff);
    std::fs::write(&input, &bytes).unwrap();
    setup.merge().await.unwrap_err();
    setup.assert_untouched().await;

    std::fs::write(&input, good).unwrap();
    setup.merge().await.unwrap().unwrap();
    setup.assert_merged().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_called_off_while_it_writes_leaves_no_file() {
    let setup = setup().await;
    let control = Arc::clone(&setup.merger.control);
    setup.fault.on_next_load(move || control.cancel_current());
    assert_eq!(setup.merge().await.unwrap(), None);
    setup.assert_untouched().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_prepared_for_other_settings_is_thrown_away() {
    let setup = setup().await;
    let catalog = Arc::clone(&setup.merger.catalog);
    setup.fault.on_next_load(move || {
        catalog
            .write()
            .unwrap()
            .apply_config(TABLE, |settings| {
                settings.inverted_columns = Some(vec!["city".to_owned()]);
            })
            .unwrap();
    });
    assert_eq!(setup.merge().await.unwrap(), None);
    setup.assert_untouched().await;
}

/// A setting that changes between the last check and the swap: the merged file
/// is queued for what it is missing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_index_asked_for_during_the_commit_is_queued_for_the_merged_file() {
    let setup = setup().await;
    let catalog = Arc::clone(&setup.merger.catalog);
    setup.fault.on_next_update(move || {
        catalog
            .write()
            .unwrap()
            .apply_config(TABLE, |settings| {
                settings.inverted_columns = Some(vec!["city".to_owned()]);
            })
            .unwrap();
    });
    let queue = IndexQueue::default();
    run_merge(&setup.merger, &queue, TABLE, 0).await;
    setup.assert_merged().await;
    assert_eq!(queue.pending_for_table(TABLE), 1);
}

/// The worker is free while a commit of unknown outcome is repeated, and no
/// other merge starts meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_is_repeated_without_holding_the_worker() {
    let setup = setup().await;
    setup.fault.fail_next_update(iceberg::ErrorKind::Unexpected);
    let queue = IndexQueue::default();
    run_merge(&setup.merger, &queue, TABLE, 0).await;
    // The first wait before the commit is repeated is a second.
    assert!(setup.merger.control.is_running());
    assert_eq!(setup.segments().len(), 3);
    while setup.merger.control.is_running() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    setup.assert_merged().await;
}

/// Shutdown ends a commit that is being repeated.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_ends_a_commit_that_is_being_repeated() {
    let setup = setup().await;
    setup.fault.fail_next_update(iceberg::ErrorKind::Unexpected);
    run_merge(&setup.merger, &IndexQueue::default(), TABLE, 0).await;
    setup.merger.control.shut_down().await;
    assert!(!setup.merger.control.is_running());
    assert!(setup.merger.control.is_unresolved(TABLE));
    assert_eq!(setup.segments().len(), 3);
    assert_eq!(setup.data_files().len(), 4);
}

/// A stop or a DROP while a merge is writing: it waits for the merge, which
/// ends without a trace.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_or_drop_while_a_merge_writes_leaves_no_trace() {
    for stop in [false, true] {
        let setup = setup().await;
        let (entered, writing) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        setup.fault.on_next_load(move || {
            entered.send(()).unwrap();
            released.recv().unwrap();
        });
        let merger = setup.merger.clone();
        let merging = tokio::spawn(async move { merge(&merger).await });
        writing.await.unwrap();

        let control = Arc::clone(&setup.merger.control);
        let waiting = tokio::spawn(async move {
            if stop {
                control.shut_down().await;
                None
            } else {
                Some(control.block(TABLE).await)
            }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiting.is_finished(), "the merge is still writing");
        release.send(()).unwrap();

        assert_eq!(merging.await.unwrap().unwrap(), None);
        let blocked = waiting.await.unwrap();
        setup.assert_untouched().await;
        drop(blocked);
        // A dropped block lets the table merge again; a stop does not.
        assert_eq!(setup.merge().await.unwrap().is_some(), !stop);
    }
}

/// The engine watches the indexer's task itself: a shutdown still has to give up
/// the catalog the merges commit to, or the data directory cannot be opened
/// again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_gives_up_the_catalog_of_the_merges() {
    let setup = setup().await;
    let mut indexer = crate::indexer::BackgroundIndexer::new(
        Arc::clone(&setup.merger.catalog),
        setup.directory.path().to_path_buf(),
    )
    .with_merges(Arc::clone(&setup.merger.sink));
    indexer.start();
    let task = indexer.take_handle().unwrap();
    indexer.shutdown().await;
    drop(indexer);
    // This test's own handle.
    assert_eq!(Arc::strong_count(&setup.merger.sink), 1);
    task.await.unwrap();
}

/// A day and more from now, when what a merge replaced has become old history.
fn much_later() -> i64 {
    chrono::Utc::now().timestamp_millis() + 2 * 24 * 60 * 60 * 1000
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removal_waits_while_the_table_is_blocked() {
    let setup = setup().await;
    setup.merge().await.unwrap();
    assert_eq!(setup.data_files().len(), 4);
    let queue = IndexQueue::default();

    let blocked = setup.merger.control.block(TABLE).await;
    run_removal(&setup.merger, &queue, TABLE, much_later()).await;
    assert_eq!(setup.data_files().len(), 4, "a DROP is not run over");
    drop(blocked);

    run_removal(&setup.merger, &queue, TABLE, much_later()).await;
    assert_eq!(setup.data_files().len(), 1);
    assert_eq!(setup.index_folders(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removal_called_off_before_its_commit_changes_nothing() {
    let setup = setup().await;
    setup.merge().await.unwrap();
    let cancel = CancellationToken::new();
    cancel.cancel();

    crate::expiry::expire(
        &setup.merger.sink,
        &setup.merger.data_dir,
        TABLE,
        much_later(),
        &cancel,
    )
    .await
    .unwrap();

    assert_eq!(setup.data_files().len(), 4);
    let table = setup.merger.sink.load_owned_table(TABLE).await.unwrap();
    assert_eq!(table.metadata().snapshots().len(), 4);
}

/// A provider built before a merge and registered after it must not go on
/// naming the files the merge replaced, which are deleted a day later.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_provider_registered_after_a_merge_reads_the_merged_file() {
    let setup = setup().await;
    let providers = new_live_table_registry();
    let mut merger = setup.merger.clone();
    merger.providers = Some(Arc::clone(&providers));
    let provider =
        Arc::new(LiveTable::new(schema(), Vec::new(), Arc::new(RwLock::new(Vec::new()))).unwrap());
    provider
        .refresh_from_catalog(&merger.catalog, TABLE)
        .unwrap();

    assert!(merge(&merger).await.unwrap().is_some());
    assert_eq!(provider.snapshot().unwrap().sealed_metadata().len(), 3);
    register_live_table(&providers, &merger.catalog, TABLE, Arc::clone(&provider)).unwrap();

    assert_eq!(provider.snapshot().unwrap().sealed_metadata().len(), 1);
}

/// A removal whose commit landed but whose response was lost still deletes
/// what it released: the next removal no longer sees those snapshots.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removal_whose_commit_response_is_lost_still_deletes_the_files() {
    let setup = setup().await;
    setup.merge().await.unwrap();
    setup.fault.lose_next_update_response();
    crate::expiry::expire(
        &setup.merger.sink,
        setup.directory.path(),
        TABLE,
        much_later(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(setup.data_files().len(), 1);
}

/// A DROP or a shutdown does not wait for a catalog that never answers the
/// removal's commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removal_is_called_off_while_its_commit_is_unanswered() {
    let setup = setup().await;
    setup.merge().await.unwrap();
    setup.fault.stall_next_update();
    let cancel = CancellationToken::new();
    let call_off = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        call_off.cancel();
    });
    tokio::time::timeout(
        Duration::from_secs(20),
        crate::expiry::expire(
            &setup.merger.sink,
            setup.directory.path(),
            TABLE,
            much_later(),
            &cancel,
        ),
    )
    .await
    .expect("the removal was not called off")
    .unwrap();
    assert_eq!(setup.data_files().len(), 4);
}

/// A DROP or a shutdown does not wait for a catalog that never answers the
/// removal's load of the table.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removal_is_called_off_while_its_table_load_is_unanswered() {
    let setup = setup().await;
    setup.merge().await.unwrap();
    setup.fault.stall_next_load();
    let cancel = CancellationToken::new();
    let call_off = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        call_off.cancel();
    });
    tokio::time::timeout(
        Duration::from_secs(20),
        crate::expiry::expire(
            &setup.merger.sink,
            setup.directory.path(),
            TABLE,
            much_later(),
            &cancel,
        ),
    )
    .await
    .expect("the removal was not called off")
    .unwrap();
    assert_eq!(setup.data_files().len(), 4);
}
