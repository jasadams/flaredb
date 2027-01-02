//! Saving a partition's segment: one Iceberg commit that holds its rows and the
//! position they reach, then publication of the sealed segment.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use datafusion::arrow::record_batch::RecordBatch;
use futures::FutureExt as _;
use tokio::sync::OwnedMutexGuard;

use super::{Partition, PartitionState, PartitionStats, TableCore, WriteError};
use crate::iceberg_sink::{OffsetWatermark, PositionDeletes, SegmentWriteConfig};
use crate::index_parts::PartLimits;
use crate::ingestion::flush::{
    SealIndexConfig, SealInput, SealedSegment, seal_segment, streaming_segment_id,
};
use crate::ingestion::mutable_segment::{CapturedInput, MutableSegment};
use crate::ingestion::publish::SealedPublication;

/// Maximum number of attempts for `seal_segment()` (initial + retries).
/// With exponential backoff (1s, 2s, 4s), this gives 3 retry delays.
const MAX_FLUSH_RETRIES: u32 = 4;

/// What one seal commits, the same on every attempt.
struct SealRequest<'a> {
    frozen: &'a [RecordBatch],
    indexes: SealIndexConfig<'a>,
    watermark: &'a OffsetWatermark,
    write_config: SegmentWriteConfig<'a>,
    latest_offset: i64,
    deletes: &'a [PositionDeletes],
}

/// The table's index/write config read from the catalog at flush time (star-tree,
/// inverted, bloom, range, sorted, no-dictionary).
struct FlushIndexConfig {
    star_tree_config: Option<crate::star_tree::StarTreeConfig>,
    inverted_index_columns: Option<Vec<String>>,
    bloom_filter_columns: Option<Vec<crate::catalog::BloomFilterColumnConfig>>,
    range_index_columns: Option<Vec<String>>,
    sorted_column: Option<String>,
    no_dictionary_columns: Option<Vec<String>>,
}

impl TableCore {
    /// [`Self::save`] in a task of its own, so that a caller that stops waiting
    /// cannot stop a save between its commit and its publication. The partition
    /// comes back locked, for the caller to carry on with.
    pub(super) async fn save_to_end(
        self: &Arc<Self>,
        partition: &Arc<Partition>,
        mut state: OwnedMutexGuard<PartitionState>,
        seal: OwnedMutexGuard<()>,
    ) -> Result<OwnedMutexGuard<PartitionState>, WriteError> {
        let (core, saving) = (Arc::clone(self), Arc::clone(partition));
        let counts = Arc::clone(&partition.stats);
        let save = tokio::spawn(async move {
            // Caught here: the caller may no longer be there to learn of it.
            let saved = AssertUnwindSafe(core.save(&saving, &mut state))
                .catch_unwind()
                .await
                // How far the save got is unknown, so nothing more is written.
                .unwrap_or_else(|_| {
                    Err(core.fail(&saving.stats, anyhow::anyhow!("the save panicked")))
                });
            drop(seal);
            saved.map(|()| state)
        });
        save.await.unwrap_or_else(|error| {
            Err(self.fail(
                &counts,
                anyhow::Error::new(error).context("the save did not finish"),
            ))
        })
    }

    /// Fail the writer over a save of the partition `stats` counts, and give the
    /// error that says why.
    fn fail(&self, stats: &PartitionStats, error: anyhow::Error) -> WriteError {
        stats.save_failed.store(true, Ordering::Relaxed);
        // The first failure is the one reported.
        self.failure.send_if_modified(|failure| {
            let first = failure.is_none();
            failure.get_or_insert_with(|| format!("{error:#}"));
            first
        });
        WriteError::Failed(error)
    }

    /// Save the partition's segment. The caller holds the table's seal lock.
    ///
    /// A save that fails for good fails the writer; one cut short by a DROP
    /// reports the writer closed.
    async fn save(
        &self,
        partition: &Partition,
        state: &mut PartitionState,
    ) -> Result<(), WriteError> {
        let Err(error) = self.try_save(partition, state).await else {
            return Ok(());
        };
        if self.aborted.load(Ordering::Acquire) {
            tracing::debug!(
                table = %self.parts.table_name,
                partition = partition.id,
                "seal error ignored because the writer was aborted for a DROP: {error:#}"
            );
            return Err(WriteError::Closed);
        }
        Err(self.fail(&partition.stats, error))
    }

    async fn try_save(&self, partition: &Partition, state: &mut PartitionState) -> Result<()> {
        let parts = &self.parts;
        let segment = Arc::clone(&state.segment);
        // Capture estimated bytes before the seal retires this segment.
        let estimated_bytes = segment.estimated_bytes();

        let (frozen, latest_offset) = self.capture(&segment)?;

        if frozen.is_empty() && segment.num_rows() > 0 {
            // Every admitted row was replaced, so there is nothing to commit
            // but the position: without it a restart reads these records again,
            // as newer than the rows that replaced them. The segment then
            // gives way to an empty one, or it would stay due.
            if partition
                .stats
                .saved_offset()
                .is_none_or(|saved| latest_offset > saved)
            {
                self.commit_position(partition, latest_offset).await?;
            }
            state.segment =
                crate::blocking::in_place(|| self.sealed_publication(&segment).retire_replaced())?;
            return Ok(());
        }

        if frozen.is_empty() {
            // A previous attempt may have committed and published this offset
            // before a later bookkeeping step failed. The catalog's committed
            // segment is the durable truth: advancing the resume offset from it
            // makes the retry idempotent instead of replaying the records.
            return self.complete_published_empty(partition, &segment);
        }
        let flush_rows: usize = frozen.iter().map(RecordBatch::num_rows).sum();
        tracing::info!(
            table = parts.table_name,
            rows = flush_rows,
            estimated_bytes,
            estimated_mb = estimated_bytes / (1024 * 1024),
            "flushing segment",
        );

        // Look up the table's index/write config from the catalog so we can build
        // indexes inline + tune the Parquet during the flush.
        let FlushIndexConfig {
            star_tree_config,
            inverted_index_columns,
            bloom_filter_columns,
            range_index_columns,
            sorted_column,
            no_dictionary_columns,
        } = self.flush_index_config()?;

        let write_config = SegmentWriteConfig {
            bloom_filter_columns: bloom_filter_columns.as_deref(),
            sorted_column: sorted_column.as_deref(),
            no_dictionary_columns: no_dictionary_columns.as_deref(),
        };
        let watermark =
            OffsetWatermark::new(parts.source.clone(), vec![(partition.id, latest_offset)]);

        let flush_start = std::time::Instant::now();
        // What these rows replace, computed once: every retry commits the same
        // deletes. Reading the key index can wait, so it runs off the runtime.
        let replaced = crate::blocking::in_place(|| {
            self.sealed_publication(&segment)
                .replaced_rows(&frozen, &parts.memory_pool)
        });
        let replaced = match replaced {
            Ok(replaced) => replaced,
            // A failed seal like any other: counted, and the writer stops.
            Err(error) => return self.record_flush_outcome(Err(error)).map(drop),
        };
        let segment_meta = self
            .seal_with_retry(
                partition,
                SealRequest {
                    frozen: &frozen,
                    indexes: SealIndexConfig {
                        star_tree: star_tree_config.as_ref(),
                        inverted_index_columns: inverted_index_columns.as_deref(),
                        range_index_columns: range_index_columns.as_deref(),
                    },
                    watermark: &watermark,
                    write_config,
                    latest_offset,
                    deletes: &replaced.deletes,
                },
            )
            .await;
        let flush_elapsed = flush_start.elapsed().as_secs_f64();

        metrics::histogram!("flaredb_flush_duration_seconds", "table" => parts.table_name.clone())
            .record(flush_elapsed);

        if let Some(sealed) = self.record_flush_outcome(segment_meta)? {
            let segment_id = sealed.metadata.id.clone();
            // The seal's one Iceberg commit already happened (so the metadata's
            // location is the Iceberg data-file URL); what is left is the local
            // bookkeeping. There is no second segment commit.
            let pk_batches = self
                .sealed_publication(&segment)
                .read_sealed_keys(&parts.iceberg_sink, &sealed.metadata)
                .await?;
            state.segment = crate::blocking::in_place(|| {
                self.sealed_publication(&segment)
                    .publish(sealed.metadata, pk_batches.as_deref())
            })?;
            partition.stats.complete_save(latest_offset);
            // Queued only now: a job exists only for a segment the catalog holds.
            parts.index_queue.submit_unbuilt(
                &parts.catalog,
                &parts.data_dir,
                &parts.table_name,
                &segment_id,
                &sealed.index_failures,
            )?;
        }

        self.record_segment_count_gauge();
        Ok(())
    }

    /// The rows of `segment` and the offset they reach, for the durable write.
    ///
    /// The segment is never cleared: after the commit, publication switches the
    /// partition to a fresh successor and the captured segment stays queryable
    /// for older snapshots. On a flush failure the same rows remain live for the
    /// retry. For an upsert table the capture is taken under the table's writer
    /// lock, so it falls between two admissions of any partition and the
    /// validity it sees is one a batch published (never one a failed batch is
    /// about to put back).
    fn capture(&self, segment: &MutableSegment) -> Result<(CapturedInput, i64)> {
        let capture = crate::blocking::in_place(|| {
            let capture_writer = self
                .parts
                .upsert_manager
                .as_ref()
                .map(|_| self.parts.provider.publication_writer())
                .transpose()?;
            let capture = segment
                .begin_capture()
                .context("failed to capture mutable segment for flush");
            drop(capture_writer);
            capture
        })?;
        capture
            .finish()
            .context("failed to capture mutable segment for flush")
    }

    /// Read the table's index/write config from the catalog under a brief read
    /// lock.
    fn flush_index_config(&self) -> Result<FlushIndexConfig> {
        let cat = self
            .parts
            .catalog
            .read()
            .map_err(|e| anyhow::anyhow!("catalog lock poisoned: {e}"))?;
        let table = cat.get_table(&self.parts.table_name);
        let cfg = FlushIndexConfig {
            star_tree_config: table.and_then(|t| t.star_tree_config().cloned()),
            inverted_index_columns: table
                .and_then(|t| t.inverted_index_columns().map(<[_]>::to_vec)),
            bloom_filter_columns: table.and_then(|t| t.bloom_filter_columns().map(<[_]>::to_vec)),
            range_index_columns: table.and_then(|t| t.range_index_columns().map(<[_]>::to_vec)),
            sorted_column: table.and_then(|t| t.sorted_column().map(String::from)),
            no_dictionary_columns: table.and_then(|t| t.no_dictionary_columns().map(<[_]>::to_vec)),
        };
        drop(cat);
        Ok(cfg)
    }

    fn record_flush_outcome(
        &self,
        result: Result<Option<SealedSegment>>,
    ) -> Result<Option<SealedSegment>> {
        let outcome = if result.is_ok() { "success" } else { "failure" };
        metrics::counter!("flaredb_flush_total", "table" => self.parts.table_name.clone(), "result" => outcome)
            .increment(1);
        result
    }

    /// Update the segment-count gauge after a successful flush.
    fn record_segment_count_gauge(&self) {
        // Precision loss is acceptable: segment counts won't exceed 2^52.
        if let Ok(cat) = self.parts.catalog.read()
            && let Some(table) = cat.get_table(&self.parts.table_name)
        {
            #[allow(clippy::cast_precision_loss)]
            let segment_count = table.segments().len() as f64;
            metrics::gauge!("flaredb_segments_total", "table" => self.parts.table_name.clone())
                .set(segment_count);
        }
    }

    /// Commit the partition's position without rows.
    async fn commit_position(&self, partition: &Partition, latest_offset: i64) -> Result<()> {
        let position = OffsetWatermark::new(
            self.parts.source.clone(),
            vec![(partition.id, latest_offset)],
        );
        self.save_with_retry(|| {
            self.parts.iceberg_sink.commit_position(
                &self.parts.table_name,
                &self.native_uuid,
                position.clone(),
            )
        })
        .await?;
        partition.stats.complete_save(latest_offset);
        Ok(())
    }

    /// Advance the saved offset for an empty mutable buffer when the catalog
    /// already holds the segment a previous flush committed for this offset.
    fn complete_published_empty(
        &self,
        partition: &Partition,
        segment: &MutableSegment,
    ) -> Result<()> {
        let latest_offset = segment.latest_offset();
        // A fresh successor starts one past the offset its predecessor sealed,
        // so the committed segment may carry either this offset (retry on the
        // same segment) or the previous one (retry after rotation).
        for candidate in [latest_offset, latest_offset.saturating_sub(1)] {
            let segment_id = streaming_segment_id(&self.parts.table_name, partition.id, candidate);
            let exists = self
                .parts
                .catalog
                .read()
                .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
                .get_table(&self.parts.table_name)
                .is_some_and(|table| {
                    table
                        .segments()
                        .iter()
                        .any(|segment| segment.id == segment_id)
                });
            if exists {
                partition.stats.complete_save(candidate);
                break;
            }
        }
        Ok(())
    }

    fn sealed_publication<'a>(&'a self, segment: &'a Arc<MutableSegment>) -> SealedPublication<'a> {
        SealedPublication {
            provider: &self.parts.provider,
            catalog: &self.parts.catalog,
            bitmaps: &self.parts.bitmap_registry,
            manager: self.parts.upsert_manager.as_deref(),
            segment,
            table_name: &self.parts.table_name,
            table_uuid: &self.native_uuid,
        }
    }

    /// Seal the frozen batches with exponential backoff (see
    /// [`Self::save_with_retry`]). The frozen data is retained (it is passed by
    /// reference), so each retry operates on the same batches; a retry after a
    /// successful commit finds the segment already committed and commits
    /// nothing again.
    async fn seal_with_retry(
        &self,
        partition: &Partition,
        request: SealRequest<'_>,
    ) -> Result<Option<SealedSegment>> {
        let SealRequest {
            frozen,
            indexes,
            watermark,
            write_config,
            latest_offset,
            deletes,
        } = request;
        let parts = &self.parts;
        let table_name = parts.table_name.as_str();
        self.save_with_retry(|| {
            seal_segment(
                &parts.iceberg_sink,
                SealInput {
                    batches: frozen.to_vec(),
                    table_name,
                    data_dir: &parts.data_dir,
                    schema: Arc::clone(&parts.schema),
                    indexes,
                    segment_id: streaming_segment_id(table_name, partition.id, latest_offset),
                    watermark,
                    native_uuid: Some(&self.native_uuid),
                    write_config,
                    deletes,
                    memory_pool: &parts.memory_pool,
                    key_columns: None,
                    part_limits: PartLimits {
                        rows: parts.limits.max_rows,
                        bytes: parts.limits.max_bytes,
                    },
                },
            )
        })
        .await
    }

    /// Run a save with exponential backoff: up to [`MAX_FLUSH_RETRIES`]
    /// attempts, none after an abort. Returns the last error wrapped with
    /// context if all attempts fail.
    async fn save_with_retry<T, F>(&self, mut save: impl FnMut() -> F) -> Result<T>
    where
        F: std::future::Future<Output = Result<T>>,
    {
        let table_name = self.parts.table_name.as_str();
        let mut last_error = None;

        for attempt in 0..MAX_FLUSH_RETRIES {
            if self.aborted.load(Ordering::Acquire) {
                return Err(aborted_seal_error(last_error.as_ref()));
            }
            match save().await {
                Ok(meta) => return Ok(meta),
                Err(e) => {
                    if self.aborted.load(Ordering::Acquire) {
                        return Err(aborted_seal_error(Some(&e)));
                    }
                    if attempt + 1 < MAX_FLUSH_RETRIES {
                        let delay = Duration::from_secs(1 << attempt);
                        tracing::warn!(
                            "flush attempt {}/{MAX_FLUSH_RETRIES} failed for table '{table_name}', \
                             retrying in {delay:?}: {e:#}",
                            attempt + 1,
                        );
                        let aborted = sleep_unless_aborted(&self.aborted, delay).await;
                        if aborted {
                            return Err(aborted_seal_error(Some(&e)));
                        }
                    } else {
                        tracing::warn!(
                            "flush attempt {}/{MAX_FLUSH_RETRIES} failed for table '{table_name}' \
                             (no more retries): {e:#}",
                            attempt + 1,
                        );
                    }
                    last_error = Some(e);
                }
            }
        }

        Err(last_error.map_or_else(
            || anyhow::anyhow!("flush was not attempted"),
            |error| error.context("flush failed after all retries"),
        ))
    }
}

fn aborted_seal_error(last_error: Option<&anyhow::Error>) -> anyhow::Error {
    last_error.map_or_else(
        || anyhow::anyhow!("the save was given up: the writer is closed"),
        |error| anyhow::anyhow!("the save was given up, the writer is closed: {error:#}"),
    )
}

/// Sleep for `delay`, waking early on an abort. Returns true when the abort flag
/// was set.
async fn sleep_unless_aborted(abort: &AtomicBool, delay: Duration) -> bool {
    let mut waited = Duration::ZERO;
    while waited < delay {
        if abort.load(Ordering::Acquire) {
            return true;
        }
        let step = Duration::from_millis(50).min(delay.saturating_sub(waited));
        tokio::time::sleep(step).await;
        waited += step;
    }
    abort.load(Ordering::Acquire)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The seal retry backoff wakes as soon as the writer is aborted.
    #[tokio::test]
    async fn seal_retry_backoff_wakes_on_abort() {
        let abort = Arc::new(AtomicBool::new(false));
        let signal = Arc::clone(&abort);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            signal.store(true, Ordering::Release);
        });
        let started = tokio::time::Instant::now();
        assert!(
            sleep_unless_aborted(&abort, Duration::from_secs(30)).await,
            "the backoff reports the abort"
        );
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "the backoff ended promptly: {:?}",
            started.elapsed()
        );
    }
}
