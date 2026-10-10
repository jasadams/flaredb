//! Bounded row-group encoding for worker seals.

use std::io::Write;

use anyhow::{Context, Result, ensure};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::WriterProperties;
use object_store::ObjectStoreExt;

use super::mutable_segment::materialized_batch_bytes;
use super::parquet_metadata_budget::SealParquetMemoryBudget;
use super::seal_resources::SealMemory;

/// Admission precedes construction of the encoder. The quota is explicitly
/// configured by the worker policy; upstream encoder `memory_size` is an
/// observation, not an allocator cap. Each row group is flushed independently.
pub(super) fn write_parquet<W: Write + Send>(
    output: W,
    batch: &RecordBatch,
    properties: WriterProperties,
    memory: &SealMemory,
) -> Result<()> {
    write_parquet_batches(
        output,
        batch.schema(),
        properties,
        std::iter::once(Ok(batch.clone())),
        memory,
    )
}

pub(super) fn write_parquet_batches<W: Write + Send>(
    output: W,
    schema: datafusion::arrow::datatypes::SchemaRef,
    properties: WriterProperties,
    batches: impl Iterator<Item = Result<RecordBatch>>,
    memory: &SealMemory,
) -> Result<()> {
    let capacity = memory.writer_capacity();
    let _reservation = capacity.map(|bytes| memory.reserve(bytes)).transpose()?;
    let metadata_budget = SealParquetMemoryBudget::new(memory.clone());
    let budget_schema = datafusion::parquet::arrow::ArrowSchemaConverter::new()
        .with_coerce_types(properties.coerce_types())
        .convert(schema.as_ref())?;
    let budget_properties = properties.clone();
    let mut writer = ArrowWriter::try_new(output, schema, Some(properties))
        .context("create admitted seal Parquet writer")?;
    for batch in batches {
        encode_rows(
            &mut writer,
            &batch?,
            capacity,
            &metadata_budget,
            &budget_properties,
            &budget_schema,
        )?;
    }
    writer
        .close()
        .context("close bounded seal Parquet writer")?;
    Ok(())
}

fn encode_rows<W: Write + Send>(
    writer: &mut ArrowWriter<W>,
    batch: &RecordBatch,
    capacity: Option<usize>,
    metadata_budget: &SealParquetMemoryBudget,
    properties: &WriterProperties,
    budget_schema: &datafusion::parquet::schema::types::SchemaDescriptor,
) -> Result<()> {
    let mut offset = 0;
    while offset < batch.num_rows() {
        let mut rows = (batch.num_rows() - offset).min(1024);
        if let Some(capacity) = capacity {
            let input_quota = capacity / 4;
            while rows > 1 && materialized_batch_bytes(&batch.slice(offset, rows))? > input_quota {
                rows /= 2;
            }
            ensure!(
                materialized_batch_bytes(&batch.slice(offset, rows))? <= input_quota,
                "seal record at row {offset} cannot fit encoding input quota {input_quota} bytes (writer quota {capacity})"
            );
        }
        let slice = batch.slice(offset, rows);
        let working = metadata_budget.admit_group(&slice, properties, budget_schema)?;
        writer
            .write(&slice)
            .context("encode bounded seal row group")?;
        if let Some(capacity) = capacity {
            let observed = writer.memory_size();
            ensure!(
                observed <= capacity,
                "seal encoder observation {observed} bytes exceeds admitted writer quota {capacity}; segment was not finalized"
            );
        }
        writer.flush().context("flush bounded seal row group")?;
        drop(working);
        offset += rows;
    }
    Ok(())
}

/// Upload a temporary encoded file one multipart part at a time. The temporary
/// file is an encoding spill, never the durable segment copy.
pub(super) async fn upload_spool(
    config: &crate::object_storage::ObjectStorageConfig,
    key: &str,
    spool: tempfile::NamedTempFile,
    memory: &SealMemory,
) -> Result<()> {
    let store = crate::object_storage::build_object_store(config)?;
    let path = object_store::path::Path::from(key);
    let size = spool
        .as_file()
        .metadata()
        .context("stat seal encoding spill")?
        .len();
    let mut input = spool.reopen().context("reopen seal encoding spill")?;
    let upload = store
        .put_multipart(&path)
        .await
        .context("start seal multipart upload")?;
    let mut upload = MultipartAbortGuard {
        upload: Some(upload),
    };
    let mut remaining = size;
    while remaining > 0 {
        let part_bytes = usize::try_from(remaining.min(5 * 1024 * 1024))?;
        let owner_bytes = part_bytes
            .checked_add(std::mem::size_of::<SpoolPart>())
            .and_then(|bytes| bytes.checked_add(std::mem::size_of::<usize>()))
            .context("seal multipart ownership size overflow")?;
        let reservation = memory.reserve(owner_bytes)?;
        // Tokio File reads allocate an internal buffer and can continue after
        // cancellation. The blocking closure instead owns both our only buffer
        // and its grant until the actual read ends.
        let (next_input, bytes) = super::seal_resources::spawn_seal_blocking(move || {
            use std::io::Read as _;
            let mut bytes = vec![0; part_bytes];
            input
                .read_exact(&mut bytes)
                .context("read seal encoding spill part")?;
            Ok::<_, anyhow::Error>((
                input,
                bytes::Bytes::from_owner(SpoolPart {
                    bytes,
                    _reservation: reservation,
                }),
            ))
        })
        .await
        .context("seal multipart spill read worker")??;
        input = next_input;
        upload
            .inner()?
            .put_part(bytes.into())
            .await
            .context("upload seal Parquet part")?;
        remaining -= u64::try_from(part_bytes)?;
    }
    upload
        .inner()?
        .complete()
        .await
        .context("complete seal multipart upload")?;
    upload.upload.take();
    drop(spool);
    Ok(())
}

struct SpoolPart {
    bytes: Vec<u8>,
    _reservation: Option<crate::cache_memory_pool::WorkerMemoryReservation>,
}

impl AsRef<[u8]> for SpoolPart {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

struct MultipartAbortGuard {
    upload: Option<Box<dyn object_store::MultipartUpload>>,
}

impl MultipartAbortGuard {
    fn inner(&mut self) -> Result<&mut Box<dyn object_store::MultipartUpload>> {
        self.upload
            .as_mut()
            .context("seal multipart upload already finalized")
    }
}

impl Drop for MultipartAbortGuard {
    fn drop(&mut self) {
        if let Some(mut upload) = self.upload.take() {
            let lifetime = super::seal_resources::blocking_seal_lifetime();
            // Error/cancellation cannot complete the object. Abort retains the
            // seal permit until remote cleanup finishes. A process crash still
            // relies on the store's incomplete-upload lifecycle policy.
            tokio::spawn(async move {
                let _lifetime = lifetime;
                if let Err(error) = upload.abort().await {
                    tracing::error!(%error, "failed to abort incomplete seal multipart upload");
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache_memory_pool::SharedCacheMemoryPool;
    use crate::ingestion::seal_resources::SealLimiter;
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use std::sync::Arc;

    #[tokio::test]
    async fn bounded_groups_preserve_wide_rows_and_release_writer_charge() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, false),
        ]));
        let payload = "x".repeat(2048);
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from_iter_values(0..2500)),
                Arc::new(StringArray::from_iter_values(
                    (0..2500).map(|_| payload.as_str()),
                )),
            ],
        )
        .unwrap();
        let pool = Arc::new(SharedCacheMemoryPool::new(16 * 1024 * 1024));
        let limiter = SealLimiter::with_memory(1, Arc::clone(&pool)).unwrap();
        let mut bytes = Vec::new();
        limiter
            .run("events", async {
                write_parquet(
                    &mut bytes,
                    &batch,
                    WriterProperties::default(),
                    &SealMemory::current(),
                )
            })
            .await
            .unwrap();
        assert_eq!(pool.snapshot().total_bytes, 0);
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
        assert!(reader.metadata().num_row_groups() > 1);
        let rows: usize = reader
            .build()
            .unwrap()
            .map(|batch| batch.unwrap().num_rows())
            .sum();
        assert_eq!(rows, batch.num_rows());
    }
    #[tokio::test]
    async fn indivisible_wide_row_fails_without_completing_parquet() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Utf8,
            false,
        )]));
        let payload = "x".repeat(128 * 1024);
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![payload.as_str()]))],
        )
        .unwrap();
        let pool = Arc::new(SharedCacheMemoryPool::new(1024 * 1024));
        let limiter = SealLimiter::with_memory(1, Arc::clone(&pool)).unwrap();
        let mut bytes = Vec::new();
        let result = limiter
            .run("events", async {
                write_parquet(
                    &mut bytes,
                    &batch,
                    WriterProperties::default(),
                    &SealMemory::current(),
                )
            })
            .await;
        assert!(
            result.is_err(),
            "a row larger than the input quota must be rejected"
        );
        assert_eq!(
            pool.snapshot().total_bytes,
            0,
            "failed encoding releases its reservation"
        );
        assert!(
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).is_err(),
            "failure must not finalize a readable Parquet object"
        );
    }
}
