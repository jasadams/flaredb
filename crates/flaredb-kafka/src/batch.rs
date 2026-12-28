//! Adding the records of one partition to its table, a batch at a time.
//!
//! [`crate::task`] reads the records; this module checks their offsets, decodes
//! them together and writes them with one append, so an upsert table makes one
//! key-store commit for the batch.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};

use datafusion::arrow::datatypes::SchemaRef;
use flaredb_engine::write::{PartitionWriter, WriteError};

use crate::deserialize::deserialize_json_batch;

/// One record of a partition: its offset and its payload.
pub type Record<'a> = (i64, &'a [u8]);

/// A record that cannot fit one segment's byte limit.
#[derive(Debug)]
pub struct RecordCannotFit {
    table: String,
    topic: String,
    partition: i32,
    offset: i64,
    required: u64,
    limit: u64,
}

impl fmt::Display for RecordCannotFit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "record cannot fit: table={} topic={} partition={} offset={} required={} bytes cap=max_segment_bytes {} bytes; a fresh mutable segment cannot hold this record",
            self.table, self.topic, self.partition, self.offset, self.required, self.limit
        )
    }
}

impl std::error::Error for RecordCannotFit {}

/// Why a partition can take no more records.
#[derive(Debug)]
pub enum BatchError {
    /// An offset did not come after the one before it. The records before it
    /// were added.
    OffsetWentBack { offset: i64, last: i64 },
    /// One record is larger than a whole segment may be.
    CannotFit(RecordCannotFit),
    /// The records could not be turned into the table's columns, for a reason
    /// that is not one record's value.
    Decode(anyhow::Error),
    /// The writer did not take the batch, or could not save.
    Write(WriteError),
}

/// Where one partition's records go.
#[derive(Debug)]
pub struct PartitionBatches {
    writer: PartitionWriter,
    schema: SchemaRef,
    table: String,
    topic: String,
    /// The last offset read, or the saved one.
    last_offset: Option<i64>,
}

impl PartitionBatches {
    /// Records are expected from the one after `writer`'s saved offset.
    #[must_use]
    pub fn new(writer: PartitionWriter, table: String, topic: String) -> Self {
        Self {
            schema: std::sync::Arc::clone(writer.table().input_schema()),
            last_offset: writer.saved_offset(),
            writer,
            table,
            topic,
        }
    }

    #[must_use]
    pub const fn writer(&self) -> &PartitionWriter {
        &self.writer
    }

    /// The offset of the last record added or skipped, or the saved one.
    #[must_use]
    pub const fn last_offset(&self) -> Option<i64> {
        self.last_offset
    }

    /// Add `records`, in offset order. A malformed record is skipped and counted
    /// in `skipped`; the rest are added. Returns why the last skipped batch was
    /// refused, when a refusal says more than the count.
    ///
    /// The records go in with one append. Only a batch the writer refused before
    /// changing anything, as too large or not accepted by the table's
    /// transforms, is added in halves, down to the record at fault.
    ///
    /// # Errors
    /// See [`BatchError`].
    pub async fn add(
        &mut self,
        records: &[Record<'_>],
        skipped: &AtomicU64,
    ) -> Result<Option<anyhow::Error>, BatchError> {
        let mut last = self.last_offset;
        let in_order = records
            .iter()
            .take_while(|(offset, _)| {
                let follows = last.is_none_or(|last| *offset > last);
                if follows {
                    last = Some(*offset);
                }
                follows
            })
            .count();
        let (good, rest) = records.split_at(in_order);

        let mut refused = None;
        // The parts still to add, the next one last.
        let mut parts = vec![good];
        while let Some(part) = parts.pop() {
            let Some(&(offset, _)) = part.last() else {
                continue;
            };
            let payloads: Vec<&[u8]> = part.iter().map(|(_, payload)| *payload).collect();
            let (batch, errors) =
                tokio::task::block_in_place(|| deserialize_json_batch(&payloads, &self.schema))
                    .map_err(BatchError::Decode)?;
            let error = if batch.num_rows() == 0 {
                None
            } else {
                self.writer.write(&batch, offset).await.err()
            };
            let mut at_fault = 0;
            match error {
                None => {}
                Some(WriteError::Rejected(_) | WriteError::TooLarge { .. }) if part.len() > 1 => {
                    let (first, second) = part.split_at(part.len() / 2);
                    parts.push(second);
                    parts.push(first);
                    continue;
                }
                Some(WriteError::Rejected(error)) => {
                    refused = Some(error);
                    at_fault = 1;
                }
                Some(WriteError::TooLarge { required, limit }) => {
                    return Err(BatchError::CannotFit(RecordCannotFit {
                        table: self.table.clone(),
                        topic: self.topic.clone(),
                        partition: self.writer.partition(),
                        offset,
                        required,
                        limit,
                    }));
                }
                Some(error) => return Err(BatchError::Write(error)),
            }
            skipped.fetch_add(errors as u64 + at_fault, Ordering::Relaxed);
            self.last_offset = Some(offset);
        }

        match (rest.first(), self.last_offset) {
            (Some(&(offset, _)), Some(last)) => Err(BatchError::OffsetWentBack { offset, last }),
            _ => Ok(refused),
        }
    }
}
