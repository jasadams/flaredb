use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::record_batch::RecordBatch;
use xxhash_rust::xxh64::xxh64;

use crate::ingestion::mutable_segment::MutableSegment;

const COLUMN_SEPARATOR: u8 = 0xFF;
const NULL_MARKER: u8 = 0x00;

/// Identifies which segment holds a record.
#[derive(Debug, Clone)]
pub(crate) enum SegmentRef {
    Mutable(Arc<MutableSegment>),
    Immutable { segment_id: String },
}

/// Pinpoints a record's location: which segment and which row.
#[derive(Debug, Clone)]
pub(crate) struct RecordLocation {
    pub segment_ref: SegmentRef,
    pub doc_id: u32,
}

/// Per-partition primary key index for upsert deduplication.
///
/// Maintains a `HashMap<u64, RecordLocation>` mapping hashed primary keys to
/// their current location across all segments (mutable and immutable) in a
/// single Kafka partition.
#[derive(Debug)]
pub(crate) struct PartitionUpsertManager {
    primary_key_columns: Vec<String>,
    pk_index: HashMap<u64, RecordLocation>,
}

impl PartitionUpsertManager {
    pub(crate) fn new(primary_key_columns: Vec<String>) -> Self {
        Self {
            primary_key_columns,
            pk_index: HashMap::new(),
        }
    }

    /// Insert or replace a record in the PK index.
    ///
    /// Returns the old `RecordLocation` if the PK already existed (caller must
    /// invalidate that row), or `None` if this is a new PK.
    pub(crate) fn add_record(
        &mut self,
        pk_hash: u64,
        segment_ref: SegmentRef,
        doc_id: u32,
    ) -> Option<RecordLocation> {
        self.pk_index.insert(
            pk_hash,
            RecordLocation {
                segment_ref,
                doc_id,
            },
        )
    }

    /// Hash the primary key columns for a specific row in a batch.
    ///
    /// Concatenates each PK column's value with a 0xFF separator byte,
    /// then hashes the result with xxhash64.
    pub(crate) fn hash_primary_key(&self, batch: &RecordBatch, row: usize) -> Result<u64> {
        if row >= batch.num_rows() {
            bail!(
                "row index {row} out of bounds for batch with {} rows",
                batch.num_rows()
            );
        }

        let mut buf = Vec::with_capacity(64);

        for (i, col_name) in self.primary_key_columns.iter().enumerate() {
            if i > 0 {
                buf.push(COLUMN_SEPARATOR);
            }

            let col_idx = batch.schema().index_of(col_name).map_err(|_| {
                anyhow::anyhow!("primary key column '{col_name}' not found in batch")
            })?;

            let array = batch.column(col_idx);

            if array.is_null(row) {
                buf.push(NULL_MARKER);
                continue;
            }

            append_value_to_buf(array.as_ref(), row, &mut buf)
                .with_context(|| format!("failed to hash PK column '{col_name}'"))?;
        }

        Ok(xxh64(&buf, 0))
    }

    /// Re-point all entries currently referencing the mutable segment to
    /// an immutable segment after a flush.
    ///
    /// NOTE: The `doc_id` values are NOT updated here. After `freeze()`
    /// compacts invalidated rows, mutable `doc_id`s no longer map to Parquet
    /// row positions. These `doc_id` values are therefore invalid for
    /// row-level operations on the immutable segment until a proper
    /// compaction-aware remapping is implemented.
    pub(crate) fn remap_mutable_to_immutable(&mut self, new_segment_id: &str) {
        for loc in self.pk_index.values_mut() {
            if matches!(&loc.segment_ref, SegmentRef::Mutable(_)) {
                loc.segment_ref = SegmentRef::Immutable {
                    segment_id: new_segment_id.to_owned(),
                };
            }
        }
    }

    /// Remove all entries pointing at a given immutable segment.
    pub(crate) fn remove_segment(&mut self, segment_id: &str) {
        self.pk_index.retain(|_, loc| {
            !matches!(&loc.segment_ref, SegmentRef::Immutable { segment_id: id } if id == segment_id)
        });
    }

    pub(crate) fn len(&self) -> usize {
        self.pk_index.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.pk_index.is_empty()
    }

    pub(crate) fn primary_key_columns(&self) -> &[String] {
        &self.primary_key_columns
    }
}

fn append_value_to_buf(array: &dyn Array, row: usize, buf: &mut Vec<u8>) -> Result<()> {
    match array.data_type() {
        DataType::Int8 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Int8Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Int16 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Int16Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Int32 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Int32Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Int64 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Int64Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::UInt8 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::UInt8Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::UInt16 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::UInt16Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::UInt32 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::UInt32Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::UInt64 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::UInt64Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Float32 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Float32Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Float64 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Float64Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Boolean => {
            let arr = array.as_boolean();
            buf.push(u8::from(arr.value(row)));
        }
        DataType::Utf8 => {
            buf.extend_from_slice(array.as_string::<i32>().value(row).as_bytes());
        }
        DataType::LargeUtf8 => {
            buf.extend_from_slice(array.as_string::<i64>().value(row).as_bytes());
        }
        DataType::Utf8View => {
            buf.extend_from_slice(array.as_string_view().value(row).as_bytes());
        }
        DataType::Date32 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Date32Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Date64 => {
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Date64Type>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        DataType::Timestamp(unit, _) => {
            append_timestamp(array, row, *unit, buf);
        }
        other => bail!("unsupported PK column type: {other}"),
    }
    Ok(())
}

fn append_timestamp(
    array: &dyn Array,
    row: usize,
    unit: datafusion::arrow::datatypes::TimeUnit,
    buf: &mut Vec<u8>,
) {
    use datafusion::arrow::datatypes::{
        TimeUnit, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
        TimestampSecondType,
    };
    match unit {
        TimeUnit::Second => {
            let arr = array.as_primitive::<TimestampSecondType>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        TimeUnit::Millisecond => {
            let arr = array.as_primitive::<TimestampMillisecondType>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        TimeUnit::Microsecond => {
            let arr = array.as_primitive::<TimestampMicrosecondType>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
        TimeUnit::Nanosecond => {
            let arr = array.as_primitive::<TimestampNanosecondType>();
            buf.extend_from_slice(&arr.value(row).to_le_bytes());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{Field, Schema};

    use super::*;

    fn pk_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("tenant_id", DataType::Utf8, false),
            Field::new("user_id", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]))
    }

    fn make_batch(
        schema: &Arc<Schema>,
        tenants: &[&str],
        users: &[&str],
        values: &[i64],
    ) -> RecordBatch {
        RecordBatch::try_new(
            Arc::clone(schema),
            vec![
                Arc::new(StringArray::from(tenants.to_vec())),
                Arc::new(StringArray::from(users.to_vec())),
                Arc::new(Int64Array::from(values.to_vec())),
            ],
        )
        .expect("failed to create test batch")
    }

    #[test]
    fn add_record_new_pk_returns_none() {
        let mut mgr = PartitionUpsertManager::new(vec!["tenant_id".into(), "user_id".into()]);
        let result = mgr.add_record(
            123,
            SegmentRef::Immutable {
                segment_id: "seg1".into(),
            },
            0,
        );
        assert!(result.is_none(), "new PK should return None");
        assert_eq!(mgr.len(), 1);
    }

    #[test]
    fn add_record_existing_pk_returns_old_location() {
        let mut mgr = PartitionUpsertManager::new(vec!["tenant_id".into()]);
        mgr.add_record(
            42,
            SegmentRef::Immutable {
                segment_id: "seg1".into(),
            },
            5,
        );

        let old = mgr.add_record(
            42,
            SegmentRef::Immutable {
                segment_id: "seg2".into(),
            },
            10,
        );
        assert!(old.is_some(), "existing PK should return old location");

        let old = old.unwrap();
        assert_eq!(old.doc_id, 5);
        assert!(
            matches!(old.segment_ref, SegmentRef::Immutable { segment_id } if segment_id == "seg1")
        );
        assert_eq!(mgr.len(), 1);
    }

    #[test]
    fn hash_primary_key_consistent_for_same_values() {
        let schema = pk_schema();
        let batch = make_batch(&schema, &["t1", "t1"], &["u1", "u1"], &[100, 200]);
        let mgr = PartitionUpsertManager::new(vec!["tenant_id".into(), "user_id".into()]);

        let h1 = mgr
            .hash_primary_key(&batch, 0)
            .expect("hash should succeed");
        let h2 = mgr
            .hash_primary_key(&batch, 1)
            .expect("hash should succeed");
        assert_eq!(h1, h2, "same PK values should produce same hash");
    }

    #[test]
    fn hash_primary_key_differs_for_different_values() {
        let schema = pk_schema();
        let batch = make_batch(&schema, &["t1", "t2"], &["u1", "u1"], &[100, 100]);
        let mgr = PartitionUpsertManager::new(vec!["tenant_id".into(), "user_id".into()]);

        let h1 = mgr
            .hash_primary_key(&batch, 0)
            .expect("hash should succeed");
        let h2 = mgr
            .hash_primary_key(&batch, 1)
            .expect("hash should succeed");
        assert_ne!(
            h1, h2,
            "different PK values should produce different hashes"
        );
    }

    #[test]
    fn hash_composite_pk_column_order_matters() {
        let schema = pk_schema();
        let batch = make_batch(&schema, &["a", "b"], &["b", "a"], &[1, 1]);

        let mgr_ab = PartitionUpsertManager::new(vec!["tenant_id".into(), "user_id".into()]);
        let h1 = mgr_ab
            .hash_primary_key(&batch, 0)
            .expect("hash should succeed");
        let h2 = mgr_ab
            .hash_primary_key(&batch, 1)
            .expect("hash should succeed");
        assert_ne!(h1, h2, "swapped values should produce different hashes");
    }

    #[test]
    fn hash_primary_key_out_of_bounds() {
        let schema = pk_schema();
        let batch = make_batch(&schema, &["t1"], &["u1"], &[1]);
        let mgr = PartitionUpsertManager::new(vec!["tenant_id".into()]);

        let result = mgr.hash_primary_key(&batch, 5);
        assert!(result.is_err(), "out of bounds should fail");
    }

    #[test]
    fn hash_primary_key_missing_column() {
        let schema = pk_schema();
        let batch = make_batch(&schema, &["t1"], &["u1"], &[1]);
        let mgr = PartitionUpsertManager::new(vec!["nonexistent".into()]);

        let result = mgr.hash_primary_key(&batch, 0);
        assert!(result.is_err(), "missing column should fail");
    }

    #[test]
    fn hash_int_pk() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![42, 42, 99])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
        )
        .unwrap();

        let mgr = PartitionUpsertManager::new(vec!["id".into()]);
        let h1 = mgr.hash_primary_key(&batch, 0).unwrap();
        let h2 = mgr.hash_primary_key(&batch, 1).unwrap();
        let h3 = mgr.hash_primary_key(&batch, 2).unwrap();

        assert_eq!(h1, h2, "same int PK should hash the same");
        assert_ne!(h1, h3, "different int PK should hash differently");
    }

    #[test]
    fn remove_segment_clears_matching_entries() {
        let mut mgr = PartitionUpsertManager::new(vec!["id".into()]);
        mgr.add_record(
            1,
            SegmentRef::Immutable {
                segment_id: "seg-a".into(),
            },
            0,
        );
        mgr.add_record(
            2,
            SegmentRef::Immutable {
                segment_id: "seg-a".into(),
            },
            1,
        );
        mgr.add_record(
            3,
            SegmentRef::Immutable {
                segment_id: "seg-b".into(),
            },
            0,
        );

        assert_eq!(mgr.len(), 3);
        mgr.remove_segment("seg-a");
        assert_eq!(mgr.len(), 1, "should only keep seg-b entries");
    }

    #[test]
    fn remove_segment_leaves_mutable_entries() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let seg = Arc::new(MutableSegment::new_with_upsert(schema, 0, 0));

        let mut mgr = PartitionUpsertManager::new(vec!["v".into()]);
        mgr.add_record(1, SegmentRef::Mutable(Arc::clone(&seg)), 0);
        mgr.add_record(
            2,
            SegmentRef::Immutable {
                segment_id: "seg-x".into(),
            },
            0,
        );

        mgr.remove_segment("seg-x");
        assert_eq!(mgr.len(), 1, "mutable entry should remain");
    }

    #[test]
    fn remap_mutable_to_immutable_updates_refs() {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let seg = Arc::new(MutableSegment::new_with_upsert(schema, 0, 0));

        let mut mgr = PartitionUpsertManager::new(vec!["v".into()]);
        mgr.add_record(1, SegmentRef::Mutable(Arc::clone(&seg)), 0);
        mgr.add_record(2, SegmentRef::Mutable(Arc::clone(&seg)), 1);
        mgr.add_record(
            3,
            SegmentRef::Immutable {
                segment_id: "existing-seg".into(),
            },
            5,
        );

        mgr.remap_mutable_to_immutable("new-seg-id");
        assert_eq!(mgr.len(), 3);

        // Entries 1 and 2 should now be Immutable pointing at "new-seg-id".
        mgr.remove_segment("new-seg-id");
        assert_eq!(
            mgr.len(),
            1,
            "previously-mutable entries should now be immutable at new-seg-id"
        );

        // The remaining entry should be the pre-existing "existing-seg" entry.
        mgr.remove_segment("existing-seg");
        assert_eq!(
            mgr.len(),
            0,
            "pre-existing immutable entry should be unchanged after remap"
        );
    }

    #[test]
    fn hash_then_upsert_end_to_end() {
        let schema = pk_schema();
        let batch1 = make_batch(&schema, &["t1", "t2"], &["u1", "u2"], &[100, 200]);
        let batch2 = make_batch(&schema, &["t1"], &["u1"], &[300]);

        let mut mgr = PartitionUpsertManager::new(vec!["tenant_id".into(), "user_id".into()]);

        let h0 = mgr.hash_primary_key(&batch1, 0).unwrap();
        let h1 = mgr.hash_primary_key(&batch1, 1).unwrap();
        assert!(
            mgr.add_record(
                h0,
                SegmentRef::Immutable {
                    segment_id: "s1".into()
                },
                0
            )
            .is_none()
        );
        assert!(
            mgr.add_record(
                h1,
                SegmentRef::Immutable {
                    segment_id: "s1".into()
                },
                1
            )
            .is_none()
        );
        assert_eq!(mgr.len(), 2);

        let h_update = mgr.hash_primary_key(&batch2, 0).unwrap();
        assert_eq!(
            h_update, h0,
            "same PK should produce same hash across batches"
        );

        let old = mgr.add_record(
            h_update,
            SegmentRef::Immutable {
                segment_id: "s2".into(),
            },
            0,
        );
        assert!(old.is_some(), "should replace existing entry");
        assert_eq!(old.unwrap().doc_id, 0);
        assert_eq!(mgr.len(), 2, "count should stay the same after replacement");
    }
}
