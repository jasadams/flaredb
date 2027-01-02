//! The rows of a merge: the input files read side by side a batch at a time,
//! and put out in the order of the merged file.

use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch};
use datafusion::arrow::compute::{SortOptions, interleave};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::row::{RowConverter, Rows, SortField};
use datafusion::parquet::arrow::arrow_reader::{
    ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder,
};

use crate::iceberg_schema::cast_batch_to_schema;

/// The most rows read from an input, or put out, at a time.
const BATCH_ROWS: u64 = 1024;
/// The decoded bytes a batch of wide rows is kept to.
const BATCH_BYTES: u64 = 1024 * 1024;

/// Rows of `row_width` decoded bytes to take at a time.
pub(super) fn batch_rows(row_width: u64) -> usize {
    let rows = (BATCH_BYTES / row_width.max(1)).clamp(1, BATCH_ROWS);
    // At most BATCH_ROWS.
    usize::try_from(rows).unwrap_or(1)
}

/// Where the rows of one input are in the merged file.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum RowMap {
    /// Together, from this row on.
    Offset(u32),
    /// Row `i` of the input is at `positions[i]`; ascending.
    Positions(Vec<u32>),
}

impl RowMap {
    /// Where row `row` of the input is.
    pub(super) fn position(&self, row: u32) -> u32 {
        match self {
            Self::Offset(offset) => offset + row,
            Self::Positions(positions) => positions[row as usize],
        }
    }
}

/// One input file being read.
struct Cursor {
    reader: ParquetRecordBatchReader,
    batch: RecordBatch,
    /// The sorted column of `batch`, comparable across inputs.
    keys: Option<Rows>,
    row: usize,
}

impl Cursor {
    /// The next batch with rows, as the table's types. `false` once there is
    /// none.
    fn load(&mut self, schema: &SchemaRef, key: Option<&(usize, RowConverter)>) -> Result<bool> {
        self.row = 0;
        loop {
            let Some(batch) = self.reader.next() else {
                return Ok(false);
            };
            let batch = cast_batch_to_schema(&batch.context("read a file to merge")?, schema)?;
            if batch.num_rows() == 0 {
                continue;
            }
            self.keys = key
                .map(|(column, converter)| {
                    converter.convert_columns(std::slice::from_ref(batch.column(*column)))
                })
                .transpose()
                .context("the sort keys of a file to merge")?;
            self.batch = batch;
            return Ok(true);
        }
    }
}

/// Whether the next row of input `left` goes before that of input `right`:
/// by value, then by input, so equal values keep the inputs' order.
fn before(cursors: &[Cursor], left: usize, right: usize) -> bool {
    let key = |input: usize| {
        let cursor = &cursors[input];
        cursor
            .keys
            .as_ref()
            .map(|keys| (keys.row(cursor.row), input))
    };
    key(left) < key(right)
}

/// Restore the order of the binary heap `heap` of inputs below its first.
fn sift_down(heap: &mut [usize], cursors: &[Cursor], mut at: usize) {
    loop {
        let mut first = at;
        for child in [2 * at + 1, 2 * at + 2] {
            if child < heap.len() && before(cursors, heap[child], heap[first]) {
                first = child;
            }
        }
        if first == at {
            return;
        }
        heap.swap(at, first);
        at = first;
    }
}

/// The rows of `picked`, (input, row of its current batch), as one batch.
fn take_rows(
    schema: &SchemaRef,
    cursors: &[Cursor],
    picked: &[(usize, usize)],
) -> Result<RecordBatch> {
    // Rows of one input that follow each other need no copy.
    if let (Some(&(input, first)), Some(&(_, last))) = (picked.first(), picked.last())
        && picked.iter().all(|&(of, _)| of == input)
        && last + 1 - first == picked.len()
    {
        return Ok(cursors[input].batch.slice(first, picked.len()));
    }
    let columns = (0..schema.fields().len())
        .map(|column| {
            // An input read to its end keeps its place with an empty batch.
            let arrays: Vec<&dyn Array> = cursors
                .iter()
                .map(|cursor| cursor.batch.column(column).as_ref())
                .collect();
            interleave(&arrays, picked).context("put the merged rows together")
        })
        .collect::<Result<Vec<ArrayRef>>>()?;
    RecordBatch::try_new(Arc::clone(schema), columns).context("a batch of merged rows")
}

/// Give `emit` the rows of the files `inputs`, as the columns of `schema`, in
/// the order of the merged file, and return where each input's rows went.
///
/// Rows are read and put out `batch_rows` at a time.
///
/// With `sorted_column`, which every input is in the order of, the rows come out
/// in its order (ascending, nulls first, equal values in the order of the
/// inputs). Without it the inputs follow each other. Stops at the first error
/// of `emit`.
pub(super) fn merge_rows(
    inputs: &[PathBuf],
    schema: &SchemaRef,
    sorted_column: Option<&str>,
    batch_rows: usize,
    mut emit: impl FnMut(RecordBatch) -> Result<()>,
) -> Result<Vec<RowMap>> {
    let key = sorted_column
        .map(|name| {
            let column = schema
                .index_of(name)
                .with_context(|| format!("sorted column '{name}' not found"))?;
            let converter = RowConverter::new(vec![SortField::new_with_options(
                schema.field(column).data_type().clone(),
                SortOptions {
                    descending: false,
                    nulls_first: true,
                },
            )])
            .context("compare the sorted column")?;
            anyhow::Ok((column, converter))
        })
        .transpose()?;

    let open = |path: &PathBuf| -> Result<ParquetRecordBatchReader> {
        let file = File::open(path)
            .with_context(|| format!("open the file to merge {}", path.display()))?;
        ParquetRecordBatchReaderBuilder::try_new(file)
            .and_then(|builder| builder.with_batch_size(batch_rows).build())
            .with_context(|| format!("read the file to merge {}", path.display()))
    };
    let mut written = 0_u32;
    let position = |written: u32| {
        written
            .checked_add(1)
            .context("a merged file cannot hold more than 4 billion rows")
    };

    if key.is_none() {
        let mut maps = Vec::with_capacity(inputs.len());
        for path in inputs {
            maps.push(RowMap::Offset(written));
            for batch in open(path)? {
                let batch = cast_batch_to_schema(&batch.context("read a file to merge")?, schema)?;
                for _ in 0..batch.num_rows() {
                    written = position(written)?;
                }
                emit(batch)?;
            }
        }
        return Ok(maps);
    }

    let mut cursors = Vec::with_capacity(inputs.len());
    let mut heap = Vec::with_capacity(inputs.len());
    for (input, path) in inputs.iter().enumerate() {
        let mut cursor = Cursor {
            reader: open(path)?,
            batch: RecordBatch::new_empty(Arc::clone(schema)),
            keys: None,
            row: 0,
        };
        if cursor.load(schema, key.as_ref())? {
            heap.push(input);
        }
        cursors.push(cursor);
    }
    for at in (0..heap.len() / 2).rev() {
        sift_down(&mut heap, &cursors, at);
    }

    let mut positions: Vec<Vec<u32>> = inputs.iter().map(|_| Vec::new()).collect();
    let mut picked: Vec<(usize, usize)> = Vec::with_capacity(batch_rows);
    while let Some(&input) = heap.first() {
        let cursor = &mut cursors[input];
        picked.push((input, cursor.row));
        positions[input].push(written);
        written = position(written)?;
        cursor.row += 1;
        // The picked rows point into the current batches, so they are put out
        // before a batch is replaced.
        let used_up = cursor.row == cursor.batch.num_rows();
        if used_up || picked.len() == batch_rows {
            emit(take_rows(schema, &cursors, &picked)?)?;
            picked.clear();
        }
        if used_up && !cursors[input].load(schema, key.as_ref())? {
            cursors[input].batch = RecordBatch::new_empty(Arc::clone(schema));
            heap.swap_remove(0);
        }
        sift_down(&mut heap, &cursors, 0);
    }
    Ok(positions.into_iter().map(RowMap::Positions).collect())
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{AsArray, Int64Array, StringArray};
    use datafusion::arrow::compute::concat_batches;
    use datafusion::arrow::datatypes::{DataType, Field, Int64Type, Schema};
    use datafusion::parquet::arrow::ArrowWriter;

    use super::*;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("at", DataType::Int64, true),
            Field::new("name", DataType::Utf8, false),
        ]))
    }

    /// A file of rows (`at`, `name`), in the given order.
    fn file(directory: &std::path::Path, name: &str, at: &[Option<i64>]) -> PathBuf {
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(at.to_vec())),
                Arc::new(StringArray::from_iter_values(
                    (0..at.len()).map(|row| format!("{name}-{row}")),
                )),
            ],
        )
        .unwrap();
        let path = directory.join(name);
        let mut writer =
            ArrowWriter::try_new(File::create(&path).unwrap(), schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        path
    }

    fn merged(inputs: &[PathBuf], sorted: Option<&str>) -> (RecordBatch, Vec<RowMap>) {
        let mut batches = Vec::new();
        let maps = merge_rows(inputs, &schema(), sorted, 1024, |batch| {
            batches.push(batch);
            Ok(())
        })
        .unwrap();
        (concat_batches(&schema(), &batches).unwrap(), maps)
    }

    fn values(batch: &RecordBatch) -> Vec<(Option<i64>, String)> {
        batch
            .column(0)
            .as_primitive::<Int64Type>()
            .iter()
            .zip(batch.column(1).as_string::<i32>().iter())
            .map(|(at, name)| (at, name.unwrap().to_owned()))
            .collect()
    }

    /// Every input row is at the place its map says.
    fn assert_maps(inputs: &[PathBuf], output: &RecordBatch, maps: &[RowMap]) {
        let output = values(output);
        let mut total = 0;
        for (path, map) in inputs.iter().zip(maps) {
            let (input, _) = merged(std::slice::from_ref(path), None);
            for (row, value) in values(&input).iter().enumerate() {
                let at = map.position(u32::try_from(row).unwrap()) as usize;
                assert_eq!(&output[at], value);
                total += 1;
            }
        }
        assert_eq!(output.len(), total);
    }

    #[test]
    fn sorted_inputs_come_out_in_order_with_nulls_first_and_ties_by_input() {
        let directory = tempfile::tempdir().unwrap();
        // Several batches each, overlapping, with equal values and nulls.
        let spread = |from: i64, step: i64| -> Vec<Option<i64>> {
            [None, None]
                .into_iter()
                .chain((0..3_000).map(|row| Some((from + row * step) / 3)))
                .collect()
        };
        let inputs = [
            file(directory.path(), "a", &spread(0, 2)),
            file(directory.path(), "b", &spread(100, 1)),
            file(directory.path(), "c", &[Some(-1), Some(5_000)]),
        ];
        let (output, maps) = merged(&inputs, Some("at"));
        let rows = values(&output);
        assert!(rows.windows(2).all(|pair| pair[0].0 <= pair[1].0));
        assert_eq!(rows[0], (None, "a-0".to_owned()));
        assert_eq!(rows[2], (None, "b-0".to_owned()));
        let tied: Vec<&str> = rows
            .iter()
            .filter(|(at, _)| *at == Some(40))
            .map(|(_, name)| &name[..1])
            .collect();
        assert!(tied.windows(2).all(|pair| pair[0] <= pair[1]), "{tied:?}");
        assert_maps(&inputs, &output, &maps);
    }

    #[test]
    fn inputs_without_a_sorted_column_follow_each_other() {
        let directory = tempfile::tempdir().unwrap();
        let inputs = [
            file(directory.path(), "a", &[Some(9), Some(1)]),
            file(directory.path(), "b", &[None, Some(0)]),
        ];
        let (output, maps) = merged(&inputs, None);
        assert_eq!(maps, [RowMap::Offset(0), RowMap::Offset(2)]);
        assert_eq!(
            values(&output)
                .iter()
                .map(|(_, name)| name.clone())
                .collect::<Vec<_>>(),
            ["a-0", "a-1", "b-0", "b-1"]
        );
        assert_maps(&inputs, &output, &maps);
    }

    #[test]
    fn a_failed_write_stops_the_merge() {
        let directory = tempfile::tempdir().unwrap();
        let inputs = [file(directory.path(), "a", &[Some(1)])];
        let error = merge_rows(&inputs, &schema(), Some("at"), 1024, |_| {
            anyhow::bail!("disk full")
        })
        .unwrap_err();
        assert_eq!(error.to_string(), "disk full");
    }
}
