//! What a merge will hold in memory, from the footers of its inputs.

use anyhow::{Context, Result};
use datafusion::parquet::basic::Type;
use datafusion::parquet::file::metadata::ParquetMetaData;

use super::rows::BATCH_ROWS;
use crate::iceberg_sink::RowGroupLimit;

/// Where a merged file ends a row group, when memory allows.
const ROW_GROUP_ROWS: usize = 250_000;
const ROW_GROUP_BYTES: usize = 64 * 1024 * 1024;
/// A column's dictionary page in the Parquet writer's default settings.
const DICTIONARY_BYTES: u64 = 1024 * 1024;
/// The data page limit the merged file is written with.
const PAGE_BYTES: u64 = 64 * 1024;

/// One column of an input file.
#[derive(Debug, Clone, Copy)]
struct Column {
    /// The largest uncompressed column chunk.
    chunk: u64,
    /// Decoded bytes of one row.
    width: u64,
}

/// What reading one input holds, and what its rows weigh in the output.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct InputCost {
    reader: u64,
    /// Decoded bytes of one row of every column.
    row_width: u64,
    /// Bytes of one row as the file encodes it, before compression.
    encoded_width: u64,
    /// Dictionaries and pages the writer holds for a file of these columns.
    writer_columns: u64,
}

impl InputCost {
    pub(super) fn from_footer(footer: &ParquetMetaData) -> Result<Self> {
        let mut columns: Vec<Column> = Vec::new();
        for group in footer.row_groups() {
            let rows = u64::try_from(group.num_rows()).context("row count")?.max(1);
            for (index, chunk) in group.columns().iter().enumerate() {
                let bytes = u64::try_from(chunk.uncompressed_size()).context("column size")?;
                let width = match chunk.column_type() {
                    Type::BOOLEAN => 1,
                    Type::INT32 | Type::FLOAT => 4,
                    Type::INT64 | Type::DOUBLE => 8,
                    Type::INT96 => 12,
                    Type::FIXED_LEN_BYTE_ARRAY => {
                        u64::try_from(chunk.column_descr().type_length()).context("type length")?
                    }
                    Type::BYTE_ARRAY => {
                        let data = chunk.unencoded_byte_array_data_bytes().with_context(|| {
                            format!(
                                "the footer does not record the size of column '{}'",
                                chunk.column_path()
                            )
                        })?;
                        // The values and their offsets.
                        u64::try_from(data).context("column size")?.div_ceil(rows) + 4
                    }
                };
                match columns.get_mut(index) {
                    Some(column) => {
                        column.chunk = column.chunk.max(bytes);
                        column.width = column.width.max(width);
                    }
                    None => columns.push(Column {
                        chunk: bytes,
                        width,
                    }),
                }
            }
        }
        let rows = u64::try_from(footer.file_metadata().num_rows())
            .context("row count")?
            .max(1);
        let encoded: i64 = footer
            .row_groups()
            .iter()
            .map(datafusion::parquet::file::metadata::RowGroupMetaData::total_byte_size)
            .sum();
        let encoded_width = u64::try_from(encoded).context("file size")?.div_ceil(rows);
        let batch = BATCH_ROWS as u64;
        let cost = columns.iter().fold(Self::default(), |cost, column| {
            let decoded = batch * column.width;
            // The dictionary page, the compressed and the decoded data page,
            // and the batch read from them.
            let reader = column.chunk.min(DICTIONARY_BYTES)
                + 2 * column.chunk.min(PAGE_BYTES.max(decoded))
                + decoded;
            Self {
                reader: cost.reader + reader,
                row_width: cost.row_width + column.width,
                writer_columns: cost.writer_columns
                    + column.chunk.saturating_mul(2).min(DICTIONARY_BYTES)
                    + PAGE_BYTES.min(column.chunk.saturating_mul(2)),
                encoded_width,
            }
        });
        Ok(cost)
    }
}

/// What one input of a merge costs: reading its rows, and merging its indexes.
#[derive(Debug, Clone, Copy)]
pub(super) struct Input {
    pub rows: InputCost,
    /// The size of its star-tree, which is held while the trees are merged.
    pub star_tree: u64,
}

/// A merge planned to stay within a share of the memory limit.
#[derive(Debug, Clone, Copy)]
pub(super) struct Plan {
    pub row_group: RowGroupLimit,
    /// What the row merge is charged for, the row maps included.
    pub rows_bytes: u64,
    /// What is still held while the indexes are merged.
    pub index_bytes: u64,
}

/// The plan for merging `inputs`, `total_rows` rows in all, and how many of the
/// inputs fit in `share` (at least two: fewer is not a merge, and the memory
/// pool decides whether two fit). `mapped` is set when each row's new position
/// is held, 4 bytes a row.
pub(super) fn plan(
    inputs: &[Input],
    total_rows: u64,
    share: Option<u64>,
    mapped: bool,
) -> (Plan, usize) {
    let map_bytes = if mapped { total_rows * 4 } else { 0 };
    let row_group_bytes = share.map_or(ROW_GROUP_BYTES, |share| {
        usize::try_from(share / 2)
            .unwrap_or(ROW_GROUP_BYTES)
            .clamp(1024 * 1024, ROW_GROUP_BYTES)
    });
    let widest = inputs.iter().map(|i| i.rows.row_width).max().unwrap_or(0);
    let writer_columns = inputs
        .iter()
        .map(|i| i.rows.writer_columns)
        .max()
        .unwrap_or(0);
    let encoded = inputs
        .iter()
        .map(|i| i.rows.encoded_width)
        .max()
        .unwrap_or(0);
    // A row group ends at its byte limit, or sooner at its row limit.
    let row_group =
        |width: u64| (row_group_bytes as u64).min(width.saturating_mul(ROW_GROUP_ROWS as u64));
    // The row group being written, the copy of it serialised to be stored, and
    // the batch being put together.
    let writer =
        row_group(widest) + row_group(encoded) + writer_columns + widest * BATCH_ROWS as u64;

    let mut rows_bytes = writer + map_bytes;
    let mut index_bytes = map_bytes;
    let mut fit = 0;
    for input in inputs {
        rows_bytes += input.rows.reader;
        index_bytes += input.star_tree;
        if share.is_none_or(|share| rows_bytes.max(index_bytes) <= share) {
            fit += 1;
        }
    }
    let plan = Plan {
        row_group: RowGroupLimit {
            rows: ROW_GROUP_ROWS,
            bytes: row_group_bytes,
        },
        rows_bytes,
        index_bytes,
    };
    (plan, fit.max(2))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(reader: u64) -> Input {
        Input {
            rows: InputCost {
                reader,
                row_width: 100,
                encoded_width: 40,
                writer_columns: 1_000,
            },
            star_tree: 10,
        }
    }

    #[test]
    fn inputs_are_taken_while_they_fit_the_share_and_never_fewer_than_two() {
        const MB: u64 = 1024 * 1024;
        let inputs = [input(10 * MB); 10];
        let (all, fit) = plan(&inputs, 1_000, None, true);
        assert_eq!(fit, 10);
        assert_eq!(all.row_group.bytes, ROW_GROUP_BYTES);
        assert_eq!(all.row_group.rows, ROW_GROUP_ROWS);

        // The row group is charged at 25 MB, and its serialised copy at 10 MB.
        let (_, fit) = plan(&inputs, 1_000, Some(100 * MB), true);
        assert_eq!(fit, 6);
        let (small, fit) = plan(&inputs, 1_000, Some(MB), true);
        assert_eq!(fit, 2);
        assert_eq!(small.row_group.bytes, 1024 * 1024);
    }

    #[test]
    fn the_row_map_takes_room_from_the_inputs() {
        const MB: u64 = 1024 * 1024;
        let inputs = [input(10 * MB); 10];
        let (_, without) = plan(&inputs, 5_000_000, Some(100 * MB), false);
        let (with, fewer) = plan(&inputs, 5_000_000, Some(100 * MB), true);
        assert!(fewer < without);
        assert!(with.index_bytes >= 20_000_000);
    }
}
