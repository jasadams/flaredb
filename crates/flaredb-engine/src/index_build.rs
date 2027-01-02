//! Building the indexes of one segment from its rows, the same way at a save,
//! a `.load` and a rebuild: only the columns an index reads, a part at a time
//! ([`crate::index_parts`]), and the parts merged.

use std::io::Write as _;
use std::path::Path;

use anyhow::{Context, Result};
use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::{DataType, Int64Type, SchemaRef};

use crate::index_memory::BuildMemory;
use crate::index_parts::{Columns, PartLimits, SegmentRows, for_each_part};
use crate::index_state::SidecarKind;
use crate::ingestion::transform::TransformConfig;
use crate::inverted_index::InvertedParts;
use crate::range_bitmap::RangeBitmapBuilder;
use crate::star_tree::StarTreeConfig;
use crate::star_tree::merge::StarTreeParts;

/// What building any index of one segment needs.
#[derive(Debug)]
pub struct IndexBuild<'a> {
    pub rows: SegmentRows<'a>,
    /// The table's schema: the types an index records.
    pub schema: &'a SchemaRef,
    /// The table's transforms, for a derived column the data does not have.
    pub transforms: Option<&'a [TransformConfig]>,
    pub limits: PartLimits,
    /// Where temporary files go.
    pub scratch: &'a Path,
    pub memory: &'a BuildMemory,
}

impl IndexBuild<'_> {
    /// Build the star-tree file at `path`. Returns its size.
    pub(crate) fn star_tree(&self, config: &StarTreeConfig, path: &Path) -> Result<u64> {
        let columns = Columns::new(
            Columns::star_tree_names(config),
            Some(self.schema),
            self.transforms,
        );
        let mut parts = StarTreeParts::new(config, self.scratch, self.memory)?;
        for_each_part(
            self.rows.open(&columns)?,
            self.limits,
            self.memory,
            |part| parts.add(part),
        )?;
        parts.publish(path)
    }

    /// Build the inverted index file of `columns` at `path`.
    pub(crate) fn inverted(&self, names: &[String], path: &Path) -> Result<()> {
        let columns = Columns::new(names.iter().cloned(), Some(self.schema), self.transforms);
        let mut parts = InvertedParts::new(names, self.scratch, self.memory)?;
        for_each_part(
            self.rows.open(&columns)?,
            self.limits,
            self.memory,
            |part| {
                for name in names {
                    anyhow::ensure!(
                        part[0].schema().index_of(name).is_ok(),
                        "inverted column {name} absent from source"
                    );
                }
                parts.add(part)
            },
        )?;
        parts.publish(path)
    }

    /// Build the range index file of each of `columns` in `segment_dir`, one
    /// column at a time. Each is read twice: its bounds fix how its values are
    /// stored, then its rows are added.
    pub(crate) fn range(
        &self,
        names: &[String],
        segment_dir: &Path,
        generation: u64,
    ) -> Result<()> {
        for name in names {
            let columns = Columns::new([name.clone()], Some(self.schema), self.transforms);
            let held = self.memory.buffer();

            let mut bounds: Option<(i64, i64)> = None;
            for loaded in self.rows.open(&columns)? {
                let loaded = loaded?;
                held.set(loaded.added)?;
                let array = loaded
                    .batch
                    .column_by_name(name)
                    .with_context(|| format!("range index column '{name}' not in batch schema"))?;
                anyhow::ensure!(
                    array.data_type() == &DataType::Int64,
                    "range index column '{name}' is not Int64"
                );
                for value in array.as_primitive::<Int64Type>().iter().flatten() {
                    bounds = Some(bounds.map_or((value, value), |(min, max)| {
                        (min.min(value), max.max(value))
                    }));
                }
            }

            let (min, max) = bounds.unwrap_or_default();
            let mut builder = RangeBitmapBuilder::for_values(min, max);
            for loaded in self.rows.open(&columns)? {
                let loaded = loaded?;
                let array = loaded
                    .batch
                    .column_by_name(name)
                    .with_context(|| format!("range index column '{name}' not in batch schema"))?;
                for value in array.as_primitive::<Int64Type>() {
                    match value {
                        Some(value) => builder.add_value(value),
                        None => builder.add_null(),
                    }
                }
                held.set(loaded.added + builder.held_bytes())?;
            }
            let bitmap = builder.build();

            // Write atomically: tmp + fsync + rename.
            let filename = SidecarKind::Range.file_name(Some(name), generation);
            let tmp_path = segment_dir.join(format!("{filename}.tmp"));
            let final_path = segment_dir.join(&filename);
            let tmp_file = std::fs::File::create(&tmp_path).with_context(|| {
                format!("failed to create temp range index: {}", tmp_path.display())
            })?;
            let mut writer = std::io::BufWriter::new(tmp_file);
            bitmap
                .serialize(&mut writer)
                .context("failed to serialize range index")?;
            writer
                .flush()
                .context("failed to flush range index writer")?;
            let file = writer.into_inner().context("failed to unwrap BufWriter")?;
            file.sync_all()
                .context("failed to fsync range index temp file")?;
            std::fs::rename(&tmp_path, &final_path).with_context(|| {
                format!(
                    "failed to rename range index: {} -> {}",
                    tmp_path.display(),
                    final_path.display()
                )
            })?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use datafusion::arrow::array::{
        ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMillisecondArray,
    };
    use datafusion::arrow::datatypes::{Field, Schema, TimeUnit};
    use datafusion::execution::memory_pool::{
        MemoryConsumer, MemoryPool, TrackConsumersPool, UnboundedMemoryPool,
    };
    use datafusion::parquet::arrow::ArrowWriter;

    use super::*;
    use crate::ingestion::config::IngestionConfig;
    use crate::ingestion::transform::{TransformConfig, TransformFunction};
    use crate::inverted_index::{InvertedIndex, rows_in_file};
    use crate::star_tree::builder::StarTreeIndex;
    use crate::star_tree::config::{AggregationFunction, MetricAggregation};
    use crate::table_settings::TableSettings;

    const LIMITS: PartLimits = PartLimits::new(20_000, u64::MAX);

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("device", DataType::Utf8, false),
            Field::new("n", DataType::Int64, false),
            Field::new("unused", DataType::Utf8, false),
        ]))
    }

    /// Wide values of few distinct ones: small in the file, large unpacked.
    fn batch(from: usize, rows: usize) -> RecordBatch {
        let text = |of: usize, i: usize| format!("{:->100}", i % of);
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(StringArray::from_iter_values(
                    (from..from + rows).map(|i| text(20, i)),
                )),
                Arc::new(StringArray::from_iter_values(
                    (from..from + rows).map(|i| text(3, i / 7)),
                )),
                Arc::new(Int64Array::from_iter_values(
                    (from..from + rows).map(|i| i64::try_from(i % 1000).unwrap()),
                )),
                Arc::new(StringArray::from_iter_values(
                    (from..from + rows).map(|i| text(5, i)),
                )),
            ],
        )
        .unwrap()
    }

    fn write(path: &Path, rows: usize) {
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema(), None).unwrap();
        for from in (0..rows).step_by(10_000) {
            writer.write(&batch(from, 10_000.min(rows - from))).unwrap();
        }
        writer.close().unwrap();
    }

    fn star_tree_config() -> StarTreeConfig {
        StarTreeConfig {
            dimensions_split_order: vec!["country".to_owned(), "device".to_owned()],
            metric_aggregations: vec![MetricAggregation {
                column: "n".to_owned(),
                functions: vec![AggregationFunction::Sum],
            }],
            max_leaf_records: 10_000,
        }
    }

    /// Build every kind of index of the file at `data`, returning the most the
    /// pool held.
    fn build_all(data: PathBuf, into: &Path) -> usize {
        let pool = Arc::new(TrackConsumersPool::new(
            UnboundedMemoryPool::default(),
            std::num::NonZeroUsize::MIN,
        ));
        let shared: Arc<dyn MemoryPool> = pool.clone();
        let total = MemoryConsumer::new("watch").register(&shared);
        let memory = BuildMemory::counted(&shared);
        let schema = schema();
        let build = IndexBuild {
            rows: SegmentRows::File(data),
            schema: &schema,
            transforms: None,
            limits: LIMITS,
            scratch: &into.join("scratch"),
            memory: &memory,
        };
        build
            .star_tree(&star_tree_config(), &into.join("st.idx"))
            .unwrap();
        build
            .inverted(
                &["country".to_owned(), "device".to_owned()],
                &into.join("inv.idx"),
            )
            .unwrap();
        build.range(&["n".to_owned()], into, 1).unwrap();
        drop(total);
        assert_eq!(pool.reserved(), 0, "everything is given back");
        pool.metrics()
            .iter()
            .map(|consumer| consumer.peak)
            .max()
            .unwrap_or_default()
    }

    /// A build holds a part at a time and only the columns it indexes, and
    /// counts what it holds. Loading whole files, or every column, would take
    /// far more than the bound here.
    #[test]
    fn a_build_holds_one_part_of_the_indexed_columns() {
        let directory = tempfile::tempdir().unwrap();
        let data = directory.path().join("data.parquet");
        write(&data, 200_000);

        let peak = build_all(data, directory.path());

        // One part of the two indexed strings is 4 MB; the whole file's are
        // 40 MB and the unused column 20 MB more.
        assert!(peak > 2_000_000, "the rows are counted: {peak}");
        assert!(peak < 16_000_000, "one part at a time: {peak}");
    }

    #[test]
    fn indexes_of_a_file_built_in_parts_equal_those_of_all_its_rows() {
        let directory = tempfile::tempdir().unwrap();
        let data = directory.path().join("data.parquet");
        let rows = 50_000;
        write(&data, rows);
        build_all(data, directory.path());

        let whole = batch(0, rows);
        let names = ["country".to_owned(), "device".to_owned()];
        let expected = directory.path().join("expected.idx");
        InvertedIndex::build(std::slice::from_ref(&whole), &names)
            .unwrap()
            .write_to(&mut std::fs::File::create(&expected).unwrap())
            .unwrap();
        // Every value appears in every part, so each row set spans the part
        // boundaries.
        for (column, values) in [("country", 20), ("device", 3)] {
            for value in 0..values {
                let value = format!("{value:->100}");
                let found = rows_in_file(&directory.path().join("inv.idx"), column, &value);
                assert_eq!(found, rows_in_file(&expected, column, &value), "{column}");
                let found = found.unwrap();
                assert!(found.first() < Some(&20_000) && found.last() > Some(&40_000));
            }
        }

        let tree = StarTreeIndex::read_from(&directory.path().join("st.idx")).unwrap();
        let direct =
            crate::star_tree::builder::StarTreeBuilder::build(&[whole], &star_tree_config())
                .unwrap();
        assert_eq!(tree.nodes, direct.nodes);

        let range = std::fs::read(
            directory
                .path()
                .join(SidecarKind::Range.file_name(Some("n"), 1)),
        )
        .unwrap();
        let mut builder = RangeBitmapBuilder::for_values(0, 999);
        for i in 0..rows {
            builder.add_value(i64::try_from(i % 1000).unwrap());
        }
        let mut whole_range = Vec::new();
        builder.build().serialize(&mut whole_range).unwrap();
        assert_eq!(range, whole_range);
    }

    /// A table whose save limits are above the defaults is still built in
    /// parts of the default size, which answer as one part of all the rows
    /// does. Lower limits are kept.
    #[test]
    fn large_save_limits_do_not_make_large_parts() {
        let settings = |rows, bytes| {
            let mut ingestion =
                IngestionConfig::new(String::new(), String::new(), "t".to_owned(), String::new());
            ingestion.max_rows_per_segment = rows;
            ingestion.max_segment_bytes = bytes;
            TableSettings {
                ingestion: Some(ingestion),
                ..TableSettings::default()
            }
        };
        let lower = PartLimits::for_table(&settings(1_000, 1 << 20)).unwrap();
        assert_eq!((lower.rows(), lower.bytes()), (1_000, 1 << 20));
        let limits = PartLimits::for_table(&settings(8_000_000, 2_800_000_000)).unwrap();
        assert_eq!(
            (limits.rows(), limits.bytes()),
            (500_000, 128 * 1024 * 1024)
        );

        let directory = tempfile::tempdir().unwrap();
        let data = directory.path().join("data.parquet");
        let rows = 600_000;
        write(&data, rows);
        let schema = schema();
        let memory = BuildMemory::unbounded();
        let build = IndexBuild {
            rows: SegmentRows::File(data),
            schema: &schema,
            transforms: None,
            limits,
            scratch: directory.path(),
            memory: &memory,
        };
        let names = ["country".to_owned(), "device".to_owned()];
        let columns = Columns::new(names.clone(), Some(&schema), None);
        let mut parts = Vec::new();
        for_each_part(
            build.rows.open(&columns).unwrap(),
            limits,
            &memory,
            |part| {
                parts.push(part.iter().map(RecordBatch::num_rows).sum::<usize>());
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(parts, [500_000, 100_000]);

        let path = directory.path().join("inv.idx");
        build.inverted(&names, &path).unwrap();
        build
            .star_tree(&star_tree_config(), &directory.path().join("st.idx"))
            .unwrap();

        let whole = batch(0, rows);
        let expected = directory.path().join("expected.idx");
        InvertedIndex::build(std::slice::from_ref(&whole), &names)
            .unwrap()
            .write_to(&mut std::fs::File::create(&expected).unwrap())
            .unwrap();
        for (column, values) in [("country", 20), ("device", 3)] {
            for value in 0..values {
                let value = format!("{value:->100}");
                assert_eq!(
                    rows_in_file(&path, column, &value),
                    rows_in_file(&expected, column, &value),
                    "{column}"
                );
            }
        }
        let tree = StarTreeIndex::read_from(&directory.path().join("st.idx")).unwrap();
        let direct =
            crate::star_tree::builder::StarTreeBuilder::build(&[whole], &star_tree_config())
                .unwrap();
        assert_eq!(tree.nodes, direct.nodes);
    }

    /// A dimension derived from another column is computed for a file that was
    /// written without it, and only its source is read.
    #[test]
    fn a_derived_dimension_missing_from_a_file_is_computed() {
        let directory = tempfile::tempdir().unwrap();
        let time = DataType::Timestamp(TimeUnit::Millisecond, None);
        let file_schema = Arc::new(Schema::new(vec![
            Field::new("at", time.clone(), false),
            Field::new("n", DataType::Int64, false),
        ]));
        let day = 86_400_000_i64;
        let columns: Vec<ArrayRef> = vec![
            Arc::new(TimestampMillisecondArray::from(vec![0, day, day])),
            Arc::new(Int64Array::from(vec![1, 2, 3])),
        ];
        let data = directory.path().join("data.parquet");
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(&data).unwrap(),
            file_schema.clone(),
            None,
        )
        .unwrap();
        writer
            .write(&RecordBatch::try_new(file_schema, columns).unwrap())
            .unwrap();
        writer.close().unwrap();
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("at", time, false),
            Field::new("n", DataType::Int64, false),
            Field::new("date", DataType::Utf8, true),
        ]));
        let transforms = [TransformConfig::legacy(
            "at",
            "date",
            TransformFunction::DateFromTimestamp,
        )];
        let mut config = star_tree_config();
        config.dimensions_split_order = vec!["date".to_owned()];
        let memory = BuildMemory::unbounded();
        let build = IndexBuild {
            rows: SegmentRows::File(data),
            schema: &schema,
            transforms: Some(&transforms),
            limits: PartLimits::new(2, u64::MAX),
            scratch: directory.path(),
            memory: &memory,
        };

        let path = directory.path().join("st.idx");
        build.star_tree(&config, &path).unwrap();

        let tree = StarTreeIndex::read_from(&path).unwrap();
        assert_eq!(
            tree.dictionaries[0].utf8_values().unwrap(),
            ["1970-01-01", "1970-01-02"]
        );

        let path = directory.path().join("inverted.idx");
        build.inverted(&["date".to_owned()], &path).unwrap();
        assert_eq!(rows_in_file(&path, "date", "1970-01-02"), Some(vec![1, 2]));
    }
}
