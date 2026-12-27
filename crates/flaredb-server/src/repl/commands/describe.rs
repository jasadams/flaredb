//! `.describe <table>`: everything about one table, from what `FlareDB` already
//! records. No object storage is listed and no data file is read.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, bail};
use iceberg::writer::file_writer::location_generator::{
    DefaultLocationGenerator, LocationGenerator,
};

use flaredb_engine::bitmap_registry::{BitmapRegistry, table_validity};
use flaredb_engine::catalog::{Catalog, SegmentMetadata, TableMetadata};
use flaredb_engine::health::{is_table_entry, unavailable_tables};
use flaredb_engine::iceberg_sink::IcebergSink;
use flaredb_engine::index_state::SidecarKind;
use flaredb_engine::ingestion::live_table::{LiveTableRegistry, get_live_table};
use flaredb_engine::inverted_index::is_indexable_type;
use flaredb_engine::star_tree::config::AggregationFunction;
use flaredb_engine::table_snapshot::{MutableSegmentView, RowCounts};
use flaredb_engine::upsert::UpsertMode;

use super::index::{configured_index_hash, indexed_segments};
use crate::repl::ReplState;
use crate::table_source::WAITING_FOR_TOPIC;

pub async fn handle_describe(
    table_name: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &ReplState,
) -> Result<()> {
    for line in describe_lines(table_name, data_dir, catalog, repl_state).await? {
        println!("{line}");
    }
    Ok(())
}

/// What one table holds: its saved segments, and the rows. `None` for the rows
/// of a table that could not be rebuilt, which are not known.
struct Contents {
    segments: Vec<SegmentMetadata>,
    rows: Option<Rows>,
}

pub(super) struct Rows {
    pub counts: RowCounts,
    /// Rows stored in memory, not yet saved, and the bytes they hold.
    pub in_memory: usize,
    pub in_memory_bytes: u64,
}

/// A table's saved segments and rows at one moment, for `.tables` and
/// `.describe`. A table with a live provider is read from one published
/// snapshot, so a seal cannot show its rows twice or not at all. Any other table
/// is changed only by commands typed at this prompt: its segments are the
/// catalog's (`catalog_segments`).
pub(super) fn published_contents(
    table_name: &str,
    catalog_segments: Vec<SegmentMetadata>,
    providers: &LiveTableRegistry,
    bitmaps: &BitmapRegistry,
) -> Result<(Vec<SegmentMetadata>, Rows)> {
    if let Some(provider) = get_live_table(providers, table_name) {
        let snapshot = provider.snapshot()?;
        let mutable = snapshot.mutable();
        let rows = Rows {
            counts: snapshot.row_counts()?,
            in_memory: mutable.iter().map(MutableSegmentView::visible_rows).sum(),
            in_memory_bytes: mutable
                .iter()
                .filter(|view| view.visible_rows() > 0)
                .map(|view| view.segment().estimated_bytes())
                .sum(),
        };
        return Ok((snapshot.sealed_metadata().to_vec(), rows));
    }
    let validity = table_validity(bitmaps, table_name)?;
    let rows = Rows {
        counts: RowCounts::sealed(&catalog_segments, validity.as_ref())?,
        in_memory: 0,
        in_memory_bytes: 0,
    };
    Ok((catalog_segments, rows))
}

/// The lines `.describe` prints.
pub async fn describe_lines(
    table_name: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &ReplState,
) -> Result<Vec<String>> {
    let cause = unavailable_tables(&repl_state.recovery)?.remove(table_name);
    let table = catalog
        .read()
        .map_err(|error| anyhow::anyhow!("catalog lock poisoned: {error}"))?
        .get_table(table_name)
        .cloned();
    let header = cause.as_ref().map_or_else(
        || format!("Table {table_name}"),
        |cause| format!("Table {table_name} (unavailable: {cause})"),
    );
    let Some(table) = table else {
        // A table whose definition could not be read has a cause and nothing else.
        if cause.is_some() {
            return Ok(vec![header]);
        }
        if table_name.contains('.') {
            bail!(
                "table '{table_name}' not found. .describe covers FlareDB's own tables, \
                 not tables of an attached Iceberg catalog"
            );
        }
        bail!("table '{table_name}' not found");
    };

    let segments = table.segments().to_vec();
    let contents = if cause.is_some() {
        Contents {
            segments,
            rows: None,
        }
    } else {
        let (segments, rows) = published_contents(
            table_name,
            segments,
            &repl_state.table_provider_registry,
            &repl_state.bitmap_registry,
        )?;
        Contents {
            segments,
            rows: Some(rows),
        }
    };
    let mut lines = vec![header];
    size_lines(&mut lines, table_name, data_dir, &table, &contents).await?;
    contents_lines(&mut lines, &table, &contents);
    column_lines(&mut lines, &table);
    upsert_lines(&mut lines, &table);
    index_lines(&mut lines, &table, &contents)?;
    location_lines(&mut lines, table_name, &repl_state.iceberg_sink).await;
    ingestion_lines(&mut lines, table_name, &table, cause.is_some(), repl_state)?;
    Ok(lines)
}

async fn size_lines(
    lines: &mut Vec<String>,
    table_name: &str,
    data_dir: &Path,
    table: &TableMetadata,
    contents: &Contents,
) -> Result<()> {
    if contents.rows.is_none() && contents.segments.is_empty() {
        lines.push(String::new());
        lines
            .push("  Size and row counts are not known while the table is unavailable.".to_owned());
        return Ok(());
    }
    let files = index_files(
        &data_dir.join("tables").join(table_name),
        table,
        &contents.segments,
    )?;
    // File system calls block; no lock is held here.
    let index_bytes = tokio::task::spawn_blocking(move || total_file_size(&files))
        .await
        .context("sizing the index files panicked")??;
    lines.push(String::new());
    lines.push("Size".to_owned());
    lines.push(format!(
        "  Saved data files:  {}",
        format_size(saved_data_bytes(&contents.segments))
    ));
    lines.push(format!("  Index files:       {}", format_size(index_bytes)));
    if let Some(rows) = &contents.rows {
        lines.push(format!(
            "  Rows in memory:    {} rows, {}",
            rows.in_memory,
            format_size(rows.in_memory_bytes)
        ));
    }
    Ok(())
}

/// The size of a table's saved Parquet data files, as recorded per segment.
pub(super) fn saved_data_bytes(segments: &[SegmentMetadata]) -> u64 {
    segments.iter().map(|segment| segment.size_bytes).sum()
}

/// The index files the table's segments record for its configured indexes.
fn index_files(
    table_dir: &Path,
    table: &TableMetadata,
    segments: &[SegmentMetadata],
) -> Result<Vec<PathBuf>> {
    let mut kinds = Vec::new();
    for kind in [
        SidecarKind::StarTree,
        SidecarKind::Inverted,
        SidecarKind::Range,
    ] {
        if configured_index_hash(table, kind)?.is_some() {
            kinds.push(kind);
        }
    }
    let mut files = Vec::new();
    for segment in segments {
        for kind in &kinds {
            if let Some(state) = segment.indexes.get(*kind) {
                let directory = table_dir.join(&segment.id);
                files.extend(state.files.iter().map(|file| directory.join(file)));
            }
        }
    }
    Ok(files)
}

/// A file an index rebuild removed since its record was read is not counted.
fn total_file_size(files: &[PathBuf]) -> Result<u64> {
    let mut total = 0;
    for file in files {
        match std::fs::metadata(file) {
            Ok(metadata) => total += metadata.len(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("size of index file {}", file.display()));
            }
        }
    }
    Ok(total)
}

/// A size in the largest of B, KiB, MiB and GiB that keeps it under 1024.
pub(super) fn format_size(bytes: u64) -> String {
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    // Precision is for display only.
    #[expect(clippy::cast_precision_loss, reason = "one decimal is printed")]
    let mut value = bytes as f64 / 1024.0;
    let mut unit = "KiB";
    for next in ["MiB", "GiB"] {
        if value < 1023.95 {
            break;
        }
        value /= 1024.0;
        unit = next;
    }
    format!("{value:.1} {unit}")
}

fn contents_lines(lines: &mut Vec<String>, table: &TableMetadata, contents: &Contents) {
    if contents.rows.is_none() && contents.segments.is_empty() {
        return;
    }
    lines.push(String::new());
    lines.push("Contents".to_owned());
    if let Some(rows) = &contents.rows {
        lines.push(format!(
            "  Rows a query sees:           {}",
            rows.counts.live
        ));
        if table.upsert_config().is_some() {
            lines.push(format!(
                "  Replaced rows still stored:  {}",
                rows.counts.superseded
            ));
        }
    }
    lines.push(format!(
        "  Saved segments:              {}",
        contents.segments.len()
    ));
}

fn column_lines(lines: &mut Vec<String>, table: &TableMetadata) {
    let derived: HashSet<&str> = table
        .transform_configs()
        .unwrap_or_default()
        .iter()
        .map(|transform| transform.derived_column.as_str())
        .collect();
    let fields = table.schema().fields();
    let types: Vec<String> = fields
        .iter()
        .map(|field| field.data_type().to_string())
        .collect();
    let width = |values: &mut dyn Iterator<Item = usize>| values.max().unwrap_or_default();
    let names = width(&mut fields.iter().map(|field| field.name().len()));
    let type_names = width(&mut types.iter().map(String::len));
    lines.push(String::new());
    lines.push("Columns".to_owned());
    for (field, data_type) in fields.iter().zip(&types) {
        let null = if field.is_nullable() {
            "can be null"
        } else {
            "not null"
        };
        let mark = if derived.contains(field.name().as_str()) {
            "  (derived)"
        } else {
            ""
        };
        lines.push(
            format!(
                "  {:names$}  {data_type:type_names$}  {null:11}{mark}",
                field.name()
            )
            .trim_end()
            .to_owned(),
        );
    }
}

fn upsert_lines(lines: &mut Vec<String>, table: &TableMetadata) {
    let Some(upsert) = table.upsert_config() else {
        return;
    };
    let mode = match upsert.mode {
        UpsertMode::Full => "FULL (a new row replaces the whole old row)",
    };
    lines.push(String::new());
    lines.push("Upsert".to_owned());
    lines.push(format!("  Mode:         {mode}"));
    lines.push(format!(
        "  Key columns:  {}",
        upsert.primary_key_columns.join(", ")
    ));
}

/// Whether the index of `kind` is built in every saved segment.
fn completeness(
    table: &TableMetadata,
    segments: &[SegmentMetadata],
    kind: SidecarKind,
) -> Result<String> {
    let total = segments.len();
    if total == 0 {
        return Ok("No saved segments yet".to_owned());
    }
    let built = configured_index_hash(table, kind)?
        .map_or(0, |hash| indexed_segments(segments, kind, &hash));
    let state = if built == total {
        "Complete"
    } else {
        "Incomplete"
    };
    Ok(format!("{state} ({built} of {total} segments)"))
}

fn index_lines(lines: &mut Vec<String>, table: &TableMetadata, contents: &Contents) -> Result<()> {
    // Which segments of an unavailable table have an index is not known.
    let built = |kind: SidecarKind| {
        contents
            .rows
            .as_ref()
            .map(|_| completeness(table, &contents.segments, kind))
            .transpose()
    };
    let with_state = |settings: String, state: Option<String>| match state {
        Some(state) => format!("{settings}. {state}"),
        None => settings,
    };
    let mut indexes = Vec::new();
    if let Some(config) = table.star_tree_config() {
        let metrics: Vec<String> = config
            .metric_aggregations
            .iter()
            .flat_map(|metric| {
                metric.functions.iter().map(|function| {
                    let function = match function {
                        AggregationFunction::Sum => "SUM",
                        AggregationFunction::Count => "COUNT",
                        AggregationFunction::Min => "MIN",
                        AggregationFunction::Max => "MAX",
                        AggregationFunction::Avg => "AVG",
                        AggregationFunction::DistinctCountHll => "DISTINCT_COUNT_HLL",
                    };
                    format!("{function}({})", metric.column)
                })
            })
            .collect();
        let settings = format!(
            "dimensions {}; metrics {}",
            config.dimensions_split_order.join(", "),
            metrics.join(", ")
        );
        indexes.push(format!(
            "  Star-tree:      {}",
            with_state(settings, built(SidecarKind::StarTree)?)
        ));
    }
    if let Some(columns) = table.inverted_index_columns() {
        // The build leaves out a column of a type it cannot index, and still
        // records the index, so those columns are named apart.
        let (covered, skipped): (Vec<&String>, Vec<&String>) = columns.iter().partition(|column| {
            table
                .schema()
                .field_with_name(column)
                .is_ok_and(|field| is_indexable_type(field.data_type()))
        });
        let skipped: Vec<String> = skipped
            .iter()
            .filter_map(|column| table.schema().field_with_name(column).ok())
            .map(|field| format!("{} (type {})", field.name(), field.data_type()))
            .collect();
        let mut parts = Vec::new();
        if !covered.is_empty() {
            let names: Vec<&str> = covered.iter().map(|column| column.as_str()).collect();
            parts.push(with_state(names.join(", "), built(SidecarKind::Inverted)?));
        }
        if !skipped.is_empty() {
            parts.push(format!(
                "Not built, the type cannot be indexed: {}",
                skipped.join(", ")
            ));
        }
        let text = parts.join(". ");
        indexes.push(format!("  Inverted:       {text}"));
    }
    if let Some(columns) = table.range_index_columns() {
        indexes.push(format!(
            "  Range:          {}",
            with_state(columns.join(", "), built(SidecarKind::Range)?)
        ));
    }
    let bloom = table.bloom_filter_column_names();
    if !bloom.is_empty() {
        indexes.push(format!(
            "  Bloom filters:  {} (stored inside the data files)",
            bloom.join(", ")
        ));
    }
    if !indexes.is_empty() {
        lines.push(String::new());
        lines.push("Indexes".to_owned());
        lines.append(&mut indexes);
    }
    Ok(())
}

/// Where the table's data files are written, from its Iceberg metadata. Metadata
/// that cannot be read is named on the line: the rest of the report does not
/// depend on it.
async fn location_lines(lines: &mut Vec<String>, table_name: &str, sink: &IcebergSink) {
    let location = sink.load_owned_table(table_name).await.and_then(|table| {
        let file = DefaultLocationGenerator::new(table.metadata())
            .context("data file location")?
            .generate_location(None, "file");
        let directory = file
            .strip_suffix("/file")
            .context("data file location has no directory")?;
        Ok(directory.to_owned())
    });
    let location = location.unwrap_or_else(|error| format!("not readable: {error:#}"));
    lines.push(String::new());
    lines.push("Location".to_owned());
    lines.push(format!("  Data files:  {location}"));
}

fn ingestion_lines(
    lines: &mut Vec<String>,
    table_name: &str,
    table: &TableMetadata,
    unavailable: bool,
    repl_state: &ReplState,
) -> Result<()> {
    let Some(config) = table.ingestion_config() else {
        return Ok(());
    };
    // The table's own entry first, then one per partition in partition order.
    let mut health: Vec<_> = repl_state
        .health_registry
        .read()
        .map_err(|error| anyhow::anyhow!("ingestion health poisoned: {error}"))?
        .iter()
        .filter(|(name, _)| is_table_entry(name, table_name))
        .map(|(_, health)| health.clone())
        .collect();
    health.sort_by_key(|health| health.partition);

    // `.ingest` is refused for an unavailable table, unless a failed stop left it
    // to be rebuilt by that command.
    let resume = if unavailable && !repl_state.stop_recovery_pending.contains(table_name) {
        String::new()
    } else {
        format!(" (`.ingest {} {table_name}` resumes it)", config.topic)
    };
    let state = if config.stopped {
        format!("stopped{resume}")
    } else if let Some(active) = repl_state.active_ingestions.get(table_name) {
        // Every entry is this run's: a source starts with none. A partition is
        // `consuming`, or names what stopped it.
        let waiting = health
            .iter()
            .any(|health| health.status == WAITING_FOR_TOPIC);
        let failed = health
            .iter()
            .any(|health| !matches!(health.status.as_str(), "consuming" | WAITING_FOR_TOPIC));
        if failed {
            "error".to_owned()
        } else if waiting {
            "waiting for the topic".to_owned()
        } else {
            format!("running ({} partitions)", active.partition_count())
        }
    } else {
        format!("not running{resume}")
    };
    lines.push(String::new());
    lines.push("Ingestion".to_owned());
    lines.push(format!("  Topic:       {}", config.topic));
    lines.push(format!("  State:       {state}"));
    for entry in health {
        let Some(error) = entry.error else {
            continue;
        };
        let partition = entry
            .partition
            .map_or_else(String::new, |partition| format!("partition {partition}: "));
        lines.push(format!("  Last error:  {partition}{error}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use datafusion::execution::memory_pool::UnboundedMemoryPool;
    use datafusion::prelude::SessionContext;
    use rdkafka::ClientConfig;
    use rdkafka::mocking::MockCluster;
    use rdkafka::producer::{FutureProducer, FutureRecord};

    use super::*;
    use crate::tests::test_repl_state;

    /// A server's in-memory state on a temporary data directory.
    struct Server {
        _directory: tempfile::TempDir,
        data_dir: PathBuf,
        catalog: Arc<RwLock<Catalog>>,
        state: ReplState,
        ctx: SessionContext,
    }

    impl Server {
        async fn start() -> Result<Self> {
            let directory = tempfile::tempdir()?;
            let data_dir = directory.path().canonicalize()?;
            let catalog = Arc::new(RwLock::new(Catalog::new(&data_dir)));
            let mut state = test_repl_state(&catalog, &data_dir).await;
            state.ingestion_memory_pool = Some(Arc::new(UnboundedMemoryPool::default()));
            Ok(Self {
                _directory: directory,
                data_dir,
                catalog,
                state,
                ctx: SessionContext::new(),
            })
        }

        async fn run(&mut self, command: &str) -> Result<()> {
            crate::repl::handle_input(
                &self.ctx,
                command,
                &self.data_dir,
                &self.catalog,
                &mut self.state,
                Duration::from_secs(60),
            )
            .await?;
            Ok(())
        }

        async fn describe(&self, table: &str) -> Result<String> {
            let lines = describe_lines(table, &self.data_dir, &self.catalog, &self.state).await?;
            let text = lines.join("\n");
            println!("{text}\n");
            Ok(text)
        }

        async fn load(&mut self, table: &str, name: &str, csv: &str) -> Result<()> {
            let path = self.data_dir.join(name);
            std::fs::write(&path, csv)?;
            self.run(&format!(".load {} {table}", path.display())).await
        }

        /// Wait until every segment of `table` records its configured indexes.
        /// (A build that is running is not counted as pending.)
        async fn indexed(&self, table: &str) -> Result<()> {
            tokio::time::timeout(Duration::from_secs(60), async {
                loop {
                    let complete = self
                        .catalog
                        .read()
                        .expect("catalog")
                        .get_table(table)
                        .is_some_and(|table| {
                            [SidecarKind::StarTree, SidecarKind::Inverted]
                                .into_iter()
                                .all(|kind| {
                                    configured_index_hash(table, kind)
                                        .expect("configured index hash")
                                        .is_none_or(|hash| {
                                            indexed_segments(table.segments(), kind, &hash)
                                                == table.segments().len()
                                        })
                                })
                        });
                    if complete {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .context("index builds did not finish")
        }
    }

    const EVENTS: &str = r#".create events '[{"name":"city","type":"Utf8","nullable":false},{"name":"amount","type":"Int64","nullable":true},{"name":"ok","type":"Boolean","nullable":true}]'"#;

    /// The total size of the files under `directory` that `wanted` accepts.
    fn size_on_disk(directory: &Path, wanted: &dyn Fn(&Path) -> bool) -> u64 {
        std::fs::read_dir(directory)
            .expect("directory")
            .map(|entry| entry.expect("entry").path())
            .map(|path| {
                if path.is_dir() {
                    size_on_disk(&path, wanted)
                } else if wanted(&path) {
                    std::fs::metadata(&path).expect("metadata").len()
                } else {
                    0
                }
            })
            .sum()
    }

    fn extension_is(path: &Path, extension: &str) -> bool {
        path.extension().is_some_and(|found| found == extension)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_loaded_table_and_an_empty_one_are_described() -> Result<()> {
        let mut server = Server::start().await?;
        server.run(EVENTS).await?;

        let empty = server.describe("events").await?;
        for expected in [
            "Saved data files:  0 B",
            "Index files:       0 B",
            "Rows in memory:    0 rows, 0 B",
            "Rows a query sees:           0",
            "Saved segments:              0",
            "city    Utf8     not null",
            "amount  Int64    can be null",
            "Data files:  ",
        ] {
            assert!(empty.contains(expected), "{expected}: {empty}");
        }
        for absent in ["Upsert", "Indexes", "Ingestion", "Replaced"] {
            assert!(!empty.contains(absent), "{absent}: {empty}");
        }

        server
            .load(
                "events",
                "a.csv",
                "city,amount,ok\nSydney,1,true\nPerth,2,false\n",
            )
            .await?;
        server
            .load("events", "b.csv", "city,amount,ok\nPerth,3,true\n")
            .await?;
        server.run(".inverted events set city,ok").await?;
        server
            .run(r#".index events set '{"dimensions_split_order":["city"],"metric_aggregations":[{"column":"amount","functions":["SUM","AVG"]}]}'"#)
            .await?;
        server.indexed("events").await?;
        // A second build leaves the first one's files on disk until a restart.
        server.run(".inverted events set city").await?;
        server.indexed("events").await?;
        server.run(".inverted events set city,ok").await?;
        server.indexed("events").await?;

        let loaded = server.describe("events").await?;
        let data = size_on_disk(&server.data_dir.join("warehouse"), &|path| {
            extension_is(path, "parquet")
        });
        let table_dir = server.data_dir.join("tables").join("events");
        let segments = server
            .catalog
            .read()
            .expect("catalog")
            .get_table("events")
            .expect("events")
            .segments()
            .to_vec();
        let live: HashSet<PathBuf> = segments
            .iter()
            .flat_map(|segment| {
                segment
                    .indexes
                    .referenced_files()
                    .into_iter()
                    .map(|file| table_dir.join(&segment.id).join(file))
                    .collect::<Vec<_>>()
            })
            .collect();
        let index = size_on_disk(&table_dir, &|path| live.contains(path));
        assert!(
            size_on_disk(&table_dir, &|path| extension_is(path, "idx")) > index,
            "a superseded index file is on disk"
        );
        for expected in [
            format!("Saved data files:  {}", format_size(data)),
            format!("Index files:       {}", format_size(index)),
            "Rows a query sees:           3".to_owned(),
            "Saved segments:              2".to_owned(),
            "Star-tree:      dimensions city; metrics SUM(amount), AVG(amount). Complete (2 of 2 segments)"
                .to_owned(),
            "Inverted:       city. Complete (2 of 2 segments). Not built, the type cannot be \
             indexed: ok (type Boolean)"
                .to_owned(),
        ] {
            assert!(loaded.contains(&expected), "{expected}: {loaded}");
        }
        assert_eq!(
            total_file_size(&live.into_iter().collect::<Vec<_>>())?,
            index
        );
        assert_eq!(saved_data_bytes(&segments), data);
        assert!(!loaded.contains("Ingestion"), "{loaded}");
        server.state.indexer.shutdown().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replaced_rows_are_counted_apart_and_names_and_causes_are_reported() -> Result<()> {
        let mut server = Server::start().await?;
        server
            .run(r#".create profiles '[{"name":"id","type":"Int64","nullable":false}]' --upsert '{"mode":"FULL","primary_key_columns":["id"]}'"#)
            .await?;
        server.load("profiles", "a.csv", "id\n1\n2\n3\n").await?;
        server.load("profiles", "b.csv", "id\n2\n3\n4\n").await?;
        let upsert = server.describe("profiles").await?;
        for expected in [
            "Rows a query sees:           4",
            "Replaced rows still stored:  2",
            "Saved segments:              2",
            "Mode:         FULL",
            "Key columns:  id",
        ] {
            assert!(upsert.contains(expected), "{expected}: {upsert}");
        }

        let error = server.describe("nope").await.expect_err("unknown");
        assert_eq!(error.to_string(), "table 'nope' not found");
        let error = server
            .describe("lake.demo.events")
            .await
            .expect_err("foreign");
        assert!(
            error.to_string().contains("attached Iceberg catalog"),
            "{error}"
        );

        flaredb_engine::health::mark_unavailable(
            &server.state.recovery,
            "profiles",
            "a data file is missing",
        )?;
        let unavailable = server.describe("profiles").await?;
        for expected in [
            "Table profiles (unavailable: a data file is missing)",
            "Saved data files:  ",
            "Saved segments:              2",
            "Key columns:  id",
            "Data files:  ",
        ] {
            assert!(unavailable.contains(expected), "{expected}: {unavailable}");
        }
        for absent in ["Rows a query sees", "Replaced", "Rows in memory"] {
            assert!(!unavailable.contains(absent), "{absent}: {unavailable}");
        }

        // A failed rebuild leaves the table no segments: nothing is counted.
        server
            .catalog
            .write()
            .expect("catalog")
            .replace_segments("profiles", Vec::new())?;
        let unknown = server.describe("profiles").await?;
        assert!(
            unknown.contains("Size and row counts are not known"),
            "{unknown}"
        );
        for absent in ["Saved data files", "Saved segments", "0 B"] {
            assert!(!unknown.contains(absent), "{absent}: {unknown}");
        }

        // A table whose definition could not be read has no catalog entry.
        flaredb_engine::health::mark_unavailable(&server.state.recovery, "orders", "bad metadata")?;
        assert_eq!(
            server.describe("orders").await?,
            "Table orders (unavailable: bad metadata)"
        );
        server.state.indexer.shutdown().await;
        Ok(())
    }

    /// Send one record per id to partition 0 of `profile-events`.
    async fn produce(brokers: &str, ids: &[i64]) -> Result<()> {
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .create()?;
        for id in ids {
            let payload = format!(r#"{{"id":{id}}}"#);
            producer
                .send(
                    FutureRecord::<(), _>::to("profile-events")
                        .partition(0)
                        .payload(&payload),
                    Duration::from_secs(10),
                )
                .await
                .map_err(|(error, _)| error)?;
        }
        Ok(())
    }

    /// Wait until the description of `profiles` contains `expected`.
    async fn described(server: &Server, table: &str, expected: &str) -> Result<String> {
        tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let text = server.describe(table).await?;
                if text.contains(expected) {
                    return anyhow::Ok(text);
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .with_context(|| format!("never described with '{expected}'"))?
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_resumed_table_does_not_report_a_failed_partitions_old_error() -> Result<()> {
        let cluster = MockCluster::new(1)?;
        cluster.create_topic("profile-events", 1, 1)?;
        let brokers = cluster.bootstrap_servers();
        let mut server = Server::start().await?;
        server
            .run(r#".create profiles '[{"name":"id","type":"Int64","nullable":false}]'"#)
            .await?;
        server
            .run(&format!(
                ".ingest profile-events profiles --brokers {brokers}"
            ))
            .await?;
        produce(&brokers, &[1]).await?;
        described(&server, "profiles", "Rows in memory:    1 rows").await?;

        // A file where the data directory goes: the seal fails.
        let data = server.data_dir.join("warehouse/flaredb/profiles/data");
        std::fs::write(&data, "x")?;
        server
            .run(".flush profiles")
            .await
            .expect_err("the seal fails");
        let failed = described(&server, "profiles", "State:       error").await?;
        assert!(failed.contains("Last error:  partition 0: "), "{failed}");

        std::fs::remove_file(&data)?;
        server
            .run(".stop profiles")
            .await
            .expect_err("the failed partition is reported");
        server.run(".ingest profile-events profiles").await?;
        let resumed = server.describe("profiles").await?;
        assert!(
            resumed.contains("State:       running (1 partitions)"),
            "{resumed}"
        );
        assert!(!resumed.contains("Last error"), "{resumed}");
        assert!(
            server
                .state
                .health_registry
                .read()
                .expect("health")
                .get("profiles:p0")
                .is_none_or(|health| health.error.is_none()),
            "/health still reports the old error"
        );
        server.run(".stop profiles").await?;
        server.state.indexer.shutdown().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn range_and_bloom_settings_derived_columns_and_missing_indexes_are_shown() -> Result<()>
    {
        let mut server = Server::start().await?;
        let config = server.data_dir.join("orders.json");
        std::fs::write(
            &config,
            r#"{"tableName":"orders",
                "schema":[{"name":"city","type":"Utf8","nullable":false},
                          {"name":"amount","type":"Int64","nullable":false}],
                "transformConfigs":[{"columnName":"prefix",
                                     "transformFunction":"substr(city, 0, 2)"}],
                "indexConfig":{"rangeIndexColumns":["amount"],
                               "bloomFilterColumns":["city"]}}"#,
        )?;
        server.run(&format!(".table {}", config.display())).await?;
        server
            .load("orders", "a.csv", "city,amount\nSydney,1\nPerth,2\n")
            .await?;
        server
            .load("orders", "b.csv", "city,amount\nHobart,3\n")
            .await?;
        let complete = described(&server, "orders", "Complete (2 of 2 segments)").await?;
        let range_files = size_on_disk(&server.data_dir.join("tables").join("orders"), &|path| {
            path.file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with("range_"))
        });
        assert!(range_files > 0);
        for expected in [
            "Range:          amount. Complete (2 of 2 segments)".to_owned(),
            "Bloom filters:  city (stored inside the data files)".to_owned(),
            "(derived)".to_owned(),
            format!("Index files:       {}", format_size(range_files)),
        ] {
            assert!(complete.contains(&expected), "{expected}: {complete}");
        }

        let segment = server
            .catalog
            .read()
            .expect("catalog")
            .get_table("orders")
            .context("orders")?
            .segments()[0]
            .id
            .clone();
        server.catalog.write().expect("catalog").set_segment_index(
            "orders",
            &segment,
            SidecarKind::Range,
            None,
        )?;
        let missing = server.describe("orders").await?;
        assert!(
            missing.contains("Range:          amount. Incomplete (1 of 2 segments)"),
            "{missing}"
        );

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_streaming_table_is_described_while_running_and_once_stopped() -> Result<()> {
        let cluster = MockCluster::new(1)?;
        cluster.create_topic("profile-events", 2, 1)?;
        let brokers = cluster.bootstrap_servers();
        let mut server = Server::start().await?;
        server
            .run(r#".create profiles '[{"name":"id","type":"Int64","nullable":false}]' --upsert '{"mode":"FULL","primary_key_columns":["id"]}'"#)
            .await?;
        server
            .run(&format!(
                ".ingest profile-events profiles --brokers {brokers}"
            ))
            .await?;

        produce(&brokers, &[1, 2, 1]).await?;
        tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let text = server.describe("profiles").await?;
                if text.contains("Rows in memory:    3 rows") {
                    return anyhow::Ok(());
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .context("the records were not consumed")??;

        let running = server.describe("profiles").await?;
        for expected in [
            "Saved data files:  0 B",
            "Rows a query sees:           2",
            "Replaced rows still stored:  1",
            "Key columns:  id",
            "Topic:       profile-events",
            "State:       running (2 partitions)",
            "Data files:  ",
        ] {
            assert!(running.contains(expected), "{expected}: {running}");
        }
        assert!(!running.contains(&brokers), "{running}");

        server.run(".stop profiles").await?;
        let stopped = server.describe("profiles").await?;
        for expected in [
            "Rows in memory:    0 rows, 0 B",
            "Rows a query sees:           2",
            "State:       stopped (`.ingest profile-events profiles` resumes it)",
        ] {
            assert!(stopped.contains(expected), "{expected}: {stopped}");
        }

        // An unavailable table is not offered a command that is refused.
        flaredb_engine::health::mark_unavailable(&server.state.recovery, "profiles", "broken")?;
        let unavailable = server.describe("profiles").await?;
        assert!(
            unavailable.contains("State:       stopped") && !unavailable.contains("resumes it"),
            "{unavailable}"
        );
        flaredb_engine::health::remove(&server.state.recovery, "profiles")?;

        // Metadata that cannot be read costs the location line and no other.
        let metadata = server.data_dir.join("warehouse/flaredb/profiles/metadata");
        let moved = server.data_dir.join("moved-metadata");
        std::fs::rename(&metadata, &moved)?;
        let unread = server.describe("profiles").await?;
        std::fs::rename(&moved, &metadata)?;
        for expected in [
            "Data files:  not readable: ",
            "Saved segments:              1",
            "Key columns:  id",
            "State:       stopped",
        ] {
            assert!(unread.contains(expected), "{expected}: {unread}");
        }

        // The command the line gives resumes it.
        server.run(".ingest profile-events profiles").await?;
        let resumed = server.describe("profiles").await?;
        assert!(
            resumed.contains("State:       running (2 partitions)"),
            "{resumed}"
        );

        server.run(".stop profiles").await?;

        // Brokers that cannot be reached give the state and the last error.
        server
            .run(".ingest profile-events profiles --brokers 127.0.0.1:1")
            .await?;
        let failing = server.describe("profiles").await?;
        for expected in ["State:       error", "Last error:  "] {
            assert!(failing.contains(expected), "{expected}: {failing}");
        }
        server.run(".stop profiles").await?;
        server.state.indexer.shutdown().await;
        Ok(())
    }

    #[test]
    fn sizes_are_readable_and_the_command_list_names_describe() {
        for (bytes, text) in [
            (0, "0 B"),
            (1023, "1023 B"),
            (1536, "1.5 KiB"),
            (1024 * 1024 - 1, "1.0 MiB"),
            (13 * 1024 * 1024, "13.0 MiB"),
            (5 * 1024 * 1024 * 1024, "5.0 GiB"),
        ] {
            assert_eq!(format_size(bytes), text);
        }
        assert!(crate::repl::help::HELP.contains(".describe <table_name>"));
    }
}
