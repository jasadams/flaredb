pub mod commands;
pub mod help;

use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::Instant;

use anyhow::Result;
use datafusion::prelude::SessionContext;
use rustyline::DefaultEditor;

use flaredb_engine::catalog::Catalog;
use flaredb_engine::engine::EngineState;
use flaredb_engine::engine::config_files::apply_table_config;
use flaredb_engine::engine::drop::drop_table_command;
use flaredb_engine::engine::streaming::{handle_flush, handle_stop};

use commands::bloom::handle_bloom;
use commands::describe::handle_describe;
use commands::index::handle_index;
use commands::ingestion::{handle_ingest, handle_status};
use commands::inverted::handle_inverted;
use commands::load::handle_load;
use commands::table::{handle_create, handle_schema, handle_tables};
use commands::transform::handle_transform;

pub async fn repl_loop(
    ctx: &SessionContext,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut EngineState,
    query_timeout: std::time::Duration,
) -> Result<()> {
    let mut rl = DefaultEditor::new()?;

    loop {
        let line = match rl.readline("sql> ") {
            Ok(line) => line,
            Err(
                rustyline::error::ReadlineError::Interrupted | rustyline::error::ReadlineError::Eof,
            ) => break,
            Err(e) => {
                eprintln!("Error: {e}");
                break;
            }
        };

        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        let _ = rl.add_history_entry(trimmed);

        // A paste arrives as one input holding every pasted line (bracketed
        // paste), so each command in it runs on its own, in order.
        for command in split_pasted_input(trimmed) {
            match handle_input(ctx, &command, data_dir, catalog, repl_state, query_timeout).await {
                Ok(true) => return Ok(()),
                Ok(false) => {}
                Err(e) => eprintln!("Error: {e:#}"),
            }
        }
    }

    Ok(())
}

/// Whether `line` is a dot-command: `.` followed by a letter (so `.5 AS x`, a
/// continuation of a statement, is not).
fn is_dot_command(line: &str) -> bool {
    line.strip_prefix('.')
        .and_then(|rest| rest.chars().next())
        .is_some_and(|c| c.is_ascii_alphabetic())
}

/// The SQL code of `line` (the text before a `--` comment, outside quotes), and
/// whether a single-quoted string is still open at its end, given whether one was
/// open at its start.
fn sql_code_of(line: &str, mut in_string: bool) -> (&str, bool) {
    let bytes = line.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => in_string = !in_string,
            b'-' if !in_string && bytes.get(i + 1) == Some(&b'-') => {
                return (&line[..i], in_string);
            }
            _ => {}
        }
        i += 1;
    }
    (line, in_string)
}

/// The commands in one input line or paste, in order. A line starting with a
/// dot-command (`.` and a letter) is a command of its own. SQL lines, kept as they
/// were pasted and joined by newlines, accumulate until a line whose code ends
/// with `;` outside a quoted string and `--` comment, so a multi-line statement
/// stays one statement; SQL still open at the end of the input, or at the next
/// dot-command, runs as it is. Blank and comment-only lines outside a statement
/// run nothing. An input of one line is that line.
fn split_pasted_input(input: &str) -> Vec<String> {
    let mut commands = Vec::new();
    let mut statement = String::new();
    let mut has_code = false;
    let mut in_string = false;
    for line in input.lines() {
        let trimmed = line.trim();
        if !in_string && is_dot_command(trimmed) {
            if has_code {
                commands.push(std::mem::take(&mut statement));
            }
            statement.clear();
            has_code = false;
            commands.push(trimmed.to_owned());
            continue;
        }
        let (code, open) = sql_code_of(line, in_string);
        in_string = open;
        let code = code.trim();
        if !has_code && code.is_empty() && !in_string {
            continue;
        }
        if !statement.is_empty() {
            statement.push('\n');
        }
        statement.push_str(if statement.is_empty() { trimmed } else { line });
        has_code |= !code.is_empty() || in_string;
        if !in_string && code.ends_with(';') {
            commands.push(std::mem::take(&mut statement));
            has_code = false;
        }
    }
    if has_code {
        commands.push(statement);
    }
    commands
}

#[cfg(test)]
mod load_args_tests {
    use super::parse_load_args;

    #[test]
    fn a_path_may_hold_spaces_and_the_last_word_is_the_table() {
        assert_eq!(
            parse_load_args(" ~/Application Support/a b.csv  t "),
            Some(("~/Application Support/a b.csv", "t"))
        );
        assert_eq!(parse_load_args(" a.csv t"), Some(("a.csv", "t")));
        assert_eq!(parse_load_args(" a.csv"), None);
        assert_eq!(parse_load_args(""), None);
    }
}

#[cfg(test)]
mod paste_tests {
    use super::split_pasted_input;

    #[test]
    fn a_paste_of_several_load_lines_is_one_command_per_line() {
        assert_eq!(
            split_pasted_input(".load a.parquet t\n.load b.parquet t\r\n\n.load c.csv t\n"),
            [".load a.parquet t", ".load b.parquet t", ".load c.csv t"]
        );
    }

    #[test]
    fn a_multi_line_select_is_one_statement() {
        assert_eq!(
            split_pasted_input("SELECT a,\n  COUNT(*)\nFROM t\nGROUP BY a;"),
            ["SELECT a,\n  COUNT(*)\nFROM t\nGROUP BY a;"]
        );
    }

    #[test]
    fn a_paste_mixing_a_load_and_sql_keeps_the_order() {
        assert_eq!(
            split_pasted_input(".load a.csv t\nSELECT COUNT(*)\nFROM t;\n.tables\nSELECT 1"),
            [
                ".load a.csv t",
                "SELECT COUNT(*)\nFROM t;",
                ".tables",
                "SELECT 1"
            ]
        );
    }

    #[test]
    fn a_typed_line_is_unchanged() {
        assert_eq!(split_pasted_input("SELECT 1"), ["SELECT 1"]);
        assert_eq!(split_pasted_input(".tables"), [".tables"]);
    }

    #[test]
    fn open_sql_before_a_dot_command_runs_first() {
        assert_eq!(
            split_pasted_input("SELECT 1\n.tables"),
            ["SELECT 1", ".tables"]
        );
    }

    #[test]
    fn a_continuation_line_starting_with_a_dot_stays_in_the_statement() {
        assert_eq!(
            split_pasted_input("SELECT 1 +\n.5 AS x;\n.tables"),
            ["SELECT 1 +\n.5 AS x;", ".tables"]
        );
    }

    #[test]
    fn a_semicolon_inside_a_string_or_comment_does_not_end_the_statement() {
        assert_eq!(
            split_pasted_input("SELECT 'a;\n  .load x t;\nb' AS s -- note;\nFROM t;"),
            ["SELECT 'a;\n  .load x t;\nb' AS s -- note;\nFROM t;"]
        );
    }

    #[test]
    fn a_comment_only_line_runs_nothing() {
        assert_eq!(
            split_pasted_input("-- note;\n.tables\n\n-- more\nSELECT 1;"),
            [".tables", "SELECT 1;"]
        );
    }
}

/// `.load <path> <table_name>`: the table name is the last word, and everything
/// before it is the path, which may hold spaces.
fn parse_load_args(args: &str) -> Option<(&str, &str)> {
    let (path, table_name) = args.trim().rsplit_once(char::is_whitespace)?;
    Some((path.trim_end(), table_name))
}

/// Run one command or statement.
pub async fn handle_input(
    ctx: &SessionContext,
    input: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut EngineState,
    query_timeout: std::time::Duration,
) -> Result<bool> {
    let outcome = run_input(ctx, input, data_dir, catalog, repl_state, query_timeout).await;
    // A command can drop a table or change its index configuration, including
    // one that then fails.
    repl_state.indexer.cancel_stale_jobs();
    outcome
}

#[allow(clippy::too_many_lines)]
async fn run_input(
    ctx: &SessionContext,
    input: &str,
    data_dir: &Path,
    catalog: &Arc<RwLock<Catalog>>,
    repl_state: &mut EngineState,
    query_timeout: std::time::Duration,
) -> Result<bool> {
    if input.eq_ignore_ascii_case(".quit") || input.eq_ignore_ascii_case(".exit") {
        return Ok(true);
    }

    if input.eq_ignore_ascii_case(".tables") {
        handle_tables(
            catalog,
            &repl_state.table_provider_registry,
            &repl_state.bitmap_registry,
            &repl_state.recovery,
        )?;
        return Ok(false);
    }

    if input.eq_ignore_ascii_case(".status") {
        handle_status(repl_state);
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".schema") {
        let table_name = rest.trim();
        if table_name.is_empty() {
            println!("Usage: .schema <table_name>");
            return Ok(false);
        }
        handle_schema(catalog, table_name)?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".describe") {
        let table_name = rest.trim();
        if table_name.is_empty() {
            println!("Usage: .describe <table_name>");
            return Ok(false);
        }
        handle_describe(table_name, data_dir, catalog, repl_state).await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".drop") {
        let table_name = rest.trim();
        if table_name.is_empty() {
            println!("Usage: .drop <table_name>");
            return Ok(false);
        }
        drop_table_command(ctx, catalog, data_dir, table_name, repl_state).await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".index") {
        handle_index(
            catalog,
            &repl_state.iceberg_sink,
            data_dir,
            rest.trim(),
            &repl_state.indexer,
        )
        .await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".transform") {
        handle_transform(catalog, &repl_state.iceberg_sink, rest.trim()).await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".inverted") {
        handle_inverted(
            catalog,
            &repl_state.iceberg_sink,
            data_dir,
            rest.trim(),
            &repl_state.indexer,
        )
        .await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".bloom") {
        handle_bloom(catalog, &repl_state.iceberg_sink, rest.trim()).await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".table") {
        let path = rest.trim();
        if path.is_empty() {
            println!("Usage: .table <path_to_config.json>");
            return Ok(false);
        }
        apply_table_config(ctx, Path::new(path), data_dir, catalog, repl_state).await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".create") {
        handle_create(
            catalog,
            &repl_state.iceberg_sink,
            &repl_state.pk_index_registry,
            rest.trim(),
        )
        .await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".load") {
        let Some((path, table_name)) = parse_load_args(rest) else {
            println!("Usage: .load <path> <table_name>");
            return Ok(false);
        };
        anyhow::ensure!(
            !repl_state.stop_recovery_pending.contains(table_name),
            "table '{table_name}' has not been rebuilt since its failed stop: run `.stop {table_name}` or `.ingest <topic> {table_name}` first"
        );
        handle_load(
            catalog,
            data_dir,
            path,
            table_name,
            &repl_state.iceberg_sink,
            &repl_state.load_registries(table_name),
        )
        .await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".ingest") {
        handle_ingest(ctx, rest.trim(), data_dir, catalog, repl_state).await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".stop") {
        let table_name = rest.trim();
        if table_name.is_empty() {
            println!("Usage: .stop <table_name>");
            return Ok(false);
        }
        handle_stop(table_name, data_dir, catalog, repl_state).await?;
        return Ok(false);
    }

    if let Some(rest) = input.strip_prefix(".flush") {
        let table_name = rest.trim();
        if table_name.is_empty() {
            println!("Usage: .flush <table_name>");
            return Ok(false);
        }
        handle_flush(table_name, data_dir, catalog, repl_state).await?;
        return Ok(false);
    }

    if input.starts_with('.') {
        println!("Unknown command: {input}");
        return Ok(false);
    }

    // `ATTACH ICEBERG CATALOG ...` is not in DataFusion's SQL grammar, so
    // intercept it before the SQL fall-through. Connection/auth errors surface
    // explicitly via the `?` — no fallback/degraded mode. The registry is also
    // handed the raw catalog handle so foreign star-trees can resolve it.
    if let Some(request) = flaredb_engine::iceberg_attach::parse_attach_iceberg_catalog(input)? {
        flaredb_engine::iceberg_attach::attach_iceberg_catalog_with_registry(
            ctx,
            &request,
            repl_state.object_store_config.as_deref(),
            Some((
                &repl_state.iceberg_startree_registry,
                repl_state.object_store_config.clone(),
            )),
        )
        .await?;
        println!(
            "Attached Iceberg catalog '{}' ({} namespace(s) available)",
            request.catalog_name,
            ctx.catalog(&request.catalog_name)
                .map_or(0, |c| c.schema_names().len())
        );
        return Ok(false);
    }

    // `CREATE/DROP STARTREE INDEX ...` is likewise not in DataFusion's grammar.
    // Intercept it before the SQL fall-through. The build runs asynchronously
    // (queryable-before-indexed); MoR tables are rejected loudly here.
    if let Some(ddl) = flaredb_engine::iceberg_startree::ddl::parse_startree_ddl(input)? {
        let qualified = flaredb_engine::iceberg_startree::ddl::execute_startree_ddl(
            &ddl,
            &repl_state.iceberg_startree_registry,
            &flaredb_engine::iceberg_startree::build::BuildResources {
                data_dir: data_dir.to_path_buf(),
                memory_pool: Arc::clone(&repl_state.memory_pool),
            },
        )
        .await?;
        match ddl {
            flaredb_engine::iceberg_startree::ddl::StarTreeDdl::Create { .. } => {
                println!(
                    "Defined star-tree on '{qualified}' (building in background; \
                     queries scan until the build completes)"
                );
            }
            flaredb_engine::iceberg_startree::ddl::StarTreeDdl::Drop { .. } => {
                println!("Dropped star-tree on '{qualified}'");
            }
        }
        return Ok(false);
    }

    let start = Instant::now();
    // One budget for planning and execution, on the one session. The query runs
    // in its own task (a CPU-bound operator can poll without an await point), so
    // the budget is enforced by the REPL even while the query runs; on expiry the
    // task is aborted and its stream dropped.
    let session = ctx.clone();
    let sql = input.to_owned();
    let mut execution = flaredb_engine::bounded_query::QueryTask::new(tokio::spawn(async move {
        let df = match flaredb_engine::bounded_query::plan_entry_query(&session, &sql).await? {
            flaredb_engine::bounded_query::EntryQuery::NoopStatement => {
                return Ok::<_, anyhow::Error>(None);
            }
            flaredb_engine::bounded_query::EntryQuery::Query(df) => df,
        };
        let plan = df.create_physical_plan().await?;
        let results = datafusion::physical_plan::collect(plan, session.task_ctx()).await?;
        Ok::<_, anyhow::Error>(Some(results))
    }));
    let results =
        match flaredb_engine::bounded_query::await_bounded(&mut execution, query_timeout).await {
            flaredb_engine::bounded_query::BoundedTask::Completed(Ok(results)) => results?,
            flaredb_engine::bounded_query::BoundedTask::Completed(Err(error)) => {
                return Err(anyhow::anyhow!("query task failed: {error}"));
            }
            flaredb_engine::bounded_query::BoundedTask::TimedOut => {
                println!("query timed out after {}s", query_timeout.as_secs());
                return Ok(false);
            }
        };
    // Printing is outside the budget: it cannot be interrupted, and a result that
    // is ready has not timed out.
    let mut row_count = 0;
    if let Some(results) = results {
        row_count = results
            .iter()
            .map(datafusion::arrow::array::RecordBatch::num_rows)
            .sum();
        datafusion::common::arrow::util::pretty::print_batches(&results)?;
    }
    println!("{row_count} row(s) in {:.2?}", start.elapsed());

    Ok(false)
}
