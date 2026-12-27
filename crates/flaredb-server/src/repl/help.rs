//! The command list the REPL prints at start.

/// Every REPL command with its arguments.
pub const HELP: &str = r#"Commands:
  .table <config.json>                         — create table from config (schema + ingestion + indexes)
  .load <path> <table_name>                    — load a CSV or Parquet file, a directory of them or a glob (a/*.parquet) into a table
                                                 files in byte-wise name order (hits_10 before hits_2), one segment each; every file must match the table's schema;
                                                 a file too large for 30% of --memory-limit is saved in pieces, a segment each, and a failure keeps the pieces saved;
                                                 ~ is your home directory; hidden files and subdirectories are skipped, and key=value/ partition directories are not read as columns;
                                                 an upsert table keeps the last row of a file for a repeated key, and a later file wins over an earlier one
  .create <table> '<schema_json>' [--upsert '<upsert_json>'] — create an empty table from a schema
                                                 schema_json: [{"name":"id","type":"Int64","nullable":false},{"name":"city","type":"Utf8","nullable":true}]
                                                 all three keys are required; type is an Arrow type name (Int64, Float64, Utf8, Boolean, ...) or List(item:Utf8:true)
                                                 upsert_json: {"mode":"FULL","primary_key_columns":["id"]}
                                                 makes a repeated primary key replace the earlier row
  .tables                                      — list registered tables, with the size of their saved data
  .describe <table_name>                       — size, rows, columns, indexes, location and ingestion of a table
  .schema <table_name>                         — show table schema
  .drop <table_name>                           — drop a table and delete its local state
  .index <table> set '<json>'                  — set star-tree index config on a table
  .index <table> drop                          — drop the star-tree index
  .index <table> status                        — show index build status
  .index <table> show                          — show current index config
  .index                                       — list tables with indexes
  .ingest <topic> <table> [--brokers host:port] [--read-ahead 4M|default] — start or resume streaming ingestion from Kafka
  .stop <table_name>                           — stop streaming ingestion and flush; its settings are kept
  .flush <table_name>                          — force-flush mutable segments to Parquet
  .transform <table> set '<json>'               — change how a derived column is computed
  .transform <table> show                      — show current transforms
  .inverted <table> set <col1,col2,...>         — set inverted index columns
  .inverted <table> show                       — show inverted index config
  .inverted <table> clear                      — clear inverted index config
  .bloom <table> set <col1,col2,...>            — enable Parquet bloom filters on columns
  .bloom <table> show                          — show bloom filter config
  .bloom <table> clear                         — clear bloom filter config
  .status                                      — show active ingestion tasks
  .quit (or .exit)                             — exit
  <SQL>                                        — run a SQL query
"#;
