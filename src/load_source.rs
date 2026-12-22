// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
//
// SPDX-License-Identifier: Apache-2.0

//! How a source file is read into an existing table's schema.
//!
//! A CSV file is read with the table's declared column types, matched to the
//! file's header by name. The batches are then aligned to the table: columns in
//! table order with the table's nullability, after checking the file's actual
//! values against every `NOT NULL` column.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, StringArray};
use datafusion::arrow::csv::reader::Format;
use datafusion::arrow::csv::{ReaderBuilder, WriterBuilder};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::prelude::{CsvReadOptions, DataFrame, SessionConfig, SessionContext};
use futures::StreamExt as _;

use crate::iceberg_schema::cast_batch_to_schema;

/// The column names of a CSV file's header row, in file order.
///
/// # Errors
/// The file cannot be read, or the header names a column twice.
fn csv_header(path: &Path) -> Result<Vec<String>> {
    let file = std::fs::File::open(path)
        .with_context(|| format!("failed to read CSV file: {}", path.display()))?;
    let (schema, _) = Format::default()
        .with_header(true)
        .infer_schema(file, Some(0))
        .with_context(|| format!("failed to read the header of {}", path.display()))?;
    let names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    let mut seen = HashSet::new();
    if let Some(repeated) = names.iter().find(|name| !seen.insert(name.as_str())) {
        bail!(
            "the header of {} names column '{repeated}' more than once",
            path.display()
        );
    }
    Ok(names)
}

/// The types the CSV reader can parse a value into.
fn csv_can_hold(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(_, value) => value.as_ref() == &DataType::Utf8,
        DataType::Time32(unit) => matches!(unit, TimeUnit::Second | TimeUnit::Millisecond),
        DataType::Time64(unit) => matches!(unit, TimeUnit::Microsecond | TimeUnit::Nanosecond),
        DataType::Boolean
        | DataType::Utf8
        | DataType::Utf8View
        | DataType::Date32
        | DataType::Date64
        | DataType::Timestamp(..)
        | DataType::Decimal32(..)
        | DataType::Decimal64(..)
        | DataType::Decimal128(..)
        | DataType::Decimal256(..) => true,
        other => other.is_integer() || other.is_floating(),
    }
}

/// Open a CSV file as a `DataFrame`. Without a `table` the column types are
/// inferred from the file. With one, each column the table also has is read as
/// the type the table declares; a column the table lacks is read as text, for the
/// schema check to report.
///
/// # Errors
/// The file cannot be read, its header repeats a name, or the table declares a
/// type a CSV file cannot hold.
pub async fn open_csv(
    ctx: &SessionContext,
    path: &Path,
    table: Option<&Schema>,
) -> Result<DataFrame> {
    let names = csv_header(path)?;
    let url = path.to_str().context("source path is not valid UTF-8")?;
    let failed = || format!("failed to read CSV file: {}", path.display());
    let Some(table) = table else {
        return ctx
            .read_csv(url, CsvReadOptions::new())
            .await
            .with_context(failed);
    };
    // DataFusion applies an explicit CSV schema by position, so it is built in
    // the file's header order. Every column is nullable here: `align_to_table`
    // counts the nulls and names the column that has them.
    let fields = names
        .into_iter()
        .map(|name| {
            let data_type = table
                .field_with_name(&name)
                .map_or(DataType::Utf8, |field| field.data_type().clone());
            anyhow::ensure!(
                csv_can_hold(&data_type),
                "column '{name}' is declared {data_type}, which a CSV file cannot hold; \
                 load a Parquet file"
            );
            Ok(Field::new(name, data_type, true))
        })
        .collect::<Result<Vec<_>>>()?;
    let schema = Schema::new(fields);
    ctx.read_csv(url, CsvReadOptions::new().schema(&schema))
        .await
        .with_context(failed)
}

/// Name the first column and value of `path` that cannot be read as the type the
/// table declares, after the typed read failed with `error`. The CSV reader
/// reports a column by position only, so the file is read once more as text.
///
/// Returns `error` unchanged when no single value can be singled out, which
/// includes a row the second read cannot parse either: `error` already says so.
pub async fn explain_csv_error(path: &Path, table: &Schema, error: anyhow::Error) -> anyhow::Error {
    match find_unreadable_value(path, table).await {
        Ok(Some(found)) => error.context(found),
        Ok(None) => error,
        Err(second) => {
            tracing::warn!("could not locate the bad value: {second:#}");
            error
        }
    }
}

async fn find_unreadable_value(path: &Path, table: &Schema) -> Result<Option<String>> {
    let text = Schema::new(
        csv_header(path)?
            .into_iter()
            .map(|name| Field::new(name, DataType::Utf8, true))
            .collect::<Vec<_>>(),
    );
    let url = path.to_str().context("source path is not valid UTF-8")?;
    // One partition, so rows arrive in file order and can be numbered.
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let mut stream = ctx
        .read_csv(url, CsvReadOptions::new().schema(&text))
        .await?
        .execute_stream()
        .await?;
    let mut rows_before = 0_usize;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        let schema = batch.schema();
        let mut first: Option<(usize, &Field, &ArrayRef)> = None;
        for (field, column) in schema.fields().iter().zip(batch.columns()) {
            let Ok(declared) = table.field_with_name(field.name()) else {
                continue;
            };
            let row = first_refused_row(column, declared.data_type())?;
            if let Some(row) = row
                && first.is_none_or(|(earliest, ..)| row < earliest)
            {
                first = Some((row, declared, column));
            }
        }
        if let Some((row, declared, column)) = first {
            let values = column
                .as_any()
                .downcast_ref::<StringArray>()
                .context("a text column is not a string array")?;
            return Ok(Some(format!(
                "{}: column '{}' is declared {}, but data row {} has '{}'",
                path.display(),
                declared.name(),
                declared.data_type(),
                rows_before + row + 1,
                values.value(row),
            )));
        }
        rows_before += batch.num_rows();
    }
    Ok(None)
}

/// The first of `values` the CSV reader refuses as `data_type`.
fn first_refused_row(values: &ArrayRef, data_type: &DataType) -> Result<Option<usize>> {
    if csv_reader_accepts(values, data_type)? {
        return Ok(None);
    }
    // Halve the range that holds the first refusal until one row is left.
    let (mut start, mut end) = (0, values.len());
    while end - start > 1 {
        let middle = start + (end - start) / 2;
        if csv_reader_accepts(&values.slice(start, middle - start), data_type)? {
            start = middle;
        } else {
            end = middle;
        }
    }
    Ok(Some(start))
}

/// Whether the CSV reader reads every one of the text `values` as `data_type`.
/// They are written back out as CSV so that the reader which failed the load is
/// the one that judges them.
fn csv_reader_accepts(values: &ArrayRef, data_type: &DataType) -> Result<bool> {
    let column =
        |data_type: DataType| Arc::new(Schema::new(vec![Field::new("value", data_type, true)]));
    let batch = RecordBatch::try_new(column(DataType::Utf8), vec![Arc::clone(values)])?;
    let mut bytes = Vec::new();
    WriterBuilder::new()
        .with_header(false)
        .build(&mut bytes)
        .write(&batch)?;
    let mut reader = ReaderBuilder::new(column(data_type.clone())).build(bytes.as_slice())?;
    Ok(reader.all(|read| read.is_ok()))
}

/// Reorder a file's batches to the table's columns and nullability.
///
/// A column the table also has takes the table's nullability unless the file has
/// a null in it. A `NOT NULL` column with a null is refused, naming every such
/// column. Parquet strings and binaries read as views are converted to the
/// table's plain type. A file whose column names differ from the table's keeps
/// its batches, for the schema check to report: the returned schema then differs
/// from the table's only where the file really does.
///
/// # Errors
/// A `NOT NULL` column has nulls, or a batch cannot be rebuilt.
pub fn align_to_table(
    table: &Schema,
    schema: &Schema,
    batches: Vec<RecordBatch>,
    path: &Path,
) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let nulls: Vec<usize> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, file)| match table.field_with_name(file.name()) {
            Ok(field) if !field.is_nullable() => batches
                .iter()
                .map(|batch| batch.column(index).logical_null_count())
                .sum(),
            _ => 0,
        })
        .collect();
    // Each file column as it compares with the table column of the same name.
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .zip(&nulls)
        .map(|(file, &nulls)| {
            let Ok(field) = table.field_with_name(file.name()) else {
                return file.as_ref().clone();
            };
            let data_type = match (file.data_type(), field.data_type()) {
                (DataType::Utf8View, plain @ (DataType::Utf8 | DataType::LargeUtf8))
                | (DataType::BinaryView, plain @ (DataType::Binary | DataType::LargeBinary)) => {
                    plain.clone()
                }
                (file, _) => file.clone(),
            };
            field
                .clone()
                .with_data_type(data_type)
                .with_nullable(field.is_nullable() || nulls > 0)
        })
        .collect();

    let order = table
        .fields()
        .iter()
        .map(|field| schema.index_of(field.name()))
        .collect::<Result<Vec<_>, _>>();
    let order = match order {
        Ok(order) if order.len() == fields.len() => order,
        _ => return Ok((Arc::new(Schema::new(fields)), batches)),
    };

    let refused: Vec<String> = order
        .iter()
        .filter(|&&index| nulls[index] > 0)
        .map(|&index| {
            format!(
                "column '{}' is declared NOT NULL but {} has {} empty or null value(s)",
                fields[index].name(),
                path.display(),
                nulls[index]
            )
        })
        .collect();
    anyhow::ensure!(refused.is_empty(), "{}", refused.join("\n"));

    let aligned = Arc::new(Schema::new(
        order
            .iter()
            .map(|&index| fields[index].clone())
            .collect::<Vec<_>>(),
    ));
    let batches = batches
        .into_iter()
        .map(|batch| cast_batch_to_schema(&batch.project(&order)?, &aligned))
        .collect::<Result<Vec<_>>>()
        .with_context(|| format!("failed to match {} to the table", path.display()))?;
    Ok((aligned, batches))
}
