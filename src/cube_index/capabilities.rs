//! SQL column-count semantics certified by the original cube Arrow schema.

use std::collections::HashSet;
use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, ensure};
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::index_cache::IndexFileGeneration;
use crate::segment_query::{AggFunction, AggregationRequest};

const COUNT_KEY: &str = "flaredb.count_column_semantics";
const COUNT_VALUE: &str = "non_null_v1";

pub fn certify_count_field(field: Field) -> Field {
    let mut metadata = field.metadata().clone();
    metadata.insert(COUNT_KEY.into(), COUNT_VALUE.into());
    field.with_metadata(metadata)
}

pub fn supports_count_columns_with_proofs(
    schema: &Schema,
    request: &AggregationRequest,
    proofs: &HashSet<String>,
) -> Result<bool> {
    let mut supported = true;
    for aggregate in &request.aggregates {
        if aggregate.function != AggFunction::Count || aggregate.column == "*" {
            continue;
        }
        let name = format!("{}_COUNT", aggregate.column);
        let field = schema.field_with_name(&name)?;
        match field.metadata().get(COUNT_KEY) {
            None => supported &= proofs.contains(&aggregate.column),
            Some(value) => ensure!(
                value == COUNT_VALUE,
                "invalid cube COUNT(column) capability"
            ),
        }
    }
    Ok(supported)
}

#[derive(Debug)]
pub struct CubeCountSnapshot {
    generation: IndexFileGeneration,
    schema: SchemaRef,
    lease: Arc<crate::file_lifetime::FileLease>,
}

/// Refresh on the actual cube file identity, never the enclosing directory.
#[derive(Debug, Default)]
pub struct CubeCountCapabilities {
    captured: RwLock<Option<Arc<CubeCountSnapshot>>>,
}

impl CubeCountCapabilities {
    /// Called by storage preparation on a blocking worker before classification.
    pub(crate) fn prepare(
        &self,
        path: &Path,
        request: &AggregationRequest,
        proofs: &HashSet<String>,
    ) -> Result<Arc<CubeCountSnapshot>> {
        let generation = IndexFileGeneration::read(path)?;
        let mut captured = self
            .captured
            .write()
            .map_err(|error| anyhow::anyhow!("cube capability lock poisoned: {error}"))?;
        if captured
            .as_ref()
            .is_none_or(|entry| entry.generation != generation)
        {
            let (lease, (schema, generation)) =
                crate::file_lifetime::acquire_local_snapshot(path, |lease| {
                    let leased_path = lease.path().context("cube capability lease path missing")?;
                    let generation = IndexFileGeneration::read(leased_path)?;
                    let file =
                        std::fs::File::open(leased_path).context("open cube capability schema")?;
                    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?;
                    Ok((Arc::clone(reader.schema()), generation))
                })?;
            *captured = Some(Arc::new(CubeCountSnapshot {
                generation,
                schema,
                lease,
            }));
        }
        let snapshot = Arc::clone(captured.as_ref().context("cube schema was captured")?);
        drop(captured);
        snapshot.supports(request, proofs)?;
        Ok(snapshot)
    }
}

impl CubeCountSnapshot {
    pub(crate) fn supports(
        &self,
        request: &AggregationRequest,
        proofs: &HashSet<String>,
    ) -> Result<bool> {
        supports_count_columns_with_proofs(&self.schema, request, proofs)
    }
    pub(crate) const fn generation(&self) -> &IndexFileGeneration {
        &self.generation
    }
    pub(crate) fn lease(&self) -> Arc<crate::file_lifetime::FileLease> {
        Arc::clone(&self.lease)
    }
}
