//! Regression tests over real pre-fix and corrected cube artifacts.
use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, RecordBatch};
use datafusion::arrow::datatypes::Schema;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::prelude::{ParquetReadOptions, SessionContext};

use crate::segment_query::{AggFunction, AggregateExpr, AggregationRequest};
use crate::star_tree::config::StarTreeConfig;

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/fla191")
        .join(name)
}

fn request(column: &str) -> AggregationRequest {
    AggregationRequest {
        group_by: vec![],
        aggregates: vec![AggregateExpr {
            column: column.to_owned(),
            function: AggFunction::Count,
        }],
        predicates: vec![],
        range_predicates: vec![],
        exclusion_predicates: vec![],
    }
}

fn write_cube(path: &Path, batch: &RecordBatch) {
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(path).unwrap(), batch.schema(), None).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
}

#[tokio::test]
async fn fla191_batched_cube_checks_each_original_schema_before_union() {
    let config: StarTreeConfig =
        serde_json::from_slice(&std::fs::read(fixture("config.json")).unwrap()).unwrap();
    let raw = ParquetRecordBatchReaderBuilder::try_new(
        std::fs::File::open(fixture("raw.parquet")).unwrap(),
    )
    .unwrap()
    .build()
    .unwrap()
    .next()
    .unwrap()
    .unwrap();
    let corrected = super::CubeIndexBuilder::build(&[raw], &config).unwrap();
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("corrected.parquet");
    write_cube(&path, &corrected);
    let ctx = SessionContext::new();
    ctx.register_parquet(
        "corrected",
        path.to_str().unwrap(),
        ParquetReadOptions::default().skip_metadata(false),
    )
    .await
    .unwrap();
    ctx.register_parquet(
        "legacy",
        fixture("legacy-cube.parquet").to_str().unwrap(),
        ParquetReadOptions::default().skip_metadata(false),
    )
    .await
    .unwrap();
    for tables in [
        vec!["corrected".to_owned(), "legacy".to_owned()],
        vec!["legacy".to_owned(), "corrected".to_owned()],
    ] {
        assert!(
            super::query::scan_cube_states(
                &ctx,
                &tables,
                &request("duration_ms"),
                &config.dimensions_split_order
            )
            .await
            .is_err(),
            "a certified first schema cannot bless the legacy sibling in {tables:?}"
        );
        let batches = super::query::scan_cube_states(
            &ctx,
            &tables,
            &request("*"),
            &config.dimensions_split_order,
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
        let total: i64 = batches
            .iter()
            .map(|batch| {
                let counts = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                (0..counts.len()).map(|row| counts.value(row)).sum::<i64>()
            })
            .sum();
        assert_eq!(
            total, 4,
            "unaffected COUNT(*) can union genuine legacy and corrected artifacts"
        );
    }
    ctx.register_parquet(
        "legacy_nonnull",
        fixture("legacy-nonnull-cube.parquet").to_str().unwrap(),
        ParquetReadOptions::default().skip_metadata(false),
    )
    .await
    .unwrap();
    let proofs = std::collections::HashMap::from([(
        "legacy_nonnull".to_owned(),
        std::collections::HashSet::from(["duration_ms".to_owned()]),
    )]);
    let proven = super::query::scan_cube_states_with_count_proofs(
        &ctx,
        &["legacy_nonnull".to_owned()],
        &request("duration_ms"),
        &config.dimensions_split_order,
        &proofs,
    )
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();
    assert_eq!(
        proven[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        2
    );
    for tables in [
        vec!["legacy_nonnull".to_owned(), "legacy".to_owned()],
        vec!["legacy".to_owned(), "legacy_nonnull".to_owned()],
    ] {
        assert!(
            super::query::scan_cube_states_with_count_proofs(
                &ctx,
                &tables,
                &request("duration_ms"),
                &config.dimensions_split_order,
                &proofs
            )
            .await
            .is_err(),
            "per-file nonnull evidence for one registered table cannot bless its NULL-containing sibling"
        );
    }
    let mut fields = corrected.schema().fields().to_vec();
    let column = corrected.schema().index_of("duration_ms_COUNT").unwrap();
    let mut metadata = fields[column].metadata().clone();
    metadata.insert(
        "flaredb.count_column_semantics".to_owned(),
        "unknown".to_owned(),
    );
    fields[column] = Arc::new(fields[column].as_ref().clone().with_metadata(metadata));
    let malformed =
        RecordBatch::try_new(Arc::new(Schema::new(fields)), corrected.columns().to_vec()).unwrap();
    let path = root.path().join("malformed.parquet");
    write_cube(&path, &malformed);
    ctx.register_parquet(
        "malformed",
        path.to_str().unwrap(),
        ParquetReadOptions::default().skip_metadata(false),
    )
    .await
    .unwrap();
    assert_eq!(
        ctx.table("corrected")
            .await
            .unwrap()
            .schema()
            .field_with_unqualified_name("duration_ms_COUNT")
            .unwrap()
            .metadata()
            .get("flaredb.count_column_semantics")
            .map(String::as_str),
        Some("non_null_v1"),
        "the original registered corrected field must retain artifact metadata"
    );
    assert_eq!(
        ctx.table("malformed")
            .await
            .unwrap()
            .schema()
            .field_with_unqualified_name("duration_ms_COUNT")
            .unwrap()
            .metadata()
            .get("flaredb.count_column_semantics")
            .map(String::as_str),
        Some("unknown"),
        "malformed marker must survive registration before guard validation"
    );
    let mut malformed_proofs = proofs;
    malformed_proofs.insert(
        "malformed".to_owned(),
        std::collections::HashSet::from(["duration_ms".to_owned()]),
    );
    assert!(
        super::query::scan_cube_states_with_count_proofs(
            &ctx,
            &["malformed".to_owned()],
            &request("duration_ms"),
            &config.dimensions_split_order,
            &malformed_proofs
        )
        .await
        .is_err(),
        "even explicit source proof must not override an unknown artifact semantics marker"
    );
    assert!(
        super::query::scan_cube_states(
            &ctx,
            &["corrected".to_owned(), "malformed".to_owned()],
            &request("duration_ms"),
            &config.dimensions_split_order
        )
        .await
        .is_err(),
        "unknown sibling marker must fail before projection/union erases provenance"
    );
}
