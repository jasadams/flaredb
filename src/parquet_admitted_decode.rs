//! Storage scan admission around `DataFusion`'s existing physical morsel reader.

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::listing::PartitionedFile;
use datafusion_datasource::morsel::{Morsel, MorselPlan, MorselPlanner, Morselizer};
use futures::stream::BoxStream;
use futures::{StreamExt as _, TryStreamExt as _};
use object_store::ObjectStore;

use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerMemoryKind, WorkerMemoryReservation};
use crate::parquet_decode_memory::DecodeMemoryPlan;

// Pinned DataFusion 55.1 ParquetMorselPlanner consumes a single state chain and
// emits exactly one ParquetStreamMorsel per file. Ready/IO planners advance that
// chain; they do not decode overlapping row groups in parallel. Thus this grant
// funds one file decoder, while each escaping output batch receives its own lease.
// Revisit the ownership boundary when changing the upstream morsel implementation.
#[derive(Debug)]
struct DecodeOwner {
    pool: Arc<SharedCacheMemoryPool>,
    plan: DecodeMemoryPlan,
    _workspace: WorkerMemoryReservation,
    _headers: Arc<WorkerMemoryReservation>,
}

/// Keep the source's private dynamic encryption factory and physical scan options.
pub struct DecodeSource {
    pub source: Arc<dyn datafusion::datasource::physical_plan::FileSource>,
    pub config: datafusion::datasource::physical_plan::FileScanConfig,
    pub partition: usize,
    pub builtin_reader: bool,
    pub admitted_original_metadata: bool,
    pub preloaded_metadata: Option<Arc<parquet::file::metadata::ParquetMetaData>>,
}

pub struct AdmittedMorselizer {
    pub source: DecodeSource,
    pub store: Arc<dyn ObjectStore>,
    pub schema: SchemaRef,
    pub authority: String,
    pub metadata_cache: Option<Arc<crate::parquet_metadata_cache::ParquetMetadataCache>>,
    pub pool: Arc<SharedCacheMemoryPool>,
}

impl std::fmt::Debug for AdmittedMorselizer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdmittedMorselizer").finish_non_exhaustive()
    }
}

impl AdmittedMorselizer {
    fn configured_planner(&self, file: PartitionedFile) -> Result<AdmittedPlanner> {
        use datafusion::datasource::physical_plan::parquet::DefaultParquetFileReaderFactory;
        use datafusion::datasource::physical_plan::{FileSource as _, ParquetSource};
        let parquet = self
            .source
            .source
            .downcast_ref::<ParquetSource>()
            .ok_or_else(|| {
                DataFusionError::Internal(
                    "Parquet admission requires original ParquetSource".into(),
                )
            })?;
        let headers = configured_headers(&self.pool, self.authority.len())?;
        let owner = Arc::new(std::sync::OnceLock::new());
        let original = parquet
            .parquet_file_reader_factory()
            .cloned()
            .unwrap_or_else(|| {
                Arc::new(DefaultParquetFileReaderFactory::new(Arc::clone(
                    &self.store,
                )))
            });
        let factory = ConfiguredDecodeFactory {
            headers: Arc::clone(&headers),
            admitted_original_metadata: self.source.admitted_original_metadata,
            preloaded_metadata: self.source.preloaded_metadata.clone(),
            original,
            schema: Arc::clone(&self.schema),
            pool: Arc::clone(&self.pool),
            owner: Arc::clone(&owner),
            metadata_cache: self
                .source
                .builtin_reader
                .then(|| self.metadata_cache.clone())
                .flatten(),
            authority: self.authority.clone(),
        };
        let source = parquet
            .clone()
            .with_parquet_file_reader_factory(Arc::new(factory));
        let inner = source
            .create_morselizer(
                Arc::clone(&self.store),
                &self.source.config,
                self.source.partition,
            )?
            .plan_file(file)?;
        Ok(AdmittedPlanner {
            headers,
            inner,
            owner,
        })
    }

    pub async fn prepare_file(
        &self,
        file: PartitionedFile,
    ) -> Result<(Box<dyn MorselPlanner>, DecodeMemoryPlan)> {
        let mut planner = self.configured_planner(file)?;
        while planner.owner.get().is_none() {
            let mut plan = planner.inner.plan()?.ok_or_else(|| {
                DataFusionError::Execution(
                    "configured Parquet planner ended before metadata admission".into(),
                )
            })?;
            if !plan.take_morsels().is_empty() {
                return Err(DataFusionError::Execution(
                    "Parquet emitted an unadmitted morsel".into(),
                ));
            }
            planner.inner = if let Some(pending) = plan.take_pending_planner() {
                pending.await?
            } else {
                let mut ready = plan.take_ready_planners();
                if ready.len() != 1 {
                    return Err(DataFusionError::Execution(
                        "unexpected Parquet planning state".into(),
                    ));
                }
                ready.remove(0)
            };
        }
        let plan = planner
            .owner
            .get()
            .ok_or_else(|| DataFusionError::Execution("missing decode plan".into()))?
            .plan
            .clone();
        Ok((Box::new(planner), plan))
    }
}

impl Morselizer for AdmittedMorselizer {
    fn plan_file(&self, file: PartitionedFile) -> Result<Box<dyn MorselPlanner>> {
        Ok(Box::new(self.configured_planner(file)?))
    }
}

fn configured_headers(
    pool: &Arc<SharedCacheMemoryPool>,
    authority_bytes: usize,
) -> Result<Arc<WorkerMemoryReservation>> {
    let bytes = std::mem::size_of::<ConfiguredDecodeFactory>()
        .checked_add(std::mem::size_of::<ConfiguredDecodeReader>())
        .and_then(|bytes| bytes.checked_add(std::mem::size_of::<DecodeOwner>()))
        .and_then(|bytes| bytes.checked_add(std::mem::size_of::<AdmittedPlanner>()))
        .and_then(|bytes| {
            bytes.checked_add(std::mem::size_of::<std::sync::OnceLock<Arc<DecodeOwner>>>())
        })
        .and_then(|bytes| {
            bytes.checked_add(std::mem::size_of::<
                tokio::sync::Mutex<Box<dyn parquet::arrow::async_reader::AsyncFileReader>>,
            >())
        })
        .and_then(|bytes| bytes.checked_add(12 * std::mem::size_of::<usize>()))
        .and_then(|bytes| bytes.checked_add(authority_bytes.checked_mul(2)?))
        .ok_or_else(|| {
            DataFusionError::Execution("configured reader header extent overflow".into())
        })?;
    Ok(Arc::new(
        pool.try_reserve(WorkerMemoryKind::QueryScratch, bytes)?,
    ))
}

struct ConfiguredDecodeFactory {
    admitted_original_metadata: bool,
    preloaded_metadata: Option<Arc<parquet::file::metadata::ParquetMetaData>>,
    headers: Arc<WorkerMemoryReservation>,
    metadata_cache: Option<Arc<crate::parquet_metadata_cache::ParquetMetadataCache>>,
    authority: String,
    original: Arc<dyn datafusion::datasource::physical_plan::parquet::ParquetFileReaderFactory>,
    schema: SchemaRef,
    pool: Arc<SharedCacheMemoryPool>,
    owner: Arc<std::sync::OnceLock<Arc<DecodeOwner>>>,
}

impl std::fmt::Debug for ConfiguredDecodeFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConfiguredDecodeFactory")
            .finish_non_exhaustive()
    }
}

impl datafusion::datasource::physical_plan::parquet::ParquetFileReaderFactory
    for ConfiguredDecodeFactory
{
    fn create_reader(
        &self,
        partition: usize,
        file: PartitionedFile,
        hint: Option<usize>,
        metrics: &datafusion::physical_plan::metrics::ExecutionPlanMetricsSet,
    ) -> Result<Box<dyn parquet::arrow::async_reader::AsyncFileReader + Send>> {
        let original = self
            .original
            .create_reader(partition, file.clone(), hint, metrics)?;
        let mut reader = crate::parquet_admitted_reader::AdmittedParquetReader::new(
            original,
            Arc::clone(&self.pool),
            file.object_meta.size,
            parquet::file::metadata::PageIndexPolicy::Skip,
            parquet::file::metadata::PageIndexPolicy::Skip,
        )
        .map_err(|error| DataFusionError::External(error.into()))?;
        if self.admitted_original_metadata {
            reader = reader.with_admitted_original_metadata();
        }
        Ok(Box::new(ConfiguredDecodeReader {
            admitted_original_metadata: self.admitted_original_metadata,
            preloaded_metadata: self.preloaded_metadata.clone(),
            headers: Arc::clone(&self.headers),
            reader: crate::parquet_decode_memory::DecodeReaderOwner::new(reader, &self.pool)
                .map_err(|error| DataFusionError::External(error.into()))?,
            metadata_cache: self.metadata_cache.clone(),
            authority: self.authority.clone(),
            file: file.object_meta,
            schema: Arc::clone(&self.schema),
            pool: Arc::clone(&self.pool),
            owner: Arc::clone(&self.owner),
        }))
    }
}

struct ConfiguredDecodeReader {
    admitted_original_metadata: bool,
    preloaded_metadata: Option<Arc<parquet::file::metadata::ParquetMetaData>>,
    headers: Arc<WorkerMemoryReservation>,
    metadata_cache: Option<Arc<crate::parquet_metadata_cache::ParquetMetadataCache>>,
    authority: String,
    reader: crate::parquet_decode_memory::DecodeReadHandle,
    file: object_store::ObjectMeta,
    schema: SchemaRef,
    pool: Arc<SharedCacheMemoryPool>,
    owner: Arc<std::sync::OnceLock<Arc<DecodeOwner>>>,
}

struct DecodeOutputLayout {
    schema: SchemaRef,
    _allocation: WorkerMemoryReservation,
}

impl ConfiguredDecodeReader {
    fn output_layout(
        &self,
        options: &parquet::arrow::arrow_reader::ArrowReaderOptions,
    ) -> parquet::errors::Result<DecodeOutputLayout> {
        let count = self
            .schema
            .fields()
            .len()
            .checked_add(options.virtual_columns().len())
            .ok_or_else(|| {
                parquet::errors::ParquetError::General("decode schema extent overflow".into())
            })?;
        let bytes = count
            .checked_mul(2 * std::mem::size_of::<datafusion::arrow::datatypes::FieldRef>())
            .and_then(|bytes| {
                bytes.checked_add(
                    std::mem::size_of::<datafusion::arrow::datatypes::Schema>()
                        + 4 * std::mem::size_of::<usize>(),
                )
            })
            .ok_or_else(|| {
                parquet::errors::ParquetError::General("decode schema extent overflow".into())
            })?;
        let allocation = self
            .pool
            .try_reserve(WorkerMemoryKind::QueryScratch, bytes)
            .map_err(|error| parquet::errors::ParquetError::External(error.into()))?;
        let mut fields = Vec::with_capacity(count);
        for field in self.schema.fields() {
            let field = if let Some(supplied) = options.supplied_schema() {
                supplied
                    .fields()
                    .iter()
                    .find(|supplied| supplied.name() == field.name())
                    .ok_or_else(|| {
                        parquet::errors::ParquetError::General(
                            "supplied decode schema misses selected column".into(),
                        )
                    })?
            } else {
                field
            };
            fields.push(Arc::clone(field));
        }
        fields.extend(options.virtual_columns().iter().cloned());
        Ok(DecodeOutputLayout {
            schema: Arc::new(datafusion::arrow::datatypes::Schema::new(fields)),
            _allocation: allocation,
        })
    }
}

impl parquet::arrow::async_reader::AsyncFileReader for ConfiguredDecodeReader {
    fn get_bytes(
        &mut self,
        range: std::ops::Range<u64>,
    ) -> futures::future::BoxFuture<'_, parquet::errors::Result<bytes::Bytes>> {
        Box::pin(async move { self.reader.reader.lock().await.get_bytes(range).await })
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<std::ops::Range<u64>>,
    ) -> futures::future::BoxFuture<'_, parquet::errors::Result<Vec<bytes::Bytes>>> {
        Box::pin(async move {
            self.reader
                .reader
                .lock()
                .await
                .get_byte_ranges(ranges)
                .await
        })
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a parquet::arrow::arrow_reader::ArrowReaderOptions>,
    ) -> futures::future::BoxFuture<
        'a,
        parquet::errors::Result<Arc<parquet::file::metadata::ParquetMetaData>>,
    > {
        Box::pin(async move {
            let default_options = parquet::arrow::arrow_reader::ArrowReaderOptions::default();
            let options = options.unwrap_or(&default_options);
            // Preserve configured byte access; admit before opaque metadata decoding.
            let load = || async {
                crate::parquet_memory::load_admitted_metadata(
                    &mut *self.reader.reader.lock().await,
                    self.file.size,
                    Arc::clone(&self.pool),
                    options,
                )
                .await
                .map_err(|error| parquet::errors::ParquetError::External(error.into()))
            };
            let metadata = if let Some(preloaded) = &self.preloaded_metadata {
                // Matches the existing preloaded factory's exact resolved metadata
                // contract; its storage owner already holds the allocation lease.
                Arc::clone(preloaded)
            } else if self.admitted_original_metadata {
                self.reader
                    .reader
                    .lock()
                    .await
                    .get_metadata(Some(options))
                    .await?
            } else if let Some(cache) = self
                .metadata_cache
                .as_ref()
                .filter(|_| options.file_decryption_properties().is_none())
            {
                use sha2::Digest as _;
                let mut hash = sha2::Sha256::new();
                for value in [
                    &self.authority as &dyn std::fmt::Debug,
                    &self.file,
                    &self.schema,
                    options,
                ] {
                    crate::parquet_memory::hash_debug(&mut hash, &value).map_err(|error| {
                        parquet::errors::ParquetError::General(error.to_string())
                    })?;
                }
                let _key = self
                    .pool
                    .try_reserve(
                        WorkerMemoryKind::QueryScratch,
                        "configured-decode:".len() + 64,
                    )
                    .map_err(|error| parquet::errors::ParquetError::External(error.into()))?;
                let key = format!("configured-decode:{:x}", hash.finalize());
                cache.get_or_load_reader(&key, load).await?
            } else {
                load().await?
            };
            if self.owner.get().is_none() {
                let output_layout = self.output_layout(options)?;
                let plan = crate::parquet_decode_memory::inspect_metadata_with_reader(
                    &self.file,
                    &self.schema,
                    &output_layout.schema,
                    &metadata,
                    &self.reader,
                    &self.pool,
                )
                .await
                .map_err(|error| parquet::errors::ParquetError::External(error.into()))?;
                let workspace = self
                    .pool
                    .try_reserve(WorkerMemoryKind::QueryScratch, plan.workspace)
                    .map_err(|error| parquet::errors::ParquetError::External(error.into()))?;
                let owner = Arc::new(DecodeOwner {
                    pool: Arc::clone(&self.pool),
                    plan,
                    _workspace: workspace,
                    _headers: Arc::clone(&self.headers),
                });
                let _ = self.owner.set(owner);
            }
            Ok(metadata)
        })
    }
}

#[derive(Debug)]
struct AdmittedPlanner {
    headers: Arc<WorkerMemoryReservation>,
    inner: Box<dyn MorselPlanner>,
    owner: Arc<std::sync::OnceLock<Arc<DecodeOwner>>>,
}

impl MorselPlanner for AdmittedPlanner {
    fn plan(self: Box<Self>) -> Result<Option<MorselPlan>> {
        let Some(mut plan) = self.inner.plan()? else {
            return Ok(None);
        };
        let mut admitted = MorselPlan::new()
            .with_morsels(
                plan.take_morsels()
                    .into_iter()
                    .map(|inner| {
                        Ok(Box::new(AdmittedMorsel {
                            inner,
                            owner: self.owner.get().cloned().ok_or_else(|| {
                                DataFusionError::Execution(
                                    "configured decoder emitted a morsel before memory admission"
                                        .into(),
                                )
                            })?,
                        }) as Box<dyn Morsel>)
                    })
                    .collect::<Result<Vec<_>>>()?,
            )
            .with_planners(
                plan.take_ready_planners()
                    .into_iter()
                    .map(|inner| {
                        Box::new(Self {
                            headers: Arc::clone(&self.headers),
                            inner,
                            owner: Arc::clone(&self.owner),
                        }) as Box<dyn MorselPlanner>
                    })
                    .collect(),
            );
        if let Some(pending) = plan.take_pending_planner() {
            let owner = Arc::clone(&self.owner);
            let headers = Arc::clone(&self.headers);
            admitted = admitted.with_pending_planner(async move {
                Ok(Box::new(Self {
                    headers,
                    inner: pending.await?,
                    owner,
                }) as Box<dyn MorselPlanner>)
            });
        }
        Ok(Some(admitted))
    }
}

#[derive(Debug)]
struct AdmittedMorsel {
    inner: Box<dyn Morsel>,
    owner: Arc<DecodeOwner>,
}

impl Morsel for AdmittedMorsel {
    fn into_stream(self: Box<Self>) -> BoxStream<'static, Result<RecordBatch>> {
        futures::stream::try_unfold(
            (self.inner.into_stream(), self.owner),
            |(mut stream, owner)| async move {
                let mut output = owner
                    .pool
                    .try_reserve(WorkerMemoryKind::DecodedBuffers, owner.plan.batch_output)?;
                let mut registry = owner
                    .pool
                    .reserve_future_buffer_slots(owner.plan.batch_buffer_slots)?;
                registry.reserve_headers(owner.plan.batch_header_bytes)?;
                let Some(batch) = stream.try_next().await? else {
                    return Ok(None);
                };
                let batch = owner.pool.claim_batch_with_reservation_and_plan(
                    batch,
                    &mut output,
                    &mut registry,
                )?;
                Ok(Some((batch, (stream, owner))))
            },
        )
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::physical_plan::parquet::ParquetFileReaderFactory;
    use object_store::ObjectStoreExt as _;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::ArrowReaderOptions;
    use parquet::arrow::async_reader::{AsyncFileReader, ParquetRecordBatchStreamBuilder};
    use parquet::encryption::{
        decrypt::FileDecryptionProperties, encrypt::FileEncryptionProperties,
    };
    use parquet::file::properties::WriterProperties;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct OriginalFactory {
        store: Arc<dyn ObjectStore>,
        reads: Arc<AtomicUsize>,
    }

    impl ParquetFileReaderFactory for OriginalFactory {
        fn create_reader(
            &self,
            _partition: usize,
            file: PartitionedFile,
            _hint: Option<usize>,
            _metrics: &datafusion::physical_plan::metrics::ExecutionPlanMetricsSet,
        ) -> Result<Box<dyn AsyncFileReader + Send>> {
            Ok(Box::new(OriginalReader {
                inner: crate::parquet_object_reader::ObjectStoreParquetReader::new(
                    Arc::clone(&self.store),
                    file.object_meta.location,
                )
                .with_file_size(file.object_meta.size),
                reads: Arc::clone(&self.reads),
            }))
        }
    }

    struct OriginalReader {
        inner: crate::parquet_object_reader::ObjectStoreParquetReader,
        reads: Arc<AtomicUsize>,
    }

    impl AsyncFileReader for OriginalReader {
        fn get_bytes(
            &mut self,
            range: std::ops::Range<u64>,
        ) -> futures::future::BoxFuture<'_, parquet::errors::Result<bytes::Bytes>> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.inner.get_bytes(range)
        }
        fn get_metadata<'a>(
            &'a mut self,
            _options: Option<&'a ArrowReaderOptions>,
        ) -> futures::future::BoxFuture<
            'a,
            parquet::errors::Result<Arc<parquet::file::metadata::ParquetMetaData>>,
        > {
            Box::pin(async {
                Err(parquet::errors::ParquetError::General(
                    "opaque metadata decoder must not be called before admission".into(),
                ))
            })
        }
    }

    async fn fixture(
        encrypted: bool,
        plaintext_footer: bool,
    ) -> (
        Arc<dyn ObjectStore>,
        PartitionedFile,
        SchemaRef,
        ArrowReaderOptions,
    ) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("text", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
                Arc::new(StringArray::from(vec!["same", "same", "longer", "same"])),
            ],
        )
        .unwrap();
        let mut properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .set_write_batch_size(1)
            .set_data_page_row_count_limit(1);
        let options = if encrypted {
            let encryption = FileEncryptionProperties::builder(b"1234567890123450".to_vec())
                .with_plaintext_footer(plaintext_footer)
                .with_column_key("text", b"1234567890123451".to_vec())
                .build()
                .unwrap();
            properties = properties.with_file_encryption_properties(encryption);
            ArrowReaderOptions::new().with_file_decryption_properties(
                FileDecryptionProperties::builder(b"1234567890123450".to_vec())
                    .with_column_key("text", b"1234567890123451".to_vec())
                    .build()
                    .unwrap(),
            )
        } else {
            ArrowReaderOptions::new()
        };
        let mut writer =
            ArrowWriter::try_new(Vec::new(), Arc::clone(&schema), Some(properties.build()))
                .unwrap();
        writer.write(&batch).unwrap();
        let bytes = writer.into_inner().unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let path = object_store::path::Path::from("configured.parquet");
        store
            .put(&path, bytes::Bytes::from(bytes).into())
            .await
            .unwrap();
        let mut file = PartitionedFile::new(path.to_string(), 0);
        file.object_meta = store.head(&path).await.unwrap();
        (store, file, schema, options)
    }

    #[tokio::test]
    async fn original_factory_options_and_encrypted_pages_preserved() {
        // DataFusion's optional parquet_encryption feature is not enabled. This
        // exercises the existing Parquet/custom-reader explicit options contract.
        for (encrypted, plaintext_footer) in [(false, false), (true, false), (true, true)] {
            let (store, file, schema, options) = fixture(encrypted, plaintext_footer).await;
            let pool = Arc::new(SharedCacheMemoryPool::new(16 << 20));
            let reads = Arc::new(AtomicUsize::new(0));
            let owner = Arc::new(std::sync::OnceLock::new());
            let factory = ConfiguredDecodeFactory {
                headers: configured_headers(&pool, "configured-test".len()).unwrap(),
                admitted_original_metadata: false,
                preloaded_metadata: None,
                original: Arc::new(OriginalFactory {
                    store,
                    reads: Arc::clone(&reads),
                }),
                schema,
                pool: Arc::clone(&pool),
                owner: Arc::clone(&owner),
                metadata_cache: None,
                authority: "configured-test".into(),
            };
            let reader = factory
                .create_reader(
                    0,
                    file,
                    None,
                    &datafusion::physical_plan::metrics::ExecutionPlanMetricsSet::new(),
                )
                .unwrap();
            let reader: Box<dyn AsyncFileReader> = reader;
            let stream = ParquetRecordBatchStreamBuilder::new_with_options(reader, options)
                .await
                .unwrap()
                .with_batch_size(2)
                .build()
                .unwrap();
            let batches = stream.try_collect::<Vec<_>>().await.unwrap();
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
            assert!(
                reads.load(Ordering::Relaxed) > 4,
                "preflight and data reads use original reader"
            );
            assert!(
                owner.get().is_some(),
                "workspace is admitted before decoder output"
            );
            drop(batches);
            drop(factory);
            drop(owner);
            crate::parquet_memory::reap_expired_metadata();
            assert_eq!(pool.snapshot().total_bytes, 0);
        }
    }

    #[tokio::test]
    async fn actual_datafusion_morsel_factory_keeps_original_reader() {
        use datafusion::datasource::physical_plan::{FileScanConfigBuilder, ParquetSource};
        use datafusion::execution::object_store::ObjectStoreUrl;
        let (store, file, schema, _) = fixture(false, false).await;
        let reads = Arc::new(AtomicUsize::new(0));
        let source: Arc<dyn datafusion::datasource::physical_plan::FileSource> = Arc::new(
            ParquetSource::new(Arc::clone(&schema)).with_parquet_file_reader_factory(Arc::new(
                OriginalFactory {
                    store: Arc::clone(&store),
                    reads: Arc::clone(&reads),
                },
            )),
        );
        let source = source.with_batch_size(crate::parquet_decode_memory::DECODE_BATCH_ROWS);
        let config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::clone(&source))
                .with_file(file.clone())
                .build();
        let pool = Arc::new(SharedCacheMemoryPool::new(16 << 20));
        let admitted = AdmittedMorselizer {
            source: DecodeSource {
                source,
                config,
                partition: 0,
                builtin_reader: false,
                admitted_original_metadata: false,
                preloaded_metadata: None,
            },
            store,
            schema,
            authority: "original-factory-test".into(),
            metadata_cache: None,
            pool: Arc::clone(&pool),
        };
        let (planner, _) = admitted.prepare_file(file).await.unwrap();
        let mut work = vec![planner];
        let mut batches = Vec::new();
        while let Some(planner) = work.pop() {
            let Some(mut plan) = planner.plan().unwrap() else {
                continue;
            };
            for morsel in plan.take_morsels() {
                batches.extend(morsel.into_stream().try_collect::<Vec<_>>().await.unwrap());
            }
            work.extend(plan.take_ready_planners());
            if let Some(pending) = plan.take_pending_planner() {
                work.push(pending.await.unwrap());
            }
        }
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
        assert!(reads.load(Ordering::Relaxed) > 4);
        assert!(
            pool.snapshot().cache_bytes > 0,
            "escaping Arrow buffers own their grants"
        );
        drop(batches);
        drop(admitted);
        crate::parquet_memory::reap_expired_metadata();
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[tokio::test]
    async fn supplied_dictionary_schema_funds_actual_child_layout() {
        let (store, file, schema, _) = fixture(false, false).await;
        let pool = Arc::new(SharedCacheMemoryPool::new(16 << 20));
        let owner = Arc::new(std::sync::OnceLock::new());
        let factory = ConfiguredDecodeFactory {
            headers: configured_headers(&pool, 0).unwrap(),
            admitted_original_metadata: false,
            preloaded_metadata: None,
            original: Arc::new(OriginalFactory {
                store,
                reads: Arc::new(AtomicUsize::new(0)),
            }),
            schema,
            pool: Arc::clone(&pool),
            owner: Arc::clone(&owner),
            metadata_cache: None,
            authority: String::new(),
        };
        let supplied = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "text",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                false,
            ),
        ]));
        let reader: Box<dyn AsyncFileReader> = factory
            .create_reader(
                0,
                file,
                None,
                &datafusion::physical_plan::metrics::ExecutionPlanMetricsSet::new(),
            )
            .unwrap();
        let mut stream = ParquetRecordBatchStreamBuilder::new_with_options(
            reader,
            ArrowReaderOptions::new().with_schema(supplied),
        )
        .await
        .unwrap()
        .with_batch_size(2)
        .build()
        .unwrap();
        let mut registry = pool
            .reserve_future_buffer_slots(owner.get().unwrap().plan.batch_buffer_slots)
            .unwrap();
        registry
            .reserve_headers(owner.get().unwrap().plan.batch_header_bytes)
            .unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = stream.try_next().await.unwrap() {
            assert!(matches!(
                batch.column(1).data_type(),
                DataType::Dictionary(_, _)
            ));
            let mut output = pool
                .try_reserve(
                    WorkerMemoryKind::DecodedBuffers,
                    owner.get().unwrap().plan.batch_output,
                )
                .unwrap();
            // Each escaped batch has its own plan, as in the live morsel stream.
            let mut batch_plan = pool
                .reserve_future_buffer_slots(owner.get().unwrap().plan.batch_buffer_slots)
                .unwrap();
            batch_plan
                .reserve_headers(owner.get().unwrap().plan.batch_header_bytes)
                .unwrap();
            batches.push(
                pool.claim_batch_with_reservation_and_plan(batch, &mut output, &mut batch_plan)
                    .unwrap(),
            );
        }
        drop(stream);
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
        drop((registry, batches, factory, owner));
        crate::parquet_memory::reap_expired_metadata();
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[tokio::test]
    async fn preloaded_decrypted_metadata_preserves_existing_reader_contract() {
        let (store, file, schema, options) = fixture(true, false).await;
        let pool = Arc::new(SharedCacheMemoryPool::new(16 << 20));
        let original: Arc<dyn ParquetFileReaderFactory> = Arc::new(OriginalFactory {
            store,
            reads: Arc::new(AtomicUsize::new(0)),
        });
        let first = ConfiguredDecodeFactory {
            headers: configured_headers(&pool, 0).unwrap(),
            admitted_original_metadata: false,
            preloaded_metadata: None,
            original: Arc::clone(&original),
            schema: Arc::clone(&schema),
            pool: Arc::clone(&pool),
            owner: Arc::new(std::sync::OnceLock::new()),
            metadata_cache: None,
            authority: String::new(),
        };
        let mut reader = first
            .create_reader(
                0,
                file.clone(),
                None,
                &datafusion::physical_plan::metrics::ExecutionPlanMetricsSet::new(),
            )
            .unwrap();
        let metadata = reader.get_metadata(Some(&options)).await.unwrap();
        assert!(
            parquet::encryption::decrypt::PageDecryptContext::new(&metadata, 0, 1)
                .unwrap()
                .is_some()
        );
        drop((reader, first));
        let factory = ConfiguredDecodeFactory {
            headers: configured_headers(&pool, 0).unwrap(),
            admitted_original_metadata: false,
            preloaded_metadata: Some(Arc::clone(&metadata)),
            original,
            schema,
            pool: Arc::clone(&pool),
            owner: Arc::new(std::sync::OnceLock::new()),
            metadata_cache: None,
            authority: String::new(),
        };
        let mut reader = factory
            .create_reader(
                0,
                file,
                None,
                &datafusion::physical_plan::metrics::ExecutionPlanMetricsSet::new(),
            )
            .unwrap();
        assert!(Arc::ptr_eq(
            &reader.get_metadata(None).await.unwrap(),
            &metadata
        ));
        let reader: Box<dyn AsyncFileReader> = reader;
        let batches = ParquetRecordBatchStreamBuilder::new(reader)
            .await
            .unwrap()
            .build()
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
        drop((batches, factory, metadata));
        crate::parquet_memory::reap_expired_metadata();
        assert_eq!(pool.snapshot().total_bytes, 0);
    }

    #[tokio::test]
    async fn configured_metadata_denial_releases_and_retries() {
        let (store, file, schema, options) = fixture(true, false).await;
        let pool = Arc::new(SharedCacheMemoryPool::new(16 << 20));
        let factory = ConfiguredDecodeFactory {
            headers: configured_headers(&pool, "configured-test".len()).unwrap(),
            admitted_original_metadata: false,
            preloaded_metadata: None,
            original: Arc::new(OriginalFactory {
                store,
                reads: Arc::new(AtomicUsize::new(0)),
            }),
            schema,
            pool: Arc::clone(&pool),
            owner: Arc::new(std::sync::OnceLock::new()),
            metadata_cache: None,
            authority: "configured-test".into(),
        };
        let mut reader = factory
            .create_reader(
                0,
                file,
                None,
                &datafusion::physical_plan::metrics::ExecutionPlanMetricsSet::new(),
            )
            .unwrap();
        let baseline = pool.snapshot().total_bytes;
        let pressure = pool
            .try_reserve(
                WorkerMemoryKind::QueryScratch,
                pool.normal_limit_bytes() - baseline,
            )
            .unwrap();
        assert!(reader.get_metadata(Some(&options)).await.is_err());
        assert!(factory.owner.get().is_none());
        drop(pressure);
        assert_eq!(pool.snapshot().total_bytes, baseline);
        let metadata = reader.get_metadata(Some(&options)).await.unwrap();
        assert_eq!(metadata.file_metadata().num_rows(), 4);
        assert!(factory.owner.get().is_some());
        let wrong = ArrowReaderOptions::new().with_file_decryption_properties(
            FileDecryptionProperties::builder(b"0000000000000000".to_vec())
                .build()
                .unwrap(),
        );
        assert!(
            reader.get_metadata(Some(&wrong)).await.is_err(),
            "encrypted metadata never returns a wrong-key cache hit"
        );
        drop(metadata);
        drop(reader);
        drop(factory);
        crate::parquet_memory::reap_expired_metadata();
        assert_eq!(pool.snapshot().total_bytes, 0);
    }
}
