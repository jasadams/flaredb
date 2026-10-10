// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.
// SPDX-License-Identifier: Apache-2.0

//! Immutable validity versions for the local catalog storage adapter.
//! Staging never changes active visibility; one segment descriptor publishes
//! data, changed validity references and resume offsets together.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::path::{Component, Path};
use std::sync::Arc;

use anyhow::{Context, Result};
use roaring::RoaringBitmap;
use sha2::{Digest, Sha256};

use crate::bitmap_journal::JournalBitmap;
use crate::bitmap_registry::{BitmapRegistry, ValiditySnapshot};
use crate::catalog::{CommittedValidityReference, SegmentMetadata, TableMetadata};

pub struct StagedLocalValidity {
    pub captured: Vec<ValiditySnapshot>,
    pub references: HashMap<String, CommittedValidityReference>,
    pub new_bitmap: Arc<JournalBitmap>,
}

pub fn data_identity(root: &Path, table: &str, segment: &SegmentMetadata) -> Result<String> {
    if let Some(location) = segment
        .parquet_location
        .as_ref()
        .filter(|location| location.contains("://"))
    {
        return Ok(format!("object:{location}"));
    }
    let path = segment.parquet_location.as_ref().map_or_else(
        || {
            root.join("tables")
                .join(table)
                .join(&segment.id)
                .join("data.parquet")
        },
        std::path::PathBuf::from,
    );
    Ok(format!(
        "local:{}",
        crate::file_lifetime::local_generation(&path)?
    ))
}

/// Stage old-owner captures and required new validity after data is closed, but
/// before its descriptor is active. Every referenced file is fsynced first.
pub fn stage_with_charge(
    registry: &BitmapRegistry,
    catalog: &crate::catalog::Catalog,
    root: &Path,
    table: &str,
    segment: &SegmentMetadata,
    partition: i32,
    new_charge: crate::bitmap_journal::Grant,
) -> Result<StagedLocalValidity> {
    let _writer_scratch = crate::bitmap_journal::reserve_seal_scratch(
        &crate::bitmap_registry::allocator(registry)?,
        8_192,
    )?;
    let metadata = catalog.get_table(table).context("validity table missing")?;
    let captured =
        crate::bitmap_registry::capture_validity(registry, table, None, Some(partition))?;
    let mut references = HashMap::with_capacity(captured.len() + 1);
    for snapshot in &captured {
        let source = metadata
            .segment(&snapshot.segment_id)
            .context("captured segment missing")?;
        references.insert(
            snapshot.segment_id.clone(),
            stage_bitmap(root, table, source, &snapshot.bitmap, snapshot.generation)?,
        );
    }
    for _ in &captured {
        crate::bitmap_registry::record_bitmap_write(registry);
    }
    if crate::bitmap_registry::get_bitmap(registry, table, &segment.id).is_some() {
        let current = metadata
            .segment(&segment.id)
            .context("registered seal target missing from catalog")?;
        let next_identity = data_identity(root, table, segment)?;
        anyhow::ensure!(
            data_identity(root, table, current)? == next_identity,
            "registered seal target data identity changed"
        );
        if let Some(reference) = metadata.committed_validity().get(&segment.id) {
            anyhow::ensure!(
                reference.data_identity == next_identity,
                "committed seal target data identity changed"
            );
        }
    }
    let new_bitmap =
        seal_target_bitmap(registry, table, &segment.id, segment.row_count, new_charge)?;
    references.insert(
        segment.id.clone(),
        stage_bitmap(root, table, segment, &new_bitmap, 0)?,
    );
    crate::bitmap_registry::record_bitmap_write(registry);
    Ok(StagedLocalValidity {
        captured,
        references,
        new_bitmap,
    })
}

/// Reuse a committed target through a separately admitted temporary clone;
/// only the first persistent target consumes the producer's prepaid quota.
pub fn seal_target_bitmap(
    registry: &BitmapRegistry,
    table: &str,
    segment: &str,
    rows: usize,
    charge: crate::bitmap_journal::Grant,
) -> Result<Arc<JournalBitmap>> {
    let allocator = crate::bitmap_registry::allocator(registry)?;
    if let Some(target) = crate::bitmap_registry::get_bitmap(registry, table, segment) {
        let bitmap = target
            .read()
            .map_err(|error| anyhow::anyhow!("seal target bitmap lock poisoned: {error}"))?;
        anyhow::ensure!(
            bitmap.max().is_none_or(|doc| u64::from(doc) < rows as u64),
            "registered target validity exceeds sealed row extent"
        );
        let captured = JournalBitmap::capture_seal_scratch(&bitmap, &allocator, std::iter::empty());
        drop(bitmap);
        return captured;
    }
    if charge.is_some() {
        JournalBitmap::all_valid_with_charge(rows, charge)
    } else {
        JournalBitmap::all_valid(rows, &allocator)
    }
}

/// Required shared blobs precede descriptor/offset authority. Compatibility
/// pointers are independent follow-up work, never proof of blob durability.
pub async fn stage_shared(
    staged: &mut StagedLocalValidity,
    registry: &BitmapRegistry,
    config: &crate::object_storage::ObjectStorageConfig,
    prefix: &str,
    table: &str,
    new_segment: &str,
) -> Result<()> {
    let policy = crate::bitmap_registry::allocator(registry)?;
    for snapshot in &staged.captured {
        let reference = staged
            .references
            .get_mut(&snapshot.segment_id)
            .context("staged old validity reference missing")?;
        reference.shared = Some(
            crate::shared_validity::stage_local_version(
                config,
                prefix,
                table,
                reference,
                &snapshot.bitmap,
                &policy,
            )
            .await?,
        );
    }
    let reference = staged
        .references
        .get_mut(new_segment)
        .context("staged new validity reference missing")?;
    reference.shared = Some(
        crate::shared_validity::stage_local_version(
            config,
            prefix,
            table,
            reference,
            &staged.new_bitmap,
            &policy,
        )
        .await?,
    );
    Ok(())
}

struct HashingWriter {
    file: std::fs::File,
    hash: Sha256,
}
impl Write for HashingWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let written = self.file.write(bytes)?;
        self.hash.update(&bytes[..written]);
        Ok(written)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

fn stage_bitmap(
    root: &Path,
    table: &str,
    segment: &SegmentMetadata,
    bitmap: &RoaringBitmap,
    generation: u64,
) -> Result<CommittedValidityReference> {
    let directory = root.join("tables").join(table).join(&segment.id);
    std::fs::create_dir_all(&directory)?;
    if segment.parquet_location.is_none() {
        std::fs::File::open(directory.join("data.parquet"))?.sync_all()?;
    }
    let temporary = directory.join("validity-staged.tmp");
    let mut writer = std::io::BufWriter::with_capacity(
        8_192,
        HashingWriter {
            file: std::fs::File::create(&temporary)?,
            hash: Sha256::new(),
        },
    );
    bitmap.serialize_into(&mut writer)?;
    writer.flush()?;
    let HashingWriter { file, hash } = writer
        .into_inner()
        .map_err(|error| anyhow::anyhow!("finish validity staging: {error}"))?;
    file.sync_all()?;
    drop(file);
    let name = format!("validity-{:x}.bitmap", hash.finalize());
    std::fs::rename(&temporary, directory.join(&name))?;
    std::fs::File::open(&directory)?.sync_all()?;
    std::fs::File::open(
        directory
            .parent()
            .context("validity directory parent missing")?,
    )?
    .sync_all()?;
    Ok(CommittedValidityReference {
        data_identity: data_identity(root, table, segment)?,
        bitmap_relative_path: format!("tables/{table}/{}/{name}", segment.id),
        generation,
        shared: None,
    })
}

/// Stage immutable validity in the rewrite directory before promotion. The
/// caller must verify the predicted data identity after promotion and bind this
/// reference to the same catalog checkpoint as the new physical data.
pub struct CompactionValiditySource<'a> {
    pub root: &'a Path,
    pub table: &'a str,
    pub segment: &'a SegmentMetadata,
    pub staging_directory: &'a Path,
    pub previous: &'a CommittedValidityReference,
}

pub async fn stage_compaction_reference(
    source: CompactionValiditySource<'_>,
    bitmap: &RoaringBitmap,
    shared_store: Option<&(Arc<crate::object_storage::ObjectStorageConfig>, Arc<str>)>,
    allocator: &crate::bitmap_journal::Allocator,
) -> Result<CommittedValidityReference> {
    let CompactionValiditySource {
        root,
        table,
        segment,
        staging_directory,
        previous,
    } = source;
    let generation = previous
        .generation
        .checked_add(1)
        .context("compaction validity generation overflow")?;
    let identity = if let Some(location) = &segment.parquet_location {
        anyhow::ensure!(
            location.contains("://"),
            "unsupported local-location compaction identity"
        );
        format!("object:{location}")
    } else {
        format!(
            "local:{}",
            crate::file_lifetime::staged_local_generation(
                &staging_directory.join("data.parquet"),
                &root
                    .join("tables")
                    .join(table)
                    .join(&segment.id)
                    .join("data.parquet"),
            )?
        )
    };
    let _scratch = crate::bitmap_journal::reserve_seal_scratch(allocator, 8_192)?;
    std::fs::File::open(staging_directory.join("data.parquet"))?.sync_all()?;
    let temporary = staging_directory.join("validity-staged.tmp");
    let mut writer = std::io::BufWriter::with_capacity(
        8_192,
        HashingWriter {
            file: std::fs::File::create(&temporary)?,
            hash: Sha256::new(),
        },
    );
    bitmap.serialize_into(&mut writer)?;
    writer.flush()?;
    let HashingWriter { file, hash } = writer
        .into_inner()
        .map_err(|error| anyhow::anyhow!("finish compaction validity staging: {error}"))?;
    file.sync_all()?;
    drop(file);
    let name = format!("validity-{:x}.bitmap", hash.finalize());
    std::fs::rename(temporary, staging_directory.join(&name))?;
    std::fs::File::open(staging_directory)?.sync_all()?;
    let mut next = CommittedValidityReference {
        data_identity: identity,
        bitmap_relative_path: format!("tables/{table}/{}/{name}", segment.id),
        generation,
        shared: None,
    };
    if let Some(shared) = &previous.shared {
        let (config, configured_prefix) =
            shared_store.context("compaction requires the committed shared validity store")?;
        anyhow::ensure!(
            crate::shared_validity::store_identity(config) == shared.store_identity,
            "compaction shared validity store differs from committed authority"
        );
        let suffix = format!("owned/validity/{table}/bitmaps/");
        let (prefix, digest) = shared
            .bitmap_key
            .rsplit_once(suffix.as_str())
            .context("unsupported committed shared validity namespace")?;
        anyhow::ensure!(
            digest.len() == 64 && digest.bytes().all(|byte| byte.is_ascii_hexdigit()),
            "invalid committed shared validity content identity"
        );
        anyhow::ensure!(
            prefix.trim_matches('/') == configured_prefix.trim_matches('/'),
            "compaction shared validity namespace differs from committed authority"
        );
        next.shared = Some(
            crate::shared_validity::stage_local_version(
                config,
                configured_prefix,
                table,
                &next,
                bitmap,
                allocator,
            )
            .await?,
        );
    }
    Ok(next)
}

/// A maintenance checkpoint retains versions for unchanged physical objects.
/// Compaction writes only live rows into a new object/doc-ID space; its new
/// all-valid baseline replaces the old reference in the checkpoint itself.
pub fn checkpoint_reference_matches(
    root: &Path,
    table: &str,
    metadata: &TableMetadata,
    id: &str,
    reference: &CommittedValidityReference,
) -> Result<bool> {
    if !metadata.local_validity_authority() {
        return Ok(false);
    }
    let Some(segment) = metadata.segment(id) else {
        return Ok(false);
    };
    Ok(data_identity(root, table, segment)? == reference.data_identity)
}

fn open_committed(
    root: &Path,
    table: &str,
    id: &str,
    reference: &CommittedValidityReference,
) -> Result<std::fs::File> {
    let relative = Path::new(&reference.bitmap_relative_path);
    anyhow::ensure!(
        relative
            .components()
            .all(|part| matches!(part, Component::Normal(_))),
        "unsafe committed validity path"
    );
    let directory = root.join("tables").join(table).join(id);
    let path = root.join(relative);
    anyhow::ensure!(
        path.parent() == Some(directory.as_path()),
        "committed validity segment path mismatch"
    );
    let mut file =
        std::fs::File::open(&path).context("required committed validity blob missing")?;
    let mut hash = Sha256::new();
    let mut buffer = [0u8; 8_192];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
    }
    let expected = format!("validity-{:x}.bitmap", hash.finalize());
    anyhow::ensure!(
        path.file_name().and_then(|name| name.to_str()) == Some(expected.as_str()),
        "committed validity hash mismatch"
    );
    Ok(std::fs::File::open(&path)?)
}

pub fn restore_reference(
    root: &Path,
    table: &str,
    metadata: &TableMetadata,
    id: &str,
    reference: &CommittedValidityReference,
) -> Result<()> {
    use std::io::Seek;
    let segment = metadata
        .segment(id)
        .context("committed validity segment missing")?;
    anyhow::ensure!(
        data_identity(root, table, segment)? == reference.data_identity,
        "committed validity data identity changed for {table}/{id}"
    );
    let mut source = open_committed(root, table, id, reference)?;
    validate_bitmap_header(&mut source, segment.row_count)?;
    source.rewind()?;
    let directory = root.join("tables").join(table).join(id);
    let temporary = directory.join("valid_docs.bitmap.restore.tmp");
    let mut destination = std::fs::File::create(&temporary)?;
    let mut buffer = [0; 8_192];
    loop {
        let count = source.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        destination.write_all(&buffer[..count])?;
    }
    destination.sync_all()?;
    drop(destination);
    std::fs::rename(temporary, directory.join("valid_docs.bitmap"))?;
    match std::fs::remove_file(directory.join("validity-pending")) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    std::fs::File::open(directory)?.sync_all()?;
    Ok(())
}

/// Recover exactly the checkpoint/descriptor generation before providers or PK
/// hydration can read compatibility sidecars. A required blob failure is fatal.
pub fn restore_committed(root: &Path, tables: &HashMap<String, TableMetadata>) -> Result<()> {
    for (table, metadata) in tables {
        if !metadata.local_validity_authority() {
            continue;
        }
        if let Some(protocol) = metadata.native_validity_migration() {
            anyhow::ensure!(
                protocol.protocol == 1,
                "unsupported native validity migration protocol"
            );
            anyhow::ensure!(
                metadata
                    .segments()
                    .iter()
                    .all(|segment| metadata.committed_validity().contains_key(&segment.id)),
                "committed native validity generation is incomplete; cannot downgrade to legacy sidecars"
            );
        }
        for (id, reference) in metadata.committed_validity() {
            restore_reference(root, table, metadata, id, reference)?;
        }
    }
    Ok(())
}

pub fn activate_compatibility(
    root: &Path,
    table: &str,
    snapshots: &[ValiditySnapshot],
) -> Result<()> {
    for snapshot in snapshots {
        let directory = root.join("tables").join(table).join(&snapshot.segment_id);
        write_compatibility(&directory, &snapshot.bitmap)?;
        std::fs::File::open(directory.join("valid_docs.bitmap"))?.sync_all()?;
        std::fs::File::open(directory)?.sync_all()?;
    }
    Ok(())
}

pub fn write_compatibility(directory: &Path, bitmap: &RoaringBitmap) -> Result<()> {
    let temporary = directory.join("valid_docs.bitmap.restore.tmp");
    let mut writer = std::io::BufWriter::new(std::fs::File::create(&temporary)?);
    bitmap.serialize_into(&mut writer)?;
    writer.flush()?;
    writer.get_ref().sync_all()?;
    drop(writer);
    std::fs::rename(temporary, directory.join("valid_docs.bitmap"))?;
    std::fs::File::open(directory)?.sync_all()?;
    Ok(())
}

/// Only physical identity and row extent are needed while startup IO runs.
#[derive(Debug)]
pub struct RecoverySegment {
    selected: SegmentMetadata,
    _grant: crate::bitmap_journal::Grant,
}
impl std::ops::Deref for RecoverySegment {
    type Target = SegmentMetadata;
    fn deref(&self) -> &SegmentMetadata {
        &self.selected
    }
}
impl RecoverySegment {
    pub fn snapshot(
        source: &SegmentMetadata,
        allocator: &crate::bitmap_journal::Allocator,
    ) -> Result<Self> {
        let bytes = source
            .id
            .len()
            .checked_add(source.parquet_location.as_ref().map_or(0, String::len))
            .and_then(|n| n.checked_add(std::mem::size_of::<Self>()))
            .context("recovery selected identity allocation overflow")?;
        let grant = crate::bitmap_journal::reserve(allocator, bytes)?;
        Ok(Self {
            selected: SegmentMetadata {
                id: source.id.clone(),
                row_count: source.row_count,
                size_bytes: source.size_bytes,
                created_at: source.created_at,
                parquet_location: source.parquet_location.clone(),
                index_config_hash: None,
                index_size_bytes: None,
                indexed_at: None,
                invalid_row_count: None,
                inverted_index_hash: None,
                bloom_filter_hash: None,
                range_index_hash: None,
            },
            _grant: grant,
        })
    }
}

/// Fallible snapshot of one exact ref; no historical map clone is necessary.
#[derive(Debug)]
pub struct RecoveryReference {
    reference: CommittedValidityReference,
    _grant: crate::bitmap_journal::Grant,
}
impl std::ops::Deref for RecoveryReference {
    type Target = CommittedValidityReference;
    fn deref(&self) -> &CommittedValidityReference {
        &self.reference
    }
}
impl RecoveryReference {
    pub fn snapshot(
        source: &CommittedValidityReference,
        allocator: &crate::bitmap_journal::Allocator,
    ) -> Result<Self> {
        let shared = source.shared.as_ref().map_or(Ok(0), |shared| {
            migration_string_bytes(&[
                shared.store_identity.len(),
                shared.bitmap_key.len(),
                shared.data_identity.len(),
            ])
        })?;
        let bytes = migration_string_bytes(&[
            source.data_identity.len(),
            source.bitmap_relative_path.len(),
            shared,
            std::mem::size_of::<Self>(),
        ])?;
        let grant = crate::bitmap_journal::reserve(allocator, bytes)?;
        Ok(Self {
            reference: source.clone(),
            _grant: grant,
        })
    }
}

/// A pre-admitted recovery bitmap. Its grant moves into the live registry owner.
#[derive(Debug)]
pub struct RecoveryBitmap {
    bitmap: RoaringBitmap,
    grant: crate::bitmap_journal::Grant,
}
impl std::ops::Deref for RecoveryBitmap {
    type Target = RoaringBitmap;
    fn deref(&self) -> &RoaringBitmap {
        &self.bitmap
    }
}
impl RecoveryBitmap {
    pub fn build(
        rows: usize,
        allocator: &crate::bitmap_journal::Allocator,
        build: impl FnOnce() -> Result<RoaringBitmap>,
    ) -> Result<Self> {
        let grant = crate::bitmap_journal::reserve(allocator, recovery_bitmap_bytes(rows)?)?;
        let bitmap = build()?;
        anyhow::ensure!(
            bitmap.max().is_none_or(|doc| u64::from(doc) < rows as u64),
            "recovered validity exceeds selected physical row extent"
        );
        Ok(Self { bitmap, grant })
    }
    pub fn install(self, registry: &BitmapRegistry, table: &str, segment: &str) -> Result<()> {
        match self.grant {
            Some(grant) => crate::bitmap_registry::register_bitmap_with_charge(
                registry,
                table,
                segment,
                self.bitmap,
                grant,
                false,
            ),
            None => crate::bitmap_registry::register_durable_bitmap(
                registry,
                table,
                segment,
                self.bitmap,
            ),
        }
    }
}

fn recovery_bitmap_bytes(rows: usize) -> Result<usize> {
    u32::try_from(rows).context("recovery row extent exceeds u32")?;
    rows.checked_add(65_535)
        .map(|n| n / 65_536)
        .and_then(|containers| {
            containers.checked_mul(
                262_144 + 2 * std::mem::size_of::<Vec<u16>>() + 4 * std::mem::size_of::<usize>(),
            )
        })
        .and_then(|bytes| bytes.checked_add(8_192))
        .context("recovery bitmap allocation overflow")
}

fn bitmap_u16(file: &mut std::fs::File) -> Result<u16> {
    let mut bytes = [0; 2];
    file.read_exact(&mut bytes)?;
    Ok(u16::from_le_bytes(bytes))
}
fn bitmap_shape(file: &mut std::fs::File, rows: usize) -> Result<(usize, bool, usize, usize)> {
    use std::io::Seek;
    u32::try_from(rows).context("validity physical rows exceed u32")?;
    file.rewind()?;
    let mut bytes = [0; 4];
    file.read_exact(&mut bytes)?;
    let cookie = u32::from_le_bytes(bytes);
    let (containers, runs) = if cookie == 12_346 {
        file.read_exact(&mut bytes)?;
        (usize::try_from(u32::from_le_bytes(bytes))?, false)
    } else if cookie & 0xffff == 12_347 {
        (usize::try_from((cookie >> 16) + 1)?, true)
    } else {
        anyhow::bail!("unsupported committed roaring cookie");
    };
    anyhow::ensure!(
        containers <= rows.div_ceil(65_536),
        "committed validity header exceeds selected physical extent"
    );
    let descriptions = if runs { 4 + containers.div_ceil(8) } else { 8 };
    let payload = descriptions
        + containers * 4
        + if !runs || containers >= 4 {
            containers * 4
        } else {
            0
        };
    anyhow::ensure!(
        u64::try_from(payload)? <= file.metadata()?.len(),
        "truncated validity headers"
    );
    Ok((containers, runs, descriptions, payload))
}
fn scan_array(file: &mut std::fs::File, cardinality: usize, available: usize) -> Result<usize> {
    let mut previous = None;
    for _ in 0..cardinality {
        let value = bitmap_u16(file)?;
        anyhow::ensure!(
            usize::from(value) < available && previous.is_none_or(|old| old < value),
            "invalid validity array extent/order"
        );
        previous = Some(value);
    }
    Ok(cardinality)
}
fn scan_runs(file: &mut std::fs::File, available: usize) -> Result<usize> {
    let count = bitmap_u16(file)?;
    anyhow::ensure!(count != 0, "empty validity run container");
    let mut previous = None::<usize>;
    let mut cardinality = 0usize;
    for _ in 0..count {
        let start = usize::from(bitmap_u16(file)?);
        let end = start
            .checked_add(usize::from(bitmap_u16(file)?))
            .context("validity run extent overflow")?;
        anyhow::ensure!(
            end < available && previous.is_none_or(|old| start > old + 1),
            "invalid validity run extent/order"
        );
        cardinality = cardinality
            .checked_add(end - start + 1)
            .context("validity cardinality overflow")?;
        previous = Some(end);
    }
    Ok(cardinality)
}
fn scan_bitset(file: &mut std::fs::File, available: usize) -> Result<usize> {
    let mut cardinality = 0usize;
    for word in 0..1024usize {
        let mut bytes = [0; 8];
        file.read_exact(&mut bytes)?;
        let value = u64::from_le_bytes(bytes);
        let valid = available.saturating_sub(word * 64).min(64);
        let outside = if valid == 64 { 0 } else { value >> valid };
        anyhow::ensure!(outside == 0, "validity bitset exceeds physical extent");
        cardinality += usize::try_from(value.count_ones())?;
    }
    Ok(cardinality)
}

/// Validate portable payloads allocation-free; only then permit decoder Vecs.
fn validate_bitmap_header(file: &mut std::fs::File, rows: usize) -> Result<(usize, usize)> {
    use std::io::{Seek, SeekFrom};
    let (containers, runs, descriptions, payload) = bitmap_shape(file, rows)?;
    let mut payload_position = u64::try_from(payload)?;
    let mut previous = None;
    let mut cardinality = 0usize;
    for index in 0..containers {
        file.seek(SeekFrom::Start(u64::try_from(descriptions + index * 4)?))?;
        let key = bitmap_u16(file)?;
        let card = usize::from(bitmap_u16(file)?) + 1;
        let available = rows.saturating_sub(usize::from(key) * 65_536).min(65_536);
        anyhow::ensure!(
            usize::from(key) < rows.div_ceil(65_536)
                && previous.is_none_or(|old| old < key)
                && card <= available,
            "committed validity key/cardinality extent/order mismatch"
        );
        let run = if runs {
            file.seek(SeekFrom::Start(u64::try_from(4 + index / 8)?))?;
            let mut flag = [0];
            file.read_exact(&mut flag)?;
            flag[0] & (1 << (index % 8)) != 0
        } else {
            false
        };
        file.seek(SeekFrom::Start(payload_position))?;
        let actual = if run {
            scan_runs(file, available)?
        } else if card <= 4_096 {
            scan_array(file, card, available)?
        } else {
            scan_bitset(file, available)?
        };
        anyhow::ensure!(
            actual == card,
            "validity payload/header cardinality mismatch"
        );
        cardinality = cardinality
            .checked_add(actual)
            .context("validity cardinality overflow")?;
        payload_position = file.stream_position()?;
        previous = Some(key);
    }
    anyhow::ensure!(
        payload_position == file.metadata()?.len(),
        "trailing validity payload bytes"
    );
    file.rewind()?;
    let scratch = containers
        .checked_mul(8)
        .and_then(|n| n.checked_add(containers.div_ceil(8)))
        .and_then(|n| n.checked_add(if runs { 262_144 } else { 0 }))
        .context("recovery decoder scratch extent overflow")?;
    Ok((scratch, cardinality))
}

/// Read portable header cardinalities without allocating container payloads.
pub fn serialized_cardinality(path: &Path, rows: usize) -> Result<usize> {
    let mut file = std::fs::File::open(path)?;
    Ok(validate_bitmap_header(&mut file, rows)?.1)
}

/// Load the immutable ref, never the independently mutable compatibility file.
pub fn load_committed(
    root: &Path,
    table: &str,
    segment: &SegmentMetadata,
    reference: &CommittedValidityReference,
    allocator: &crate::bitmap_journal::Allocator,
) -> Result<RecoveryBitmap> {
    use std::io::Seek;
    anyhow::ensure!(
        data_identity(root, table, segment)? == reference.data_identity,
        "committed validity data identity changed"
    );
    let mut file = open_committed(root, table, &segment.id, reference)?;
    let (scratch, _) = validate_bitmap_header(&mut file, segment.row_count)?;
    let _scratch = crate::bitmap_journal::reserve_transient(allocator, scratch)?;
    RecoveryBitmap::build(segment.row_count, allocator, || {
        let bitmap = RoaringBitmap::deserialize_from(&mut file)?;
        anyhow::ensure!(
            file.stream_position()? == file.metadata()?.len(),
            "trailing committed validity bytes"
        );
        Ok(bitmap)
    })
}

/// Startup-only reference accumulation. Bitmap payloads are staged one at a time.
#[derive(Debug)]
pub struct StartupValidity {
    pub(crate) references: HashMap<String, CommittedValidityReference>,
    pub(crate) memory: Arc<StartupValidityMemory>,
    expected: usize,
}
#[derive(Debug)]
pub struct StartupValidityMemory {
    strings: Vec<crate::bitmap_journal::Grant>,
    _table: crate::bitmap_journal::Grant,
}
fn migration_string_bytes(lengths: &[usize]) -> Result<usize> {
    lengths.iter().try_fold(0usize, |total, length| {
        total
            .checked_add(*length)
            .context("migration reference string overflow")
    })
}

impl StartupValidity {
    pub fn new(count: usize, allocator: &crate::bitmap_journal::Allocator) -> Result<Self> {
        let buckets = count
            .checked_mul(8)
            .and_then(|n| n.checked_add(6))
            .map(|n| n / 7)
            .and_then(usize::checked_next_power_of_two)
            .context("migration reference capacity overflow")?
            .max(4);
        let bytes = buckets
            .checked_mul(std::mem::size_of::<(String, CommittedValidityReference)>() + 1)
            .and_then(|n| {
                n.checked_add(
                    count.checked_mul(std::mem::size_of::<crate::bitmap_journal::Grant>())?,
                )
            })
            .and_then(|n| n.checked_add(64 + std::mem::size_of::<StartupValidityMemory>()))
            .context("migration reference allocation overflow")?;
        let grant = crate::bitmap_journal::reserve(allocator, bytes)?;
        Ok(Self {
            references: HashMap::with_capacity(count),
            expected: count,
            memory: Arc::new(StartupValidityMemory {
                _table: grant,
                strings: Vec::with_capacity(count),
            }),
        })
    }
    pub async fn stage(
        &mut self,
        root: &Path,
        table: &str,
        segment: &SegmentMetadata,
        bitmap: &RoaringBitmap,
        shared: Option<&(Arc<crate::object_storage::ObjectStorageConfig>, Arc<str>)>,
        allocator: &crate::bitmap_journal::Allocator,
    ) -> Result<()> {
        anyhow::ensure!(
            self.references.len() < self.expected && !self.references.contains_key(&segment.id),
            "migration selected generation changed"
        );
        let identity_bytes = segment
            .parquet_location
            .as_ref()
            .filter(|url| url.contains("://"))
            .map_or(Ok(70), |url| {
                url.len()
                    .checked_add(7)
                    .context("migration identity overflow")
            })?;
        let shared_bytes = shared.map_or(Ok(0), |(config, prefix)| {
            migration_string_bytes(&[
                config.endpoint.len(),
                config.bucket.len(),
                prefix.len(),
                table.len(),
                128,
                identity_bytes,
            ])
        })?;
        let payload = migration_string_bytes(&[
            segment.id.len(),
            table.len(),
            segment.id.len(),
            89,
            identity_bytes,
            shared_bytes,
        ])?;
        let grant = crate::bitmap_journal::reserve(allocator, payload)?;
        let _writer_scratch = crate::bitmap_journal::reserve_transient(allocator, 8_192)?;
        let mut reference = stage_bitmap(root, table, segment, bitmap, 0)?;
        if let Some((config, prefix)) = shared {
            reference.shared = Some(
                crate::shared_validity::stage_local_version(
                    config, prefix, table, &reference, bitmap, allocator,
                )
                .await?,
            );
        }
        Arc::get_mut(&mut self.memory)
            .context("migration reference owner unexpectedly shared")?
            .strings
            .push(grant);
        self.references.insert(segment.id.clone(), reference);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    fn segment(id: &str) -> SegmentMetadata {
        SegmentMetadata {
            id: id.to_owned(),
            row_count: 3,
            size_bytes: 1,
            created_at: chrono::Utc::now(),
            index_config_hash: None,
            index_size_bytes: None,
            indexed_at: None,
            invalid_row_count: None,
            inverted_index_hash: None,
            bloom_filter_hash: None,
            range_index_hash: None,
            parquet_location: Some(format!("s3://test/{id}")),
        }
    }

    #[test]
    fn registered_seal_retry_uses_scratch_preserves_resident_identity_and_rejects_changed_data() {
        use crate::cache_memory_pool::{SharedCacheMemoryPool, WorkerMemoryKind};
        let temporary = tempfile::tempdir().unwrap();
        let mut catalog = crate::catalog::Catalog::load(temporary.path()).unwrap();
        catalog
            .create_table(
                "events",
                Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            )
            .unwrap();
        let pool =
            Arc::new(SharedCacheMemoryPool::with_policy(2 * 1024 * 1024, 0, 512 * 1024).unwrap());
        let registry = crate::bitmap_registry::new_bitmap_registry();
        crate::bitmap_registry::configure_memory(&registry, Arc::clone(&pool)).unwrap();
        let target = segment("events__p0__o1");
        let prepaid = Arc::new(
            pool.try_reserve(
                WorkerMemoryKind::ResidentMetadata,
                crate::bitmap_registry::bitmap_allocation_bound(target.row_count).unwrap(),
            )
            .unwrap(),
        );
        let mut initial = stage_with_charge(
            &registry,
            &catalog,
            temporary.path(),
            "events",
            &target,
            0,
            Some(Box::new(Arc::clone(&prepaid))),
        )
        .unwrap();
        catalog
            .persist_sealed_segment_with_validity(
                "events",
                target.clone(),
                std::mem::take(&mut initial.references),
                0,
                1,
            )
            .unwrap();
        crate::bitmap_registry::register_local_snapshot(
            &registry,
            "events",
            &target.id,
            initial.new_bitmap,
        )
        .unwrap();
        let original = crate::bitmap_registry::get_bitmap(&registry, "events", &target.id).unwrap();
        let resident = pool.snapshot().metadata_bytes;
        let held = pool
            .try_reserve(WorkerMemoryKind::QueryScratch, pool.available_bytes())
            .unwrap();
        let retry = stage_with_charge(
            &registry,
            &catalog,
            temporary.path(),
            "events",
            &target,
            0,
            Some(Box::new(Arc::clone(&prepaid))),
        )
        .unwrap();
        assert_eq!(pool.snapshot().metadata_bytes, resident);
        assert!(pool.snapshot().seal_scratch_bytes > 0);
        assert_eq!(retry.new_bitmap.len(), 3);
        assert!(Arc::ptr_eq(
            &original,
            &crate::bitmap_registry::get_bitmap(&registry, "events", &target.id).unwrap()
        ));
        drop(retry);
        assert_eq!(pool.snapshot().seal_scratch_bytes, 0);
        let mut changed = target;
        changed.parquet_location = Some("s3://test/different-object".to_owned());
        assert!(
            stage_with_charge(
                &registry,
                &catalog,
                temporary.path(),
                "events",
                &changed,
                0,
                Some(Box::new(Arc::clone(&prepaid)))
            )
            .is_err()
        );
        assert_eq!(pool.snapshot().metadata_bytes, resident);
        drop(held);
    }

    #[test]
    fn staged_validity_is_inactive_until_descriptor_and_required_after_commit() {
        let temporary = tempfile::tempdir().unwrap();
        let mut catalog = crate::catalog::Catalog::load(temporary.path()).unwrap();
        catalog
            .create_table(
                "events",
                Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            )
            .unwrap();
        let old = segment("old");
        catalog.add_segment("events", old.clone()).unwrap();
        catalog.save().unwrap();
        let all: RoaringBitmap = (0..3).collect();
        let directory = temporary.path().join("tables/events/old");
        std::fs::create_dir_all(&directory).unwrap();
        write_compatibility(&directory, &all).unwrap();
        let committed: RoaringBitmap = [1, 2].into_iter().collect();
        let reference = stage_bitmap(temporary.path(), "events", &old, &committed, 7).unwrap();
        crate::catalog::Catalog::load(temporary.path()).unwrap();
        assert!(
            crate::parquet_segment::ParquetSegment::load_bitmap(&directory)
                .unwrap()
                .unwrap()
                .contains(0),
            "staged blob is not active"
        );
        catalog
            .persist_sealed_segment_with_validity(
                "events",
                segment("replacement"),
                HashMap::from([("old".to_owned(), reference.clone())]),
                1,
                9,
            )
            .unwrap();
        catalog
            .persist_sealed_segment("events", segment("metadata-only"))
            .unwrap();
        let recovered = crate::catalog::Catalog::load(temporary.path()).unwrap();
        assert!(
            recovered
                .get_table("events")
                .unwrap()
                .local_validity_authority()
        );
        assert!(
            recovered
                .get_table("events")
                .unwrap()
                .committed_validity()
                .contains_key("old")
        );
        assert_eq!(
            recovered
                .get_table("events")
                .unwrap()
                .committed_offsets()
                .get(&1),
            Some(&9)
        );
        assert!(
            !crate::parquet_segment::ParquetSegment::load_bitmap(&directory)
                .unwrap()
                .unwrap()
                .contains(0)
        );
        // A later uncommitted compatibility mutation cannot override authority.
        write_compatibility(&directory, &RoaringBitmap::new()).unwrap();
        crate::catalog::Catalog::load(temporary.path()).unwrap();
        assert_eq!(
            crate::parquet_segment::ParquetSegment::load_bitmap(&directory)
                .unwrap()
                .unwrap(),
            committed
        );
        std::fs::remove_file(temporary.path().join(&reference.bitmap_relative_path)).unwrap();
        assert!(
            crate::catalog::Catalog::load(temporary.path()).is_err(),
            "required committed version must fail closed"
        );
    }
    fn legacy_native_fixture(
        root: &Path,
    ) -> (
        crate::catalog::Catalog,
        SegmentMetadata,
        Arc<datafusion::arrow::datatypes::Schema>,
    ) {
        use datafusion::arrow::array::{Int64Array, RecordBatch};
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("comparison", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let mut catalog = crate::catalog::Catalog::load(root).unwrap();
        catalog
            .create_table_with_config(
                "events",
                schema.clone(),
                None,
                Some(crate::upsert::UpsertConfig {
                    mode: crate::upsert::UpsertMode::Full,
                    primary_key_columns: vec!["id".to_owned()],
                    comparison_column: Some("comparison".to_owned()),
                    max_entries: None,
                }),
            )
            .unwrap();
        let mut selected = segment("legacy");
        selected.parquet_location = None;
        selected.row_count = 2;
        let directory = root.join("tables/events/legacy");
        std::fs::create_dir_all(&directory).unwrap();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(Int64Array::from(vec![7, 5])),
                Arc::new(Int64Array::from(vec![10, 20])),
            ],
        )
        .unwrap();
        let mut writer = datafusion::parquet::arrow::ArrowWriter::try_new(
            std::fs::File::create(directory.join("data.parquet")).unwrap(),
            schema.clone(),
            None,
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        // Model old invalidations persisted before their replacement data commit.
        write_compatibility(&directory, &RoaringBitmap::new()).unwrap();
        std::fs::write(directory.join("validity-pending"), []).unwrap();
        catalog
            .persist_sealed_segment_with_validity("events", selected.clone(), HashMap::new(), 0, 9)
            .unwrap();
        catalog.save().unwrap();
        (catalog, selected, schema)
    }

    fn rebuilt_legacy_mask(root: &Path, selected: &SegmentMetadata) -> RecoveryBitmap {
        let mut manager = crate::upsert::manager::PartitionUpsertManager::new_with_options(
            vec!["id".to_owned()],
            Some("comparison".to_owned()),
            crate::upsert::store::StoreConfig::default(),
            None,
        )
        .unwrap();
        manager.begin_rebuild().unwrap();
        manager
            .rebuild_from_segments(&[(
                selected.id.clone(),
                root.join("tables/events").join(&selected.id),
            )])
            .unwrap();
        RecoveryBitmap::build(selected.row_count, &None, || {
            manager.segment_valid_doc_ids(&selected.id)
        })
        .unwrap()
    }

    async fn legacy_query_values(
        root: &Path,
        schema: Arc<Schema>,
        registry: &BitmapRegistry,
    ) -> Vec<i64> {
        use datafusion::arrow::array::Int64Array;
        let cache = Arc::new(crate::parquet_metadata_cache::ParquetMetadataCache::new(0));
        let cold = Arc::new(crate::table_provider::SegmentTable::new(
            schema.clone(),
            vec![],
            cache.clone(),
        ));
        let provider = crate::ingestion::mutable_table_provider::MutableTableProvider::new(
            schema,
            cold,
            Arc::new(std::sync::RwLock::new(vec![])),
            cache,
        )
        .with_bitmap_registry(registry.clone());
        provider
            .refresh_immutable_from_catalog(
                &Arc::new(std::sync::RwLock::new(
                    crate::catalog::Catalog::load(root).unwrap(),
                )),
                "events",
            )
            .unwrap();
        let query =
            datafusion::prelude::SessionContext::new_with_config(crate::default_session_config());
        query.register_table("events", Arc::new(provider)).unwrap();
        query
            .sql("SELECT value FROM events ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap()
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn native_upgrade_ignores_uncommitted_sidecar_and_persists_exact_query_masks() {
        let temporary = tempfile::tempdir().unwrap();
        let (mut catalog, selected, schema) = legacy_native_fixture(temporary.path());
        let bitmap = rebuilt_legacy_mask(temporary.path(), &selected);
        assert_eq!(bitmap.iter().collect::<Vec<_>>(), [0, 1]);
        let mut migration = StartupValidity::new(1, &None).unwrap();
        migration
            .stage(temporary.path(), "events", &selected, &bitmap, None, &None)
            .await
            .unwrap();
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .native_validity_migration()
                .is_none()
        );
        catalog
            .publish_native_validity_migration("events", migration)
            .unwrap();
        let registry = crate::bitmap_registry::new_bitmap_registry();
        bitmap.install(&registry, "events", &selected.id).unwrap();
        assert_eq!(
            legacy_query_values(temporary.path(), schema.clone(), &registry).await,
            [10, 20]
        );
        // Independent compatibility damage after migration cannot override refs.
        write_compatibility(
            &temporary.path().join("tables/events/legacy"),
            &RoaringBitmap::new(),
        )
        .unwrap();
        let recovered = crate::catalog::Catalog::load(temporary.path()).unwrap();
        let metadata = recovered.get_table("events").unwrap();
        assert_eq!(metadata.native_validity_migration().unwrap().protocol, 1);
        assert_eq!(metadata.committed_offsets().get(&0), Some(&9));
        let reference = metadata.committed_validity().get("legacy").unwrap();
        let fresh = crate::bitmap_registry::new_bitmap_registry();
        load_committed(temporary.path(), "events", &selected, reference, &None)
            .unwrap()
            .install(&fresh, "events", "legacy")
            .unwrap();
        assert_eq!(
            legacy_query_values(temporary.path(), schema, &fresh).await,
            [10, 20]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn migration_pre_rename_failure_retries_before_ready_and_survives_restart() {
        let temporary = tempfile::tempdir().unwrap();
        let (mut catalog, selected, schema) = legacy_native_fixture(temporary.path());
        let bitmap = rebuilt_legacy_mask(temporary.path(), &selected);
        let mut migration = StartupValidity::new(1, &None).unwrap();
        migration
            .stage(temporary.path(), "events", &selected, &bitmap, None, &None)
            .await
            .unwrap();
        // Actual filesystem failure before rename: catalog temporary path is a
        // directory, so File::create fails without replacing the old checkpoint.
        let blocked_path = temporary.path().join("catalog.json.tmp");
        std::fs::create_dir(&blocked_path).unwrap();
        let error = catalog
            .publish_native_validity_migration("events", migration)
            .unwrap_err();
        assert!(!crate::catalog::Catalog::checkpoint_visible_after_failure(
            &error
        ));
        assert!(!catalog.checkpoint_durability_pending().unwrap());
        let metadata = catalog.get_table("events").unwrap();
        assert!(metadata.native_validity_migration().is_none());
        assert!(!metadata.committed_validity().contains_key("legacy"));
        assert_eq!(metadata.committed_offsets().get(&0), Some(&9));
        // This is the runtime migration predicate: rejected publication must
        // leave it true, rather than marking an uncheckpointed table ready.
        assert!(
            metadata
                .segments()
                .iter()
                .any(|segment| !metadata.committed_validity().contains_key(&segment.id))
        );
        std::fs::remove_dir(&blocked_path).unwrap();
        let mut retry = StartupValidity::new(1, &None).unwrap();
        retry
            .stage(temporary.path(), "events", &selected, &bitmap, None, &None)
            .await
            .unwrap();
        catalog
            .publish_native_validity_migration("events", retry)
            .unwrap();
        // Damage the mutable compatibility path to prove restart uses the
        // successfully retried immutable authority rather than a sidecar.
        write_compatibility(
            &temporary.path().join("tables/events/legacy"),
            &RoaringBitmap::new(),
        )
        .unwrap();
        let reopened = crate::catalog::Catalog::load(temporary.path()).unwrap();
        let metadata = reopened.get_table("events").unwrap();
        assert!(metadata.native_validity_migration().is_some());
        assert_eq!(metadata.committed_offsets().get(&0), Some(&9));
        let registry = crate::bitmap_registry::new_bitmap_registry();
        load_committed(
            temporary.path(),
            "events",
            &selected,
            &metadata.committed_validity()["legacy"],
            &None,
        )
        .unwrap()
        .install(&registry, "events", "legacy")
        .unwrap();
        assert_eq!(
            legacy_query_values(temporary.path(), schema, &registry).await,
            [10, 20]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn migration_checkpoint_rename_ambiguity_preserves_refs_offsets_and_restart() {
        let temporary = tempfile::tempdir().unwrap();
        let (mut catalog, selected, schema) = legacy_native_fixture(temporary.path());
        let bitmap = rebuilt_legacy_mask(temporary.path(), &selected);
        let mut migration = StartupValidity::new(1, &None).unwrap();
        migration
            .stage(temporary.path(), "events", &selected, &bitmap, None, &None)
            .await
            .unwrap();
        catalog.fail_next_checkpoint_syncs(1);
        assert!(
            catalog
                .publish_native_validity_migration("events", migration)
                .is_err()
        );
        assert!(catalog.checkpoint_durability_pending().unwrap());
        assert_eq!(
            catalog
                .get_table("events")
                .unwrap()
                .committed_offsets()
                .get(&0),
            Some(&9)
        );
        let recovered = crate::catalog::Catalog::load(temporary.path()).unwrap();
        let metadata = recovered.get_table("events").unwrap();
        assert_eq!(
            metadata
                .native_validity_migration()
                .unwrap()
                .selected_segments,
            1
        );
        let registry = crate::bitmap_registry::new_bitmap_registry();
        load_committed(
            temporary.path(),
            "events",
            &selected,
            &metadata.committed_validity()["legacy"],
            &None,
        )
        .unwrap()
        .install(&registry, "events", "legacy")
        .unwrap();
        assert_eq!(
            legacy_query_values(temporary.path(), schema, &registry).await,
            [10, 20]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_required_m2_migration_stage_does_not_publish_authority_or_offsets() {
        let temporary = tempfile::tempdir().unwrap();
        let (catalog, selected, _) = legacy_native_fixture(temporary.path());
        let bitmap = rebuilt_legacy_mask(temporary.path(), &selected);
        let config = Arc::new(crate::object_storage::ObjectStorageConfig {
            endpoint: "memory://".to_owned(),
            bucket: uuid::Uuid::new_v4().to_string(),
            access_key_id: String::new(),
            secret_access_key: String::new(),
            region: "us-east-1".to_owned(),
            allow_http: true,
        });
        let shared = (config.clone(), Arc::<str>::from("migration"));
        crate::shared_validity::fail_local_stage_after(&config, 0);
        let mut migration = StartupValidity::new(1, &None).unwrap();
        assert!(
            migration
                .stage(
                    temporary.path(),
                    "events",
                    &selected,
                    &bitmap,
                    Some(&shared),
                    &None
                )
                .await
                .is_err()
        );
        assert!(migration.references.is_empty());
        assert!(
            catalog
                .get_table("events")
                .unwrap()
                .native_validity_migration()
                .is_none()
        );
        assert_eq!(
            catalog
                .get_table("events")
                .unwrap()
                .committed_offsets()
                .get(&0),
            Some(&9)
        );
        assert!(
            crate::catalog::Catalog::load(temporary.path())
                .unwrap()
                .get_table("events")
                .unwrap()
                .committed_validity()
                .is_empty()
        );
    }
    #[test]
    fn exact_ref_preallocation_rejects_header_extent_and_retains_pinned_charge() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        #[derive(Debug)]
        struct Charge(usize, Arc<AtomicUsize>);
        impl Drop for Charge {
            fn drop(&mut self) {
                self.1.fetch_sub(self.0, Ordering::Relaxed);
            }
        }
        #[derive(Debug, Default)]
        struct Policy {
            denied: AtomicBool,
            calls: AtomicUsize,
            live: Arc<AtomicUsize>,
        }
        impl crate::bitmap_registry::BitmapAllocator for Policy {
            fn reserve(&self, bytes: usize) -> Result<Box<dyn std::fmt::Debug + Send + Sync>> {
                self.calls.fetch_add(1, Ordering::Relaxed);
                anyhow::ensure!(!self.denied.load(Ordering::Acquire), "denied");
                self.live.fetch_add(bytes, Ordering::Relaxed);
                Ok(Box::new(Charge(bytes, self.live.clone())))
            }
            fn reserve_transient(
                &self,
                _: usize,
            ) -> Result<Box<dyn std::fmt::Debug + Send + Sync>> {
                Ok(Box::new(()))
            }
        }
        let temporary = tempfile::tempdir().unwrap();
        let (_, selected, _) = legacy_native_fixture(temporary.path());
        let reference =
            stage_bitmap(temporary.path(), "events", &selected, &(0..2).collect(), 1).unwrap();
        let policy = Arc::new(Policy::default());
        let allocator: crate::bitmap_journal::Allocator = Some(policy.clone());
        policy.denied.store(true, Ordering::Release);
        assert!(
            load_committed(
                temporary.path(),
                "events",
                &selected,
                &reference,
                &allocator
            )
            .is_err()
        );
        assert_eq!(policy.live.load(Ordering::Relaxed), 0);
        policy.denied.store(false, Ordering::Release);
        let loaded = load_committed(
            temporary.path(),
            "events",
            &selected,
            &reference,
            &allocator,
        )
        .unwrap();
        let registry = crate::bitmap_registry::new_bitmap_registry();
        loaded.install(&registry, "events", "legacy").unwrap();
        let pinned = crate::bitmap_registry::get_bitmap(&registry, "events", "legacy").unwrap();
        crate::bitmap_registry::remove_segment_bitmap(&registry, "events", "legacy").unwrap();
        assert!(policy.live.load(Ordering::Relaxed) > 0);
        drop(pinned);
        assert_eq!(policy.live.load(Ordering::Relaxed), 0);
        // Correct content hash cannot make a physically impossible header safe.
        let mut malformed = Vec::from(12_346_u32.to_le_bytes());
        malformed.extend_from_slice(&65_536_u32.to_le_bytes());
        let name = format!("validity-{:x}.bitmap", Sha256::digest(&malformed));
        let relative = format!("tables/events/legacy/{name}");
        std::fs::write(temporary.path().join(&relative), malformed).unwrap();
        let malformed_reference = CommittedValidityReference {
            bitmap_relative_path: relative,
            ..reference
        };
        let before = policy.calls.load(Ordering::Relaxed);
        assert!(
            load_committed(
                temporary.path(),
                "events",
                &selected,
                &malformed_reference,
                &allocator
            )
            .is_err()
        );
        assert_eq!(
            policy.calls.load(Ordering::Relaxed),
            before,
            "impossible header rejected before decoder/resident allocation"
        );
    }
    #[test]
    fn allocation_free_portable_scan_covers_arrays_bitsets_runs_and_offsets() {
        use std::io::{Seek, SeekFrom};
        let mut short_runs: RoaringBitmap = (0..120_000).collect();
        short_runs.optimize();
        let mut offset_runs: RoaringBitmap = (0..250_000).collect();
        offset_runs.optimize();
        let shapes = [
            RoaringBitmap::new(),
            [1, 3].into_iter().collect(),
            (0..65_536).step_by(2).collect(),
            short_runs,
            offset_runs,
        ];
        for bitmap in shapes {
            let mut file = tempfile::tempfile().unwrap();
            bitmap.serialize_into(&mut file).unwrap();
            let (scratch, cardinality) = validate_bitmap_header(&mut file, 262_144).unwrap();
            assert_eq!(cardinality, usize::try_from(bitmap.len()).unwrap());
            assert!(scratch <= 262_144 + 4 * 9);
        }
        let mut file = tempfile::tempfile().unwrap();
        let bitmap: RoaringBitmap = [1, 3].into_iter().collect();
        bitmap.serialize_into(&mut file).unwrap();
        file.seek(SeekFrom::Start(18)).unwrap();
        file.write_all(&1u16.to_le_bytes()).unwrap();
        assert!(
            validate_bitmap_header(&mut file, 65_536).is_err(),
            "duplicate array values rejected"
        );
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn native_migration_keeps_older_comparison_winner_and_exact_empty_mask() {
        use datafusion::arrow::array::{Int64Array, RecordBatch};
        let temporary = tempfile::tempdir().unwrap();
        let (mut catalog, old, schema) = legacy_native_fixture(temporary.path());
        let mut newer = old.clone();
        newer.id = "newer".to_owned();
        newer.row_count = 1;
        let directory = temporary.path().join("tables/events/newer");
        std::fs::create_dir_all(&directory).unwrap();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![3])),
                Arc::new(Int64Array::from(vec![99])),
            ],
        )
        .unwrap();
        let mut writer = datafusion::parquet::arrow::ArrowWriter::try_new(
            std::fs::File::create(directory.join("data.parquet")).unwrap(),
            schema.clone(),
            None,
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        catalog.add_segment("events", newer.clone()).unwrap();
        catalog.save().unwrap();
        let mut manager = crate::upsert::manager::PartitionUpsertManager::new_with_options(
            vec!["id".to_owned()],
            Some("comparison".to_owned()),
            crate::upsert::store::StoreConfig::default(),
            None,
        )
        .unwrap();
        manager.begin_rebuild().unwrap();
        manager
            .rebuild_from_segments(&[
                (
                    old.id.clone(),
                    temporary.path().join("tables/events/legacy"),
                ),
                (newer.id.clone(), directory),
            ])
            .unwrap();
        let registry = crate::bitmap_registry::new_bitmap_registry();
        let mut migration = StartupValidity::new(2, &None).unwrap();
        for selected in [&old, &newer] {
            let bitmap = RecoveryBitmap::build(selected.row_count, &None, || {
                manager.segment_valid_doc_ids(&selected.id)
            })
            .unwrap();
            assert_eq!(bitmap.len(), if selected.id == "legacy" { 2 } else { 0 });
            migration
                .stage(temporary.path(), "events", selected, &bitmap, None, &None)
                .await
                .unwrap();
            bitmap.install(&registry, "events", &selected.id).unwrap();
        }
        catalog
            .publish_native_validity_migration("events", migration)
            .unwrap();
        assert_eq!(
            legacy_query_values(temporary.path(), schema, &registry).await,
            [10, 20]
        );
        let recovered = crate::catalog::Catalog::load(temporary.path()).unwrap();
        let reference = &recovered.get_table("events").unwrap().committed_validity()["newer"];
        assert!(
            load_committed(temporary.path(), "events", &newer, reference, &None)
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn marked_native_generation_cannot_downgrade_missing_refs_to_legacy() {
        let temporary = tempfile::tempdir().unwrap();
        let (mut catalog, selected, _) = legacy_native_fixture(temporary.path());
        let bitmap = rebuilt_legacy_mask(temporary.path(), &selected);
        let mut migration = StartupValidity::new(1, &None).unwrap();
        migration
            .stage(temporary.path(), "events", &selected, &bitmap, None, &None)
            .await
            .unwrap();
        catalog
            .publish_native_validity_migration("events", migration)
            .unwrap();
        let path = temporary.path().join("catalog.json");
        let mut json: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        json["tables"]["events"]
            .as_object_mut()
            .unwrap()
            .remove("committed_validity");
        std::fs::write(path, serde_json::to_vec(&json).unwrap()).unwrap();
        assert!(
            crate::catalog::Catalog::load(temporary.path())
                .unwrap_err()
                .to_string()
                .contains("cannot downgrade")
        );
    }
}
