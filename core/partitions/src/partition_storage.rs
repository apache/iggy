// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Partition storage lifecycle.
//!
//! Create the directory hierarchy and the first segment, seed the persisted
//! consumer offsets and reopen the recovered log's writers on a partition, and
//! delete a partition from disk.

use crate::offset_recovery::{
    RecoveredOffsets, load_consumer_offsets_with_storage, load_emptied_marker_with_storage,
    load_group_offsets_with_storage, reclaim_retired_group_files,
};
use crate::offset_storage::{
    delete_persisted_offset_with_storage, persist_emptied_marker_with_storage,
    persist_offset_with_storage,
};
use crate::segment_chain::ChainError;
use crate::segment_recovery::{
    PartitionRecoveryError, PartitionRecoveryRefusal, RecoveredLog, RecoveredSegment,
};
use crate::state_transfer::{LocalExpiry, OFFSET_PERSIST_CONCURRENCY, RetainedFront};
use crate::{
    ConsumerGroupOffsets, ConsumerOffsets, IggyIndexWriter, IggyPartition, LinkGeneration,
    MessagesWriter, PartitionsConfig, Segment,
};
use iggy_common::{ConsumerKind, ConsumerOffset, IggyError};
use journal::durable_storage::{DiskStorage, DurableFile, DurableStorage, OpenMode};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::SegmentStorage;
use server_common::disk_io::DiskIo;
use server_common::fatal::NoteDescriptorExhaustion;
use server_common::fs_utils::remove_dir_all;
use server_common::sharding::IggyNamespace;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use tracing::{debug, error, warn};

/// Create the on-disk directory hierarchy for a partition.
///
/// Builds the partition root, offsets, consumer offsets, and consumer
/// group offsets directories. Idempotent: an existing directory is
/// accepted, so a reconciler retry after a partial failure is safe. The
/// external group offsets directory comes from
/// [`configure_consumer_offsets_with_storage`], which a partition made
/// before that kind existed reaches too.
///
/// # Errors
///
/// Returns [`IggyError::CannotCreatePartitionDirectory`] or
/// [`IggyError::CannotCreatePartition`] on directory creation failure.
pub async fn create_partition_file_hierarchy(
    stream_id: usize,
    topic_id: usize,
    partition_id: usize,
    config: &PartitionsConfig,
) -> Result<(), IggyError> {
    create_partition_file_hierarchy_with_storage(
        &DiskStorage::default(),
        stream_id,
        topic_id,
        partition_id,
        config,
    )
    .await
}

/// Create the production partition layout on the filesystem of the WAL.
///
/// # Errors
/// Returns the first directory creation error.
pub async fn create_partition_file_hierarchy_with_storage(
    storage: &impl DurableStorage,
    stream_id: usize,
    topic_id: usize,
    partition_id: usize,
    config: &PartitionsConfig,
) -> Result<(), IggyError> {
    let partition_path = config.get_partition_path(stream_id, topic_id, partition_id);
    if let Err(error) = sweep_removing_partition_dir_with_storage(storage, &partition_path).await {
        tracing::warn!(
            stream_id,
            topic_id,
            partition_id,
            partition_dir = %partition_path,
            %error,
            "failed to sweep leftover .removing partition directory; continuing create"
        );
    }
    if storage
        .create_directories(Path::new(&partition_path))
        .await
        .is_err()
    {
        return Err(IggyError::CannotCreatePartitionDirectory(
            partition_id,
            stream_id,
            topic_id,
        ));
    }

    for path in [
        config.get_consumer_offsets_path(stream_id, topic_id, partition_id),
        config.get_consumer_group_offsets_path(stream_id, topic_id, partition_id),
    ] {
        if storage.create_directories(Path::new(&path)).await.is_err() {
            error!(
                stream_id,
                topic_id, partition_id, path, "Failed to create offsets directory for partition"
            );
            return Err(IggyError::CannotCreatePartition(
                partition_id,
                stream_id,
                topic_id,
            ));
        }
    }

    Ok(())
}

/// File in a partition directory that names the incarnation the directory
/// belongs to: the partition's `created_revision`, as a revision record
/// ([`write_revision_record`]).
///
/// Ids are reused after a delete, and an interrupted delete from an older
/// build can leave the directory behind, so the path alone does not say whose
/// segments it holds. The file is written before any other content, and
/// [`delete_partitions_from_disk`] renames the directory aside to `.removing`
/// and syncs its parent before unlinking any inner entry.
pub const CREATED_REVISION_FILE: &str = "created.revision";

/// Durably record that `partition_dir` belongs to the incarnation created at
/// `created_revision`. The directory must exist.
///
/// # Errors
///
/// The underlying I/O error.
pub async fn write_created_revision(
    partition_dir: &str,
    created_revision: u64,
) -> std::io::Result<()> {
    write_revision_record(partition_dir, CREATED_REVISION_FILE, created_revision).await
}

/// The incarnation `partition_dir` belongs to, or `None` when nothing recorded
/// one: a missing directory, or one an older server made.
///
/// # Errors
///
/// The underlying I/O error, and `InvalidData` for a damaged record.
pub async fn read_created_revision(partition_dir: &str) -> std::io::Result<Option<u64>> {
    let record = read_revision_record(partition_dir, CREATED_REVISION_FILE).await?;
    Ok(record.map(|record| record.revision))
}

/// Bytes of the revision in a revision record. Its crc32c follows them.
const REVISION_LEN: usize = 8;
const REVISION_CHECKSUM_LEN: usize = 4;

/// What a revision record holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RevisionRecord {
    /// The revision, from the record's first 8 little-endian bytes.
    pub revision: u64,
    /// `false` for the 8 bytes alone that a server before the checksum wrote.
    pub checked: bool,
}

/// Durably replace the record `name` in `directory` with `revision` as 8
/// little-endian bytes and their crc32c: write a temporary sibling, sync it,
/// rename it over the record, sync the directory.
///
/// # Errors
/// Returns the underlying open, write, rename, or synchronization error.
pub async fn write_revision_record(
    directory: &str,
    name: &str,
    revision: u64,
) -> std::io::Result<()> {
    write_revision_record_with_storage(&DiskStorage::default(), directory, name, revision).await
}

/// Publish a checked revision on the same filesystem as its partition.
///
/// # Errors
/// Returns the first storage error.
pub async fn write_revision_record_with_storage(
    storage: &impl DurableStorage,
    directory: &str,
    name: &str,
    revision: u64,
) -> std::io::Result<()> {
    let path = Path::new(directory).join(name);
    let temporary = Path::new(directory).join(format!("{name}.tmp"));
    let mut file = storage.open(&temporary, OpenMode::CreateWriteOnly).await?;
    let value = revision.to_le_bytes();
    let mut record = [0u8; REVISION_LEN + REVISION_CHECKSUM_LEN];
    record[..REVISION_LEN].copy_from_slice(&value);
    record[REVISION_LEN..].copy_from_slice(&crc32c::crc32c(&value).to_le_bytes());
    file.write(0, record.to_vec()).await?;
    file.sync_all().await?;
    if let Err(error) = storage.rename(&temporary, &path).await {
        // The rename error is the one to return. The next write of the record
        // truncates a temporary left behind.
        let _: Option<()> = storage.remove_file(&temporary).await.ok();
        return Err(error);
    }
    storage.sync_directory(Path::new(directory)).await
}

/// Read the revision record `name` in `directory`, `None` when it is absent.
/// A record of the 8 bytes alone, from a server before the checksum, loads
/// unchecked.
///
/// # Errors
/// Returns an I/O error, or `InvalidData` for a record of another length or
/// one that does not match its checksum.
pub async fn read_revision_record(
    directory: &str,
    name: &str,
) -> std::io::Result<Option<RevisionRecord>> {
    read_revision_record_with_storage(&DiskStorage::default(), directory, name).await
}

/// Read a revision on the filesystem of the partition being recovered.
///
/// # Errors
/// Returns the storage or format errors of [`read_revision_record`].
pub async fn read_revision_record_with_storage(
    storage: &impl DurableStorage,
    directory: &str,
    name: &str,
) -> std::io::Result<Option<RevisionRecord>> {
    let path = Path::new(directory).join(name);
    let file = match storage
        .open(&path, OpenMode::Read)
        .await
        .note_descriptor_exhaustion(|| format!("reading {}", path.display()))
    {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let length = file.length().await?;
    if length > (REVISION_LEN + REVISION_CHECKSUM_LEN) as u64 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("invalid length of {name} in {directory}"),
        ));
    }
    let bytes = file
        .read(0, usize::try_from(length).map_err(std::io::Error::other)?)
        .await?;
    match bytes.split_first_chunk::<REVISION_LEN>() {
        Some((revision, checksum))
            if checksum.is_empty() || *checksum == crc32c::crc32c(revision).to_le_bytes() =>
        {
            Ok(Some(RevisionRecord {
                revision: u64::from_le_bytes(*revision),
                checked: !checksum.is_empty(),
            }))
        }
        _ => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("{name} in {directory} is not a valid revision record"),
        )),
    }
}

/// Populate `partition` with consumer and consumer group offset storage from disk without
/// clamping the recovered offsets, see [`recover_consumer_offsets_with_storage`].
///
/// # Errors
///
/// The errors of [`recover_consumer_offsets_with_storage`].
pub async fn recover_consumer_offsets<B: MessageBus>(
    partition: &mut IggyPartition<B>,
    config: &PartitionsConfig,
    namespace: IggyNamespace,
) -> Result<(), PartitionRecoveryError> {
    recover_consumer_offsets_with_storage(&partition.storage(), partition, config, namespace).await
}

/// Recover consumer and group offsets from `storage` into a new partition.
///
/// Restore the partition's message offset and reservation frontier before
/// calling this. These values bound which saved consumer positions are plausible.
///
/// Missing directories are recreated with empty maps. Valid records seed the visible
/// offsets and their persistence state. Unreadable, torn and corrupt records
/// stay on disk and retain their admission capacity slots, except those of the
/// consumer groups that the retirement catalog of the restored checkpoint
/// retires, which are removed.
/// Offsets beyond the space reserved by the partition are clamped as
/// [`clamp_consumer_offsets`] does during server boot. External group offsets
/// are never clamped.
///
/// # Errors
/// Returns [`PartitionRecoveryError::ConsumerOffsetsLoad`] if an offset directory cannot
/// be checked or an existing one cannot be enumerated,
/// [`PartitionRecoveryError::CreateOffsetsDirectory`] if a missing directory
/// cannot be created, [`PartitionRecoveryError::Iggy`] if an
/// unreadable or stale emptied-table marker cannot be removed, and
/// [`PartitionRecoveryError::ConsumerOffsetClamp`] if a clamp cannot be made durable.
/// Consumer recovery may already have seeded the partition when group recovery fails,
/// so callers must discard a failed recovery.
pub async fn configure_consumer_offsets_with_storage<
    S: DurableStorage,
    B: MessageBus,
    SB: SuperblockStore,
>(
    storage: &S,
    partition: &mut IggyPartition<B, SB>,
    config: &PartitionsConfig,
    namespace: IggyNamespace,
) -> Result<(), PartitionRecoveryError> {
    recover_consumer_offsets_with_storage(storage, partition, config, namespace).await?;
    clamp_consumer_offsets_with_storage(storage, partition, namespace).await
}

/// Recover consumer and group offsets from `storage` into a new partition, at the values read
/// from storage.
///
/// For a boot that replays its WAL afterwards: before the replay, neither the replayed data nor
/// the replayed offset stores bound the recovered offsets. Call [`clamp_consumer_offsets`] once
/// the replay is done.
///
/// # Errors
/// The errors of [`configure_consumer_offsets_with_storage`], except the clamp one. Consumer
/// recovery may already have seeded the partition when group recovery fails, so callers must
/// discard a failed recovery.
pub async fn recover_consumer_offsets_with_storage<
    S: DurableStorage,
    B: MessageBus,
    SB: SuperblockStore,
>(
    storage: &S,
    partition: &mut IggyPartition<B, SB>,
    config: &PartitionsConfig,
    namespace: IggyNamespace,
) -> Result<(), PartitionRecoveryError> {
    let stream_id = namespace.stream_id();
    let topic_id = namespace.topic_id();
    let partition_id = namespace.partition_id();
    let consumer_offsets_path = config.get_consumer_offsets_path(stream_id, topic_id, partition_id);
    let consumer_group_offsets_path =
        config.get_consumer_group_offsets_path(stream_id, topic_id, partition_id);
    let external_group_offsets_path =
        config.get_external_group_offsets_path(stream_id, topic_id, partition_id);

    let recovered_consumers = load_partition_offsets(
        storage,
        namespace,
        &consumer_offsets_path,
        ConsumerKind::Consumer,
        load_consumer_offsets_with_storage(storage, &consumer_offsets_path),
    )
    .await?;
    let mut consumer_offsets = ConsumerOffsets::new();
    for offset in recovered_consumers.entries {
        seed_recovered_offset(partition, ConsumerKind::Consumer, &offset);
        let _: Option<ConsumerOffset> =
            consumer_offsets.insert(offset.consumer_id as usize, offset);
    }

    let mut recovered_groups = load_partition_offsets(
        storage,
        namespace,
        &consumer_group_offsets_path,
        ConsumerKind::ConsumerGroup,
        load_group_offsets_with_storage(
            storage,
            &consumer_group_offsets_path,
            ConsumerKind::ConsumerGroup,
        ),
    )
    .await?;
    // The catalog of the restored checkpoint, which is durable.
    reclaim_retired_group_files(
        storage,
        &consumer_group_offsets_path,
        &mut recovered_groups,
        |group_id| partition.consumer_group_retired(group_id),
    )
    .await;
    let mut consumer_group_offsets = ConsumerGroupOffsets::new();
    for (group_id, offset) in recovered_groups.entries {
        seed_recovered_offset(partition, ConsumerKind::ConsumerGroup, &offset);
        let _: Option<ConsumerOffset> = consumer_group_offsets.insert(group_id, offset);
    }

    // Check the external directory before scanning it so an upgrade reports a
    // conflicting file as a directory creation error.
    create_offset_directory(storage, namespace, &external_group_offsets_path).await?;
    let recovered_external = load_partition_offsets(
        storage,
        namespace,
        &external_group_offsets_path,
        ConsumerKind::ExternalGroup,
        load_group_offsets_with_storage(
            storage,
            &external_group_offsets_path,
            ConsumerKind::ExternalGroup,
        ),
    )
    .await?;
    // Never clamped: the value belongs to the external system, and a Kafka commit sits one past
    // the last message. The durable table is the only store of an external offset.
    for (_, offset) in &recovered_external.entries {
        seed_recovered_offset(partition, ConsumerKind::ExternalGroup, offset);
    }
    for &(group_id, generation) in &recovered_external.link_generations {
        partition.seed_recovered_link_generation(group_id, generation);
    }

    // Offset files have their own knob, not the topic's `persisted`: that
    // one gates message and index writes, and syncing a 16-byte cursor on every
    // commit costs milliseconds per commit for a file whose loss is a redelivery.
    partition.configure_consumer_offset_storage(
        [
            consumer_offsets_path.clone(),
            consumer_group_offsets_path.clone(),
            external_group_offsets_path.clone(),
        ],
        consumer_offsets,
        consumer_group_offsets,
    );
    seed_stranded_offsets(
        partition,
        namespace,
        [
            (
                ConsumerKind::Consumer,
                consumer_offsets_path.as_str(),
                recovered_consumers.stranded_ids,
            ),
            (
                ConsumerKind::ConsumerGroup,
                consumer_group_offsets_path.as_str(),
                recovered_groups.stranded_ids,
            ),
            (
                ConsumerKind::ExternalGroup,
                external_group_offsets_path.as_str(),
                recovered_external.stranded_ids,
            ),
        ],
    );
    restore_emptied_marker(storage, partition).await?;
    warn_offsets_over_limit(partition, stream_id, topic_id, partition_id);
    Ok(())
}

/// Count each id whose offset file in the directory of its kind did not load
/// against the capacity of that kind.
fn seed_stranded_offsets<B: MessageBus, SB: SuperblockStore>(
    partition: &IggyPartition<B, SB>,
    namespace: IggyNamespace,
    stranded: [(ConsumerKind, &str, Vec<u32>); ConsumerKind::COUNT],
) {
    let (stream_id, topic_id, partition_id) = (
        namespace.stream_id(),
        namespace.topic_id(),
        namespace.partition_id(),
    );
    for (kind, path, stranded_ids) in stranded {
        for consumer_id in stranded_ids {
            if partition.seed_stranded_consumer_offset(kind, consumer_id) {
                warn!(stream_id, topic_id, partition_id, %kind, consumer_id, path = %path,
                    "unloaded offset file retains its capacity slot until it is updated, deleted, or reclaimed");
            }
        }
    }
}

fn warn_offsets_over_limit<B: MessageBus, SB: SuperblockStore>(
    partition: &IggyPartition<B, SB>,
    stream_id: usize,
    topic_id: usize,
    partition_id: usize,
) {
    for kind in ConsumerKind::ALL {
        let count = partition.occupied_consumer_offset_count(kind);
        let limit = partition.consumer_offset_capacity_for(kind).limit();
        if count > limit {
            warn!(
                stream_id,
                topic_id,
                partition_id,
                ?kind,
                count,
                limit,
                "recovered consumer offsets exceed the configured admission limit"
            );
        }
    }
}

/// Load the emptied-table marker, or remove it when the recovered table is not
/// empty.
async fn restore_emptied_marker<S: DurableStorage, B: MessageBus, SB: SuperblockStore>(
    storage: &S,
    partition: &IggyPartition<B, SB>,
) -> Result<(), IggyError> {
    let Some(path) = partition.emptied_marker_path() else {
        return Ok(());
    };
    let emptied_at = load_emptied_marker_with_storage(storage, &path).await?;
    if emptied_at == 0 {
        return Ok(());
    }
    // A crash that beats the directory sync can revive a file the emptying
    // delete unlinked, so a loaded or stranded offset makes the marker stale.
    if ConsumerKind::ALL
        .into_iter()
        .any(|kind| partition.occupied_consumer_offset_count(kind) > 0)
    {
        return persist_emptied_marker_with_storage(storage, &path, 0).await;
    }
    partition.seed_offsets_emptied_at(emptied_at);
    Ok(())
}

/// Seed the durable state of one recovered offset record at the value read from storage.
fn seed_recovered_offset<B: MessageBus, SB: SuperblockStore>(
    partition: &IggyPartition<B, SB>,
    kind: ConsumerKind,
    offset: &ConsumerOffset,
) {
    let recovered_offset = offset.offset.load(Ordering::Relaxed);
    partition.seed_recovered_consumer_offset(
        kind,
        offset.consumer_id,
        recovered_offset,
        recovered_offset,
    );
}

/// Clamp the consumer and group offsets past the offset space `partition` could have minted,
/// in memory and in their files.
///
/// A clamped offset moves to the last committed offset, which boot restores at the WAL
/// checkpoint. With nothing committed it is removed: a stored offset says that message was
/// consumed, so no value fits. Each changed file and its directory are durable on return, or
/// the next boot would read the old value again. The counters are read here, so call this
/// after every boot step that moves them. External group offsets are never clamped: the value
/// belongs to the external system.
///
/// A partition that awaits a state transfer keeps every offset. Its boot skipped the WAL
/// replay, so its counters read below the data it holds. The install replaces the offset
/// table, and until then a stored offset refuses an offer that holds nothing. A shadow
/// partition keeps the offsets below the end of its committed peer manifest, or below the
/// end before a rewind lowered it, since its consumers committed those on every replica.
///
/// # Errors
/// Returns [`PartitionRecoveryError::ConsumerOffsetClamp`] if an offset file cannot be
/// rewritten or removed, or its directory cannot be synced. Callers must discard the partition.
pub async fn clamp_consumer_offsets<B: MessageBus, SB: SuperblockStore>(
    partition: &IggyPartition<B, SB>,
    namespace: IggyNamespace,
) -> Result<(), PartitionRecoveryError> {
    clamp_consumer_offsets_with_storage(&partition.storage(), partition, namespace).await
}

/// Check a shadow's stored positions against the manifest its committed WAL
/// will expose, even when the shard hasn't replayed it yet.
///
/// # Errors
/// As [`clamp_consumer_offsets`].
pub async fn clamp_peer_consumer_offsets<B: MessageBus, SB: SuperblockStore>(
    partition: &IggyPartition<B, SB>,
    namespace: IggyNamespace,
    peer_end: u64,
) -> Result<(), PartitionRecoveryError> {
    clamp_peer_consumer_offsets_with_storage(&partition.storage(), partition, namespace, peer_end)
        .await
}

/// Clamp a shadow to its committed peer frontier on the filesystem that supplied its offsets.
///
/// # Errors
/// As [`clamp_peer_consumer_offsets`].
pub async fn clamp_peer_consumer_offsets_with_storage<
    S: DurableStorage,
    B: MessageBus,
    SB: SuperblockStore,
>(
    storage: &S,
    partition: &IggyPartition<B, SB>,
    namespace: IggyNamespace,
    peer_end: u64,
) -> Result<(), PartitionRecoveryError> {
    clamp_offsets(storage, partition, namespace, Some(peer_end)).await
}

/// Clamp recovered offsets on the filesystem that supplied them, after WAL replay.
///
/// # Errors
/// Returns the file and directory errors of [`clamp_consumer_offsets`].
pub async fn clamp_consumer_offsets_with_storage<
    S: DurableStorage,
    B: MessageBus,
    SB: SuperblockStore,
>(
    storage: &S,
    partition: &IggyPartition<B, SB>,
    namespace: IggyNamespace,
) -> Result<(), PartitionRecoveryError> {
    clamp_offsets(storage, partition, namespace, None).await
}

async fn clamp_offsets<S: DurableStorage, B: MessageBus, SB: SuperblockStore>(
    storage: &S,
    partition: &IggyPartition<B, SB>,
    namespace: IggyNamespace,
    peer_end: Option<u64>,
) -> Result<(), PartitionRecoveryError> {
    // Its counters skipped the WAL replay, and its stored offsets guard the
    // install. See `clamp_consumer_offsets`.
    // A closed import can already hold positions from an empty retained log.
    // The durable fence establishes their exclusive end before clients resume.
    if partition.requires_state_transfer() || partition.imports_open() {
        return Ok(());
    }
    // The bound is the offset space this replica could have MINTED, not the data
    // it can still serve. A boot re-anchor leaves the append point a lease block
    // above the recovered chain, so on the restart after a crash that took
    // acked-but-unflushed messages, a position stored before that crash names a
    // real offset sitting under an empty chain -- confirmed to a client, and not
    // "past the log" the way a torn offset file is. Bounding it by the data head
    // instead walks a committed consumer position BACKWARD across the restart,
    // which is the silent re-read the reservation exists to prevent.
    // Both frontiers are one past an offset and read 0 while the partition has
    // minted nothing, which leaves no valid stored offset, 0 included. A rewind
    // of a shadow's peer log to an origin recovery's successor lowers its end
    // on every replica and keeps the offsets committed above it on each, so
    // they stay up to the end before the rewind.
    let offset_frontier = peer_end.unwrap_or_else(|| {
        partition.offset_space_with_peer_manifest().max(
            partition
                .import_fence()
                .map_or(0, |fence| fence.target.next_offset),
        )
    });
    let offset_space_end =
        peer_end.unwrap_or_else(|| offset_frontier.max(partition.mint_frontier()));
    // The target is the committed frontier, which boot restores at the WAL
    // checkpoint, not the replayed tail above it: a view change can still cut
    // that tail, and an offset left above the log makes its consumer skip.
    // Lowering re-delivers at most the messages since that checkpoint and
    // never skips one.
    let last_offset = offset_frontier.checked_sub(1);
    // Collected first, so no map guard is held across the file writes.
    let past_space: Vec<ConsumerOffset> = {
        let consumers = partition.consumer_offsets.borrow();
        let groups = partition.consumer_group_offsets.borrow();
        consumers
            .values()
            .chain(groups.values())
            .filter(|offset| offset.offset.load(Ordering::Relaxed) >= offset_space_end)
            .cloned()
            .collect()
    };
    if !past_space.is_empty() {
        // A crash can persist an offset ahead of the data that survives it (offsets
        // are stored eagerly, messages flush later). Left there, its consumer skips
        // the messages that take those offsets next. One line for the partition:
        // every consumer can stand past a lost tail.
        warn!(
            stream_id = namespace.stream_id(),
            topic_id = namespace.topic_id(),
            partition_id = namespace.partition_id(),
            offsets = past_space.len(),
            ?last_offset,
            "recovered offsets ahead of partition data; clamping each to the last offset, or \
             removing it when the partition holds none"
        );
    }
    let clamp_error =
        |kind: ConsumerKind, path: &str, source| PartitionRecoveryError::ConsumerOffsetClamp {
            consumer_kind: kind.as_str(),
            stream_id: namespace.stream_id(),
            topic_id: namespace.topic_id(),
            partition_id: namespace.partition_id(),
            path: path.to_owned(),
            source: Box::new(source),
        };
    let mut changed_files: [Option<&str>; ConsumerKind::COUNT] = [None; ConsumerKind::COUNT];
    // Each clamp persists its own file. In series, a partition whose consumers
    // all stood at the lost tail delays boot by one file sync per consumer.
    for batch in past_space.chunks(OFFSET_PERSIST_CONCURRENCY) {
        let clamps = batch.iter().map(|offset| async move {
            let clamped =
                clamp_recovered_offset(storage, partition, namespace, offset, last_offset).await;
            (offset, clamped)
        });
        for (offset, clamped) in futures::future::join_all(clamps).await {
            clamped.map_err(|source| clamp_error(offset.kind, &offset.path, source))?;
            changed_files[offset.kind.index()] = Some(&offset.path);
        }
    }
    for (kind, changed_file) in ConsumerKind::ALL.into_iter().zip(changed_files) {
        let Some(changed_file) = changed_file else {
            continue;
        };
        // A changed file is durable only once its directory is synced.
        let directory = partition
            .consumer_offsets_dir(kind)
            .ok_or_else(|| clamp_error(kind, changed_file, IggyError::CannotSyncFile))?;
        storage
            .sync_directory(Path::new(directory))
            .await
            .map_err(|_| clamp_error(kind, directory, IggyError::CannotSyncFile))?;
    }
    Ok(())
}

/// Rewrite the file of one recovered offset past the offset space to `last_offset`, or remove
/// it when there is none, then publish the result.
async fn clamp_recovered_offset<S: DurableStorage, B: MessageBus, SB: SuperblockStore>(
    storage: &S,
    partition: &IggyPartition<B, SB>,
    namespace: IggyNamespace,
    offset: &ConsumerOffset,
    last_offset: Option<u64>,
) -> Result<(), IggyError> {
    debug!(
        stream_id = namespace.stream_id(),
        topic_id = namespace.topic_id(),
        partition_id = namespace.partition_id(),
        kind = %offset.kind,
        consumer_id = offset.consumer_id,
        recovered_offset = offset.offset.load(Ordering::Relaxed),
        ?last_offset,
        "clamping a recovered offset ahead of partition data"
    );
    // A descriptor cached by a replayed store would keep writing the replaced inode.
    partition.retire_consumer_offset_file(&offset.path);
    let Some(last_offset) = last_offset else {
        let _: bool = delete_persisted_offset_with_storage(storage, &offset.path).await?;
        partition.forget_recovered_consumer_offset(offset.kind, offset.consumer_id);
        return Ok(());
    };
    persist_offset_with_storage(storage, &offset.path, last_offset, true).await?;
    partition.publish_persisted_offset(
        offset.kind,
        offset.consumer_id,
        last_offset,
        LinkGeneration::NONE,
        offset.path.clone(),
    );
    Ok(())
}

/// Provision an initial segment + writers for a partition that has none.
///
/// With WAL-owned messages, restore the deterministic empty tail when the
/// recovered last segment already reached its size limit.
///
/// An empty chain starts at `wal_checkpoint_next_offset` when boot found a WAL
/// checkpoint, and at the recovered frontier otherwise.
///
/// # Errors
///
/// Returns [`PartitionRecoveryError::Iggy`] on segment-storage creation
/// failure or writer initialisation failure.
pub async fn ensure_initial_segment<B: MessageBus, SB: SuperblockStore>(
    partition: &mut IggyPartition<B, SB>,
    config: &PartitionsConfig,
    namespace: IggyNamespace,
    wal_owned_messages: bool,
    wal_checkpoint_next_offset: Option<u64>,
) -> Result<(), PartitionRecoveryError> {
    ensure_initial_segment_with_storage(
        &partition.storage(),
        partition,
        config,
        namespace,
        wal_owned_messages,
        wal_checkpoint_next_offset,
    )
    .await
}

/// Prepare the first writers before the WAL worker starts.
///
/// # Errors
/// As for the partition's initial segment open.
pub async fn ensure_initial_segment_with_storage<B: MessageBus, SB: SuperblockStore>(
    backend: &crate::WalStorage,
    partition: &mut IggyPartition<B, SB>,
    config: &PartitionsConfig,
    namespace: IggyNamespace,
    wal_owned_messages: bool,
    wal_checkpoint_next_offset: Option<u64>,
) -> Result<(), PartitionRecoveryError> {
    if partition.log.has_segments() {
        if wal_owned_messages
            && partition.log.active_segment().size >= partition.log.active_segment().max_size
        {
            partition.rotate_segment(config).await?;
        }
        ensure_recovered_retained_front(backend, partition, namespace).await?;
        return Ok(());
    }
    // A simulator copy has no legacy segment writer, even before its first checkpoint.
    #[cfg(feature = "simulator")]
    let wal_owned_messages =
        wal_owned_messages || matches!(backend, crate::WalStorage::Injected(_));
    let stream_id = namespace.stream_id();
    let topic_id = namespace.topic_id();
    let partition_id = namespace.partition_id();

    // Start at the WAL checkpoint cursor when present, else the restored
    // frontier, rather than 0. A reservation claim can record a frontier above
    // the cursor while the journal's replayed tail still starts at the cursor,
    // so after retention or `delete_segments` removes the segment that the
    // cursor ends, planting at the frontier fails the first commit's prefix
    // check. Without a checkpoint, a crash inside an install's swap window can
    // leave an empty chain with recorded frontier N. A segment named 0 would
    // take the first append's `base_offset = N`,
    // `rposition(|s| s.start_offset <= offset)` would route every poll for
    // `0..N-1` into it, the next boot would make that shape durable, and this
    // replica would offer peers a segment claiming `[0..N]`.
    let start_offset = wal_checkpoint_next_offset.unwrap_or_else(|| partition.mint_frontier());
    let messages_path = config.get_messages_path(stream_id, topic_id, partition_id, start_offset);
    let index_path = config.get_index_path(stream_id, topic_id, partition_id, start_offset);
    let runtime = partition.runtime_options();
    let segment_size = runtime.effective_segment_size();
    let persisted = runtime.durability.is_persisted();
    let preallocate_segments = runtime
        .preallocate_segments
        .unwrap_or(iggy_common::DEFAULT_PREALLOCATE_SEGMENTS);
    // Recreate stale indexes, but preserve any physical tail retained by the WAL.
    let storage = if wal_owned_messages {
        wal_segment_storage(
            backend,
            &messages_path,
            &index_path,
            0,
            false,
            preallocate_segments.then_some(segment_size.as_bytes_u64()),
        )
        .await
    } else {
        SegmentStorage::new(&messages_path, &index_path, 0, 0, false).await
    }
    .inspect_err(|source| {
        error!(stream_id, topic_id, partition_id, error = %source, "failed to create initial segment storage");
    })?;
    if !wal_owned_messages && config.disk_io == DiskIo::Direct && preallocate_segments {
        reserve_direct_segment(backend, &messages_path, segment_size.as_bytes_u64()).await?;
    }
    // Share the storage's size counters: they are the write cursors. A private
    // counter would let the append position diverge from the segment
    // bookkeeping that index entries and poll bounds rely on.
    let messages_size_counter = storage.messages_size.clone().unwrap_or_default();
    let index_size_counter = storage.index_size.clone().unwrap_or_default();
    let messages_writer = if wal_owned_messages || config.disk_io == DiskIo::Direct {
        None
    } else {
        Some(Rc::new(
            MessagesWriter::new(
                &messages_path,
                messages_size_counter,
                persisted,
                false,
                preallocate_segments.then_some(segment_size),
            )
            .await
            .inspect_err(|source| {
                error!(
                    stream_id,
                    topic_id,
                    partition_id,
                    path = %messages_path,
                    error = %source,
                    "failed to initialize initial messages writer"
                );
            })?,
        ))
    };
    let index_writer = open_initial_index_writer(
        backend,
        namespace,
        &index_path,
        index_size_counter,
        persisted,
    )
    .await?;
    let fallback_dir = messages_writer.as_ref().and_then(|_| {
        Path::new(&messages_path)
            .parent()
            .map(|dir| dir.to_string_lossy().into_owned())
    });
    ensure_initial_retained_front(backend, partition, namespace, start_offset, fallback_dir)
        .await?;
    partition.log.add_persisted_segment(
        Segment::new(start_offset, segment_size),
        storage,
        messages_writer,
        Some(index_writer),
    );
    partition.stats.increment_segments_count(1);

    Ok(())
}

async fn open_initial_index_writer(
    backend: &crate::WalStorage,
    namespace: IggyNamespace,
    index_path: &str,
    index_size_counter: Rc<AtomicU64>,
    persisted: bool,
) -> Result<Rc<IggyIndexWriter>, PartitionRecoveryError> {
    let writer = IggyIndexWriter::new_with_storage(
        backend,
        index_path,
        index_size_counter,
        persisted,
        false,
    )
    .await
    .inspect_err(|source| {
        error!(
            stream_id = namespace.stream_id(),
            topic_id = namespace.topic_id(),
            partition_id = namespace.partition_id(),
            path = %index_path,
            error = %source,
            "failed to initialize initial sparse index writer"
        );
    })?;
    Ok(Rc::new(writer))
}

async fn ensure_initial_retained_front<B: MessageBus, SB: SuperblockStore>(
    backend: &crate::WalStorage,
    partition: &IggyPartition<B, SB>,
    namespace: IggyNamespace,
    start_offset: u64,
    fallback_dir: Option<String>,
) -> Result<(), PartitionRecoveryError> {
    if !partition.tracks_retained_front() {
        return Ok(());
    }
    let Some(dir) = partition.partition_dir().or(fallback_dir) else {
        return Ok(());
    };
    let front = RetainedFront {
        group: namespace.inner(),
        incarnation: partition.created_revision(),
        first_offset: start_offset,
    };
    front
        .ensure_initial_with_storage(backend, &dir)
        .await
        .map_err(|source| {
            error!(
                stream_id = namespace.stream_id(),
                topic_id = namespace.topic_id(),
                partition_id = namespace.partition_id(),
                partition_dir = %dir,
                error = %source,
                "failed to persist initial retained front"
            );
            IggyError::CannotSyncFile.into()
        })
}

async fn ensure_recovered_retained_front<B: MessageBus, SB: SuperblockStore>(
    backend: &crate::WalStorage,
    partition: &IggyPartition<B, SB>,
    namespace: IggyNamespace,
) -> Result<(), PartitionRecoveryError> {
    if !partition.tracks_retained_front() || partition.requires_state_transfer() {
        return Ok(());
    }
    let Some(dir) = partition.partition_dir() else {
        return Ok(());
    };
    let Some(first_offset) = partition
        .log
        .segments()
        .first()
        .map(|segment| segment.start_offset)
    else {
        return Ok(());
    };
    let front = RetainedFront {
        group: namespace.inner(),
        incarnation: partition.created_revision(),
        first_offset,
    };
    let existing = RetainedFront::read_with_storage(backend, &dir)
        .await
        .map_err(|source| {
            error!(
                stream_id = namespace.stream_id(),
                topic_id = namespace.topic_id(),
                partition_id = namespace.partition_id(),
                partition_dir = %dir,
                error = %source,
                "failed to read retained front during writable boot"
            );
            IggyError::CannotReadFile
        })?;
    if existing.is_some_and(|existing| front.same_partition(existing)) {
        backend
            .sync_directory(Path::new(&dir))
            .await
            .map_err(|source| {
                error!(
                    stream_id = namespace.stream_id(),
                    topic_id = namespace.topic_id(),
                    partition_id = namespace.partition_id(),
                    partition_dir = %dir,
                    error = %source,
                    "failed to sync existing retained front"
                );
                IggyError::CannotSyncFile
            })?;
        return Ok(());
    }
    let verified = if first_offset == 0
        || partition
            .committed_truncation()
            .is_some_and(|watermark| watermark.saturating_add(1) >= first_offset)
    {
        true
    } else {
        LocalExpiry::read_with_storage(backend, &dir)
            .await
            .map_err(|source| {
                error!(
                    stream_id = namespace.stream_id(),
                    topic_id = namespace.topic_id(),
                    partition_id = namespace.partition_id(),
                    partition_dir = %dir,
                    error = %source,
                    "failed to read local expiry while verifying retained front baseline"
                );
                IggyError::CannotReadFile
            })?
            .is_some_and(|expiry| {
                expiry.group == namespace.inner()
                    && expiry.incarnation == partition.created_revision()
                    && expiry.start == 0
                    && expiry.through.saturating_add(1) >= first_offset
            })
    };
    if !verified {
        return Ok(());
    }
    front
        .replace_and_sync_with_storage(backend, &dir)
        .await
        .map_err(|source| {
            error!(
                stream_id = namespace.stream_id(),
                topic_id = namespace.topic_id(),
                partition_id = namespace.partition_id(),
                partition_dir = %dir,
                first_offset,
                error = %source,
                "failed to persist verified retained front baseline"
            );
            IggyError::CannotSyncFile.into()
        })
}

pub async fn wal_segment_storage(
    storage: &crate::WalStorage,
    messages_path: &str,
    index_path: &str,
    indexes_size: u64,
    file_exists: bool,
    preallocate_size: Option<u64>,
) -> Result<SegmentStorage, IggyError> {
    let path = Path::new(messages_path);
    if file_exists && preallocate_size.is_none() {
        let _: crate::WalFile = storage
            .open_data(path, OpenMode::Read)
            .await
            .note_descriptor_exhaustion(|| format!("opening {messages_path}"))
            .map_err(|_| IggyError::CannotReadFile)?;
    } else {
        let mode = if file_exists {
            OpenMode::ReadWrite
        } else {
            OpenMode::CreateOrOpen
        };
        let file = storage
            .open_data(path, mode)
            .await
            .map_err(|_| IggyError::CannotCreateSegmentLogFile(messages_path.to_owned()))?;
        let reserve = if let Some(size) = preallocate_size
            && file
                .length()
                .await
                .map_err(|_| IggyError::CannotReadFileMetadata)?
                == 0
        {
            let _: u64 = file.preallocate(path, size).await;
            true
        } else {
            false
        };
        if !file_exists || reserve {
            file.sync_all()
                .await
                .map_err(|_| IggyError::CannotSyncFile)?;
        }
    }
    let mode = if file_exists {
        OpenMode::CreateOrOpen
    } else {
        OpenMode::Create
    };
    let index = storage
        .open(Path::new(index_path), mode)
        .await
        .map_err(|_| IggyError::CannotReadFile)?;
    if file_exists {
        let actual = index
            .length()
            .await
            .map_err(|_| IggyError::CannotReadFileMetadata)?;
        if actual != indexes_size {
            return Err(IggyError::SegmentSizeMismatchAtOpen(actual, indexes_size));
        }
        index
            .sync_all()
            .await
            .map_err(|_| IggyError::CannotWriteToFile)?;
    }
    Ok(SegmentStorage::from_wal_paths(
        messages_path,
        index_path,
        indexes_size,
    ))
}

// Before the first checkpoint the WAL has no handle for an empty segment,
// and direct mode skips the buffered writer that normally reserves its space.
async fn reserve_direct_segment(
    storage: &crate::WalStorage,
    path: &str,
    size: u64,
) -> Result<(), IggyError> {
    let file = storage
        .open_data(Path::new(path), OpenMode::WriteOnly)
        .await
        .note_descriptor_exhaustion(|| format!("opening {path}"))
        .map_err(|source| {
            error!(path, error = %source, "failed to open segment for preallocation");
            IggyError::CannotWriteToFile
        })?;
    let _: u64 = file.preallocate(Path::new(path), size).await;
    Ok(())
}

/// Recursive delete of partition root. Idempotent: `NotFound` is treated
/// as success so a prior crashed pass cannot arm perpetual backoff.
///
/// Moves the partition root to a sibling `<partition>.removing` directory and
/// syncs its parent before unlinking any inner file, so a delete cut short by
/// a crash never leaves a half-deleted copy visible at the live path.
///
/// # Errors
///
/// [`IggyError::CannotDeletePartitionDirectory`] on any non-`NotFound`
/// OS error.
pub async fn delete_partitions_from_disk(
    stream_id: usize,
    topic_id: usize,
    partition_id: usize,
    config: &PartitionsConfig,
) -> Result<(), IggyError> {
    let partition_path = config.get_partition_path(stream_id, topic_id, partition_id);
    match remove_partition_dir(&partition_path).await {
        Ok(()) => {
            tracing::info!(
                stream_id,
                topic_id,
                partition_id,
                path = %partition_path,
                "deleted partition directory"
            );
            Ok(())
        }
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
            tracing::debug!(
                stream_id,
                topic_id,
                partition_id,
                path = %partition_path,
                "partition directory already absent"
            );
            Ok(())
        }
        Err(source) => {
            error!(
                stream_id,
                topic_id,
                partition_id,
                path = %partition_path,
                error = %source,
                "failed to delete partition directory"
            );
            // Variant format: {0}=partition_id, {1}=stream_id, {2}=topic_id.
            Err(IggyError::CannotDeletePartitionDirectory(
                partition_id,
                stream_id,
                topic_id,
            ))
        }
    }
}

/// Remove a partition directory so an interrupted delete can never leave a
/// half-deleted copy visible at `partition_path`.
///
/// Renames `partition_path` to a sibling `.removing` directory and syncs the
/// parent before unlinking any inner entry, so a crash mid-delete leaves the
/// live path absent.
///
/// # Errors
/// Returns [`std::io::ErrorKind::NotFound`] when `partition_path` is already
/// absent (after finishing any leftover `.removing` sibling and syncing the
/// nearest surviving ancestor), or the first underlying filesystem error.
pub async fn remove_partition_dir_with_storage<S: DurableStorage>(
    storage: &S,
    partition_path: &str,
) -> std::io::Result<()> {
    remove_partition_dir_inner(storage, partition_path, |dir| {
        Box::pin(async move { storage.remove_tree(&dir).await })
    })
    .await
}

async fn remove_partition_dir(partition_path: &str) -> std::io::Result<()> {
    let storage = DiskStorage::default();
    remove_partition_dir_inner(&storage, partition_path, |dir| {
        Box::pin(async move { remove_dir_all(&dir).await })
    })
    .await
}

async fn remove_partition_dir_inner<'a, S, F>(
    storage: &'a S,
    partition_path: &str,
    remove_staged: F,
) -> std::io::Result<()>
where
    S: DurableStorage,
    F: Fn(
        std::path::PathBuf,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = std::io::Result<()>> + 'a>>,
{
    let directory = Path::new(partition_path);
    let removing = removing_partition_dir(partition_path);

    if storage.exists(directory).await? {
        if storage.exists(&removing).await? {
            // A prior pass may have renamed a directory into `.removing`
            // without syncing the parent. Flush the parent before unlinking.
            sync_nearest_ancestor(storage, &removing).await?;
            remove_staged(removing.clone()).await?;
            sync_nearest_ancestor(storage, &removing).await?;
        }
        storage.rename(directory, &removing).await?;
        // Make the live directory's disappearance durable before unlinking any
        // segment or WAL file inside it.
        sync_nearest_ancestor(storage, directory).await?;
        remove_staged(removing).await?;
        sync_nearest_ancestor(storage, directory).await?;
        Ok(())
    } else {
        if storage.exists(&removing).await? {
            // Retry after a failed parent sync must make the rename durable
            // before unlinking files inside `.removing`, or a crash can
            // expose a partially deleted live partition.
            sync_nearest_ancestor(storage, &removing).await?;
            remove_staged(removing).await?;
        }
        sync_nearest_ancestor(storage, directory).await?;
        Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("partition directory {partition_path} not found"),
        ))
    }
}

/// Remove any leftover `<partition_path>.removing` sibling from a crashed
/// delete, syncing the parent before unlinking so the prior rename is durable.
///
/// # Errors
/// Returns the first underlying filesystem error if the leftover sibling
/// cannot be synced or removed.
pub async fn sweep_removing_partition_dir_with_storage<S: DurableStorage>(
    storage: &S,
    partition_path: &str,
) -> std::io::Result<()> {
    let removing = removing_partition_dir(partition_path);
    if !storage.exists(&removing).await? {
        return Ok(());
    }
    sync_nearest_ancestor(storage, &removing).await?;
    storage.remove_tree(&removing).await?;
    sync_nearest_ancestor(storage, &removing).await
}

fn removing_partition_dir(partition_path: &str) -> std::path::PathBuf {
    std::path::PathBuf::from(format!("{partition_path}.removing"))
}

async fn sync_nearest_ancestor<S: DurableStorage>(
    storage: &S,
    directory: &Path,
) -> std::io::Result<()> {
    let current_directory = Path::new(".");
    let mut parent = directory
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(current_directory);
    loop {
        match storage.sync_directory(parent).await {
            Ok(()) => return Ok(()),
            Err(error)
                if error.kind() == std::io::ErrorKind::NotFound && parent != current_directory =>
            {
                parent = parent
                    .parent()
                    .filter(|parent| !parent.as_os_str().is_empty())
                    .unwrap_or(current_directory);
            }
            Err(error) => return Err(error),
        }
    }
}

/// Reopen writers over a recovered segment chain.
///
/// Takes no `&PartitionsConfig`: every knob it needs is the partition's own
/// resolved topic option now, which is the whole point of the per-topic move.
///
/// # Errors
///
/// [`PartitionRecoveryError::Refused`] with
/// [`PartitionRecoveryRefusal::StorageSizeMismatch`] when a messages or index
/// writer reopened over the recovered bounds finds that the file length
/// diverged from them. Every other reopen failure is transient I/O, returned
/// as [`PartitionRecoveryError::Iggy`]. That includes a size mismatch on a
/// WAL-owned tail, which reopens only its index writer.
pub async fn hydrate_partition_log<B: MessageBus>(
    partition: &mut IggyPartition<B>,
    partition_dir: &str,
    stream_id: usize,
    topic_id: usize,
    partition_id: usize,
    recovered: RecoveredLog,
) -> Result<(), PartitionRecoveryError> {
    let namespace = IggyNamespace::try_new(stream_id, topic_id, partition_id)
        .ok_or(IggyError::CannotReadPartitions)?;
    hydrate_partition_log_with_storage(
        &partition.storage(),
        partition,
        partition_dir,
        namespace,
        recovered,
    )
    .await
}

/// Reopen writers on the filesystem used to recover the segment chain.
///
/// # Errors
/// Returns the reopen failures of [`hydrate_partition_log`].
pub async fn hydrate_partition_log_with_storage<B: MessageBus, SB: SuperblockStore>(
    backend: &crate::WalStorage,
    partition: &mut IggyPartition<B, SB>,
    partition_dir: &str,
    namespace: IggyNamespace,
    recovered: RecoveredLog,
) -> Result<(), PartitionRecoveryError> {
    // The partition's own resolved knobs, not the shard-wide config: a topic
    // created with `persisted` or a per-topic `segment_size` must get them
    // on the writers reopened over its recovered chain too, or a restart would
    // silently drop back to the node defaults.
    let runtime = partition.runtime_options();
    let persisted = runtime.durability.is_persisted();
    let segment_size = runtime.effective_segment_size();
    let preallocate_segments = runtime
        .preallocate_segments
        .unwrap_or(iggy_common::DEFAULT_PREALLOCATE_SEGMENTS);
    add_recovered_log(partition, partition_dir, recovered)?;

    let Some(active_index) = partition.log.segments().len().checked_sub(1) else {
        return Ok(());
    };
    let storage = &partition.log.storages()[active_index];
    #[cfg(feature = "simulator")]
    if matches!(backend, crate::WalStorage::Injected(_)) && storage.messages_size.is_some() {
        return Err(IggyError::CannotReadPartitions.into());
    }
    if partition.disk_io() == DiskIo::Direct
        && storage.messages_size.is_some()
        && preallocate_segments
        && let Some(reader) = storage.messages_reader.as_ref()
    {
        reserve_direct_segment(backend, &reader.path(), segment_size.as_bytes_u64()).await?;
    }

    let (Some(index_reader), Some(index_size)) = (&storage.index_reader, &storage.index_size)
    else {
        return Ok(());
    };
    let index_path = index_reader.path();
    // The storage counters are the append cursors shared with poll readers.
    let index_size = Rc::clone(index_size);
    let start_offset = partition.log.segments()[active_index].start_offset;
    let reopen_error = |path: &str, writer: &str, source| {
        error!(
            stream_id = namespace.stream_id(),
            topic_id = namespace.topic_id(),
            partition_id = namespace.partition_id(),
            path,
            error = %source,
            "failed to initialize persisted {writer} writer"
        );
        hydrate_reopen_error(source, partition_dir, namespace, start_offset)
    };
    let wal_owned = storage.messages_size.is_none() || partition.disk_io() == DiskIo::Direct;
    if !wal_owned {
        let (Some(reader), Some(size)) = (&storage.messages_reader, &storage.messages_size) else {
            return Ok(());
        };
        let path = reader.path();
        let writer = MessagesWriter::new(
            &path,
            Rc::clone(size),
            persisted,
            true,
            preallocate_segments.then_some(segment_size),
        )
        .await
        .map_err(|source| reopen_error(&path, "messages", source))?;
        partition.log.messages_writers_mut()[active_index] = Some(Rc::new(writer));
    }
    let writer =
        IggyIndexWriter::new_with_storage(backend, &index_path, index_size, persisted, true).await;
    let writer = if wal_owned {
        writer?
    } else {
        writer.map_err(|source| reopen_error(&index_path, "sparse index", source))?
    };
    partition.log.index_writers_mut()[active_index] = Some(Rc::new(writer));
    Ok(())
}

/// Add the recovered segments, and keep the chain boot recovered beside them,
/// refusing one that names another partition or incarnation.
fn add_recovered_log<B: MessageBus, SB: SuperblockStore>(
    partition: &mut IggyPartition<B, SB>,
    partition_dir: &str,
    recovered: RecoveredLog,
) -> Result<(), PartitionRecoveryError> {
    for RecoveredSegment { segment, storage } in recovered.segments {
        partition
            .log
            .add_persisted_segment(segment, storage, None, None);
    }
    let Some(chain) = &recovered.chain else {
        return Ok(());
    };
    let namespace = partition.namespace();
    let (stream_id, topic_id, partition_id) = (
        namespace.stream_id(),
        namespace.topic_id(),
        namespace.partition_id(),
    );
    partition
        .adopt_segment_chain(chain)
        .map_err(|error| match error {
            ChainError::Prefix { recorded } => PartitionRecoveryError::Refused {
                dir: PathBuf::from(partition_dir),
                stream_id,
                topic_id,
                partition_id,
                reason: PartitionRecoveryRefusal::ForeignChain { recorded },
            },
            other @ (ChainError::Io(_)
            | ChainError::Header
            | ChainError::Record { .. }
            | ChainError::NoDirectory) => {
                error!(stream_id, topic_id, partition_id, error = %other, "failed to keep the recovered segment chain");
                IggyError::CannotReadPartitions.into()
            }
        })
}

async fn load_partition_offsets<T>(
    storage: &impl DurableStorage,
    namespace: IggyNamespace,
    path: &str,
    kind: ConsumerKind,
    scan: impl Future<Output = Result<RecoveredOffsets<T>, IggyError>>,
) -> Result<RecoveredOffsets<T>, PartitionRecoveryError> {
    let directory = Path::new(path);
    let load_error = |source| PartitionRecoveryError::ConsumerOffsetsLoad {
        consumer_kind: kind.as_str(),
        stream_id: namespace.stream_id(),
        topic_id: namespace.topic_id(),
        partition_id: namespace.partition_id(),
        path: path.to_owned(),
        source: Box::new(source),
    };
    let exists = storage
        .exists_following_links(directory)
        .await
        .map_err(|error| {
            warn!(path, %error, "failed to check offset directory");
            load_error(IggyError::CannotReadConsumerOffsets(path.to_owned()))
        })?;
    if exists {
        match scan.await {
            Ok(offsets) => return Ok(offsets),
            Err(IggyError::CannotReadConsumerOffsets(_))
                if matches!(storage.exists_following_links(directory).await, Ok(false)) => {}
            Err(source) => return Err(load_error(source)),
        }
    }
    // Power loss can remove an empty kind directory before the first checkpoint.
    // That checkpoint syncs every kind and its parent, even without any stores.
    create_offset_directory(storage, namespace, path).await?;
    Ok(RecoveredOffsets::default())
}

async fn create_offset_directory(
    storage: &impl DurableStorage,
    namespace: IggyNamespace,
    path: &str,
) -> Result<(), PartitionRecoveryError> {
    storage
        .create_directories(Path::new(path))
        .await
        .map_err(|source| PartitionRecoveryError::CreateOffsetsDirectory {
            stream_id: namespace.stream_id(),
            topic_id: namespace.topic_id(),
            partition_id: namespace.partition_id(),
            path: path.to_owned(),
            source,
        })
}

/// Routes a hydrate-reopen writer failure. The seed-vs-stat divergence guard
/// (`SegmentSizeMismatchAtOpen`) is a post-condition assertion on recovery's
/// own truncation: pass C truncates every file to its recovered size before
/// storage and writers reopen it, so the guard can only fire if the
/// filesystem lied about a length or a change broke that truncate-then-open
/// contract. Kept as defense-in-depth and routed as a structural refusal
/// because a retried boot cannot help. Every other failure here (open, stat,
/// sync) is transient I/O and stays node-fatal: a retried boot can still
/// serve the partition, while fencing would quarantine healthy data (and at
/// `replica_count = 1` tombstone the partition outright).
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "only `SegmentSizeMismatchAtOpen` of `IggyError` refuses the partition, and every \
              other error passes on as it is"
)]
fn hydrate_reopen_error(
    source: IggyError,
    partition_dir: &str,
    namespace: IggyNamespace,
    start_offset: u64,
) -> PartitionRecoveryError {
    match source {
        IggyError::SegmentSizeMismatchAtOpen(on_disk_bytes, expected_bytes) => {
            PartitionRecoveryError::Refused {
                dir: PathBuf::from(partition_dir),
                stream_id: namespace.stream_id(),
                topic_id: namespace.topic_id(),
                partition_id: namespace.partition_id(),
                reason: PartitionRecoveryRefusal::StorageSizeMismatch {
                    start_offset,
                    on_disk_bytes,
                    expected_bytes,
                },
            }
        }
        transient => transient.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use journal::read_only_storage::ReadOnlyStorage;
    use std::fs::Permissions;
    use std::os::unix::fs::PermissionsExt;

    #[compio::test]
    async fn given_a_replaced_revision_when_recovering_should_use_the_wal_filesystem() {
        const OLD_REVISION: u64 = 3;
        const NEW_REVISION: u64 = 7;
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().to_str().unwrap();
        write_created_revision(directory, OLD_REVISION)
            .await
            .unwrap();
        let storage = ReadOnlyStorage::new(root.path()).unwrap();

        write_revision_record_with_storage(
            &storage,
            directory,
            CREATED_REVISION_FILE,
            NEW_REVISION,
        )
        .await
        .unwrap();

        assert_eq!(
            read_revision_record_with_storage(&storage, directory, CREATED_REVISION_FILE)
                .await
                .unwrap(),
            Some(RevisionRecord {
                revision: NEW_REVISION,
                checked: true,
            })
        );
        assert_eq!(
            read_created_revision(directory).await.unwrap(),
            Some(OLD_REVISION)
        );
    }

    #[compio::test]
    async fn revision_record_rename_failure_removes_the_temporary_file() {
        const CREATED_REVISION: u64 = 7;
        let root = tempfile::tempdir().unwrap();
        let record = root.path().join(CREATED_REVISION_FILE);
        let temporary = root.path().join(format!("{CREATED_REVISION_FILE}.tmp"));
        std::fs::create_dir(&record).unwrap();

        let error = write_created_revision(root.path().to_str().unwrap(), CREATED_REVISION)
            .await
            .unwrap_err();

        assert_eq!(error.kind(), std::io::ErrorKind::IsADirectory);
        assert!(
            record.is_dir(),
            "the failed rename must preserve its destination"
        );
        assert!(
            !temporary.exists(),
            "the failed rename must clean up its temporary file"
        );
    }

    #[compio::test]
    async fn given_a_flipped_bit_in_a_revision_record_when_reading_should_refuse_it() {
        const CREATED_REVISION: u64 = 3;
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().to_str().unwrap();
        write_created_revision(directory, CREATED_REVISION)
            .await
            .unwrap();
        let record = root.path().join(CREATED_REVISION_FILE);
        let mut bytes = std::fs::read(&record).unwrap();
        bytes[0] ^= 0b10;
        std::fs::write(&record, bytes).unwrap();

        let error = read_created_revision(directory).await.unwrap_err();

        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    }

    #[compio::test]
    async fn given_a_revision_record_without_a_checksum_when_reading_should_load_it() {
        const CREATED_REVISION: u64 = 3;
        let root = tempfile::tempdir().unwrap();
        std::fs::write(
            root.path().join(CREATED_REVISION_FILE),
            CREATED_REVISION.to_le_bytes(),
        )
        .unwrap();

        let record = read_revision_record(root.path().to_str().unwrap(), CREATED_REVISION_FILE)
            .await
            .unwrap();

        assert_eq!(
            record,
            Some(RevisionRecord {
                revision: CREATED_REVISION,
                checked: false,
            })
        );
    }

    #[compio::test]
    async fn removing_a_partition_dir_requires_syncing_its_parent() {
        const CREATED_REVISION: u64 = 7;
        const NO_PARENT_READ: u32 = 0o300;
        let root = tempfile::tempdir().unwrap();
        let partition_dir = root.path().join("0");
        std::fs::create_dir(&partition_dir).unwrap();
        write_created_revision(partition_dir.to_str().unwrap(), CREATED_REVISION)
            .await
            .unwrap();
        let mode = std::fs::metadata(root.path()).unwrap().permissions().mode();
        std::fs::set_permissions(root.path(), Permissions::from_mode(NO_PARENT_READ)).unwrap();
        let parent_read_denied = std::fs::File::open(root.path()).is_err();

        let result = remove_partition_dir(partition_dir.to_str().unwrap()).await;
        let retry = remove_partition_dir(partition_dir.to_str().unwrap()).await;
        std::fs::set_permissions(root.path(), Permissions::from_mode(mode)).unwrap();
        // Root ignores the mode, so the parent sync cannot be made to fail.
        if !parent_read_denied {
            return;
        }

        assert!(!partition_dir.exists());
        assert_eq!(
            result.unwrap_err().kind(),
            std::io::ErrorKind::PermissionDenied,
            "a removed partition cannot be acknowledged before its parent sync succeeds"
        );
        assert_eq!(
            retry.unwrap_err().kind(),
            std::io::ErrorKind::PermissionDenied,
            "a retry must repeat the failed parent sync even when the partition is already absent"
        );
    }

    #[compio::test]
    async fn removing_a_partition_dir_takes_the_marker_with_every_other_entry() {
        const CREATED_REVISION: u64 = 7;
        let root = tempfile::tempdir().unwrap();
        let partition_dir = root.path().join("0");
        std::fs::create_dir_all(partition_dir.join("offsets")).unwrap();
        std::fs::write(partition_dir.join("offsets/1"), b"offset").unwrap();
        std::fs::write(partition_dir.join("00000000000000000000.log"), b"segment").unwrap();
        let moved_segment = root.path().join("moved.log");
        std::fs::write(&moved_segment, b"segment").unwrap();
        std::os::unix::fs::symlink(
            &moved_segment,
            partition_dir.join("00000000000000000001.log"),
        )
        .unwrap();
        let partition_dir = partition_dir.to_str().unwrap();
        write_created_revision(partition_dir, CREATED_REVISION)
            .await
            .unwrap();
        assert_eq!(
            read_created_revision(partition_dir).await.unwrap(),
            Some(CREATED_REVISION)
        );

        remove_partition_dir(partition_dir).await.unwrap();
        assert!(!Path::new(partition_dir).exists());
        assert!(
            moved_segment.exists(),
            "a symlink is unlinked, never followed"
        );
        assert_eq!(read_created_revision(partition_dir).await.unwrap(), None);
        assert_eq!(
            remove_partition_dir(partition_dir)
                .await
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::NotFound,
            "the caller maps a missing directory to an already finished delete"
        );
    }

    #[compio::test]
    async fn a_removal_cut_short_leaves_the_marker_in_place() {
        const CREATED_REVISION: u64 = 7;
        const NO_REMOVALS: u32 = 0o500;
        let root = tempfile::tempdir().unwrap();
        let partition_dir = root.path().join("0");
        let offsets = partition_dir.join("offsets");
        std::fs::create_dir_all(&offsets).unwrap();
        std::fs::write(offsets.join("1"), b"offset").unwrap();
        let segment = partition_dir.join("00000000000000000000.log");
        std::fs::write(&segment, b"segment").unwrap();
        let partition_dir = partition_dir.to_str().unwrap();
        write_created_revision(partition_dir, CREATED_REVISION)
            .await
            .unwrap();
        let mode = std::fs::metadata(&offsets).unwrap().permissions().mode();
        std::fs::set_permissions(&offsets, Permissions::from_mode(NO_REMOVALS)).unwrap();
        // Root ignores the mode, so nothing would cut the removal short.
        let blocked = std::fs::remove_file(offsets.join("1")).is_err();
        if !blocked {
            std::fs::set_permissions(&offsets, Permissions::from_mode(mode)).unwrap();
            return;
        }

        let result = remove_partition_dir(partition_dir).await;
        let removing = removing_partition_dir(partition_dir);
        let moved_offsets = removing.join("offsets");
        std::fs::set_permissions(&moved_offsets, Permissions::from_mode(mode)).unwrap();

        assert_eq!(
            result.unwrap_err().kind(),
            std::io::ErrorKind::PermissionDenied
        );
        assert!(
            !Path::new(partition_dir).exists(),
            "a delete cut short must already have moved the live directory aside"
        );
        assert_eq!(
            read_created_revision(partition_dir).await.unwrap(),
            None,
            "the loader must not observe a half-deleted copy at the live path"
        );
        assert!(removing.exists());
        assert_eq!(
            remove_partition_dir(partition_dir)
                .await
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::NotFound,
            "a retry sweeps the leftover .removing sibling and reports the live path gone"
        );
        assert!(!removing.exists());
    }
}
