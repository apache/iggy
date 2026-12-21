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

use crate::ids::{Digest, MessageOffset};
use crate::journal::{
    FRAME_HEADER_BYTES, LENGTH_BYTES, MAX_FRAME_BYTES, encode_frame, scan_frames,
};
use crate::migration::PARALLEL_PARTITIONS;
use crate::migration::export::{
    CatalogSide, ClusterLink, PartitionExport, Readback, TransferError, UserMapping,
    export_manifest, export_offsets, logical_root, read_catalog, readback, readback_partitions,
};
use crate::migration::records::{
    ChunkChain, ChunkMessage, ChunkVerdict, FinalManifest, FinalPartition, FinalTotals,
    GroupOffset, Manifest, MessageChunk, OffsetsRecord, OptionEntry, PartitionDescriptor,
    PartitionId, PartitionKey, RecordError, StreamId, TopicId, UserEntry,
};
use crate::migration::roots::RootBuilder;
use bytes::Bytes;
use futures_util::stream::{self, FuturesUnordered, StreamExt, TryStreamExt};
use iggy_binary_protocol::codes::MANAGE_CLUSTER_CODE;
use iggy_binary_protocol::requests::cluster::import_catalog::MAX_IMPORTED_USERS;
use iggy_binary_protocol::requests::cluster::import_partition::MAX_IMPORT_REQUEST_MESSAGES;
use iggy_binary_protocol::requests::cluster::{
    ImportPartitionResponse, ManageClusterRequest, WireClusterAction, WireImportCatalog,
    WireImportConsumerGroup, WireImportConsumerGroups, WireImportPartitionStep, WireImportStep,
    WireImportStream, WireImportTopic, WireImportUser, WireImportUsers, WireImportedBatches,
    WireImportedMessage, WireStoredOffset, WireStoredOffsets,
};
use iggy_binary_protocol::requests::topics::CreateTopicRequest;
use iggy_binary_protocol::requests::users::CreateUserRequest;
use iggy_binary_protocol::{
    WireDecode, WireEncode, WireIdentifier, WireName, WireOptions, WirePermissions,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, File};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// The most message bytes one import request carries.
pub const REQUEST_BYTES: usize = 1024 * 1024;
/// One default partition prepare queue of stored offsets.
pub const REQUEST_OFFSETS: usize = 32;
const ACTIVE_STATUS: u8 = 1;
const INACTIVE_STATUS: u8 = 2;

/// Installs the records of one manifest on the target while its import is
/// closed, resuming from the progress file after a restart.
#[derive(Debug)]
pub struct Importer<'l, 'c> {
    link: &'l ClusterLink<'c>,
    manifest: &'l Manifest,
    progress_path: PathBuf,
    chains: BTreeMap<PartitionKey, ChunkChain>,
    positions: ChunkPositions,
}

type ChunkPositions = BTreeMap<(PartitionKey, u64), u64>;

/// Bytes one partition adds to the write pause, measured before sealing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionWork {
    /// The partition.
    pub key: PartitionKey,
    /// Suffix bytes still to copy once the source seals.
    pub suffix_bytes: u64,
    /// Payload bytes the fenced readback verifies.
    pub readback_bytes: u64,
}

impl PartitionWork {
    /// Final readback of the copied prefix plus the suffix read, write and
    /// final readback.
    #[must_use]
    pub const fn pause_bytes(&self) -> u64 {
        self.readback_bytes
            .saturating_add(self.suffix_bytes.saturating_mul(3))
    }
}

const PROGRESS_VERSION: u8 = 1;
const CHECKPOINT_CHUNKS: u64 = 16;
const CATCH_UP_ROUNDS: usize = 4;

/// One partition prefix since its previous checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct ProgressEntry {
    version: u8,
    manifest: Digest,
    stream: u32,
    topic: u32,
    partition: u32,
    ordinal: u64,
    chunks: u64,
    first: u64,
    next_offset: u64,
    chunk: Digest,
    payload_bytes: u64,
    // Caller-supplied chunks require an independent source read at finish.
    message_root: Option<Digest>,
}

impl ProgressEntry {
    fn start(manifest: Digest, chain: &ChunkChain) -> Self {
        let key = chain.key();
        Self {
            version: PROGRESS_VERSION,
            manifest,
            stream: key.stream.0,
            topic: key.topic.0,
            partition: key.partition.0,
            ordinal: chain.next_ordinal(),
            chunks: 0,
            first: chain.next_offset().0,
            next_offset: chain.next_offset().0,
            chunk: chain.last_digest(),
            payload_bytes: 0,
            message_root: chain.message_root,
        }
    }

    fn extend(&mut self, chunk: &MessageChunk, root: Option<Digest>) -> Result<(), TransferError> {
        self.chunks += 1;
        self.next_offset = chunk.interval.next()?.0;
        self.chunk = chunk.digest();
        self.payload_bytes = self.payload_bytes.saturating_add(chunk.payload_bytes());
        self.message_root = root;
        Ok(())
    }

    fn snapshot(manifest: Digest, chain: &ChunkChain) -> Self {
        let (messages, payload_bytes) = chain.appended();
        Self {
            ordinal: 0,
            chunks: chain.next_ordinal(),
            first: chain.next_offset().0 - messages,
            payload_bytes,
            ..Self::start(manifest, chain)
        }
    }

    const fn key(&self) -> PartitionKey {
        PartitionKey {
            stream: StreamId(self.stream),
            topic: TopicId(self.topic),
            partition: PartitionId(self.partition),
        }
    }

    fn index(&self, positions: &mut ChunkPositions, position: u64) {
        if self.message_root.is_none() && self.chunks == 1 {
            let _: Option<u64> = positions.insert((self.key(), self.ordinal), position);
        }
    }

    fn apply(
        self,
        manifest: Digest,
        chains: &mut BTreeMap<PartitionKey, ChunkChain>,
        path: &Path,
    ) -> Result<(), TransferError> {
        if self.manifest != manifest {
            return Err(TransferError::ForeignProgress {
                path: path.to_owned(),
            });
        }
        let key = self.key();
        let chain = chains
            .get_mut(&key)
            .ok_or(TransferError::ForeignRecord { key })?;
        if self.version != PROGRESS_VERSION
            || self.ordinal != chain.next_ordinal()
            || self.first != chain.next_offset().0
            || self.next_offset <= self.first
            || self.chunks == 0
            || self.chunks > self.next_offset - self.first
            || self.ordinal.checked_add(self.chunks).is_none()
            || (chain.message_root.is_none() && self.message_root.is_some())
        {
            return Err(TransferError::CorruptProgress {
                path: path.to_owned(),
            });
        }
        chain.checkpoint(
            self.chunks,
            MessageOffset(self.next_offset),
            self.chunk,
            self.payload_bytes,
            self.message_root,
        );
        Ok(())
    }
}

impl<'l, 'c> Importer<'l, 'c> {
    /// An importer of `manifest` through `link`, resumed from
    /// `progress_path` when the file exists.
    ///
    /// # Errors
    /// [`TransferError::Progress`], [`TransferError::ProgressFormat`] and
    /// [`TransferError::ForeignProgress`] for a file that cannot be used,
    /// and what [`ChunkChain::new`] refuses.
    pub fn open(
        link: &'l ClusterLink<'c>,
        manifest: &'l Manifest,
        progress_path: PathBuf,
    ) -> Result<Self, TransferError> {
        let mut chains = Self::initial_chains(manifest)?;
        let positions = read_progress(&progress_path, manifest.digest, &mut chains)?;
        Ok(Self {
            link,
            manifest,
            progress_path,
            chains,
            positions,
        })
    }

    pub(crate) async fn resume(
        link: &'l ClusterLink<'c>,
        manifest: &'l Manifest,
        progress_path: PathBuf,
    ) -> Result<Self, TransferError> {
        let mut chains = Self::initial_chains(manifest)?;
        let digest = manifest.digest;
        let path = progress_path.clone();
        let (chains, positions) = tokio::task::spawn_blocking(move || {
            let positions = read_progress(&path, digest, &mut chains)?;
            Ok::<_, TransferError>((chains, positions))
        })
        .await
        .map_err(|error| TransferError::Progress {
            path: progress_path.clone(),
            source: std::io::Error::other(error),
        })??;
        Ok(Self {
            link,
            manifest,
            progress_path,
            chains,
            positions,
        })
    }

    fn initial_chains(
        manifest: &Manifest,
    ) -> Result<BTreeMap<PartitionKey, ChunkChain>, TransferError> {
        let mut chains = BTreeMap::new();
        for descriptor in &manifest.partitions {
            let _: Option<ChunkChain> = chains.insert(
                descriptor.key,
                ChunkChain::new(manifest.digest, descriptor)?,
            );
        }
        Ok(chains)
    }

    /// Install the catalog of the manifest: streams, topics, consumer groups,
    /// then users with the passwords of `mapping`. Each step is a no-op when
    /// it is installed already.
    ///
    /// # Errors
    /// [`TransferError::MissingPassword`] for a user the mapping does not
    /// name, and the refusal of a step.
    pub async fn install_catalog(&self, mapping: &UserMapping) -> Result<(), TransferError> {
        let catalog = &self.manifest.catalog;
        for stream in &catalog.streams {
            self.install(WireImportStep::Stream(WireImportStream {
                stream_id: stream.id.0,
                created_at_us: stream.created_at_us,
                name: wire_name(&stream.name)?,
                options: wire_options(&stream.options, true)?,
            }))
            .await?;
        }
        for stream in &catalog.streams {
            for topic in &stream.topics {
                self.install(WireImportStep::Topic(WireImportTopic {
                    topic_id: topic.id.0,
                    created_at_us: topic.created_at_us,
                    request: CreateTopicRequest {
                        stream_id: WireIdentifier::numeric(stream.id.0),
                        partitions_count: topic.partitions_count,
                        name: wire_name(&topic.name)?,
                        options: wire_options(&topic.options, true)?,
                    },
                    derived_options: wire_options(&topic.options, false)?,
                    deleted_up_to_offsets: (0..topic.partitions_count)
                        .map(|id| {
                            self.manifest
                                .descriptor(PartitionKey {
                                    stream: stream.id,
                                    topic: topic.id,
                                    partition: PartitionId(id),
                                })
                                .map(|descriptor| descriptor.deleted_up_to_offset)
                        })
                        .collect::<Result<_, _>>()?,
                    partitions: Vec::new(),
                }))
                .await?;
                let groups = topic
                    .consumer_groups
                    .iter()
                    .map(|group| {
                        Ok(WireImportConsumerGroup {
                            group_id: group.id.0,
                            name: wire_name(&group.name)?,
                        })
                    })
                    .collect::<Result<Vec<_>, TransferError>>()?;
                self.install(WireImportStep::ConsumerGroups(WireImportConsumerGroups {
                    stream_id: stream.id.0,
                    topic_id: topic.id.0,
                    next_consumer_group_id: topic.next_consumer_group_id,
                    groups,
                }))
                .await?;
            }
        }
        let passwords = mapping
            .values()
            .map(|user| (user.id, user.password.as_str()))
            .collect::<BTreeMap<_, _>>();
        for users in catalog.users.chunks(MAX_IMPORTED_USERS) {
            let users = users
                .iter()
                .map(|user| imported_user(user, &passwords))
                .collect::<Result<Vec<_>, TransferError>>()?;
            self.install(WireImportStep::Users(WireImportUsers { users }))
                .await?;
        }
        Ok(())
    }

    /// Append the messages of `chunk` at their source offsets, once its
    /// chain accepts it. A chunk the progress file holds appends nothing.
    ///
    /// # Errors
    /// What the chain refuses, the refusal of an import request and a
    /// progress file that cannot be written.
    pub async fn import_chunk(
        &mut self,
        chunk: &MessageChunk,
    ) -> Result<ChunkVerdict, TransferError> {
        let chain = self
            .chains
            .get(&chunk.key)
            .ok_or(TransferError::ForeignRecord { key: chunk.key })?;
        match chain.check(chunk) {
            Ok(ChunkVerdict::Duplicate) => return Ok(ChunkVerdict::Duplicate),
            Ok(ChunkVerdict::Appended) => {}
            Err(RecordError::ConflictingDuplicate { .. })
                if chunk.ordinal.saturating_add(1) < chain.next_ordinal() =>
            {
                return self.verify_older_chunk(chunk).await;
            }
            Err(error) => return Err(error.into()),
        }
        let mut entry = ProgressEntry::start(self.manifest.digest, chain);
        entry.extend(chunk, None)?;
        Self::append_chunk(self.link, chunk).await?;
        self.persist(vec![entry]).await?;
        Ok(ChunkVerdict::Appended)
    }

    async fn verify_older_chunk(
        &self,
        chunk: &MessageChunk,
    ) -> Result<ChunkVerdict, TransferError> {
        let path = self.progress_path.clone();
        let (manifest, key, ordinal, digest) =
            (chunk.manifest, chunk.key, chunk.ordinal, chunk.digest());
        let position = *self
            .positions
            .get(&(key, ordinal))
            .ok_or(RecordError::ConflictingDuplicate { key, ordinal })?;
        tokio::task::spawn_blocking(move || {
            verify_saved_chunk(&path, position, manifest, key, ordinal, digest)
        })
        .await
        .map_err(|error| TransferError::Progress {
            path: self.progress_path.clone(),
            source: std::io::Error::other(error),
        })?
    }

    pub(crate) async fn copy_prefix(
        &mut self,
        source: &ClusterLink<'_>,
        limit: u64,
    ) -> Result<u64, TransferError> {
        let mut round = 0;
        loop {
            let ranges = stream::iter(&self.manifest.partitions)
                .map(|descriptor| async move {
                    let current = source.read_descriptor(descriptor.key).await?;
                    live_range(*descriptor, current)
                })
                .buffered(PARALLEL_PARTITIONS)
                .try_collect::<Vec<_>>()
                .await?;
            let mut pending = 0u64;
            for descriptor in &ranges {
                let key = descriptor.key;
                let start = self
                    .chains
                    .get(&key)
                    .ok_or(TransferError::ForeignRecord { key })?
                    .next_offset()
                    .0;
                let end = descriptor.retained.next_offset()?.0;
                pending = pending.saturating_add(
                    end.checked_sub(start)
                        .ok_or(RecordError::FinalMismatch { key })?,
                );
            }
            if pending == 0 || (round != 0 && pending <= limit) || round == CATCH_UP_ROUNDS {
                self.compact().await?;
                return Ok(pending);
            }
            self.copy_partitions(source, &ranges).await?;
            round += 1;
        }
    }

    pub(crate) async fn pause_work(
        &self,
        source: &ClusterLink<'_>,
    ) -> Result<Vec<PartitionWork>, TransferError> {
        let mut suffixes = BTreeMap::new();
        for chain in self.chains.values() {
            let descriptor = source.read_descriptor(chain.key()).await?;
            let mut export =
                PartitionExport::resume(source, self.manifest, chain, descriptor.retained)?;
            let mut suffix = 0u64;
            while let Some(chunk) = export.next_chunk().await? {
                suffix = suffix
                    .checked_add(chunk.payload_bytes())
                    .ok_or(TransferError::ManifestMismatch)?;
            }
            let _previous = suffixes.insert(chain.key(), suffix);
        }
        let (_, readback) =
            readback_partitions(self.link, &self.manifest.catalog, None, Readback::Unfenced)
                .await?;
        readback
            .into_iter()
            .map(|(key, readback_bytes)| {
                Ok(PartitionWork {
                    key,
                    suffix_bytes: suffixes
                        .get(&key)
                        .copied()
                        .ok_or(TransferError::ForeignRecord { key })?,
                    readback_bytes,
                })
            })
            .collect()
    }

    async fn copy_partitions(
        &mut self,
        source: &ClusterLink<'_>,
        ranges: &[PartitionDescriptor],
    ) -> Result<(), TransferError> {
        let mut queue: VecDeque<_> = ranges.iter().copied().collect();
        let mut active = FuturesUnordered::new();
        let target = self.link;
        loop {
            while active.len() < PARALLEL_PARTITIONS
                && let Some(range) = queue.pop_front()
            {
                let chain = self
                    .chains
                    .get(&range.key)
                    .ok_or(TransferError::ForeignRecord { key: range.key })?;
                let entry = ProgressEntry::start(self.manifest.digest, chain);
                let export = PartitionExport::resume(source, self.manifest, chain, range.retained)?;
                active.push(async move {
                    let update = Self::copy_batch(target, export, entry).await?;
                    Ok::<_, TransferError>((range, update))
                });
            }
            let Some(ready) = active
                .by_ref()
                .ready_chunks(PARALLEL_PARTITIONS)
                .next()
                .await
            else {
                return Ok(());
            };
            let mut entries = Vec::with_capacity(ready.len());
            for result in ready {
                let (range, entry) = result?;
                if entry.next_offset < range.retained.next_offset()?.0 {
                    queue.push_back(range);
                }
                if entry.chunks > 0 {
                    entries.push(entry);
                }
            }
            if !entries.is_empty() {
                self.persist(entries).await?;
            }
        }
    }

    async fn copy_batch(
        target: &ClusterLink<'_>,
        mut export: PartitionExport<'_, '_>,
        mut entry: ProgressEntry,
    ) -> Result<ProgressEntry, TransferError> {
        let mut next = export.next_with_root(entry.message_root).await?;
        while let Some((chunk, root)) = next {
            entry.extend(&chunk, root)?;
            if entry.chunks == CHECKPOINT_CHUNKS {
                Self::append_chunk(target, &chunk).await?;
                break;
            }
            ((), next) = tokio::try_join!(
                Self::append_chunk(target, &chunk),
                export.next_with_root(entry.message_root)
            )?;
        }
        Ok(entry)
    }

    async fn append_chunk(
        target: &ClusterLink<'_>,
        chunk: &MessageChunk,
    ) -> Result<(), TransferError> {
        let mut start = 0;
        while start < chunk.messages.len() {
            let end = request_end(&chunk.messages, start);
            Self::append(target, chunk.key, &chunk.messages[start..end]).await?;
            start = end;
        }
        Ok(())
    }

    async fn persist(&mut self, entries: Vec<ProgressEntry>) -> Result<(), TransferError> {
        let path = self.progress_path.clone();
        let (committed, positions) = tokio::task::spawn_blocking(move || {
            let positions = write_progress(&path, &entries)?;
            Ok::<_, TransferError>((entries, positions))
        })
        .await
        .map_err(|error| TransferError::Progress {
            path: self.progress_path.clone(),
            source: std::io::Error::other(error),
        })??;
        for entry in committed {
            entry.apply(self.manifest.digest, &mut self.chains, &self.progress_path)?;
        }
        self.positions.extend(positions);
        Ok(())
    }

    async fn compact(&self) -> Result<(), TransferError> {
        // Explicit chunks can be resent by ordinal. Keep their digest proofs on disk.
        if self
            .chains
            .values()
            .any(|chain| chain.message_root.is_none())
        {
            return Ok(());
        }
        let path = self.progress_path.clone();
        let entries = snapshots(self.manifest.digest, &self.chains);
        tokio::task::spawn_blocking(move || replace_progress(&path, &entries))
            .await
            .map_err(|error| TransferError::Progress {
                path: self.progress_path.clone(),
                source: std::io::Error::other(error),
            })?
    }

    /// Store the offsets of `record` and read them back. A record with
    /// empty tables stores nothing and needs empty tables back.
    ///
    /// # Errors
    /// [`TransferError::ForeignRecord`] for a record of another manifest,
    /// [`TransferError::OffsetsDiffer`] when the target holds other
    /// offsets, and the refusal of a request.
    pub async fn import_offsets(&self, record: &OffsetsRecord) -> Result<(), TransferError> {
        if record.manifest != self.manifest.digest || !self.chains.contains_key(&record.key) {
            return Err(TransferError::ForeignRecord { key: record.key });
        }
        record.validate()?;
        let wire_groups = |entries: &[GroupOffset]| {
            entries
                .iter()
                .map(|entry| WireStoredOffset {
                    id: entry.group.0,
                    offset: entry.offset.0,
                })
                .collect()
        };
        let offsets = WireStoredOffsets {
            consumers: record
                .consumers
                .iter()
                .map(|entry| WireStoredOffset {
                    id: entry.consumer.0,
                    offset: entry.offset.0,
                })
                .collect(),
            groups: wire_groups(&record.groups),
            external_groups: wire_groups(&record.external_groups),
        };
        self.store_offsets(record.key, &offsets.consumers, |consumers| {
            WireStoredOffsets {
                consumers,
                ..WireStoredOffsets::default()
            }
        })
        .await?;
        self.store_offsets(record.key, &offsets.groups, |groups| WireStoredOffsets {
            groups,
            ..WireStoredOffsets::default()
        })
        .await?;
        self.store_offsets(record.key, &offsets.external_groups, |external_groups| {
            WireStoredOffsets {
                external_groups,
                ..WireStoredOffsets::default()
            }
        })
        .await?;
        if self.link.stored_offsets(record.key).await? == offsets {
            Ok(())
        } else {
            Err(TransferError::OffsetsDiffer { key: record.key })
        }
    }

    /// Transfer the sealed suffix and offset tables, resuming after each partition's last durable chunk.
    ///
    /// # Errors
    /// Returns the first read, write or chain error.
    pub async fn finish_transfer(
        &mut self,
        source: &ClusterLink<'_>,
        mapping: &UserMapping,
    ) -> Result<FinalManifest, TransferError> {
        let sealed = export_manifest(source, self.manifest.identity, mapping).await?;
        if sealed.catalog != self.manifest.catalog
            || sealed.partitions.len() != self.manifest.partitions.len()
        {
            return Err(TransferError::ManifestMismatch);
        }
        for (&initial, &current) in self.manifest.partitions.iter().zip(&sealed.partitions) {
            let _range = live_range(initial, current)?;
        }
        self.copy_partitions(source, &sealed.partitions).await?;
        self.compact().await?;
        let use_prefixes = self
            .chains
            .values()
            .all(|chain| chain.message_root.is_some());
        let mut builder = RootBuilder::new(&sealed.catalog)?;
        let mut partitions = Vec::with_capacity(sealed.partitions.len());
        let mut totals = FinalTotals::default();
        let importer = &*self;
        let mut transfers = stream::iter(&sealed.partitions)
            .map(|descriptor| async move {
                let offsets = export_offsets(source, importer.manifest, descriptor.key).await?;
                importer.import_offsets(&offsets).await?;
                Ok::<_, TransferError>((descriptor, offsets))
            })
            .buffered(PARALLEL_PARTITIONS);
        while let Some((descriptor, offsets)) = transfers.try_next().await? {
            let key = descriptor.key;
            let chain = self
                .chains
                .get(&key)
                .ok_or(TransferError::ForeignRecord { key })?;
            let (messages, payload_bytes) = chain.appended();
            totals.chunks = totals.chunks.saturating_add(chain.next_ordinal());
            totals.messages = totals.messages.saturating_add(messages);
            totals.payload_bytes = totals.payload_bytes.saturating_add(payload_bytes);
            let entry = FinalPartition {
                key,
                retained: descriptor.retained,
                chunks: chain.next_ordinal(),
                last_chunk: chain.last_digest(),
                offsets: offsets.digest(),
            };
            chain.finish(&entry)?;
            if use_prefixes && let Some(root) = chain.message_root {
                builder.copied_partition(key, descriptor.retained, root)?;
                let _range = builder.end_partition(
                    &offsets.consumers,
                    &offsets.groups,
                    &offsets.external_groups,
                )?;
            }
            partitions.push(entry);
        }
        let root = if use_prefixes {
            builder.finish()?
        } else {
            logical_root(source, &sealed.catalog).await?
        };
        let record = FinalManifest::new(self.manifest.digest, partitions, totals, root);
        record.validate(self.manifest)?;
        Ok(record)
    }

    /// Verify the target independently of the copy progress file.
    ///
    /// # Errors
    /// Refuses a differing readback or an incomplete transfer.
    pub async fn verify_transfer(&self, record: &FinalManifest) -> Result<Digest, TransferError> {
        self.link
            .verify_record(self.manifest, record, Readback::Unfenced)
            .await
    }

    /// Order an import fence at each sealed end and wait for every durable replica receipt.
    ///
    /// # Errors
    /// Refuses a conflicting fence or missing receipt.
    pub async fn fence(&self, record: &FinalManifest) -> Result<(), TransferError> {
        self.link.fence_record(self.manifest, record, None).await
    }

    async fn store_offsets(
        &self,
        key: PartitionKey,
        mut entries: &[WireStoredOffset],
        request: impl Fn(Vec<WireStoredOffset>) -> WireStoredOffsets,
    ) -> Result<(), TransferError> {
        let mut limit = REQUEST_OFFSETS;
        while !entries.is_empty() {
            let count = limit.min(entries.len());
            let step = WireImportPartitionStep::Offsets(request(entries[..count].to_vec()));
            let ImportPartitionResponse::Installed { stored } =
                self.link.partition_request(key, step).await?
            else {
                return Err(TransferError::UnexpectedReply { key });
            };
            if stored == 0 {
                return Err(TransferError::Stalled {
                    key,
                    offset: entries[0].offset,
                });
            }
            if stored as usize > count {
                return Err(TransferError::UnexpectedReply { key });
            }
            let accepted = stored as usize;
            entries = &entries[accepted..];
            limit = next_request_limit(count, accepted, REQUEST_OFFSETS);
        }
        Ok(())
    }

    async fn install(&self, step: WireImportStep) -> Result<(), TransferError> {
        let binding = self.link.binding();
        let catalog = WireImportCatalog {
            operation_id: binding.operation_id,
            generation: binding.generation.0,
            step,
        };
        let request = ManageClusterRequest {
            request_id: catalog_request_id(&catalog),
            expected_revision: 0,
            action: WireClusterAction::ImportCatalog(catalog),
        };
        // A step that installs answers with an empty body.
        self.link
            .client()
            .send_binary_request(MANAGE_CLUSTER_CODE, request.to_bytes())
            .await
            .map(drop)?;
        Ok(())
    }

    async fn append(
        target: &ClusterLink<'_>,
        key: PartitionKey,
        messages: &[ChunkMessage],
    ) -> Result<(), TransferError> {
        let mut start = 0;
        let mut limit = messages.len();
        while let Some(first) = messages.get(start) {
            let end = (start + limit).min(messages.len());
            let page: Vec<_> = messages[start..end]
                .iter()
                .map(WireImportedMessage::from)
                .collect();
            let request = tokio::task::spawn_blocking(move || {
                WireImportedBatches::new(key.partition.0, &page)
            })
            .await
            .map_err(|source| TransferError::Worker { key, source })?
            .map_err(|_| TransferError::Encoding {
                field: "imported messages",
            })?;
            let next_offset = match target
                .partition_request(key, WireImportPartitionStep::Messages(request))
                .await?
            {
                ImportPartitionResponse::Appended { next_offset, .. } => next_offset,
                ImportPartitionResponse::Installed { .. }
                | ImportPartitionResponse::Offsets(_)
                | ImportPartitionResponse::End { .. }
                | ImportPartitionResponse::Producers(_)
                | ImportPartitionResponse::GroupCounter { .. } => {
                    return Err(TransferError::UnexpectedReply { key });
                }
            };
            if next_offset <= first.offset.0 {
                return Err(TransferError::Stalled {
                    key,
                    offset: first.offset.0,
                });
            }
            let accepted =
                messages[start..end].partition_point(|message| message.offset.0 < next_offset);
            limit = next_request_limit(end - start, accepted, messages.len());
            start += accepted;
        }
        Ok(())
    }
}

impl ClusterLink<'_> {
    /// Fence the archived ends and verify the destination after all import writes are durable.
    /// This step needs only the validated manifests, even after losing the copy progress file.
    ///
    /// # Errors
    /// Returns the first conflicting fence, incomplete import or mismatched readback.
    pub async fn verify_fenced(
        &self,
        manifest: &Manifest,
        record: &FinalManifest,
    ) -> Result<Digest, TransferError> {
        self.fence_record(manifest, record, None).await?;
        self.verify_record(manifest, record, Readback::Fenced).await
    }

    pub(crate) async fn verify_with_producers(
        &self,
        manifest: &Manifest,
        record: &FinalManifest,
        source: &ClusterLink<'_>,
    ) -> Result<(Digest, Digest), TransferError> {
        self.fence_record(manifest, record, Some(source)).await?;
        let root = self
            .verify_record(manifest, record, Readback::Fenced)
            .await?;
        let mut hash = blake3::Hasher::new_derive_key("apache.iggy sealed producer tables v1");
        let _header = hash.update(&record.digest.0);
        let mut tables = stream::iter(&record.partitions)
            .map(|entry| async move {
                let (expected, actual) =
                    tokio::try_join!(source.producers(entry.key), self.producers(entry.key))?;
                if actual != expected {
                    return Err(TransferError::ManifestMismatch);
                }
                Ok::<_, TransferError>((entry.key, actual))
            })
            .buffered(PARALLEL_PARTITIONS);
        while let Some(verified) = tables.next().await {
            let (key, actual) = verified?;
            let _table = hash
                .update(&key.stream.0.to_le_bytes())
                .update(&key.topic.0.to_le_bytes())
                .update(&key.partition.0.to_le_bytes())
                .update(blake3::hash(&actual).as_bytes());
        }
        Ok((root, Digest(*hash.finalize().as_bytes())))
    }

    async fn verify_record(
        &self,
        manifest: &Manifest,
        record: &FinalManifest,
        mode: Readback,
    ) -> Result<Digest, TransferError> {
        record.validate(manifest)?;
        let catalog = read_catalog(self, CatalogSide::Target).await?;
        let (root, bytes) = readback(self, &catalog, Some(record), mode).await?;
        if root != record.root || bytes != record.totals.payload_bytes {
            return Err(TransferError::ManifestMismatch);
        }
        Ok(root)
    }

    async fn fence_record(
        &self,
        manifest: &Manifest,
        record: &FinalManifest,
        source: Option<&ClusterLink<'_>>,
    ) -> Result<(), TransferError> {
        record.validate(manifest)?;
        let mut started = stream::iter(record.partitions.iter().zip(&manifest.partitions))
            .map(|(entry, original)| async move {
                let expected = PartitionDescriptor {
                    key: entry.key,
                    retained: entry.retained,
                    deleted_up_to_offset: original.deleted_up_to_offset,
                };
                let producers = if let Some(source) = source {
                    source.producers(entry.key).await?
                } else {
                    Bytes::new()
                };
                let complete = self.start_fence(expected, false, producers).await?;
                Ok::<_, TransferError>((expected, complete))
            })
            .buffer_unordered(PARALLEL_PARTITIONS);
        let mut pending = Vec::new();
        while let Some((expected, complete)) = started.try_next().await? {
            if !complete {
                pending.push(expected);
            }
        }
        stream::iter(pending)
            .map(Ok::<_, TransferError>)
            .try_for_each_concurrent(PARALLEL_PARTITIONS, |expected| async move {
                let producers = if let Some(source) = source {
                    source.producers(expected.key).await?
                } else {
                    Bytes::new()
                };
                self.start_fence(expected, true, producers).await.map(drop)
            })
            .await
    }
}

impl From<&ChunkMessage> for WireImportedMessage {
    fn from(message: &ChunkMessage) -> Self {
        Self {
            offset: message.offset.0,
            id: message.id,
            timestamp: message.timestamp,
            origin_timestamp: message.origin_timestamp,
            user_headers: message.user_headers.clone(),
            payload: message.payload.clone(),
        }
    }
}

fn catalog_request_id(catalog: &WireImportCatalog) -> u128 {
    // Replica journals retain this id, so it must be independent of password material.
    let bytes = if matches!(catalog.step, WireImportStep::Users(_)) {
        let mut public = catalog.clone();
        if let WireImportStep::Users(users) = &mut public.step {
            for entry in &mut users.users {
                entry.user.password.clear();
            }
        }
        public.to_bytes()
    } else {
        catalog.to_bytes()
    };
    let digest = Digest::of(&bytes);
    let mut request_id = [0; 16];
    request_id.copy_from_slice(&digest.0[..16]);
    u128::from_le_bytes(request_id) | 1
}

fn imported_user(
    user: &UserEntry,
    passwords: &BTreeMap<u32, &str>,
) -> Result<WireImportUser, TransferError> {
    let password = passwords
        .get(&user.target_id.0)
        .copied()
        .map(str::to_owned)
        .ok_or(TransferError::MissingPassword {
            id: user.target_id.0,
        })?;
    let permissions = user
        .permissions
        .as_deref()
        .map(WirePermissions::decode_from)
        .transpose()
        .map_err(|_| TransferError::Encoding {
            field: "permissions",
        })?;
    Ok(WireImportUser {
        user_id: user.target_id.0,
        user: CreateUserRequest {
            username: wire_name(&user.username)?,
            password,
            status: if user.active {
                ACTIVE_STATUS
            } else {
                INACTIVE_STATUS
            },
            permissions,
            options: WireOptions::empty(),
        },
    })
}

/// The entries of `options` whose provenance is `explicit`, as one block.
fn wire_options(options: &[OptionEntry], explicit: bool) -> Result<WireOptions, TransferError> {
    let mut block = Vec::new();
    for entry in options.iter().filter(|entry| entry.explicit == explicit) {
        for field in [&entry.key, &entry.value] {
            block.push(field.kind);
            let length = u32::try_from(field.bytes.len())
                .map_err(|_| TransferError::Encoding { field: "options" })?;
            block.extend_from_slice(&length.to_le_bytes());
            block.extend_from_slice(&field.bytes);
        }
    }
    WireOptions::from_slice(&block).map_err(|_| TransferError::Encoding { field: "options" })
}

fn wire_name(name: &str) -> Result<WireName, TransferError> {
    WireName::new(name).map_err(|_| TransferError::Encoding { field: "name" })
}

fn next_request_limit(sent: usize, accepted: usize, maximum: usize) -> usize {
    if accepted == sent {
        accepted.saturating_mul(2).min(maximum)
    } else {
        accepted
    }
}

/// The end of the request that starts at `start`, bounded by message count
/// and bytes, at least one message.
fn request_end(messages: &[ChunkMessage], start: usize) -> usize {
    let mut bytes = 0;
    let mut end = start;
    for message in &messages[start..] {
        bytes += message.payload.len() + message.user_headers.len();
        if end > start && (bytes > REQUEST_BYTES || end - start >= MAX_IMPORT_REQUEST_MESSAGES) {
            break;
        }
        end += 1;
    }
    end
}

fn live_range(
    initial: PartitionDescriptor,
    current: PartitionDescriptor,
) -> Result<PartitionDescriptor, TransferError> {
    if current.key != initial.key
        || current.deleted_up_to_offset != initial.deleted_up_to_offset
        || current.retained.chain_start()? != initial.retained.chain_start()?
        || current.retained.next_offset()? < initial.retained.next_offset()?
    {
        return Err(RecordError::FinalMismatch { key: initial.key }.into());
    }
    Ok(current)
}

fn verify_saved_chunk(
    path: &Path,
    position: u64,
    manifest: Digest,
    key: PartitionKey,
    ordinal: u64,
    digest: Digest,
) -> Result<ChunkVerdict, TransferError> {
    let failed = |source| TransferError::Progress {
        path: path.to_owned(),
        source,
    };
    let mut file = File::open(path).map_err(failed)?;
    let _offset = file.seek(SeekFrom::Start(position)).map_err(failed)?;
    let entry = read_entry(path, &mut file, &mut Vec::new())?.ok_or_else(|| {
        TransferError::CorruptProgress {
            path: path.to_owned(),
        }
    })?;
    if entry.manifest != manifest
        || entry.key() != key
        || entry.ordinal != ordinal
        || entry.chunks != 1
        || entry.chunk != digest
    {
        return Err(RecordError::ConflictingDuplicate { key, ordinal }.into());
    }
    Ok(ChunkVerdict::Duplicate)
}

fn read_progress(
    path: &Path,
    manifest: Digest,
    chains: &mut BTreeMap<PartitionKey, ChunkChain>,
) -> Result<ChunkPositions, TransferError> {
    let mut count = 0;
    let mut positions = ChunkPositions::new();
    let (valid_bytes, torn) = visit_progress(path, |entry, position| {
        entry.apply(manifest, chains, path)?;
        entry.index(&mut positions, position);
        count += 1;
        Ok(())
    })?;
    if chains.values().any(|chain| chain.message_root.is_none()) {
        if torn {
            let truncate = || -> std::io::Result<()> {
                let file = File::options().write(true).open(path)?;
                file.set_len(valid_bytes)?;
                file.sync_data()
            };
            truncate().map_err(|source| TransferError::Progress {
                path: path.to_owned(),
                source,
            })?;
        }
    } else if torn
        || count
            > chains
                .values()
                .filter(|chain| chain.next_ordinal() > 0)
                .count()
    {
        replace_progress(path, &snapshots(manifest, chains))?;
    }
    Ok(positions)
}

fn visit_progress(
    path: &Path,
    mut visit: impl FnMut(ProgressEntry, u64) -> Result<(), TransferError>,
) -> Result<(u64, bool), TransferError> {
    let failed = |source| TransferError::Progress {
        path: path.to_owned(),
        source,
    };
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok((0, false)),
        Err(error) => return Err(failed(error)),
    };
    let mut reader = BufReader::new(file);
    let mut frame = Vec::new();
    let mut valid = 0;
    while let Some(entry) = read_entry(path, &mut reader, &mut frame)? {
        visit(entry, valid)?;
        valid += frame.len() as u64;
    }
    Ok((valid, !frame.is_empty()))
}

fn read_entry(
    path: &Path,
    reader: &mut impl Read,
    frame: &mut Vec<u8>,
) -> Result<Option<ProgressEntry>, TransferError> {
    let failed = |source| TransferError::Progress {
        path: path.to_owned(),
        source,
    };
    let corrupt = || TransferError::CorruptProgress {
        path: path.to_owned(),
    };
    frame.clear();
    let header = reader
        .by_ref()
        .take(FRAME_HEADER_BYTES as u64)
        .read_to_end(frame)
        .map_err(failed)?;
    if header < FRAME_HEADER_BYTES {
        return Ok(None);
    }
    let length = u32::from_le_bytes(frame[..LENGTH_BYTES].try_into().map_err(|_| corrupt())?);
    if length as usize > MAX_FRAME_BYTES {
        return Err(corrupt());
    }
    let _bytes = reader
        .by_ref()
        .take(u64::from(length))
        .read_to_end(frame)
        .map_err(failed)?;
    let scan = scan_frames(frame);
    if scan.damaged.is_some() {
        return Err(corrupt());
    }
    let Some(payload) = scan.payloads.first() else {
        return Ok(None);
    };
    serde_json::from_slice(payload)
        .map(Some)
        .map_err(|source| TransferError::ProgressFormat {
            path: path.to_owned(),
            source,
        })
}

fn snapshots(manifest: Digest, chains: &BTreeMap<PartitionKey, ChunkChain>) -> Vec<ProgressEntry> {
    chains
        .values()
        .filter(|chain| chain.next_ordinal() > 0)
        .map(|chain| ProgressEntry::snapshot(manifest, chain))
        .collect()
}

fn replace_progress(path: &Path, entries: &[ProgressEntry]) -> Result<(), TransferError> {
    let temp = path.with_added_extension("next");
    let failed = |source| TransferError::Progress {
        path: path.to_owned(),
        source,
    };
    let mut file = File::create(&temp).map_err(failed)?;
    let _positions = write_frames(path, &mut file, entries, 0)?;
    fs::rename(&temp, path).map_err(failed)?;
    sync_parent(path).map_err(failed)
}

fn sync_parent(path: &Path) -> std::io::Result<()> {
    let parent = path
        .parent()
        .filter(|directory| !directory.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    File::open(parent)?.sync_all()
}

fn write_progress(path: &Path, entries: &[ProgressEntry]) -> Result<ChunkPositions, TransferError> {
    let failed = |source| TransferError::Progress {
        path: path.to_owned(),
        source,
    };
    let mut file = File::options()
        .create(true)
        .append(true)
        .open(path)
        .map_err(failed)?;
    let start = file.metadata().map_err(failed)?.len();
    let positions = write_frames(path, &mut file, entries, start)?;
    if start == 0 {
        sync_parent(path).map_err(failed)?;
    }
    Ok(positions)
}

fn write_frames(
    path: &Path,
    file: &mut File,
    entries: &[ProgressEntry],
    mut position: u64,
) -> Result<ChunkPositions, TransferError> {
    let failed = |source| TransferError::Progress {
        path: path.to_owned(),
        source,
    };
    let mut positions = ChunkPositions::new();
    for entry in entries {
        let bytes = serde_json::to_vec(entry).map_err(|source| TransferError::ProgressFormat {
            path: path.to_owned(),
            source,
        })?;
        let frame = encode_frame(&bytes).map_err(|_| TransferError::CorruptProgress {
            path: path.to_owned(),
        })?;
        file.write_all(&frame).map_err(failed)?;
        entry.index(&mut positions, position);
        position += frame.len() as u64;
    }
    file.sync_data().map_err(failed)?;
    Ok(positions)
}

#[cfg(test)]
mod tests;
