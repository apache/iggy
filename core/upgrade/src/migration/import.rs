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
use crate::journal::{encode_frame, scan_frames};
use crate::migration::export::{
    CatalogSide, ClusterLink, PartitionExport, TransferError, UserMapping, export_manifest,
    export_offsets, logical_root, read_catalog, readback,
};
use crate::migration::records::{
    ChunkChain, ChunkMessage, ChunkVerdict, FinalManifest, FinalPartition, FinalTotals,
    MAX_OFFSET_ENTRIES, Manifest, MessageChunk, OffsetsRecord, OptionEntry, PartitionId,
    PartitionKey, RecordError, RetainedRange, StreamId, TopicId, UserEntry,
};
use iggy_binary_protocol::codes::MANAGE_CLUSTER_CODE;
use iggy_binary_protocol::requests::cluster::import_catalog::MAX_IMPORTED_USERS;
use iggy_binary_protocol::requests::cluster::import_partition::MAX_IMPORT_REQUEST_MESSAGES;
use iggy_binary_protocol::requests::cluster::{
    ImportPartitionResponse, ManageClusterRequest, WireClusterAction, WireImportCatalog,
    WireImportConsumerGroup, WireImportConsumerGroups, WireImportPartitionStep, WireImportStep,
    WireImportStream, WireImportTopic, WireImportUser, WireImportUsers, WireImportedMessage,
    WireStoredOffset, WireStoredOffsets,
};
use iggy_binary_protocol::requests::topics::CreateTopicRequest;
use iggy_binary_protocol::requests::users::CreateUserRequest;
use iggy_binary_protocol::{
    WireDecode, WireEncode, WireIdentifier, WireName, WireOptions, WirePermissions,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

/// The most message bytes one import request carries.
pub const REQUEST_BYTES: usize = 1024 * 1024;
/// The most stored offsets one import request carries.
pub const REQUEST_OFFSETS: usize = MAX_OFFSET_ENTRIES;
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
}

const PROGRESS_VERSION: u8 = 1;

/// The committed end of one chunk. Each frame extends only its partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct ProgressEntry {
    version: u8,
    manifest: Digest,
    stream: u32,
    topic: u32,
    partition: u32,
    ordinal: u64,
    first: u64,
    next_offset: u64,
    chunk: Digest,
    payload_bytes: u64,
}

impl ProgressEntry {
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
        let key = PartitionKey {
            stream: StreamId(self.stream),
            topic: TopicId(self.topic),
            partition: PartitionId(self.partition),
        };
        let chain = chains
            .get_mut(&key)
            .ok_or(TransferError::ForeignRecord { key })?;
        if self.version != PROGRESS_VERSION
            || self.ordinal != chain.next_ordinal()
            || self.first != chain.next_offset().0
            || self.next_offset <= self.first
        {
            return Err(TransferError::CorruptProgress {
                path: path.to_owned(),
            });
        }
        chain.advance(
            MessageOffset(self.next_offset),
            self.chunk,
            self.payload_bytes,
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
        let mut chains = BTreeMap::new();
        for descriptor in &manifest.partitions {
            let _: Option<ChunkChain> = chains.insert(
                descriptor.key,
                ChunkChain::new(manifest.digest, descriptor)?,
            );
        }
        read_progress(&progress_path, manifest.digest, &mut chains)?;
        Ok(Self {
            link,
            manifest,
            progress_path,
            chains,
        })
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
        for users in catalog.users.chunks(MAX_IMPORTED_USERS) {
            let users = users
                .iter()
                .map(|user| imported_user(user, mapping))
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
        if chain.check(chunk)? == ChunkVerdict::Duplicate {
            return Ok(ChunkVerdict::Duplicate);
        }
        let mut start = 0;
        while start < chunk.messages.len() {
            let end = request_end(&chunk.messages, start);
            self.append(chunk.key, &chunk.messages[start..end]).await?;
            start = end;
        }
        let entry = ProgressEntry {
            version: PROGRESS_VERSION,
            manifest: self.manifest.digest,
            stream: chunk.key.stream.0,
            topic: chunk.key.topic.0,
            partition: chunk.key.partition.0,
            ordinal: chunk.ordinal,
            first: chunk.interval.first.0,
            next_offset: chunk.interval.next()?.0,
            chunk: chunk.digest(),
            payload_bytes: chunk.payload_bytes(),
        };
        let path = self.progress_path.clone();
        tokio::task::spawn_blocking(move || write_progress(&path, &entry))
            .await
            .map_err(|error| TransferError::Progress {
                path: self.progress_path.clone(),
                source: std::io::Error::other(error),
            })??;
        entry.apply(self.manifest.digest, &mut self.chains, &self.progress_path)?;
        Ok(ChunkVerdict::Appended)
    }

    pub(crate) async fn copy_partition(
        &mut self,
        source: &ClusterLink<'_>,
        key: PartitionKey,
        retained: RetainedRange,
    ) -> Result<(), TransferError> {
        let chain = self
            .chains
            .get(&key)
            .ok_or(TransferError::ForeignRecord { key })?;
        let mut export = PartitionExport::resume(source, self.manifest, chain, retained)?;
        while let Some(chunk) = export.next_chunk().await? {
            let _verdict = self.import_chunk(&chunk).await?;
        }
        Ok(())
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
        let offsets = WireStoredOffsets {
            consumers: record
                .consumers
                .iter()
                .map(|entry| WireStoredOffset {
                    id: entry.consumer.0,
                    offset: entry.offset.0,
                })
                .collect(),
            groups: record
                .groups
                .iter()
                .map(|entry| WireStoredOffset {
                    id: entry.group.0,
                    offset: entry.offset.0,
                })
                .collect(),
        };
        let consumers =
            offsets
                .consumers
                .chunks(REQUEST_OFFSETS)
                .map(|consumers| WireStoredOffsets {
                    consumers: consumers.to_vec(),
                    groups: Vec::new(),
                });
        let groups = offsets
            .groups
            .chunks(REQUEST_OFFSETS)
            .map(|groups| WireStoredOffsets {
                consumers: Vec::new(),
                groups: groups.to_vec(),
            });
        for mut request in consumers.chain(groups) {
            while !(request.consumers.is_empty() && request.groups.is_empty()) {
                let stored = match self
                    .link
                    .partition_request(
                        record.key,
                        WireImportPartitionStep::Offsets(request.clone()),
                    )
                    .await?
                {
                    ImportPartitionResponse::Installed { stored } => stored as usize,
                    ImportPartitionResponse::Appended { .. }
                    | ImportPartitionResponse::Offsets(_)
                    | ImportPartitionResponse::End { .. }
                    | ImportPartitionResponse::GroupCounter { .. } => {
                        return Err(TransferError::UnexpectedReply { key: record.key });
                    }
                };
                if stored == 0 {
                    return Err(TransferError::Stalled {
                        key: record.key,
                        offset: 0,
                    });
                }
                let from_consumers = stored.min(request.consumers.len());
                request.consumers.drain(..from_consumers).for_each(drop);
                let from_groups = (stored - from_consumers).min(request.groups.len());
                request.groups.drain(..from_groups).for_each(drop);
            }
        }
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
        if sealed.catalog != self.manifest.catalog {
            return Err(TransferError::ManifestMismatch);
        }
        let mut partitions = Vec::with_capacity(sealed.partitions.len());
        let mut totals = FinalTotals::default();
        for descriptor in &sealed.partitions {
            let key = descriptor.key;
            self.copy_partition(source, key, descriptor.retained)
                .await?;
            let offsets = export_offsets(source, self.manifest, key).await?;
            self.import_offsets(&offsets).await?;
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
            partitions.push(entry);
        }
        let root = logical_root(source, &sealed.catalog).await?;
        let record = FinalManifest::new(self.manifest.digest, partitions, totals, root);
        record.validate(self.manifest)?;
        Ok(record)
    }

    /// Check every chain and stored offset against the sealed manifest and native target reads.
    ///
    /// # Errors
    /// Refuses a differing readback or an incomplete transfer.
    pub async fn verify_transfer(&self, record: &FinalManifest) -> Result<Digest, TransferError> {
        record.validate(self.manifest)?;
        for entry in &record.partitions {
            let key = entry.key;
            self.chains
                .get(&key)
                .ok_or(TransferError::ForeignRecord { key })?
                .finish(entry)?;
            if export_offsets(self.link, self.manifest, key)
                .await?
                .digest()
                != entry.offsets
            {
                return Err(TransferError::OffsetsDiffer { key });
            }
        }
        let catalog = read_catalog(self.link, CatalogSide::Target).await?;
        let (root, bytes) = readback(self.link, &catalog).await?;
        if root != record.root || bytes != record.totals.payload_bytes {
            return Err(TransferError::ManifestMismatch);
        }
        Ok(root)
    }

    /// Order an import fence at each sealed end and wait for every durable replica receipt.
    ///
    /// # Errors
    /// Refuses a conflicting fence or missing receipt.
    pub async fn fence(&self, record: &FinalManifest) -> Result<(), TransferError> {
        record.validate(self.manifest)?;
        for entry in &record.partitions {
            let key = entry.key;
            let next_offset = entry.retained.next_offset()?.0;
            let response = self
                .link
                .partition_request(key, WireImportPartitionStep::Fence { next_offset })
                .await?;
            if response != (ImportPartitionResponse::End { next_offset }) {
                return Err(RecordError::FinalMismatch { key }.into());
            }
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
        let digest = Digest::of(&catalog.to_bytes());
        let mut request_id = [0; 16];
        request_id.copy_from_slice(&digest.0[..16]);
        let request = ManageClusterRequest {
            request_id: u128::from_le_bytes(request_id) | 1,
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
        &self,
        key: PartitionKey,
        messages: &[ChunkMessage],
    ) -> Result<(), TransferError> {
        let mut start = 0;
        while let Some(first) = messages.get(start) {
            let request = messages[start..]
                .iter()
                .map(WireImportedMessage::from)
                .collect();
            let next_offset = match self
                .link
                .partition_request(key, WireImportPartitionStep::Messages(request))
                .await?
            {
                ImportPartitionResponse::Appended { next_offset, .. } => next_offset,
                ImportPartitionResponse::Installed { .. }
                | ImportPartitionResponse::Offsets(_)
                | ImportPartitionResponse::End { .. }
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
            start += messages[start..].partition_point(|message| message.offset.0 < next_offset);
        }
        Ok(())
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

fn imported_user(user: &UserEntry, mapping: &UserMapping) -> Result<WireImportUser, TransferError> {
    let password = mapping
        .values()
        .find(|target| target.id == user.target_id.0)
        .map(|target| target.password.clone())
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

fn read_progress(
    path: &Path,
    manifest: Digest,
    chains: &mut BTreeMap<PartitionKey, ChunkChain>,
) -> Result<(), TransferError> {
    let failed = |source| TransferError::Progress {
        path: path.to_owned(),
        source,
    };
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(failed(error)),
    };
    let frames = scan_frames(&bytes);
    if frames.damaged.is_some() {
        return Err(TransferError::CorruptProgress {
            path: path.to_owned(),
        });
    }
    for payload in frames.payloads {
        let entry: ProgressEntry =
            serde_json::from_slice(payload).map_err(|source| TransferError::ProgressFormat {
                path: path.to_owned(),
                source,
            })?;
        entry.apply(manifest, chains, path)?;
    }
    if frames.valid_bytes < bytes.len() {
        let file = File::options().write(true).open(path).map_err(failed)?;
        file.set_len(frames.valid_bytes as u64).map_err(failed)?;
        file.sync_all().map_err(failed)?;
    }
    Ok(())
}

fn write_progress(path: &Path, entry: &ProgressEntry) -> Result<(), TransferError> {
    let failed = |source| TransferError::Progress {
        path: path.to_owned(),
        source,
    };
    let bytes = serde_json::to_vec(entry).map_err(|source| TransferError::ProgressFormat {
        path: path.to_owned(),
        source,
    })?;
    let frame = encode_frame(&bytes).map_err(|_| TransferError::CorruptProgress {
        path: path.to_owned(),
    })?;
    let mut file = File::options()
        .create(true)
        .append(true)
        .open(path)
        .map_err(failed)?;
    let first = file.metadata().map_err(failed)?.len() == 0;
    file.write_all(&frame).map_err(failed)?;
    file.sync_data().map_err(failed)?;
    if first {
        let parent = path
            .parent()
            .filter(|directory| !directory.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(failed)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
