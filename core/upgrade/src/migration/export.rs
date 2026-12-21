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

use crate::ids::{Digest, MessageOffset, PlanGeneration};
use crate::migration::PARALLEL_PARTITIONS;
use crate::migration::records::{
    Catalog, ChunkMessage, ConsumerGroupEntry, ConsumerGroupId, ConsumerId, ConsumerOffset,
    FinalManifest, GroupOffset, HeaderBytes, Manifest, MessageChunk, OffsetInterval, OffsetsRecord,
    OptionEntry, PartitionDescriptor, PartitionId, PartitionKey, RecordError, RetainedRange,
    StreamEntry, StreamId, TopicEntry, TopicId, TransferIdentity, UserEntry, UserId, genesis,
};
use crate::migration::roots::{OpenPartition, RootBuilder, RootError};
use bytes::Bytes;
use futures_util::stream::{self, StreamExt, TryStreamExt};
use iggy::prelude::{
    ClusterClient, Consumer, ConsumerGroupClient, DEFAULT_ROOT_USER_ID, Identifier, IggyClient,
    IggyError, IggyMessage, MessageClient, PollOptions, PollingStrategy, ResourceOptions,
    StreamClient, SystemClient, TopicClient, UserClient, UserStatus,
};
use iggy_binary_protocol::codes::IMPORT_PARTITION_CODE;
use iggy_binary_protocol::requests::cluster::{
    ImportPartitionRequest, ImportPartitionResponse, WireImportPartitionStep, WireStoredOffset,
    WireStoredOffsets,
};
use iggy_binary_protocol::{WireDecode, WireEncode};
use iggy_common::wire_conversions::permissions_to_wire;
use std::collections::BTreeMap;
use std::io;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout_at};

/// The most messages one poll of a partition reads.
pub const PAGE_MESSAGES: u32 = 1_000;
/// The most bytes one poll of a partition reads, a larger first message
/// comes alone.
pub const PAGE_BYTES: u32 = 1024 * 1024;
const PARTITION_REQUEST_ROUNDS: u32 = 300;
const PARTITION_REQUEST_PAUSE: Duration = Duration::from_millis(100);
/// The consumer the transfer polls with. It never stores an offset.
const TRANSFER_CONSUMER: u32 = u32::MAX;

/// Why a transfer step failed.
#[derive(Debug, thiserror::Error)]
pub enum TransferError {
    /// A participant does not cover the promised source range.
    #[error("{key} replica {replica} retains {actual:?}, expected coverage of {expected:?}")]
    RangeConflict {
        /// Partition in the source manifest.
        key: PartitionKey,
        /// Participant that supplied the range.
        replica: u8,
        /// Range frozen at capture.
        expected: RetainedRange,
        /// Range this disk can still serve.
        actual: RetainedRange,
    },
    /// The catalog or logical root differs from its manifest.
    #[error("the transfer differs from its final manifest")]
    ManifestMismatch,
    /// A worker stopped before it finished its partition.
    #[error("the transfer worker for {key} failed: {source}")]
    Worker {
        /// The partition being processed.
        key: PartitionKey,
        /// Why the worker stopped.
        #[source]
        source: tokio::task::JoinError,
    },
    /// The cluster refused a request.
    #[error("the cluster refused a request: {0}")]
    Client(#[from] IggyError),
    /// A record is refused.
    #[error("a record is refused: {0}")]
    Record(#[from] RecordError),
    /// The reads do not make a logical root.
    #[error("the reads do not make a root: {0}")]
    Root(#[from] RootError),
    /// A partition request answered something it cannot answer.
    #[error("{key} answered a partition request with another kind of reply")]
    UnexpectedReply {
        /// The partition.
        key: PartitionKey,
    },
    /// A source user without a target identity in the mapping.
    #[error("source user {username} has no target in the mapping")]
    UnmappedUser {
        /// The source username.
        username: String,
    },
    /// A target user without a password in the mapping.
    #[error("target user {id} has no password in the mapping")]
    MissingPassword {
        /// The target id.
        id: u32,
    },
    /// A stored name or permission set the wire refuses.
    #[error("{field} does not encode")]
    Encoding {
        /// What did not encode.
        field: &'static str,
    },
    /// A partition held fewer messages than its descriptor states.
    #[error("{key} returned no message at offset {offset}")]
    MissingMessages {
        /// The partition.
        key: PartitionKey,
        /// The first offset not returned.
        offset: u64,
    },
    /// An import request appended nothing.
    #[error("{key} appended nothing at offset {offset}")]
    Stalled {
        /// The partition.
        key: PartitionKey,
        /// The offset the request started at.
        offset: u64,
    },
    /// The target stores other offsets than the record states.
    #[error("{key} stores other offsets than its record")]
    OffsetsDiffer {
        /// The partition.
        key: PartitionKey,
    },
    /// A record of another manifest or of a partition it does not list.
    #[error("{key} is not a partition of the manifest")]
    ForeignRecord {
        /// The partition.
        key: PartitionKey,
    },
    /// The progress file cannot be read or written.
    #[error("progress file {path}: {source}")]
    Progress {
        /// The file.
        path: PathBuf,
        /// What failed.
        source: io::Error,
    },
    /// The progress file does not decode.
    #[error("progress file {path} does not decode: {source}")]
    ProgressFormat {
        /// The file.
        path: PathBuf,
        /// What failed.
        source: serde_json::Error,
    },
    /// The saved progress is corrupt or was written by an unsupported schema.
    #[error(
        "invalid progress at {path}. Before finishing, move this file aside and resume to replay the source against the target's resend checks"
    )]
    CorruptProgress {
        /// The damaged file.
        path: PathBuf,
    },
    /// The progress file belongs to another manifest.
    #[error("progress file {path} belongs to another manifest")]
    ForeignProgress {
        /// The file.
        path: PathBuf,
    },
}

/// The migration operation that private partition requests are bound to:
/// the export on the source, the import on the target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MigrationBinding {
    /// The operation id.
    pub operation_id: u64,
    /// The generation of the migration.
    pub generation: PlanGeneration,
}

/// The identity a source user takes on the target. Credentials never leave
/// the source, so the operator provisions each password here.
#[derive(Clone, PartialEq, Eq)]
pub struct TargetUser {
    /// The id on the target, never the bootstrap root slot.
    pub id: u32,
    /// The username on the target.
    pub username: String,
    /// The password on the target, hashed by the node that takes it.
    pub password: String,
}

impl std::fmt::Debug for TargetUser {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TargetUser")
            .field("id", &self.id)
            .field("username", &self.username)
            .field("password", &"[redacted]")
            .finish()
    }
}

/// Every source user by its source username. The source root needs an
/// entry like any other user.
pub type UserMapping = BTreeMap<String, TargetUser>;

/// Which cluster a catalog is read from.
#[derive(Debug, Clone, Copy)]
pub enum CatalogSide<'m> {
    /// The source, whose users take their identity from the mapping.
    Source(&'m UserMapping),
    /// The target, whose users are read at their ids, without its
    /// bootstrap root.
    Target,
}

/// One root client of a cluster and the replicas it reaches.
#[derive(Debug)]
pub struct ClusterLink<'c> {
    client: &'c IggyClient,
    replicas: Vec<u8>,
    leaders: Mutex<BTreeMap<PartitionKey, u8>>,
    binding: MigrationBinding,
}

/// The messages of one partition in chunks, one poll page each.
#[derive(Debug)]
pub struct PartitionExport<'l, 'c> {
    link: &'l ClusterLink<'c>,
    manifest: Digest,
    key: PartitionKey,
    next_offset: u64,
    end_offset: u64,
    ordinal: u64,
    previous: Digest,
}

impl<'c> ClusterLink<'c> {
    /// A link over `client`, which is logged in as root, bound to `binding`.
    ///
    /// # Errors
    /// [`TransferError::Client`] when the cluster metadata cannot be read.
    pub async fn new(
        client: &'c IggyClient,
        binding: MigrationBinding,
    ) -> Result<Self, TransferError> {
        let replicas = client
            .get_cluster_metadata()
            .await?
            .nodes
            .iter()
            .map(|node| node.replica_id)
            .collect();
        Ok(Self {
            client,
            replicas,
            leaders: Mutex::default(),
            binding,
        })
    }

    /// The client of the link.
    #[must_use]
    pub const fn client(&self) -> &'c IggyClient {
        self.client
    }

    /// The migration operation the link's partition requests are bound to.
    #[must_use]
    pub const fn binding(&self) -> MigrationBinding {
        self.binding
    }

    /// Send `step` for `key` to the replica that leads it.
    ///
    /// # Errors
    /// [`TransferError::Client`] with the refusal, or with the last one once
    /// no replica led the partition within the retry budget.
    pub async fn partition_request(
        &self,
        key: PartitionKey,
        step: WireImportPartitionStep,
    ) -> Result<ImportPartitionResponse, TransferError> {
        self.request_rounds(key, step, PARTITION_REQUEST_ROUNDS)
            .await
    }

    pub(crate) async fn producers(&self, key: PartitionKey) -> Result<Bytes, TransferError> {
        let ImportPartitionResponse::Producers(table) = self
            .partition_request(key, WireImportPartitionStep::ReadProducers)
            .await?
        else {
            return Err(TransferError::UnexpectedReply { key });
        };
        Ok(table)
    }

    pub(super) async fn start_fence(
        &self,
        expected: PartitionDescriptor,
        wait: bool,
        producers: Bytes,
    ) -> Result<bool, TransferError> {
        let step = WireImportPartitionStep::Fence {
            producers,
            start_offset: expected.retained.chain_start()?.0,
            next_offset: expected.retained.next_offset()?.0,
        };
        let rounds = if wait { PARTITION_REQUEST_ROUNDS } else { 1 };
        match self.request_rounds(expected.key, step, rounds).await {
            Ok(reply) => {
                if descriptor(expected.key, &reply)? != expected {
                    return Err(RecordError::FinalMismatch { key: expected.key }.into());
                }
                Ok(true)
            }
            Err(TransferError::Client(error))
                if !wait
                    && (retries(&error) || matches!(error, IggyError::ClusterOperationActive)) =>
            {
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    async fn request_rounds(
        &self,
        key: PartitionKey,
        step: WireImportPartitionStep,
        rounds: u32,
    ) -> Result<ImportPartitionResponse, TransferError> {
        let fence = matches!(step, WireImportPartitionStep::Fence { .. });
        let payload = ImportPartitionRequest {
            operation_id: self.binding.operation_id,
            generation: self.binding.generation.0,
            stream_id: key.stream.0,
            topic_id: key.topic.0,
            partition_id: key.partition.0,
            step,
        }
        .to_bytes();
        self.send_to_replicas(key, fence, rounds, |replica| {
            self.client.send_binary_request_to_replica_once(
                IMPORT_PARTITION_CODE,
                payload.clone(),
                replica,
            )
        })
        .await
    }

    async fn send_to_replicas<F>(
        &self,
        key: PartitionKey,
        fence: bool,
        rounds: u32,
        send: impl Fn(u8) -> F,
    ) -> Result<ImportPartitionResponse, TransferError>
    where
        F: Future<Output = Result<Bytes, IggyError>>,
    {
        let budget = PARTITION_REQUEST_PAUSE * PARTITION_REQUEST_ROUNDS;
        let deadline = Instant::now() + budget;
        let attempt = if rounds == 1 {
            PARTITION_REQUEST_PAUSE
        } else {
            budget / u32::try_from(self.replicas.len().max(1)).unwrap_or(u32::MAX)
        };
        let previous = self
            .leaders
            .lock()
            .ok()
            .and_then(|leaders| leaders.get(&key).copied());
        let mut start = previous
            .and_then(|id| self.replicas.iter().position(|&replica| id == replica))
            .unwrap_or(0);
        let mut last = IggyError::NotPrimary;
        for round in 0..rounds {
            if round > 0 {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining <= PARTITION_REQUEST_PAUSE {
                    break;
                }
                sleep(PARTITION_REQUEST_PAUSE).await;
            }
            for _ in 0..self.replicas.len() {
                let replica = self.replicas[start];
                start = (start + 1) % self.replicas.len();
                let now = Instant::now();
                if now >= deadline {
                    return Err(last.into());
                }
                let call = send(replica);
                match timeout_at(deadline.min(now + attempt), call)
                    .await
                    .unwrap_or(Err(IggyError::TransientNotCommitted))
                {
                    Ok(reply) => {
                        let response = ImportPartitionResponse::decode_from(&reply)
                            .map_err(|_| TransferError::UnexpectedReply { key })?;
                        // A topic counter or a completed fence may be answered by a follower.
                        if !matches!(response, ImportPartitionResponse::GroupCounter { .. })
                            && let Ok(mut leaders) = self.leaders.lock()
                        {
                            if fence {
                                let _hint = leaders.entry(key).or_insert(replica);
                            } else {
                                let _old = leaders.insert(key, replica);
                            }
                        }
                        return Ok(response);
                    }
                    Err(error)
                        if retries(&error)
                            || (fence && matches!(error, IggyError::ClusterOperationActive)) =>
                    {
                        // The known primary defers a submitted fence until its receipt commits.
                        // A repeated refusal on the receipt sweep still rotates to another replica.
                        if fence
                            && rounds == 1
                            && previous == Some(replica)
                            && error == IggyError::TransientNotAccepted
                        {
                            return Err(error.into());
                        }
                        if previous == Some(replica)
                            && let Ok(mut leaders) = self.leaders.lock()
                            && leaders.get(&key) == Some(&replica)
                        {
                            let _old = leaders.remove(&key);
                        }
                        if error != IggyError::NotPrimary {
                            last = error;
                            if rounds > 1 {
                                break;
                            }
                        }
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        }
        Err(last.into())
    }

    pub(crate) async fn check_coverage(&self, manifest: &Manifest) -> Result<(), TransferError> {
        if self.replicas.len() != 3
            || self
                .replicas
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                != 3
        {
            return Err(TransferError::ManifestMismatch);
        }
        let mut checks = stream::iter(manifest.partitions.iter().copied())
            .map(|expected| async move { self.check_partition_coverage(expected).await })
            .buffer_unordered(PARALLEL_PARTITIONS);
        while let Some(result) = checks.next().await {
            result?;
        }
        Ok(())
    }

    async fn check_partition_coverage(
        &self,
        expected: PartitionDescriptor,
    ) -> Result<(), TransferError> {
        let key = expected.key;
        let _producer_table = self.producers(key).await?;
        let payload = ImportPartitionRequest {
            operation_id: self.binding.operation_id,
            generation: self.binding.generation.0,
            stream_id: key.stream.0,
            topic_id: key.topic.0,
            partition_id: key.partition.0,
            step: WireImportPartitionStep::ReadLocalRange,
        }
        .to_bytes();
        for &replica in &self.replicas {
            let deadline = Instant::now() + PARTITION_REQUEST_PAUSE * PARTITION_REQUEST_ROUNDS;
            loop {
                let result = timeout_at(
                    deadline,
                    self.client.send_binary_request_to_replica_once(
                        IMPORT_PARTITION_CODE,
                        payload.clone(),
                        replica,
                    ),
                )
                .await
                .map_err(|_| IggyError::TransientNotCommitted)?;
                let response = match result {
                    Err(error) if retries(&error) && Instant::now() < deadline => {
                        sleep(PARTITION_REQUEST_PAUSE).await;
                        continue;
                    }
                    other => other?,
                };
                let reply = ImportPartitionResponse::decode_from(&response)
                    .map_err(|_| TransferError::UnexpectedReply { key })?;
                let actual = descriptor(key, &reply)?;
                if covered(expected, actual, replica)? {
                    break;
                }
                if Instant::now() >= deadline {
                    return Err(IggyError::TransientNotCommitted.into());
                }
                sleep(PARTITION_REQUEST_PAUSE).await;
            }
        }
        Ok(())
    }

    pub(crate) async fn read_end(&self, key: PartitionKey) -> Result<u64, TransferError> {
        Ok(self.read_descriptor(key).await?.retained.next_offset()?.0)
    }

    pub(super) async fn read_descriptor(
        &self,
        key: PartitionKey,
    ) -> Result<PartitionDescriptor, TransferError> {
        let response = self
            .partition_request(key, WireImportPartitionStep::ReadEnd)
            .await?;
        descriptor(key, &response)
    }

    /// Every stored offset of `key`, each table ascending.
    ///
    /// # Errors
    /// What [`Self::partition_request`] returns.
    pub async fn stored_offsets(
        &self,
        key: PartitionKey,
    ) -> Result<WireStoredOffsets, TransferError> {
        match self
            .partition_request(key, WireImportPartitionStep::ReadOffsets)
            .await?
        {
            ImportPartitionResponse::Offsets(mut offsets) => {
                offsets.consumers.sort_unstable();
                offsets.groups.sort_unstable();
                offsets.external_groups.sort_unstable();
                Ok(offsets)
            }
            ImportPartitionResponse::Appended { .. }
            | ImportPartitionResponse::Installed { .. }
            | ImportPartitionResponse::End { .. }
            | ImportPartitionResponse::Producers(_)
            | ImportPartitionResponse::GroupCounter { .. } => {
                Err(TransferError::UnexpectedReply { key })
            }
        }
    }

    /// Up to `count` messages of `key` from `strategy` on.
    ///
    /// # Errors
    /// [`TransferError::Client`] when the poll is refused.
    pub async fn poll(
        &self,
        key: PartitionKey,
        strategy: PollingStrategy,
        count: u32,
    ) -> Result<Vec<ChunkMessage>, TransferError> {
        let polled = self
            .client
            .poll_messages(
                &Identifier::numeric(key.stream.0)?,
                &Identifier::numeric(key.topic.0)?,
                key.partition.0,
                &Consumer::new(Identifier::numeric(TRANSFER_CONSUMER)?),
                &strategy,
                PollOptions {
                    count,
                    max_bytes: PAGE_BYTES,
                    ..PollOptions::default()
                },
            )
            .await?;
        Ok(polled
            .messages
            .into_iter()
            .map(ChunkMessage::from)
            .collect())
    }

    async fn group_counter(&self, key: PartitionKey) -> Result<u64, TransferError> {
        match self
            .partition_request(key, WireImportPartitionStep::ReadGroupCounter)
            .await?
        {
            ImportPartitionResponse::GroupCounter {
                next_consumer_group_id,
            } => Ok(next_consumer_group_id),
            ImportPartitionResponse::Appended { .. }
            | ImportPartitionResponse::Installed { .. }
            | ImportPartitionResponse::End { .. }
            | ImportPartitionResponse::Producers(_)
            | ImportPartitionResponse::Offsets(_) => Err(TransferError::UnexpectedReply { key }),
        }
    }
}

impl<'l, 'c> PartitionExport<'l, 'c> {
    /// The export of `key`, a partition `manifest` describes.
    ///
    /// # Errors
    /// What [`Manifest::descriptor`] refuses.
    pub fn new(
        link: &'l ClusterLink<'c>,
        manifest: &Manifest,
        key: PartitionKey,
    ) -> Result<Self, TransferError> {
        let retained = manifest.descriptor(key)?.retained;
        let next_offset = retained.chain_start()?.0;
        let end_offset = retained.next_offset()?.0;
        Ok(Self {
            link,
            manifest: manifest.digest,
            key,
            next_offset,
            end_offset,
            ordinal: 0,
            previous: genesis(manifest.digest, key),
        })
    }

    pub(super) fn resume(
        link: &'l ClusterLink<'c>,
        manifest: &Manifest,
        chain: &super::records::ChunkChain,
        retained: RetainedRange,
    ) -> Result<Self, TransferError> {
        let key = chain.key();
        let initial = manifest.descriptor(key)?.retained;
        let next_offset = chain.next_offset().0;
        let end_offset = retained.next_offset()?.0;
        if retained.chain_start()? != initial.chain_start()?
            || end_offset < initial.next_offset()?.0
            || next_offset < initial.chain_start()?.0
            || next_offset > end_offset
        {
            return Err(RecordError::FinalMismatch { key }.into());
        }
        Ok(Self {
            link,
            manifest: manifest.digest,
            key,
            next_offset,
            end_offset,
            ordinal: chain.next_ordinal(),
            previous: chain.last_digest(),
        })
    }

    /// The next chunk, `None` once the retained range is read.
    ///
    /// # Errors
    /// [`TransferError::MissingMessages`] when the partition returns less
    /// than its descriptor states, and what a poll or a chunk refuses.
    pub async fn next_chunk(&mut self) -> Result<Option<MessageChunk>, TransferError> {
        Ok(self.next_with_root(None).await?.map(|(chunk, _)| chunk))
    }

    pub(super) async fn next_with_root(
        &mut self,
        root: Option<Digest>,
    ) -> Result<Option<(MessageChunk, Option<Digest>)>, TransferError> {
        if self.next_offset >= self.end_offset {
            return Ok(None);
        }
        let count = u32::try_from(self.end_offset - self.next_offset)
            .unwrap_or(u32::MAX)
            .min(PAGE_MESSAGES);
        let mut messages = self
            .link
            .poll(self.key, PollingStrategy::offset(self.next_offset), count)
            .await?;
        messages.retain(|message| message.offset.0 < self.end_offset);
        let starts_here = messages
            .first()
            .is_some_and(|message| message.offset.0 == self.next_offset);
        if !starts_here {
            return Err(TransferError::MissingMessages {
                key: self.key,
                offset: self.next_offset,
            });
        }
        let manifest = self.manifest;
        let key = self.key;
        let ordinal = self.ordinal;
        let previous = self.previous;
        let (chunk, extended) = tokio::task::spawn_blocking(move || {
            MessageChunk::new_with_root(manifest, key, ordinal, previous, messages, root)
        })
        .await
        .map_err(|source| TransferError::Worker { key, source })??;
        self.next_offset = chunk.interval.next()?.0;
        self.ordinal += 1;
        self.previous = chunk.digest();
        Ok(Some((chunk, extended)))
    }
}

/// The manifest of the frozen source under `identity`.
///
/// # Errors
/// What [`read_catalog`] and [`Manifest::new`] refuse.
pub async fn export_manifest(
    link: &ClusterLink<'_>,
    identity: TransferIdentity,
    mapping: &UserMapping,
) -> Result<Manifest, TransferError> {
    let catalog = read_catalog(link, CatalogSide::Source(mapping)).await?;
    let partitions =
        in_catalog_order(catalog.partitions().map(|key| link.read_descriptor(key))).await?;
    Ok(Manifest::new(identity, catalog, partitions)?)
}

fn covered(
    expected: PartitionDescriptor,
    actual: PartitionDescriptor,
    replica: u8,
) -> Result<bool, TransferError> {
    if actual.deleted_up_to_offset != expected.deleted_up_to_offset
        || actual.retained.chain_start()? != expected.retained.chain_start()?
    {
        return Err(TransferError::RangeConflict {
            key: expected.key,
            replica,
            expected: expected.retained,
            actual: actual.retained,
        });
    }
    Ok(actual.retained.next_offset()? >= expected.retained.next_offset()?)
}

fn descriptor(
    key: PartitionKey,
    reply: &ImportPartitionResponse,
) -> Result<PartitionDescriptor, TransferError> {
    let ImportPartitionResponse::End {
        start_offset,
        next_offset,
        deleted_up_to_offset,
    } = *reply
    else {
        return Err(TransferError::UnexpectedReply { key });
    };
    if start_offset > next_offset
        || (deleted_up_to_offset != 0 && deleted_up_to_offset >= start_offset)
    {
        return Err(RecordError::FinalMismatch { key }.into());
    }
    let retained = if next_offset == 0 {
        RetainedRange::NeverWritten
    } else if start_offset == next_offset {
        RetainedRange::Emptied {
            next_offset: MessageOffset(next_offset),
        }
    } else {
        RetainedRange::Messages(OffsetInterval::new(
            MessageOffset(start_offset),
            MessageOffset(next_offset - 1),
        )?)
    };
    Ok(PartitionDescriptor {
        key,
        retained,
        deleted_up_to_offset,
    })
}

/// The offsets record of `key` under `manifest`, empty tables included.
///
/// # Errors
/// What [`ClusterLink::stored_offsets`] and [`OffsetsRecord::validate`]
/// refuse.
pub async fn export_offsets(
    link: &ClusterLink<'_>,
    manifest: &Manifest,
    key: PartitionKey,
) -> Result<OffsetsRecord, TransferError> {
    read_offsets(link, manifest.digest, key).await
}

async fn read_offsets(
    link: &ClusterLink<'_>,
    manifest: Digest,
    key: PartitionKey,
) -> Result<OffsetsRecord, TransferError> {
    let offsets = link.stored_offsets(key).await?;
    let record = OffsetsRecord {
        manifest,
        key,
        consumers: offsets
            .consumers
            .iter()
            .map(|entry| ConsumerOffset {
                consumer: ConsumerId(entry.id),
                offset: MessageOffset(entry.offset),
            })
            .collect(),
        groups: group_offsets(&offsets.groups),
        external_groups: group_offsets(&offsets.external_groups),
    };
    record.validate()?;
    Ok(record)
}

/// The catalog a cluster serves, as `side` reads it.
///
/// # Errors
/// [`TransferError::UnmappedUser`] for a source user the mapping does not
/// name, and what a read or [`Catalog::validate`] refuses.
pub async fn read_catalog(
    link: &ClusterLink<'_>,
    side: CatalogSide<'_>,
) -> Result<Catalog, TransferError> {
    let client = link.client;
    if client.get_me().await?.user_id != Some(DEFAULT_ROOT_USER_ID) {
        return Err(IggyError::Unauthorized.into());
    }
    let mut streams = client.get_streams().await?;
    streams.sort_unstable_by_key(|stream| stream.id);
    let mut catalog = Catalog::default();
    for stream in streams {
        let stream_id = Identifier::numeric(stream.id)?;
        let mut topics = client.get_topics(&stream_id).await?;
        if topics.len() != stream.topics_count as usize {
            return Err(TransferError::ManifestMismatch);
        }
        topics.sort_unstable_by_key(|topic| topic.id);
        let stream_id = &stream_id;
        let entries = in_catalog_order(topics.into_iter().map(|topic| async move {
            let topic_id = Identifier::numeric(topic.id)?;
            let mut groups = client.get_consumer_groups(stream_id, &topic_id).await?;
            groups.sort_unstable_by_key(|group| group.id);
            let counter_key = PartitionKey {
                stream: StreamId(stream.id),
                topic: TopicId(topic.id),
                partition: PartitionId(0),
            };
            Ok(TopicEntry {
                id: TopicId(topic.id),
                name: topic.name,
                created_at_us: topic.created_at.as_micros(),
                options: option_entries(&topic.options),
                partitions_count: topic.partitions_count,
                consumer_groups: groups
                    .into_iter()
                    .map(|group| ConsumerGroupEntry {
                        id: ConsumerGroupId(group.id),
                        name: group.name,
                    })
                    .collect(),
                next_consumer_group_id: link.group_counter(counter_key).await?,
            })
        }))
        .await?;
        catalog.streams.push(StreamEntry {
            id: StreamId(stream.id),
            name: stream.name,
            created_at_us: stream.created_at.as_micros(),
            options: option_entries(&stream.options),
            topics: entries,
        });
    }
    catalog.users = read_users(client, side).await?;
    catalog.validate()?;
    Ok(catalog)
}

/// The logical root of what the cluster of `link` serves under `catalog`,
/// from its own reads.
///
/// # Errors
/// What a read or the [`RootBuilder`] refuses.
pub async fn logical_root(
    link: &ClusterLink<'_>,
    catalog: &Catalog,
) -> Result<Digest, TransferError> {
    readback(link, catalog, None, Readback::Unfenced)
        .await
        .map(|(root, _)| root)
}

#[derive(Debug, Clone, Copy)]
pub(super) enum Readback {
    Unfenced,
    Fenced,
}

async fn in_catalog_order<T, F>(reads: impl Iterator<Item = F>) -> Result<Vec<T>, TransferError>
where
    F: Future<Output = Result<T, TransferError>>,
{
    let mut completed: Vec<_> = stream::iter(reads.enumerate())
        .map(|(index, read)| async move { read.await.map(|value| (index, value)) })
        .buffer_unordered(PARALLEL_PARTITIONS)
        .try_collect()
        .await?;
    completed.sort_unstable_by_key(|(index, _)| *index);
    Ok(completed.into_iter().map(|(_, value)| value).collect())
}

pub(super) async fn readback(
    link: &ClusterLink<'_>,
    catalog: &Catalog,
    expected: Option<&FinalManifest>,
    mode: Readback,
) -> Result<(Digest, u64), TransferError> {
    let (root, partitions) = readback_partitions(link, catalog, expected, mode).await?;
    let payload_bytes = partitions
        .iter()
        .fold(0u64, |total, (_, bytes)| total.saturating_add(*bytes));
    Ok((root, payload_bytes))
}

/// The logical root and the payload bytes of each partition in catalog order.
pub(super) async fn readback_partitions(
    link: &ClusterLink<'_>,
    catalog: &Catalog,
    expected: Option<&FinalManifest>,
    mode: Readback,
) -> Result<(Digest, Vec<(PartitionKey, u64)>), TransferError> {
    let mut payload_bytes = Vec::new();
    let mut builder = RootBuilder::new(catalog)?;
    let partitions = in_catalog_order(catalog.partitions().enumerate().map(
        |(index, key)| async move {
            let entry = expected
                .map(|record| {
                    record
                        .partitions
                        .get(index)
                        .filter(|entry| entry.key == key)
                        .ok_or(TransferError::ManifestMismatch)
                })
                .transpose()?;
            let end = match (mode, entry) {
                (Readback::Fenced, Some(entry)) => Some(entry.retained.next_offset()?.0),
                _ => None,
            };
            let start = if entry.is_none() {
                let descriptor = link.read_descriptor(key).await?;
                PollingStrategy::offset(descriptor.retained.chain_start()?.0)
            } else {
                PollingStrategy::first()
            };
            let (partition, bytes) = read_partition(link, key, start, end).await?;
            Ok((partition, bytes, key, entry))
        },
    ))
    .await?;
    // Only the compact message hashes wait for earlier partitions. Bound
    // the larger offset tables to one window while folding in catalog order.
    let manifest = expected.map_or(Digest([0; 32]), |record| record.manifest);
    let mut reads = stream::iter(partitions)
        .map(|(partition, bytes, key, entry)| async move {
            let offsets = read_offsets(link, manifest, key).await?;
            if let Some(entry) = entry
                && offsets.digest() != entry.offsets
            {
                return Err(TransferError::OffsetsDiffer { key });
            }
            Ok((partition, bytes, offsets, key))
        })
        .buffered(PARALLEL_PARTITIONS);
    while let Some((partition, bytes, offsets, key)) = reads.try_next().await? {
        builder.read_partition(partition)?;
        payload_bytes.push((key, bytes));
        let _range = builder.end_partition(
            &offsets.consumers,
            &offsets.groups,
            &offsets.external_groups,
        )?;
    }
    Ok((builder.finish()?, payload_bytes))
}

async fn read_partition(
    link: &ClusterLink<'_>,
    key: PartitionKey,
    mut strategy: PollingStrategy,
    fenced_end: Option<u64>,
) -> Result<(OpenPartition, u64), TransferError> {
    let mut partition = OpenPartition::new(key);
    let mut bytes = 0u64;
    while fenced_end != Some(0) {
        let messages = link.poll(key, strategy, PAGE_MESSAGES).await?;
        let Some(last) = messages.last() else { break };
        let next = last
            .offset
            .0
            .checked_add(1)
            .ok_or(RecordError::OffsetOverflow {
                offset: last.offset.0,
            })?;
        (partition, bytes) = tokio::task::spawn_blocking(move || {
            for message in &messages {
                partition.message(message)?;
                bytes = bytes.saturating_add(message.payload.len() as u64);
            }
            Ok::<_, RootError>((partition, bytes))
        })
        .await
        .map_err(|source| TransferError::Worker { key, source })??;
        if let Some(end) = fenced_end {
            if next > end {
                return Err(RecordError::FinalMismatch { key }.into());
            }
            if next == end {
                break;
            }
        }
        strategy = PollingStrategy::offset(next);
    }
    Ok((partition, bytes))
}

fn group_offsets(entries: &[WireStoredOffset]) -> Vec<GroupOffset> {
    entries
        .iter()
        .map(|entry| GroupOffset {
            group: ConsumerGroupId(entry.id),
            offset: MessageOffset(entry.offset),
        })
        .collect()
}

impl From<IggyMessage> for ChunkMessage {
    fn from(message: IggyMessage) -> Self {
        Self {
            offset: MessageOffset(message.header.offset),
            id: message.header.id,
            timestamp: message.header.timestamp,
            origin_timestamp: message.header.origin_timestamp,
            user_headers: message.user_headers.unwrap_or_default(),
            payload: message.payload,
        }
    }
}

async fn read_users(
    client: &IggyClient,
    side: CatalogSide<'_>,
) -> Result<Vec<UserEntry>, TransferError> {
    let mut users = client.get_users().await?;
    users.sort_unstable_by_key(|user| user.id);
    let mut entries = Vec::with_capacity(users.len());
    for user in users {
        if matches!(side, CatalogSide::Target) && user.id == DEFAULT_ROOT_USER_ID {
            continue;
        }
        let details = client
            .get_user(&Identifier::numeric(user.id)?)
            .await?
            .ok_or(IggyError::ResourceNotFound(user.username.clone()))?;
        let (target_id, username) = match side {
            CatalogSide::Source(mapping) => {
                let target =
                    mapping
                        .get(&user.username)
                        .ok_or_else(|| TransferError::UnmappedUser {
                            username: user.username.clone(),
                        })?;
                (target.id, target.username.clone())
            }
            CatalogSide::Target => (user.id, user.username.clone()),
        };
        entries.push(UserEntry {
            source_id: UserId(user.id),
            target_id: UserId(target_id),
            username,
            active: details.status == UserStatus::Active,
            permissions: details
                .permissions
                .map(|permissions| permissions_to_wire(&permissions).to_bytes().to_vec()),
        });
    }
    entries.sort_unstable_by_key(|entry| entry.target_id);
    Ok(entries)
}

fn option_entries(options: &ResourceOptions) -> Vec<OptionEntry> {
    let mut entries = options
        .iter()
        .map(|(key, option)| OptionEntry {
            key: HeaderBytes {
                kind: key.kind().as_code(),
                bytes: key.as_bytes().to_vec(),
            },
            value: HeaderBytes {
                kind: option.value.kind().as_code(),
                bytes: option.value.as_bytes().to_vec(),
            },
            explicit: option.explicit,
        })
        .collect::<Vec<_>>();
    entries.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    entries
}

const fn retries(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::NotPrimary
            | IggyError::TransientNotAccepted
            | IggyError::TransientNotCommitted
            | IggyError::ShardCommunicationError
            | IggyError::ClusterOperationNotFound
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use tokio::sync::Notify;
    use tokio::time::timeout;

    #[tokio::test(start_paused = true)]
    async fn given_a_timeout_and_a_transient_refusal_when_fencing_should_try_every_replica_once() {
        let client = IggyClient::default();
        let link = ClusterLink {
            client: &client,
            replicas: vec![0, 1, 2],
            leaders: Mutex::default(),
            binding: MigrationBinding {
                operation_id: 1,
                generation: PlanGeneration(1),
            },
        };
        let key = PartitionKey {
            stream: StreamId(1),
            topic: TopicId(1),
            partition: PartitionId(0),
        };
        let tried = RefCell::new(Vec::new());
        let reply = link
            .send_to_replicas(key, true, 1, |replica| {
                tried.borrow_mut().push(replica);
                async move {
                    match replica {
                        0 => std::future::pending().await,
                        1 => Err(IggyError::TransientNotAccepted),
                        _ => Ok(ImportPartitionResponse::End {
                            start_offset: 0,
                            next_offset: 42,
                            deleted_up_to_offset: 0,
                        }
                        .to_bytes()),
                    }
                }
            })
            .await;
        assert_eq!(tried.into_inner(), [0, 1, 2]);
        assert_eq!(
            reply.unwrap(),
            ImportPartitionResponse::End {
                start_offset: 0,
                next_offset: 42,
                deleted_up_to_offset: 0
            }
        );
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_slow_first_partition_when_hashing_should_start_later_reads_and_preserve_order()
    {
        let wait = Notify::new();
        let indices = 0..=PARALLEL_PARTITIONS;
        let reads = indices.clone().map(|index| {
            let wait = &wait;
            async move {
                if index == 0 {
                    wait.notified().await;
                } else if index == PARALLEL_PARTITIONS {
                    wait.notify_one();
                }
                Ok(index)
            }
        });
        let result = timeout(Duration::from_secs(1), in_catalog_order(reads))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result, indices.collect::<Vec<_>>());
    }

    #[test]
    fn given_an_authoritative_range_when_exporting_should_preserve_the_watermark_and_both_bounds() {
        let key = PartitionKey {
            stream: StreamId(1),
            topic: TopicId(1),
            partition: PartitionId(0),
        };
        let observed = |start_offset, next_offset, deleted_up_to_offset| {
            descriptor(
                key,
                &ImportPartitionResponse::End {
                    start_offset,
                    next_offset,
                    deleted_up_to_offset,
                },
            )
        };
        let full = observed(10, 12, 9).unwrap();
        assert_eq!(full.deleted_up_to_offset, 9);
        assert_eq!(full.retained.chain_start().unwrap(), MessageOffset(10));
        assert_eq!(full.retained.next_offset().unwrap(), MessageOffset(12));
        assert_eq!(
            observed(0, 0, 0).unwrap().retained,
            RetainedRange::NeverWritten
        );
        assert_eq!(
            observed(42, 42, 40).unwrap().retained,
            RetainedRange::Emptied {
                next_offset: MessageOffset(42)
            }
        );
        assert!(observed(43, 42, 40).is_err());
        assert!(observed(10, 12, 10).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_known_leader_when_a_fence_is_pending_should_keep_the_hint_and_retry_other_replicas()
     {
        let client = IggyClient::default();
        let key = PartitionKey {
            stream: StreamId(1),
            topic: TopicId(1),
            partition: PartitionId(0),
        };
        let link = ClusterLink {
            client: &client,
            replicas: vec![0, 1, 2],
            leaders: Mutex::new(BTreeMap::from([(key, 1)])),
            binding: MigrationBinding {
                operation_id: 1,
                generation: PlanGeneration(1),
            },
        };
        let tried = RefCell::new(Vec::new());
        let reply = link
            .send_to_replicas(key, true, 1, |replica| {
                tried.borrow_mut().push(replica);
                async move {
                    if replica == 1 {
                        Err(IggyError::TransientNotAccepted)
                    } else {
                        Err(IggyError::NotPrimary)
                    }
                }
            })
            .await;
        assert!(matches!(
            reply,
            Err(TransferError::Client(IggyError::TransientNotAccepted))
        ));
        assert_eq!(tried.take(), [1]);
        assert_eq!(link.leaders.lock().unwrap().get(&key), Some(&1));
        let _receipt = link
            .send_to_replicas(key, true, 1, |replica| {
                tried.borrow_mut().push(replica);
                async move {
                    if replica == 1 {
                        Err(IggyError::NotPrimary)
                    } else {
                        Ok(ImportPartitionResponse::End {
                            start_offset: 10,
                            next_offset: 12,
                            deleted_up_to_offset: 9,
                        }
                        .to_bytes())
                    }
                }
            })
            .await
            .unwrap();
        assert_eq!(tried.take(), [1, 2]);
        assert_eq!(link.leaders.lock().unwrap().get(&key), Some(&2));

        let _after_disconnect = link
            .send_to_replicas(key, true, 2, |replica| {
                tried.borrow_mut().push(replica);
                async move {
                    if replica == 2 {
                        Err(IggyError::TransientNotAccepted)
                    } else {
                        Ok(ImportPartitionResponse::End {
                            start_offset: 10,
                            next_offset: 12,
                            deleted_up_to_offset: 9,
                        }
                        .to_bytes())
                    }
                }
            })
            .await
            .unwrap();
        assert_eq!(tried.take(), [2, 0]);
        assert_eq!(link.leaders.lock().unwrap().get(&key), Some(&0));
    }
}
