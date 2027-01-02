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

//! Shared recovery of the WAL cursor and the segment files it owns.

use super::{
    PartitionIdentity, PartitionRecoveryError, PartitionRecoveryRefusal, PlannedSegment,
    RecoveredLog, RecoveredSegment, RecoverySource, ScanScratch, SegmentFiles, SegmentLoad,
    open_planned_segment, plan_local_segment, recover_segments,
};
use crate::segment::SegmentLocation;
use crate::segment_chain::{
    Chain, ChainError, ChainRecord, ObjectPrefix, SegmentHashes, SegmentRecord, object_prefix,
    read_chain_with_storage,
};
use crate::state_transfer::LocalExpiry;
use crate::{PartitionPersistence, PartitionsConfig, WalStorage};
use iggy_binary_protocol::PrepareHeader;
use iggy_common::{IggyError, PartitionStats, TopicRuntimeOptions};
use journal::durable_storage::DurableStorage;
use journal::partition_journal::{SegmentCheckpointExtent, SegmentPosition};
use journal::read_only_storage::ReadOnlyStorage;
use server_common::Message;
use server_common::disk_io::DiskIo;
use server_common::sharding::IggyNamespace;
use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use tracing::error;

/// Recover a partition's segment layout with exclusive access to its opened
/// WAL. A legacy checkpoint on a live seal can move both the WAL and local
/// log to a new empty tail before replay starts.
///
/// For a replicated partition, pass the merged WAL prepares so that a
/// retained segment change is used only if the recovered chain proves it
/// committed.
///
/// # Errors
///
/// As [`super::load_persisted_segments_with_checkpoint`], or if the sealed boundary
/// cannot safely be repaired or durably published.
pub async fn load_wal_segments(
    config: &PartitionsConfig,
    namespace: IggyNamespace,
    runtime: TopicRuntimeOptions,
    stats: &PartitionStats,
    wal: &mut PartitionPersistence,
    evidence: WalRecoveryEvidence,
    replicated_prepares: Option<&[Message<PrepareHeader>]>,
) -> Result<RecoveredLog, PartitionRecoveryError> {
    let storage = wal.storage().to_owned();
    load_wal_segments_with_storage(
        &storage,
        config,
        namespace,
        runtime,
        stats,
        wal,
        evidence,
        replicated_prepares,
    )
    .await
}

/// Recover the segment layout on the same filesystem as the verified WAL.
///
/// # Errors
/// As [`load_wal_segments`].
#[expect(
    clippy::too_many_arguments,
    reason = "explicit WAL, recovery evidence and filesystem"
)]
pub async fn load_wal_segments_with_storage(
    storage: &WalStorage,
    config: &PartitionsConfig,
    namespace: IggyNamespace,
    runtime: TopicRuntimeOptions,
    stats: &PartitionStats,
    wal: &mut PartitionPersistence,
    evidence: WalRecoveryEvidence,
    replicated_prepares: Option<&[Message<PrepareHeader>]>,
) -> Result<RecoveredLog, PartitionRecoveryError> {
    let files = SegmentFiles::for_topic(runtime);
    recover_segments(
        config,
        namespace,
        runtime.effective_segment_size(),
        runtime.durability.is_persisted(),
        stats,
        RecoveryCheckpoint::Wal {
            wal,
            evidence,
            replicated_prepares,
        },
        RecoverySource { storage, files },
    )
    .await
}

pub(super) enum RecoveryCheckpoint<'a> {
    Position(Option<SegmentPosition>, Option<ObjectPrefix>),
    Wal {
        wal: &'a mut PartitionPersistence,
        evidence: WalRecoveryEvidence,
        replicated_prepares: Option<&'a [Message<PrepareHeader>]>,
    },
}

pub(super) struct RecoveryInput<'a> {
    pub(super) checkpoint: Option<SegmentPosition>,
    pub(super) wal: Option<&'a mut PartitionPersistence>,
    pub(super) replicated_prepares: Option<&'a [Message<PrepareHeader>]>,
    pub(super) evidence: WalRecoveryEvidence,
}

impl<'a> RecoveryCheckpoint<'a> {
    pub(super) async fn resolve(
        self,
        identity: PartitionIdentity<'_>,
        files: SegmentFiles,
    ) -> Result<RecoveryInput<'a>, PartitionRecoveryError> {
        Ok(match self {
            Self::Position(checkpoint, expected) => {
                let evidence = WalRecoveryEvidence::read_for(identity, expected, 0).await?;
                if expected.is_none() && files == SegmentFiles::TieredLogs {
                    evidence.verify_trim_owner(identity).await?;
                }
                RecoveryInput {
                    checkpoint,
                    wal: None,
                    replicated_prepares: None,
                    evidence,
                }
            }
            Self::Wal {
                wal,
                evidence,
                replicated_prepares,
            } => RecoveryInput {
                checkpoint: wal.segment_checkpoint(),
                wal: Some(wal),
                replicated_prepares,
                evidence,
            },
        })
    }
}

/// The validated local chain and durable committed offset, shared by WAL
/// and segment recovery before either changes the on-disk layout.
pub struct WalRecoveryEvidence {
    pub(super) chain: Option<Chain>,
    pub(super) live: BTreeMap<u64, ChainRecord>,
    pub(super) committed_frontier: u64,
    created_revision: Option<u64>,
}

impl WalRecoveryEvidence {
    /// Read the chain before the WAL opens. A missing chain is allowed; a
    /// present one must belong to this partition incarnation.
    ///
    /// # Errors
    /// An I/O failure or an invalid or foreign chain.
    pub async fn read(
        partition_path: &str,
        namespace: IggyNamespace,
        created_revision: u64,
        committed_frontier: u64,
        disk_io: DiskIo,
    ) -> Result<Self, PartitionRecoveryError> {
        Self::read_with_storage(
            &WalStorage::new(disk_io),
            partition_path,
            namespace,
            created_revision,
            committed_frontier,
        )
        .await
    }

    /// Read the chain from the filesystem that holds the WAL.
    ///
    /// # Errors
    /// As [`Self::read`].
    pub async fn read_with_storage(
        storage: &WalStorage,
        partition_path: &str,
        namespace: IggyNamespace,
        created_revision: u64,
        committed_frontier: u64,
    ) -> Result<Self, PartitionRecoveryError> {
        let identity = PartitionIdentity {
            storage,
            partition_path,
            stream_id: namespace.stream_id(),
            topic_id: namespace.topic_id(),
            partition_id: namespace.partition_id(),
        };
        Self::read_for(
            identity,
            Some(object_prefix(namespace, created_revision)),
            committed_frontier,
        )
        .await
    }

    pub(super) async fn read_for(
        identity: PartitionIdentity<'_>,
        expected: Option<ObjectPrefix>,
        committed_frontier: u64,
    ) -> Result<Self, PartitionRecoveryError> {
        let chain = read_partition_chain(identity).await?;
        if let (Some(expected), Some(chain)) = (expected, chain.as_ref())
            && chain.prefix != expected
        {
            return Err(identity.refusal(PartitionRecoveryRefusal::ForeignChain {
                recorded: chain.prefix,
            }));
        }
        let live = chain.as_ref().map_or_default(Chain::live_segments);
        Ok(Self {
            chain,
            live,
            committed_frontier,
            created_revision: expected.map(|prefix| prefix.created_revision),
        })
    }

    // The position-only API supplies no incarnation. Do not let it unlink a
    // reused partition's files on the strength of the chain's own header.
    async fn verify_trim_owner(
        &self,
        identity: PartitionIdentity<'_>,
    ) -> Result<(), PartitionRecoveryError> {
        let Some(chain) = self.chain.as_ref() else {
            return Ok(());
        };
        let Some(trim_point) = chain.trim_point() else {
            return Ok(());
        };
        let marker = crate::partition_storage::read_revision_record_with_storage(
            identity.storage,
            identity.partition_path,
            crate::partition_storage::CREATED_REVISION_FILE,
        )
        .await
        .map_err(|source| {
            error!(partition_path = identity.partition_path, %source, "cannot read the incarnation for tiered trim recovery");
            IggyError::CannotReadFile
        })?;
        let Some(marker) = marker else {
            return Err(
                identity.refusal(PartitionRecoveryRefusal::TrimWithoutIncarnation { trim_point })
            );
        };
        let namespace =
            IggyNamespace::new(identity.stream_id, identity.topic_id, identity.partition_id);
        if chain.prefix != object_prefix(namespace, marker.revision) {
            return Err(identity.refusal(PartitionRecoveryRefusal::ForeignChain {
                recorded: chain.prefix,
            }));
        }
        Ok(())
    }

    pub(super) async fn local_expiry(
        &self,
        identity: PartitionIdentity<'_>,
    ) -> Result<Option<LocalExpiry>, PartitionRecoveryError> {
        let Some(revision) = self.created_revision else {
            return Ok(None);
        };
        let namespace =
            IggyNamespace::new(identity.stream_id, identity.topic_id, identity.partition_id);
        let directory = identity.partition_path;
        matching_local_expiry(identity.storage, directory, namespace, revision)
            .await
            .map_err(|source| {
                error!(directory, %source, "failed to read the local expiry during recovery");
                IggyError::CannotReadFile.into()
            })
    }

    pub(super) async fn retained_front(
        &self,
        identity: PartitionIdentity<'_>,
    ) -> Result<Option<crate::state_transfer::RetainedFront>, PartitionRecoveryError> {
        let Some(revision) = self.created_revision else {
            return Ok(None);
        };
        let namespace =
            IggyNamespace::new(identity.stream_id, identity.topic_id, identity.partition_id);
        let directory = identity.partition_path;
        let front = match crate::state_transfer::RetainedFront::read_with_storage(
            identity.storage,
            directory,
        )
        .await
        {
            Ok(front) => front,
            Err(source) if source.kind() == io::ErrorKind::InvalidData => {
                return Err(identity.refusal(PartitionRecoveryRefusal::CorruptRetainedFront));
            }
            Err(source) => {
                error!(directory, %source, "failed to read the retained front during recovery");
                return Err(IggyError::CannotReadFile.into());
            }
        };
        Ok(front.filter(|front| front.group == namespace.inner() && front.incarnation == revision))
    }

    /// Check an initialized directory that lost both its chain and its last public log.
    /// WAL open can recreate a public name, so inspect a private overlay before writable
    /// recovery. An interrupted sweep of an unowned empty successor leaves the WAL tail
    /// on the full checkpoint that local retention retired.
    ///
    /// # Errors
    /// Returns a read error or a failure to verify the partition WAL.
    pub async fn has_expired_wal_tail(
        directory: &str,
        namespace: IggyNamespace,
        created_revision: u64,
    ) -> io::Result<bool> {
        Self::has_expired_wal_tail_with_storage(
            &WalStorage::default(),
            directory,
            namespace,
            created_revision,
        )
        .await
    }

    /// Check the local expiry and verify the recovered WAL tail in a private view.
    ///
    /// # Errors
    /// As [`Self::has_expired_wal_tail`].
    pub async fn has_expired_wal_tail_with_storage(
        storage: &WalStorage,
        directory: &str,
        namespace: IggyNamespace,
        created_revision: u64,
    ) -> io::Result<bool> {
        let root = Path::new(directory);
        #[cfg(feature = "simulator")]
        if let WalStorage::Injected(_) = storage {
            let private = storage.inspection_copy().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::Unsupported,
                    "the injected filesystem has no private recovery view",
                )
            })?;
            let Some(expiry) =
                matching_local_expiry(&private, directory, namespace, created_revision).await?
            else {
                return Ok(false);
            };
            return Self::verify_expired_tail(private, root, namespace, created_revision, expiry)
                .await;
        }
        let Some(expiry) =
            matching_local_expiry(storage, directory, namespace, created_revision).await?
        else {
            return Ok(false);
        };
        Self::verify_expired_tail(
            ReadOnlyStorage::new(root)?,
            root,
            namespace,
            created_revision,
            expiry,
        )
        .await
    }

    async fn verify_expired_tail<S: DurableStorage + Clone>(
        private: S,
        root: &Path,
        namespace: IggyNamespace,
        created_revision: u64,
        expiry: LocalExpiry,
    ) -> io::Result<bool> {
        let (wal, _) = Box::pin(PartitionPersistence::open_with_storage(
            &root.join(format!("prepares-{created_revision}")),
            namespace.inner(),
            created_revision,
            private,
        ))
        .await?;
        Ok(wal.segment_checkpoint_is_full()
            && wal.segment_checkpoint().is_some_and(|cursor| {
                cursor.start_offset >= expiry.start
                    && cursor.next_offset.checked_sub(1) == Some(expiry.through)
                    && wal.recovered_segment_tail() == Some(cursor)
            }))
    }

    pub(crate) fn protect_seal(
        &self,
        checkpoint: SegmentPosition,
        extent: SegmentCheckpointExtent,
    ) -> bool {
        // A full checkpoint's speculative successor is ordinary WAL scratch
        // unless independent committed state proves the local WAL is behind.
        (extent == SegmentCheckpointExtent::Underfilled
            || self.committed_frontier > checkpoint.next_offset)
            && self
                .live
                .get(&checkpoint.start_offset)
                .and_then(ChainRecord::segment)
                .is_some_and(|seal| seal.end_offset.checked_add(1) == Some(checkpoint.next_offset))
    }

    pub(crate) const fn committed_frontier(&self) -> u64 {
        self.committed_frontier
    }
}

async fn matching_local_expiry(
    storage: &WalStorage,
    directory: &str,
    namespace: IggyNamespace,
    created_revision: u64,
) -> io::Result<Option<LocalExpiry>> {
    Ok(LocalExpiry::read_with_storage(storage, directory)
        .await?
        .filter(|expiry| {
            expiry.group == namespace.inner() && expiry.incarnation == created_revision
        }))
}

pub(super) struct SealedTailRepair {
    checkpoint: SegmentPosition,
    retained_commit: Option<u64>,
}

impl SealedTailRepair {
    pub(super) async fn publish<S: DurableStorage>(
        self,
        load: &SegmentLoad<'_>,
        wal: &mut PartitionPersistence<S>,
    ) -> Result<SegmentPosition, PartitionRecoveryError> {
        let cursor = self.checkpoint;
        let identity = load.identity;
        wal.roll_sealed_checkpoint(cursor, self.retained_commit, |next| async move {
            if let Some((storage, directory)) = load.overlay {
                if let Some(anchor) = crate::segment_anchor::plan_wal_gap_anchor(
                    identity.storage,
                    identity.partition_path,
                    cursor,
                    next.start_offset,
                )
                .await? {
                    super::inspection::replace_projected_file(
                        storage, directory, &format!("{:020}.anchor", next.start_offset), &anchor.to_bytes(),
                    ).await?;
                }
                Ok(())
            } else {
                crate::segment_anchor::anchor_wal_gap_with_storage(
                    identity.storage,
                    identity.partition_path,
                    cursor,
                    next.start_offset,
                )
                .await
            }
        })
        .await
        .map_err(|error| {
            error!(partition_path = identity.partition_path, %error, "failed to move the WAL off a sealed checkpoint");
            if error.kind() == io::ErrorKind::InvalidData {
                sealed_checkpoint_refusal(identity, cursor, "the WAL cannot publish the successor")
            } else {
                IggyError::CannotSyncFile.into()
            }
        })
    }
}

pub(super) async fn open_recovered_segments(
    load: &SegmentLoad<'_>,
    planned: Vec<PlannedSegment>,
    stats: &PartitionStats,
    roll: Option<(SealedTailRepair, &mut PartitionPersistence)>,
    scratch: &mut ScanScratch,
) -> Result<Vec<RecoveredSegment>, PartitionRecoveryError> {
    let identity = load.identity;
    let mut recovered = Vec::with_capacity(planned.len() + usize::from(roll.is_some()));
    for plan in planned {
        recovered.push(open_planned_segment(identity, load.checkpoint, stats, plan).await?);
    }
    if let Some((repair, wal)) = roll {
        // On retry the old segment will no longer be the checkpoint. Finish
        // and sync its rebuilt index under the old cursor before moving it.
        let tail = publish_recovered_tail(load, wal, repair, scratch).await?;
        recovered
            .push(open_planned_segment(identity, wal.segment_checkpoint(), stats, tail).await?);
    }
    Ok(recovered)
}

async fn publish_recovered_tail(
    load: &SegmentLoad<'_>,
    wal: &mut PartitionPersistence,
    repair: SealedTailRepair,
    scratch: &mut ScanScratch,
) -> Result<PlannedSegment, PartitionRecoveryError> {
    let cursor = repair.checkpoint;
    let next = repair.publish(load, wal).await?;
    let next_load = SegmentLoad {
        checkpoint: Some(next),
        ..*load
    };
    let mut tail = plan_local_segment(
        &next_load,
        next.start_offset,
        cursor.next_offset.checked_sub(1),
        None,
        scratch,
    )
    .await?;
    tail.segment.sealed = false;
    Ok(tail)
}

/// Read the partition's chain, refusing one that does not decode or whose
/// records belong to another incarnation.
async fn read_partition_chain(
    identity: PartitionIdentity<'_>,
) -> Result<Option<Chain>, PartitionRecoveryError> {
    let chain = match read_chain_with_storage(identity.storage, identity.partition_path).await {
        Ok(chain) => chain,
        Err(ChainError::Header) => {
            return Err(
                identity.refusal(PartitionRecoveryRefusal::ChainUnreadable { record: None })
            );
        }
        Err(ChainError::Record { index }) => {
            return Err(identity.refusal(PartitionRecoveryRefusal::ChainUnreadable {
                record: Some(index),
            }));
        }
        Err(error) => {
            error!(
                partition_path = identity.partition_path,
                %error,
                "failed to read the segment chain during recovery"
            );
            return Err(IggyError::CannotReadFile.into());
        }
    };
    if let Some(chain) = &chain {
        let created_revision = chain.prefix.created_revision;
        if let Some(segment) = chain
            .records
            .iter()
            .filter_map(ChainRecord::segment)
            .find(|segment| segment.incarnation != created_revision)
        {
            return Err(
                identity.refusal(PartitionRecoveryRefusal::ForeignChainRecord {
                    start_offset: segment.start_offset,
                    incarnation: segment.incarnation,
                    created_revision,
                }),
            );
        }
    }
    Ok(chain)
}

/// Only a checkpoint that can need seal repair pays for both digests during
/// the local batch walk. The complete plan below still must authorize repair.
pub(super) fn checkpoint_seal_for_repair<'a, S: DurableStorage>(
    load: &SegmentLoad<'_>,
    evidence: &'a WalRecoveryEvidence,
    wal: Option<&PartitionPersistence<S>>,
    has_replicated_prepares: bool,
) -> Option<&'a SegmentRecord> {
    let cursor = load.checkpoint?;
    let wal = wal?;
    let tail = wal.recovered_segment_tail()?;
    if evidence.committed_frontier > tail.next_offset
        || checkpoint_fills_segment(load, wal, cursor)
        || (tail.start_offset != cursor.start_offset && !has_replicated_prepares)
    {
        return None;
    }
    evidence
        .live
        .get(&cursor.start_offset)
        .and_then(ChainRecord::segment)
        .filter(|seal| seal.end_offset.checked_add(1) == Some(cursor.next_offset))
}

const fn checkpoint_fills_segment<S: DurableStorage>(
    load: &SegmentLoad<'_>,
    wal: &PartitionPersistence<S>,
    cursor: SegmentPosition,
) -> bool {
    wal.segment_checkpoint_is_full() && cursor.length >= load.max_size.as_bytes_u64()
}

pub(super) fn plan_active_tail<S: DurableStorage>(
    load: &SegmentLoad<'_>,
    live: &BTreeMap<u64, ChainRecord>,
    planned: &mut [PlannedSegment],
    wal: Option<&PartitionPersistence<S>>,
    committed_frontier: u64,
    replicated_prepares: Option<&[Message<PrepareHeader>]>,
    sealed_checkpoint_hashes: Option<SegmentHashes>,
) -> Result<Option<SealedTailRepair>, PartitionRecoveryError> {
    let identity = load.identity;
    let Some(last) = planned.last_mut() else {
        return Ok(None);
    };
    // A later local log seen during the directory walk may belong to WAL replay.
    if last.segment.location == SegmentLocation::Remote {
        return Err(
            identity.refusal(PartitionRecoveryRefusal::TieredOutsidePrefix {
                tiered_start: last.segment.start_offset,
                local_start: None,
            }),
        );
    }
    if let Some(cursor) = load.checkpoint
        && cursor.length != 0
        && cursor.start_offset == last.segment.start_offset
        && let Some(seal) = live
            .get(&cursor.start_offset)
            .and_then(ChainRecord::segment)
    {
        if last.segment.end_offset > seal.end_offset {
            return Err(
                identity.refusal(PartitionRecoveryRefusal::UntrimmedSegmentTooLong {
                    start_offset: cursor.start_offset,
                    end_offset: last.segment.end_offset,
                    expected_end: seal.end_offset,
                }),
            );
        }
        // A seal extending beyond the checkpoint belongs to replay. An exact
        // seal may instead come from an old transfer with no roll in the WAL.
        if last.segment.end_offset == seal.end_offset {
            let refuse = |cause| sealed_checkpoint_refusal(identity, cursor, cause);
            let wal = wal.ok_or_else(|| refuse("recovery has no writable WAL"))?;
            if cursor.length != seal.size || last.raw_messages_size != seal.size {
                return Err(refuse("the local log length differs from its seal"));
            }
            let tail = wal
                .recovered_segment_tail()
                .ok_or_else(|| refuse("the WAL has no physical tail"))?;
            if committed_frontier > tail.next_offset {
                return Err(refuse("the committed frontier is past the WAL tail"));
            }
            if checkpoint_fills_segment(load, wal, cursor) {
                // The next body must roll by size even if the retained
                // operations disappear during a view change.
                return Ok(None);
            }
            let retained_commit = if tail.start_offset == cursor.start_offset {
                if tail != cursor || live.range(cursor.next_offset..).next().is_some() {
                    return Err(refuse("the WAL or chain still holds a successor history"));
                }
                None
            } else if let Some(prepares) = replicated_prepares {
                let commit = wal.prepare_commit(prepares);
                if wal.committed_segment_successor(commit).is_none() {
                    return Err(refuse("the retained segment change can be rewound"));
                }
                Some(commit)
            } else {
                // A singleton replays the roll without a view truncation.
                return Ok(None);
            };
            if sealed_checkpoint_hashes
                != Some(SegmentHashes {
                    blake3: seal.hash,
                    crc32c: seal.crc32c,
                })
            {
                return Err(refuse("the local log digest differs from its seal"));
            }
            return Ok(Some(SealedTailRepair {
                checkpoint: cursor,
                retained_commit,
            }));
        }
    }
    last.segment.sealed = false;
    Ok(None)
}

fn sealed_checkpoint_refusal(
    identity: PartitionIdentity<'_>,
    cursor: SegmentPosition,
    cause: &'static str,
) -> PartitionRecoveryError {
    identity.refusal(PartitionRecoveryRefusal::SealedCheckpointTail {
        start_offset: cursor.start_offset,
        next_offset: cursor.next_offset,
        cause,
    })
}
