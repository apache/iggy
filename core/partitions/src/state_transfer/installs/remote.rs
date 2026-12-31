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

//! Preflight and recheck verification for remote segment replacements during install.

use crate::IggyPartition;
use crate::iggy_partition::{PendingPartitionTransition, materialization_batch_meta};
use crate::segment::SegmentLocation;
use crate::segment_chain::SegmentRecord;
use crate::state_transfer::{
    ConsumerOffsetsWire, InstallDisposition, InstallPhase, PartitionInstallError, PendingInstall,
    RemoteInstallCheck, RemoteReplacementProof, ValidatedReplacements,
};
use futures::channel::oneshot;
use iggy_binary_protocol::PrepareHeader;
use iggy_object_store::TierScope;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use std::collections::BTreeMap;
use std::future::Future;
use std::mem::size_of;
use std::rc::Rc;
use std::time::Duration;

// After rechecking remote segments, do not rely on a stale proof for offer
// acceptance or backup retirement. Separate from the time budget of the HEAD pass.
pub(in crate::state_transfer) const REMOTE_RECHECK_FRESHNESS: Duration = Duration::from_secs(5);

// An offered checkpoint commits its prefix. A missing parent does not
// disprove an old batch, but a known different checksum excludes that fork.
pub(super) fn batch_belongs_to_offer(
    op: u64,
    checksum: u128,
    commit_op: u64,
    floor: u64,
    history: &BTreeMap<u64, u128>,
) -> bool {
    op <= commit_op
        && (op <= floor
            || checksum == 0
            || history
                .get(&op)
                .is_none_or(|&canonical| canonical == checksum))
}

fn remote_replacement_indices(
    remote: &[SegmentRecord],
    local: impl Iterator<Item = (u64, u64)>,
    resident: impl Iterator<Item = (u64, u64)>,
    wal: impl Iterator<Item = (u64, u64)>,
) -> Vec<usize> {
    let (mut local, mut resident, mut wal) =
        (local.peekable(), resident.peekable(), wal.peekable());
    let Some(first) = [local.peek(), resident.peek(), wal.peek()]
        .into_iter()
        .flatten()
        .map(|&(start, _)| start)
        .min()
    else {
        return Vec::new();
    };
    let first_index = remote.partition_point(|record| record.end_offset < first);
    let mut replacements = Vec::new();
    // The three ordered sources can have different batch and segment boundaries.
    for (index, record) in remote.iter().enumerate().skip(first_index) {
        while local
            .next_if(|&(_, end)| end < record.start_offset)
            .is_some()
        {}
        while resident
            .next_if(|&(_, end)| end < record.start_offset)
            .is_some()
        {}
        while wal.next_if(|&(_, end)| end < record.start_offset).is_some() {}
        let candidates = [local.peek(), resident.peek(), wal.peek()];
        if candidates.iter().all(Option::is_none) {
            break;
        }
        if candidates
            .into_iter()
            .flatten()
            .any(|&(start, _)| start <= record.end_offset)
        {
            replacements.push(index);
        }
    }
    replacements
}

impl RemoteReplacementProof {
    fn is_fresh(&self) -> bool {
        self.store
            .runtime()
            .now()
            .saturating_duration_since(self.completed)
            < REMOTE_RECHECK_FRESHNESS
    }

    pub(crate) fn expired(&self) -> Option<PartitionInstallError> {
        (!self.is_fresh()).then_some(PartitionInstallError::UnconfirmedRemoteReplacement {
            start_offset: self.first_offset,
        })
    }
}

impl<T> RemoteInstallCheck<T> {
    fn observe(&mut self) -> Option<Result<T, u64>> {
        self.ready.take().or_else(|| {
            self.answer
                .try_recv()
                .unwrap_or_else(|_| Some(Err(self.first_offset)))
        })
    }

    pub(super) async fn wait(&mut self) {
        if self.ready.is_none() {
            self.ready = Some((&mut self.answer).await.unwrap_or(Err(self.first_offset)));
        }
    }
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    pub(super) fn preflight(&self, install: &mut PendingInstall) -> crate::PartitionIoStep {
        if matches!(install.phase, InstallPhase::Preflight(None)) {
            let replacements = std::mem::take(&mut install.remote_replacements);
            let (Some(&first), Some(chain)) = (replacements.first(), &install.chain) else {
                install.phase = InstallPhase::Frontier;
                return crate::PartitionIoStep::Progress;
            };
            let first_offset = chain.remote[first].start_offset;
            let Some(store) = self.remote_segments().cloned() else {
                return Self::refuse_remote_replacement(install, first_offset);
            };
            let prefix = chain.chain.prefix;
            let remote = Rc::clone(&chain.remote);
            install.phase =
                InstallPhase::Preflight(Some(self.spawn_remote_check(first_offset, async move {
                    let records = replacements.into_iter().map(|i| &remote[i]);
                    let versions = store.validate_replacements(prefix, records).await?;
                    Ok(ValidatedReplacements {
                        prefix,
                        store,
                        first_offset,
                        versions,
                    })
                })));
        }
        let InstallPhase::Preflight(Some(check)) = &mut install.phase else {
            unreachable!("remote preflight has started");
        };
        match check.observe() {
            None => crate::PartitionIoStep::Pending,
            Some(Ok(versions)) => {
                install.validated_replacements = Some(versions);
                install.phase = InstallPhase::Frontier;
                crate::PartitionIoStep::Progress
            }
            Some(Err(start_offset)) => Self::refuse_remote_replacement(install, start_offset),
        }
    }

    fn spawn_remote_check<T: 'static>(
        &self,
        first_offset: u64,
        check: impl Future<Output = Result<T, u64>> + 'static,
    ) -> RemoteInstallCheck<T> {
        let (report, answer) = oneshot::channel();
        let scope = TierScope::new();
        let token = scope.token();
        let wake = self.io_wake();
        self.consensus().message_bus().spawn(async move {
            if let Ok(checked) = token.run_until_cancelled(check).await
                && report.send(checked).is_ok()
            {
                wake();
            }
        });
        RemoteInstallCheck {
            first_offset,
            answer,
            ready: None,
            _scope: scope,
        }
    }

    pub(super) fn recheck(&mut self, install: &mut PendingInstall) -> crate::PartitionIoStep {
        let InstallPhase::Recheck(pending) = &mut install.phase else {
            unreachable!("the driver is in remote recheck");
        };
        if let Some(ValidatedReplacements {
            prefix,
            store,
            first_offset,
            versions,
        }) = install.validated_replacements.take()
        {
            *pending = Some(self.spawn_remote_check(first_offset, async move {
                let completed = store
                    .recheck_replacements(prefix, first_offset, versions)
                    .await?;
                Ok(RemoteReplacementProof {
                    completed,
                    first_offset,
                    store,
                })
            }));
        }
        let Some(check) = pending else {
            unreachable!("remote recheck has started");
        };
        match check.observe() {
            None => return crate::PartitionIoStep::Pending,
            Some(Ok(proof)) => {
                install.remote_proof = Some(proof);
                install.phase = InstallPhase::FinishBackup;
            }
            Some(Err(start_offset)) => self.fail_install(
                install,
                PartitionInstallError::UnconfirmedRemoteReplacement { start_offset },
            ),
        }
        crate::PartitionIoStep::Progress
    }

    pub(super) fn remote_replacements(
        &self,
        install: &PendingInstall,
        remote: &[SegmentRecord],
    ) -> Vec<usize> {
        let Some(last_remote) = remote.last() else {
            return Vec::new();
        };
        let segments = self.log.segments();
        let first_local =
            segments.partition_point(|segment| segment.location == SegmentLocation::Remote);
        let local = self.untrimmed_local_segment_range().into_iter().chain(
            segments[first_local..]
                .iter()
                .filter(|segment| segment.size.as_bytes_u64() != 0)
                .map(|segment| (segment.start_offset, segment.end_offset)),
        );

        let journal = &self.log.journal().inner;
        let floor = self.fence_floor();
        let resident = if install.commit_op != 0
            && journal
                .oldest_resident_offset()
                .is_some_and(|offset| offset <= last_remote.end_offset)
        {
            journal.resident_message_entries()
        } else {
            Vec::new()
        };
        let unreplayed = self
            .persistence
            .as_ref()
            .map(|persistence| persistence.unreplayed_messages());
        let offer_history =
            if resident.is_empty() && unreplayed.as_deref().is_none_or(<[_]>::is_empty) {
                BTreeMap::new()
            } else {
                self.offer_history(&install.offsets_wire, floor)
            };
        let belongs_to_offer = |op, checksum| {
            batch_belongs_to_offer(op, checksum, install.commit_op, floor, &offer_history)
        };
        let resident_ranges = resident.iter().filter_map(|entry| {
            let header = bytemuck::checked::try_from_bytes::<PrepareHeader>(
                entry.as_slice().get(..size_of::<PrepareHeader>())?,
            )
            .ok()?;
            if !belongs_to_offer(header.op, header.checksum) {
                return None;
            }
            let batch = materialization_batch_meta(entry, None).ok()??;
            let end = batch.base_offset + (u64::from(batch.message_count) - 1);
            Some((batch.base_offset, end))
        });
        let mut wal_ranges = Vec::new();
        if let Some((persistence, unreplayed)) = self.persistence.as_ref().zip(unreplayed) {
            // Compute one envelope for both the preflight and the recheck
            // after the install swaps out the original WAL.
            wal_ranges.extend(unreplayed.iter().filter_map(|batch| {
                (batch.start <= last_remote.end_offset
                    && belongs_to_offer(batch.op, batch.checksum)
                    && persistence.checksum(batch.op) == Some(batch.checksum))
                .then_some((batch.start, batch.end))
            }));
            wal_ranges.sort_unstable();
        }
        remote_replacement_indices(remote, local, resident_ranges, wal_ranges.into_iter())
    }

    pub(super) fn offer_history(
        &self,
        offsets: &ConsumerOffsetsWire,
        floor: u64,
    ) -> BTreeMap<u64, u128> {
        let mut history = BTreeMap::new();
        let Some(checkpoint) = offsets
            .checkpoint_prepare
            .get(..size_of::<PrepareHeader>())
            .and_then(|bytes| {
                bytemuck::checked::try_pod_read_unaligned::<PrepareHeader>(bytes).ok()
            })
            .filter(|header| {
                header.op > floor
                    && header.checksum != 0
                    && header.partition_incarnation == self.created_revision()
            })
        else {
            return history;
        };
        let journal = &self.log.journal().inner;
        let _: Option<u128> = history.insert(checkpoint.op, checkpoint.checksum);
        let mut expected = checkpoint.parent;
        for op in (floor + 1..checkpoint.op).rev() {
            if expected == 0 {
                break;
            }
            // The child names the canonical identity at this op even if no
            // matching local header can continue the proof further back.
            let _: Option<u128> = history.insert(op, expected);
            let Some(header) = journal
                .repair_header(op)
                .filter(|header| header.checksum == expected)
            else {
                break;
            };
            expected = header.parent;
        }
        history
    }

    fn refuse_remote_replacement(
        install: &mut PendingInstall,
        start_offset: u64,
    ) -> crate::PartitionIoStep {
        install.failure =
            Some(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset });
        // No live file or frontier changed. Retire the rollback backup, not the
        // original log or WAL; ordinary post-swap failure handling would fence it.
        install.phase = if matches!(install.recovery.disposition, InstallDisposition::Backup) {
            InstallPhase::FinishBackup
        } else {
            InstallPhase::DiscardOffsets(0)
        };
        crate::PartitionIoStep::Progress
    }

    fn stale_remote_replacement(&self, proof: Option<&RemoteReplacementProof>) -> Option<u64> {
        let proof = proof?;
        (!proof.is_fresh()
            || self
                .remote_segments()
                .is_none_or(|store| !Rc::ptr_eq(store, &proof.store)))
        .then_some(proof.first_offset)
    }

    pub(super) fn refuse_backup_retirement(&mut self) -> bool {
        let Some(PendingPartitionTransition::Install(pending)) = &self.transition else {
            return false;
        };
        if !matches!(pending.phase, InstallPhase::FinishBackup) {
            return false;
        }
        let Some(start_offset) = self.stale_remote_replacement(pending.remote_proof.as_ref())
        else {
            return false;
        };
        let Some(PendingPartitionTransition::Install(mut install)) = self.transition.take() else {
            unreachable!("the backup belongs to the current install");
        };
        self.fail_install(
            &mut install,
            PartitionInstallError::UnconfirmedRemoteReplacement { start_offset },
        );
        self.transition = Some(PendingPartitionTransition::Install(install));
        true
    }
}
