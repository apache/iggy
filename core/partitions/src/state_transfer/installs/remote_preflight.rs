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

//! Pre-install validation of stored replacement segments outside the install slot.
//!
//! Running object-store replacement checks before the install takes the partition's
//! transition slot lets a lagging backup keep voting and answering view changes while
//! slow object-store reads run.

use super::super::{ConsumerOffsetsWire, LocalWork, TransferArtifact};
use crate::IggyPartition;
use crate::iggy_partition::materialization_batch_meta;
use crate::segment::SegmentLocation;
use crate::segment_chain::{ObjectPrefix, SegmentRecord};
use consensus::StateArtifactHasher;
use iggy_binary_protocol::PrepareHeader;
use iggy_object_store::TierScope;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use std::mem::size_of;
use std::rc::Rc;

/// Step returned by [`crate::IggyPartition::drive_transfer_remote_preflight`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransferPreflightStep {
    /// No remote replacements remain to validate before queueing the install.
    Ready,
    /// Object-store validation is still running outside the install slot.
    Running,
    /// A stored replacement segment failed validation.
    Refused(u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreflightStateKey {
    pub(crate) view: u32,
    pub(crate) fence_floor: u64,
    pub(crate) untrimmed_range: Option<(u64, u64)>,
    pub(crate) local_segments_hash: u64,
    pub(crate) resident_hash: u64,
    pub(crate) wal_unreplayed_hash: u64,
    pub(crate) repair_headers_hash: u64,
}

pub struct TransferRemotePreflight {
    pub(crate) nonce: u128,
    pub(crate) view: u32,
    pub(crate) last_remote_end: Option<u64>,
    pub(crate) work: Option<LocalWork<Result<ValidatedReplacements, u64>>>,
    pub(crate) validated: Option<ValidatedReplacements>,
    pub(crate) scope: Option<iggy_object_store::TierScope>,
    pub(crate) ready: bool,
    pub(crate) ready_state_key: PreflightStateKey,
}

pub struct ValidatedReplacements {
    pub(crate) prefix: ObjectPrefix,
    pub(crate) store: Rc<crate::RemoteSegments>,
    pub(crate) first_offset: u64,
    pub(crate) versions: Vec<crate::remote_segments::ReplacementVersion>,
    pub(crate) records: Vec<SegmentRecord>,
}

struct TransferReplacementPlan {
    prefix: ObjectPrefix,
    last_remote_end: Option<u64>,
    needed: Vec<SegmentRecord>,
}

impl ValidatedReplacements {
    pub(crate) fn merge(&mut self, incoming: Self) {
        if self.prefix != incoming.prefix {
            *self = incoming;
            return;
        }
        for (record, version) in incoming.records.into_iter().zip(incoming.versions) {
            if !self.records.contains(&record) {
                self.records.push(record);
                self.versions.push(version);
            }
        }
        if let Some(first) = self.records.first() {
            self.first_offset = first.start_offset;
        }
    }

    pub(crate) fn partition_for(
        self,
        prefix: ObjectPrefix,
        needed: &[SegmentRecord],
    ) -> (
        Vec<(SegmentRecord, crate::remote_segments::ReplacementVersion)>,
        Vec<SegmentRecord>,
    ) {
        if self.prefix != prefix {
            return (Vec::new(), needed.to_vec());
        }
        let mut available: Vec<
            Option<(SegmentRecord, crate::remote_segments::ReplacementVersion)>,
        > = self
            .records
            .into_iter()
            .zip(self.versions)
            .map(Some)
            .collect();
        let mut reused = Vec::with_capacity(needed.len());
        let mut missing = Vec::new();
        for &record in needed {
            if let Some(entry) = available
                .iter_mut()
                .find(|slot| slot.as_ref().is_some_and(|(stored, _)| *stored == record))
                .and_then(Option::take)
            {
                reused.push(entry);
            } else {
                missing.push(record);
            }
        }
        (reused, missing)
    }

    pub(crate) fn from_pairs(
        prefix: ObjectPrefix,
        store: Rc<crate::RemoteSegments>,
        needed: &[SegmentRecord],
        reused: Vec<(SegmentRecord, crate::remote_segments::ReplacementVersion)>,
        newly_validated: Vec<(SegmentRecord, crate::remote_segments::ReplacementVersion)>,
    ) -> Self {
        let mut pool: Vec<Option<(SegmentRecord, crate::remote_segments::ReplacementVersion)>> =
            reused
                .into_iter()
                .chain(newly_validated)
                .map(Some)
                .collect();
        let mut records = Vec::with_capacity(needed.len());
        let mut versions = Vec::with_capacity(needed.len());
        for &record in needed {
            if let Some((matched_record, version)) = pool
                .iter_mut()
                .find(|slot| slot.as_ref().is_some_and(|(stored, _)| *stored == record))
                .and_then(Option::take)
            {
                records.push(matched_record);
                versions.push(version);
            }
        }
        let first_offset = records.first().map_or(0, |record| record.start_offset);
        Self {
            prefix,
            store,
            first_offset,
            versions,
            records,
        }
    }
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Validate stored replacement segments for the active transfer session before
    /// the install claims the transition slot.
    pub fn drive_transfer_remote_preflight(&mut self) -> TransferPreflightStep {
        let Some((nonce, commit_op)) = self.active_chain_transfer() else {
            self.transfer_preflight = None;
            return TransferPreflightStep::Ready;
        };
        let current_view = self.consensus().view();
        if let Some(step) = self.poll_existing_remote_preflight(nonce, current_view, commit_op) {
            return step;
        }
        let Some(plan) = self.transfer_needed_replacements(commit_op) else {
            let state_key = self.remote_preflight_state_key(current_view, commit_op, None);
            self.store_ready_preflight(nonce, current_view, None, None, state_key);
            return TransferPreflightStep::Ready;
        };
        let state_key =
            self.remote_preflight_state_key(current_view, commit_op, plan.last_remote_end);
        if plan.needed.is_empty() {
            self.store_ready_preflight(nonce, current_view, plan.last_remote_end, None, state_key);
            return TransferPreflightStep::Ready;
        }
        self.start_or_finish_remote_preflight(nonce, current_view, plan, state_key)
    }

    fn store_ready_preflight(
        &mut self,
        nonce: u128,
        view: u32,
        last_remote_end: Option<u64>,
        validated: Option<ValidatedReplacements>,
        ready_state_key: PreflightStateKey,
    ) {
        self.transfer_preflight = Some(Box::new(TransferRemotePreflight {
            nonce,
            view,
            last_remote_end,
            work: None,
            validated,
            scope: None,
            ready: true,
            ready_state_key,
        }));
    }

    fn start_or_finish_remote_preflight(
        &mut self,
        nonce: u128,
        current_view: u32,
        plan: TransferReplacementPlan,
        state_key: PreflightStateKey,
    ) -> TransferPreflightStep {
        let TransferReplacementPlan {
            prefix,
            last_remote_end,
            needed,
        } = plan;
        let existing_validated = self
            .transfer_preflight
            .as_deref_mut()
            .and_then(|preflight| preflight.validated.take());
        let (reused, missing) = existing_validated.map_or_else(
            || (Vec::new(), needed.clone()),
            |validated| validated.partition_for(prefix, &needed),
        );
        let Some(store) = self.remote_segments().cloned() else {
            let first_offset = missing
                .first()
                .map_or_else(|| needed[0].start_offset, |record| record.start_offset);
            self.transfer_preflight = None;
            return TransferPreflightStep::Refused(first_offset);
        };
        if missing.is_empty() {
            let validated =
                ValidatedReplacements::from_pairs(prefix, store, &needed, reused, Vec::new());
            self.store_ready_preflight(
                nonce,
                current_view,
                last_remote_end,
                Some(validated),
                state_key,
            );
            return TransferPreflightStep::Ready;
        }
        let reused_validated = (!reused.is_empty()).then(|| {
            ValidatedReplacements::from_pairs(
                prefix,
                Rc::clone(&store),
                &needed,
                reused,
                Vec::new(),
            )
        });
        let first_offset = missing[0].start_offset;
        let work = LocalWork::default();
        let result = Rc::clone(&work.result);
        let scope = TierScope::new();
        let token = scope.token();
        let wake = self.io_wake();
        self.consensus().message_bus().spawn(async move {
            let checked = token
                .run_until_cancelled(async move {
                    let versions = store.validate_replacements(prefix, missing.iter()).await?;
                    Ok(ValidatedReplacements {
                        prefix,
                        store,
                        first_offset,
                        versions,
                        records: missing,
                    })
                })
                .await;
            if let Ok(checked) = checked {
                *result.borrow_mut() = Some(checked);
                wake();
            }
        });
        self.transfer_preflight = Some(Box::new(TransferRemotePreflight {
            nonce,
            view: current_view,
            last_remote_end,
            work: Some(work),
            validated: reused_validated,
            scope: Some(scope),
            ready: false,
            ready_state_key: state_key,
        }));
        TransferPreflightStep::Running
    }

    pub(crate) fn remote_preflight_state_key(
        &self,
        view: u32,
        commit_op: u64,
        last_remote_end: Option<u64>,
    ) -> PreflightStateKey {
        let Some(last_remote_end) = last_remote_end else {
            return PreflightStateKey {
                view,
                fence_floor: 0,
                untrimmed_range: None,
                local_segments_hash: 0,
                resident_hash: 0,
                wal_unreplayed_hash: 0,
                repair_headers_hash: 0,
            };
        };
        let fence_floor = self.fence_floor();
        let untrimmed_range = self
            .untrimmed_local_segment_range()
            .filter(|&(start, _)| start <= last_remote_end)
            .map(|(start, end)| (start, end.min(last_remote_end)));
        let local_segments_hash = self.local_segments_preflight_hash(last_remote_end);
        let (resident_count, resident_hash) =
            self.resident_preflight_hash(commit_op, last_remote_end);
        let (wal_count, wal_unreplayed_hash) =
            self.wal_unreplayed_preflight_hash(commit_op, last_remote_end);
        let repair_headers_hash =
            if (resident_count != 0 || wal_count != 0) && commit_op > fence_floor {
                self.repair_headers_preflight_hash(fence_floor, commit_op)
            } else {
                0
            };
        PreflightStateKey {
            view,
            fence_floor,
            untrimmed_range,
            local_segments_hash,
            resident_hash,
            wal_unreplayed_hash,
            repair_headers_hash,
        }
    }

    fn local_segments_preflight_hash(&self, last_remote_end: u64) -> u64 {
        let segments = self.log.segments();
        let first_local =
            segments.partition_point(|segment| segment.location == SegmentLocation::Remote);
        let mut hasher = StateArtifactHasher::new();
        let mut count = 0u64;
        for segment in &segments[first_local..] {
            if segment.start_offset > last_remote_end {
                break;
            }
            if segment.size.as_bytes_u64() == 0 {
                continue;
            }
            count += 1;
            hasher.update(&segment.start_offset.to_le_bytes());
            hasher.update(&segment.end_offset.min(last_remote_end).to_le_bytes());
        }
        if count == 0 {
            0
        } else {
            hasher.update(&count.to_le_bytes());
            hasher.finish()
        }
    }

    fn resident_preflight_hash(&self, commit_op: u64, last_remote_end: u64) -> (u64, u64) {
        let journal = &self.log.journal().inner;
        if commit_op == 0
            || journal
                .oldest_resident_offset()
                .is_none_or(|offset| offset > last_remote_end)
        {
            return (0, 0);
        }
        let mut hasher = StateArtifactHasher::new();
        let mut count = 0u64;
        for entry in journal.resident_message_entries() {
            let Some(header) = entry
                .as_slice()
                .get(..size_of::<PrepareHeader>())
                .and_then(|bytes| bytemuck::checked::try_from_bytes::<PrepareHeader>(bytes).ok())
            else {
                continue;
            };
            if header.op > commit_op {
                continue;
            }
            let Ok(Some(batch)) = materialization_batch_meta(&entry, None) else {
                continue;
            };
            if batch.base_offset > last_remote_end {
                continue;
            }
            count += 1;
            hasher.update(&header.op.to_le_bytes());
            hasher.update(&header.checksum.to_le_bytes());
            hasher.update(&batch.base_offset.to_le_bytes());
            hasher.update(&batch.message_count.to_le_bytes());
        }
        if count == 0 {
            (0, 0)
        } else {
            hasher.update(&count.to_le_bytes());
            (count, hasher.finish())
        }
    }

    fn wal_unreplayed_preflight_hash(&self, commit_op: u64, last_remote_end: u64) -> (usize, u64) {
        let mut wal_entries: Vec<(u64, u64, u64, u128, Option<u128>)> =
            self.persistence.as_ref().map_or_default(|persistence| {
                persistence
                    .unreplayed_messages()
                    .iter()
                    .filter(|batch| batch.op <= commit_op && batch.start <= last_remote_end)
                    .map(|batch| {
                        (
                            batch.op,
                            batch.start,
                            batch.end.min(last_remote_end),
                            batch.checksum,
                            persistence.checksum(batch.op),
                        )
                    })
                    .collect()
            });
        if wal_entries.is_empty() {
            return (0, 0);
        }
        wal_entries.sort_unstable();
        let mut hasher = StateArtifactHasher::new();
        for (op, start, end, checksum, wal_checksum) in &wal_entries {
            hasher.update(&op.to_le_bytes());
            hasher.update(&start.to_le_bytes());
            hasher.update(&end.to_le_bytes());
            hasher.update(&checksum.to_le_bytes());
            hasher.update(&u8::from(wal_checksum.is_some()).to_le_bytes());
            if let Some(wal_checksum) = wal_checksum {
                hasher.update(&wal_checksum.to_le_bytes());
            }
        }
        hasher.update(&(wal_entries.len() as u64).to_le_bytes());
        (wal_entries.len(), hasher.finish())
    }

    fn repair_headers_preflight_hash(&self, fence_floor: u64, commit_op: u64) -> u64 {
        let headers = self
            .log
            .journal()
            .inner
            .repair_headers_in(fence_floor.saturating_add(1)..=commit_op);
        if headers.is_empty() {
            return 0;
        }
        let mut hasher = StateArtifactHasher::new();
        for (op, header) in &headers {
            hasher.update(&op.to_le_bytes());
            hasher.update(&header.checksum.to_le_bytes());
            hasher.update(&header.parent.to_le_bytes());
        }
        hasher.update(&(headers.len() as u64).to_le_bytes());
        hasher.finish()
    }

    fn active_chain_transfer(&self) -> Option<(u128, u64)> {
        let session = self.transfer()?;
        let has_chain = session.artifacts.iter().any(|artifact| {
            matches!(
                artifact,
                TransferArtifact::Pending(progress)
                    if progress.entry.kind == consensus::artifact_kind::SEGMENT_CHAIN
            )
        });
        has_chain.then_some((session.nonce, session.commit_op))
    }

    fn poll_existing_remote_preflight(
        &mut self,
        nonce: u128,
        current_view: u32,
        commit_op: u64,
    ) -> Option<TransferPreflightStep> {
        let preflight = self.transfer_preflight.as_deref_mut()?;
        if preflight.nonce != nonce || preflight.view != current_view {
            // A view change invalidates prior validation work without dropping
            // the pulled transfer; drop `work` and `validated` and revalidate.
            self.transfer_preflight = None;
            return None;
        }
        if let Some(work) = preflight.work.as_ref() {
            let Some(landed) = work.result.borrow_mut().take() else {
                return Some(TransferPreflightStep::Running);
            };
            return match landed {
                Ok(incoming) => {
                    if let Some(existing) = preflight.validated.as_mut() {
                        existing.merge(incoming);
                    } else {
                        preflight.validated = Some(incoming);
                    }
                    preflight.work = None;
                    preflight.ready = false;
                    drop(preflight.scope.take());
                    None
                }
                Err(first_offset) => {
                    self.transfer_preflight = None;
                    Some(TransferPreflightStep::Refused(first_offset))
                }
            };
        }
        if !preflight.ready {
            return None;
        }
        let expected_key = preflight.ready_state_key;
        let last_remote_end = preflight.last_remote_end;
        let current_key = self.remote_preflight_state_key(current_view, commit_op, last_remote_end);
        (expected_key == current_key).then_some(TransferPreflightStep::Ready)
    }

    fn transfer_needed_replacements(&self, commit_op: u64) -> Option<TransferReplacementPlan> {
        let session = self.transfer()?;
        let mut offsets_bytes: Option<&[u8]> = None;
        let mut chain_bytes: Option<&[u8]> = None;
        let mut first_staged: Option<(u64, u64)> = None;
        for artifact in &session.artifacts {
            match artifact {
                TransferArtifact::Staged(meta) => {
                    if first_staged.is_none() {
                        first_staged = Some((meta.start_offset, meta.end_offset));
                    }
                }
                TransferArtifact::Pending(progress) => match progress.entry.kind {
                    consensus::artifact_kind::CONSUMER_OFFSETS => {
                        offsets_bytes = Some(&progress.buf);
                    }
                    consensus::artifact_kind::SEGMENT_CHAIN => {
                        chain_bytes = Some(&progress.buf);
                    }
                    _ => {}
                },
            }
        }
        let (offsets_bytes, chain_bytes) = offsets_bytes.zip(chain_bytes)?;
        let (offsets_wire, _) = ConsumerOffsetsWire::decode_with_proofs(offsets_bytes).ok()?;
        let chain = self
            .check_transferred_chain(chain_bytes, first_staged, offsets_wire.next_offset)
            .ok()?;
        let last_remote_end = chain.remote.last().map(|record| record.end_offset);
        let replacements = self.remote_replacements_for(commit_op, &offsets_wire, &chain.remote);
        let needed = replacements.iter().map(|&idx| chain.remote[idx]).collect();
        Some(TransferReplacementPlan {
            prefix: chain.chain.prefix,
            last_remote_end,
            needed,
        })
    }
}
