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

use super::super::{
    ConsumerOffsetsWire, LocalWork, PreflightStateKey, TransferArtifact, TransferPreflightStep,
    TransferRemotePreflight, ValidatedReplacements,
};
use crate::IggyPartition;
use crate::segment::SegmentLocation;
use crate::segment_chain::{ObjectPrefix, SegmentRecord};
use consensus::Sequencer as _;
use iggy_object_store::TierScope;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use std::rc::Rc;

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
        let state_key = self.remote_preflight_state_key(current_view);
        if let Some(step) = self.poll_existing_remote_preflight(nonce, current_view, state_key) {
            return step;
        }
        let Some((prefix, needed)) = self.transfer_needed_replacements(commit_op) else {
            self.transfer_preflight = Some(Box::new(TransferRemotePreflight {
                nonce,
                view: current_view,
                work: None,
                validated: None,
                scope: None,
                ready: true,
                ready_state_key: state_key,
            }));
            return TransferPreflightStep::Ready;
        };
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
            self.transfer_preflight = Some(Box::new(TransferRemotePreflight {
                nonce,
                view: current_view,
                work: None,
                validated: Some(validated),
                scope: None,
                ready: true,
                ready_state_key: state_key,
            }));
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
            work: Some(work),
            validated: reused_validated,
            scope: Some(scope),
            ready: false,
            ready_state_key: state_key,
        }));
        TransferPreflightStep::Running
    }

    fn remote_preflight_state_key(&self, view: u32) -> PreflightStateKey {
        let segments = self.log.segments();
        let first_local =
            segments.partition_point(|segment| segment.location == SegmentLocation::Remote);
        let first_local_offset = segments
            .get(first_local)
            .map(|segment| segment.start_offset);
        let last_segment_end = segments
            .last()
            .map(|segment| (segment.end_offset, segment.size.as_bytes_u64()));
        let (wal_head, unreplayed_count) =
            self.persistence.as_ref().map_or((0, 0), |persistence| {
                (persistence.head(), persistence.unreplayed_messages().len())
            });
        PreflightStateKey {
            view,
            segment_count: segments.len(),
            first_local_offset,
            last_segment_end,
            untrimmed_range: self.untrimmed_local_segment_range(),
            oldest_resident: self.log.journal().inner.oldest_resident_offset(),
            sequence: self.consensus().sequencer().current_sequence(),
            fence_floor: self.fence_floor(),
            wal_head,
            unreplayed_count,
        }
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
        state_key: PreflightStateKey,
    ) -> Option<TransferPreflightStep> {
        let preflight = self.transfer_preflight.as_deref_mut()?;
        if preflight.nonce != nonce || preflight.view != current_view {
            // A view change invalidates prior validation work without dropping
            // the pulled transfer; drop `work` and `validated` and revalidate.
            self.transfer_preflight = None;
            return None;
        }
        let Some(work) = preflight.work.as_ref() else {
            if preflight.ready && preflight.ready_state_key == state_key {
                return Some(TransferPreflightStep::Ready);
            }
            return None;
        };
        let Some(landed) = work.result.borrow_mut().take() else {
            return Some(TransferPreflightStep::Running);
        };
        match landed {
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
        }
    }

    fn transfer_needed_replacements(
        &mut self,
        commit_op: u64,
    ) -> Option<(ObjectPrefix, Vec<SegmentRecord>)> {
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
        let replacements = self.remote_replacements_for(commit_op, &offsets_wire, &chain.remote);
        if replacements.is_empty() {
            self.transfer_preflight = None;
            return None;
        }
        let needed = replacements.iter().map(|&idx| chain.remote[idx]).collect();
        Some((chain.chain.prefix, needed))
    }
}
