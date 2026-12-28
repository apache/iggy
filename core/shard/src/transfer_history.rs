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

//! Simulator observations shared by the donor, receiver and their replacement shards.

use std::cell::{RefCell, RefMut};
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

use consensus::VsrConsensus;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use partitions::IggyPartition;
use partitions::state_transfer::{PartitionTransferUnavailable, TransferPeer};
use server_common::sharding::{IggyNamespace, METADATA_GROUP};

use crate::IggyShard;

const SESSIONS_PER_COPY: usize = 32;
const RANGES_PER_SESSION: usize = 128;

/// Per receiver and consensus group. Only successful installs increment these totals.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TransferCounts {
    /// Wire installs from a donor with no committed operations.
    pub empty_offers: u64,
    /// Wire installs from a donor with committed operations.
    pub nonempty_completions: u64,
}

/// What prompted a fresh request for a descriptor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransferReason {
    /// This copy cannot serve its history.
    MissingHistory,
    /// Journal repair could not bridge the retained floor.
    RepairFloor,
    /// The repair peer ring was exhausted.
    StalledRepair,
    /// An adopted view required a transfer.
    ViewAdoption,
    /// A scheduled re-arm fired.
    Retry,
}

/// The wire carries only a transient bit. The donor can also identify missing storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransferRefusal {
    /// The donor has no on-disk partition to serve.
    NoPartitionDir,
    /// The receiver may retry without spending its failure budget.
    Transient,
    /// A hard refusal for another reason.
    Unavailable,
}

/// Install progress after the receiver verified all the artifacts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InstallResult {
    /// The partition handed off its session for installation.
    Installing,
    /// The completion reported an applied operation.
    Installed,
    /// The completion reported a storage or validation failure.
    Failed,
}

/// One requested chunk, including retries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RequestedRange {
    /// Index in the accepted manifest.
    pub artifact: u32,
    /// First requested byte within the artifact.
    pub offset: u64,
    /// Maximum payload bytes requested.
    pub len: u32,
}

/// The donor and receiver are node ids, including when a learner has no voting index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransferRecord {
    /// Group that requested the transfer.
    pub namespace: IggyNamespace,
    /// Distinguishes recreated partitions using the same namespace.
    pub created_revision: u64,
    /// Membership generation at the request.
    pub configuration_epoch: u64,
    /// Receiver view when it armed the transfer.
    pub view: u32,
    /// Node from which state was requested.
    pub donor: u8,
    /// Node pulling the state.
    pub receiver: u8,
    /// Wire nonce joining the request, descriptor and chunks.
    pub session: u128,
    /// Trigger observed before clearing the repair session.
    pub reason: TransferReason,
    /// Last operation outside the journal's retained range, when known.
    pub repair_floor: Option<u64>,
    /// Refusal observed when the donor tried to build an offer.
    pub refusal: Option<TransferRefusal>,
    /// Committed operation from the accepted descriptor.
    pub accepted_target: Option<u64>,
    /// Latest ranges in request order, including duplicate requests.
    pub requested_ranges: VecDeque<RequestedRange>,
    /// Verified local segments and prefixes that avoided a fetch.
    pub reused_bytes: u64,
    /// Chunk payload bytes accepted by this receiver.
    pub fetched_bytes: u64,
    /// Successfully validated and staged segment artifacts.
    pub spills: u32,
    /// Absent until all artifacts have been verified.
    pub install: Option<InstallResult>,
    /// The applied operation before journal repair resumes.
    pub applied_op: Option<u64>,
    prefix_len: u64,
}

#[derive(Debug, Default)]
struct CopyTransfers {
    counts: TransferCounts,
    records: VecDeque<TransferRecord>,
}

#[derive(Debug, Default)]
struct History {
    copies: BTreeMap<(u64, u8), CopyTransfers>,
    last_session: u128,
    refused_staging_bytes: u64,
}

/// Each simulation owns one history. Totals outlive the bounded session and range lists.
#[derive(Clone, Debug, Default)]
pub struct TransferHistory(Rc<RefCell<History>>);

impl TransferHistory {
    /// Largest single reservation denied after the receiver's reuse scan.
    #[must_use]
    pub fn refused_staging_bytes(&self) -> u64 {
        self.0.borrow().refused_staging_bytes
    }

    pub(super) fn record_staging_refusal(&self, bytes: u64) {
        let mut history = self.0.borrow_mut();
        history.refused_staging_bytes = history.refused_staging_bytes.max(bytes);
    }

    /// Snapshot of the receiver's retained sessions, oldest first.
    #[must_use]
    pub fn partition(&self, namespace: IggyNamespace, receiver: u8) -> Vec<TransferRecord> {
        self.0
            .borrow()
            .copies
            .get(&(namespace.inner(), receiver))
            .map_or_else(Vec::new, |copy| copy.records.iter().cloned().collect())
    }

    /// Completed installs across restarts of this copy.
    #[must_use]
    pub fn partition_counts(&self, namespace: IggyNamespace, receiver: u8) -> TransferCounts {
        self.counts(namespace.inner(), receiver)
    }

    /// Partition installs across every receiver, including copies retired during the run.
    #[must_use]
    pub fn partition_totals(&self) -> TransferCounts {
        let mut totals = TransferCounts::default();
        for (&(group, _), copy) in &self.0.borrow().copies {
            if group != METADATA_GROUP {
                totals.empty_offers += copy.counts.empty_offers;
                totals.nonempty_completions += copy.counts.nonempty_completions;
            }
        }
        totals
    }

    /// Metadata installs on this node, kept separate from partition transfers.
    #[must_use]
    pub fn metadata_counts(&self, receiver: u8) -> TransferCounts {
        self.counts(METADATA_GROUP, receiver)
    }

    pub(super) fn record_metadata_install(&self, receiver: u8, target: u64) {
        self.0
            .borrow_mut()
            .copies
            .entry((METADATA_GROUP, receiver))
            .or_default()
            .counts
            .installed(target);
    }

    pub(super) fn start<B: MessageBus, SB: SuperblockStore>(
        &self,
        partition: &IggyPartition<B, SB>,
        peer: u8,
    ) -> u128 {
        // A restarted shard must reject delayed chunks from its previous session.
        let mut history = self.0.borrow_mut();
        history.last_session += 1;
        let session = history.last_session;
        let consensus = partition.consensus();
        let Some(donor) = consensus.members().node(peer) else {
            return session;
        };
        let receiver = consensus.node_id();
        let records = &mut history
            .copies
            .entry((consensus.group(), receiver))
            .or_default()
            .records;
        let reason = if partition.transfer_rearm.is_some() {
            TransferReason::Retry
        } else if partition.requires_state_transfer() {
            TransferReason::MissingHistory
        } else if partition.repair().is_some() {
            TransferReason::StalledRepair
        } else {
            TransferReason::ViewAdoption
        };
        if records.len() == SESSIONS_PER_COPY {
            let _: Option<TransferRecord> = records.pop_front();
        }
        records.push_back(TransferRecord {
            namespace: IggyNamespace::from_raw(consensus.group()),
            created_revision: partition.created_revision(),
            configuration_epoch: consensus.configuration_epoch(),
            view: consensus.view(),
            donor,
            receiver,
            session,
            reason,
            repair_floor: partition.repair().and_then(|repair| repair.floor),
            refusal: None,
            accepted_target: None,
            requested_ranges: VecDeque::new(),
            reused_bytes: 0,
            fetched_bytes: 0,
            spills: 0,
            install: None,
            applied_op: None,
            prefix_len: 0,
        });
        session
    }

    pub(super) fn refused<B: MessageBus>(
        &self,
        consensus: &VsrConsensus<B>,
        requester: TransferPeer,
        nonce: u128,
        reason: &PartitionTransferUnavailable,
    ) {
        if let Some(receiver) = requester.node(&consensus.members())
            && let Some(mut record) = self.record(consensus.group(), receiver, nonce)
        {
            record.refusal = Some(
                if matches!(reason, PartitionTransferUnavailable::NoPartitionDir) {
                    TransferRefusal::NoPartitionDir
                } else if reason.transient() {
                    TransferRefusal::Transient
                } else {
                    TransferRefusal::Unavailable
                },
            );
        }
    }

    pub(super) fn finish<B: MessageBus>(
        &self,
        consensus: &VsrConsensus<B>,
        peer: u8,
        applied_op: Option<u64>,
    ) {
        let mut history = self.0.borrow_mut();
        let Some(copy) = history
            .copies
            .get_mut(&(consensus.group(), consensus.node_id()))
        else {
            return;
        };
        // The session has already been taken. Only one install can own the copy.
        let Some(record) = copy.records.back_mut().filter(|record| {
            record.install == Some(InstallResult::Installing)
                && consensus.members().node(peer) == Some(record.donor)
        }) else {
            return;
        };
        record.applied_op = applied_op;
        record.install = Some(if let Some(op) = applied_op {
            copy.counts.installed(op);
            InstallResult::Installed
        } else {
            InstallResult::Failed
        });
    }

    fn counts(&self, group: u64, receiver: u8) -> TransferCounts {
        self.0
            .borrow()
            .copies
            .get(&(group, receiver))
            .map_or_else(TransferCounts::default, |copy| copy.counts)
    }

    pub(super) fn record(
        &self,
        group: u64,
        receiver: u8,
        nonce: u128,
    ) -> Option<RefMut<'_, TransferRecord>> {
        RefMut::filter_map(self.0.borrow_mut(), |history| {
            history
                .copies
                .get_mut(&(group, receiver))?
                .records
                .iter_mut()
                .rev()
                .find(|record| record.session == nonce)
        })
        .ok()
    }
}

impl TransferCounts {
    const fn installed(&mut self, target: u64) {
        if target == 0 {
            self.empty_offers += 1;
        } else {
            self.nonempty_completions += 1;
        }
    }
}

impl TransferRecord {
    pub(super) const fn refused_floor(&mut self, floor: u64) {
        self.reason = TransferReason::RepairFloor;
        self.repair_floor = Some(floor);
    }

    pub(super) fn request(&mut self, artifact: u32, offset: u64, len: u32) {
        if self
            .requested_ranges
            .back()
            .is_none_or(|last| last.artifact != artifact)
        {
            self.prefix_len = offset;
        }
        if self.requested_ranges.len() == RANGES_PER_SESSION {
            let _: Option<RequestedRange> = self.requested_ranges.pop_front();
        }
        self.requested_ranges.push_back(RequestedRange {
            artifact,
            offset,
            len,
        });
    }

    pub(super) const fn spilled(&mut self, seeded: bool) {
        self.spills += 1;
        // Only a successful checksum proves that a local prefix was reusable.
        if seeded {
            self.reused_bytes += self.prefix_len;
        }
    }
}

impl<B: MessageBus, MJ, S, M, T, SB: SuperblockStore> IggyShard<B, MJ, S, M, T, SB> {
    /// Attach the simulation's history once, before the shard processes any frames.
    pub fn set_transfer_history(&self, history: TransferHistory) {
        let _: &TransferHistory = self.transfer_history.get_or_init(|| history);
    }

    /// Metadata donor node, accepted target and buffered chunk bytes for a stall report.
    #[must_use]
    pub fn metadata_transfer_progress(&self) -> Option<(u8, Option<u64>, usize)> {
        let pending = self.metadata_transfer.borrow();
        let session = pending.as_ref()?;
        Some((
            session.node,
            session.target_accepted.then_some(session.commit_op),
            session
                .artifacts
                .iter()
                .map(|artifact| artifact.buf.len())
                .sum(),
        ))
    }

    pub(super) fn transfer_record(
        &self,
        partition: &IggyPartition<B, SB>,
    ) -> Option<RefMut<'_, TransferRecord>> {
        let consensus = partition.consensus();
        self.transfer_history.get()?.record(
            consensus.group(),
            consensus.node_id(),
            partition.transfer()?.nonce,
        )
    }
}
