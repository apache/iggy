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

use super::{
    BatchRetirement, IggyPartition, InstalledConsumerGroupOwner, InstalledPartitionHistory,
    LazyMaintenance, ObjectDeletes, OffsetSpace, PrimaryTenure, RetirementDebtStatus,
    RetirementSlice, checkpoint_policy::CheckpointPolicy, commits::link_store_revision,
};

use crate::LinkGeneration;
use crate::consumer_offset_capacity::{
    ConsumerOffsetCapacity, DurableConsumerOffsets, ExplicitOffsetStores,
};
use crate::log::SegmentedLog;
use crate::migration_import::IMPORTED_OFFSET_GENERATION;
use crate::producer_state::ProducerTable;
use crate::remote_segments::IndexFetches;
use crate::state_machine::StateMachines;
use consensus::{ClientTable, ClientTableMode, Consensus, Pipeline, VsrConsensus};
use iggy_binary_protocol::primitives::partition_history::ConsumerGroupOwner;
use iggy_binary_protocol::requests::partitions::{
    InstallConsumerGroupOwnerRequest, RetireConsumerGroupOwnersRequest,
    TransitionPartitionHistoryRequest,
};
use iggy_binary_protocol::requests::system::{RetireSessionsRequest, SessionIdentity};
use iggy_binary_protocol::{Operation, RoutedRequestHeader, WireDecode};
use iggy_common::{
    ConsumerGroupId, ConsumerKind, ConsumerOffset, IggyError, IggyTimestamp, PartitionStats,
    TopicRuntimeOptions,
};
use journal::local_gate::LocalGate;
use journal::superblock::SuperblockStore;
use message_bus::{MessageBus, is_auto_commit_client};
use server_common::Message;
use server_common::poll::PollHistoryId;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tokio::sync::Mutex as TokioMutex;

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// An empty partition of the consensus group of `consensus`, with no
    /// segments and no persistence. On a single replica its journal keeps no
    /// repair retention.
    #[expect(
        clippy::too_many_lines,
        reason = "one struct literal that names every field of `IggyPartition`"
    )]
    pub fn new(stats: Arc<PartitionStats>, consensus: VsrConsensus<B>) -> Self {
        let observed_view = consensus.view();
        let single_replica = consensus.replica_count() == 1;
        let io_active = Rc::<crate::io::PartitionIoQuiescence>::default();
        let poll_history = PollHistoryId::default();
        let partition = Self {
            consensus,
            dedup: ClientTable::with_mode(
                consensus::PARTITION_DEDUP_CLIENTS_MAX,
                ClientTableMode::PartitionSlice,
            ),
            producers: ProducerTable::default(),
            log: SegmentedLog::default(),
            offset: Arc::new(AtomicU64::new(0)),
            dirty_offset: AtomicU64::new(0),
            consumer_offsets: RefCell::default(),
            consumer_group_offsets: RefCell::default(),
            last_polled_offsets: RefCell::default(),
            consumer_group_owners: BTreeMap::new(),
            consumer_group_polls: BTreeMap::new(),
            owner_retirement: None,
            pending_owner_install: Cell::new(None),
            owner_install_barrier: 0,
            pending_history_transition: Cell::new(None),
            history_transition: None,
            state_machines: StateMachines::default(),
            expected_release_floor: None,
            segment_chain: None,
            remote_segments: None,
            eviction_check: None,
            read_policy: crate::remote_segments::ReadPolicy::default(),
            peer_copy: None,
            peer_log: None,
            linked: false,
            migration_import: false,
            retired_peer_indexes: Vec::new(),
            pending_advances: VecDeque::new(),
            local_envelope: None,
            segment_upload: None,
            segment_upload_attempts: 0,
            upload_cursor: None,
            upload_wanted: Cell::new(false),
            long_term_changed: Cell::new(false),
            committed_truncation: None,
            untrimmed_trim_point: None,
            object_deletes: ObjectDeletes::default(),
            long_term_deletes: Box::default(),
            object_delete_jobs: 0,
            manifest_publishes: None,
            long_term_rewrites: Box::default(),
            topic_object_check: Box::default(),
            long_term_merges: Box::default(),
            long_term_rewrite_jobs: 0,
            long_term_backlog: Box::default(),
            evicted_copies: None,
            fresh_proofs: None,
            whole_end: Cell::default(),
            manifest_publish_jobs: 0,
            segment_verifies: None,
            segment_verify_jobs: 0,
            index_fetches: Rc::new(IndexFetches::new(Rc::clone(&io_active), poll_history)),
            stats,
            committed_bytes: 0,
            created_at: IggyTimestamp::now(),
            offset_space: OffsetSpace::default(),
            write_lock: Arc::new(TokioMutex::new(())),
            consumer_offset_dirs: Default::default(),
            partition_dir: None,
            segment_names_dirty: Cell::new(true),
            runtime_options: TopicRuntimeOptions::default(),
            encryptor: None,
            persistence: None,
            pending_retry_checkpoint: None,
            materialization_missing: false,
            recovered_log_view: None,
            recovered_superblock_commit: 0,
            wal_view_bound: super::persistence_state::WalViewBound::Unbounded,
            pending_persisted_acks: RefCell::new(BTreeMap::new()),
            acknowledged_op: Cell::new(0),
            repair: None,
            gap_ticks: Cell::new(0),
            gap_journal_head: Cell::new(None),
            catch_up: Box::default(),
            primary_tenure: PrimaryTenure::default(),
            prepare_gap_drops: Cell::new(0),
            prepare_gap_skipped_op: Cell::new(0),
            prepare_gap_log_after: Cell::new(0),
            #[cfg(any(test, feature = "fault-injection"))]
            injected_commit_failure: false,
            recovered_durable_offset: None,
            installed_frontier: None,
            fatal: None,
            pending_consumer_offset_commits: HashMap::new(),
            view_fence: None,
            cut_fence: None,
            recovered_unproven: false,
            recovered_commit: 0,
            unreplayed_commit: 0,
            unproven_drop_from: None,
            proof_walk: (0, 0),
            proof_walk_memory: None,
            served_repair_tails: RefCell::new(HashMap::new()),
            requested_ops: Cell::default(),
            storage_recovery_seen: Cell::new(false),
            pending_commit: None,
            local_request_order: Cell::new(0),
            no_ack: VecDeque::new(),
            materialization: None,
            maintenance: LazyMaintenance::default(),
            flush_completed_through: None,
            io_notifier: RefCell::new(None),
            io_bytes_max: Cell::new(isize::MAX as usize),
            io_sequence: Cell::new(0),
            io_active,
            transition: None,
            deferred_views: Vec::new(),
            handover_drain: None,
            staged_learners: RefCell::new(None),
            poll_history,
            incarnation: crate::PartitionIncarnation::default(),
            workerless_offset_files: Rc::default(),
            poll_notifier: None,
            free_space_reserve: None,
            admitted_send_bytes: Cell::new(0),
            durable_consumer_offsets: DurableConsumerOffsets::default(),
            explicit_offset_stores: ExplicitOffsetStores::default(),
            consumer_offset_capacities: ConsumerKind::ALL
                .map(|kind| ConsumerOffsetCapacity::new(kind, crate::DEFAULT_CONSUMER_OFFSETS_MAX)),
            observed_view,
            offset_reservations_need_resync: Cell::new(false),
            truncated_since_scan: Cell::new(false),
            offset_reservations_scan_state: None,
            consumer_group_offsets_dirty: Rc::default(),
            commit_signals: Rc::default(),
            consumer_offset_dirs_dirty: std::array::from_fn(|_| Cell::new(false)),
            consumer_offset_dirs_touched: std::array::from_fn(|_| Cell::new(None)),
            #[cfg(test)]
            consumer_offset_dir_sync_fault: Cell::new(None),
            #[cfg(test)]
            offset_dir_sync_count: Cell::new(0),
            required_metadata_frontier: 0,
            retirement_paid_through: 0,
            retirement_debt: Cell::new(0),
            superblock: None,
            superblock_lock: Rc::new(LocalGate::new()),
            superblock_intent: Cell::new(None),
            superblock_running: Cell::new(None),
            superblock_completed: Cell::new(None),
            pending_wire_actions: RefCell::new(None),
            superblock_write_failures: Cell::new(0),
            superblock_retry_after_micros: Cell::new(0),
            durable_offset_frontier: Cell::new(0),
            durable_offset_reserved: Cell::new(0),
            offset_reservation_lease: u64::from(crate::DEFAULT_OFFSET_RESERVATION_LEASE),
            checkpoint_policy: CheckpointPolicy::default(),
            transfer: None,
            transfer_preflight: None,
            transfer_attempts: 0,
            repair_attempts: 0,
            repair_rotations: 0,
            repair_silent_retries: 0,
            repair_peer_served: false,
            repair_unanswered_ticks: None,
            repair_answer_ticks: 0,
            repair_walked_to: 0,
            repair_charged_view: 0,
            transfer_failures: 0,
            transfer_refusals: 0,
            transfer_waits_for_store: false,
            append_restage: false,
            transfer_rearm: None,
            segment_checksum_cache: RefCell::new(std::collections::HashMap::new()),
            reuse_scan_memo: RefCell::new(None),
            staging_work_ended: None,
            spilled_hasher: RefCell::new(None),
            transfer_offer_cache: RefCell::new(None),
            transfer_plan: RefCell::new(None),
            stored_front_check: RefCell::new(None),
        };
        if single_replica {
            partition.log.journal().inner.set_repair_retention(false);
        }
        partition.refresh_recovered_log_complete();
        partition
    }

    /// A fixture for tests that exercise the journal without opening a partition directory.
    #[cfg(any(test, feature = "test-fixtures"))]
    #[must_use]
    pub fn with_in_memory_storage(
        stats: Arc<PartitionStats>,
        consensus: VsrConsensus<B>,
        segment_size: iggy_common::IggyByteSize,
    ) -> Self {
        let mut partition = Self::new(stats, consensus);
        partition.log.add_persisted_segment(
            crate::Segment::new(0, segment_size),
            server_common::SegmentStorage::default(),
            None,
            None,
        );
        partition.set_offset_space_used(false);
        partition.stats.increment_segments_count(1);
        partition
    }

    /// Record the metadata incarnation this partition was built for.
    pub fn set_created_revision(&mut self, created_revision: u64) {
        if created_revision != self.created_revision() {
            self.retirement_debt.set(0);
            self.append_restage = false;
        }
        self.consensus.set_partition_incarnation(created_revision);
    }

    /// Refuse every request stamped below `created_op`, the metadata op that
    /// created this incarnation. A session that ended before it then never
    /// writes here, so no retirement walk has to visit it.
    pub fn start_at_create_op(&mut self, created_op: u64) {
        self.required_metadata_frontier = self.required_metadata_frontier.max(created_op);
    }

    /// Metadata creation revision that isolates this incarnation's on-disk
    /// history and consensus frames. Zero only without a metadata row.
    #[must_use]
    pub const fn created_revision(&self) -> u64 {
        self.consensus.partition_incarnation()
    }

    /// Whether this serving replica holds retired every session of `ended`
    /// that ended at or below `retired_through`, with no pending request of a
    /// client of `ended`: by a terminal history fence, or by a frontier at
    /// `retired_through` and no slice entry of those sessions. Replay or a
    /// checkpoint must restore that proof. Retirement barriers require
    /// persistence at every durability level.
    ///
    /// `ended` is sorted by client id. [`BatchRetirement::Owed`] names every
    /// session of `ended` with a slice entry here, also one that ended later,
    /// so that one barrier retires them all.
    #[must_use]
    pub fn sessions_retired(
        &self,
        ended: &[SessionIdentity],
        retired_through: u64,
    ) -> BatchRetirement {
        let in_batch = |client_id: u128| {
            ended
                .binary_search_by_key(&client_id, |identity| identity.client_id)
                .ok()
                .map(|index| ended[index])
        };
        let owed: Vec<SessionIdentity> = self
            .dedup
            .active_sessions()
            .filter_map(|(client_id, _, session)| {
                in_batch(client_id).filter(|identity| identity.session == session)
            })
            .collect();
        let serving = self.fatal.is_none()
            && !self.requires_state_transfer()
            && self.consensus.is_normal()
            && !self.consensus.is_transferring();
        let pending = self.consensus.with_pipeline(|pipeline| {
            pipeline
                .pending_client_ids()
                .any(|client_id| in_batch(client_id).is_some())
        });
        let fenced = self
            .history_transition
            .is_some_and(|history| history.partition_op <= self.consensus.commit_min());
        let holds_entry = owed
            .iter()
            .any(|identity| identity.metadata_watermark <= retired_through);
        if serving
            && !pending
            && (fenced || (self.required_metadata_frontier >= retired_through && !holds_entry))
        {
            BatchRetirement::Retired
        } else {
            BatchRetirement::Owed(owed)
        }
    }

    /// Arms the session gate for `debt_op`. Only a normal primary whose
    /// pipeline holds every op above its commit point lists its retry slice
    /// and the sessions of that pipeline. The gate keeps new session requests
    /// out, so a payment built from those lists commits behind the requests
    /// admitted before it, and automatic commits, which pass the gate, cannot
    /// hold it off by never letting the pipeline drain.
    #[must_use]
    pub fn observe_retirement_debt(&self, debt_op: u64) -> RetirementDebtStatus {
        self.retirement_debt
            .set(self.retirement_debt.get().max(debt_op));
        if self.retirement_paid_through >= debt_op {
            return RetirementDebtStatus::Paid;
        }
        let consensus = &self.consensus;
        // An op above `commit_min` that left the pipeline before it applied
        // would write a receipt neither list shows.
        let unapplied_in_pipeline = consensus.pipeline_head_header().map_or_else(
            || consensus.commit_min() == consensus.commit_max(),
            |head| head.op == consensus.commit_min() + 1,
        );
        // A payment that outlived the wait of the sweep that sent it is still
        // in flight, and a second one would only lengthen the pipeline.
        let can_pay = self.fatal.is_none()
            && !self.requires_state_transfer()
            && consensus.is_primary()
            && consensus.is_normal()
            && !consensus.is_transferring()
            && unapplied_in_pipeline
            && !self.pipeline_holds_retirement(|retirement| retirement.paid_through >= debt_op);
        RetirementDebtStatus::Unpaid(can_pay.then(|| {
            RetirementSlice {
                sessions: self
                    .dedup
                    .active_sessions()
                    .map(|(client_id, _, session)| (client_id, session))
                    .collect(),
                pending: self.pipeline_sessions(),
            }
        }))
    }

    /// Whether session requests must wait for a retirement debt payment.
    #[must_use]
    pub const fn owes_session_retirement(&self) -> bool {
        self.retirement_debt.get() > self.retirement_paid_through
    }

    pub(super) fn pending_session_retirement(&self, client_id: u128, session: u64) -> bool {
        self.pipeline_holds_retirement(|retirement| {
            retirement
                .identities
                .iter()
                .any(|identity| identity.client_id == client_id && identity.session == session)
        })
    }

    /// Whether a session retirement in the pipeline `matches`. A prepare whose
    /// body the journal does not hold counts as a match.
    fn pipeline_holds_retirement(&self, matches: impl Fn(&RetireSessionsRequest) -> bool) -> bool {
        let body_matches = |body: &[u8]| {
            RetireSessionsRequest::decode_from(body).is_ok_and(|retirement| matches(&retirement))
        };
        self.consensus.with_pipeline(|pipeline| {
            pipeline.pending_requests().any(|entry| {
                entry.message.header().operation == Operation::RetireSession
                    && body_matches(entry.message.body())
            }) || pipeline
                .prepare_head()
                .zip(pipeline.prepare_tail())
                .is_some_and(|(head, tail)| {
                    (head.header.op..=tail.header.op).any(|op| {
                        pipeline.message_by_op(op).is_some_and(|entry| {
                            entry.header.operation == Operation::RetireSession
                                && self
                                    .log
                                    .journal()
                                    .inner
                                    .repair_entry(op)
                                    .is_none_or(|prepare| {
                                        body_matches(
                                            &prepare.as_slice()
                                                [iggy_binary_protocol::HEADER_SIZE..],
                                        )
                                    })
                        })
                    })
                })
        })
    }

    /// `(client_id, session)` of every request in the pipeline, prepares
    /// first, the automatic commit client's left out.
    fn pipeline_sessions(&self) -> Vec<(u128, u64)> {
        self.consensus.with_pipeline(|pipeline| {
            let prepares = pipeline
                .prepare_head()
                .zip(pipeline.prepare_tail())
                .map(|(head, tail)| head.header.op..=tail.header.op);
            prepares
                .into_iter()
                .flatten()
                .filter_map(|op| pipeline.message_by_op(op))
                .map(|entry| (entry.header.client, entry.header.session))
                .chain(pipeline.pending_requests().map(|entry| {
                    let header = entry.message.header();
                    (header.client, header.session)
                }))
                .filter(|&(client_id, _)| !is_auto_commit_client(client_id))
                .collect()
        })
    }

    /// Apply writes the row before its walk publishes, so the row proves the
    /// install only once `commit_min` reaches its op.
    #[must_use]
    pub fn installed_consumer_group_owner(
        &self,
        installation: &InstallConsumerGroupOwnerRequest,
    ) -> Option<u64> {
        if self.fatal.is_some()
            || self.requires_state_transfer()
            || !self.consensus.is_normal()
            || self.consensus.is_transferring()
        {
            return None;
        }
        self.consumer_group_owners
            .get(&installation.group_id)
            .filter(|installed| {
                installed.installation == *installation
                    && installed.partition_op <= self.consensus.commit_min()
            })
            .map(|installed| installed.partition_op)
    }

    /// Pending, applied, or superseded in this incarnation, so no prepare is needed.
    #[must_use]
    pub fn consumer_group_owner_admitted(
        &self,
        installation: &InstallConsumerGroupOwnerRequest,
    ) -> bool {
        self.pending_owner_install.get() == Some(*installation)
            || self
                .consumer_group_owners
                .get(&installation.group_id)
                .is_some_and(|installed| {
                    let installed = installed.installation;
                    installed.incarnation == installation.incarnation
                        && (installed == *installation
                            || installed.owner.generation > installation.owner.generation)
                })
    }

    /// The owner of consumer group `group_id` that this incarnation
    /// installed, `None` when it has none or the installed one belongs to an
    /// earlier incarnation.
    #[must_use]
    pub fn consumer_group_owner(&self, group_id: u64) -> Option<ConsumerGroupOwner> {
        self.consumer_group_owners
            .get(&group_id)
            .filter(|installed| installed.installation.incarnation == self.created_revision())
            .map(|installed| installed.installation.owner)
    }

    /// Whether the installed retirement catalog retires consumer group
    /// `group_id`.
    #[must_use]
    pub fn consumer_group_retired(&self, group_id: u64) -> bool {
        self.owner_retirement
            .as_ref()
            .is_some_and(|catalog| catalog.retires(group_id))
    }

    /// The installed generation that a group offset write with owner 0 binds
    /// to under rule H1: the installed owner is the writer's client and
    /// session, and it was decided no later than the metadata op the writer
    /// routed by. A later decision can have moved the partition away and back,
    /// so the writer's offset can predate it, and `None` leaves the write to
    /// the owner match, which refuses it.
    pub(super) fn captured_offset_owner(
        &self,
        group_id: u64,
        header: &RoutedRequestHeader,
    ) -> Option<u64> {
        let installation = self.consumer_group_owners.get(&group_id)?.installation;
        (installation.incarnation == self.created_revision()
            && !installation.owner.is_unassigned()
            && installation.owner.client_id == header.client
            && installation.owner.session == header.session
            && installation.metadata_op <= header.minimum_metadata_op)
            .then_some(installation.owner.generation)
    }

    pub(super) fn matches_consumer_owner(
        &self,
        kind: ConsumerKind,
        consumer_id: u32,
        client_id: u128,
        session: u64,
        owner_generation: u64,
        operation: Operation,
    ) -> bool {
        // The import stores the source's offsets before any owner exists.
        if owner_generation == IMPORTED_OFFSET_GENERATION {
            return self.imports_open()
                && operation == Operation::StoreConsumerOffset
                && is_auto_commit_client(client_id);
        }
        // A link names its generation on each store of its position, which
        // `Self::is_stale_link_store` judges.
        if kind == ConsumerKind::ExternalGroup {
            return operation == Operation::StoreConsumerOffset || owner_generation == 0;
        }
        if kind != ConsumerKind::ConsumerGroup {
            return owner_generation == 0;
        }
        let group_id = u64::from(consumer_id);
        let Some(owner) = self.consumer_group_owner(group_id) else {
            // Group ids are never reused, so no owner follows a retired group.
            // A replica can still hold its offset when the primary that retired
            // it had none, and a delete admitted under the fence can commit
            // after the catalog, so this cleanup passes at any generation.
            return operation == Operation::DeleteConsumerOffset
                && is_auto_commit_client(client_id)
                && self.consumer_group_retired(group_id);
        };
        owner.generation == owner_generation
            && (!owner.is_unassigned()
                || (operation == Operation::DeleteConsumerOffset
                    && is_auto_commit_client(client_id)))
            && (is_auto_commit_client(client_id)
                || (owner.client_id == client_id && owner.session == session))
    }

    /// Whether `request` stores the offset of external group `consumer_id`
    /// for an older link generation than the one that stored its offset. Such
    /// a store comes from a shadow primary that a view change deposed after it
    /// decided the store, and would move the position of its link back.
    pub(super) fn is_stale_link_store(
        &self,
        kind: ConsumerKind,
        consumer_id: u32,
        request: &Message<RoutedRequestHeader>,
    ) -> bool {
        let header = request.header();
        kind == ConsumerKind::ExternalGroup
            && header.operation == Operation::StoreConsumerOffset
            && !is_auto_commit_client(header.client)
            && header.owner_generation != IMPORTED_OFFSET_GENERATION
            && LinkGeneration::of_store(
                header.owner_generation,
                link_store_revision(header.operation, kind, request.body()),
            ) < self.durable_consumer_offsets.link_generation(consumer_id)
    }

    /// Judges the installed owner, not the one metadata names: a successor
    /// can commit its install here before a later rebalance supersedes it,
    /// and metadata then still names its predecessor.
    #[must_use]
    pub fn consumer_group_drained(&self, group_id: u64) -> bool {
        if self.observed_view != self.consensus.view()
            || self.consumer_group_owner(group_id).is_none()
            || self
                .consumer_group_polls
                .get(&group_id)
                .is_some_and(|polls| Arc::strong_count(polls) > 1)
        {
            return false;
        }
        if self
            .consumer_group_polls
            .get(&group_id)
            .is_some_and(|polls| polls.load(Ordering::Relaxed))
        {
            return true;
        }
        let Ok(id) = u32::try_from(group_id) else {
            return false;
        };
        self.last_polled_offsets
            .borrow()
            .get(&ConsumerGroupId(id as usize))
            .is_some_and(|polled| {
                self.durable_consumer_offsets
                    .get(ConsumerKind::ConsumerGroup, id)
                    .is_some_and(|committed| {
                        committed.committed_offset >= polled.offset.load(Ordering::Acquire)
                    })
            })
    }

    /// The partition op at which `transition` was installed, once this
    /// incarnation committed through it with no fatal commit, no missing
    /// materialization and no state transfer running. `None` otherwise.
    pub fn installed_history_transition(
        &self,
        transition: &TransitionPartitionHistoryRequest,
    ) -> Option<u64> {
        let installed = self.history_transition?;
        (installed.transition == *transition
            && transition.incarnation == self.created_revision()
            && installed.partition_op <= self.consensus.commit_min()
            && self.fatal.is_none()
            && !self.materialization_missing
            && !self.consensus.is_transferring())
        .then_some(installed.partition_op)
    }

    /// A committed delete fence closes this incarnation for good.
    pub const fn history_deleted(&self) -> bool {
        self.history_transition.is_some()
    }

    /// Admission drains the partition before the fence and refuses a second
    /// one, so only a replay of the installed fence can arrive after it.
    pub(super) fn apply_history_transition(
        &mut self,
        transition: TransitionPartitionHistoryRequest,
        partition_op: u64,
    ) -> Result<(), IggyError> {
        if transition.incarnation != self.created_revision() {
            return Err(IggyError::HistoryUnavailable);
        }
        if let Some(installed) = self.history_transition {
            return if installed.transition == transition {
                Ok(())
            } else {
                Err(IggyError::HistoryUnavailable)
            };
        }
        self.history_transition = Some(InstalledPartitionHistory {
            transition,
            partition_op,
        });
        self.required_metadata_frontier =
            self.required_metadata_frontier.max(transition.metadata_op);
        self.pending_history_transition.set(None);
        self.commit_signals.fence_published.set(true);
        Ok(())
    }

    pub(super) fn apply_consumer_group_owner(
        &mut self,
        installation: InstallConsumerGroupOwnerRequest,
        partition_op: u64,
    ) -> Result<(), IggyError> {
        if installation.incarnation != self.created_revision() {
            return Ok(());
        }
        if self
            .owner_retirement
            .as_ref()
            .is_some_and(|catalog| catalog.retires(installation.group_id))
        {
            return Ok(());
        }
        if self.history_deleted() {
            return Err(IggyError::HistoryUnavailable);
        }
        if let Some(installed) = self.consumer_group_owners.get(&installation.group_id) {
            if self.conflicts_with_installed_owner(&installation) {
                return Err(IggyError::InvalidCommand);
            }
            if installation.owner.generation <= installed.installation.owner.generation {
                return Ok(());
            }
        } else if self.consumer_group_owners.len()
            >= crate::state_transfer::CONSUMER_OFFSETS_ENTRIES_MAX as usize
        {
            return Err(IggyError::InvalidCommand);
        }
        let group_id =
            u32::try_from(installation.group_id).map_err(|_| IggyError::InvalidCommand)?;
        self.required_metadata_frontier = self
            .required_metadata_frontier
            .max(installation.metadata_op);
        let _: Option<InstalledConsumerGroupOwner> = self.consumer_group_owners.insert(
            installation.group_id,
            InstalledConsumerGroupOwner {
                installation,
                partition_op,
            },
        );
        let _: Option<Arc<AtomicBool>> = self
            .consumer_group_polls
            .insert(installation.group_id, Arc::new(AtomicBool::new(true)));
        let _: Option<ConsumerOffset> = self
            .last_polled_offsets
            .borrow_mut()
            .remove(&ConsumerGroupId(group_id as usize));
        self.mark_consumer_group_offsets_dirty();
        self.commit_signals.fence_published.set(true);
        self.publish_poll_visibility();
        Ok(())
    }

    /// Another owner at the installed generation, or a higher generation
    /// decided no later than the installed owner. The apply refuses both, and
    /// admission refuses them before they are prepared.
    pub(super) fn conflicts_with_installed_owner(
        &self,
        installation: &InstallConsumerGroupOwnerRequest,
    ) -> bool {
        self.consumer_group_owners
            .get(&installation.group_id)
            .is_some_and(|installed| {
                let installed = installed.installation;
                if installation.owner.generation == installed.owner.generation {
                    *installation != installed
                } else {
                    installation.owner.generation > installed.owner.generation
                        && installation.metadata_op <= installed.metadata_op
                }
            })
    }

    /// Retirement follows committed metadata deletion and ordered offset cleanup.
    /// Older owner fences cannot resurrect IDs absent from the retained catalog.
    ///
    /// Returns the deleted groups that a catalog keeps beside the live ones, or
    /// `None` while it would retire no row or must wait. A deleted group whose
    /// durable offset is stranded is kept: a catalog waits for a durable offset,
    /// and a stranded key gets no delete while the mark holds. A stranded key
    /// with no durable entry does not keep its group: the cleanup of a retired
    /// group deletes the offset once a primary that holds it leads. Until that
    /// delete, a file that every boot fails to read, or finds torn or corrupt,
    /// stays on disk with no row.
    #[must_use]
    pub fn retirement_kept_groups(&self, is_live: impl Fn(u64) -> bool) -> Option<Vec<u64>> {
        let capacity = self.consumer_offset_capacity_for(ConsumerKind::ConsumerGroup);
        let (kept, retired): (Vec<u64>, Vec<u64>) = self
            .consumer_group_owners
            .keys()
            .copied()
            .filter(|&group_id| !is_live(group_id))
            .partition(|&group_id| {
                u32::try_from(group_id).is_ok_and(|id| {
                    capacity.is_stranded(id)
                        && self
                            .durable_consumer_offsets
                            .contains(ConsumerKind::ConsumerGroup, id)
                })
            });
        (!retired.is_empty()
            && !self.retirement_waits(|group_id| retired.binary_search(&group_id).is_ok()))
        .then_some(kept)
    }

    /// A catalog waits until each group it retires is unassigned and has no
    /// durable offset, so its apply never depends on local offset files.
    pub(super) fn retirement_waits(&self, retires: impl Fn(u64) -> bool) -> bool {
        self.consumer_group_owners
            .iter()
            .any(|(&group_id, installed)| {
                retires(group_id)
                    && (!installed.installation.owner.is_unassigned()
                        || u32::try_from(group_id).is_ok_and(|id| {
                            self.durable_consumer_offsets
                                .contains(ConsumerKind::ConsumerGroup, id)
                        }))
            })
    }

    pub(super) fn apply_consumer_group_owner_retirement(
        &mut self,
        mut catalog: RetireConsumerGroupOwnersRequest,
    ) -> Result<(), IggyError> {
        if catalog.incarnation != self.created_revision() {
            return Ok(());
        }
        if let Some(installed) = &self.owner_retirement {
            if catalog.metadata_op < installed.metadata_op {
                return Ok(());
            }
            if catalog.next_group_id < installed.next_group_id
                || (catalog.metadata_op == installed.metadata_op
                    && catalog.next_group_id != installed.next_group_id)
            {
                return Err(IggyError::InvalidCommand);
            }
            // Each primary keeps the deleted groups it saw with a durable
            // stranded offset, so a catalog can keep a group that an earlier
            // one retired.
            catalog
                .live_group_ids
                .retain(|&group_id| !installed.retires(group_id));
        }
        if self.consumer_group_owners.iter().any(|(&id, installed)| {
            catalog.retires(id) && !installed.installation.owner.is_unassigned()
        }) {
            return Err(IggyError::InvalidCommand);
        }
        let mut removed = Vec::new();
        self.consumer_group_owners.retain(|&group_id, _| {
            let prune = catalog.retires(group_id);
            if prune {
                removed.push(group_id);
            }
            !prune
        });
        for group_id in removed {
            let _: Option<Arc<AtomicBool>> = self.consumer_group_polls.remove(&group_id);
            // Last-polled keys come from u32 group ids only.
            if let Ok(id) = u32::try_from(group_id) {
                let _: Option<ConsumerOffset> = self
                    .last_polled_offsets
                    .borrow_mut()
                    .remove(&ConsumerGroupId(id as usize));
            }
        }
        self.required_metadata_frontier = self.required_metadata_frontier.max(catalog.metadata_op);
        self.owner_retirement = Some(catalog);
        self.publish_poll_visibility();
        Ok(())
    }
}
