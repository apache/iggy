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

#[cfg(feature = "simulator")]
use super::PartitionMaterialisation;
use super::{IggyShard, read_settings_of, router};

#[cfg(feature = "simulator")]
use crate::shards_table::ShardsTable;
#[cfg(feature = "simulator")]
use consensus::Sequencer;
use consensus::{MetadataHandle, PartitionsHandle, Plane, VsrConsensus};
use iggy_binary_protocol::{Command, PrepareHeader, PrepareOkHeader, RoutedRequestHeader};

#[cfg(feature = "simulator")]
use iggy_common::PartitionStats;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::StateMachine;
use partitions::{IggyPartition, IggyPartitions};
use server_common::Message;
use server_common::sharding::IggyNamespace;
#[cfg(feature = "simulator")]
use server_common::sharding::LocalIdx;
#[cfg(feature = "simulator")]
use std::rc::Rc;
#[cfg(feature = "simulator")]
use std::sync::Arc;

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    pub(super) async fn on_request(&self, request: Message<RoutedRequestHeader>)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: StateMachine<
                Input = Message<PrepareHeader>,
                Output = metadata::stm::result::ApplyReply,
                Error = iggy_common::IggyError,
            > + StreamsFrontend
            + metadata::stm::snapshot::RestoreSnapshotInPlace<
                metadata::stm::snapshot::MetadataSnapshot,
            >,
    {
        let header = request.header();
        if !self.admits_partition_activation(
            header.operation,
            header.group,
            header.partition_incarnation,
            None,
            request.body(),
        ) {
            return;
        }
        self.plane.on_request(request).await;
    }

    pub(super) async fn on_replicate(&self, prepare: Message<PrepareHeader>)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: StateMachine<
                Input = Message<PrepareHeader>,
                Output = metadata::stm::result::ApplyReply,
                Error = iggy_common::IggyError,
            > + StreamsFrontend
            + metadata::stm::snapshot::RestoreSnapshotInPlace<
                metadata::stm::snapshot::MetadataSnapshot,
            >,
    {
        let header = prepare.header();
        if !self.admits_partition_activation(
            header.operation,
            header.group,
            header.partition_incarnation,
            Some(header.configuration_epoch),
            prepare.body(),
        ) {
            return;
        }
        self.plane.on_replicate(prepare).await;
    }

    pub(super) async fn on_ack(&self, prepare_ok: Message<PrepareOkHeader>)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: StateMachine<
                Input = Message<PrepareHeader>,
                Output = metadata::stm::result::ApplyReply,
                Error = iggy_common::IggyError,
            > + StreamsFrontend
            + metadata::stm::snapshot::RestoreSnapshotInPlace<
                metadata::stm::snapshot::MetadataSnapshot,
            >,
    {
        self.plane.on_ack(prepare_ok).await;
    }

    /// Append ready self-acks in metadata/namespace/FIFO order on every call.
    /// Backup acks can commit and refill a partition while older entries wait.
    pub(crate) async fn process_loopback(&self, round: &mut router::LoopbackRound) -> usize
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: StateMachine<
                Input = Message<PrepareHeader>,
                Output = metadata::stm::result::ApplyReply,
                Error = iggy_common::IggyError,
            > + StreamsFrontend
            + metadata::stm::snapshot::RestoreSnapshotInPlace<
                metadata::stm::snapshot::MetadataSnapshot,
            >,
    {
        let planes = self.plane.inner();
        if let Some(ref consensus) = planes.0.consensus {
            consensus.drain_loopback_into(&mut round.scratch);
            round
                .entries
                .extend(round.scratch.drain(..).map(|message| (None, message)));
        }
        let ready = planes.1.0.take_ready_loopbacks();
        for (namespace, incarnation) in ready {
            let Some(partition) = planes
                .1
                .0
                .get_by_ns(&namespace)
                .filter(|partition| partition.incarnation() == incarnation)
            else {
                continue;
            };
            partition
                .consensus()
                .drain_loopback_into(&mut round.scratch);
            round.entries.extend(
                round
                    .scratch
                    .drain(..)
                    .map(|message| (Some(incarnation), message)),
            );
        }

        let mut serviced = 0;
        while serviced < router::COOPERATIVE_EVENT_BUDGET {
            let Some((incarnation, message)) = round.entries.pop_front() else {
                break;
            };
            #[expect(
                clippy::expect_used,
                reason = "frames enter the loopback queue only through `send_or_loopback` of \
                          `consensus`, and its one caller outside tests, `send_prepare_ok`, sends \
                          the `PrepareOk` that it built"
            )]
            let message: Message<PrepareOkHeader> = message
                .try_into_typed()
                .expect("loopback queue must only contain PrepareOk messages");
            match incarnation {
                None => planes.0.on_ack(message).await,
                Some(incarnation) => {
                    let namespace = IggyNamespace::from_raw(message.header().group);
                    if planes
                        .1
                        .0
                        .get_by_ns(&namespace)
                        .is_some_and(|partition| partition.incarnation() == incarnation)
                    {
                        planes.1.0.on_ack(message).await;
                    }
                }
            }
            serviced += 1;
            self.cooperate().await;
        }
        serviced
    }

    pub(super) fn has_pending_loopback(&self, round: &router::LoopbackRound) -> bool {
        !round.entries.is_empty()
            || self.plane.partitions().has_ready_loopbacks()
            || self
                .plane
                .metadata()
                .consensus
                .as_ref()
                .is_some_and(VsrConsensus::has_loopback)
    }

    /// The runtime options that `init_partition` gives the partition of
    /// `namespace`: those of its topic, or the defaults without one.
    #[cfg(feature = "simulator")]
    #[must_use]
    pub fn topic_runtime_options(
        &self,
        namespace: IggyNamespace,
    ) -> server_common::PartitionRuntimeOptions
    where
        M: metadata::impls::metadata::StreamsFrontend,
    {
        self.plane.metadata().mux_stm.streams().read(|inner| {
            let Some(partition) = inner.committed_partition(namespace) else {
                return server_common::PartitionRuntimeOptions::default();
            };
            inner
                .items
                .get(namespace.stream_id())
                .and_then(|stream| stream.topics.get(namespace.topic_id()))
                .map_or_default(|topic| inner.partition_runtime(topic, partition))
        })
    }

    /// The durations that the topic of `namespace` sets for itself. All are
    /// `None` for a normal topic, a shadow topic and a topic that is gone, so
    /// the shard applies its own settings there.
    #[must_use]
    pub fn geo_durations(&self, namespace: IggyNamespace) -> iggy_common::GeoTopicDurations
    where
        M: StreamsFrontend,
    {
        self.plane.metadata().mux_stm.streams().read(|inner| {
            inner
                .items
                .get(namespace.stream_id())
                .and_then(|stream| stream.topics.get(namespace.topic_id()))
                .map_or_default(|topic| topic.resolved.geo_durations)
        })
    }

    /// How the polls of `namespace` read the store through the shard's read
    /// cache: the limit and the readahead that its topic sets for each of
    /// its partitions. The topic's `read_cache_size` is shared evenly between
    /// its partitions, as `local_retention_size` is. What the topic does not
    /// set, and every setting of a topic that is gone, is left to the shard,
    /// so only the shard's budget binds there.
    #[must_use]
    pub fn partition_read_settings(
        &self,
        namespace: IggyNamespace,
    ) -> partitions::PartitionReadSettings
    where
        M: StreamsFrontend,
    {
        self.plane.metadata().mux_stm.streams().read(|inner| {
            inner
                .items
                .get(namespace.stream_id())
                .and_then(|stream| stream.topics.get(namespace.topic_id()))
                .map_or(partitions::PartitionReadSettings::SHARD, |topic| {
                    read_settings_of(topic.resolved.read_cache, topic.partitions.len())
                })
        })
    }

    /// Simulator-only: mutates `IggyPartitions` off the pump task, bypassing the
    /// reconciler's `ReconcileOp::InsertOwned` funnel (production's runtime path;
    /// bootstrap recovery uses `load_partition`). VSR replica id comes from
    /// `PartitionConsensusConfig`, not `self.id` (the local shard index).
    ///
    /// `superblock` is this group's durable `(view, log_view)` store. `None` takes
    /// the storeless branch, where the persist gate marks every view durable
    /// without writing, leaving the gate, its write-failure fence and view
    /// recovery unexercised. Passing one in gets the production contract: a
    /// recorded view is restored before the group joins, and a failed write
    /// withholds every view-scoped send. `recovered_state` is that store's last
    /// record, read by the caller because the store's read is async and this is
    /// not.
    ///
    /// `retained` is the log a previous incarnation left behind, standing in for
    /// the segments a real boot recovers from. `None` is right for a first
    /// materialisation and wrong for a restart: a rebuilt partition with no data
    /// reports `commit_offset` 0, which reads as a regression rather than a
    /// harness that discarded the log.
    ///
    /// `persistence` is this group's WAL, reopened by the caller from its
    /// filesystem model. Its certificate restores `log_view` as boot's does, and
    /// every acknowledgement and view-scoped send waits for it.
    ///
    /// `materialisation` carries the committed `created_revision` and this
    /// partition's assigned initial view; see `fresh_group_start`.
    ///
    /// Once inserted, this also runs the same parked-frame redispatch as
    /// `ReconcileOp::InsertOwned`. The simulator bypasses the reconciler build,
    /// but it must not bypass the pump handoff that follows materialisation.
    // `feature = "simulator"` alone, unlike its neighbours: the body names items
    // `partitions` gates the same way, and a `test` arm cannot turn those on.
    // Under `cargo test -p shard` that arm fires from shard's own `cfg(test)`
    // while `partitions` builds as a plain dependency, so `RetainedPartitionLog`
    // and `adopt_retained_log` are configured out and the crate does not compile.
    // The feature forwards to `partitions/simulator` instead.
    /// The WAL runs on the simulator's filesystem model. The retained log and
    /// receipts stand in for segment and receipt files, which it does not model.
    ///
    /// # Panics
    /// When the built-in state machines fail to register on the partition it
    /// just built, which only a duplicate registration could cause.
    #[cfg(feature = "simulator")]
    pub fn init_partition(
        &self,
        namespace: IggyNamespace,
        superblock: Option<Rc<SB>>,
        recovered_state: Option<&consensus::VsrState>,
        retained: Option<partitions::RetainedPartitionState>,
        persistence: Rc<partitions::PartitionPersistence>,
        materialisation: PartitionMaterialisation,
    ) where
        B: MessageBus + Clone + 'static,
        SB: 'static,
        T: ShardsTable,
        M: metadata::impls::metadata::StreamsFrontend,
    {
        let partitions = self.plane.partitions();
        if partitions.contains(&namespace) {
            return;
        }
        let PartitionMaterialisation {
            epoch,
            first_initialization,
            consumer_offsets_max,
            created_op,
            ..
        } = materialisation;
        let Ok((mut built_consensus, created_view, joins_history)) =
            materialisation.consensus(&self.partition_consensus, namespace)
        else {
            tracing::warn!(
                shard = self.id,
                namespace_raw = namespace.inner(),
                "The resolved configuration of partition {} does not hold this node.",
                namespace.inner()
            );
            return;
        };
        let members = built_consensus.members();
        // As the server boot restores it: views count within one configuration
        // epoch, and a crash entering the target of a move leaves the record of
        // the source, whose views can lie above the first view of the target.
        let installed_epoch = built_consensus.configuration_epoch();
        let durable_view = recovered_state
            .filter(|state| {
                state
                    .configuration
                    .as_ref()
                    .map_or(0, |record| u64::from(record.configuration.epoch()))
                    == installed_epoch
            })
            .map(|state| (state.view, state.log_view));
        // The harness's incarnation-qualified store is its initialization ledger.
        // Recovered metadata can precede the group's first materialization;
        // missing retained history alone cannot distinguish that from data loss.
        built_consensus.set_recovery_election_allowed(
            (first_initialization || retained.is_some()) && !joins_history,
        );
        let restarted =
            (retained.is_some() || !first_initialization || joins_history) && members.len() > 1;
        let consensus::FreshGroupStart {
            join,
            view_fallback,
            seed_view,
        } = consensus::fresh_group_start(restarted, durable_view, created_view);

        // Recorded view first, exactly as the two boot paths order it: restoring
        // after `init` would advertise a view older than the recorded one.
        built_consensus.restore_view(consensus::ViewRestore {
            durable_view,
            view_fallback,
            seed_view,
        });
        if built_consensus.is_learner() {
            // A learner pulls the history it stages, as `restored_learner` does.
            built_consensus.begin_state_transfer_await();
        } else {
            // A rebuilt replica cannot know the group's `(op, commit)`: the
            // partition journal is in-memory and segments carry no op numbers.
            // So in a cluster it joins quorum-invisible and asks the view's
            // primary rather than resuming as a primary its peers may have
            // replaced. Plain `init` would set `Status::Normal` and arm the
            // commit broadcast on whichever replica is primary-by-index, the
            // split-brain `init_as_backup` exists to prevent.
            built_consensus.join(join);
        }

        let stats = Arc::new(PartitionStats::default());
        let mut partition = IggyPartition::with_in_memory_storage(
            stats,
            built_consensus,
            partitions.config().segment_size,
        );
        // Simulator partitions have no on-disk segment files, so even single-copy
        // partitions must keep their committed batches in the in-memory journal
        // ring for polls and learner pre-copy.
        partition.log.journal().inner.set_repair_retention(true);
        #[expect(
            clippy::expect_used,
            reason = "the partition was built just above and has registered, restored and \
                      applied nothing, and the built-in machines have distinct ids and kinds: \
                      the partitions tests register them on each partition that they build"
        )]
        partition
            .register_builtin_state_machines()
            .expect("a fresh partition registers its built-in state machines");
        partition.set_created_revision(epoch);
        partition.set_runtime_options(self.topic_runtime_options(namespace));
        partition.set_consumer_offsets_max(consumer_offsets_max);
        if let Some(superblock) = superblock {
            partition.set_superblock(superblock, recovered_state);
        }
        // Retained log before the frontier restore, so the restore maxes against
        // the offsets the log proved rather than the zeroes of an empty one.
        // `restore_offset_frontier` takes each counter's own max against what is
        // already loaded, so neither can be lowered here -- but only if the log is
        // adopted first, or those maxes are taken against the zeroes of a
        // partition that has not got its offsets back yet.
        if let Some(state) = retained {
            let head_op = state.head_op;
            let applied_op = state.applied_op;
            let prepare_checksum = state.prepare_checksum;
            partition.adopt_retained_log(state);
            let consensus = partition.consensus();
            consensus.sequencer().set_sequence(head_op);
            consensus.restore_commit_state(applied_op, applied_op);
            consensus.set_last_prepare_checksum(prepare_checksum);
        }
        // The SAME call the boot paths make, not a copy of it: this restore is
        // a max against what the segments already proved, and a harness running
        // a divergent copy of that rule cannot catch a violation of it. Without
        // the restore at all, a simulator replica rebuilt against a retained
        // store resumes minting at 0 while its group is at N.
        partition.restore_offset_frontier(recovered_state);
        partition.set_disk_io(partitions.config().disk_io);
        partition.attach_simulated_persistence(persistence);
        partition.consensus().resume_adopted_view();
        // Match production's solo reservation handling. A replicated WAL may
        // retain a suffix the next view discards; anchoring at its dirty offset
        // would prevent truncation from restoring the earlier append point.
        if members.len() == 1 && !partition.durability().is_persisted() {
            partition.reanchor_in_memory_to_mint_frontier(partitions.config().segment_size);
        }
        // After the retained log, whose frontier the adoption assigns.
        partition.start_at_create_op(created_op);
        let _: LocalIdx = partitions.insert(namespace, partition);
        if self.redispatch_parked_frames(namespace, epoch) {
            // This mutation occurs outside the pump, unlike production's
            // `InsertOwned`. Wake the ranked redispatch arm so quiescence does
            // not leave real work staged without a poll source.
            self.wake_reconcile_apply();
        }
    }

    pub(super) fn partition_incarnation_matches(
        &self,
        partition: &IggyPartition<B, SB>,
        partition_incarnation: u64,
        frame: Command,
    ) -> bool {
        if partition_incarnation == partition.created_revision() {
            return true;
        }
        let drops = self.metrics.record_partition_incarnation_mismatch(frame);
        // Paced per command: delete + recreate churn drops these for every frame
        // a peer on the other incarnation sends until it converges.
        if self
            .incarnation_mismatch_warns
            .borrow_mut()
            .entry(frame as u8)
            .or_default()
            .admit(self.ticks())
        {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                namespace = partition.consensus().group(),
                ?frame,
                partition_incarnation,
                hosted_incarnation = partition.created_revision(),
                drops,
                "dropping partition control frame of another incarnation"
            );
        }
        false
    }

    /// Committed `created_revision` of a partition that this node stores and
    /// this shard has not built. `None` for a tombstoned namespace: its
    /// partition is torn down or rebuilt, not awaited.
    fn unbuilt_partition_revision(&self, namespace: IggyNamespace) -> Option<u64>
    where
        M: StreamsFrontend,
    {
        let partitions = self.plane.partitions();
        if partitions.contains(&namespace) || partitions.is_tombstoned(&namespace) {
            return None;
        }
        self.stored_partition_revision(namespace)
    }

    /// The hash owner of `namespace` when this node stores its partition.
    pub(super) fn stored_partition_owner(&self, namespace: IggyNamespace) -> Option<u16>
    where
        M: StreamsFrontend,
    {
        self.stored_partition_revision(namespace)
            .map(|_| self.partition_shards.shard_for(&namespace))
    }

    /// Committed `created_revision` of a partition that this node stores,
    /// from local metadata alone.
    pub(super) fn stored_partition_revision(&self, namespace: IggyNamespace) -> Option<u64>
    where
        M: StreamsFrontend,
    {
        let node = self.partition_consensus.self_replica_id;
        self.plane
            .metadata()
            .mux_stm
            .streams()
            .with_committed_partition(namespace, |partition| {
                partition
                    .members
                    .is_none_or(|members| members.member(node).is_some())
                    .then_some(partition.created_revision)
            })
            .flatten()
    }

    /// Record a control frame that addresses no partition of this shard.
    ///
    /// Two cases are the ordinary gap between a create and its local build,
    /// and they count without a warning. Local metadata holds the partition at
    /// the incarnation of the frame, and the reconciler has not built it. Or
    /// local metadata is behind the create: an incarnation is the streams
    /// revision that its create set, every replica computes that revision
    /// from the same applied ops, and it only grows.
    fn note_unresolved_partition_frame(
        &self,
        namespace: IggyNamespace,
        partition_incarnation: u64,
        view: u32,
        replica: u8,
        frame: Command,
    ) where
        M: StreamsFrontend,
    {
        let streams = self.plane.metadata().mux_stm.streams();
        let local_revision = streams.read(|inner| inner.revision);
        let awaited = partition_incarnation > local_revision
            || self.unbuilt_partition_revision(namespace) == Some(partition_incarnation);
        if awaited {
            self.metrics.record_partition_frame_dropped_unbuilt();
            tracing::debug!(
                target: "shard",
                shard = self.id,
                namespace = namespace.inner(),
                partition_incarnation,
                view,
                replica,
                ?frame,
                "dropping VSR control frame: its partition is not built here yet"
            );
        } else {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                namespace = namespace.inner(),
                view,
                replica,
                ?frame,
                "dropping VSR control frame: namespace matches neither metadata nor partition consensus"
            );
        }
    }

    /// Resolve the single partition a VSR control frame addresses, keyed by
    /// `header.group`. Returns `None` when the namespace matches neither
    /// metadata nor a live partition consensus, which
    /// [`Self::note_unresolved_partition_frame`] records. Returns `&mut` because
    /// `on_do_view_change` / `on_commit` need it for `commit_journal`; the read-
    /// only callers reborrow `&`. Pump-only (sole mutator), so the `&mut` formed
    /// here via interior mutability cannot alias a concurrent reconcile.
    pub(super) fn resolve_partition_target<'a>(
        &self,
        partitions: &'a IggyPartitions<B, SB>,
        namespace: u64,
        partition_incarnation: u64,
        view: u32,
        replica: u8,
        frame: Command,
    ) -> Option<&'a mut IggyPartition<B, SB>>
    where
        B: MessageBus,
        M: StreamsFrontend,
    {
        let Some(partition) = partitions.get_mut_by_ns(&IggyNamespace::from_raw(namespace)) else {
            self.note_unresolved_partition_frame(
                IggyNamespace::from_raw(namespace),
                partition_incarnation,
                view,
                replica,
                frame,
            );
            return None;
        };
        debug_assert_eq!(
            partition.consensus().group(),
            namespace,
            "keyed partition lookup must match the frame namespace"
        );
        if !self.partition_incarnation_matches(partition, partition_incarnation, frame) {
            return None;
        }
        // A stale primary's heartbeat asks the current primary to announce its view.
        if view < partition.consensus().view() && frame != Command::Commit {
            return None;
        }
        Some(partition)
    }
}
