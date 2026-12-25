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

use super::{commit_batch, control_body_checksum, rebuild_pipeline_entries};
use consensus::{
    Consensus, Pipeline, ReplicationSend, VsrAction, VsrConsensus, encode_prepare_headers,
    restamp_prepare_view,
};
use iggy_binary_protocol::{
    Command, CommitEntry, ConsensusHeader, HeartbeatState, PrepareHeader, PrepareOkHeader,
    RequestStartViewHeader, StartViewChangeHeader, StartViewHeader,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle, stop_on_poisoned_journal};
use message_bus::MessageBus;
use partitions::IggyPartition;
use server_common::iobuf::Frozen;
use server_common::{MESSAGE_ALIGN, Message};

/// The `RequestStartView` frame of `consensus` for `view` of `group`. It
/// carries this replica's incarnation, so the answering `StartView` proves by
/// its echo that it post-dates a restart.
#[expect(clippy::cast_possible_truncation, reason = "the frame is one header")]
pub fn request_start_view_message<B, P>(
    consensus: &VsrConsensus<B, P>,
    view: u32,
    group: u64,
) -> Frozen<MESSAGE_ALIGN>
where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
{
    Message::<RequestStartViewHeader>::new(size_of::<RequestStartViewHeader>())
        .transmute_header(|_, h: &mut RequestStartViewHeader| {
            h.command = Command::RequestStartView;
            h.partition_incarnation = consensus.partition_incarnation();
            h.configuration_epoch = consensus.configuration_epoch();
            h.cluster = consensus.cluster();
            h.replica = consensus.replica();
            h.view = view;
            h.incarnation = consensus.incarnation();
            h.group = group;
            h.size = size_of::<RequestStartViewHeader>() as u32;
            h.seal();
        })
        .into_generic()
        .into_frozen()
}

/// The `StartView` frame of `consensus` with the log headers in `suffix`.
#[expect(
    clippy::cast_possible_truncation,
    reason = "the suffix holds one header per op, each from a `DoViewChange` suffix of at most \
              `DVC_HEADERS_MAX` (128) headers of one of at most `REPLICAS_MAX` (32) replicas, far \
              below the 4 GiB of a `u32` size"
)]
pub fn start_view_message<B, P>(
    consensus: &VsrConsensus<B, P>,
    view: u32,
    op: u64,
    commit: u64,
    incarnation: u128,
    group: u64,
    suffix: &[PrepareHeader],
) -> Frozen<MESSAGE_ALIGN>
where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
{
    let header_size = size_of::<StartViewHeader>();
    let total_size = header_size + size_of_val(suffix);
    let mut message = Message::<StartViewHeader>::new(total_size);
    // Body first: `transmute_header` zeroes only the header region.
    encode_prepare_headers(suffix, &mut message.as_mut_slice()[header_size..total_size]);
    let body_checksum = control_body_checksum(&message.as_slice()[header_size..total_size]);
    message
        .transmute_header(|_, h: &mut StartViewHeader| {
            h.checksum_body = body_checksum;
            h.command = Command::StartView;
            h.partition_incarnation = consensus.partition_incarnation();
            h.configuration_epoch = consensus.configuration_epoch();
            h.cluster = consensus.cluster();
            h.replica = consensus.replica();
            h.view = view;
            h.op = op;
            h.commit = commit;
            h.incarnation = incarnation;
            h.group = group;
            h.size = total_size as u32;
            h.seal();
        })
        .into_generic()
        .into_frozen()
}

/// Dispatch a list of `VsrAction`s by constructing the appropriate
/// protocol messages and sending them via the consensus message bus.
pub async fn dispatch_vsr_actions<B, P, J>(
    consensus: &VsrConsensus<B, P>,
    journal: Option<&J>,
    actions: &[VsrAction],
) where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
    J: JournalHandle,
    <J as JournalHandle>::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
{
    let sender = MemberSender {
        consensus,
        self_id: consensus.replica(),
        cluster: consensus.cluster(),
        replica_count: consensus.replica_count(),
    };

    #[cfg(debug_assertions)]
    assert_view_sends_durable(consensus, actions);

    for action in actions {
        match action {
            VsrAction::SendStartViewChange { view, group } => {
                sender.start_view_change(*view, *group).await;
            }
            VsrAction::SendDoViewChange { view, .. } => {
                sender.do_view_change(action, *view).await;
            }
            VsrAction::SendRequestStartView { view, group } => {
                sender.request_start_view(*view, *group).await;
            }
            VsrAction::SendStartView {
                view,
                op,
                commit,
                incarnation,
                target,
                group,
                suffix,
            } => {
                let frozen = start_view_message(
                    consensus,
                    *view,
                    *op,
                    *commit,
                    *incarnation,
                    *group,
                    suffix,
                );
                // A probe echo is addressed to its requester: the incarnation it
                // carries is that replica's freshness proof, and a peer recovering
                // at the same time would read it as foreign and reject a current
                // StartView.
                sender.send_or_broadcast(*target, frozen).await;
            }
            VsrAction::SendRecoveryChallenge { member, challenge } => {
                let probe = consensus.recovery_challenge(*challenge);
                sender
                    .send(*member, probe.into_generic().into_frozen())
                    .await;
            }
            VsrAction::SendPrepareOk {
                view,
                from_op,
                to_op,
                target,
                group,
            } => {
                sender
                    .prepare_oks(journal, *view, *from_op, *to_op, *target, *group)
                    .await;
            }
            VsrAction::RetransmitPrepares { targets } => {
                sender.retransmit_prepares(journal, targets).await;
            }
            VsrAction::RebuildPipeline { from_op, to_op } => {
                sender.rebuild_pipeline(journal, *from_op, *to_op);
            }
            // Handled by the caller, which owns the plane's journal. Metadata
            // ignores `RetryLocalWrite` and re-acks via `repair_primary_self_acks`.
            VsrAction::CommitJournal | VsrAction::RetryLocalWrite { .. } => {}
            // The ticks queue Commits and replies in the shard outboxes. Any
            // that reach this point leave at once as a batch of one entry.
            VsrAction::SendCommitReply {
                view,
                group,
                timestamp_monotonic,
                target,
                ..
            } => {
                sender
                    .commit_reply(*view, *group, *timestamp_monotonic, *target)
                    .await;
            }
            VsrAction::SendCommit {
                view,
                commit,
                group,
                timestamp_monotonic,
                heartbeat_state,
                target,
            } => {
                sender
                    .commit(
                        *view,
                        *commit,
                        *group,
                        *timestamp_monotonic,
                        *heartbeat_state,
                        *target,
                    )
                    .await;
            }
        }
    }
}

// Centralized durable-before-send tripwire: a view-scoped message must never
// advertise a (view, log_view) the superblock has not recorded, or a crash could
// recover an older view than one a peer already saw, splitting the brain or
// losing a commit. Every caller on BOTH planes persists first (the view-change
// dispatch sites, the tick, and each plane's PrepareOk send gate), so this
// asserts they did rather than letting a future bypass through silently.
// `RequestStartView` is exempt, being a probe that asks to LEARN the view rather
// than advertise it. Partitions without an attached superblock (in-memory,
// simulated) pass vacuously: their persist gate records "durable = current"
// instead of writing, precisely so this assert stays meaningful for the groups
// that do have a store.
#[cfg(debug_assertions)]
fn assert_view_sends_durable<B, P>(consensus: &VsrConsensus<B, P>, actions: &[VsrAction])
where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
{
    for action in actions {
        let advertises_view = matches!(
            action,
            VsrAction::SendStartViewChange { .. }
                | VsrAction::SendDoViewChange { .. }
                | VsrAction::SendStartView { .. }
                | VsrAction::SendPrepareOk { .. }
                // A backup drops a Commit whose view differs from its own, and a
                // primary answers an older-view one with a StartView, so the
                // heartbeat advertises a view like the rest. Gated today only
                // because its sole emitter rides the tick, which persists first.
                | VsrAction::SendCommit { .. }
                | VsrAction::SendCommitReply { .. }
        );
        debug_assert!(
            !advertises_view || !consensus.needs_superblock_persist(),
            "durable-before-send violated: dispatching a view-scoped action for \
             namespace {} while the superblock is behind the in-memory view {}",
            consensus.group(),
            consensus.view(),
        );
    }
}

/// The sends of one [`dispatch_vsr_actions`] call. It reads the replica, the
/// cluster and the member count of `consensus` once, before its first send.
struct MemberSender<'a, B, P>
where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
{
    consensus: &'a VsrConsensus<B, P>,
    self_id: u8,
    cluster: u128,
    replica_count: u8,
}

impl<B, P> MemberSender<'_, B, P>
where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
{
    async fn send(&self, target: u8, msg: Frozen<MESSAGE_ALIGN>) {
        if let Err(e) = self.consensus.send_to_member(target, msg).await {
            tracing::debug!(target: "shard", replica = self.self_id, target, "bus send failed: {e}");
        }
    }

    async fn broadcast(&self, frozen: Frozen<MESSAGE_ALIGN>) {
        // Freeze once at the primary; each target just bumps the atomic
        // refcount on the underlying ControlBlock.
        for target in 0..self.replica_count {
            if target != self.self_id {
                self.send(target, frozen.clone()).await;
            }
        }
    }

    async fn send_or_broadcast(&self, target: Option<u8>, frozen: Frozen<MESSAGE_ALIGN>) {
        match target {
            Some(replica) => self.send(replica, frozen).await,
            None => self.broadcast(frozen).await,
        }
    }

    #[expect(clippy::cast_possible_truncation, reason = "the frame is one header")]
    async fn start_view_change(&self, view: u32, group: u64) {
        let consensus = self.consensus;
        let msg = Message::<StartViewChangeHeader>::new(size_of::<StartViewChangeHeader>())
            .transmute_header(|_, h: &mut StartViewChangeHeader| {
                h.command = Command::StartViewChange;
                h.partition_incarnation = consensus.partition_incarnation();
                h.configuration_epoch = consensus.configuration_epoch();
                h.cluster = self.cluster;
                h.replica = self.self_id;
                h.view = view;
                h.group = group;
                h.size = size_of::<StartViewChangeHeader>() as u32;
                h.seal();
            });
        self.broadcast(msg.into_generic().into_frozen()).await;
    }

    async fn do_view_change(&self, action: &VsrAction, view: u32) {
        let consensus = self.consensus;
        let Some(msg) = consensus.do_view_change_frame(action) else {
            tracing::error!(
                target: "shard",
                group = consensus.group(),
                view,
                "Cannot frame the DoViewChange of view {view}: its suffix exceeds a frame."
            );
            return;
        };
        // Broadcast, not unicast to `target`: a backup seeing a DVC for a
        // newer view adopts it instead of waiting out its heartbeat
        // timeout, which converges the view change in one round.
        self.broadcast(msg.into_generic().into_frozen()).await;
    }

    async fn request_start_view(&self, view: u32, group: u64) {
        let consensus = self.consensus;
        if consensus.awaits_recovery_view() {
            let probe = consensus.storage_view_probe().into_generic().into_frozen();
            let targets = consensus.recovery_probe_targets();
            tracing::trace!(
                target: "iggy.recovery",
                namespace_raw = group,
                replica = self.self_id,
                view,
                awaited = consensus.recovery_view_awaited(),
                targets,
                "Sending recovery probe"
            );
            for target in (0..self.replica_count).filter(|member| targets & (1 << member) != 0) {
                self.send(target, probe.clone()).await;
            }
            return;
        }
        self.broadcast(request_start_view_message(consensus, view, group))
            .await;
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "each frame is one header, and `Journal::header` takes the op as a usize, which \
                  holds every op on the 64-bit targets the server builds for"
    )]
    async fn prepare_oks<J>(
        &self,
        journal: Option<&J>,
        view: u32,
        from_op: u64,
        to_op: u64,
        target: u8,
        group: u64,
    ) where
        J: JournalHandle,
        <J as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        let consensus = self.consensus;
        if !consensus.sends_prepare_ok() {
            return;
        }
        let Some(journal) = journal else {
            return;
        };
        stop_on_poisoned_journal(journal.handle());
        for op in from_op..=to_op {
            if !consensus.view_log_entry_proven(op) {
                continue;
            }
            // Copied out of its guard: the send below awaits, and a
            // WAL trim meanwhile borrows the index mutably.
            let Some(prepare_header) = journal.handle().header(op as usize).map(|header| *header)
            else {
                continue;
            };
            let msg = Message::<PrepareOkHeader>::new(size_of::<PrepareOkHeader>())
                .transmute_header(|_, h: &mut PrepareOkHeader| {
                    h.command = Command::PrepareOk;
                    h.cluster = self.cluster;
                    h.replica = self.self_id;
                    h.view = view;
                    h.op = op;
                    h.commit = consensus.commit_max();
                    h.timestamp = prepare_header.timestamp;
                    h.parent = prepare_header.parent;
                    h.prepare_checksum = prepare_header.checksum;
                    h.request = prepare_header.request;
                    h.operation = prepare_header.operation;
                    h.group = group;
                    h.configuration_epoch = consensus.configuration_epoch();
                    h.size = size_of::<PrepareOkHeader>() as u32;
                    h.seal();
                });
            self.send(target, msg.into_generic().into_frozen()).await;
        }
    }

    async fn retransmit_prepares<J>(
        &self,
        journal: Option<&J>,
        targets: &[(PrepareHeader, Vec<u8>)],
    ) where
        J: JournalHandle,
        <J as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        let consensus = self.consensus;
        let Some(journal) = journal else {
            return;
        };
        let current_view = consensus.view();
        for (header, replicas) in targets {
            let Some(prepare) = journal.handle().entry(header).await else {
                continue;
            };
            // Freeze the retransmit payload once; clone per target.
            let Some(frozen) =
                restamp_prepare_view(prepare.into_generic().into_frozen(), current_view)
            else {
                continue;
            };
            for replica in replicas {
                let _: bool = send_replayed_prepare(
                    consensus,
                    *replica,
                    header.op,
                    frozen.clone(),
                    ReplicationSend::Retransmit,
                )
                .await;
            }
        }
    }

    fn rebuild_pipeline<J>(&self, journal: Option<&J>, from_op: u64, to_op: u64)
    where
        J: JournalHandle,
        <J as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    {
        let consensus = self.consensus;
        let Some(journal) = journal else {
            return;
        };
        stop_on_poisoned_journal(journal.handle());
        rebuild_pipeline_entries(
            consensus,
            self.self_id,
            from_op,
            to_op,
            |op| {
                usize::try_from(op)
                    .ok()
                    .and_then(|slot| journal.handle().header(slot))
                    .map(|header| *header)
            },
            |_| consensus.may_acknowledge(),
        );
    }

    async fn commit_reply(&self, view: u32, group: u64, timestamp_monotonic: u64, target: u8) {
        let consensus = self.consensus;
        let entry = commit_batch::commit_reply_entry(consensus, group, view, timestamp_monotonic);
        if let Some(message) =
            commit_batch::encode_commit_reply_batch(self.cluster, consensus.node_id(), &[entry])
        {
            self.send(target, message.into_generic().into_frozen())
                .await;
        }
    }

    async fn commit(
        &self,
        view: u32,
        commit: u64,
        group: u64,
        timestamp_monotonic: u64,
        heartbeat_state: HeartbeatState,
        target: Option<u8>,
    ) {
        let consensus = self.consensus;
        let entry = CommitEntry::new(
            group,
            consensus.partition_incarnation(),
            view,
            commit,
            timestamp_monotonic,
            heartbeat_state,
            self.self_id,
            consensus.configuration_epoch(),
        );
        let Some(message) =
            commit_batch::encode_commit_batch(self.cluster, consensus.node_id(), &[entry])
        else {
            return;
        };
        let frozen = message.into_generic().into_frozen();
        self.send_or_broadcast(target, frozen).await;
    }
}

pub async fn dispatch_partition_wire_actions<B, P, J, SB>(
    consensus: &VsrConsensus<B, P>,
    partition: &IggyPartition<B, SB>,
    actions: Vec<VsrAction>,
) where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
    J: JournalHandle,
    J::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    SB: SuperblockStore,
{
    dispatch_partition_wire_actions_batched::<B, P, J, SB>(consensus, partition, actions, None)
        .await;
}

/// [`dispatch_partition_wire_actions`] that queues each `Commit` in `commits`
/// for the next batch. The superblock save comes first, so a group whose save
/// fails sends its `Commit` in a later batch.
pub async fn dispatch_partition_wire_actions_batched<B, P, J, SB>(
    consensus: &VsrConsensus<B, P>,
    partition: &IggyPartition<B, SB>,
    mut actions: Vec<VsrAction>,
    commits: Option<&commit_batch::CommitOutbox>,
) where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
    J: JournalHandle,
    J::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    SB: SuperblockStore,
{
    if !partition.persist_superblock_if_needed().await {
        partition.defer_wire_actions(actions);
        return;
    }
    if partition.requires_state_transfer() {
        actions.retain(sendable_while_awaiting_transfer);
    }
    if let Some(outbox) = commits {
        commit_batch::queue_commits(outbox, consensus, &mut actions);
    }
    dispatch_vsr_actions::<B, P, J>(consensus, None, &actions).await;
    dispatch_partition_journal_actions(consensus, partition, &actions).await;
}

/// Wire actions a partition awaiting a state transfer may still send: its
/// probe, the empty vote that vouches for no history but lets a group whose
/// every log is untrusted start a view, a challenge that registers a voter's
/// boot, and the reply to a primary's heartbeat in the view it adopted.
/// Without that reply a two-member primary loses its heartbeat quorum and
/// steps down before it can serve the transfer.
pub fn sendable_while_awaiting_transfer(action: &VsrAction) -> bool {
    matches!(
        action,
        VsrAction::SendRequestStartView { .. }
            | VsrAction::SendCommitReply { .. }
            | VsrAction::SendRecoveryChallenge { .. }
    ) || action.is_empty_vote()
}

/// What one of the `partition_count` partitions of a topic that sets
/// `read_cache` reads with.
pub fn read_settings_of(
    read_cache: iggy_common::TopicReadCache,
    partition_count: usize,
) -> partitions::PartitionReadSettings {
    let partition_count = u64::try_from(partition_count.max(1)).unwrap_or(u64::MAX);
    partitions::PartitionReadSettings::new(
        read_cache.size.map(|size| {
            usize::try_from(size.as_bytes_u64() / partition_count).unwrap_or(usize::MAX)
        }),
        read_cache.read_ahead.map(|bytes| bytes.as_bytes_u64()),
    )
}

pub async fn dispatch_partition_journal_actions<B, P, SB>(
    consensus: &VsrConsensus<B, P>,
    partition: &IggyPartition<B, SB>,
    actions: &[VsrAction],
) where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
    SB: SuperblockStore,
{
    let self_id = consensus.replica();
    let journal = &partition.log.journal().inner;

    // Same durable-before-send tripwire as `dispatch_vsr_actions`: this
    // dispatcher emits view-scoped `SendPrepareOk` too, and all callers are
    // persist-gated today -- assert it so a future bypass cannot slip
    // through the partition plane's own dispatcher silently.
    #[cfg(debug_assertions)]
    for action in actions {
        debug_assert!(
            !matches!(action, VsrAction::SendPrepareOk { .. })
                || !consensus.needs_superblock_persist(),
            "durable-before-send violated: dispatching a view-scoped action for \
             namespace {} while the superblock is behind the in-memory view {}",
            consensus.group(),
            consensus.view(),
        );
    }

    for action in actions {
        match action {
            VsrAction::SendPrepareOk {
                view,
                from_op,
                to_op,
                ..
            } => {
                if *view != consensus.view() {
                    continue;
                }
                for op in *from_op..=*to_op {
                    partition.acknowledge_prepare(op).await;
                }
            }
            VsrAction::RetransmitPrepares { targets } => {
                let current_view = consensus.view();
                for (header, replicas) in targets {
                    let Some(prepare) = journal.entry(header).await else {
                        continue;
                    };
                    // The partition journal already stores the wire-format
                    // `Frozen<4096>` (PrepareHeader followed by payload),
                    // so `send_to_replica` can take it directly and `clone`
                    // is a refcount bump. Matches the metadata-plane path
                    // above and avoids both the per-target 4 KiB memcpy
                    // and the prior `.expect` that would panic the shard
                    // on a corrupted journal entry.
                    let Some(prepare) = restamp_prepare_view(prepare, current_view) else {
                        continue;
                    };
                    for replica in replicas {
                        let _: bool = send_replayed_prepare(
                            consensus,
                            *replica,
                            header.op,
                            prepare.clone(),
                            ReplicationSend::Retransmit,
                        )
                        .await;
                    }
                }
            }
            VsrAction::RebuildPipeline { from_op, to_op } => {
                rebuild_pipeline_entries(
                    consensus,
                    self_id,
                    *from_op,
                    *to_op,
                    |op| journal.header_by_op(op),
                    // No self-ack before the history record, the prepare timeout re-drives it.
                    |header| consensus.may_acknowledge() && partition.register_rebuilt_ack(header),
                );
            }
            VsrAction::RetryLocalWrite { op } => {
                partition.retry_local_write(*op).await;
            }
            VsrAction::SendStartViewChange { .. }
            | VsrAction::SendDoViewChange { .. }
            | VsrAction::SendRequestStartView { .. }
            | VsrAction::SendStartView { .. }
            | VsrAction::SendRecoveryChallenge { .. }
            | VsrAction::CommitJournal
            | VsrAction::SendCommitReply { .. }
            | VsrAction::SendCommit { .. } => {}
        }
    }
}

pub async fn send_replayed_prepare<B, P>(
    consensus: &VsrConsensus<B, P>,
    target: u8,
    op: u64,
    entry: Frozen<MESSAGE_ALIGN>,
    send: ReplicationSend,
) -> bool
where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
{
    if !consensus.is_primary() || !consensus.is_normal() || consensus.is_transferring() {
        return false;
    }
    let Some(entry) = restamp_prepare_view(entry, consensus.view()) else {
        return false;
    };
    matches!(
        consensus
            .send_replicated_prepare(target, op, entry, send)
            .await,
        Ok(true)
    )
}
