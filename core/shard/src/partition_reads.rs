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
    ConnectedClientInfo, ConsumerOffsetRead, GatheredClients, IggyShard, LifecycleFrame,
    ListClientsReply, OffsetReadDeadlines, PARTITION_BUILD_HOLD, PARTITION_READ_TIMEOUT,
    PARTITION_SUBMIT_TIMEOUT, ParkedReadiness, PartitionRead, PartitionReadReply,
    PartitionSubmitRefused, PartitionSubmitTicket, ReadHold, Receiver, ReplicaTopology, Sender,
    ShardFrame, bus_timeout, channel,
};

use crate::poll::ConsumerAttachment;
use crate::poll::deferred::{
    ANY_MESSAGE, DeferredPollContext, DeferredPollRequest, MirrorSince, MirrorUse, ReadinessTarget,
    ReadinessWait, ReadyTarget,
};
use crate::shards_table::ShardsTable;
use iggy_binary_protocol::requests::messages::FETCH_REPLY_MARGIN_US;
use iggy_binary_protocol::{ConsumerSession, GenericHeader, RoutedRequestHeader};
use iggy_common::{IggyDuration, IggyError, PollingKind};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use partitions::PollingConsumer;
use server_common::Message;
use server_common::sharding::{IggyNamespace, LIST_CLIENTS_GATHER_TIMEOUT};
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::time::Duration;

/// The targets of a readiness wait and the partitions that it watches, by the
/// shard that evaluates them.
type ReadinessEvaluators = BTreeMap<u16, (Vec<ReadinessTarget>, Vec<IggyNamespace>)>;

impl PartitionRead {
    pub(crate) const fn requires_primary(&self) -> bool {
        matches!(
            self,
            Self::PollOnPrimary { .. }
                | Self::UnboundPollOnPrimary { .. }
                | Self::ConsumerOffsetOnPrimary { .. }
                | Self::ExternalGroupOffsetOnPrimary { .. }
                | Self::EndOnPrimary { .. }
                | Self::ResolveSegmentDeleteOffset { .. }
        )
    }

    /// The consumer whose messages the read polls, `None` for any other
    /// read.
    #[must_use]
    pub(crate) const fn polling_consumer(&self) -> Option<PollingConsumer> {
        match self {
            Self::PollOnPrimary { consumer, .. }
            | Self::UnboundPollOnPrimary { consumer, .. }
            | Self::Poll { consumer, .. } => Some(*consumer),
            Self::Primary
            | Self::PrimaryNow
            | Self::DeferredPoll(_)
            | Self::SessionsRetired { .. }
            | Self::RetirementDebt { .. }
            | Self::ConsumerOffset { .. }
            | Self::ConsumerOffsetOnPrimary { .. }
            | Self::ConsumerOffsetsOnPrimary { .. }
            | Self::ExternalGroupOffsetOnPrimary { .. }
            | Self::EndOnPrimary { .. }
            | Self::GroupOffsetState { .. }
            | Self::ResolveSegmentDeleteOffset { .. }
            | Self::Uncommitted => None,
        }
    }

    /// Whether the read returns polled messages or a stored consumer offset.
    #[must_use]
    pub(crate) const fn reads_messages_or_offset(&self) -> bool {
        match self {
            Self::DeferredPoll(_)
            | Self::ConsumerOffset { .. }
            | Self::ConsumerOffsetOnPrimary { .. }
            | Self::ConsumerOffsetsOnPrimary { .. }
            | Self::ExternalGroupOffsetOnPrimary { .. }
            | Self::EndOnPrimary { .. }
            | Self::PollOnPrimary { .. }
            | Self::UnboundPollOnPrimary { .. }
            | Self::Poll { .. } => true,
            Self::Primary
            | Self::PrimaryNow
            | Self::SessionsRetired { .. }
            | Self::RetirementDebt { .. }
            | Self::GroupOffsetState { .. }
            | Self::ResolveSegmentDeleteOffset { .. }
            | Self::Uncommitted => false,
        }
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    T: ShardsTable,
    SB: SuperblockStore,
{
    /// Gather every shard's connected clients (the `get_clients`
    /// scatter-gather). Broadcasts [`LifecycleFrame::ListClients`] to all
    /// shards -- including self, so the local shard answers over the same
    /// channel path -- and collects their replies.
    ///
    /// Bounded: a shard that doesn't reply within
    /// `LIST_CLIENTS_GATHER_TIMEOUT` is skipped and the partial result is
    /// logged, so one wedged shard cannot hang the read. Callers should
    /// treat the result as best-effort-complete.
    pub async fn list_all_clients(&self) -> Vec<ConnectedClientInfo> {
        self.gather_clients().await.clients
    }

    /// Count every shard's connected clients, bounded like
    /// [`Self::list_all_clients`]. Each shard replies with one number, so the
    /// periodic readers build no client records.
    pub async fn count_all_clients(&self) -> usize {
        let (count, _complete) = self
            .gather_replies(ListClientsReply::Count, 0usize, |count, shard_clients| {
                *count = count.saturating_add(shard_clients);
            })
            .await;
        count
    }

    /// Only the owner encoded in the transport id can hold this connection.
    /// The flag is false if the owner could not answer.
    pub async fn bound_tcp_address(
        &self,
        connection_id: u128,
        client_id: u128,
    ) -> (Option<(SocketAddr, u16)>, bool) {
        let owner = message_bus::client_id_owning_shard(connection_id);
        let Some(sender) = self.senders.get(usize::from(owner)) else {
            return (None, true);
        };
        let (reply, answer) = channel(1);
        let frame = ShardFrame::lifecycle(LifecycleFrame::ListClients {
            reply: ListClientsReply::BoundTcpAddress {
                connection_id,
                client_id,
                reply,
            },
        });
        if sender.try_send(frame).is_err() {
            return (None, false);
        }
        match bus_timeout(&self.bus, LIST_CLIENTS_GATHER_TIMEOUT, answer.recv()).await {
            Some(Ok(address)) => (address.map(|peer| (peer, owner)), true),
            Some(Err(_)) | None => (None, false),
        }
    }

    /// Gather administrative client details with completeness information.
    pub async fn gather_clients(&self) -> GatheredClients {
        self.gather_client_info(ListClientsReply::Clients).await
    }

    /// Gather bound session identities with completeness information for expiry decisions.
    pub async fn gather_consumer_sessions(&self) -> GatheredClients<ConsumerSession> {
        self.gather_client_info(ListClientsReply::Sessions).await
    }

    async fn gather_client_info<ClientInfo: Send + 'static>(
        &self,
        reply: fn(Sender<Vec<ClientInfo>>) -> ListClientsReply,
    ) -> GatheredClients<ClientInfo> {
        let (clients, complete) = self.gather_replies(reply, Vec::new(), Extend::extend).await;
        GatheredClients { clients, complete }
    }

    /// Broadcast one [`LifecycleFrame::ListClients`] and fold each shard's
    /// reply into `gathered`. The flag is false if a shard did not answer.
    async fn gather_replies<Reply: Send + 'static, Gathered>(
        &self,
        reply: impl Fn(Sender<Reply>) -> ListClientsReply,
        mut gathered: Gathered,
        mut fold: impl FnMut(&mut Gathered, Reply),
    ) -> (Gathered, bool) {
        let shard_count = usize::from(self.partition_shards.shard_count());
        let (reply_tx, reply_rx) = channel::<Reply>(shard_count.max(1));
        let mut expected = 0usize;
        for sender in &self.senders {
            let frame = ShardFrame::lifecycle(LifecycleFrame::ListClients {
                reply: reply(reply_tx.clone()),
            });
            if let Err(error) = sender.try_send(frame) {
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    target = sender.shard_id(),
                    "list_all_clients: inbox rejected ListClients frame: {error:?}"
                );
            } else {
                expected += 1;
            }
        }
        // Drop the local handle so `recv` returns `Err` once every shard's
        // reply sender is dropped (defensive; we also bound by count).
        drop(reply_tx);

        let mut received = 0usize;
        // One deadline across the whole gather, timed on the injected clock
        // (virtual under the simulator, wall-clock in production) via a single
        // `bus.sleep` raced against collecting every reply. Reading
        // `Instant::now` for the budget instead would desync the deterministic
        // executor, whose schedule must be a pure function of the seed; the
        // bus sleep is the clock the rest of the pump already times against.
        // Total time stays bounded by LIST_CLIENTS_GATHER_TIMEOUT and the
        // partial results gathered so far are still returned on expiry.
        let gather = async {
            while received < expected {
                match reply_rx.recv().await {
                    Ok(shard_reply) => {
                        fold(&mut gathered, shard_reply);
                        received += 1;
                    }
                    Err(_) => break, // all reply senders dropped
                }
            }
        };
        if bus_timeout(&self.bus, LIST_CLIENTS_GATHER_TIMEOUT, gather)
            .await
            .is_none()
        {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                received,
                expected,
                "list_all_clients: gather timed out; returning partial result"
            );
        }
        (gathered, received == shard_count)
    }

    /// This node's id and the cluster's node count.
    #[must_use]
    pub const fn replica_topology(&self) -> ReplicaTopology {
        ReplicaTopology::new(
            self.partition_consensus.self_replica_id,
            self.partition_consensus.replica_count,
        )
    }

    /// Run a partition read on the shard owning `namespace` and await the reply.
    ///
    /// Routes a [`LifecycleFrame::PartitionRead`] through the shards table
    /// (including sends to this shard). An unroutable namespace, missing sender,
    /// or rejected inbox submission returns [`PartitionReadReply::Rejected`]
    /// with [`IggyError::TransientNotAccepted`]: the owner never received the
    /// request, so this read cannot advance progress and is safe to retry.
    ///
    /// `None` means submission succeeded but the reply sender was dropped or
    /// the reply budget expired: `PARTITION_READ_TIMEOUT`, or the request
    /// timeout of a deferred poll, which also sets its wait deadline. A timeout drops the reply receiver
    /// without canceling a queued request or detached read. The owner discards
    /// a poll completion if it observes disconnection before admission. If
    /// timeout races with that check, completion can still advance progress and
    /// admit an automatic commit. Callers must not treat a missing reply as an
    /// accepted empty poll or as evidence that retrying cannot advance progress
    /// again.
    pub async fn partition_read(
        &self,
        namespace: IggyNamespace,
        read: PartitionRead,
    ) -> Option<PartitionReadReply>
    where
        M: StreamsFrontend,
    {
        self.partition_read_held(namespace, read, None, PARTITION_READ_TIMEOUT)
            .await
    }

    /// [`Self::partition_read`] of a requester that stops its own wait
    /// `budget` from now, as the hop target of an HTTP relay does. An owner
    /// that holds the read for a partition that cannot serve yet ends the
    /// hold one reply margin before that, so its answer still reaches the
    /// requester, and after [`PARTITION_BUILD_HOLD`] at the latest. The wait
    /// for the reply of a read that is not deferred ends with the budget too.
    pub async fn partition_read_budgeted(
        &self,
        namespace: IggyNamespace,
        read: PartitionRead,
        budget: std::time::Duration,
    ) -> Option<PartitionReadReply>
    where
        M: StreamsFrontend,
    {
        let micros =
            |duration: std::time::Duration| u64::try_from(duration.as_micros()).unwrap_or(u64::MAX);
        let hold =
            micros(PARTITION_BUILD_HOLD).min(micros(budget).saturating_sub(FETCH_REPLY_MARGIN_US));
        let hold_deadline = self.bus.monotonic_micros().saturating_add(hold);
        self.partition_read_held(
            namespace,
            read,
            Some(ReadHold {
                deadline: hold_deadline,
                created_revision: None,
            }),
            PARTITION_READ_TIMEOUT.min(budget),
        )
        .await
    }

    /// [`Self::partition_read`] with the end of a hold of `read`, see
    /// [`LifecycleFrame::PartitionRead`], and the reply budget of a read that
    /// is not deferred.
    async fn partition_read_held(
        &self,
        namespace: IggyNamespace,
        mut read: PartitionRead,
        hold: Option<ReadHold>,
        reply_timeout: std::time::Duration,
    ) -> Option<PartitionReadReply>
    where
        M: StreamsFrontend,
    {
        let timeout = if let PartitionRead::DeferredPoll(request) = &mut read {
            let now = self.bus.monotonic_micros();
            let wait = self
                .deferred_polls
                .wait_us(request.options.max_wait.as_micros());
            let (Some(deadline), Some(request_deadline)) = (
                now.checked_add(wait),
                now.checked_add(request.options.request_timeout.as_micros()),
            ) else {
                return Some(PartitionReadReply::Rejected(IggyError::InvalidCommand));
            };
            request.deadline = deadline;
            request.request_deadline = request_deadline;
            request.options.request_timeout.get_duration()
        } else {
            reply_timeout
        };
        self.partition_read_within(namespace, read, timeout, hold)
            .await
    }

    /// Sends `read` and waits for its reply for `timeout` at most. See
    /// [`Self::partition_read`] for the reply.
    async fn partition_read_within(
        &self,
        namespace: IggyNamespace,
        read: PartitionRead,
        timeout: std::time::Duration,
        hold: Option<ReadHold>,
    ) -> Option<PartitionReadReply>
    where
        M: StreamsFrontend,
    {
        let (target, reply_rx) = match self.send_partition_read(namespace, read, hold) {
            Ok(sent) => sent,
            Err(error) => return Some(PartitionReadReply::Rejected(error)),
        };
        match bus_timeout(&self.bus, timeout, reply_rx.recv()).await {
            Some(Ok(reply)) => Some(reply),
            Some(Err(_)) => {
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    target,
                    "partition_read: reply sender dropped (handler not wired / shutdown)"
                );
                None
            }
            None => {
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    target,
                    "partition_read: owning shard did not reply within budget"
                );
                None
            }
        }
    }

    /// [`PartitionRead::ConsumerOffsetOnPrimary`] for each of `offset_reads`,
    /// in order. The partitions that this shard owns are read in place, unless
    /// one cannot serve yet and `hold_until` leaves time to hold it. The others
    /// go in one frame for each owner shard, all at once.
    ///
    /// An owner holds its frame for a partition that cannot serve yet, until
    /// `hold_until` at the latest, and then answers each read alone. The wait
    /// for each owner ends at `answer_by`, and after `PARTITION_READ_TIMEOUT`
    /// at the latest, so the answers of the other owners are kept. Give
    /// `hold_until` a margin before `answer_by`, or the answer of a hold that
    /// ends unserved arrives too late.
    ///
    /// `None` where an owner dropped the reply or did not answer in time.
    /// A namespace that no shard owns, or an inbox that refuses the frame,
    /// returns [`PartitionReadReply::Rejected`] with
    /// [`IggyError::TransientNotAccepted`].
    pub async fn consumer_offsets_on_primary(
        &self,
        offset_reads: Vec<ConsumerOffsetRead>,
        OffsetReadDeadlines {
            hold_until,
            answer_by,
        }: OffsetReadDeadlines,
    ) -> Vec<Option<PartitionReadReply>>
    where
        M: StreamsFrontend,
    {
        debug_assert!(
            hold_until <= answer_by,
            "hold_until {hold_until} is after answer_by {answer_by}"
        );
        let mut replies: Vec<Option<PartitionReadReply>> = std::iter::repeat_with(|| None)
            .take(offset_reads.len())
            .collect();
        let mut owners: BTreeMap<u16, (Vec<usize>, Vec<ConsumerOffsetRead>)> = BTreeMap::new();
        // The first reads of a fetch leave no time for a hold. They are read
        // in place, without the lookups that tell whether a partition can serve.
        let holdable = hold_until > self.bus.monotonic_micros();
        for (index, read) in offset_reads.into_iter().enumerate() {
            match self.read_owner(read.namespace) {
                // A read whose partition cannot serve yet goes through the
                // inbox, where it is held.
                Some(owner)
                    if owner == self.id && !(holdable && self.awaits_start(read.namespace)) =>
                {
                    replies[index] = Some(self.consumer_offset_on_primary(read));
                }
                Some(owner) => {
                    let (indexes, reads) = owners.entry(owner).or_default();
                    indexes.push(index);
                    reads.push(read);
                }
                None => {
                    replies[index] = Some(PartitionReadReply::Rejected(
                        IggyError::TransientNotAccepted,
                    ));
                }
            }
        }
        let budget =
            std::time::Duration::from_micros(answer_by.saturating_sub(self.bus.monotonic_micros()))
                .min(PARTITION_READ_TIMEOUT);
        let answers =
            futures::future::join_all(owners.into_values().map(|(indexes, reads)| async {
                let Some(namespace) = reads.first().map(|read| read.namespace) else {
                    return (indexes, None);
                };
                let read = PartitionRead::ConsumerOffsetsOnPrimary { reads, hold_until };
                let reply = self
                    .partition_read_within(namespace, read, budget, None)
                    .await;
                (indexes, reply)
            }))
            .await;
        for (indexes, reply) in answers {
            match reply {
                Some(PartitionReadReply::ConsumerOffsets(offsets))
                    if offsets.len() == indexes.len() =>
                {
                    for (index, offset) in indexes.into_iter().zip(offsets) {
                        replies[index] = Some(offset);
                    }
                }
                Some(PartitionReadReply::Rejected(error)) => {
                    for index in indexes {
                        replies[index] = Some(PartitionReadReply::Rejected(error.clone()));
                    }
                }
                _ => {}
            }
        }
        replies
    }

    /// The shard that a read of messages or offsets of `namespace` goes to:
    /// that of its routing row, and without a row the hash owner when this
    /// node stores the partition, as `send_partition_read` routes it. A wait
    /// for messages asks the same shard, so it refuses no target that a read
    /// would serve.
    #[must_use]
    pub fn read_owner(&self, namespace: IggyNamespace) -> Option<u16>
    where
        M: StreamsFrontend,
    {
        self.shards_table
            .shard_for(namespace)
            .or_else(|| self.stored_partition_owner(namespace))
    }

    /// One zero-wait read of a fetch on the owner of `namespace`. The owner
    /// tests `request_deadline` before it commits, so a late read commits
    /// nothing. This read has no timer: its caller drops the future at its
    /// reply deadline, a margin after `request_deadline`, so that a read that
    /// committed reaches it.
    ///
    /// `None` means that no time was left, or that the owner dropped the
    /// reply. A namespace that no shard owns, or an inbox that refuses the
    /// frame, returns [`PartitionReadReply::Rejected`] with
    /// [`IggyError::TransientNotAccepted`].
    pub async fn deferred_read(
        &self,
        namespace: IggyNamespace,
        mut request: DeferredPollRequest,
        request_deadline: u64,
    ) -> Option<PartitionReadReply>
    where
        M: StreamsFrontend,
    {
        let now = self.bus.monotonic_micros();
        let remaining = request_deadline
            .checked_sub(now)
            .filter(|remaining| *remaining > 0)?;
        request.options.max_wait = IggyDuration::new(Duration::ZERO);
        request.options.request_timeout = IggyDuration::from(remaining);
        request.deadline = now;
        request.request_deadline = request_deadline;
        let read = PartitionRead::DeferredPoll(Box::new(request));
        match self.send_partition_read(namespace, read, None) {
            Ok((_, reply)) => reply.recv().await.ok(),
            Err(error) => Some(PartitionReadReply::Rejected(error)),
        }
    }

    /// Sends `read` to the shard that owns `namespace`, and returns that shard
    /// and the receiver of its reply. A namespace that no shard owns, or an
    /// inbox that refuses the frame, gives `TransientNotAccepted`.
    ///
    /// A namespace without a routing row goes to its hash owner in two cases.
    /// `Primary` and `SessionsRetired` always do, because their callers take
    /// the `NotFound` of that owner as a transient miss. A read of messages or
    /// offsets does when this node stores the partition: the owner can have
    /// built it before this shard seeded its row, and it holds the read while
    /// it has not. Every other read stays a miss here.
    fn send_partition_read(
        &self,
        namespace: IggyNamespace,
        read: PartitionRead,
        hold: Option<ReadHold>,
    ) -> Result<(u16, Receiver<PartitionReadReply>), IggyError>
    where
        M: StreamsFrontend,
    {
        let target = if read.reads_messages_or_offset() {
            self.read_owner(namespace)
        } else {
            self.shards_table.shard_for(namespace).or_else(|| {
                matches!(
                    read,
                    PartitionRead::Primary
                        | PartitionRead::PrimaryNow
                        | PartitionRead::SessionsRetired { .. }
                        | PartitionRead::Uncommitted
                )
                .then(|| self.partition_shards.shard_for(&namespace))
            })
        };
        let Some(target) = target else {
            tracing::debug!(
                target: "shard",
                shard = self.id,
                namespace_raw = namespace.inner(),
                "partition_read: namespace not routable (not materialised yet or deleted)"
            );
            return Err(IggyError::TransientNotAccepted);
        };
        let (reply_tx, reply_rx) = channel::<PartitionReadReply>(1);
        let frame = ShardFrame::lifecycle(LifecycleFrame::PartitionRead {
            namespace,
            read,
            reply: reply_tx,
            hold,
        });
        let Some(sender) = self.senders.get(target as usize) else {
            return Err(IggyError::TransientNotAccepted);
        };
        if let Err(error) = sender.try_send(frame) {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                target,
                "partition_read: inbox rejected PartitionRead frame: {error:?}"
            );
            return Err(IggyError::TransientNotAccepted);
        }
        Ok((target, reply_rx))
    }

    /// Wait until the targets hold `min_count` messages.
    ///
    /// This shard evaluates the targets that it owns or mirrors in place, and
    /// it sends one [`LifecycleFrame::ReadinessWait`] to the owner of each
    /// other target.
    /// Every evaluator answers once at admission, so the result covers all
    /// targets that are ready at the start, also for a zero wait. Only this
    /// shard sees a sum, so an owner answers on its first ready target and
    /// ends the wait. The wait also ends when the sum of the targets on this
    /// shard reaches `min_count`, or at the deadline. At the end, this shard
    /// adds its own targets that hold messages, also below `min_count`. An
    /// empty list means that the wait expired without messages. An owner
    /// that gets an `Offset` target starts to push its state here, so that
    /// the next waits on it stay on this shard. A mirror without those pushes
    /// can lag its partition, so a wait that ends on other targets asks the
    /// owners again for the targets that such a mirror found empty, unless a
    /// push refreshed the mirror during the wait, in which case the wait reads
    /// the mirror once more and asks the owner only when the mirror still
    /// holds nothing and its owner stopped pushing.
    ///
    /// # Errors
    /// Returns the first rejection. A target that no shard owns, or an inbox
    /// that refuses the frame, returns `TransientNotAccepted`. An evaluator
    /// that does not answer its admission within `PARTITION_READ_TIMEOUT`,
    /// or within `admission_wait` when the caller gives a shorter one,
    /// returns `ShardCommunicationError`, unless another target is ready.
    /// The wait then returns the ready targets of the evaluators that answered.
    pub async fn wait_for_messages(
        &self,
        context: DeferredPollContext,
        targets: Vec<ReadinessTarget>,
        max_wait: std::time::Duration,
        min_count: u32,
        admission_wait: Option<std::time::Duration>,
    ) -> Result<Vec<ReadyTarget>, IggyError>
    where
        M: StreamsFrontend,
    {
        let now = self.bus.monotonic_micros();
        let deadline = u64::try_from(max_wait.as_micros())
            .ok()
            .and_then(|wait| now.checked_add(wait))
            .ok_or(IggyError::InvalidCommand)?;
        let admission_end = admission_wait
            .map(|wait| now.saturating_add(u64::try_from(wait.as_micros()).unwrap_or(u64::MAX)));
        // A zero wait asks the owners, so that its answer covers every commit
        // that its client saw acknowledged. A `Next` start needs the stored
        // offset, which only the owner holds.
        let mirrors = !max_wait.is_zero();
        let (evaluators, snapshots) =
            self.readiness_evaluators(targets, mirrors, context.primary, now)?;
        let (replies, admitting) =
            self.send_readiness_waits(&context, evaluators, deadline, min_count, now)?;
        let mut parked = ParkedReadiness {
            senders: &self.senders,
            waiters: BTreeMap::new(),
        };
        let mut ready = self
            .collect_readiness(&replies, admitting, &mut parked, deadline, admission_end)
            .await?;
        if let Some(waiter) = parked.waiters.remove(&self.id) {
            ready.extend(self.take_readiness_wait(waiter)?);
        }
        // A push during the wait can land after the last evaluation of the
        // wait, so a mirror that one refreshed is read once more. One that
        // still holds nothing is trusted only while its owner keeps pushing.
        let mut stale = Vec::new();
        for (target, pushes) in snapshots {
            if ready
                .iter()
                .any(|ready| ready.partition_id == target.partition_id)
            {
                continue;
            }
            let since = self.mirror_since(target.namespace, pushes);
            if since != MirrorSince::Unchanged
                && let Some(found) = self.mirror_ready(context.primary, &target)
            {
                ready.push(found);
            } else if since != MirrorSince::Current {
                stale.push(target);
            }
        }
        if !ready.is_empty() && !stale.is_empty() {
            let namespaces = stale.iter().map(|target| target.namespace).collect();
            let budget = std::time::Duration::from_micros(
                deadline.saturating_sub(self.bus.monotonic_micros()),
            );
            // A zero wait asks the owners and never a mirror. An owner that
            // cannot answer within the wait leaves the answer as it is.
            let owners = Box::pin(self.wait_for_messages(
                context,
                stale,
                std::time::Duration::ZERO,
                ANY_MESSAGE,
                None,
            ));
            if let Some(Ok(owned)) = bus_timeout(&self.bus, budget, owners).await {
                ready.extend(owned);
            }
            self.hold_mirrors(namespaces);
        }
        Ok(ready)
    }

    /// The shard that evaluates each of `requested`, with the targets and the
    /// watched partitions of each, and the targets that a mirror snapshot
    /// evaluates on this shard, with the push that the snapshot is from.
    fn readiness_evaluators(
        &self,
        requested: Vec<ReadinessTarget>,
        mirrors: bool,
        primary: bool,
        now: u64,
    ) -> Result<(ReadinessEvaluators, Vec<(ReadinessTarget, u64)>), IggyError>
    where
        M: StreamsFrontend,
    {
        let mut evaluators: ReadinessEvaluators = BTreeMap::new();
        let mut snapshots = Vec::new();
        for target in requested {
            let owner = self
                .read_owner(target.namespace)
                .ok_or(IggyError::TransientNotAccepted)?;
            let mirrorable =
                mirrors && owner != self.id && target.strategy.kind == PollingKind::Offset;
            let mirror = if mirrorable {
                self.mirror_use(owner, &target, primary, now)
            } else {
                MirrorUse::Owner
            };
            let shard = match mirror {
                MirrorUse::Owner => owner,
                MirrorUse::Current => self.id,
                MirrorUse::Snapshot { pushes } => {
                    snapshots.push((target.clone(), pushes));
                    self.id
                }
            };
            let (targets, watched) = evaluators.entry(shard).or_default();
            if mirrorable && shard == owner {
                watched.push(target.namespace);
            }
            targets.push(target);
        }
        Ok((evaluators, snapshots))
    }

    /// Admits the wait of each evaluator: in place on this shard, and through
    /// the inbox of each other one. Returns the channel of their answers and
    /// the evaluators whose answer at admission has yet to come.
    fn send_readiness_waits(
        &self,
        context: &DeferredPollContext,
        evaluators: ReadinessEvaluators,
        deadline: u64,
        min_count: u32,
        now: u64,
    ) -> Result<(Receiver<PartitionReadReply>, BTreeSet<u16>), IggyError>
    where
        M: StreamsFrontend,
    {
        // An evaluator answers at admission and at most once more.
        let (reply, replies) = channel::<PartitionReadReply>(2 * evaluators.len());
        let mut admitting = BTreeSet::new();
        for (shard, (targets, watched)) in evaluators {
            let watch = (!watched.is_empty()).then(|| self.next_readiness_watch());
            let wait = ReadinessWait {
                context: context.clone(),
                targets,
                deadline,
                min_count: if shard == self.id {
                    min_count
                } else {
                    ANY_MESSAGE
                },
            };
            if shard == self.id {
                // The targets of this shard need no trip through its own inbox.
                self.admit_readiness_wait(wait, &reply, watch);
            } else {
                let frame = ShardFrame::lifecycle(LifecycleFrame::ReadinessWait {
                    wait: Box::new(wait),
                    reply: reply.clone(),
                    watch,
                });
                self.senders
                    .get(usize::from(shard))
                    .ok_or(IggyError::TransientNotAccepted)?
                    .try_send(frame)
                    .map_err(|_| IggyError::TransientNotAccepted)?;
            }
            if let Some(watch) = watch {
                self.mirror_partitions(shard, watch.seq, &watched, now);
            }
            let _: bool = admitting.insert(shard);
        }
        drop(reply);
        Ok((replies, admitting))
    }

    /// The targets that the evaluators found ready, until the wait ends. An
    /// evaluator that parks a waiter goes to `parked`, which cancels it when
    /// the wait is over.
    async fn collect_readiness(
        &self,
        replies: &Receiver<PartitionReadReply>,
        mut admitting: BTreeSet<u16>,
        parked: &mut ParkedReadiness<'_>,
        deadline: u64,
        admission_end: Option<u64>,
    ) -> Result<Vec<ReadyTarget>, IggyError> {
        let mut ready = Vec::new();
        // After the end, the answers that already came still count.
        let mut ended = false;
        loop {
            let reply = if ended {
                match replies.try_recv() {
                    Ok(reply) => reply,
                    Err(_) => break,
                }
            } else {
                let now = self.bus.monotonic_micros();
                let until = |end: u64| std::time::Duration::from_micros(end.saturating_sub(now));
                let mut budget = until(deadline);
                // Every admission answer counts, even after a short wait
                // expires, but the caller cannot wait for one past its bound.
                if !admitting.is_empty() {
                    budget = budget.max(PARTITION_READ_TIMEOUT);
                    if let Some(end) = admission_end {
                        budget = budget.min(until(end));
                    }
                }
                match bus_timeout(&self.bus, budget, replies.recv()).await {
                    Some(Ok(reply)) => reply,
                    // An evaluator without data drops its expired waiter
                    // without an answer.
                    Some(Err(_)) | None if admitting.is_empty() || !ready.is_empty() => {
                        ended = true;
                        continue;
                    }
                    Some(Err(_)) | None => return Err(IggyError::ShardCommunicationError),
                }
            };
            match reply {
                PartitionReadReply::Ready {
                    shard,
                    parked: waiter,
                    partitions,
                } => {
                    if admitting.remove(&shard) {
                        if let Some(waiter) = waiter {
                            let _: Option<u64> = parked.waiters.insert(shard, waiter);
                        }
                    } else {
                        let _: Option<u64> = parked.waiters.remove(&shard);
                    }
                    ready.extend(partitions);
                    ended |= admitting.is_empty() && !ready.is_empty();
                }
                PartitionReadReply::Rejected(error) => return Err(error),
                PartitionReadReply::Primary { .. }
                | PartitionReadReply::SessionsRetired(_)
                | PartitionReadReply::RetirementDebt(_)
                | PartitionReadReply::SessionRetirementFailed { .. }
                | PartitionReadReply::Poll { .. }
                | PartitionReadReply::ConsumerOffset { .. }
                | PartitionReadReply::ConsumerOffsets(_)
                | PartitionReadReply::End { .. }
                | PartitionReadReply::GroupOffsetState { .. }
                | PartitionReadReply::SegmentDeleteOffset { .. }
                | PartitionReadReply::Uncommitted { .. }
                | PartitionReadReply::NotFound => {
                    return Err(IggyError::ShardCommunicationError);
                }
            }
        }
        Ok(ready)
    }

    /// Admit a partition write on the shard owning `namespace`. Routes through
    /// the shards table exactly like [`Self::partition_read`], self-sends
    /// included, so a locally-owned partition takes the same path.
    ///
    /// Synchronous up to the inbox `try_send`, so two writes a caller admits
    /// back to back reach the owning shard in that order; the committed reply
    /// is awaited separately through [`Self::await_partition_submit`], which a
    /// connection's drain loop spawns rather than blocks on.
    ///
    /// # Errors
    /// [`PartitionSubmitRefused`] when the frame provably never reached the
    /// owning shard (no sender for the target, or a full inbox), so the caller
    /// can deny the client outright instead of leaving it to a read-timeout
    /// for an outcome that is already known.
    pub fn partition_submit(
        &self,
        namespace: IggyNamespace,
        request: Message<RoutedRequestHeader>,
    ) -> Result<PartitionSubmitTicket, PartitionSubmitRefused> {
        self.partition_submit_attached(namespace, request, None)
    }

    /// Submit an offset write with its parent consumer's admission fence.
    ///
    /// # Errors
    /// Returns [`PartitionSubmitRefused`] before admission when the inbox is unavailable.
    pub fn partition_submit_attached(
        &self,
        namespace: IggyNamespace,
        request: Message<RoutedRequestHeader>,
        attachment: Option<ConsumerAttachment>,
    ) -> Result<PartitionSubmitTicket, PartitionSubmitRefused> {
        let target = self.shards_table.shard_for(namespace).unwrap_or_else(|| {
            // Same fallback as `route_typed`: a miss means "not seeded yet",
            // not "unroutable", and the owning shard parks what arrives early.
            self.partition_shards.shard_for(&namespace)
        });
        let (reply_tx, reply_rx) = channel::<Option<Message<GenericHeader>>>(1);
        let frame = ShardFrame::lifecycle(LifecycleFrame::PartitionSubmit {
            request,
            reply: reply_tx,
            attachment,
        });
        let Some(sender) = self.senders.get(target as usize) else {
            self.metrics.record_frame_drop(
                crate::metrics::frame_drop_variant::PARTITION,
                crate::metrics::frame_drop_reason::UNROUTABLE,
            );
            return Err(PartitionSubmitRefused);
        };
        if let Err(error) = sender.try_send(frame) {
            self.metrics.record_frame_drop(
                crate::metrics::frame_drop_variant::PARTITION,
                crate::coordinator::classify_try_send_err(&error),
            );
            tracing::warn!(
                target: "shard",
                shard = self.id,
                target,
                "partition_submit: inbox rejected PartitionSubmit frame: {error:?}"
            );
            return Err(PartitionSubmitRefused);
        }
        Ok(PartitionSubmitTicket {
            receiver: reply_rx,
            target,
        })
    }

    /// Wait out a submitted write's committed reply.
    ///
    /// `None` = reply channel dropped before a reply (view-change reset, park
    /// eviction, shutdown) or budget expiry. The outcome is unknown, so a
    /// synthesized failure could contradict a write that commits moments
    /// later: a caller that answers a client sends `TransientNotCommitted`,
    /// which licenses only a replay of the same request id. Both exits count under
    /// `frame_drops_total{variant=partition}` with their own reasons. The
    /// timeout warning fires once per stall episode, reset by the next reply
    /// that does arrive: one wedged group would otherwise log a line per
    /// request, and the counter carries the volume.
    pub async fn await_partition_submit(
        &self,
        ticket: PartitionSubmitTicket,
    ) -> Option<Message<GenericHeader>> {
        let PartitionSubmitTicket { receiver, target } = ticket;
        match bus_timeout(&self.bus, PARTITION_SUBMIT_TIMEOUT, receiver.recv()).await {
            Some(Ok(Some(reply))) => {
                self.partition_submit_stalled.set(false);
                Some(reply)
            }
            Some(Ok(None) | Err(_)) => {
                self.metrics.record_frame_drop(
                    crate::metrics::frame_drop_variant::PARTITION,
                    crate::metrics::frame_drop_reason::SUBMIT_ABANDONED,
                );
                tracing::debug!(
                    target: "shard",
                    shard = self.id,
                    target,
                    "partition_submit: reply channel dropped before commit"
                );
                None
            }
            None => {
                self.metrics.record_frame_drop(
                    crate::metrics::frame_drop_variant::PARTITION,
                    crate::metrics::frame_drop_reason::SUBMIT_TIMEOUT,
                );
                if self.partition_submit_stalled.replace(true) {
                    tracing::debug!(
                        target: "shard",
                        shard = self.id,
                        target,
                        "partition_submit: owning shard did not reply within budget"
                    );
                } else {
                    tracing::warn!(
                        target: "shard",
                        shard = self.id,
                        target,
                        "partition_submit: owning shard did not reply within budget; \
                         further expiries log at debug until a reply arrives"
                    );
                }
                None
            }
        }
    }
}
