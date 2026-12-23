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

//! `FetchMessages` (109): one request names partitions of one topic, waits
//! until they hold messages, reads them and answers with one section per
//! target.

use crate::dispatch::authz::{
    ServedReadEffect, authorize_partition_read, authorize_served_incarnation,
    authorize_served_topic_read,
};

use crate::dispatch::failure::ClientOrigin;
use crate::dispatch::import::ReadEffect;
use crate::dispatch::partition::{
    fence_poll_context, polling_consumer_from_wire, refuse_view_routes, resolve_poll_target,
};
use crate::fetch_chains::ChainTicket;
use crate::reply_frame::{
    build_fetch_messages_reply, current_metadata_commit, fetch_section_records,
};
use crate::session_manager::{FetchReadGuard, SessionManager};
use crate::shell::{ShellBus, ShellShard};
use ahash::AHashMap;
use consensus::MetadataHandle;
use consensus::client_table::SessionAttachment;
use futures::FutureExt;
use futures::future::{Either, join, pending, select};
use futures::stream::{FuturesUnordered, StreamExt};
use iggy_binary_protocol::primitives::partition_history::PartitionContext;
use iggy_binary_protocol::primitives::polling_strategy::WirePollingStrategy;
use iggy_binary_protocol::requests::messages::{
    FETCH_REPLY_MARGIN_US, FetchMessagesRequest, MIN_DEFERRED_POLL_MAX_BYTES,
};
use iggy_binary_protocol::responses::messages::FetchMessagesSectionHeader;
use iggy_binary_protocol::{
    KIND_CONSUMER, KIND_CONSUMER_GROUP, KIND_EXTERNAL_GROUP, PrepareHeader, RoutedRequestHeader,
    STATUS_OK,
};
use iggy_common::{DeferredPollOptions, EncryptorKind, IggyError, PollingStrategy};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::BusMessage;
use metadata::impls::metadata::StreamsFrontend;
use metadata::permissioner::Permissioner;
use metadata::stm::stream::PollMetadata;
use partitions::{Fragment, PollFragments, PollingArgs, PollingConsumer};
use server_common::iobuf::Frozen;
use server_common::sharding::IggyNamespace;
use server_common::{Message, ResponseFragments};
use shard::metrics::FetchRecord;
use shard::shards_table::ShardsTable;
use shard::{
    ANY_MESSAGE, CommitGate, ConsumerOffsetRead, DeferredPollContext, DeferredPollRequest,
    KNOWN_BYTES_SLACK, OffsetReadDeadlines, OversizedTurn, PartitionReadReply, PollQuotaIdentity,
    ReadinessTarget, ReadyTarget,
};
use std::cell::RefCell;
use std::collections::VecDeque;
use std::iter;
use std::mem;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;
use tracing::error;

#[expect(
    clippy::cast_possible_truncation,
    reason = "the constant is the sum of three header sizes: the poll reply, one batch and one \
              message"
)]
const MIN_READ_BYTES: u32 = MIN_DEFERRED_POLL_MAX_BYTES as u32;

/// The partition ids of the targets that a condition of their own refuses,
/// with that condition.
type RefusedTargets = Vec<(u32, IggyError)>;

type Section = (FetchMessagesSectionHeader, ResponseFragments);

/// The answer of a stored-offset read: the start after the stored offset and
/// the current offset of the partition.
type NextStart = Result<(u64, u64), IggyError>;

/// Answers a fetch in four steps: resolve the targets once (D9), resolve the
/// start of each `Next` target from its stored offset (D4), wait until the
/// targets hold `min_count` messages, unless those reads already showed them,
/// then read the ready targets that the budgets allot (D3, D10, D22). When any
/// message ends the wait of `Next` targets, the read of the first one goes out
/// with the stored-offset reads, and one that returns messages answers the
/// fetch (see [`early_read`]). A partition that cannot serve yet never delays
/// the messages of a target with a start, and it has no section in a reply
/// that leaves before it can serve. A target whose partition starts to serve
/// meanwhile can wait for it, at most until its hold ends (see
/// [`wait_for_ready_and_starts`]).
///
/// A chained target (see [`crate::fetch_chains`]) of the connection
/// `connection_id` first waits for the read before it in its chain, at most
/// until half a margin before the read deadline, and starts where that read
/// ended. Those waits end early once another target of the fetch holds
/// messages, so a quiet chain never holds up a busy partition. The wait of
/// the fetch starts after them. A target whose read before it did not
/// answer by then has no section, and the next read of its chain continues
/// where that read ends.
///
/// The request timeout `T` starts with this future. Each read must commit
/// before `T - 2 x FETCH_REPLY_MARGIN_US`, and the reply leaves at the latest
/// at `T - FETCH_REPLY_MARGIN_US` with the sections that arrived, so a read
/// that committed reaches the client (D6). Only a condition of the caller
/// fails the request (see [`is_caller_condition`]). A condition of one target
/// is its error section, and the other targets go on (D7). A wait that a
/// target condition ends reads every target, so each read reports its own.
pub(super) async fn fetch_messages<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    (origin, request): (ClientOrigin, &Message<RoutedRequestHeader>),
    (wire, commit_gate, from_replica): (&FetchMessagesRequest, Option<CommitGate>, bool),
    (connection_id, consumer_client_id, attachment, user_id): (u128, u128, &SessionAttachment, u32),
) -> Result<(BusMessage, Vec<FetchReadGuard>), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let started = shard.bus.monotonic_micros();
    let timeout = started.saturating_add(wire.request_timeout_us);
    let read_deadline = usable_read_deadline(started, timeout)?;
    let (mut targets, mut refused) = resolve_fetch(
        shard,
        origin,
        wire,
        request.header(),
        (consumer_client_id, user_id),
    )?;
    let caller = fetch_caller(attachment, user_id, consumer_client_id, !from_replica);
    let (mut chains, wait_from) = start_chains(
        shard,
        (sessions, connection_id),
        (&mut targets, &caller, wire.min_count),
        (started, owner_wait_end(read_deadline)),
    )
    .await;
    let turn = OversizedTurn::default();
    let early = early_read(shard, sessions, &targets, wire, consumer_client_id);
    let asked: Vec<usize> = (0..targets.len())
        .filter(|index| targets[*index].next)
        .collect();
    // No owner holds these reads: `started` is not after its clock.
    let unheld = OffsetReadDeadlines {
        hold_until: started,
        answer_by: owner_wait_end(read_deadline),
    };
    let starts = next_starts(shard, &targets, &asked, unheld);
    let (starts, (mut early_replies, mut held_reads)) = if let Some(read) = early {
        join(
            starts,
            read_allotted(
                shard,
                &targets,
                vec![read],
                (caller.clone(), wire.auto_commit, commit_gate.clone()),
                (started, timeout, turn.clone()),
            ),
        )
        .await
    } else {
        (starts.await, (Vec::new(), Vec::new()))
    };
    let first = early_replies.first_mut().and_then(Option::take);
    let first_served =
        matches!(&first, Some(PartitionReadReply::Poll { fragments, .. }) if !fragments.is_empty());
    let (next_refused, first_kept) =
        apply_next_starts(&mut targets, (&asked, starts), first_served, true)?;
    refused.extend(next_refused);
    let (replies, budget_waits, fired) = if first_served {
        // The reply carries what that read found, and the next fetch reads the others first.
        early_replies.truncate(targets.len());
        early_replies[0] = first;
        (early_replies, 0, shard.bus.monotonic_micros())
    } else {
        // The refusal of a first target that still lacks its start stored
        // nothing, and the target reads again once it has the start.
        let first = first.filter(|reply| first_kept && !refused_for_missing_start(reply, &targets));
        let (replies, held, budget_waits, fired, start_refused) = wait_and_read(
            shard,
            (sessions, consumer_client_id),
            &mut targets,
            wire,
            (caller, commit_gate),
            (started, wait_from, timeout),
            (turn, first),
        )
        .await?;
        held_reads.extend(held);
        refused.extend(start_refused);
        (replies, budget_waits, fired)
    };
    let served = targets.first().map_or(Ok(()), |target| {
        authorize_served_topic_read(
            shard,
            Some(attachment),
            target.namespace,
            ServedReadEffect::ReadOnly,
            Permissioner::poll_messages,
        )
    });
    let commit = current_metadata_commit(shard);
    let mut fetch = FetchRecord {
        budget_waits,
        ..FetchRecord::default()
    };
    let sections = served_sections(
        fetch_sections(shard, &targets, replies, commit, &mut fetch),
        served,
        wire.auto_commit,
    )?;
    if quota_exhausted(&fetch, &sections) {
        shard.metrics().record_fetch(&fetch);
        return Err(IggyError::DeferredPollCapacityExceeded);
    }
    settle_chains(&mut chains, &sections);
    let sections = in_request_order(wire, sections, &refused);
    let reply = build_fetch_messages_reply(request.header(), commit, sections)?;
    fetch.fire_to_reply = Duration::from_micros(shard.bus.monotonic_micros().saturating_sub(fired));
    shard.metrics().record_fetch(&fetch);
    Ok((reply, held_reads))
}

/// Whether a fetch reads without the stored offsets of its consumer, which
/// only the primary holds current: it names a plain consumer, stores none and
/// starts no target at the next offset. A backup serves only such a fetch.
///
/// A consumer group read stays on the primary even without a stored offset: a
/// backup does not hold the group's ownership, so a rebalance could hand a
/// partition to another member while the backup still served the former one.
pub(super) fn reads_without_stored_offsets(wire: &FetchMessagesRequest) -> bool {
    wire.consumer.kind == KIND_CONSUMER
        && !wire.auto_commit
        && wire
            .targets
            .iter()
            .all(|target| target.strategy.kind != WirePollingStrategy::next().kind)
}

fn fetch_caller(
    attachment: &SessionAttachment,
    user_id: u32,
    consumer_client_id: u128,
    primary: bool,
) -> DeferredPollContext {
    DeferredPollContext {
        session: Some(attachment.clone()),
        user_id,
        credential: None,
        quota: PollQuotaIdentity::Session(consumer_client_id),
        primary,
    }
}

fn quota_exhausted(fetch: &FetchRecord, sections: &[Section]) -> bool {
    fetch.bytes == 0
        && fetch.quota_refusals > 0
        && sections
            .iter()
            .all(|(header, _)| header.status == STATUS_OK)
}

/// Puts the chained targets of a fetch of `connection_id` at the end of
/// their chains and gives each the start that its chain gives it, waiting
/// for the reads before them at most until `cutoff`, and no longer once the
/// other targets hold `min_count` messages for `caller`. A target that gets
/// no start by then leaves `targets`. Returns the tickets to settle and when
/// the wait of the fetch starts: at `started` without chained targets.
async fn start_chains<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    (sessions, connection_id): (&Rc<RefCell<SessionManager>>, u128),
    (targets, caller, min_count): (&mut Vec<FetchTarget>, &DeferredPollContext, u32),
    (started, cutoff): (u64, u64),
) -> (Vec<ChainTicket>, u64)
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let mut chains = sessions.borrow_mut().link_fetch_chains(
        connection_id,
        targets.iter().filter_map(|target| {
            target
                .chain_after
                .map(|after| (target.namespace, target.partition_id, target.start, after))
        }),
    );
    if chains.is_empty() {
        return (chains, started);
    }
    chain_starts(shard, (targets, caller, min_count), &mut chains, cutoff).await;
    targets.retain_mut(|target| {
        let Some(ticket) = chains
            .iter()
            .find(|ticket| ticket.partition_id == target.partition_id)
        else {
            return true;
        };
        ticket
            .start
            .inspect(|start| target.start = *start)
            .is_some()
    });
    (chains, shard.bus.monotonic_micros())
}

/// Settles each ticket where the section of its target ended, or where it
/// started for a target without a served section.
fn settle_chains(chains: &mut [ChainTicket], sections: &[Section]) {
    for ticket in chains {
        let read = sections
            .iter()
            .find(|(header, _)| header.partition_id == ticket.partition_id)
            .filter(|(header, _)| header.status == STATUS_OK)
            .map(|(header, _)| header.next_offset);
        ticket.settle(read);
    }
}

/// Waits for the read before each ticket in its chain, at most until
/// `cutoff`, and sets the start of each ticket that got one. Meanwhile it
/// waits for the targets that can read already, those without a ticket and
/// those whose ticket got its start, and stops once they hold `min_count`
/// messages: the fetch then answers with them, and the tickets still
/// without a start leave it.
async fn chain_starts<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    (targets, caller, min_count): (&[FetchTarget], &DeferredPollContext, u32),
    tickets: &mut [ChainTicket],
    cutoff: u64,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let mut starts: FuturesUnordered<_> = tickets
        .iter()
        .enumerate()
        .map(|(index, ticket)| {
            let floor = ticket.floor;
            let previous = ticket.previous();
            async move {
                let start = match previous {
                    Some(previous) => previous.resolve(floor).await,
                    None => floor,
                };
                (index, start)
            }
        })
        .collect();
    let timer_start = shard.bus.monotonic_micros();
    let mut timer = pin!(
        shard
            .bus
            .sleep(Duration::from_micros(cutoff.saturating_sub(timer_start)))
    );
    // Whether the targets that can read are worth a wait: one that found
    // them empty or failed is asked again only once another ticket starts.
    let mut ask = true;
    loop {
        while let Some(Some((index, start))) = starts.next().now_or_never() {
            tickets[index].start = Some(start);
            ask = true;
        }
        if starts.is_empty() {
            return;
        }
        let readable = readable_targets(targets, tickets);
        let asked = ask;
        let ready = async move {
            if !asked || readable.is_empty() {
                return pending().await;
            }
            let now = shard.bus.monotonic_micros();
            let left = Duration::from_micros(cutoff.saturating_sub(now));
            shard
                .wait_for_messages(caller.clone(), readable, left, min_count, Some(left))
                .await
        };
        match select(select(starts.next(), timer.as_mut()), pin!(ready)).await {
            Either::Left((Either::Left((Some((index, start)), _)), _)) => {
                tickets[index].start = Some(start);
                ask = true;
            }
            Either::Left((Either::Left((None, _)) | Either::Right(_), _)) => return,
            Either::Right((Ok(ready), _)) if !ready.is_empty() => return,
            Either::Right(_) => ask = false,
        }
    }
}

/// What a wait for messages watches of the targets that can read before
/// every ticket has its start: those without a ticket, from their own
/// start, and those whose ticket got one, from there.
fn readable_targets(targets: &[FetchTarget], tickets: &[ChainTicket]) -> Vec<ReadinessTarget> {
    targets
        .iter()
        .filter(|target| target.start_known())
        .filter_map(|target| {
            let start = match tickets
                .iter()
                .find(|ticket| ticket.partition_id == target.partition_id)
            {
                Some(ticket) => ticket.start?,
                None => target.start,
            };
            Some(ReadinessTarget {
                strategy: PollingStrategy::offset(start),
                ..target.readiness()
            })
        })
        .collect()
}

/// The time by which each read of a fetch must commit.
///
/// A fetch that waited in the drain can start with no time left for a read
/// after the waits for its owners. It stored nothing, so it is refused and
/// its client can send it again.
const fn usable_read_deadline(started: u64, timeout: u64) -> Result<u64, IggyError> {
    let read_deadline = timeout.saturating_sub(2 * FETCH_REPLY_MARGIN_US);
    if owner_wait_end(read_deadline) <= started {
        return Err(IggyError::TransientNotAccepted);
    }
    Ok(read_deadline)
}

/// The end of each wait for an owner that comes before the reads of a fetch.
///
/// An owner that does not answer holds the admission of a wait for
/// `PARTITION_READ_TIMEOUT`, and a stored-offset read until the wait for it
/// ends. These waits end half a margin before the read deadline, so the
/// targets of the owners that answer still commit in time.
const fn owner_wait_end(read_deadline: u64) -> u64 {
    read_deadline.saturating_sub(FETCH_REPLY_MARGIN_US / 2)
}

/// The wait and the reads of a fetch after its stored-offset reads, when a
/// read of the first target beside them returned no messages. That read's
/// reply `first` keeps its target out of the wait and the reads, unless it
/// found the target empty, which stored nothing. Returns the replies by
/// target, the room they hold, the reads that the budgets left for a later
/// fetch, when the wait ended, and the targets that their held stored-offset
/// read refused, which leave `targets`.
async fn wait_and_read<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    (sessions, consumer_client_id): (&Rc<RefCell<SessionManager>>, u128),
    targets: &mut Vec<FetchTarget>,
    wire: &FetchMessagesRequest,
    (caller, commit_gate): (DeferredPollContext, Option<CommitGate>),
    (started, wait_from, timeout): (u64, u64, u64),
    (turn, first): (OversizedTurn, Option<PartitionReadReply>),
) -> Result<
    (
        Vec<Option<PartitionReadReply>>,
        Vec<FetchReadGuard>,
        u64,
        u64,
        RefusedTargets,
    ),
    IggyError,
>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let first = first.filter(
        |reply| !matches!(reply, PartitionReadReply::Poll { fragments, .. } if fragments.is_empty()),
    );
    // A read that may have taken the oversized turn keeps it, any other read
    // stored nothing and leaves a turn of its own to the reads after it.
    let turn = match &first {
        Some(PartitionReadReply::Rejected(IggyError::ShardCommunicationError)) => turn,
        _ => OversizedTurn::default(),
    };
    // The wait ends where the request asked, whatever the stored-offset reads
    // took, and never after the read deadline.
    let wait_end = wait_from
        .saturating_add(shard.deferred_wait_us(wire.wait_us))
        .min(timeout.saturating_sub(2 * FETCH_REPLY_MARGIN_US));
    let skip = usize::from(first.is_some()).min(targets.len());
    let ((ready_targets, every_target), refused) =
        wait_for_ready_and_starts(shard, &caller, (targets, skip), wire, (wait_end, timeout))
            .await?;
    let fired = shard.bus.monotonic_micros();
    let (allotted, budget_waits) = allot(
        shard,
        sessions,
        targets,
        (&ready_targets, every_target),
        wire,
        consumer_client_id,
    );
    // An empty reply would bring the next fetch back at once while the quota is still full.
    if allotted.is_empty() && budget_waits > 0 {
        shard.metrics().record_fetch(&FetchRecord {
            budget_waits,
            ..FetchRecord::default()
        });
        return Err(IggyError::DeferredPollCapacityExceeded);
    }
    let (mut replies, held_reads) = read_allotted(
        shard,
        targets,
        allotted,
        (caller, wire.auto_commit, commit_gate),
        (started, timeout, turn),
    )
    .await;
    if let (Some(first), Some(slot)) = (first, replies.first_mut()) {
        *slot = Some(first);
    }
    Ok((replies, held_reads, budget_waits, fired, refused))
}

/// [`wait_for_ready`] of a fetch whose targets from `skip` on can lack their
/// start, because their partition could not serve the stored-offset read yet.
/// One more read for each of their owners, which the owner holds, runs beside
/// the wait on the other targets:
///
/// - Messages of the other targets end the wait. The reply then leaves
///   without a section for the targets that still lack their start, as for a
///   target that the budgets left for a later fetch. So a partition that
///   cannot serve yet never delays the messages of a target with a start, and
///   its client sees no refusal right after a create.
/// - A target whose partition starts to serve during the hold gets its start
///   only when every held read answered. So it can wait for a held target of
///   the fetch, at most until the hold ends: [`shard::PARTITION_BUILD_HOLD`]
///   after the owner first held the read, and never past one margin before
///   the read deadline.
/// - When the held reads answer first, or the wait ends with nothing to
///   return, the targets that got their start join, and the wait runs once
///   more over every target. After the wait of the request ended, any
///   message of the other targets ends the hold.
///
/// An owner that does not answer cannot take the time in which the other
/// targets are read: the wait for a held read, and the last wait over every
/// target, end half a margin before the read deadline at the latest. The
/// ready targets of the owners that answered the last wait are read then,
/// and every target when none is ready. That also bounds the wait of a
/// fetch whose targets all have their start.
///
/// Also returns the targets that their held read refused, which leave
/// `targets`.
async fn wait_for_ready_and_starts<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    caller: &DeferredPollContext,
    (targets, skip): (&mut Vec<FetchTarget>, usize),
    wire: &FetchMessagesRequest,
    (wait_end, timeout): (u64, u64),
) -> Result<((Vec<ReadyTarget>, bool), RefusedTargets), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let pending: Vec<usize> = (skip..targets.len())
        .filter(|index| !targets[*index].start_known())
        .collect();
    let read_deadline = timeout.saturating_sub(2 * FETCH_REPLY_MARGIN_US);
    let cutoff = owner_wait_end(read_deadline);
    let refused = if pending.is_empty() {
        Vec::new()
    } else {
        // One margin before the read deadline. An owner ends a hold on its tick,
        // which is far shorter, so its answer arrives before `cutoff`.
        let hold_until = read_deadline.saturating_sub(FETCH_REPLY_MARGIN_US);
        let starts = {
            let known = &targets[skip..];
            let mut held = pin!(next_starts(
                shard,
                targets,
                &pending,
                OffsetReadDeadlines {
                    hold_until,
                    answer_by: cutoff,
                },
            ));
            let mut starts = None;
            for (end, min_count) in [(wait_end, wire.min_count), (hold_until, ANY_MESSAGE)] {
                let wait = pin!(wait_for_ready(
                    shard,
                    caller,
                    known,
                    wire,
                    min_count,
                    (end, None)
                ));
                match select(held.as_mut(), wait).await {
                    Either::Left((answered, _)) => {
                        starts = Some(answered);
                        break;
                    }
                    Either::Right((ready, _)) => {
                        let ready = ready?;
                        if !ready.0.is_empty() {
                            return Ok((ready, Vec::new()));
                        }
                    }
                }
            }
            match starts {
                Some(starts) => starts,
                None => held.await,
            }
        };
        apply_next_starts(targets, (&pending, starts), false, false)?.0
    };
    let waiting = &targets[skip..];
    let ready = wait_for_ready(
        shard,
        caller,
        waiting,
        wire,
        wire.min_count,
        (wait_end.min(cutoff), Some(cutoff)),
    )
    .await?;
    // Nothing ended the wait before the cutoff, where every target is read.
    if ready.0.is_empty() && cutoff <= shard.bus.monotonic_micros() {
        return Ok((every_target_reads(waiting, wire), refused));
    }
    Ok((ready, refused))
}

/// The read of the first target of a fetch that goes out with its
/// stored-offset reads: when every target is a `Next` target and any message
/// ends the wait, a target that is behind returns its messages one owner round
/// trip earlier, and the read of an empty one stores nothing. The targets come
/// least recently read first, so the next fetch reads the others first. `None`
/// when the fetch waits for more, or the session has no room for the read.
fn early_read<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    targets: &[FetchTarget],
    wire: &FetchMessagesRequest,
    consumer_client_id: u128,
) -> Option<Read>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let first = targets.first()?;
    if wire.min_count > ANY_MESSAGE || !targets.iter().all(|target| target.next) {
        return None;
    }
    let limits = shard.deferred_poll_config();
    let max_bytes = wire
        .max_bytes
        .min(u32::try_from(limits.max_read_bytes).unwrap_or(u32::MAX))
        .min(first.max_bytes);
    if max_bytes < MIN_READ_BYTES {
        return None;
    }
    let owner = shard.shards_table().shard_for(first.namespace)?;
    let reservation = SessionManager::reserve_fetch_read(
        sessions,
        (consumer_client_id, owner),
        max_bytes as usize,
        &limits,
    )?;
    Some(Read {
        index: 0,
        count: wire.count,
        max_bytes,
        covered: false,
        // The stored-offset reads beside it wait for the partition.
        holdable: false,
        reservation: Some(reservation),
    })
}

/// The ready targets of a fetch at the end of its wait, and whether each
/// target reads a share because a condition of a target ended the wait, so
/// that each read reports its own. Only a condition of the caller fails. A
/// target that still lacks its start takes no part.
///
/// With `cutoff`, an owner that does not answer the admission of the wait is
/// awaited until then at the latest. The ready targets of the other owners
/// are returned then, and the targets of that owner wait for a later fetch.
async fn wait_for_ready<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    caller: &DeferredPollContext,
    targets: &[FetchTarget],
    wire: &FetchMessagesRequest,
    min_count: u32,
    (wait_end, cutoff): (u64, Option<u64>),
) -> Result<(Vec<ReadyTarget>, bool), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let known = || targets.iter().filter(|target| target.start_known());
    if known().next().is_none() {
        return Ok((Vec::new(), false));
    }
    if let Some(ready) = next_backlog(targets, min_count) {
        return Ok((ready, false));
    }
    let now = shard.bus.monotonic_micros();
    match shard
        .wait_for_messages(
            caller.clone(),
            known().map(FetchTarget::readiness).collect(),
            Duration::from_micros(wait_end.saturating_sub(now)),
            min_count,
            cutoff.map(|cutoff| Duration::from_micros(cutoff.saturating_sub(now))),
        )
        .await
    {
        Ok(ready) => Ok((ready, false)),
        Err(error) if is_caller_condition(&error) => Err(error),
        Err(_) => Ok(every_target_reads(targets, wire)),
    }
}

/// What [`wait_for_ready`] returns when a wait ends without the answers it
/// needs: every target with a start reads a share, so that each read reports
/// its own condition.
fn every_target_reads(
    targets: &[FetchTarget],
    wire: &FetchMessagesRequest,
) -> (Vec<ReadyTarget>, bool) {
    (
        targets
            .iter()
            .filter(|target| target.start_known())
            .map(|target| ReadyTarget {
                partition_id: target.partition_id,
                available: u64::from(wire.count),
                known_bytes: None,
            })
            .collect(),
        true,
    )
}

const fn section_is_uncertain(status: u32) -> bool {
    status == IggyError::ShardCommunicationError.as_code()
        || status == IggyError::TransientNotCommitted.as_code()
}

/// The sections of a fetch whose caller check after the reads ended with
/// `served`. A session or permission lost during the reads fails the fetch
/// only while no read stored an offset. Otherwise the stored sections reach
/// the client and the others report the loss (D15). Uncertain section errors
/// (such as a lost owner reply) are preserved instead of being overwritten
/// with a retryable `TransientNotAccepted`, and a whole-fetch freshness
/// failure after a possible auto-commit surfaces as `TransientNotCommitted`.
fn served_sections(
    sections: Vec<Section>,
    served: Result<(), IggyError>,
    auto_commit: bool,
) -> Result<Vec<Section>, IggyError> {
    let Err(error) = served else {
        return Ok(sections);
    };
    if !auto_commit {
        return Err(error);
    }
    let has_committed = sections
        .iter()
        .any(|(header, _)| header.status == STATUS_OK && header.messages_count > 0);
    let has_uncertain = sections
        .iter()
        .any(|(header, _)| section_is_uncertain(header.status));
    if !has_committed {
        if has_uncertain && matches!(error, IggyError::TransientNotAccepted) {
            return Err(IggyError::TransientNotCommitted);
        }
        return Err(error);
    }
    Ok(sections
        .into_iter()
        .map(|section| {
            if (section.0.status == STATUS_OK && section.0.messages_count > 0)
                || section_is_uncertain(section.0.status)
            {
                section
            } else {
                error_section(section.0.partition_id, &error)
            }
        })
        .collect())
}

/// Runs the allotted reads and collects the replies that arrive before the
/// reply deadline, by target, with the session room of each answered read
/// settled to the bytes it returned, and that of each refused read released.
/// The reads that did not answer by then are dropped.
///
/// Only the first read holds the turn to return a first record above its
/// bytes, alone, and every other read follows it. A read whose bytes
/// cover the known bytes of its target cannot return one, so when the first
/// read is such a read, every read starts with it. Otherwise the others start
/// together once it answered, and after a first read that stored nothing the
/// next one holds a turn of its own.
async fn read_allotted<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    targets: &[FetchTarget],
    mut allotted: Vec<Read>,
    (caller, auto_commit, commit_gate): (DeferredPollContext, bool, Option<CommitGate>),
    (started, timeout, first_turn): (u64, u64, OversizedTurn),
) -> (Vec<Option<PartitionReadReply>>, Vec<FetchReadGuard>)
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let read_deadline = timeout.saturating_sub(2 * FETCH_REPLY_MARGIN_US);
    let reply_at = timeout.saturating_sub(FETCH_REPLY_MARGIN_US);
    let mut target_replies: Vec<Option<PartitionReadReply>> =
        iter::repeat_with(|| None).take(targets.len()).collect();
    if allotted.is_empty() {
        return (target_replies, Vec::new());
    }
    let start_read =
        |read: Read, oversized_turn: OversizedTurn, replies: &mut [Option<PartitionReadReply>]| {
            replies[read.index] = Some(PartitionReadReply::Rejected(
                IggyError::ShardCommunicationError,
            ));
            let target = &targets[read.index];
            let mut poll = target.read(&read, caller.clone(), auto_commit);
            poll.commit_gate.clone_from(&commit_gate);
            poll.stores_fenced_from = Some(started);
            poll.oversized_turn = Some(oversized_turn);
            poll.holdable = read.holdable;
            async move {
                let reply = shard
                    .deferred_read(target.namespace, poll, read_deadline)
                    .await;
                (read.index, read.max_bytes, reply, read.reservation)
            }
        };
    let mut reply_timer = pin!(shard.bus.sleep(Duration::from_micros(
        reply_at.saturating_sub(shard.bus.monotonic_micros())
    )));
    let mut held_reads = Vec::new();
    if allotted.len() == 1 {
        let Some(first) = allotted.pop() else {
            return (target_replies, held_reads);
        };
        let read = pin!(start_read(first, first_turn, &mut target_replies));
        if let Either::Left(((index, _, reply, reservation), _)) = select(read, reply_timer).await {
            let _: usize = finish_read(
                &mut target_replies[index],
                &mut held_reads,
                reply,
                reservation,
            );
        }
        return (target_replies, held_reads);
    }
    let mut waiting = VecDeque::from(allotted);
    let Some(first) = waiting.pop_front() else {
        return (target_replies, held_reads);
    };
    let mut first_answered = first.covered;
    let mut pending = FuturesUnordered::new();
    pending.push(start_read(first, first_turn.clone(), &mut target_replies));
    if first_answered {
        let follower = first_turn.follower();
        pending.extend(
            mem::take(&mut waiting)
                .into_iter()
                .map(|read| start_read(read, follower.clone(), &mut target_replies)),
        );
    }
    while let Either::Left((Some((index, max_bytes, reply, reservation)), _)) =
        select(pending.next(), reply_timer.as_mut()).await
    {
        let uncommitted = match &reply {
            Some(PartitionReadReply::Rejected(_)) => true,
            Some(PartitionReadReply::Poll { fragments, .. }) => fragments.is_empty(),
            _ => false,
        };
        let bytes = finish_read(
            &mut target_replies[index],
            &mut held_reads,
            reply,
            reservation,
        );
        if !first_answered {
            first_answered = true;
            if bytes > (max_bytes as usize).saturating_sub(KNOWN_BYTES_SLACK as usize) {
                // A first record above its bytes comes alone.
                waiting.clear();
            }
            let turn = if uncommitted {
                OversizedTurn::default()
            } else {
                first_turn.follower()
            };
            let mut rest = mem::take(&mut waiting).into_iter();
            if let Some(next) = rest.next() {
                pending.push(start_read(next, turn.clone(), &mut target_replies));
            }
            let follower = turn.follower();
            pending
                .extend(rest.map(|read| start_read(read, follower.clone(), &mut target_replies)));
        }
    }
    (target_replies, held_reads)
}

fn finish_read(
    slot: &mut Option<PartitionReadReply>,
    held_reads: &mut Vec<FetchReadGuard>,
    reply: Option<PartitionReadReply>,
    reservation: Option<FetchReadGuard>,
) -> usize {
    let bytes = match &reply {
        Some(PartitionReadReply::Poll { fragments, .. }) => {
            fragments.iter().map(Fragment::len).sum()
        }
        _ => 0,
    };
    // A refused read stored nothing and adds nothing to the reply. Its
    // room goes back now, so the fetch can read that target again.
    if let Some(mut reservation) = reservation
        && !matches!(&reply, Some(PartitionReadReply::Rejected(_)))
    {
        reservation.settle(bytes);
        held_reads.push(reservation);
    }
    if let Some(reply) = reply {
        *slot = Some(reply);
    }
    bytes
}

/// The sections of a fetch in request order, from the read replies (D4, D7).
/// A served section must still hold the incarnation that its target named,
/// else it answers `HistoryUnavailable`.
fn fetch_sections<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    targets: &[FetchTarget],
    replies: Vec<Option<PartitionReadReply>>,
    commit: u64,
    fetch: &mut FetchRecord,
) -> Vec<Section>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let sections: Vec<Section> = targets
        .iter()
        .zip(replies)
        .filter_map(|(target, reply)| {
            let section = match reply {
                Some(PartitionReadReply::Poll {
                    context,
                    fragments,
                    current_offset,
                    encryptor,
                    next_offset,
                    ..
                }) => target.read_section(
                    PartitionContext {
                        metadata_op: context.metadata_op.max(commit),
                        ..context
                    },
                    fragments,
                    encryptor.as_deref(),
                    current_offset,
                    next_offset,
                ),
                Some(PartitionReadReply::Rejected(IggyError::DeferredPollCapacityExceeded)) => {
                    fetch.quota_refusals += 1;
                    Ok(target.start_section(commit)?)
                }
                Some(PartitionReadReply::Rejected(error)) => Err(error),
                Some(PartitionReadReply::NotFound) => Err(IggyError::TransientNotAccepted),
                Some(_) => Err(IggyError::ShardCommunicationError),
                None => Ok(target.start_section(commit)?),
            };
            // The read may have stored into the named incarnation, so not `TransientNotAccepted`.
            let section = section.and_then(|section| {
                authorize_served_incarnation(shard, target.namespace, target.incarnation)
                    .map(|()| section)
                    .map_err(|_| IggyError::HistoryUnavailable)
            });
            Some(section.unwrap_or_else(|error| error_section(target.partition_id, &error)))
        })
        .collect();
    fetch.sections = sections.len() as u64;
    fetch.bytes = sections
        .iter()
        .map(|(header, _)| u64::from(header.records_len))
        .sum();
    sections
}

/// One target of a fetch, resolved once per request.
struct FetchTarget {
    partition_id: u32,
    namespace: IggyNamespace,
    consumer: PollingConsumer,
    metadata: PollMetadata,
    /// The incarnation that the request names, which a served section must
    /// still hold.
    incarnation: u64,
    max_bytes: u32,
    next: bool,
    start: u64,
    /// `Some` for a chained target: `true` when it continues its chain.
    chain_after: Option<bool>,
    /// The current offset that the stored-offset read of a `Next` target
    /// returned, for the section that carries its start.
    resolved: Option<u64>,
}

impl FetchTarget {
    /// Whether the fetch knows where the target starts. A `Next` target gets
    /// its start from its stored-offset read.
    const fn start_known(&self) -> bool {
        !self.next || self.resolved.is_some()
    }

    /// The read of `read` from this target. The owner resolves a `Next`
    /// start again when it admits the read and refuses a commit once another
    /// session stored an offset, as for a deferred poll.
    fn read(
        &self,
        read: &Read,
        caller: DeferredPollContext,
        auto_commit: bool,
    ) -> DeferredPollRequest {
        let strategy = if self.next {
            PollingStrategy::next()
        } else {
            PollingStrategy::offset(self.start)
        };
        DeferredPollRequest::new(
            self.consumer,
            PollingArgs::new(strategy, read.count, auto_commit),
            self.metadata,
            caller,
            DeferredPollOptions {
                max_bytes: read.max_bytes,
                ..Default::default()
            },
        )
    }

    const fn readiness(&self) -> ReadinessTarget {
        ReadinessTarget {
            namespace: self.namespace,
            partition_id: self.partition_id,
            consumer: self.consumer,
            strategy: PollingStrategy::offset(self.start),
            metadata: self.metadata,
        }
    }

    fn read_section(
        &self,
        context: PartitionContext,
        fragments: PollFragments,
        encryptor: Option<&EncryptorKind>,
        current_offset: u64,
        next_offset: Option<u64>,
    ) -> Result<Section, IggyError> {
        // An offset read always reports where the next one starts.
        let Some(next_offset) = next_offset else {
            error!(
                partition_id = self.partition_id,
                "fetch: an offset read returned no next offset"
            );
            return Err(IggyError::ShardCommunicationError);
        };
        let (records, messages_count) = fetch_section_records(fragments, encryptor)?;
        let records_len = u32::try_from(records.iter().map(Frozen::len).sum::<usize>())
            .map_err(|_| IggyError::InvalidCommand)?;
        Ok((
            FetchMessagesSectionHeader {
                partition_id: self.partition_id,
                status: STATUS_OK,
                current_offset,
                messages_count,
                context,
                next_offset,
                records_len,
            },
            records,
        ))
    }

    /// The section of a `Next` target that got no other one: no records, and
    /// its resolved start as the next offset, so the client sends it as an
    /// offset from now on (D4).
    fn start_section(&self, commit: u64) -> Option<Section> {
        Some((
            FetchMessagesSectionHeader {
                partition_id: self.partition_id,
                status: STATUS_OK,
                current_offset: self.resolved?,
                messages_count: 0,
                context: self.metadata.context(commit),
                next_offset: self.start,
                records_len: 0,
            },
            ResponseFragments::new(),
        ))
    }
}

/// A read that [`allot`] gave a target.
struct Read {
    index: usize,
    count: u32,
    max_bytes: u32,
    /// Whether `max_bytes` covers the known bytes of the target with their
    /// slack, so that the read cannot return a first record above it.
    covered: bool,
    /// Whether the owner holds the read for a partition that cannot serve
    /// yet. Only the read of the only target of a fetch: a held read keeps
    /// back the replies of the reads beside it.
    holdable: bool,
    /// `None` for a target that no shard owns, which `deferred_read` refuses.
    reservation: Option<FetchReadGuard>,
}

/// The targets of a fetch that it can read, and those that a condition of
/// their own refuses, with that condition.
#[expect(
    clippy::cast_possible_truncation,
    reason = "a group id is a u64, which a usize holds on the 64-bit targets the server \
              builds for"
)]
fn resolve_fetch<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    wire: &FetchMessagesRequest,
    header: &RoutedRequestHeader,
    (consumer_client_id, user_id): (u128, u32),
) -> Result<(Vec<FetchTarget>, RefusedTargets), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    authorize_fetch(shard, wire, user_id)?;
    let group = (wire.consumer.kind == KIND_CONSUMER_GROUP).then_some(&wire.consumer.id);
    let consumer = match group {
        Some(_) => None,
        None => Some(polling_consumer_from_wire(&wire.consumer, 0)?),
    };
    let partition_ids: Vec<u32> = wire
        .targets
        .iter()
        .map(|target| target.partition_id)
        .collect();
    let (group_id, resolved_targets) = shard.plane.metadata().mux_stm.streams().poll_targets(
        &wire.stream_id,
        &wire.topic_id,
        group,
        consumer_client_id,
        &partition_ids,
    );
    let commit = current_metadata_commit(shard);
    let mut targets = Vec::with_capacity(wire.targets.len());
    let mut refused = Vec::new();
    for (target, resolved) in wire.targets.iter().zip(resolved_targets) {
        let partition_id = target.partition_id;
        let target = (|| {
            let not_owned =
                IggyError::ConsumerGroupPartitionNotOwned(consumer_client_id, partition_id);
            let (namespace, metadata) = resolve_poll_target(
                shard,
                &wire.stream_id,
                &wire.topic_id,
                consumer_client_id,
                partition_id,
                resolved,
            )?;
            refuse_view_routes(shard, origin, namespace)?;
            let local = metadata.context(commit);
            fence_poll_context(
                PartitionContext {
                    incarnation: target.incarnation,
                    owner_generation: if target.owner_generation == 0 {
                        local.owner_generation
                    } else {
                        target.owner_generation
                    },
                    metadata_op: header.minimum_metadata_op,
                },
                local,
                consumer_client_id,
                partition_id,
            )?;
            let consumer = match (consumer, group_id) {
                (Some(PollingConsumer::Consumer(id, _)), _) => {
                    PollingConsumer::Consumer(id, partition_id as usize)
                }
                (None, Some(group_id)) => {
                    PollingConsumer::ConsumerGroup(group_id as usize, partition_id as usize)
                }
                // A group that does not resolve owns no partition.
                _ => return Err(not_owned),
            };
            let next = target.strategy.kind == WirePollingStrategy::next().kind;
            Ok(FetchTarget {
                partition_id,
                namespace,
                consumer,
                metadata,
                incarnation: target.incarnation,
                max_bytes: target.max_bytes,
                next,
                start: if next { 0 } else { target.strategy.value },
                chain_after: chain_after(&target.strategy),
                resolved: None,
            })
        })();
        match target {
            Ok(target) => targets.push(target),
            Err(error) if is_caller_condition(&error) => return Err(error),
            Err(error) => refused.push((partition_id, error)),
        }
    }
    Ok((targets, refused))
}

/// `Some(true)` for a target that continues its chain, `Some(false)` for
/// one that starts it, `None` for a target that is not chained.
fn chain_after(strategy: &WirePollingStrategy) -> Option<bool> {
    strategy
        .is_chained()
        .then(|| strategy.kind == WirePollingStrategy::chain_after(0).kind)
}

/// Refuse a fetch that the user may not poll, or that names an external
/// consumer group.
fn authorize_fetch<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    wire: &FetchMessagesRequest,
    user_id: u32,
) -> Result<(), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if let Some(status) = authorize_partition_read(
        shard,
        &wire.stream_id,
        &wire.topic_id,
        Some(user_id),
        ReadEffect::poll(wire.auto_commit),
        |permissioner, user_id, stream_id, topic_id| {
            permissioner.poll_messages(user_id, stream_id, topic_id)
        },
    ) {
        return Err(IggyError::from_code(status));
    }
    if wire.consumer.kind == KIND_EXTERNAL_GROUP {
        return Err(IggyError::FeatureUnavailable);
    }
    Ok(())
}

/// Whether the first read refused a first target that still lacks its start.
fn refused_for_missing_start(reply: &PartitionReadReply, targets: &[FetchTarget]) -> bool {
    matches!(
        reply,
        PartitionReadReply::Rejected(IggyError::TransientNotAccepted)
    ) && targets.first().is_some_and(|target| !target.start_known())
}

/// The start after the stored offset of each target of `asked`, in that
/// order, with the current offset of its partition (D4). One read for each
/// owner shard, in place on this one.
///
/// An owner holds these reads until `deadlines.hold_until` for a partition
/// that cannot serve yet. No read can commit after the read deadline of the
/// fetch, so the wait for each owner ends there, at `deadlines.answer_by`, and
/// a read beside them that stored its offset still reaches the client (D6).
async fn next_starts<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    targets: &[FetchTarget],
    asked: &[usize],
    deadlines: OffsetReadDeadlines,
) -> Vec<NextStart>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if asked.is_empty() {
        return Vec::new();
    }
    let reads: Vec<ConsumerOffsetRead> = asked
        .iter()
        .map(|index| {
            let target = &targets[*index];
            ConsumerOffsetRead {
                namespace: target.namespace,
                consumer: Some(target.consumer),
                metadata: target.metadata,
            }
        })
        .collect();
    shard
        .consumer_offsets_on_primary(reads, deadlines)
        .await
        .into_iter()
        .map(|reply| match reply {
            Some(PartitionReadReply::ConsumerOffset {
                stored,
                current_offset,
            }) => stored
                .map_or(Ok(0), |offset| {
                    offset
                        .checked_add(1)
                        .ok_or(IggyError::InvalidOffset(offset))
                })
                .map(|start| (start, current_offset)),
            Some(PartitionReadReply::Rejected(error)) => Err(error),
            Some(PartitionReadReply::NotFound) => Err(IggyError::TransientNotAccepted),
            _ => Err(IggyError::ShardCommunicationError),
        })
        .collect()
}

/// Sets the start of each target of `asked` from `starts`, the answers of
/// their stored-offset reads. A target whose read was refused leaves
/// `targets` and comes back with its refusal, unless its read already
/// returned messages (`first_served` for the first target), and a refusal of
/// the caller fails the fetch only while no read stored. With `may_wait`, a
/// target whose partition cannot serve yet stays without a start, for
/// [`wait_for_ready_and_starts`], and it has no section in a reply that
/// leaves before it got one. Also returns whether the first target stays.
fn apply_next_starts(
    targets: &mut Vec<FetchTarget>,
    (asked, starts): (&[usize], Vec<NextStart>),
    first_served: bool,
    may_wait: bool,
) -> Result<(RefusedTargets, bool), IggyError> {
    let mut refused = Vec::new();
    for (index, start) in asked.iter().copied().zip(starts) {
        let target = &mut targets[index];
        match start {
            Ok((start, current_offset)) => {
                target.start = start;
                target.resolved = Some(current_offset);
            }
            Err(_) if index == 0 && first_served => {}
            Err(error) if is_caller_condition(&error) && !first_served => return Err(error),
            Err(IggyError::TransientNotAccepted) if may_wait => {}
            Err(error) => refused.push((target.partition_id, error)),
        }
    }
    let first = targets.first().map(|target| target.partition_id);
    targets.retain(|target| {
        !refused
            .iter()
            .any(|(partition_id, _)| *partition_id == target.partition_id)
    });
    let first_kept = first.is_some() && targets.first().map(|target| target.partition_id) == first;
    Ok((refused, first_kept))
}

/// The ready targets of a fetch whose targets with a start are all `Next`
/// targets, when the current offsets that their stored-offset reads returned
/// already hold `min_count` messages after their starts, so that a wait would
/// end at once.
fn next_backlog(targets: &[FetchTarget], min_count: u32) -> Option<Vec<ReadyTarget>> {
    let mut held: u64 = 0;
    let mut ready = None;
    for target in targets.iter().filter(|target| target.start_known()) {
        let current = target.resolved.filter(|_| target.next)?;
        // An empty partition also reports the current offset 0.
        let available = if current == 0 {
            0
        } else {
            current.saturating_add(1).saturating_sub(target.start)
        };
        if available > 0 {
            held = held.saturating_add(available);
            ready
                .get_or_insert_with(|| Vec::with_capacity(targets.len()))
                .push(ReadyTarget {
                    partition_id: target.partition_id,
                    available,
                    known_bytes: None,
                });
        }
    }
    ready.filter(|_| held >= u64::from(min_count))
}

/// The reads of a fetch, and the ready targets that wait for a later fetch,
/// in request order (D3, D22, D10).
///
/// [`split_fetch`] gives each ready target its messages and bytes, out of at
/// most `max_read_bytes`, the reply cap of a deferred poll. A target wants its
/// known bytes plus `KNOWN_BYTES_SLACK`, else its cap. The session must also
/// have room for the read's bytes in what this shard holds for it at the
/// target's owner. With `every_target`, each target gets a share.
fn allot<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    targets: &[FetchTarget],
    (ready_targets, every_target): (&[ReadyTarget], bool),
    wire: &FetchMessagesRequest,
    consumer_client_id: u128,
) -> (Vec<Read>, u64)
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let limits = shard.deferred_poll_config();
    let reply_cap = u32::try_from(limits.max_read_bytes).unwrap_or(u32::MAX);
    let budget = (wire.count, wire.max_bytes.min(reply_cap));
    if let [readiness] = ready_targets {
        let Some((index, target)) = targets
            .iter()
            .enumerate()
            .find(|(_, target)| target.partition_id == readiness.partition_id)
        else {
            return (Vec::new(), 0);
        };
        let want = read_want(index, target, readiness);
        let Some(planned) = plan_single_want(want, budget, every_target) else {
            return (Vec::new(), 1);
        };
        return reserve_planned_read(
            shard,
            sessions,
            target,
            planned,
            readiness.known_bytes,
            (wire.targets.len() == 1, consumer_client_id, &limits),
        )
        .map_or_else(|| (Vec::new(), 1), |read| (vec![read], 0));
    }
    if ready_targets.is_empty() {
        return (Vec::new(), 0);
    }
    let by_id: AHashMap<_, _> = ready_targets
        .iter()
        .map(|target| (target.partition_id, target))
        .collect();
    let wants: Vec<ReadWant> = targets
        .iter()
        .enumerate()
        .filter_map(|(index, target)| {
            let readiness = by_id.get(&target.partition_id).copied()?;
            Some(read_want(index, target, readiness))
        })
        .collect();
    let planned = split_fetch(&wants, budget, every_target);
    let mut budget_waits = (wants.len() - planned.len()) as u64;
    let mut allotted = Vec::with_capacity(planned.len());
    for read in planned {
        let target = &targets[read.index];
        let known_bytes = by_id
            .get(&target.partition_id)
            .and_then(|readiness| readiness.known_bytes);
        let Some(read) = reserve_planned_read(
            shard,
            sessions,
            target,
            read,
            known_bytes,
            (wire.targets.len() == 1, consumer_client_id, &limits),
        ) else {
            budget_waits += 1;
            continue;
        };
        allotted.push(read);
    }
    (allotted, budget_waits)
}

fn read_want(index: usize, target: &FetchTarget, readiness: &ReadyTarget) -> ReadWant {
    let bytes = readiness.known_bytes.map_or(target.max_bytes, |known| {
        u32::try_from(known)
            .unwrap_or(u32::MAX)
            .saturating_add(KNOWN_BYTES_SLACK)
            .min(target.max_bytes)
            .max(MIN_READ_BYTES)
    });
    ReadWant {
        index,
        available: u32::try_from(readiness.available).unwrap_or(u32::MAX),
        bytes,
    }
}

fn plan_single_want(
    want: ReadWant,
    (count, max_bytes): (u32, u32),
    every_target: bool,
) -> Option<PlannedRead> {
    let bytes = want.bytes.min(max_bytes);
    let read_count = want.available.min(count);
    let shared =
        every_target || (want.available <= count && want.bytes <= max_bytes.max(MIN_READ_BYTES));
    if bytes < MIN_READ_BYTES || count == 0 || (!shared && read_count == 0) {
        return None;
    }
    Some(PlannedRead {
        index: want.index,
        count: read_count,
        max_bytes: bytes,
    })
}

fn reserve_planned_read<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    target: &FetchTarget,
    read: PlannedRead,
    known_bytes: Option<u64>,
    (holdable, consumer_client_id, limits): (bool, u128, &shard::config::DeferredPollConfig),
) -> Option<Read>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    // The owner that `deferred_read` sends the read to, so that a read
    // without a routing row is counted too.
    let reservation = shard
        .read_owner(target.namespace)
        .map_or(Some(None), |owner| {
            SessionManager::reserve_fetch_read(
                sessions,
                (consumer_client_id, owner),
                read.max_bytes as usize,
                limits,
            )
            .map(Some)
        })?;
    let covered = known_bytes.is_some_and(|known| {
        u64::from(read.max_bytes) >= known.saturating_add(u64::from(KNOWN_BYTES_SLACK))
    });
    Some(Read {
        index: read.index,
        count: read.count,
        max_bytes: read.max_bytes,
        covered,
        holdable,
        reservation,
    })
}

/// What one ready target of a fetch can read: its index among the targets, the
/// messages it holds and the bytes it wants.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReadWant {
    index: usize,
    available: u32,
    bytes: u32,
}

/// The messages and bytes that [`split_fetch`] gives one target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PlannedRead {
    index: usize,
    count: u32,
    max_bytes: u32,
}

/// Splits `count` messages and `max_bytes` bytes over `wants`, in request
/// order, where readers put the targets that they read last. First each
/// target whose whole read fits an equal share of both gets it, so a backlog
/// cannot hold back a target that holds little. Then the other targets read
/// in request order, each as many messages as it holds and the part of the
/// bytes left that its messages are of those the rest can take, at least the
/// smallest read. A backlog that takes the count reads whole, so its read
/// loads each batch once, and the next fetch, which sends it last, reads
/// another. A target that the bytes left cannot read waits for a later fetch.
/// With `every_target`, as after a wait that a target condition ended, each
/// target reads at most a share, so that each reports its own condition.
fn split_fetch(
    wants: &[ReadWant],
    (count, max_bytes): (u32, u32),
    every_target: bool,
) -> Vec<PlannedRead> {
    let Ok(targets) = u32::try_from(wants.len()) else {
        return Vec::new();
    };
    if targets == 0 {
        return Vec::new();
    }
    let count_share = count.div_ceil(targets);
    let bytes_share = (max_bytes / targets).max(MIN_READ_BYTES);
    let shared = |want: &ReadWant| {
        every_target || (want.available <= count_share && want.bytes <= bytes_share)
    };
    let mut count_left = count;
    let mut bytes_left = max_bytes;
    let mut planned: Vec<Option<PlannedRead>> = vec![None; wants.len()];
    for (slot, want) in planned.iter_mut().zip(wants) {
        let bytes = want.bytes.min(bytes_share).min(bytes_left);
        if !shared(want) || count_left == 0 || bytes < MIN_READ_BYTES {
            continue;
        }
        let read_count = want.available.min(count_share).min(count_left);
        count_left -= read_count;
        bytes_left -= bytes;
        *slot = Some(PlannedRead {
            index: want.index,
            count: read_count,
            max_bytes: bytes,
        });
    }
    let mut held: u64 = wants
        .iter()
        .filter(|want| !shared(want))
        .map(|want| u64::from(want.available))
        .sum();
    for (slot, want) in planned.iter_mut().zip(wants) {
        if shared(want) {
            continue;
        }
        let taken = held.min(u64::from(count_left)).max(1);
        held -= u64::from(want.available);
        let read_count = want.available.min(count_left);
        let part = u64::from(bytes_left) * u64::from(read_count) / taken;
        let bytes = want
            .bytes
            .min(u32::try_from(part).unwrap_or(u32::MAX).max(MIN_READ_BYTES))
            .min(bytes_left);
        if read_count == 0 || bytes < MIN_READ_BYTES {
            continue;
        }
        count_left -= read_count;
        bytes_left -= bytes;
        *slot = Some(PlannedRead {
            index: want.index,
            count: read_count,
            max_bytes: bytes,
        });
    }
    planned.into_iter().flatten().collect()
}

/// Whether `error` concerns the caller of a fetch rather than one of its
/// targets, so it fails the whole request.
const fn is_caller_condition(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::Unauthenticated
            | IggyError::StaleClient
            | IggyError::Unauthorized
            | IggyError::InvalidCommand
            | IggyError::FeatureUnavailable
            | IggyError::StreamIdNotFound(..)
            | IggyError::StreamNameNotFound(..)
            | IggyError::TopicIdNotFound(..)
            | IggyError::TopicNameNotFound(..)
    )
}

/// The sections of `served` and the error sections of `refused`, in the order
/// of the targets of `wire`.
fn in_request_order(
    wire: &FetchMessagesRequest,
    served: Vec<Section>,
    refused: &[(u32, IggyError)],
) -> Vec<Section> {
    if refused.is_empty() {
        return served;
    }
    let mut sections: AHashMap<u32, Section> = served
        .into_iter()
        .map(|section| (section.0.partition_id, section))
        .chain(
            refused
                .iter()
                .map(|(partition_id, error)| (*partition_id, error_section(*partition_id, error))),
        )
        .collect();
    wire.targets
        .iter()
        .filter_map(|target| sections.remove(&target.partition_id))
        .collect()
}

fn error_section(partition_id: u32, error: &IggyError) -> Section {
    (
        FetchMessagesSectionHeader {
            partition_id,
            status: error.as_code(),
            current_offset: 0,
            messages_count: 0,
            context: PartitionContext::default(),
            next_offset: 0,
            records_len: 0,
        },
        ResponseFragments::new(),
    )
}

#[cfg(test)]
mod tests;
