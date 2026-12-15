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

//! Shard 0's periodic pass: backups report bound sessions to the metadata
//! primary, which renews leases and commits a Logout for each expired member.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use consensus::{Consensus, MetadataHandle, VsrConsensus};
use futures::StreamExt;
use futures::future::{Either, select};
use iggy_binary_protocol::requests::system::{
    FinalizeSessionRequest, MAX_SESSIONS_PER_RETIREMENT, RetireSessionsRequest, RetirementDebt,
    SessionIdentity,
};
use iggy_binary_protocol::{
    Command, ConsensusHeader, ConsumerSession, ConsumerSessionHeartbeatHeader, GenericHeader,
    HEADER_SIZE, MAX_CONSUMER_SESSIONS_PER_HEARTBEAT, Operation, PrepareHeader, ReplyHeader,
    RoutedRequestHeader, WireEncode,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::SendError;
use message_bus::lifecycle::ShutdownToken;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::stream::Streams;
use partitions::{BatchRetirement, RetirementDebtStatus, RetirementSlice};
use server_common::Message;
use server_common::sharding::{CONSUMER_SESSION_REPORT_TIMEOUT, IggyNamespace};
use shard::Receiver;
use tracing::{debug, info, trace, warn};

use crate::consumer_group::lease::{
    ConsumerGroupLiveness, MemberSet, RetirementDebts, RetirementGroups, RetirementNamespaces,
    RetirementProgress, RetirementReport, StoredPartition, Withheld, encode_retirement_progress,
};
use crate::shell::{ShellBus, ShellShard};

const MAX_LOGOUTS_PER_PASS: usize = 256;
const MAX_RETIREMENTS_PER_PASS: usize = 128;
const HEARTBEAT_RETRY_INTERVAL: Duration = Duration::from_millis(1);
const RETIREMENT_SWEEP_INTERVAL: Duration = Duration::from_millis(100);
/// Retirement reads and barriers one sweep keeps in flight. One shard's inbox
/// serves every other request too.
const RETIREMENT_ATTEMPTS_IN_FLIGHT: usize = 8;
/// How long a walk may prove nothing before this node reports its retried
/// namespaces unprovable.
const UNPROVABLE_AFTER: Duration = Duration::from_secs(2);
/// How often a suspect namespace gets a retirement barrier it does not wait
/// for. Only a barrier moves a partition's metadata frontier past sessions
/// that ended after its last debt payment.
const SUSPECT_BARRIER_INTERVAL: Duration = Duration::from_secs(1);
/// How long the metadata primary waits for an expected reporter before it
/// finalizes with retirement debt.
const RETIREMENT_DEBT_GRACE: Duration = Duration::from_secs(2);

#[derive(Debug, PartialEq, Eq)]
enum Pass {
    Stopped,
    HitCap,
    Drained,
}

/// The consumer group liveness loop of shard 0, until `stop` fires or
/// `shutdown` triggers.
///
/// Every `interval` a backup reports the sessions bound on this node to the
/// metadata primary, and the primary renews their leases and commits a
/// logout for each member that it saw no sign of for `timeout`. Between
/// reports it retires ended sessions, and after each wake it pays the
/// retirement debts of the partitions this node leads. `system_path` is the
/// server's system directory, where a copy records its retirement fence.
pub async fn run<B, MJ, S, SB>(
    shard: Rc<ShellShard<B, MJ, S, SB>>,
    liveness: Rc<RefCell<ConsumerGroupLiveness>>,
    stop: Receiver<()>,
    shutdown: ShutdownToken,
    interval: Duration,
    timeout: Duration,
    system_path: String,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let mut next_report = shard.bus.monotonic_now() + interval;
    'running: loop {
        let pending_retirement = shard
            .plane
            .metadata()
            .client_table
            .borrow()
            .ended_sessions()
            .next()
            .is_some()
            || !liveness.borrow().retirement_debts.unpaid.is_empty();
        let report_wait = next_report.saturating_duration_since(shard.bus.monotonic_now());
        let wait = if pending_retirement {
            report_wait.min(RETIREMENT_SWEEP_INTERVAL)
        } else {
            report_wait
        };
        if shard::bus_timeout(&shard.bus, wait, stop.recv())
            .await
            .is_some()
            || shutdown.is_triggered()
        {
            break;
        }
        if shard.bus.monotonic_now() >= next_report {
            loop {
                match report_and_expire(
                    &shard,
                    &liveness,
                    &stop,
                    &shutdown,
                    interval,
                    timeout,
                    &system_path,
                )
                .await
                {
                    Pass::Stopped => break 'running,
                    Pass::HitCap => {}
                    Pass::Drained => break,
                }
            }
            next_report = shard.bus.monotonic_now() + interval;
        } else {
            retire_sessions(&shard, &liveness, &stop, &shutdown, interval, &system_path).await;
        }
        pay_retirement_debts(&shard, &liveness, &stop, &shutdown).await;
    }
}

/// Pay, for the partitions this node leads, the retirement debts committed
/// finalizations recorded. Reading a debt also arms the session gate of every
/// local replica, so a backup that becomes primary already refuses sessions.
async fn pay_retirement_debts<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    liveness: &RefCell<ConsumerGroupLiveness>,
    stop: &Receiver<()>,
    shutdown: &ShutdownToken,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let metadata = shard.plane.metadata();
    let Some(consensus) = metadata.consensus.as_ref() else {
        return;
    };
    if consensus.is_learner() {
        return;
    }
    absorb_retirement_debts(
        metadata.mux_stm.streams(),
        liveness,
        consensus.node_id(),
        consensus.replica_count(),
    );
    let batch: Vec<(IggyNamespace, u64, u64)> = {
        let mut tracker = liveness.borrow_mut();
        let debts = &mut tracker.retirement_debts;
        let rotated: Box<dyn Iterator<Item = _>> = match debts.cursor {
            Some(after) => Box::new(
                debts
                    .unpaid
                    .range((Bound::Excluded(after), Bound::Unbounded))
                    .chain(debts.unpaid.range(..=after)),
            ),
            None => Box::new(debts.unpaid.iter()),
        };
        let batch: Vec<_> = rotated
            .take(MAX_RETIREMENTS_PER_PASS)
            .map(|(namespace, (created_revision, debt_op))| {
                (*namespace, *created_revision, *debt_op)
            })
            .collect();
        debts.cursor = batch.last().map(|(namespace, _, _)| *namespace);
        batch
    };
    if batch.is_empty() || stop.try_recv().is_ok() || shutdown.is_triggered() {
        return;
    }
    let mut running = futures::stream::iter(batch.iter().map(
        |&(namespace, created_revision, debt_op)| async move {
            let settled =
                pay_retirement_debt(shard, liveness, namespace, created_revision, debt_op).await;
            (namespace, created_revision, debt_op, settled)
        },
    ))
    .buffer_unordered(RETIREMENT_ATTEMPTS_IN_FLIGHT);
    let mut deadline = pin!(shard.bus.sleep(CONSUMER_SESSION_REPORT_TIMEOUT));
    while let Either::Left((Some((namespace, created_revision, debt_op, settled)), _)) =
        select(running.next(), deadline.as_mut()).await
    {
        let Some(settled) = settled else {
            continue;
        };
        let paid_here = settle_debt(
            &mut liveness.borrow_mut().retirement_debts,
            namespace,
            (created_revision, debt_op),
            settled,
        );
        if paid_here {
            shard.metrics().record_retirement_debt_paid();
        }
    }
}

/// Records the settlement of `debt`, as `(created_revision, debt_op)`, and
/// whether it settled a payment this node submitted. A payment that commits
/// after the sweep that sent it stopped waiting is found paid by a later
/// sweep.
fn settle_debt(
    debts: &mut RetirementDebts,
    namespace: IggyNamespace,
    debt: (u64, u64),
    settled: DebtSettlement,
) -> bool {
    if debts.unpaid.get(&namespace) != Some(&debt) {
        return false;
    }
    let _: Option<(u64, u64)> = debts.unpaid.remove(&namespace);
    let submitted = debts.submitted.remove(&namespace);
    if settled == DebtSettlement::Paid {
        let _: Option<(u64, u64)> = debts.paid.insert(namespace, debt);
        submitted == Some(debt)
    } else {
        let _: Option<(u64, u64)> = debts.paid.remove(&namespace);
        false
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DebtSettlement {
    Paid,
    Gone,
}

/// Merge the debts recorded since the last call into the unpaid set,
/// rescanning committed metadata when the recent ones are no longer kept.
fn absorb_retirement_debts(
    streams: &Streams,
    liveness: &RefCell<ConsumerGroupLiveness>,
    node: u8,
    nodes: u8,
) {
    let mut tracker = liveness.borrow_mut();
    let debts = &mut tracker.retirement_debts;
    let recent = debts
        .seen_through
        .and_then(|seen_through| streams.retirement_debts_since(seen_through, node, nodes));
    let (entries, newest) = recent.unwrap_or_else(|| {
        debts.unpaid.clear();
        streams.retirement_debts_stored_by(node, nodes)
    });
    for (namespace, created_revision, debt_op) in entries {
        if debts
            .paid
            .get(&namespace)
            .is_some_and(|&(paid_revision, paid_op)| {
                paid_revision == created_revision && paid_op >= debt_op
            })
        {
            continue;
        }
        let entry = debts
            .unpaid
            .entry(namespace)
            .or_insert((created_revision, debt_op));
        if entry.0 < created_revision || (entry.0 == created_revision && entry.1 < debt_op) {
            *entry = (created_revision, debt_op);
        }
    }
    debts.seen_through = Some(newest);
}

/// `Some(Paid)` once a committed payment covers `debt_op`, `Some(Gone)` when
/// the incarnation no longer exists, `None` while it is still owed. Only the
/// node whose replica is a normal primary pays, once its pipeline holds every
/// op above its commit point.
async fn pay_retirement_debt<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    liveness: &RefCell<ConsumerGroupLiveness>,
    namespace: IggyNamespace,
    created_revision: u64,
    debt_op: u64,
) -> Option<DebtSettlement>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let read = || {
        shard.partition_read(
            namespace,
            shard::PartitionRead::RetirementDebt {
                created_revision,
                debt_op,
            },
        )
    };
    let metadata = shard.plane.metadata();
    let slice = match read().await {
        Some(shard::PartitionReadReply::RetirementDebt(RetirementDebtStatus::Paid)) => {
            return Some(DebtSettlement::Paid);
        }
        Some(shard::PartitionReadReply::RetirementDebt(RetirementDebtStatus::Unpaid(Some(
            slice,
        )))) => slice,
        Some(shard::PartitionReadReply::NotFound) => {
            return metadata
                .mux_stm
                .streams()
                .retirement_debt_for(namespace, created_revision)
                .is_none()
                .then_some(DebtSettlement::Gone);
        }
        _ => return None,
    };
    let consensus = metadata.consensus.as_ref()?;
    let applied = consensus.commit_min();
    if applied < debt_op {
        return None;
    }
    let finalized = {
        let table = metadata.client_table.borrow();
        retired_identities(slice, debt_op, applied, |client_id| {
            table.session_epoch(client_id)
        })?
    };
    let batch_limit = MAX_SESSIONS_PER_RETIREMENT.min(
        shard
            .bus_max_message_size()
            .saturating_sub(HEADER_SIZE + size_of::<u64>())
            / SessionIdentity::ENCODED_SIZE,
    );
    if batch_limit == 0 {
        return None;
    }
    let batches: Vec<&[SessionIdentity]> = if finalized.is_empty() {
        vec![&[]]
    } else {
        finalized.chunks(batch_limit).collect()
    };
    let last = batches.len() - 1;
    // Each batch must commit before the next: the last one's `paid_through`
    // vouches for every earlier batch.
    for (index, identities) in batches.into_iter().enumerate() {
        let body = RetireSessionsRequest {
            identities: identities.to_vec(),
            paid_through: if index == last { debt_op } else { 0 },
            retired_through: 0,
        }
        .to_bytes();
        let request =
            retire_sessions_frame(consensus.cluster(), namespace, debt_op, applied, &body);
        let ticket = shard.partition_submit(namespace, request).ok()?;
        if index == last {
            let _: Option<(u64, u64)> = liveness
                .borrow_mut()
                .retirement_debts
                .submitted
                .insert(namespace, (created_revision, debt_op));
        }
        let reply = shard.await_partition_submit(ticket).await?;
        if !reply_committed(&reply) {
            if index == last {
                let _: Option<(u64, u64)> = liveness
                    .borrow_mut()
                    .retirement_debts
                    .submitted
                    .remove(&namespace);
            }
            return None;
        }
    }
    matches!(
        read().await,
        Some(shard::PartitionReadReply::RetirementDebt(
            RetirementDebtStatus::Paid
        ))
    )
    .then_some(DebtSettlement::Paid)
}

/// The identities a payment of `debt_op` retires: the sessions of `slice`
/// finalized at `applied`, by client. A session absent from the table at
/// `applied` but registered at or below it was finalized; newer ones are left
/// alone. `None` while a finalized session still has a request in the
/// pipeline: that request commits ahead of the payment and writes a receipt
/// the payment must forget. The gate admits no new request of the session, so
/// a later sweep finds it committed.
fn retired_identities(
    slice: RetirementSlice,
    debt_op: u64,
    applied: u64,
    session_epoch: impl Fn(u128) -> Option<u64>,
) -> Option<Vec<SessionIdentity>> {
    let finalized = |&(client_id, session): &(u128, u64)| {
        let current = session_epoch(client_id);
        session <= applied && current != Some(session)
    };
    if slice.pending.iter().any(finalized) {
        return None;
    }
    let mut identities: Vec<SessionIdentity> = slice
        .sessions
        .into_iter()
        .filter(finalized)
        .map(|(client_id, session)| SessionIdentity {
            client_id,
            session,
            metadata_watermark: debt_op.max(session),
        })
        .collect();
    identities.sort_unstable_by_key(|identity| identity.client_id);
    Some(identities)
}

fn reply_committed(reply: &Message<GenericHeader>) -> bool {
    reply
        .as_slice()
        .get(..size_of::<ReplyHeader>())
        .and_then(|bytes| bytemuck::checked::try_from_bytes::<ReplyHeader>(bytes).ok())
        .is_some_and(|header| header.status == 0)
}

async fn report_and_expire<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    liveness: &RefCell<ConsumerGroupLiveness>,
    stop: &Receiver<()>,
    shutdown: &ShutdownToken,
    report_interval: Duration,
    timeout: Duration,
    system_path: &str,
) -> Pass
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let metadata = shard.plane.metadata();
    let Some(consensus) = metadata.consensus.as_ref() else {
        return Pass::Drained;
    };
    let clients = shard.gather_consumer_sessions().await;
    let now = shard.bus.monotonic_now();
    let view = consensus.view();
    let serving = consensus.is_normal() && !consensus.is_transferring();
    let primary_view = (consensus.is_primary() && serving).then_some(view);
    liveness.borrow_mut().observe_view(serving.then_some(view));
    if !consensus.is_normal() || (consensus.is_primary() && !serving) {
        return Pass::Drained;
    }

    let incomplete = !clients.complete;
    let mut sessions = clients.clients;
    sessions.extend(liveness.borrow_mut().local_activity(
        now,
        timeout,
        shard.bus.realtime_micros(),
    ));

    if primary_view.is_some() {
        let table = metadata.client_table.borrow();
        let members: BTreeMap<u128, Option<u64>> = table
            .client_ids()
            .filter_map(|client_id| {
                table
                    .get_epoch(client_id)
                    .map(|session| (client_id, Some(session)))
            })
            .collect();
        drop(table);
        let mut tracker = liveness.borrow_mut();
        tracker.reconcile(view, &members, now);
        if incomplete {
            tracker.defer_expiry(now, timeout, consensus.replica());
        }
        for session in sessions {
            tracker.renew(session, now);
        }
    } else {
        // A backup can lag a freshly joined group. Report all bound sessions;
        // filtering through its replicated memberships would drop valid renewals.
        // Even an empty gather must report incompleteness to the primary.
        let pass = report_sessions(shard, liveness, &sessions, incomplete, stop, shutdown).await;
        if pass != Pass::Stopped {
            retire_sessions(
                shard,
                liveness,
                stop,
                shutdown,
                report_interval,
                system_path,
            )
            .await;
        }
        return pass;
    }

    retire_sessions(
        shard,
        liveness,
        stop,
        shutdown,
        report_interval,
        system_path,
    )
    .await;
    expire_sessions(shard, liveness, stop, shutdown, timeout, now).await
}

async fn report_sessions<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    liveness: &RefCell<ConsumerGroupLiveness>,
    sessions: &[ConsumerSession],
    incomplete: bool,
    stop: &Receiver<()>,
    shutdown: &ShutdownToken,
) -> Pass
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let Some(consensus) = shard.plane.metadata().consensus.as_ref() else {
        return Pass::Drained;
    };
    let batch_size = (shard.bus_max_message_size().saturating_sub(HEADER_SIZE)
        / ConsumerSession::ENCODED_SIZE)
        .min(MAX_CONSUMER_SESSIONS_PER_HEARTBEAT);
    if batch_size == 0 {
        return Pass::Drained;
    }
    let view = consensus.view();
    let session_count = sessions.len().max(1);
    let (offset, incomplete) = {
        let mut tracker = liveness.borrow_mut();
        let incomplete = incomplete || tracker.report_incomplete;
        tracker.report_incomplete = true;
        (tracker.report_offset % session_count, incomplete)
    };
    let (before, after) = sessions.split_at(offset);
    let mut batches = after.chunks(batch_size).chain(before.chunks(batch_size));
    let first = batches.next().unwrap_or_default();
    let send = async {
        let mut offset = offset;
        for batch in std::iter::once(first).chain(batches) {
            loop {
                if stop.try_recv().is_ok() || shutdown.is_triggered() {
                    return Pass::Stopped;
                }
                if consensus.view() != view || !consensus.is_normal() || consensus.is_primary() {
                    return Pass::Drained;
                }
                let heartbeat = heartbeat_message(
                    consensus.cluster(),
                    view,
                    consensus.node_id(),
                    batch,
                    incomplete,
                );
                match shard
                    .bus
                    .send_to_replica(consensus.primary_node(view), heartbeat.into_frozen())
                    .await
                {
                    Ok(()) => {
                        offset = (offset + batch.len()) % session_count;
                        liveness.borrow_mut().report_offset = offset;
                        break;
                    }
                    Err(SendError::Backpressure | SendError::ReplicaForwardFailed(_)) => {
                        shard.bus.sleep(HEARTBEAT_RETRY_INTERVAL).await;
                    }
                    Err(error) => {
                        trace!(
                            ?error,
                            "consumer session heartbeat could not reach metadata primary"
                        );
                        return Pass::Drained;
                    }
                }
            }
        }
        liveness.borrow_mut().report_incomplete = false;
        Pass::Drained
    };
    shard::bus_timeout(&shard.bus, CONSUMER_SESSION_REPORT_TIMEOUT, send)
        .await
        .unwrap_or(Pass::Drained)
}

async fn retire_sessions<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    liveness: &RefCell<ConsumerGroupLiveness>,
    stop: &Receiver<()>,
    shutdown: &ShutdownToken,
    report_interval: Duration,
    system_path: &str,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let mut deadline = pin!(shard.bus.sleep(CONSUMER_SESSION_REPORT_TIMEOUT));
    for _ in 0..MAX_LOGOUTS_PER_PASS {
        let before = shard.plane.metadata().client_table.borrow().count();
        let retirement = pin!(retire_batch(
            shard,
            liveness,
            stop,
            shutdown,
            report_interval,
            system_path,
        ));
        match select(retirement, deadline.as_mut()).await {
            Either::Left(((), _)) => {}
            Either::Right(((), retirement)) => {
                // Finalization can own an admitted WAL append. Canceling it
                // strands that op and blocks subsequent metadata requests.
                retirement.await;
                break;
            }
        }
        if shard.plane.metadata().client_table.borrow().count() >= before {
            break;
        }
    }
}

/// One step of this node's retirement walk. The metadata primary finalizes
/// once the reports settle. Every other node reports its completed walk.
async fn retire_batch<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    liveness: &RefCell<ConsumerGroupLiveness>,
    stop: &Receiver<()>,
    shutdown: &ShutdownToken,
    report_interval: Duration,
    system_path: &str,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let metadata = shard.plane.metadata();
    let Some(consensus) = metadata.consensus.as_ref() else {
        return;
    };
    if consensus.is_learner()
        || !consensus.is_normal()
        || consensus.is_transferring()
        || consensus.commit_min() != consensus.commit_max()
    {
        return;
    }
    let view = consensus.view();
    let lowest_ended = metadata
        .client_table
        .borrow()
        .ended_sessions()
        .map(|identity| identity.metadata_watermark)
        .min();
    {
        let mut tracker = liveness.borrow_mut();
        tracker.observe_view(Some(view));
        tracker.reconcile_retirement(lowest_ended);
    }
    if lowest_ended.is_none() {
        return;
    }
    // The metadata primary need not belong to the common reporting quorum.
    if consensus.is_primary()
        && let Some((settled_through, debt)) = settle_retirement(shard, liveness)
    {
        finalize_sessions(shard, liveness, settled_through, debt).await;
        return;
    }
    if liveness.borrow().retirement.is_none() {
        start_walk(shard, liveness);
    }
    let Some(reported) = liveness
        .borrow()
        .retirement
        .as_ref()
        .map(|progress| progress.reported)
    else {
        return;
    };
    if !reported && !sweep_retirement(shard, liveness, stop, shutdown, system_path).await {
        return;
    }
    if consensus.view() != view || !consensus.is_normal() || consensus.is_transferring() {
        return;
    }
    let groups = retirement_groups(shard, liveness);
    let (retired_through, withheld) = {
        let tracker = liveness.borrow();
        let Some(progress) = &tracker.retirement else {
            return;
        };
        (
            progress.retired_through,
            withheld_vouches(&groups, &progress.unprovable),
        )
    };
    if consensus.is_primary() {
        let _: Option<RetirementReport> = liveness.borrow_mut().retirement_reports.insert(
            consensus.node_id(),
            (retired_through, Some(Rc::new(withheld))),
        );
        if let Some((settled_through, debt)) = settle_retirement(shard, liveness) {
            finalize_sessions(shard, liveness, settled_through, debt).await;
        }
        return;
    }
    report_walk(
        shard,
        liveness,
        consensus,
        view,
        retired_through,
        &withheld,
        report_interval,
    )
    .await;
}

/// Send the completed walk of this node, a backup, to the metadata primary
/// of `view`, when a report is due.
async fn report_walk<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    liveness: &RefCell<ConsumerGroupLiveness>,
    consensus: &VsrConsensus<B>,
    view: u32,
    retired_through: u64,
    withheld: &Withheld,
    report_interval: Duration,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if !liveness
        .borrow_mut()
        .retirement
        .as_mut()
        .is_some_and(|progress| {
            // A report can be lost, and a new primary keeps none.
            progress.report_due(
                shard.bus.monotonic_now(),
                report_interval.min(RETIREMENT_SWEEP_INTERVAL),
            )
        })
    {
        return;
    }
    let body = encode_retirement_progress(
        Some(withheld),
        shard.bus_max_message_size().saturating_sub(HEADER_SIZE),
    );
    let message = heartbeat_frame(consensus.cluster(), view, consensus.node_id(), &body, false)
        .transmute_header(|old, header| {
            *header = old;
            header.command = Command::SessionRetirementProgress;
            header.retired_through = retired_through;
            header.seal();
        });
    if let Err(error) = shard
        .bus
        .send_to_replica(consensus.primary_node(view), message.into_frozen())
        .await
    {
        trace!(?error, "session retirement report deferred");
    }
}

/// Start a walk that proves retired every session ended so far, over the
/// partitions this node stores now.
fn start_walk<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    liveness: &RefCell<ConsumerGroupLiveness>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let Some(retired_through) = shard
        .plane
        .metadata()
        .client_table
        .borrow()
        .ended_sessions()
        .map(|identity| identity.metadata_watermark)
        .max()
    else {
        return;
    };
    // Listed with no await since the client table read, so a partition that
    // the listing misses was created above `retired_through`.
    let namespaces = stored_namespaces(shard, liveness);
    liveness.borrow_mut().retirement = Some(RetirementProgress::new(
        retired_through,
        namespaces,
        shard.bus.monotonic_now(),
    ));
}

/// One bounded pass of this node's walk. Every namespace of the walk is tried
/// once. Then the unproven ones are retried until each is proven, or until
/// the walk proves nothing for [`UNPROVABLE_AFTER`]. Returns whether the walk
/// is complete.
async fn sweep_retirement<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    liveness: &RefCell<ConsumerGroupLiveness>,
    stop: &Receiver<()>,
    shutdown: &ShutdownToken,
    system_path: &str,
) -> bool
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let metadata = shard.plane.metadata();
    let Some(consensus) = metadata.consensus.as_ref() else {
        return false;
    };
    let view = consensus.view();
    let Some(SweepPlan {
        batch,
        cursor,
        listed,
        attempts,
    }) = plan_sweep(shard, liveness)
    else {
        return false;
    };
    {
        let now = shard.bus.monotonic_now();
        let mut tracker = liveness.borrow_mut();
        for (namespace, _, barrier) in &attempts {
            if *barrier == Barrier::Send {
                let _: Option<Instant> =
                    tracker.retirement_suspect_barriers.insert(*namespace, now);
            }
        }
    }
    if stop.try_recv().is_ok()
        || shutdown.is_triggered()
        || consensus.view() != view
        || !consensus.is_normal()
    {
        return false;
    }
    let (proven, started) = run_attempts(shard, liveness, &attempts, &batch, system_path).await;
    if consensus.view() != view || !consensus.is_normal() {
        return false;
    }
    let now = shard.bus.monotonic_now();
    settle_sweep(liveness, now, &attempts, &proven, &started, cursor, listed)
}

/// What one pass of a walk tries, see [`plan_sweep`].
struct SweepPlan {
    batch: RetirementBatch,
    /// Where the pass starts in the namespaces of the walk.
    cursor: usize,
    /// How many namespaces of the walk the pass tries first, `0` in a round
    /// of retries.
    listed: usize,
    /// Each namespace that the pass tries, with its incarnation and barrier.
    attempts: Vec<(IggyNamespace, u64, Barrier)>,
}

/// The next pass of this node's walk: its next namespaces, or else the
/// unproven ones, over every session ended now. `None` without an ended
/// session or a walk.
fn plan_sweep<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    liveness: &RefCell<ConsumerGroupLiveness>,
) -> Option<SweepPlan>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let mut ended: Vec<SessionIdentity> = shard
        .plane
        .metadata()
        .client_table
        .borrow()
        .ended_sessions()
        .collect();
    ended.sort_unstable_by_key(|identity| identity.client_id);
    let ended_through = ended
        .iter()
        .map(|identity| identity.metadata_watermark)
        .max()?;
    let tracker = liveness.borrow();
    let Some(progress) = &tracker.retirement else {
        return None;
    };
    let now = shard.bus.monotonic_now();
    let barrier = |namespace: &IggyNamespace| {
        if !tracker.retirement_suspects.contains(namespace) {
            Barrier::Await
        } else if tracker
            .retirement_suspect_barriers
            .get(namespace)
            .is_none_or(|sent| now.saturating_duration_since(*sent) >= SUSPECT_BARRIER_INTERVAL)
        {
            Barrier::Send
        } else {
            Barrier::Skip
        }
    };
    let cursor = progress.cursor;
    let listed = progress
        .namespaces
        .len()
        .saturating_sub(cursor)
        .min(MAX_RETIREMENTS_PER_PASS);
    let attempts: Vec<(IggyNamespace, u64, Barrier)> = if listed > 0 {
        // Also before this node builds it, a partition created above the
        // watermark refuses every request of the batch.
        progress.namespaces[cursor..cursor + listed]
            .iter()
            .filter(|partition| partition.created_op <= progress.retired_through)
            .map(|partition| {
                (
                    partition.namespace,
                    partition.created_revision,
                    barrier(&partition.namespace),
                )
            })
            .collect()
    } else {
        progress
            .pending
            .iter()
            .take(MAX_RETIREMENTS_PER_PASS)
            .map(|(namespace, (created_revision, _))| {
                (*namespace, *created_revision, barrier(namespace))
            })
            .collect()
    };
    let batch = RetirementBatch {
        ended: Arc::from(ended),
        ended_through,
        retired_through: progress.retired_through,
    };
    Some(SweepPlan {
        batch,
        cursor,
        listed,
        attempts,
    })
}

/// Try each namespace of `attempts` until the pass deadline. Returns the
/// namespaces proven retired, and the ones whose attempt started.
async fn run_attempts<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    liveness: &RefCell<ConsumerGroupLiveness>,
    attempts: &[(IggyNamespace, u64, Barrier)],
    batch: &RetirementBatch,
    system_path: &str,
) -> (BTreeSet<IggyNamespace>, BTreeSet<IggyNamespace>)
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    // A group without a live member quorum stalls only its own attempt: the
    // pass deadline settles every attempt that answered in time. An attempt
    // that never started within it is not a retry.
    let started = RefCell::new(BTreeSet::new());
    let mut running = futures::stream::iter(attempts.iter().map(
        |&(namespace, created_revision, barrier)| {
            let started = &started;
            async move {
                let _: bool = started.borrow_mut().insert(namespace);
                let retired = prove_retired(
                    shard,
                    liveness,
                    barrier,
                    batch,
                    namespace,
                    created_revision,
                    system_path,
                )
                .await;
                (namespace, retired)
            }
        },
    ))
    .buffer_unordered(RETIREMENT_ATTEMPTS_IN_FLIGHT);
    let mut proven = BTreeSet::new();
    {
        let mut deadline = pin!(shard.bus.sleep(CONSUMER_SESSION_REPORT_TIMEOUT));
        while let Either::Left((Some((namespace, retired)), _)) =
            select(running.next(), deadline.as_mut()).await
        {
            if retired {
                let _: bool = proven.insert(namespace);
            }
        }
    }
    drop(running);
    (proven, started.into_inner())
}

/// Record a pass of the walk: the proven namespaces leave it, and in a
/// first round the others wait for a retry, else each started retry is
/// marked. Returns whether the walk is complete, with every namespace proven
/// or given up as unprovable.
fn settle_sweep(
    liveness: &RefCell<ConsumerGroupLiveness>,
    now: Instant,
    attempts: &[(IggyNamespace, u64, Barrier)],
    proven: &BTreeSet<IggyNamespace>,
    started: &BTreeSet<IggyNamespace>,
    cursor: usize,
    listed: usize,
) -> bool {
    let mut tracker = liveness.borrow_mut();
    let ConsumerGroupLiveness {
        retirement,
        retirement_suspects,
        retirement_suspect_barriers,
        ..
    } = &mut *tracker;
    let Some(progress) = retirement else {
        return false;
    };
    let first_round = listed > 0;
    for (namespace, created_revision, _) in attempts {
        if proven.contains(namespace) {
            let _: Option<(u64, bool)> = progress.pending.remove(namespace);
        } else if first_round {
            let _: Option<(u64, bool)> = progress
                .pending
                .insert(*namespace, (*created_revision, false));
        } else if started.contains(namespace)
            && let Some((_, retried)) = progress.pending.get_mut(namespace)
        {
            *retried = true;
        }
    }
    if first_round || !proven.is_empty() {
        progress.last_progress = now;
    }
    if first_round {
        progress.cursor = cursor + listed;
    }
    if progress.cursor < progress.namespaces.len() {
        return false;
    }
    let stalled = now.saturating_duration_since(progress.last_progress) >= UNPROVABLE_AFTER;
    let RetirementProgress {
        pending,
        unprovable,
        ..
    } = progress;
    pending.retain(|namespace, (created_revision, retried)| {
        let given_up = *retried && (retirement_suspects.contains(namespace) || stalled);
        if given_up {
            let _: bool = unprovable.insert(RetirementDebt {
                namespace: namespace.inner(),
                created_revision: *created_revision,
            });
        }
        !given_up
    });
    if !pending.is_empty() {
        return false;
    }
    progress.reported = true;
    *retirement_suspects = progress
        .unprovable
        .iter()
        .map(|debt| IggyNamespace::from_raw(debt.namespace))
        .collect();
    retirement_suspect_barriers.retain(|namespace, _| retirement_suspects.contains(namespace));
    if !progress.unprovable.is_empty() {
        debug!(
            retired_through = progress.retired_through,
            unprovable = progress.unprovable.len(),
            "session retirement could not be proven on partitions without a live member quorum"
        );
    }
    true
}

/// The namespaces this node stores, cached per namespace revision. Each node
/// vouches only for the copies it stores.
fn stored_namespaces<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    liveness: &RefCell<ConsumerGroupLiveness>,
) -> RetirementNamespaces
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let metadata = shard.plane.metadata();
    let streams = metadata.mux_stm.streams();
    let revision = streams.read(|inner| inner.namespace_revision);
    let mut tracker = liveness.borrow_mut();
    if let Some((cached_revision, namespaces)) = &tracker.retirement_namespaces
        && *cached_revision == revision
    {
        return Rc::clone(namespaces);
    }
    // Suspects outlive a revision change, because each walk ends by
    // replacing them. A fence names its incarnation, so dropping the cache
    // only costs a rewrite.
    tracker.retirement_fences.clear();
    let (node, nodes) = metadata.consensus.as_ref().map_or((0, 1), |consensus| {
        (consensus.node_id(), consensus.replica_count())
    });
    let namespaces: RetirementNamespaces = streams.read(|inner| {
        let mut namespaces = Vec::new();
        for (_, stream) in &inner.items {
            for (topic_id, topic) in &stream.topics {
                for partition in topic
                    .partitions
                    .iter()
                    .filter(|partition| partition.replica_set(nodes).member(node).is_some())
                {
                    namespaces.push(StoredPartition {
                        namespace: IggyNamespace::new(stream.id, topic_id, partition.id),
                        created_revision: partition.created_revision,
                        created_op: partition.created_op,
                    });
                }
            }
        }
        Rc::from(namespaces)
    });
    tracker.retirement_namespaces = Some((revision, Rc::clone(&namespaces)));
    namespaces
}

/// Whether this node's copy of `namespace` holds retired every session that
/// ended at or below the walk watermark: by an applied barrier, or by a
/// durable fence over a failed incarnation. Barriers name only the sessions
/// that hold a slice entry. A suspect never waits on its barriers, so a group
/// that cannot commit never holds a slot.
async fn prove_retired<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    liveness: &RefCell<ConsumerGroupLiveness>,
    barrier: Barrier,
    batch: &RetirementBatch,
    namespace: IggyNamespace,
    created_revision: u64,
    system_path: &str,
) -> bool
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let read = || {
        shard.partition_read(
            namespace,
            shard::PartitionRead::SessionsRetired {
                ended: Arc::clone(&batch.ended),
                retired_through: batch.retired_through,
                created_revision,
            },
        )
    };
    let owed = match read().await {
        Some(shard::PartitionReadReply::SessionsRetired(BatchRetirement::Retired)) => return true,
        Some(shard::PartitionReadReply::SessionsRetired(BatchRetirement::Owed(owed))) => owed,
        Some(shard::PartitionReadReply::SessionRetirementFailed {
            created_revision: failed_revision,
        }) if failed_revision == created_revision => {
            if liveness.borrow().retirement_fences.get(&namespace) == Some(&created_revision) {
                return true;
            }
            return match crate::partition_helpers::record_partition_retirement_fence(
                system_path,
                namespace,
                created_revision,
            )
            .await
            {
                Ok(()) => {
                    let _: Option<u64> = liveness
                        .borrow_mut()
                        .retirement_fences
                        .insert(namespace, created_revision);
                    true
                }
                Err(error) => {
                    tracing::warn!(%error, namespace_raw = namespace.inner(),
                        "retirement waits for durable partition fence");
                    false
                }
            };
        }
        // Not served here now, so a barrier cannot prove it either.
        _ => return false,
    };
    if barrier == Barrier::Skip {
        return false;
    }
    let Some(consensus) = shard.plane.metadata().consensus.as_ref() else {
        return false;
    };
    let batch_limit = MAX_SESSIONS_PER_RETIREMENT.min(
        shard
            .bus_max_message_size()
            .saturating_sub(HEADER_SIZE + 2 * size_of::<u64>())
            / SessionIdentity::ENCODED_SIZE,
    );
    if batch_limit == 0 {
        return false;
    }
    let mut chunks = owed.chunks(batch_limit);
    let first = chunks.next().unwrap_or_default();
    // Each chunk raises the frontier to the newest end op, so one barrier
    // also serves the walk of a node that started after this one.
    for identities in std::iter::once(first).chain(chunks) {
        let body = RetireSessionsRequest {
            identities: identities.to_vec(),
            paid_through: 0,
            retired_through: batch.ended_through,
        }
        .to_bytes();
        let request = retire_sessions_frame(
            consensus.cluster(),
            namespace,
            batch.ended_through,
            consensus.commit_min(),
            &body,
        );
        let Ok(ticket) = shard.partition_submit(namespace, request) else {
            return false;
        };
        if barrier == Barrier::Await
            && !shard
                .await_partition_submit(ticket)
                .await
                .is_some_and(|reply| reply_committed(&reply))
        {
            return false;
        }
    }
    if barrier == Barrier::Send {
        // The retry's read proves it once the barriers commit.
        return false;
    }
    matches!(
        read().await,
        Some(shard::PartitionReadReply::SessionsRetired(
            BatchRetirement::Retired
        ))
    )
}

/// How a sweep attempt treats a namespace the plain read cannot prove.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Barrier {
    /// Submit a retirement and wait for it before reading again.
    Await,
    /// A suspect due for a retirement it does not wait for.
    Send,
    /// A suspect that got one recently: read only.
    Skip,
}

/// What one pass of a walk proves on each partition, and what its barriers
/// carry.
struct RetirementBatch {
    /// Every session ended now, sorted by client id.
    ended: Arc<[SessionIdentity]>,
    /// The newest end op of `ended`, which a barrier raises the frontier to.
    ended_through: u64,
    /// The walk watermark that a proof must reach.
    retired_through: u64,
}

/// A server-originated `RetireSession` request for `namespace`.
#[expect(
    clippy::expect_used,
    reason = "both callers, pay_retirement_debt and prove_retired, cut the identities into chunks of at most MAX_SESSIONS_PER_RETIREMENT (128) of 32 bytes, so a frame is at most a header and 4,112 bytes"
)]
fn retire_sessions_frame(
    cluster: u128,
    namespace: IggyNamespace,
    request: u64,
    metadata_watermark: u64,
    body: &[u8],
) -> Message<RoutedRequestHeader> {
    let size = HEADER_SIZE + body.len();
    let mut message = Message::<RoutedRequestHeader>::new(size).transmute_header(
        |_, header: &mut RoutedRequestHeader| {
            header.command = Command::Request;
            header.operation = Operation::RetireSession;
            header.cluster = cluster;
            header.client = message_bus::AUTO_COMMIT_CLIENT_ID;
            header.session = 1;
            header.request = request;
            header.metadata_watermark = metadata_watermark;
            header.group = namespace.inner();
            header.size = u32::try_from(size).expect("retirement frame fits u32");
        },
    );
    message.as_mut_slice()[HEADER_SIZE..].copy_from_slice(body);
    message
}

/// Settle the reports so far: the lowest watermark among them, and the debt
/// of every partition whose members did not vouch for it. `None` keeps
/// waiting. A partition goes into debt only once every node expected to
/// report has, or after [`RETIREMENT_DEBT_GRACE`].
fn settle_retirement<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    liveness: &RefCell<ConsumerGroupLiveness>,
) -> Option<(u64, Vec<RetirementDebt>)>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let nodes = shard.plane.metadata().consensus.as_ref()?.replica_count();
    let groups = retirement_groups(shard, liveness);
    let now = shard.bus.monotonic_now();
    let mut tracker = liveness.borrow_mut();
    let ConsumerGroupLiveness {
        retirement_reports,
        retirement_settleable_since,
        retirement_absent,
        ..
    } = &mut *tracker;
    // Each report covers every session that ended at or below its own
    // watermark, so all of them cover the lowest one.
    let retired_through = retirement_reports
        .values()
        .map(|(retired_through, _)| *retired_through)
        .min()?;
    let debt = retirement_settlement(&groups, retirement_reports, nodes)?;
    let reported = retirement_reports
        .keys()
        .fold(0, |mask, &node| mask | node_bit(node));
    let expected = all_nodes(nodes) & !*retirement_absent;
    if !debt.is_empty() && reported & expected != expected {
        let since = *retirement_settleable_since.get_or_insert(now);
        if now.saturating_duration_since(since) < RETIREMENT_DEBT_GRACE {
            return None;
        }
    }
    *retirement_absent = all_nodes(nodes) & !reported;
    Some((retired_through, debt))
}

fn retirement_groups<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    liveness: &RefCell<ConsumerGroupLiveness>,
) -> Rc<RetirementGroups>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let metadata = shard.plane.metadata();
    let streams = metadata.mux_stm.streams();
    let revision = streams.read(|inner| inner.namespace_revision);
    let mut tracker = liveness.borrow_mut();
    if let Some((cached_revision, groups)) = &tracker.retirement_groups
        && *cached_revision == revision
    {
        return Rc::clone(groups);
    }
    let nodes = metadata
        .consensus
        .as_ref()
        .map_or(1, VsrConsensus::replica_count);
    let groups = Rc::new(build_retirement_groups(streams, nodes));
    tracker.retirement_groups = Some((revision, Rc::clone(&groups)));
    groups
}

fn build_retirement_groups(streams: &Streams, nodes: u8) -> RetirementGroups {
    streams.read(|inner| {
        let mut groups = RetirementGroups::default();
        let mut by_mask = BTreeMap::new();
        for (stream_id, stream) in &inner.items {
            for (topic_id, topic) in &stream.topics {
                for partition in &topic.partitions {
                    let members = partition.replica_set(nodes);
                    let mask = members
                        .nodes()
                        .iter()
                        .fold(0, |mask, &node| mask | node_bit(node));
                    let index = *by_mask.entry(mask).or_insert_with(|| {
                        groups.sets.push(MemberSet {
                            mask,
                            quorum: u32::try_from(consensus::quorum_replication(members.len()))
                                .unwrap_or(u32::MAX),
                            partitions: Vec::new(),
                        });
                        groups.sets.len() - 1
                    });
                    let debt = RetirementDebt {
                        namespace: IggyNamespace::new(stream_id, topic_id, partition.id).inner(),
                        created_revision: partition.created_revision,
                    };
                    groups.sets[index].partitions.push(debt);
                    let _: Option<usize> = groups.by_partition.insert(debt, index);
                }
            }
        }
        groups
    })
}

/// `None` without a replication quorum of the cluster. Otherwise every
/// partition whose vouching members fall short of a replication quorum of its
/// member set: those were not proven retired and owe a retirement.
fn retirement_settlement(
    groups: &RetirementGroups,
    reports: &BTreeMap<u8, RetirementReport>,
    nodes: u8,
) -> Option<Vec<RetirementDebt>> {
    if reports.len() < consensus::quorum_replication(nodes) {
        return None;
    }
    let vouching = reports
        .iter()
        .filter(|(_, (_, withheld))| withheld.is_some())
        .fold(0, |mask, (&node, _)| mask | node_bit(node));
    let set_vouchers: Vec<u32> = groups
        .sets
        .iter()
        .map(|set| {
            let withheld_sets = reports
                .iter()
                .filter(|(node, (_, withheld))| {
                    set.mask & node_bit(**node) != 0
                        && withheld
                            .as_ref()
                            .is_some_and(|withheld| withheld.masks.contains(&set.mask))
                })
                .count();
            (vouching & set.mask)
                .count_ones()
                .saturating_sub(u32::try_from(withheld_sets).unwrap_or(u32::MAX))
        })
        .collect();
    let mut debt = Vec::new();
    for (set, &vouchers) in groups.sets.iter().zip(&set_vouchers) {
        if vouchers < set.quorum {
            debt.extend_from_slice(&set.partitions);
        }
    }
    let mut withheld_counts: BTreeMap<RetirementDebt, (usize, u32)> = BTreeMap::new();
    for (&node, (_, entries)) in reports {
        for entry in entries
            .iter()
            .flat_map(|withheld| withheld.partitions.iter())
        {
            if let Some(&index) = groups.by_partition.get(entry)
                && set_vouchers[index] >= groups.sets[index].quorum
                && groups.sets[index].mask & node_bit(node) != 0
            {
                withheld_counts.entry(*entry).or_insert((index, 0)).1 += 1;
            }
        }
    }
    for (entry, (index, count)) in withheld_counts {
        if set_vouchers[index].saturating_sub(count) < groups.sets[index].quorum {
            debt.push(entry);
        }
    }
    Some(debt)
}

/// The vouches a node withholds for `unprovable`, as whole member sets where
/// it could prove none of a set's partitions.
fn withheld_vouches(groups: &RetirementGroups, unprovable: &BTreeSet<RetirementDebt>) -> Withheld {
    let mut by_set: BTreeMap<usize, Vec<RetirementDebt>> = BTreeMap::new();
    let mut withheld = Withheld::default();
    for entry in unprovable {
        match groups.by_partition.get(entry) {
            Some(&index) => by_set.entry(index).or_default().push(*entry),
            None => withheld.partitions.push(*entry),
        }
    }
    for (index, entries) in by_set {
        let set = &groups.sets[index];
        if entries.len() == set.partitions.len() {
            withheld.masks.push(set.mask);
        } else {
            withheld.partitions.extend(entries);
        }
    }
    withheld
}

const fn node_bit(node: u8) -> u32 {
    match 1_u32.checked_shl(node as u32) {
        Some(bit) => bit,
        None => 0,
    }
}

const fn all_nodes(nodes: u8) -> u32 {
    match 1_u32.checked_shl(nodes as u32) {
        Some(bit) => bit - 1,
        None => u32::MAX,
    }
}

async fn finalize_sessions<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    liveness: &RefCell<ConsumerGroupLiveness>,
    retired_through: u64,
    debt: Vec<RetirementDebt>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let encoded = FinalizeSessionRequest {
        retired_through,
        debt: Vec::new(),
    }
    .encoded_size()
        + size_of::<u32>()
        + debt.len() * RetirementDebt::ENCODED_SIZE;
    if HEADER_SIZE + encoded > shard.bus_max_message_size() {
        warn!(
            retired_through,
            debt = debt.len(),
            "session finalization deferred: its retirement debt exceeds one message"
        );
        return;
    }
    if !debt.is_empty() {
        debug!(
            retired_through,
            debt = debt.len(),
            "finalizing sessions with partition retirement debt"
        );
    }
    match shard
        .plane
        .metadata()
        .submit_session_finalization(retired_through, debt)
        .await
    {
        Ok(Some(_)) => liveness.borrow_mut().retirement_settleable_since = None,
        Ok(None) => {}
        Err(error) => trace!(?error, retired_through, "session finalization deferred"),
    }
}

async fn expire_sessions<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    liveness: &RefCell<ConsumerGroupLiveness>,
    stop: &Receiver<()>,
    shutdown: &ShutdownToken,
    timeout: Duration,
    now: Instant,
) -> Pass
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let metadata = shard.plane.metadata();
    let Some(consensus) = metadata.consensus.as_ref() else {
        return Pass::Drained;
    };
    let view = consensus.view();
    let expired = {
        let mut tracker = liveness.borrow_mut();
        if tracker
            .last_incomplete
            .is_some_and(|last| now.saturating_duration_since(last) >= timeout)
        {
            tracker.last_incomplete = None;
            tracker.last_incomplete_warning = None;
            info!(?timeout, "consumer-group session expiry resumed");
        }
        tracker
            .leases
            .iter()
            .filter(|(_, lease)| now.saturating_duration_since(lease.last_seen) >= timeout)
            .take(MAX_LOGOUTS_PER_PASS)
            .map(|(&client_id, lease)| (client_id, lease.session))
            .collect::<Vec<_>>()
    };
    let hit_cap = expired.len() == MAX_LOGOUTS_PER_PASS;
    let mut removed = 0;
    let mut deferred = false;
    for (client_id, session) in expired {
        // Submission is not cancel-safe. Stop between logouts and recheck every
        // fence after the preceding commit, which can yield to a new heartbeat.
        if stop.try_recv().is_ok() || shutdown.is_triggered() {
            return Pass::Stopped;
        }
        if consensus.view() != view || !metadata.is_caught_up_primary() {
            return Pass::Drained;
        }
        if !liveness
            .borrow()
            .expired(view, client_id, session, now, timeout)
        {
            continue;
        }
        match metadata
            .submit_expired_logout_in_process(client_id, session)
            .await
        {
            Ok(Some(_)) => {
                removed += 1;
                info!(client_id, ?session, "expired consumer-group session");
            }
            Ok(None) => {}
            Err(error) => {
                deferred = true;
                trace!(client_id, ?error, "consumer-group session cleanup deferred");
            }
        }
    }
    if hit_cap && removed > 0 && !deferred {
        Pass::HitCap
    } else {
        Pass::Drained
    }
}

fn heartbeat_message(
    cluster: u128,
    view: u32,
    replica: u8,
    sessions: &[ConsumerSession],
    incomplete: bool,
) -> Message<ConsumerSessionHeartbeatHeader> {
    let mut body = BytesMut::with_capacity(sessions.len() * ConsumerSession::ENCODED_SIZE);
    for session in sessions {
        session.encode(&mut body);
    }
    heartbeat_frame(cluster, view, replica, &body, incomplete)
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "both callers cap the body at `MAX_CONSUMER_SESSIONS_PER_HEARTBEAT` (1024) records \
              of 24 bytes"
)]
fn heartbeat_frame(
    cluster: u128,
    view: u32,
    replica: u8,
    body: &[u8],
    incomplete: bool,
) -> Message<ConsumerSessionHeartbeatHeader> {
    let size = HEADER_SIZE + body.len();
    let mut message = Message::<ConsumerSessionHeartbeatHeader>::new(size).transmute_header(
        |_, header: &mut ConsumerSessionHeartbeatHeader| {
            header.command = Command::ConsumerSessionHeartbeat;
            header.cluster = cluster;
            header.view = view;
            header.replica = replica;
            header.incomplete = u8::from(incomplete);
            header.size = size as u32;
            header.checksum_body = u128::from(iggy_common::calculate_checksum(body));
            header.seal();
        },
    );
    message.as_mut_slice()[HEADER_SIZE..size].copy_from_slice(body);
    message
}

#[cfg(test)]
mod tests;
