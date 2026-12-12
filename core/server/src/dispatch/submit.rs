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

//! The shard-0 metadata-submit RPC, both ends on one page.
//!
//! The metadata consensus group lives on shard 0, but connections live on
//! their home shards. Peer shards send a [`shard::MetadataSubmit`] and await
//! the committed outcome; [`handle_metadata_submit`] is what shard 0 runs
//! for those frames. The session-lifecycle arms (register / logout and
//! their replica forwards) delegate to `session_ops`, which owns that
//! machinery. A backup relays partition completions to the metadata primary
//! here, because only the primary proposes and it may hold no replica of the
//! partition. The retention decision of a tiered partition's primary takes the
//! same relay, because that primary can sit on a metadata backup.

use crate::consumer_group::lease::ConsumerGroupLiveness;
use crate::dispatch::cluster::evidence_on_shard_zero;
use crate::dispatch::session_ops::{
    answer_forwarded_logout, answer_forwarded_register, submit_logout_local_or_forward,
    submit_register_local_or_forward,
};
use crate::reply_frame::committed_reply_header;
use crate::shell::{ShellBus, ShellShard};
use ahash::AHashMap;
use consensus::{Consensus, MetadataHandle};
use futures::future::join_all;

use iggy_binary_protocol::requests::cluster::{ReportClusterTransitionRequest, WireStoreDuty};
use iggy_binary_protocol::requests::messages::MIN_DEFERRED_POLL_REPLY_MARGIN_US;
use iggy_binary_protocol::requests::partitions::CreatePartitionsRequest;
use iggy_binary_protocol::requests::topics::CreateTopicRequest;
use iggy_binary_protocol::{
    Command, ConsensusHeader, ForwardCompletionHeader, GenericHeader, HEADER_SIZE, Operation,
    PrepareHeader, RoutedRequestHeader, WireDecode, WireEncode, WireIdentifier,
};
use iggy_common::BINARY_OPERATION_TIMEOUT;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use metadata::MetadataSubmitError;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::consumer_group::CompleteConsumerGroupRevocationRequest;
use metadata::stm::lifecycle::CompleteLifecycleRequest;
use metadata::stm::stream::{Streams, TruncatePartitionRequest};
use secrecy::ExposeSecret;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::{PartitionRead, PartitionReadReply, bus_timeout};
use std::cell::RefCell;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;
use tracing::{trace, warn};

/// In normal operation the primary commits a completion itself, and a backup
/// sees it pending for up to one commit broadcast, or two when the metadata
/// primary does not lead the partition. A backup relays only after that and
/// [`COMPLETION_RELAY_MARGIN`], so a relay stays rare at any legal broadcast.
const COMPLETION_RELAY_BROADCASTS: u32 = 2;

/// Covers the commit of the completion and the delivery of the broadcasts.
const COMPLETION_RELAY_MARGIN: Duration = Duration::from_millis(500);

/// How long after the arrival of a create its committed reply waits for the
/// partition builds at most. A binary client stops its wait
/// [`BINARY_OPERATION_TIMEOUT`] after it sent the request and then reports an
/// unknown outcome, so the reply leaves one reply margin before that.
const CREATE_REPLY_BUDGET: Duration = BINARY_OPERATION_TIMEOUT
    .saturating_sub(Duration::from_micros(MIN_DEFERRED_POLL_REPLY_MARGIN_US));

/// Shard 0's end of the RPC, run for an inbound [`shard::MetadataSubmit`]:
/// a peer shard has verified credentials and owns the session locally, and
/// asks shard 0 (the metadata consensus owner) to run only the consensus
/// proposal. Spawns a task so the awaiting peer is woken once the op
/// commits. Submit failures are returned verbatim so the peer can preserve
/// unknown-outcome retry semantics. Called only from
/// `ServerHost::on_metadata_submit`; `pub(in crate::dispatch)` is the
/// tightest visibility Rust can express, so this doc carries the constraint.
#[allow(clippy::too_many_lines)]
pub(in crate::dispatch) fn handle_metadata_submit<B, MJ, S, SB>(
    shard: Rc<ShellShard<B, MJ, S, SB>>,
    submit: shard::MetadataSubmit,
    liveness: &Rc<RefCell<ConsumerGroupLiveness>>,
    session_timeout: Duration,
    relays: &Rc<RefCell<CompletionRelays>>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let liveness = Rc::clone(liveness);
    let relays = Rc::clone(relays);
    let bus = shard.bus.clone();
    bus.spawn(async move {
        match submit {
            shard::MetadataSubmit::ResolveSegmentDelete {
                namespace, count, created_revision, minimum_metadata_op, reply,
            } => {
                let result = super::segment_delete::resolve(&shard, namespace, count, created_revision, minimum_metadata_op).await;
                let _ = reply.try_send(result);
            }
            shard::MetadataSubmit::ForwardedSegmentDelete(query) => {
                super::segment_delete::answer(&shard, *query.header()).await;
            }
            shard::MetadataSubmit::RetentionTruncate {
                namespace,
                created_revision,
                up_to_offset,
            } => {
                if relay_retention_truncate(&shard, namespace, created_revision, up_to_offset)
                    .await
                {
                    return;
                }
                let committed =
                    commit_retention_truncate(&shard, namespace, created_revision, up_to_offset)
                        .await;
                if let Some(Err(error)) = committed {
                    trace!(
                        ?error,
                        namespace_raw = namespace.inner(),
                        up_to_offset,
                        "retention truncation not committed; the next pass decides again"
                    );
                }
            }
            shard::MetadataSubmit::ReportClusterTransition(report) => {
                if let ReportClusterTransitionRequest::AuthorizeActivation {
                    generation, inventory_digest,
                } = report
                    && !shard.can_authorize_release_activation(generation, inventory_digest)
                {
                    return;
                }
                if relay_cluster_transition(&shard, &report).await
                    || !shard.store_heir_ready(&report)
                    || !shard.placement_step_current(&report)
                {
                    return;
                }
                if let Err(error) = shard
                    .plane
                    .metadata()
                    .submit_report_cluster_transition_in_process(&report)
                    .await
                {
                    trace!(
                        ?error,
                        kind = ?report.kind(),
                        "cluster transition report not committed, the next pass reports again"
                    );
                }
            }

            shard::MetadataSubmit::ConsumerSessionHeartbeat(message) => {
                let metadata = shard.plane.metadata();
                if let Some(consensus) = metadata.consensus.as_ref() {
                    liveness.borrow_mut().receive_from(
                        consensus,
                        &message,
                        shard.bus.monotonic_now(),
                        session_timeout,
                    );
                }
            }
            shard::MetadataSubmit::BindSession {
                vsr_client_id,
                session,
                secret,
                reply,
            } => {
                let attached = shard
                    .plane
                    .metadata()
                    .client_table
                    .borrow_mut()
                    .bind_session(vsr_client_id, session, secret.expose_secret());
                let _ = reply.try_send(attached);
            }
            shard::MetadataSubmit::MetadataCurrentState {
                query,
                user_id,
                reply,
            } => {
                let page = super::metadata_changes::current_state_page(&shard, &query, user_id);
                let _ = reply.try_send(page);
            }
            shard::MetadataSubmit::Register {
                vsr_client_id,
                user_id,
                registration,
                reply,
            } => {
                let bound =
                    submit_register_local_or_forward(&shard, vsr_client_id, user_id, registration)
                        .await;
                let _ = reply.try_send(bound);
            }
            shard::MetadataSubmit::ForwardedRegister {
                vsr_client_id,
                user_id,
                registration,
                nonce,
                origin_replica,
            } => {
                answer_forwarded_register(
                    &shard,
                    vsr_client_id,
                    user_id,
                    registration,
                    nonce,
                    origin_replica,
                )
                .await;
            }
            shard::MetadataSubmit::ForwardedLogout {
                vsr_client_id,
                session,
                request,
                nonce,
                origin_replica,
            } => {
                answer_forwarded_logout(
                    &shard,
                    vsr_client_id,
                    session,
                    request,
                    nonce,
                    origin_replica,
                )
                .await;
            }
            shard::MetadataSubmit::Logout {
                vsr_client_id,
                session,
                request,
                reply,
            } => {
                let outcome =
                    submit_logout_local_or_forward(&shard, vsr_client_id, session, request).await;
                let _ = reply.try_send(outcome);
            }
            shard::MetadataSubmit::ClientRequest { request, reply } => {
                let committed = match request.try_into_typed::<RoutedRequestHeader>() {
                    Ok(typed) => shard
                        .plane
                        .metadata()
                        .submit_request_in_process(typed)
                        .await
                        .ok(),
                    Err(error) => {
                        warn!(?error, "ClientRequest submit: undecodable request header");
                        None
                    }
                };
                let _ = reply.try_send(committed);
            }
            shard::MetadataSubmit::CompleteLifecycle {
                request,
                reporter,
                reply,
            } => {
                let key = CompletionKey::Lifecycle {
                    reporter,
                    metadata_op: request.metadata_op,
                };
                let submitted = if relay_completion(&shard, &relays, key, &request).await {
                    None
                } else {
                    Some(
                        shard
                            .plane
                            .metadata()
                            .submit_complete_lifecycle_in_process(request, reporter)
                            .await,
                    )
                };
                let interval = relays.borrow().interval;
                let report_again = match submitted {
                    Some(Ok(applied)) => applied,
                    // Nothing commits here for a relay, or for a batch that a
                    // view change refused or canceled, so no commit wakes the
                    // reporter, and its periodic pass can be far off. The
                    // answer wakes it after one relay interval.
                    None
                    | Some(Err(MetadataSubmitError::NotPrimary | MetadataSubmitError::Canceled)) => {
                        shard.bus.sleep(interval).await;
                        true
                    }
                    // The commit that ends a short lag finds this batch in
                    // flight and wakes nothing, so the answer follows the
                    // catch-up instead.
                    Some(Err(MetadataSubmitError::NotCaughtUp)) => {
                        let mut left = interval;
                        while !left.is_zero() {
                            let tick = left.min(shard::CONSENSUS_TICK_INTERVAL);
                            shard.bus.sleep(tick).await;
                            left -= tick;
                            if shard.plane.metadata().is_caught_up_primary() {
                                break;
                            }
                        }
                        true
                    }
                    Some(Err(_)) => false,
                };
                let _ = reply.try_send(report_again);
            }
            shard::MetadataSubmit::CompleteRevocation {
                stream_id,
                topic_id,
                partition_id,
                installation,
                partition_op,
                reply,
            } => {
                let namespace = IggyNamespace::new(
                    stream_id as usize,
                    topic_id as usize,
                    partition_id as usize,
                );
                let request = CompleteConsumerGroupRevocationRequest {
                    stream_id: WireIdentifier::numeric(stream_id),
                    topic_id: WireIdentifier::numeric(topic_id),
                    partition_id,
                    installation,
                    partition_op,
                };
                let key = CompletionKey::Revocation {
                    namespace,
                    group_id: installation.group_id,
                };
                let commit = if relay_completion(&shard, &relays, key, &request).await {
                    None
                } else {
                    shard
                        .plane
                        .metadata()
                        .submit_complete_revocation_in_process(request, namespace)
                        .await
                        .ok()
                };
                let _ = reply.try_send(commit);
            }
            shard::MetadataSubmit::ForwardedCompletion(message) => {
                propose_relayed_completion(&shard, &message).await;
            }
            shard::MetadataSubmit::IsMetadataPrimary { reply } => {
                let primary = shard
                    .plane
                    .metadata()
                    .consensus
                    .as_ref()
                    .is_some_and(|c| c.is_normal() && c.is_primary());
                let _ = reply.try_send(primary);
            }
            shard::MetadataSubmit::ClusterEvidence {
                user_id,
                rule,
                reply,
            } => {
                let _ = reply.try_send(evidence_on_shard_zero(&shard, user_id, rule));
            }
        }
    });
}

/// Submit a replicated client request to the metadata owner (shard 0) and
/// return the committed reply.
///
/// The metadata consensus group lives on shard 0, but the connection lives
/// on the home shard (this shard). Run consensus where it belongs and bring
/// the committed reply back here so the caller can write it to the
/// originating socket -- shard 0 cannot route the reply by the consensus
/// `client` id (it's the VSR id, not the transport/home-shard-encoding id).
/// `None` = no verdict, for example after shard 0 refused the forward. The
/// outcome is unknown, so callers answer `TransientNotCommitted`, which
/// licenses only a replay of the same request id.
///
/// The committed reply of a create that adds partitions returns only after
/// `await_created_partitions`. A replay of that create gets its cached reply
/// through here too, so it waits the same way on the node that serves it.
/// That wait ends [`CREATE_REPLY_BUDGET`] after `arrived_us`, the bus clock
/// reading at which the request arrived, so a create that committed late
/// still answers its client in time.
#[allow(clippy::future_not_send)]
pub async fn submit_client_request_on_owner<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    request: Message<RoutedRequestHeader>,
    arrived_us: u64,
) -> Option<Message<GenericHeader>>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let create = PartitionCreate::named_by(&request);
    let reply = submit_before_partition_wait(shard, request).await?;
    if let Some(create) = &create {
        let budget = u64::try_from(CREATE_REPLY_BUDGET.as_micros()).unwrap_or(u64::MAX);
        let remaining = arrived_us
            .saturating_add(budget)
            .saturating_sub(shard.bus.monotonic_micros());
        // A wait that ends here drops its reply receivers only: the owners
        // end their holds as they do after a read timeout.
        if remaining > 0 {
            let wait = await_created_partitions(shard, create, &reply);
            let _ = bus_timeout(&shard.bus, Duration::from_micros(remaining), wait).await;
        }
    }
    Some(reply)
}

/// [`submit_client_request_on_owner`] without its wait for the partitions of
/// a create.
///
/// Only for a caller that holds a lock across the submit which the wait must
/// not extend. That caller reads [`PartitionCreate::named_by`] before the
/// submit and runs [`await_created_partitions`] before it answers the client.
#[allow(clippy::future_not_send)]
pub async fn submit_before_partition_wait<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    request: Message<RoutedRequestHeader>,
) -> Option<Message<GenericHeader>>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if shard.id == 0 {
        shard
            .plane
            .metadata()
            .submit_request_in_process(request)
            .await
            .ok()
    } else {
        let (reply, rx) = shard::channel::<Option<Message<GenericHeader>>>(1);
        shard.forward_metadata_submit(shard::MetadataSubmit::ClientRequest {
            request: request.into_generic(),
            reply,
        });
        rx.recv().await.ok().flatten()
    }
}

/// The topic that a client request adds partitions to, read before the submit
/// consumes the request. The committed reply does not name the stream.
pub struct PartitionCreate {
    stream_id: WireIdentifier,
    topic_id: WireIdentifier,
}

impl PartitionCreate {
    /// `None` for a request that creates no partition, or whose body does not
    /// decode, which the metadata primary refuses.
    pub fn named_by(request: &Message<RoutedRequestHeader>) -> Option<Self> {
        match request.header().operation {
            Operation::CreateTopic => {
                let create = CreateTopicRequest::decode_from(request.body()).ok()?;
                Some(Self {
                    stream_id: create.stream_id,
                    topic_id: WireIdentifier::String(create.name),
                })
            }
            Operation::CreatePartitions => {
                let create = CreatePartitionsRequest::decode_from(request.body()).ok()?;
                Some(Self {
                    stream_id: create.stream_id,
                    topic_id: create.topic_id,
                })
            }
            _ => None,
        }
    }
}

/// Wait until the shards of this node have built the partitions that the
/// committed `reply` created and that this node stores.
///
/// The create is committed whatever the builds do, and the reply is not
/// changed. The wait only makes a request that follows the reply find the
/// partitions on this node. It asks the owner shard of each partition for its
/// primary: the owner holds that read until it inserts the partition, also
/// while it still has an older incarnation under the same ids, and answers
/// at once when the partition is there. Every answer ends the wait
/// for its partition, also the `NotFound` of an owner whose hold ended and
/// the missing answer of an owner that did not reply within the read budget.
///
/// The names resolve against metadata that already holds the create. A
/// rename or a delete that commits before this runs leaves nothing to wait
/// for, because no other partition has the op of `reply`.
#[allow(clippy::future_not_send)]
pub async fn await_created_partitions<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    create: &PartitionCreate,
    reply: &Message<GenericHeader>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let Some(created_op) = committed_reply_header(reply)
        .filter(|header| {
            matches!(
                header.operation,
                Operation::CreateTopicWithAssignments | Operation::CreatePartitionsWithAssignments
            )
        })
        .map(|header| header.op)
    else {
        return;
    };
    let created = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .partitions_created_at(
            &create.stream_id,
            &create.topic_id,
            created_op,
            shard.replica_topology().self_replica_id,
        );
    let mut reads = Vec::with_capacity(created.len());
    let mut refusing_owners = Vec::new();
    for namespace in created {
        let owner = shard.partition_shards().shard_for(&namespace);
        if refusing_owners.contains(&owner) {
            continue;
        }
        let mut read = Box::pin(shard.partition_read(namespace, PartitionRead::Primary));
        // The first poll sends the read. A `Rejected` on that poll comes from
        // an owner inbox that refused it, or from an owner that answered
        // before the poll ended: the reply does not tell them apart. A full
        // inbox refuses the next reads too and logs each refusal, so the
        // other partitions of that owner get no read and no wait. At worst
        // the reply leaves before their build, and the owner then holds the
        // first request for them. The other owners still get their reads.
        match futures::poll!(read.as_mut()) {
            Poll::Ready(Some(PartitionReadReply::Rejected(_))) => refusing_owners.push(owner),
            Poll::Ready(_) => {}
            Poll::Pending => reads.push(read),
        }
    }
    join_all(reads).await;
}

/// Commit the retention decision of a tiered partition's primary as a
/// `TruncatePartition`, which every replica's reconciler then enforces.
///
/// `None` when nothing is proposed: the decision is of another incarnation,
/// or the committed watermark already covers it. `Some(Ok(true))` when the
/// truncation committed and applied.
///
/// Only the metadata primary proposes, so every other node gets `NotPrimary`
/// here. A backup hands its decision to the primary with
/// [`relay_retention_truncate`] instead, and the primary runs a relayed
/// decision through this same function, so both origins pass the same checks
/// against the committed state of the node that proposes.
#[allow(clippy::future_not_send)]
async fn commit_retention_truncate<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    namespace: IggyNamespace,
    created_revision: u64,
    up_to_offset: u64,
) -> Option<Result<bool, MetadataSubmitError>>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let metadata = shard.plane.metadata();
    let request = retention_truncate_request(
        metadata.mux_stm.streams(),
        namespace,
        created_revision,
        up_to_offset,
    )?;
    Some(
        metadata
            .submit_truncate_partition_in_process(&request)
            .await,
    )
}

/// The truncation that raises the committed watermark of `namespace` to
/// `up_to_offset`. `None` when the partition is gone or is another
/// incarnation than `created_revision`, and when the watermark is there
/// already: the frame that carried the decision can be older than a commit.
#[allow(clippy::cast_possible_truncation)]
fn retention_truncate_request(
    streams: &Streams,
    namespace: IggyNamespace,
    created_revision: u64,
    up_to_offset: u64,
) -> Option<TruncatePartitionRequest> {
    let committed_up_to = streams
        .with_committed_partition(namespace, |partition| {
            (partition.created_revision == created_revision)
                .then_some(partition.deleted_up_to_offset)
        })
        .flatten()?;
    (up_to_offset > committed_up_to).then(|| TruncatePartitionRequest {
        stream_id: WireIdentifier::numeric(namespace.stream_id() as u32),
        topic_id: WireIdentifier::numeric(namespace.topic_id() as u32),
        partition_id: namespace.partition_id() as u32,
        up_to_offset,
        expected_history: Some(created_revision),
    })
}

/// Relays the retention decision to the metadata primary when this node is a
/// backup that serves its view. `true` for such a backup, relayed or not:
/// only the primary proposes, and the next timed pass decides again, so a
/// relay that cannot be sent is not kept. `false` in every other state, where
/// the caller proposes in process: a primary commits, and a node in a view
/// change refuses.
///
/// A decision that this node's committed state already rules out is not sent.
/// The primary checks it again against its own state, which can be ahead.
#[allow(clippy::future_not_send)]
async fn relay_retention_truncate<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    namespace: IggyNamespace,
    created_revision: u64,
    up_to_offset: u64,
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
    if !consensus.is_normal_backup() {
        return false;
    }
    let Some(request) = retention_truncate_request(
        metadata.mux_stm.streams(),
        namespace,
        created_revision,
        up_to_offset,
    ) else {
        return true;
    };
    let view = consensus.view();
    let message = relay_message(
        consensus.cluster(),
        view,
        consensus.node_id(),
        Operation::TruncatePartition,
        0,
        &request.to_bytes(),
    );
    if let Err(error) = shard
        .bus
        .send_to_replica(
            consensus.primary_node(view),
            message.into_generic().into_frozen(),
        )
        .await
    {
        trace!(
            ?error,
            namespace_raw = namespace.inner(),
            up_to_offset,
            "retention truncation relay not sent; the next pass decides again"
        );
    }
    true
}

/// Relays a cluster transition report to the metadata primary when this node
/// is a backup that serves its view, like [`relay_retention_truncate`]. `true`
/// for such a backup, relayed or not, `false` in every other state, where the
/// caller proposes in process.
#[allow(clippy::future_not_send)]
async fn relay_cluster_transition<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    report: &ReportClusterTransitionRequest,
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
    if !consensus.is_normal_backup() {
        return false;
    }
    let view = consensus.view();
    let message = relay_message(
        consensus.cluster(),
        view,
        consensus.node_id(),
        Operation::ReportClusterTransition,
        0,
        &report.to_bytes(),
    );
    if let Err(error) = shard
        .bus
        .send_to_replica(
            consensus.primary_node(view),
            message.into_generic().into_frozen(),
        )
        .await
    {
        trace!(
            ?error,
            kind = ?report.kind(),
            "cluster transition relay not sent, the next pass reports again"
        );
    }
    true
}

/// Whether node `reporter` may report `report`. A node binds only its own
/// disk, witnesses only its own copy, releases only its own copy and stages
/// only its own metadata vote. The cuts and the metadata confirmation carry
/// group evidence that the metadata state machine checks. A source primary
/// reports others staged, never itself.
fn reports_for_itself(report: &ReportClusterTransitionRequest, reporter: u8) -> bool {
    match *report {
        ReportClusterTransitionRequest::BindStaticDisk { slot, .. } => slot == reporter,
        ReportClusterTransitionRequest::PartitionStoreChecked { node, .. }
        | ReportClusterTransitionRequest::Released { node, .. }
        | ReportClusterTransitionRequest::MetadataStaged { node, .. }
        | ReportClusterTransitionRequest::ActivationCrossed { node, .. } => node == reporter,
        ReportClusterTransitionRequest::Confirmed { acked_nodes, .. } => {
            1u32.checked_shl(u32::from(reporter)) == Some(acked_nodes)
        }
        ReportClusterTransitionRequest::Staged { staged_nodes, .. } => 1u32
            .checked_shl(u32::from(reporter))
            .is_some_and(|bit| staged_nodes & bit == 0),
        ReportClusterTransitionRequest::CutCommitted { .. }
        | ReportClusterTransitionRequest::MetadataCut { .. }
        | ReportClusterTransitionRequest::MetadataConfirmed { .. } => true,
        // Only the metadata primary plans a placement step or names the next
        // claimer, and in process.
        ReportClusterTransitionRequest::StoreDuty { node, duty } => {
            node == reporter && !matches!(duty, WireStoreDuty::TransferClaim)
        }
        ReportClusterTransitionRequest::AdvancePlacement { .. }
        | ReportClusterTransitionRequest::AuthorizeActivation { .. }
        | ReportClusterTransitionRequest::OrderMetadataActivationBarrier { .. }
        | ReportClusterTransitionRequest::FinishActivation { .. } => false,
    }
}

/// The commit position a SUCCESSFULLY COMMITTED metadata reply carries, or
/// `None` when the frame promises the caller nothing.
///
/// Only a success promises. Every other frame on this path stamps `commit` with
/// the primary's `commit_max`, an op the caller was never told committed and,
/// on a backup-homed caller, one its own reads would then wait for:
///
/// - an eviction is an `EvictionHeader` whose bytes would cast cleanly as a
///   reply, so the command is checked first (same guard as
///   `build_raw_pat_reply`);
/// - a request-level denial names itself in `ReplyHeader.status`, the channel
///   the SDK peeks before body decode (see `build_deny_reply`);
/// - a transient rejection did not commit and will be replayed;
/// - a TERMINAL pre-consensus rejection (`PreflightOutcome::Reject`, e.g. a
///   fenced session) is a result section carrying a non-transient code, which
///   is byte-identical to a COMMITTED business rejection (duplicate name, bad
///   expiry). Neither is separable here, and neither has to be: a rejection
///   mutated nothing, so the caller has nothing to read back from it, and
///   grading both as no-promise is the only reading that cannot make a read
///   wait for an op that never committed.
///
/// The grading itself is [`committed_reply_header`], shared with the raw-PAT
/// splice, which must admit exactly the same frames.
///
/// Shared with the HTTP write path, which grades the same frames off the same
/// submit entry point ([`submit_client_request_on_owner`]); one classifier is
/// what keeps the two planes' watermarks meaning the same thing.
pub fn committed_reply_commit(reply: &Message<GenericHeader>) -> Option<u64> {
    committed_reply_header(reply).map(|header| header.commit)
}

/// The completion that a relay carries, so that unrelated completions keep
/// separate schedules.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum CompletionKey {
    Lifecycle {
        reporter: u16,
        metadata_op: u64,
    },
    Revocation {
        namespace: IggyNamespace,
        group_id: u64,
    },
}

impl CompletionKey {
    fn is_pending(self, streams: &Streams) -> bool {
        match self {
            Self::Lifecycle { metadata_op, .. } => streams.lifecycle_pending(metadata_op),
            Self::Revocation {
                namespace,
                group_id,
            } => streams
                .consumer_group_pending_revocation(namespace, group_id)
                .is_some(),
        }
    }
}

/// When a backup's shard 0 first saw, or last relayed, each completion. A
/// completion relays once it stayed pending for one interval, and then at most
/// once per interval.
pub(in crate::dispatch) struct CompletionRelays {
    interval: Duration,
    since: AHashMap<CompletionKey, u64>,
    pruned_at: u64,
}

impl CompletionRelays {
    /// The interval is [`COMPLETION_RELAY_BROADCASTS`] periods of
    /// `commit_busy_heartbeat_interval` plus [`COMPLETION_RELAY_MARGIN`], so 1.5 s
    /// at the default 500 ms broadcast.
    pub(in crate::dispatch) fn new(commit_busy_heartbeat_interval: Duration) -> Self {
        Self {
            interval: commit_busy_heartbeat_interval
                .saturating_mul(COMPLETION_RELAY_BROADCASTS)
                .saturating_add(COMPLETION_RELAY_MARGIN),
            since: AHashMap::default(),
            pruned_at: 0,
        }
    }

    /// `true` when `key` relays at `now`, which starts its next interval. A
    /// first sight only records `now`. Once per interval, the completions that
    /// `streams` no longer shows pending go. Age alone cannot prune, because
    /// reconcile passes can be further apart than any interval.
    fn admit(&mut self, key: CompletionKey, now: u64, streams: &Streams) -> bool {
        if !within_relay_interval(self.pruned_at, now, self.interval) {
            self.since.retain(|key, _| key.is_pending(streams));
            self.pruned_at = now;
        }
        let Some(since) = self.since.get_mut(&key) else {
            self.since.insert(key, now);
            return false;
        };
        if within_relay_interval(*since, now, self.interval) {
            return false;
        }
        *since = now;
        true
    }
}

/// A clock that went back counts as due.
fn within_relay_interval(since: u64, now: u64, interval: Duration) -> bool {
    now.checked_sub(since)
        .is_some_and(|elapsed| Duration::from_micros(elapsed) < interval)
}

/// Relays `request` to the metadata primary when this node is a backup that
/// serves its view. `true` for such a backup, relayed or not: only the
/// primary proposes, so nothing applies here, and the reconciler resends on
/// a later wake. `false` in every other state, where the caller proposes in
/// process: a primary commits, and a node in a view change refuses.
#[allow(clippy::future_not_send)]
async fn relay_completion<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    relays: &RefCell<CompletionRelays>,
    key: CompletionKey,
    request: &impl WireEncode,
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
    if !consensus.is_normal_backup() {
        return false;
    }
    let due =
        relays
            .borrow_mut()
            .admit(key, shard.bus.realtime_micros(), metadata.mux_stm.streams());
    if due {
        let view = consensus.view();
        let message = forward_completion_message(
            consensus.cluster(),
            view,
            consensus.node_id(),
            key,
            &request.to_bytes(),
        );
        if let Err(error) = shard
            .bus
            .send_to_replica(
                consensus.primary_node(view),
                message.into_generic().into_frozen(),
            )
            .await
        {
            trace!(?error, ?key, "partition completion relay deferred");
        }
    }
    true
}

/// Proposes a relayed completion in process and never relays it again, so a
/// relay takes one hop. A node that lost primaryship refuses, and the backup
/// relays to the primary of its own view on a later wake. A completion that
/// the applied state no longer shows pending would apply as a no-op, so it is
/// dropped before it takes a prepare. A refusal while this primary catches up,
/// or while the reporter's own batch is in its pipeline, also drops the frame,
/// and the backup relays it again one relay interval later.
///
/// A relayed retention truncation is checked against the committed state of
/// this node the way a local decision is, so a relay of another incarnation,
/// or one that the watermark covers, takes no prepare either.
#[allow(clippy::future_not_send)]
async fn propose_relayed_completion<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    message: &Message<ForwardCompletionHeader>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let header = *message.header();
    let metadata = shard.plane.metadata();
    let streams = metadata.mux_stm.streams();
    // `validate` admits only the two completion operations, the truncation
    // and the cluster transition report.
    if header.operation == Operation::ReportClusterTransition {
        let Ok(report) = ReportClusterTransitionRequest::decode_from(message.body()) else {
            trace!(
                header.replica,
                "dropping an undecodable relayed cluster transition report"
            );
            return;
        };
        if !reports_for_itself(&report, header.replica) {
            warn!(
                header.replica,
                kind = ?report.kind(),
                "dropping a relayed cluster transition report for another node"
            );
            return;
        }
        if !shard.store_heir_ready(&report) {
            return;
        }
        let applied = metadata
            .submit_report_cluster_transition_in_process(&report)
            .await;
        if !matches!(applied, Ok(true)) {
            trace!(
                ?applied,
                header.replica,
                kind = ?report.kind(),
                "relayed cluster transition report not committed"
            );
        }
    } else if header.operation == Operation::TruncatePartition {
        let Some((namespace, created_revision, up_to_offset)) =
            decode_relayed_truncation(message.body())
        else {
            trace!(
                header.replica,
                "dropping an undecodable relayed retention truncation"
            );
            return;
        };
        let committed =
            commit_retention_truncate(shard, namespace, created_revision, up_to_offset).await;
        if !matches!(committed, Some(Ok(true))) {
            trace!(
                ?committed,
                header.replica,
                namespace_raw = namespace.inner(),
                up_to_offset,
                "relayed retention truncation not committed"
            );
        }
    } else if header.operation == Operation::CompleteLifecycle {
        let Ok(request) = CompleteLifecycleRequest::decode_from(message.body()) else {
            trace!(
                header.replica,
                "dropping an undecodable relayed lifecycle batch"
            );
            return;
        };
        if !streams.lifecycle_pending(request.metadata_op) {
            trace!(
                header.replica,
                "dropping a relayed batch of a resolved intent"
            );
            return;
        }
        let applied = metadata
            .submit_complete_lifecycle_in_process(request, header.reporter)
            .await;
        if !matches!(applied, Ok(true)) {
            trace!(?applied, header.replica, "relayed lifecycle batch refused");
        }
    } else {
        let Some((request, namespace)) = decode_relayed_revocation(message.body()) else {
            trace!(header.replica, "dropping an undecodable relayed revocation");
            return;
        };
        if streams
            .consumer_group_pending_revocation(namespace, request.installation.group_id)
            .is_none_or(|pending| pending.installation != request.installation)
        {
            trace!(
                header.replica,
                "dropping a relayed revocation that is not pending"
            );
            return;
        }
        if let Err(error) = metadata
            .submit_complete_revocation_in_process(request, namespace)
            .await
        {
            trace!(?error, header.replica, "relayed revocation refused");
        }
    }
}

/// A relayed revocation and the partition it completes. `None` when the body
/// does not decode or names no partition by number.
fn decode_relayed_revocation(
    body: &[u8],
) -> Option<(CompleteConsumerGroupRevocationRequest, IggyNamespace)> {
    let request = CompleteConsumerGroupRevocationRequest::decode_from(body).ok()?;
    let namespace = IggyNamespace::try_new(
        request.stream_id.as_u32()? as usize,
        request.topic_id.as_u32()? as usize,
        request.partition_id as usize,
    )?;
    Some((request, namespace))
}

/// The partition, the incarnation and the offset of a relayed retention
/// truncation. `None` when the body does not decode, names no partition by
/// number, or names no incarnation: without one the truncation could not be
/// bound to the partition the sender decided for.
fn decode_relayed_truncation(body: &[u8]) -> Option<(IggyNamespace, u64, u64)> {
    let request = TruncatePartitionRequest::decode_from(body).ok()?;
    let namespace = IggyNamespace::try_new(
        request.stream_id.as_u32()? as usize,
        request.topic_id.as_u32()? as usize,
        request.partition_id as usize,
    )?;
    Some((namespace, request.expected_history?, request.up_to_offset))
}

fn forward_completion_message(
    cluster: u128,
    view: u32,
    replica: u8,
    key: CompletionKey,
    body: &[u8],
) -> Message<ForwardCompletionHeader> {
    let (operation, reporter) = match key {
        CompletionKey::Lifecycle { reporter, .. } => (Operation::CompleteLifecycle, reporter),
        CompletionKey::Revocation { .. } => (Operation::CompleteConsumerGroupRevocation, 0),
    };
    relay_message(cluster, view, replica, operation, reporter, body)
}

#[allow(clippy::cast_possible_truncation)]
fn relay_message(
    cluster: u128,
    view: u32,
    replica: u8,
    operation: Operation,
    reporter: u16,
    body: &[u8],
) -> Message<ForwardCompletionHeader> {
    let size = HEADER_SIZE + body.len();
    let mut message = Message::<ForwardCompletionHeader>::new(size);
    message.as_mut_slice()[HEADER_SIZE..size].copy_from_slice(body);
    message.transmute_header(|_, header: &mut ForwardCompletionHeader| {
        header.command = Command::ForwardCompletion;
        header.cluster = cluster;
        header.view = view;
        header.replica = replica;
        header.reporter = reporter;
        header.operation = operation;
        header.size = size as u32;
        header.checksum_body = u128::from(iggy_common::calculate_checksum(body));
        header.seal();
    })
}

#[cfg(test)]
mod tests;
