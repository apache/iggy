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

//! The operation driver coordinates a request across replica links. One deadline
//! bounds the lane wait, the lookups, the attempts and the pauses of a call.
//! A frame that can have taken effect is never frozen again, so a retry never
//! applies a request twice.

pub use crate::links::{DEFERRED_CONSUMER_CAPACITY, DeferredLease};
use crate::links::{
    Frame, LateReply, Link, PreDispatchCancel, ReplicaLinks, Reply, Target,
    committing_cancel_requested, committing_cancelled, lost_link, mark_committing_cancelled,
    pause_before_retry, read_reply,
};
use crate::session_owner::{
    FetchSettlement, LaneKey, LaneTicket, RetainedOperation, SessionEpoch, SessionOwner, SignOut,
};
use crate::vsr::{decode_reply_for, reply_commit, reply_view};
use bytes::Bytes;
use futures::stream::{self, FuturesUnordered, StreamExt, TryStreamExt};
use iggy_binary_protocol::codes::{
    BIND_SESSION_CODE, CANCEL_DEFERRED_REQUEST_CODE, CHANGE_PASSWORD_CODE,
    DELETE_CONSUMER_OFFSET_CODE, FETCH_MESSAGES_CODE, FETCH_MESSAGES_FROM_REPLICA_CODE,
    GET_CONSUMER_OFFSET_CODE, GET_PARTITION_EPOCH_ROUTE_CODE, GET_PARTITION_ROUTE_CODE,
    LOGIN_REGISTER_CODE, LOGIN_REGISTER_WITH_PAT_CODE, POLL_MESSAGES_CODE,
    POLL_MESSAGES_DEFERRED_CODE, SEND_MESSAGES_CODE, STORE_CONSUMER_OFFSET_CODE,
    SYNC_CONSUMER_GROUP_CODE, UPDATE_RESOURCE_CODE,
};
use iggy_binary_protocol::consensus::{Operation, RequestHeader, operation_for_code};
use iggy_binary_protocol::primitives::partition_history::PartitionContext;
use iggy_binary_protocol::requests::consumer_offsets::{
    DeleteConsumerOffsetRequest, GetConsumerOffsetRequest, StoreConsumerOffsetRequest,
};
use iggy_binary_protocol::requests::messages::{
    DeferredPollMessagesRequest, FetchMessagesRequest, GetPartitionRouteRequest,
    MIN_DEFERRED_POLL_MAX_BYTES, MIN_DEFERRED_POLL_REPLY_MARGIN_US, PollMessagesRequest,
    SendMessagesHeader,
};
use iggy_binary_protocol::requests::system::{ResourceTarget, UpdateResourceRequest};
use iggy_binary_protocol::requests::users::ChangePasswordRequest;
use iggy_binary_protocol::responses::messages::{
    FetchMessagesResponse, FetchMessagesSectionIterator, PartitionEpochRouteResponse,
    PartitionRouteResponse,
};
use iggy_binary_protocol::responses::users::LoginRegisterResponse;
use iggy_binary_protocol::{
    MAX_PARTITIONS_PER_REQUEST, STATUS_OK, WireDecode, WireEncode, WireOptions, WirePartitioning,
    WirePollingStrategy,
};
use iggy_common::{
    BinaryOperationLineage, ClientState, CommitErrorScope, Credentials, DeferredPollOptions,
    DiagnosticEvent, FetchedSection, HeaderKind, Identifier, IggyError, OptionKey, Partitioning,
    PartitioningKind, RoutedCount, calculate_32, with_binary_lineage,
};
use racks::{RackCache, reads_on_primary};
use route_cache::RouteCache;
use std::future::pending;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;
use tokio::sync::{OnceCell, watch};
use tokio::time::{Instant, sleep, timeout_at};
use tracing::debug;

mod racks;
mod route_cache;

pub const MAX_DEFERRED_REQUESTS: usize = 64;
pub const MAX_DEFERRED_REQUESTS_PER_CONSUMER: usize = 32;
/// Route lookups in flight while [`OperationDriver::readiness_groups`] groups
/// the partitions of a wait. After a move, each stale partition needs one, so
/// a primary that held 333 of 1000 partitions on 3 nodes costs 21 round trips
/// instead of 333. Sixteen is a small share of the requests that one link
/// holds, so the polls and sends of the client keep their room.
const MAX_ROUTE_LOOKUPS_IN_FLIGHT: usize = 16;
/// How often a partition write that waits for its reply asks another replica
/// for the route of its partition. A primary that hands the partition off
/// and then starves can hold the request until its deadline, while the new
/// primary answers the same request from its log.
const ROUTE_PROGRESS_INTERVAL: Duration = Duration::from_secs(2);

tokio::task_local! {
    /// Optional shutdown drain deadline for background auto-commit offset stores.
    /// Ending the store inside the driver at this deadline ensures `OperationUncertain` is
    /// returned cleanly so the caller abandons the operation instead of leaking a lane block.
    pub(crate) static STORE_DEADLINE: watch::Receiver<Option<Instant>>;
}

pub use route_cache::{PartitionKey, ROUTE_IDLE_MAX};

pub use iggy_common::{
    binary_operation_deadline as operation_deadline, with_binary_deadline as with_deadline,
};

/// Where a binary client sends one request.
#[derive(Debug, Clone, Copy)]
pub enum RequestTarget<'a> {
    Metadata,
    Partition(PartitionTarget<'a>),
    /// The replica the caller chose.
    Replica(u8),
}

/// A partition request as its caller spelled the partition.
#[derive(Debug, Clone, Copy)]
pub struct PartitionTarget<'a> {
    pub(crate) stream_id: &'a Identifier,
    pub(crate) topic_id: &'a Identifier,
    pub(crate) partition_id: u32,
    /// `None` captures the route context. Retries retain the first context sent. See
    /// [`OperationDriver::context`] for a context without an incarnation.
    pub(crate) context: Option<PartitionContext>,
}

/// Sends the requests of one client over its replica links.
#[derive(Debug)]
pub struct OperationDriver {
    session: Arc<SessionOwner>,
    links: ReplicaLinks,
    routes: Mutex<RouteCache>,
    incarnation_changes: AtomicU64,
    discovery: Mutex<Weak<OnceCell<bool>>>,
    deferred_requests: tokio::sync::Semaphore,
    /// The rack of the client, which reads from the replicas and sends to
    /// the primaries in it.
    client_rack: Option<String>,
    racks: Mutex<RackCache>,
}

impl OperationDriver {
    /// The driver shares the session owner of `links`.
    pub(crate) fn new(links: ReplicaLinks) -> Self {
        Self {
            session: Arc::clone(links.session()),
            links,
            routes: Mutex::default(),
            incarnation_changes: AtomicU64::new(0),
            discovery: Mutex::default(),
            deferred_requests: tokio::sync::Semaphore::new(MAX_DEFERRED_REQUESTS),
            client_rack: None,
            racks: Mutex::default(),
        }
    }

    /// The driver of a client in `client_rack`, `None` for one that reads
    /// and sends through the primaries only.
    pub(crate) fn with_client_rack(self, client_rack: Option<String>) -> Self {
        Self {
            client_rack,
            ..self
        }
    }

    /// Whether this client names a rack, so a balanced send prefers the
    /// partitions whose primary is in it.
    pub(crate) const fn has_client_rack(&self) -> bool {
        self.client_rack.is_some()
    }

    pub(crate) const fn links(&self) -> &ReplicaLinks {
        &self.links
    }

    pub(crate) const fn session(&self) -> &Arc<SessionOwner> {
        &self.session
    }

    /// What the cached routes of a topic tell a send with `partitioning` about its partition
    /// count.
    pub(crate) fn routed_count(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partitioning: &Partitioning,
    ) -> RoutedCount {
        let key_hash = (partitioning.kind == PartitioningKind::MessagesKey)
            .then(|| calculate_32(&partitioning.value));
        self.routes().routed_count(
            stream_id,
            topic_id,
            key_hash,
            self.session.fence(),
            self.session.metadata_watermark(),
        )
    }

    pub(crate) fn observe_partition_count(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        details: &iggy_common::TopicDetails,
    ) {
        self.routes()
            .observe_partition_count(stream_id, topic_id, details, self.session.fence());
    }

    pub(crate) fn incarnation_changes(&self) -> u64 {
        self.incarnation_changes.load(Ordering::Acquire)
    }

    /// The partition count of a topic once the route of `partition_id` is usable. The write to
    /// that partition needs the same lookup, and finds the route in the cache.
    pub(crate) async fn count_by_route(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partition_id: u32,
        deadline: Instant,
    ) -> Result<u32, IggyError> {
        let key = PartitionKey {
            stream_id: stream_id.clone(),
            topic_id: topic_id.clone(),
            partition_id,
        };
        let lineage = self.session.operation_lineage().lineage();
        let route = self.route(&key, lineage, deadline, false).await?;
        let newest = self.routes().partition_count(
            stream_id,
            topic_id,
            self.session.fence(),
            self.session.metadata_watermark(),
        );
        Ok(newest.unwrap_or(route.partitions_count))
    }

    /// The incarnation of the first partition of a topic, which no other topic has, or `None`
    /// without such a topic. Every name of the topic leads to the same one. Always queries a
    /// replica rather than returning a cached route so a topic recreated by another client does
    /// not match its old incarnation.
    pub(crate) async fn topic_incarnation(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        deadline: Instant,
    ) -> Result<Option<u64>, IggyError> {
        let key = PartitionKey {
            stream_id: stream_id.clone(),
            topic_id: topic_id.clone(),
            partition_id: 0,
        };
        let fence = self.session.fence();
        let lineage = self.session.operation_lineage().lineage();
        match self.lookup(&key, fence, lineage, deadline).await {
            Ok(route) => Ok(Some(route.incarnation)),
            Err(error) if is_namespace_miss(&error) => {
                self.routes()
                    .invalidate_partitions(stream_id, topic_id, &[0]);
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    pub(crate) fn begin_sign_in(&self) -> Result<ExplicitSignIn<'_>, IggyError> {
        let (lineage, needs_fresh_link) = self.session.begin_sign_in()?;
        if needs_fresh_link
            || (!self.session.epoch().bound && self.links.state() == ClientState::Authenticating)
        {
            self.session
                .in_lineage(lineage.lineage(), || self.links.disconnect());
        }
        Ok(ExplicitSignIn {
            driver: self,
            lineage,
            complete: false,
        })
    }

    pub(crate) async fn finish_sign_in(
        &self,
        credentials: Credentials,
        user_id: u32,
    ) -> Result<(), IggyError> {
        let lineage = self.session.operation_lineage().lineage();
        if let Ok(link) = self.links.link(Target::MetadataPrimary)
            && let Err(error) = self.links.refresh_roster(&link).await
        {
            debug!("Failed to refresh replicas after sign-in: {error}");
        }
        self.session
            .finish_sign_in(lineage, credentials, user_id, || {
                self.links.set_state(ClientState::Authenticated);
                self.links.publish(DiagnosticEvent::SignedIn);
            })
    }

    pub(crate) async fn poll(
        &self,
        request: &PollMessagesRequest,
        context: Option<PartitionContext>,
    ) -> Result<Bytes, IggyError> {
        self.poll_with_options(request, context, None).await
    }

    /// An `auto_commit` poll whose outcome is unknown after it left the client
    /// ends with `FetchProgressUncertain` and blocks its partition until a
    /// definitive late binary reply arrives or the caller abandons it, because
    /// the server can still store its offset.
    pub(crate) async fn poll_with_options(
        &self,
        request: &PollMessagesRequest,
        context: Option<PartitionContext>,
        options: Option<DeferredPollOptions>,
    ) -> Result<Bytes, IggyError> {
        let stream_id = Identifier::try_from(&request.stream_id)?;
        let topic_id = Identifier::try_from(&request.topic_id)?;
        let partition_id = match request.partition_id {
            Some(partition) => partition,
            None if request.consumer.kind
                == iggy_binary_protocol::primitives::consumer::KIND_CONSUMER =>
            {
                0
            }
            None => return Err(IggyError::InvalidIdentifier),
        };
        let started = Instant::now();
        let deadline = match options {
            Some(options) => {
                options.validate(request.count)?;
                started
                    .checked_add(options.request_timeout.get_duration())
                    .ok_or(IggyError::InvalidCommand)?
            }
            None => operation_deadline(),
        };
        with_deadline(deadline, async {
            let (code, payload, _lease) = match options {
                Some(options) => {
                    let lease = self.deferred_lease(request.auto_commit).await?;
                    // A link fails on a reply larger than it reads, so the
                    // server must not fill more.
                    let max_bytes =
                        self.links
                            .reply_body_limit()
                            .map_or(options.max_bytes, |limit| {
                                options
                                    .max_bytes
                                    .min(u32::try_from(limit).unwrap_or(u32::MAX))
                            });
                    let wire = DeferredPollMessagesRequest {
                        poll: request.clone(),
                        wait_us: options.max_wait.as_micros(),
                        min_count: options.min_count,
                        max_bytes,
                        request_timeout_us: options.request_timeout.as_micros(),
                    };
                    (POLL_MESSAGES_DEFERRED_CODE, wire.to_bytes(), Some(lease))
                }
                None => (POLL_MESSAGES_CODE, request.to_bytes(), None),
            };
            let call = Call::new(
                code,
                payload,
                RequestTarget::Partition(PartitionTarget {
                    stream_id: &stream_id,
                    topic_id: &topic_id,
                    partition_id,
                    context,
                }),
                deadline,
            );
            self.drive(Call {
                started,
                progress_poll: request.auto_commit
                    || request.strategy.kind == WirePollingStrategy::next().kind,
                committing_poll: request.auto_commit,
                deadline: operation_deadline(),
                ..call
            })
            .await
        })
        .await
    }

    /// The partitions grouped by primary and by the node that reads them,
    /// and split to fit one wait request each. That node is the primary
    /// without a client rack, and for a reader whose fetches all need the
    /// primary (`on_primary`), such as a consumer group's, which so skips the
    /// rack lookups. Each group keeps the order of `partitions`, and the first
    /// failed lookup in that order is the error.
    pub(crate) async fn readiness_groups(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partitions: &[u32],
        on_primary: bool,
    ) -> Result<Vec<Vec<u32>>, IggyError> {
        // Read before the yield, so a lookup never runs under a sign-in that came after it started.
        let lineage = self.session.operation_lineage().lineage();
        // Without a ready replica the lookup fails without waiting, before any request spends
        // budget in `drive_with_retries`, so a caller that retries at once would never yield.
        tokio::task::coop::consume_budget().await;
        let rack = self.client_rack.as_deref().filter(|_| !on_primary);
        // A reader in a rack groups by primary only to size and place
        // requests, and reads each partition in its rack, so an idle cached
        // route serves.
        let routes = self
            .routes_of(
                stream_id,
                topic_id,
                partitions,
                lineage,
                (operation_deadline(), rack.is_some()),
            )
            .await?;
        if rack.is_some() {
            self.refresh_racks(stream_id, topic_id).await;
        }
        let mut endpoints = std::collections::BTreeMap::<(u8, u8), Vec<u32>>::new();
        let racks = self.racks();
        let reads = rack.map(|rack| racks.reads(rack, stream_id, topic_id, Instant::now()));
        for (&partition_id, route) in partitions.iter().zip(routes) {
            let primary = route.primary_replica;
            let reader = reads
                .as_ref()
                .map_or(primary, |reads| reads.node(partition_id, primary));
            endpoints
                .entry((primary, reader))
                .or_default()
                .push(partition_id);
        }
        drop(racks);
        let mut groups = Vec::with_capacity(endpoints.len());
        for replica_partitions in endpoints.into_values() {
            groups.extend(
                replica_partitions
                    .chunks(MAX_PARTITIONS_PER_REQUEST as usize)
                    .map(<[u32]>::to_vec),
            );
        }
        Ok(groups)
    }

    /// One fetch on the primary of its targets. The targets of a readiness
    /// group share it, so the call routes by the first one. The header names
    /// only the metadata that the session saw, and each target its own fence.
    /// That metadata covers the handovers of the synced assignment, so a
    /// replica that has not applied them yet refuses the fetch as not
    /// accepted, not as a partition that the member does not own.
    pub(crate) async fn fetch_messages(
        &self,
        request: &FetchMessagesRequest,
    ) -> Result<Bytes, IggyError> {
        self.fetch_response(request).await.map(|reply| reply.body)
    }

    pub(crate) async fn fetch_sections(
        &self,
        request: &FetchMessagesRequest,
    ) -> Result<Vec<FetchedSection>, IggyError> {
        let reply = self.fetch_response(request).await?;
        let mut sections = FetchedSection::from_reply(&reply.body)?;
        if let Some(uncertain) = reply.uncertain_fetch {
            for section in &mut sections {
                if uncertain.partitions.contains(&section.partition_id) {
                    section.status = Err(IggyError::FetchProgressUncertain(uncertain.operation_id));
                }
            }
        }
        Ok(sections)
    }

    /// A fetch that stores no offset and reads no stored one goes to the
    /// replica in the rack of the client that [`Self::replica_for`] names.
    /// After a failure there the primary reads, in the same slot, by the same
    /// deadline and with the same fences, and [`Self::read_on_replica`] tells
    /// which failures pause the replica.
    async fn fetch_response(&self, request: &FetchMessagesRequest) -> Result<CallReply, IggyError> {
        DeferredPollOptions::from(request).validate_fetch(request.count)?;
        let started = Instant::now();
        let deadline = started
            .checked_add(std::time::Duration::from_micros(request.request_timeout_us))
            .ok_or(IggyError::InvalidCommand)?;
        let stream_id = Identifier::try_from(&request.stream_id)?;
        let topic_id = Identifier::try_from(&request.topic_id)?;
        let partition_id = request
            .targets
            .first()
            .ok_or(IggyError::InvalidCommand)?
            .partition_id;
        let mut request = request.clone();
        if let Some(limit) = self.links.reply_body_limit() {
            fit_fetch_reply(&mut request, limit)?;
        }
        // A group fetch needs the primary, but moves and reads no stored
        // offset, so it goes out again after a lost reply.
        let progress_poll = request.auto_commit
            || request
                .targets
                .iter()
                .any(|target| target.strategy.kind == WirePollingStrategy::next().kind);
        with_deadline(deadline, async {
            if !reads_on_primary(&request) {
                self.refresh_racks(&stream_id, &topic_id).await;
            }
            // The choice of the replica follows the wait for the slot, so it
            // sees the pauses that other reads set meanwhile.
            let _lease = self.deferred_lease(request.auto_commit).await?;
            let mut replica = self.replica_for(&stream_id, &topic_id, &request);
            if replica.is_some()
                && let Err(error) = self
                    .fence_rack_read(&stream_id, &topic_id, &mut request)
                    .await
            {
                debug!(
                    "Failed to look up the routes of a read in the rack of the client: {error}. The primary reads instead."
                );
                replica = None;
            }
            // The read on the primary continues the caller's read on the
            // replica, so it fails as that read would once the caller signed
            // in or out meanwhile.
            with_binary_lineage(Some(self.session.operation_lineage()), async {
                let call = |code| {
                    Call::new(
                        code,
                        request.to_bytes(),
                        RequestTarget::Partition(PartitionTarget {
                            stream_id: &stream_id,
                            topic_id: &topic_id,
                            partition_id,
                            context: Some(self.read_context()),
                        }),
                        operation_deadline(),
                    )
                };
                if let Some(replica) = replica {
                    let call = Call {
                        started,
                        replica: Some(replica),
                        fetch: Some(request.clone()),
                        ..call(FETCH_MESSAGES_FROM_REPLICA_CODE)
                    };
                    if let Some(reply) = self
                        .read_on_replica(call, replica, (&stream_id, &topic_id), &request)
                        .await?
                    {
                        return Ok(reply);
                    }
                }
                let primary_call = call(FETCH_MESSAGES_CODE);
                self.drive_reply(Call {
                    started,
                    progress_poll,
                    fetch: Some(request),
                    ..primary_call
                })
                .await
            })
            .await
        })
        .await
    }

    /// Waits for one of the [`MAX_DEFERRED_REQUESTS`] slots. The wait spends
    /// the request budget, so a frame encodes its budget after the lease.
    async fn deferred_lease(&self, committing: bool) -> Result<DeferredLease<'_>, IggyError> {
        DeferredLease::acquire(&self.deferred_requests, operation_deadline(), committing).await
    }

    pub(crate) async fn send_messages(
        &self,
        payload: Bytes,
        partitioning: PartitioningKind,
        context: Option<PartitionContext>,
    ) -> Result<Bytes, IggyError> {
        let (metadata_length, body) = payload
            .split_first_chunk()
            .ok_or(IggyError::InvalidCommand)?;
        let request = body
            .get(..u32::from_le_bytes(*metadata_length) as usize)
            .and_then(|metadata| SendMessagesHeader::decode_from(metadata).ok())
            .ok_or(IggyError::InvalidCommand)?;
        let WirePartitioning::PartitionId(partition_id) = request.partitioning else {
            return Err(IggyError::FeatureUnavailable);
        };
        let target = RequestTarget::Partition(PartitionTarget {
            stream_id: &Identifier::try_from(&request.stream_id)?,
            topic_id: &Identifier::try_from(&request.topic_id)?,
            partition_id,
            context,
        });
        let mut call = Call::new(SEND_MESSAGES_CODE, payload, target, operation_deadline());
        // Only the caller knows the key or balancing cursor and can order the batch in another partition.
        call.retry_history = partitioning == PartitioningKind::PartitionId;
        self.drive(call).await
    }

    pub(crate) async fn send_raw(
        &self,
        code: u32,
        payload: Bytes,
        context: Option<PartitionContext>,
    ) -> Result<Bytes, IggyError> {
        let (stream, topic, partition_id) = match code {
            SEND_MESSAGES_CODE => {
                return self
                    .send_messages(payload, PartitioningKind::PartitionId, context)
                    .await;
            }
            POLL_MESSAGES_CODE => {
                let request = PollMessagesRequest::decode_from(&payload)
                    .map_err(|_| IggyError::InvalidCommand)?;
                return self.poll(&request, context).await;
            }
            POLL_MESSAGES_DEFERRED_CODE => {
                let request = DeferredPollMessagesRequest::decode_from(&payload)
                    .map_err(|_| IggyError::InvalidCommand)?;
                return self
                    .poll_with_options(&request.poll, context, Some((&request).into()))
                    .await;
            }
            // Each target carries its own fence, and a zero one takes the route.
            // The driver picks the replica of a read from one.
            FETCH_MESSAGES_CODE | FETCH_MESSAGES_FROM_REPLICA_CODE => {
                let request = FetchMessagesRequest::decode_from(&payload)
                    .map_err(|_| IggyError::InvalidCommand)?;
                return self.fetch_messages(&request).await;
            }
            // A cancel names a pending request by its id, and the server answers no
            // cancel, so a new raw request could only wait for its deadline.
            CANCEL_DEFERRED_REQUEST_CODE => return Err(IggyError::InvalidCommand),
            GET_CONSUMER_OFFSET_CODE => {
                let request = GetConsumerOffsetRequest::decode_from(&payload)
                    .map_err(|_| IggyError::InvalidCommand)?;
                (
                    request.stream_id,
                    request.topic_id,
                    request.partition_id.unwrap_or(0),
                )
            }
            STORE_CONSUMER_OFFSET_CODE => {
                let request = StoreConsumerOffsetRequest::decode_from(&payload)
                    .map_err(|_| IggyError::InvalidCommand)?;
                (
                    request.stream_id,
                    request.topic_id,
                    request.partition_id.ok_or(IggyError::InvalidIdentifier)?,
                )
            }
            DELETE_CONSUMER_OFFSET_CODE => {
                let request = DeleteConsumerOffsetRequest::decode_from(&payload)
                    .map_err(|_| IggyError::InvalidCommand)?;
                (
                    request.stream_id,
                    request.topic_id,
                    request.partition_id.ok_or(IggyError::InvalidIdentifier)?,
                )
            }
            _ => return self.send(code, payload, RequestTarget::Metadata).await,
        };
        let stream_id = Identifier::try_from(&stream)?;
        let topic_id = Identifier::try_from(&topic)?;
        self.send(
            code,
            payload,
            RequestTarget::Partition(PartitionTarget {
                stream_id: &stream_id,
                topic_id: &topic_id,
                partition_id,
                context,
            }),
        )
        .await
    }

    /// Sends a non-replicated request to replica `replica_id` and returns its
    /// reply. Writes and partition reads go through the routing of their own
    /// kind: a poll, a fetch or a consumer-offset read needs
    /// the partition's primary and its incarnation, which a request to a
    /// chosen replica does not carry. The server answers no cancel, so a raw one
    /// could only wait for its deadline.
    pub(crate) async fn send_to_replica(
        &self,
        code: u32,
        payload: Bytes,
        replica_id: u8,
    ) -> Result<Bytes, IggyError> {
        self.drive(Self::replica_call(code, payload, replica_id)?)
            .await
    }

    pub(crate) async fn send_to_replica_once(
        &self,
        code: u32,
        payload: Bytes,
        replica_id: u8,
    ) -> Result<Bytes, IggyError> {
        let call = Self::replica_call(code, payload, replica_id)?;
        self.drive_with_retries(call, Attempts::Once)
            .await
            .map_err(|failure| failure.error)
            .map(|reply| reply.body)
    }

    fn replica_call(code: u32, payload: Bytes, replica_id: u8) -> Result<Call, IggyError> {
        if operation_for_code(code) != Operation::NonReplicated
            || matches!(
                code,
                POLL_MESSAGES_CODE
                    | POLL_MESSAGES_DEFERRED_CODE
                    | FETCH_MESSAGES_CODE
                    | FETCH_MESSAGES_FROM_REPLICA_CODE
                    | CANCEL_DEFERRED_REQUEST_CODE
                    | GET_CONSUMER_OFFSET_CODE
            )
        {
            return Err(IggyError::InvalidCommand);
        }
        Ok(Call::new(
            code,
            payload,
            RequestTarget::Replica(replica_id),
            operation_deadline(),
        ))
    }

    /// Sends one request and returns the body of its reply. A poll goes
    /// through [`Self::poll`], which knows whether the poll moves its consumer.
    pub(crate) async fn send(
        &self,
        code: u32,
        payload: Bytes,
        target: RequestTarget<'_>,
    ) -> Result<Bytes, IggyError> {
        debug_assert_ne!(code, POLL_MESSAGES_CODE, "a poll goes through Self::poll");
        let deadline = operation_deadline();
        self.drive(Call::new(code, payload, target, deadline)).await
    }

    /// The reply body of a `SyncConsumerGroup` and the metadata commit at
    /// which the answering replica read the assignment.
    pub(crate) async fn sync_group(&self, payload: Bytes) -> Result<(Bytes, u64), IggyError> {
        let call = Call::new(
            SYNC_CONSUMER_GROUP_CODE,
            payload,
            RequestTarget::Metadata,
            operation_deadline(),
        );
        self.drive_reply(call)
            .await
            .map(|reply| (reply.body, reply.commit))
    }

    pub(crate) fn observe_metadata_commit(&self, commit: u64) {
        self.session.observe_metadata_commit(commit);
    }

    /// Replays the retained operation `op` until it has an outcome or
    /// `deadline` passes. A proved outcome frees the lane. An operation that
    /// is no longer retained returns the outcome that a replay proved for it.
    pub(crate) async fn resolve(&self, op: u64, deadline: Instant) -> Result<(), IggyError> {
        self.replay(op, deadline)
            .await
            .map_err(|failure| failure.error)
    }

    /// [`Self::resolve`], which also tells what ended a replay that proved
    /// no outcome.
    pub(crate) async fn replay(&self, op: u64, deadline: Instant) -> Result<(), CallFailure> {
        // `resume` can refuse a replay without waiting, before `drive_with_retries` spends budget,
        // so a caller that retries at once would never yield.
        tokio::task::coop::consume_budget().await;
        let (ticket, retained) = match self.session.resume(op, deadline).await {
            Err(IggyError::OperationNotRetained(_)) => {
                return self.session.proved_outcome(op).map_err(CallFailure::from);
            }
            resumed => resumed?,
        };
        self.drive_with_retries(
            Call::resumed(ticket, retained, deadline),
            Attempts::UntilDeadline,
        )
        .await
        .map(|_| ())
    }

    /// Frees the lane of the retained operation `op`. Its outcome stays
    /// unknown.
    pub(crate) fn abandon(&self, op: u64) -> Result<(), IggyError> {
        self.session.abandon(op)
    }

    async fn drive(&self, call: Call) -> Result<Bytes, IggyError> {
        self.drive_reply(call).await.map(|reply| reply.body)
    }

    async fn drive_reply(&self, call: Call) -> Result<CallReply, IggyError> {
        self.drive_with_retries(call, Attempts::UntilDeadline)
            .await
            .map_err(|failure| failure.error)
    }

    async fn drive_with_retries(
        &self,
        mut call: Call,
        attempts: Attempts,
    ) -> Result<CallReply, CallFailure> {
        // Read before the yield, so a call never runs under a sign-in that came after it started.
        let lineage = self.session.operation_lineage().lineage();
        // A stopped connection or a blocked lane refuses the call without waiting, so a caller that
        // retries at once would never yield to the task that reconnects or frees the lane.
        tokio::task::coop::consume_budget().await;
        if call.code != iggy_binary_protocol::codes::LOGOUT_USER_CODE {
            let started = SessionEpoch {
                lineage,
                ..self.session.epoch()
            };
            return self.drive_attempts(&mut call, attempts, started).await;
        }
        let SignOut::Started(started) = self
            .session
            .begin_sign_out(lineage, || self.links.signed_out())?
        else {
            return Ok(CallReply {
                body: Bytes::new(),
                uncertain_fetch: None,
                commit: 0,
            });
        };
        let mut guard = SignOutGuard {
            driver: self,
            lineage,
            call: &mut call,
            status: SignOutStatus::Unfinished,
        };
        let result = self.drive_attempts(guard.call, attempts, started).await;
        guard.status = match &result {
            Ok(_) => SignOutStatus::Completed,
            Err(failure) if failure.error == IggyError::Unauthenticated => {
                SignOutStatus::AlreadySignedOut
            }
            Err(_) => SignOutStatus::Unfinished,
        };
        drop(guard);
        result
    }

    async fn drive_attempts(
        &self,
        call: &mut Call,
        attempts: Attempts,
        started: SessionEpoch,
    ) -> Result<CallReply, CallFailure> {
        loop {
            let next = match self.attempt(call, started).await {
                Ok(body) => {
                    let uncertain_fetch = match call.accept_fetch_reply(&body) {
                        Ok(uncertain) => uncertain,
                        Err(error) => {
                            return Err(call.end(error).into());
                        }
                    };
                    self.refresh_sign_in(call);
                    call.complete(Ok(()));
                    return Ok(CallReply {
                        body,
                        uncertain_fetch,
                        commit: call.reply_commit,
                    });
                }
                Err(next) => next,
            };
            call.settle_sent();
            match next {
                Next::Pause | Next::AwaitLink(_) | Next::Again
                    if matches!(attempts, Attempts::Once) =>
                {
                    return Err(call.expire().into());
                }
                // The caller cancelled an unsent committing call before dispatch.
                Next::Pause | Next::AwaitLink(_) | Next::Again
                    if call.committing() && !call.uncertain && committing_cancel_requested() =>
                {
                    mark_committing_cancelled();
                    return Err(call.end(IggyError::TransientNotAccepted).into());
                }
                Next::Again if Instant::now() < call.attempt_deadline() => {}
                Next::Again => {
                    return Err(call.expire().into());
                }
                Next::Pause => match call.pause(pending()).await {
                    PauseOutcome::Continue => {}
                    PauseOutcome::Expired => return Err(call.expire().into()),
                    PauseOutcome::Cancelled => {
                        return Err(call.end(IggyError::TransientNotAccepted).into());
                    }
                },
                Next::AwaitLink(ready_links) => match call.pause(link_ready(ready_links)).await {
                    PauseOutcome::Continue => {}
                    PauseOutcome::Expired => return Err(call.expire().into()),
                    PauseOutcome::Cancelled => {
                        return Err(call.end(IggyError::TransientNotAccepted).into());
                    }
                },
                Next::Fail(error) => {
                    return Err(CallFailure {
                        cause: Some(Box::new(error.clone())),
                        error: call.end(error),
                    });
                }
                Next::Committed(error) => {
                    call.uncertain = false;
                    call.complete(Err(error.clone()));
                    return Err(error.into());
                }
            }
        }
    }

    /// Applies a committed password change or rename to the stored sign-in,
    /// so a later sign-in does not replay the old credentials. Typed, raw and
    /// resolved calls all succeed here, and only the request carries the new
    /// credentials.
    fn refresh_sign_in(&self, call: &Call) {
        let Some(frame) = &call.frame else {
            return;
        };
        match call.code {
            CHANGE_PASSWORD_CODE => {
                if let Ok(request) = ChangePasswordRequest::decode_from(&frame.body)
                    && let Ok(user) = Identifier::try_from(&request.user_id)
                {
                    self.session.refresh_password_matching(
                        &user,
                        &request.current_password,
                        &request.new_password,
                    );
                }
            }
            UPDATE_RESOURCE_CODE => {
                if let Ok(UpdateResourceRequest {
                    target: ResourceTarget::User { user_id },
                    options,
                    ..
                }) = UpdateResourceRequest::decode_from(&frame.body)
                    && let Some(username) = patched_username(&options)
                    && let Ok(user) = Identifier::try_from(&user_id)
                {
                    self.session.refresh_username(&user, username);
                }
            }
            _ => {}
        }
    }

    /// One attempt of `call`, from the choice of its replica to its reply.
    /// The call started in the session epoch `started`.
    #[expect(
        clippy::too_many_lines,
        reason = "keeps the pre-dispatch cancellation select and single attempt sequence together"
    )]
    async fn attempt(&self, call: &mut Call, started: SessionEpoch) -> Result<Bytes, Next> {
        match self.stopped() {
            Some(IggyError::ClientShutdown) => return Err(Next::Fail(IggyError::ClientShutdown)),
            // The caller signed in, signed out or disconnected since the call
            // started, and only a recovery by the client continues a call.
            _ if self.session.epoch().lineage != started.lineage => {
                return Err(Next::Fail(IggyError::Unauthenticated));
            }
            Some(error) => return Err(Next::Fail(error)),
            None => {}
        }
        let cancel_unsent = call.committing() && !call.uncertain;
        if cancel_unsent && committing_cancel_requested() {
            mark_committing_cancelled();
            return Err(Next::Fail(IggyError::TransientNotAccepted));
        }
        Self::apply_store_deadline(call);
        if Instant::now() >= call.attempt_deadline() {
            return Err(Next::Again);
        }
        if call.frame.is_some() && call.fence() != Some(self.session.fence()) {
            // A replaced session can never apply the frame. An uncertain call
            // ends with its uncertainty, any other call freezes again.
            if call.uncertain {
                return Err(Next::Fail(IggyError::Unauthenticated));
            }
            call.frame = None;
        }
        let (context, ticket, hop) = tokio::select! {
            biased;
            () = committing_cancelled(), if cancel_unsent => {
                mark_committing_cancelled();
                return Err(Next::Fail(IggyError::TransientNotAccepted));
            }
            ready = async {
                if call.frame.is_none() {
                    self.wait_for_session(call, started).await?;
                }
                let route = self.route_for(call, started.lineage).await?;
                self.fence_targets(call, started.lineage).await?;
                let context = self.context(call, route.as_ref());
                // The lane comes first, so a blocked lane ends the call at once, also
                // while no link is ready.
                let mut ticket = self.ticket(call, &context).await?;
                let hop = match self.prepare_hop(call, route, &mut ticket).await {
                    Ok(hop) => hop,
                    Err(next) => {
                        call.ticket = Some(ticket);
                        return Err(next);
                    }
                };
                Ok((context, ticket, hop))
            } => ready?,
        };
        if cancel_unsent && committing_cancel_requested() {
            call.ticket = Some(ticket);
            mark_committing_cancelled();
            return Err(Next::Fail(IggyError::TransientNotAccepted));
        }
        let deadline = call.deadline;
        let fetch = call.fetch.is_some();
        let committing = call.committing();
        let is_store = call.code == STORE_CONSUMER_OFFSET_CODE;
        let watched = self.watched_route(call, &hop);
        let (frame, ticket, partition) = call.frame(ticket, context, started.lineage)?;
        let request = frame.header;
        // An unbound link closes once a request leaves it unanswered.
        let watched = partition.zip(watched).filter(|_| request.session != 0);
        // A committing request whose caller leaves gets one reply to its cancel, which settles it.
        let late = committing
            .then(|| ticket.settlement(Arc::downgrade(&hop.link)))
            .flatten()
            .map(|settlement| late_settlement(settlement, &request, fetch, Arc::clone(&hop.link)));
        let pre_dispatch_cancel = if cancel_unsent {
            PreDispatchCancel::Allow
        } else {
            PreDispatchCancel::Skip
        };
        let answered = self
            .reply_or_move(
                hop.link.send_settled(
                    frame,
                    deadline,
                    ticket.sent_flag(),
                    late,
                    pre_dispatch_cancel,
                ),
                watched,
                started.lineage,
                deadline,
                is_store,
            )
            .await;
        let sent = *ticket.sent_flag();
        let Some(result) = answered else {
            Self::apply_store_deadline(call);
            // The new primary answers the same frame from its log: with the
            // receipt of a committed op, as not committed while the op waits
            // in its pipeline, or by admitting it, since an op that the old
            // primary could still commit is in the log of the new view. The
            // old link stays, and a late reply finds no waiter.
            call.uncertain |= sent;
            return Err(Next::Again);
        };
        let result = match result {
            Ok(reply) => match self
                .reply_result(call, &hop, &request, reply, started.lineage)
                .await
            {
                ControlFlow::Break(done) => return done,
                ControlFlow::Continue(reply_result) => reply_result,
            },
            // A detached link can still belong to a live session. Its next bind
            // decides whether the frozen request can be replayed safely. A read
            // in the rack of the client keeps the refusal and goes to the
            // primary instead, without a pause of its replica.
            Err(IggyError::Unauthenticated)
                if request.session != 0
                    && hop.link.no_session_eviction()
                    && !call.reads_in_rack() =>
            {
                Err(IggyError::Disconnected)
            }
            // A StaleClient eviction removed only the binding of the link, so the
            // session goes on over a new link, as after a lost one. A read in the
            // rack of the client keeps the session error, as above.
            Err(IggyError::StaleClient) if !call.reads_in_rack() => Err(IggyError::Disconnected),
            Err(error) => {
                call.uncertain |= sent
                    && !lost_link(&error)
                    && (call.progress_poll
                        || LaneKey::of(call.code, &context, call.partition_id()).is_some());
                Err(error)
            }
        };
        self.settle(call, &hop, result, sent).await
    }

    async fn prepare_hop(
        &self,
        call: &mut Call,
        route: Option<PartitionEpochRouteResponse>,
        ticket: &mut LaneTicket,
    ) -> Result<Hop, Next> {
        let is_store = call.code == STORE_CONSUMER_OFFSET_CODE;
        if call.committing() {
            ticket
                .reserve_fetch(call.deadline)
                .await
                .map_err(Next::Fail)?;
        }
        let body_len = call
            .frame
            .as_ref()
            .map_or(call.payload.len(), |frame| frame.body.len());
        let reserved = tokio::select! {
            biased;
            () = Self::store_deadline_reached(), if is_store => {
                Self::apply_store_deadline(call);
                return Err(Next::Again);
            }
            result = ticket.reserve(call.code, body_len, call.deadline) => result,
        };
        reserved.map_err(Next::Fail)?;
        tokio::select! {
            biased;
            () = Self::store_deadline_reached(), if is_store => {
                Self::apply_store_deadline(call);
                Err(Next::Again)
            }
            result = self.hop(call, route) => result,
        }
    }

    fn apply_store_deadline(call: &mut Call) {
        if call.code == STORE_CONSUMER_OFFSET_CODE
            && let Some(store_deadline) = Self::current_store_deadline()
        {
            call.deadline = call.deadline.min(store_deadline);
        }
    }

    pub(crate) fn current_store_deadline() -> Option<Instant> {
        STORE_DEADLINE.try_with(|rx| *rx.borrow()).ok().flatten()
    }

    pub(crate) async fn store_deadline_reached() {
        let Ok(mut rx) = STORE_DEADLINE.try_with(Clone::clone) else {
            return pending().await;
        };
        let deadline = rx
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|guard| *guard);
        let Some(deadline) = deadline else {
            return pending().await;
        };
        tokio::time::sleep_until(deadline).await;
    }

    /// The route that [`Self::watch_route`] follows while `call` waits for
    /// its reply on `hop`: that of a replicated partition write that the
    /// driver routes by epoch routes.
    fn watched_route(&self, call: &Call, hop: &Hop) -> Option<PartitionEpochRouteResponse> {
        if call.fetch.is_some()
            || operation_for_code(call.code) == Operation::NonReplicated
            || self.session.uses_static_routes()
        {
            return None;
        }
        hop.route
    }

    /// The reply that `send` waits for, or `None` once [`Self::watch_route`]
    /// finds a newer primary of the partition of `watched` or a store drain
    /// deadline fires.
    async fn reply_or_move(
        &self,
        send: impl Future<Output = Result<Reply, IggyError>>,
        watched: Option<(&PartitionKey, PartitionEpochRouteResponse)>,
        lineage: u64,
        deadline: Instant,
        is_store: bool,
    ) -> Option<Result<Reply, IggyError>> {
        let has_watch = watched.is_some();
        let watch = async {
            if let Some((key, route)) = watched {
                self.watch_route(key, route, lineage, deadline).await;
            }
        };
        tokio::select! {
            result = send => Some(result),
            () = watch, if has_watch => None,
            () = Self::store_deadline_reached(), if is_store => None,
        }
    }

    /// Returns once a replica other than the primary of `route` answers a
    /// newer position of the history of `key`, which the route cache then
    /// holds. Asks every [`ROUTE_PROGRESS_INTERVAL`] and never returns while
    /// the route holds.
    async fn watch_route(
        &self,
        key: &PartitionKey,
        route: PartitionEpochRouteResponse,
        lineage: u64,
        deadline: Instant,
    ) {
        loop {
            sleep(ROUTE_PROGRESS_INTERVAL).await;
            // Boxed, so the future of every write does not carry a lookup
            // that only a late reply starts.
            if Box::pin(self.route_moved(key, route, lineage, deadline)).await {
                return;
            }
        }
    }

    /// Asks every replica other than the primary of `route` at once for the
    /// route of `key`, for at most [`ROUTE_PROGRESS_INTERVAL`], until one names
    /// a newer position that the route cache takes. A silent replica, and one
    /// that did not learn of the move yet, hides the answer of no other one.
    async fn route_moved(
        &self,
        key: &PartitionKey,
        route: PartitionEpochRouteResponse,
        lineage: u64,
        deadline: Instant,
    ) -> bool {
        let Ok(body) = GetPartitionRouteRequest::try_from(key).map(|request| request.to_bytes())
        else {
            return false;
        };
        let fence = self.session.fence();
        let answer_by = deadline.min(Instant::now() + ROUTE_PROGRESS_INTERVAL);
        let mut answers: FuturesUnordered<_> = self
            .links
            .ready_replicas()
            .into_iter()
            .filter(|replica| *replica != route.primary_replica)
            .filter_map(|replica| self.links.link(Target::Replica(replica)).ok())
            .map(|link| {
                let body = body.clone();
                async move {
                    self.read(
                        &link,
                        GET_PARTITION_EPOCH_ROUTE_CODE,
                        body,
                        lineage,
                        answer_by,
                    )
                    .await
                }
            })
            .collect();
        while let Some(answer) = answers.next().await {
            let Some(answer) = answer
                .ok()
                .and_then(|reply| PartitionEpochRouteResponse::decode_from(&reply).ok())
            else {
                continue;
            };
            if answer.incarnation != route.incarnation || position(&answer) <= position(&route) {
                continue;
            }
            let mut routes = self.routes();
            if self.session.fence() == fence
                && routes.merge_lookup(key, answer, fence, None).is_some()
            {
                self.incarnation_changes
                    .store(routes.incarnation_changes(), Ordering::Release);
                drop(routes);
                return true;
            }
            drop(routes);
        }
        false
    }

    /// The result of the reply to an attempt that started in `lineage`. `Break` ends the
    /// attempt with its value, `Continue` goes on to [`Self::settle`].
    async fn reply_result(
        &self,
        call: &mut Call,
        hop: &Hop,
        request: &RequestHeader,
        reply: Reply,
        lineage: u64,
    ) -> ControlFlow<Result<Bytes, Next>, Result<Bytes, IggyError>> {
        call.reply_view = Some(reply_view(&reply.header));
        let Ok(outcome) = decode_reply_for(request, &reply.header, reply.body) else {
            hop.link.close();
            return ControlFlow::Continue(Err(IggyError::Disconnected));
        };
        if request.operation == Operation::NonReplicated && self.session.epoch().lineage != lineage
        {
            if call.fetch.is_some()
                && let Ok(body) = &outcome.result
            {
                // Caller isolation still rejects the call, but a received
                // table proves which progress lanes can reopen.
                if let Err(error) = call.accept_fetch_reply(body) {
                    return ControlFlow::Break(Err(Next::Fail(error)));
                }
            } else {
                // Progress polls can move a cursor without a replayable receipt.
                call.uncertain |= call.committing()
                    && outcome.result.as_ref().is_err_and(fetch_error_is_uncertain);
                call.uncertain |= call.progress_poll
                    && matches!(
                        &outcome.result,
                        Ok(_) | Err(IggyError::TransientNotCommitted)
                    );
            }
            return ControlFlow::Break(Err(Next::Fail(IggyError::Unauthenticated)));
        }
        self.session.observe_metadata_reply(&reply.header);
        call.reply_commit = reply_commit(&reply.header);
        let bound = self.session.epoch().bound;
        close_if_detached(&hop.link, &outcome.result, bound);
        if outcome.committed && call.uncertain {
            self.confirm_route(call, hop);
            return ControlFlow::Break(match outcome.result {
                Ok(body) => self.signed_in(call, hop, body).await,
                Err(error) => Err(Next::Committed(error)),
            });
        }
        ControlFlow::Continue(
            if bound
                && request.operation == Operation::NonReplicated
                && !call.committing_fetch()
                && !is_sign_in(call.code)
                && !call.reads_in_rack()
                && outcome.result == Err(IggyError::Unauthenticated)
            {
                // A detached link refused the read before admission. A read in
                // the rack of the client keeps the refusal, so the primary reads
                // it without a pause of the replica.
                Err(IggyError::TransientNotAccepted)
            } else if call.uncertain
                && !matches!(
                    request.operation,
                    Operation::NonReplicated | Operation::Register | Operation::Logout
                )
                && outcome.result.is_ok()
            {
                Err(IggyError::TransientNotCommitted)
            } else {
                outcome.result
            },
        )
    }

    /// The error of a call on a client without a link or a retrying slot.
    /// Only a keepalive or a connect brings it back, so the call fails now.
    fn stopped(&self) -> Option<IggyError> {
        match self.links.state() {
            ClientState::Shutdown => Some(IggyError::ClientShutdown),
            ClientState::Disconnected => Some(IggyError::NotConnected),
            ClientState::Connecting
            | ClientState::Connected
            | ClientState::Authenticating
            | ClientState::Authenticated => None,
        }
    }

    /// A call that started with a session must not continue unbound after
    /// automatic sign-in is rejected, and no call continues in a session
    /// that the caller signed in to after the call started. A wait that
    /// reaches the deadline sent nothing, and the sign-in can still finish,
    /// so it ends with `TransientNotAccepted`.
    async fn wait_for_session(&self, call: &Call, started: SessionEpoch) -> Result<(), Next> {
        if is_sign_in(call.code) || self.session.epoch().bound {
            return Ok(());
        }
        if self.session.sign_in_blocked() {
            return Err(Next::Fail(IggyError::Unauthenticated));
        }
        let requires_session = started.bound || started.sign_in_owed;
        if self.session.sign_in_target().is_none() {
            return if requires_session || self.session.sign_in_credentials().is_some() {
                Err(Next::Fail(IggyError::Unauthenticated))
            } else {
                Ok(())
            };
        }
        if !requires_session
            && !matches!(
                self.links.state(),
                ClientState::Connecting | ClientState::Authenticating
            )
        {
            return Err(Next::Fail(IggyError::Unauthenticated));
        }
        let mut epochs = self.session.subscribe_epoch();
        let ready = epochs.wait_for(|epoch| {
            epoch.lineage != started.lineage
                || epoch.bound
                || (requires_session && !epoch.sign_in_owed)
        });
        let is_store = call.code == STORE_CONSUMER_OFFSET_CODE;
        let waited = tokio::select! {
            biased;
            () = Self::store_deadline_reached(), if is_store => {
                return Err(Next::Fail(IggyError::TransientNotAccepted));
            }
            result = timeout_at(call.deadline, ready) => result,
        };
        match waited {
            Ok(Ok(epoch)) if epoch.bound && epoch.lineage == started.lineage => Ok(()),
            // The old caller lineage ended or its automatic sign-in was refused.
            Ok(_) => Err(Next::Fail(IggyError::Unauthenticated)),
            Err(_) => Err(Next::Fail(IggyError::TransientNotAccepted)),
        }
    }

    /// The route of a partition call, `None` for any other call. A partition
    /// call looks up its route unless the cached one is usable. The lookup
    /// belongs to the call, so it runs only in the call's `lineage`.
    async fn route_for(
        &self,
        call: &mut Call,
        lineage: u64,
    ) -> Result<Option<PartitionEpochRouteResponse>, Next> {
        let Some(partition) = &call.partition else {
            return Ok(None);
        };
        let accept_idle = call.replica.is_some();
        let is_store = call.code == STORE_CONSUMER_OFFSET_CODE;
        let looked_up = tokio::select! {
            biased;
            () = Self::store_deadline_reached(), if is_store => {
                Self::apply_store_deadline(call);
                return Err(Next::Again);
            }
            result = self.route(&partition.key, lineage, call.deadline, accept_idle) => result,
        };
        match looked_up {
            Ok(route) => Ok(Some(route)),
            Err(error) => Err(call.lookup_failed(error)),
        }
    }

    /// Gives each target of a fetch without a fence the incarnation of its
    /// route, before the call freezes its first frame. Every later attempt
    /// keeps these fences.
    async fn fence_targets(&self, call: &mut Call, lineage: u64) -> Result<(), Next> {
        let (Some(partition), Some(request), None) =
            (&call.partition, &mut call.fetch, &call.frame)
        else {
            return Ok(());
        };
        let unfenced: Vec<u32> = request
            .targets
            .iter()
            .filter(|target| target.incarnation == 0)
            .map(|target| target.partition_id)
            .collect();
        if unfenced.is_empty() {
            return Ok(());
        }
        let routes = self
            .routes_of(
                &partition.key.stream_id,
                &partition.key.topic_id,
                &unfenced,
                lineage,
                (call.deadline, call.replica.is_some()),
            )
            .await;
        let routes = match routes {
            Ok(routes) => routes,
            Err(error) => return Err(call.lookup_failed(error)),
        };
        for (target, route) in request
            .targets
            .iter_mut()
            .filter(|target| target.incarnation == 0)
            .zip(routes)
        {
            target.incarnation = route.incarnation;
        }
        call.payload = request.to_bytes();
        Ok(())
    }

    /// The context that a new frame of `call` carries. Every attempt and
    /// every replay keeps the context of the first frame.
    ///
    /// For a request that [`takes_route_incarnation`], a zero context counts
    /// as none. A context without an incarnation takes the route incarnation
    /// once and keeps its owner and metadata op, which the server still
    /// checks, so a frame frozen again names the same history.
    fn context(
        &self,
        call: &mut Call,
        route: Option<&PartitionEpochRouteResponse>,
    ) -> PartitionContext {
        let fills = takes_route_incarnation(call.code);
        match (&mut call.partition, route) {
            (Some(partition), Some(route)) => {
                if fills
                    && let Some(context) = partition.context
                    && context.incarnation == 0
                {
                    partition.context = context.non_zero().map(|context| PartitionContext {
                        incarnation: route.incarnation,
                        ..context
                    });
                }
                partition.context.unwrap_or_else(|| route.context())
            }
            _ if operation_for_code(call.code) == Operation::NonReplicated => self.read_context(),
            _ => PartitionContext::default(),
        }
    }

    /// A read without a partition context waits until its replica applied
    /// the metadata that the session saw.
    fn read_context(&self) -> PartitionContext {
        PartitionContext {
            metadata_op: self.session.metadata_watermark(),
            ..PartitionContext::default()
        }
    }

    /// The lane ticket of `call`. The call enters its lane on its first
    /// attempt and keeps the ticket until it ends, unless it must freeze a
    /// fresh frame under a new partition incarnation.
    async fn ticket(
        &self,
        call: &mut Call,
        context: &PartitionContext,
    ) -> Result<LaneTicket, Next> {
        if call.frame.is_some()
            && let Some(ticket) = call.ticket.take()
        {
            return Ok(ticket);
        }
        if call.progress_poll && (call.fetch.is_some() || call.committing_poll) {
            // A ticket blocks only the progress lanes that it holds besides
            // its own, so a committing poll enters its lane as a fetch
            // target does. A fetch that commits nothing guards only the
            // stored offsets that its `Next` targets read.
            let mut partitions: Vec<_> = call.fetch.as_ref().map_or_else(
                || vec![(call.partition_id(), context.incarnation)],
                |request| {
                    request
                        .targets
                        .iter()
                        .filter(|target| {
                            request.auto_commit
                                || target.strategy.kind == WirePollingStrategy::next().kind
                        })
                        .map(|target| (target.partition_id, target.incarnation))
                        .collect()
                },
            );
            if let Some(ticket) = call.ticket.take() {
                partitions.sort_unstable();
                let expected =
                    partitions
                        .iter()
                        .map(|&(partition_id, incarnation)| LaneKey::Progress {
                            incarnation,
                            partition_id,
                        });
                if ticket.matches_lanes(None, expected) {
                    return Ok(ticket);
                }
                drop(ticket);
            }
            return self
                .session
                .enter_progress_lanes(&partitions, call.deadline)
                .await
                .map_err(Next::Fail);
        }
        let key = LaneKey::of(call.code, context, call.partition_id());
        if call.code == GET_CONSUMER_OFFSET_CODE {
            let progress = LaneKey::Progress {
                incarnation: context.incarnation,
                partition_id: call.partition_id(),
            };
            if let Some(ticket) = call.ticket.take() {
                if ticket.matches_lanes(Some(progress), []) {
                    return Ok(ticket);
                }
                drop(ticket);
            }
            return self
                .session
                .enter_progress_inspection(progress, call.deadline)
                .await
                .map_err(Next::Fail);
        }
        if call.progress_poll
            || matches!(
                call.code,
                STORE_CONSUMER_OFFSET_CODE | DELETE_CONSUMER_OFFSET_CODE
            )
        {
            return self.progress_lane_ticket(call, context, key).await;
        }
        if let Some(ticket) = call.ticket.take() {
            if ticket.matches_lanes(key, []) {
                return Ok(ticket);
            }
            drop(ticket);
        }
        self.session
            .enter_lane(key, call.deadline)
            .await
            .map_err(Next::Fail)
    }

    async fn progress_lane_ticket(
        &self,
        call: &mut Call,
        context: &PartitionContext,
        key: Option<LaneKey>,
    ) -> Result<LaneTicket, Next> {
        let progress = LaneKey::Progress {
            incarnation: context.incarnation,
            partition_id: call.partition_id(),
        };
        if let Some(ticket) = call.ticket.take() {
            if match key {
                Some(_) => ticket.matches_lanes(key, [progress]),
                None => ticket.matches_lanes(Some(progress), []),
            } {
                return Ok(ticket);
            }
            drop(ticket);
        }
        let is_store = call.code == STORE_CONSUMER_OFFSET_CODE;
        tokio::select! {
            biased;
            () = Self::store_deadline_reached(), if is_store => {
                Self::apply_store_deadline(call);
                Err(Next::Again)
            }
            result = self.session.enter_progress_lane(progress, key, call.deadline) => {
                result.map_err(Next::Fail)
            }
        }
    }

    /// The link of the next attempt: to the replica the caller chose, to the
    /// primary of the route, else to the metadata primary.
    async fn hop(
        &self,
        call: &mut Call,
        route: Option<PartitionEpochRouteResponse>,
    ) -> Result<Hop, Next> {
        if let Some(replica) = call.replica {
            return self.replica_hop(call, replica).await;
        }
        let target = route.map_or(Target::MetadataPrimary, |route| {
            Target::Replica(route.primary_replica)
        });
        let ready_links = match self.links.link_or_wait(target) {
            Ok(link) => return Ok(Hop { link, route }),
            Err(ready_links) => ready_links,
        };
        call.refusal = IggyError::TransientNotAccepted;
        match (&call.partition, route) {
            (Some(partition), Some(route)) => {
                self.routes().failed(&route, partition.key.partition_id);
                let destination = (route.primary_replica, route.configuration_epoch);
                if call.refreshed_route.is_none_or(|(last, retry_at)| {
                    last != destination || Instant::now() >= retry_at
                }) && self
                    .discover_or_reconnect(target, &ready_links, call.deadline)
                    .await?
                {
                    call.refreshed_route = Some((
                        destination,
                        Instant::now() + crate::links::RETRY_BACKOFF_MAX,
                    ));
                }
                if !self.links.has_replica(route.primary_replica) {
                    return Err(Next::Pause);
                }
            }
            _ => {
                let _: bool = self
                    .discover_or_reconnect(target, &ready_links, call.deadline)
                    .await?;
            }
        }
        Err(Next::AwaitLink(ready_links))
    }

    /// The link of the replica the caller chose. A replica without a ready
    /// link is waited for, except by a read in the rack of the client. One
    /// the roster does not name is looked up in a fresh roster once, and then
    /// refused.
    async fn replica_hop(&self, call: &mut Call, replica: u8) -> Result<Hop, Next> {
        let ready_links = match self.links.link_or_wait(Target::Replica(replica)) {
            Ok(link) => return Ok(Hop { link, route: None }),
            Err(ready_links) => ready_links,
        };
        call.refusal = IggyError::TransientNotAccepted;
        // The primary serves the read at once, so its one attempt ends here.
        if call.reads_in_rack() {
            return Err(Next::AwaitLink(ready_links));
        }
        if call.roster_read {
            return Err(if self.links.has_replica(replica) {
                Next::AwaitLink(ready_links)
            } else {
                Next::Fail(IggyError::InvalidIdentifier)
            });
        }
        call.roster_read = self
            .discover_or_reconnect(Target::Replica(replica), &ready_links, call.deadline)
            .await?;
        Err(match (call.roster_read, self.links.has_replica(replica)) {
            (true, false) => Next::Fail(IggyError::InvalidIdentifier),
            (true, true) => Next::Again,
            (false, true) => Next::AwaitLink(ready_links),
            (false, false) => Next::Pause,
        })
    }

    /// Reads the outcome of one attempt. `sent` tells that this or an
    /// earlier attempt can have taken effect.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "IggyError has hundreds of variants, and each one not named here fails the call"
    )]
    #[expect(
        clippy::too_many_lines,
        reason = "exhaustive per-error settlement table kept in one place"
    )]
    async fn settle(
        &self,
        call: &mut Call,
        hop: &Hop,
        result: Result<Bytes, IggyError>,
        sent: bool,
    ) -> Result<Bytes, Next> {
        let error = match result {
            Ok(body) => {
                self.refused_sections(call, &body);
                self.confirm_route(call, hop);
                return self.signed_in(call, hop, body).await;
            }
            Err(error) => error,
        };
        if call.committing() && !sent && !call.uncertain && committing_cancel_requested() {
            mark_committing_cancelled();
            return Err(Next::Fail(IggyError::TransientNotAccepted));
        }
        if call.committing() && sent && fetch_error_is_uncertain(&error) {
            call.uncertain = true;
            return Err(Next::Fail(error));
        }
        if call.progress_poll
            && (error == IggyError::TransientNotCommitted || (sent && lost_link(&error)))
        {
            call.uncertain = true;
            return Err(Next::Fail(IggyError::TransientNotCommitted));
        }
        let repeated = std::mem::replace(
            &mut call.not_primary,
            matches!(error, IggyError::NotPrimary),
        );
        match error {
            IggyError::TransientNotCommitted => {
                call.uncertain = true;
                Err(Next::Pause)
            }
            // The replica answered, so the refusal ends the read there rather
            // than expiring it, and the primary reads at once.
            IggyError::TransientNotAccepted if call.reads_in_rack() => Err(Next::Fail(error)),
            IggyError::TransientNotAccepted => {
                call.refusal = error;
                call.settle_sent();
                let view = call.reply_view.take();
                self.refresh(call, hop, Failure::Refused(view)).await;
                Err(Next::Pause)
            }
            // The caller chose the replica, so its refusal is the answer.
            IggyError::NotPrimary if call.replica.is_some() => Err(Next::Fail(error)),
            // The replica is the right one and can take the request later, so
            // the route stays.
            IggyError::DeferredPollCapacityExceeded | IggyError::FreeSpaceReserveReached => {
                call.refusal = error;
                Err(Next::Pause)
            }
            // The refusal does not name the moved target, so the caller regroups.
            IggyError::NotPrimary if call.fetch.is_some() => {
                self.mark_targets(call, RouteCache::may_have_moved);
                Err(Next::Fail(error))
            }
            IggyError::NotPrimary => {
                // Neither was admitted, so the deadline reports both as 58.
                call.refusal = IggyError::TransientNotAccepted;
                call.settle_sent();
                self.refresh(call, hop, Failure::NotPrimary).await;
                Err(if repeated { Next::Pause } else { Next::Again })
            }
            error if lost_link(&error) => {
                call.uncertain |= sent;
                call.refusal = IggyError::TransientNotAccepted;
                self.refresh(call, hop, Failure::LostLink).await;
                Err(Next::Pause)
            }
            // The refusal spent the request id, so the call starts a new
            // operation in the same lane.
            IggyError::LifecycleBusy if !call.uncertain => {
                call.refusal = error;
                call.frame = None;
                Err(Next::Pause)
            }
            IggyError::HistoryUnavailable => {
                self.invalidate(call, hop);
                if call.restarts_on_new_history() {
                    call.restart();
                    return Err(Next::Again);
                }
                Err(Next::Fail(error))
            }
            IggyError::ConsumerGroupPartitionNotOwned(..) => {
                self.invalidate(call, hop);
                Err(Next::Fail(error))
            }
            error if is_namespace_miss(&error) => {
                call.settle_sent();
                self.invalidate(call, hop);
                let Some(route) = hop.route else {
                    return Err(Next::Fail(error));
                };
                Self::apply_store_deadline(call);
                let primary = tokio::select! {
                    biased;
                    () = Self::store_deadline_reached(), if call.code == STORE_CONSUMER_OFFSET_CODE => {
                        return Err(Next::Fail(IggyError::TransientNotAccepted));
                    }
                    primary = self.is_metadata_primary(&hop.link, route.primary_replica, call.deadline) => primary,
                };
                if primary {
                    return Err(Next::Fail(error));
                }
                // A backup can miss metadata that the metadata primary
                // committed. It denied the frame before admission, so the
                // frame goes out again.
                call.refusal = IggyError::TransientNotAccepted;
                Err(Next::Pause)
            }
            error => Err(Next::Fail(error)),
        }
    }

    /// Binds the session of a successful sign-in to the link that carried it,
    /// at the fence that the sign-in started at.
    async fn signed_in(&self, call: &Call, hop: &Hop, body: Bytes) -> Result<Bytes, Next> {
        let Some(fence) = call.fence() else {
            return Ok(body);
        };
        match call.code {
            code if is_sign_in(code) => {
                let registered = LoginRegisterResponse::decode_from(&body)
                    .map_err(|_| Next::Fail(IggyError::InvalidFormat))?;
                let declared = call.payload.first_chunk::<4>().copied().map_or(
                    iggy_binary_protocol::IGGY_PROTOCOL_VERSION_MIN,
                    u32::from_le_bytes,
                );
                let client_id = call
                    .frame
                    .as_ref()
                    .ok_or(Next::Fail(IggyError::InvalidFormat))?
                    .header
                    .client;
                self.links
                    .bind_registered(&hop.link, fence, client_id, &registered, declared)
                    .await
                    .map_err(Next::Fail)?;
            }
            BIND_SESSION_CODE => self.links.mark_bound(&hop.link, fence),
            _ => {}
        }
        Ok(body)
    }

    /// Learns where the next attempt goes after `hop` failed one. A call to a
    /// chosen replica goes there again.
    async fn refresh(&self, call: &Call, hop: &Hop, failure: Failure) {
        if call.replica.is_some() {
            return;
        }
        if let (Some(partition), Some(route)) = (&call.partition, &hop.route) {
            let partition_id = partition.key.partition_id;
            let mut routes = self.routes();
            let fence = self.session.fence();
            if call.fence() != Some(fence) {
                return;
            }
            match failure {
                Failure::NotPrimary => routes.not_primary(route, partition_id, fence),
                Failure::Refused(view) => routes.refused(route, partition_id, view),
                Failure::LostLink => routes.failed(route, partition_id),
            }
        } else if matches!(failure, Failure::LostLink) {
            let _: bool = self.discover(call.deadline, Some(&hop.link)).await;
        } else {
            let _: bool = self.read_roster(&hop.link, call.deadline).await;
        }
    }

    /// Keeps the routes of the primary that answered `call` on `hop` usable,
    /// and, for a client with a rack, whose balanced sends read it, the route
    /// of the partition of the call a fresh hint.
    fn confirm_route(&self, call: &Call, hop: &Hop) {
        if let Some(partition) = &call.partition
            && let Some(route) = &hop.route
        {
            let now = Instant::now();
            let mut routes = self.routes();
            routes.confirm(route.primary_replica, now);
            if self.client_rack.is_some() {
                routes.confirm_partition(&partition.key, route.primary_replica, now);
            }
        }
    }

    fn invalidate(&self, call: &Call, hop: &Hop) {
        if call.fetch.is_some() {
            // A fetch refusal does not name its target.
            self.mark_targets(call, RouteCache::invalidate_partitions);
        } else if let (Some(partition), Some(route)) = (&call.partition, &hop.route) {
            self.routes().invalidate(route, partition.key.partition_id);
        }
    }

    /// Applies `mark` to the routes of every target of a fetch `call`.
    fn mark_targets(
        &self,
        call: &Call,
        mark: fn(&mut RouteCache, &Identifier, &Identifier, &[u32]),
    ) {
        let (Some(partition), Some(request)) = (&call.partition, &call.fetch) else {
            return;
        };
        let partitions: Vec<u32> = request
            .targets
            .iter()
            .map(|target| target.partition_id)
            .collect();
        mark(
            &mut self.routes(),
            &partition.key.stream_id,
            &partition.key.topic_id,
            &partitions,
        );
    }

    /// Marks the routes of refused fetch sections as [`Self::settle`] marks
    /// the route of a refused call. `NotPrimary` sections make the next
    /// readiness groups look their routes up again.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "IggyError has hundreds of variants, and a section refused with one not named \
                  here leaves its route as it is"
    )]
    fn refused_sections(&self, call: &Call, body: &[u8]) {
        let (Some(partition), Some(_)) = (&call.partition, &call.fetch) else {
            return;
        };
        let Ok(sections) = FetchMessagesSectionIterator::new(body) else {
            return;
        };
        let (stream_id, topic_id) = (&partition.key.stream_id, &partition.key.topic_id);
        let refused = sections.filter(|section| section.header.status != STATUS_OK);
        if call.replica.is_some() {
            // A replica refuses what it cannot serve fresh, and the primary
            // still serves it, so its route stays.
            let refused: Vec<u32> = refused.map(|section| section.header.partition_id).collect();
            if !refused.is_empty() {
                self.racks()
                    .pause_partitions(stream_id, topic_id, &refused, Instant::now());
            }
            return;
        }
        let mut moved = Vec::new();
        let mut invalid = Vec::new();
        for section in refused {
            let partition_id = section.header.partition_id;
            match IggyError::from_code(section.header.status) {
                IggyError::NotPrimary => moved.push(partition_id),
                IggyError::HistoryUnavailable | IggyError::ConsumerGroupPartitionNotOwned(..) => {
                    invalid.push(partition_id);
                }
                error if is_namespace_miss(&error) => invalid.push(partition_id),
                _ => {}
            }
        }
        if moved.is_empty() && invalid.is_empty() {
            return;
        }
        let mut routes = self.routes();
        routes.may_have_moved(stream_id, topic_id, &moved);
        routes.invalidate_partitions(stream_id, topic_id, &invalid);
    }

    /// The routes of `partitions` in their order, with at most
    /// [`MAX_ROUTE_LOOKUPS_IN_FLIGHT`] lookups at once. The first failed
    /// lookup in that order is the error.
    async fn routes_of(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partitions: &[u32],
        lineage: u64,
        (deadline, accept_idle): (Instant, bool),
    ) -> Result<Vec<PartitionEpochRouteResponse>, IggyError> {
        stream::iter(partitions.iter().copied())
            .map(|partition_id| {
                let key = PartitionKey {
                    stream_id: stream_id.clone(),
                    topic_id: topic_id.clone(),
                    partition_id,
                };
                async move { self.route(&key, lineage, deadline, accept_idle).await }
            })
            .buffered(MAX_ROUTE_LOOKUPS_IN_FLIGHT)
            .try_collect()
            .await
    }

    /// The route of `key`: the cached one if it is usable, else a lookup. A
    /// read that goes to a replica also takes an idle cached route, so it does
    /// not look the route up on the metadata primary while the primary of the
    /// route, which it never reads from, stays silent.
    async fn route(
        &self,
        key: &PartitionKey,
        lineage: u64,
        deadline: Instant,
        accept_idle: bool,
    ) -> Result<PartitionEpochRouteResponse, IggyError> {
        let fence = self.session.fence();
        let watermark = self.session.metadata_watermark();
        let cached = if accept_idle {
            self.routes().usable_for_replica(key, fence, watermark)
        } else {
            self.routes().usable(key, fence, watermark)
        };
        match cached {
            Some(route) => Ok(route),
            None => self.lookup(key, fence, lineage, deadline).await,
        }
    }

    /// Asks one ready replica at a time for the route of `key`, in id order.
    /// The first one is the replica that a refusal named, else the metadata
    /// primary. An answer older than the cached route goes to the next one,
    /// and so does one without an incarnation, which names no history yet. A
    /// silent replica holds up the next one for [`lookup_deadline`] only.
    /// A lookup that no replica answers usably ends with 58, which the caller
    /// retries until its deadline. A client with no ready replica, no session
    /// and no credentials cannot get a route, because the server refuses it
    /// every read and it never signs in by itself, so its lookup ends with
    /// `Unauthenticated` at once. A shut down or disconnected client without
    /// a ready replica ends with the error of its state.
    async fn lookup(
        &self,
        key: &PartitionKey,
        fence: u64,
        lineage: u64,
        deadline: Instant,
    ) -> Result<PartitionEpochRouteResponse, IggyError> {
        let body = GetPartitionRouteRequest::try_from(key)?.to_bytes();
        let (hinted, refusal) = self.routes().lookup_hint(key, fence);
        let metadata_primary = self.links.metadata_primary();
        let first = hinted.or(metadata_primary);
        let mut replicas = self.links.ready_replicas();
        if replicas.is_empty() {
            if let Some(error) = self.stopped() {
                return Err(error);
            }
            if !self.session.epoch().bound && self.session.sign_in_target().is_none() {
                return Err(IggyError::Unauthenticated);
            }
        }
        let start = first.map_or(0, |first| replicas.partition_point(|id| *id < first));
        replicas.rotate_left(start);
        let mut refusals = 0;
        let voters = replicas.len();
        for (asked, replica) in replicas.into_iter().enumerate() {
            let Ok(link) = self.links.link(Target::Replica(replica)) else {
                continue;
            };
            let answer_by = lookup_deadline(deadline, voters - asked);
            let legacy = self.session.uses_static_routes();
            let code = if legacy {
                GET_PARTITION_ROUTE_CODE
            } else {
                GET_PARTITION_EPOCH_ROUTE_CODE
            };
            let answer = self
                .read(&link, code, body.clone(), lineage, answer_by)
                .await
                .and_then(|answer| {
                    if legacy {
                        PartitionRouteResponse::decode_from(&answer)
                            .map(PartitionEpochRouteResponse::from)
                    } else {
                        PartitionEpochRouteResponse::decode_from(&answer)
                    }
                    .map_err(|_| IggyError::InvalidFormat)
                });
            match answer {
                Ok(answer) if answer.incarnation == 0 => {}
                Ok(answer) => {
                    let confirmation = refusal.filter(|_| {
                        !legacy
                            && replica == answer.primary_replica
                            && answer.metadata_op >= self.session.metadata_watermark()
                            && self
                                .links
                                .link(Target::Replica(replica))
                                .is_ok_and(|current| Arc::ptr_eq(&current, &link))
                    });
                    let mut routes = self.routes();
                    if self.session.fence() != fence {
                        return Err(IggyError::TransientNotAccepted);
                    }
                    let merged = routes.merge_lookup(key, answer, fence, confirmation);
                    self.incarnation_changes
                        .store(routes.incarnation_changes(), Ordering::Release);
                    drop(routes);
                    if let Some(route) = merged {
                        return Ok(route);
                    }
                }
                Err(IggyError::NotPrimary) => refusals += 1,
                Err(error) if retries_lookup(&error) => {}
                Err(error) if is_namespace_miss(&error) => {
                    // A backup can miss metadata that another client just created.
                    // Only the metadata primary can make this miss terminal.
                    let roster_by = lookup_deadline(deadline, voters - asked);
                    if self.is_metadata_primary(&link, replica, roster_by).await {
                        return Err(error);
                    }
                }
                Err(error) => return Err(error),
            }
        }
        if voters != 0 && refusals == voters {
            let _: bool = self.discover(deadline, None).await;
        }
        Err(IggyError::TransientNotAccepted)
    }

    async fn discover(&self, deadline: Instant, lost: Option<&Arc<Link>>) -> bool {
        let flight = {
            let mut active = self
                .discovery
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            active.upgrade().unwrap_or_else(|| {
                let flight = Arc::new(OnceCell::new());
                *active = Arc::downgrade(&flight);
                flight
            })
        };
        let read = flight.get_or_init(|| async {
            if let Ok(link) = self.links.link(Target::MetadataPrimary)
                && lost.is_none_or(|failed| !Arc::ptr_eq(failed, &link))
            {
                self.read_roster(&link, deadline).await
            } else {
                self.find_metadata_primary(deadline).await
            }
        });
        timeout_at(deadline, read).await.is_ok_and(|result| *result)
    }

    /// Whether `replica` is the metadata primary. The belief can predate a
    /// view change, so the roster read on `link` of that replica must still
    /// name it. No lookup reaches a believed metadata primary without a
    /// link, so then the roster of `replica` is read to update the belief.
    async fn is_metadata_primary(&self, link: &Arc<Link>, replica: u8, deadline: Instant) -> bool {
        let believed = self.links.metadata_primary();
        let unreachable =
            believed.is_none_or(|primary| self.links.link(Target::Replica(primary)).is_err());
        (believed == Some(replica) || unreachable)
            && self.read_roster(link, deadline).await
            && self.links.metadata_primary() == Some(replica)
    }

    /// One read on `link` in `lineage`, without a retry.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the ticket stays held until the reply is read, the same as the ticket of a call"
    )]
    async fn read(
        &self,
        link: &Link,
        code: u32,
        body: Bytes,
        lineage: u64,
        deadline: Instant,
    ) -> Result<Bytes, IggyError> {
        let mut ticket = self.session.enter_lane(None, deadline).await?;
        let frame = ticket.freeze_in(lineage, code, body, self.read_context(), None)?;
        let reply = link.send(frame, deadline, ticket.sent_flag()).await?;
        let result = read_reply(&self.session, reply);
        let bound = self.session.epoch().bound;
        close_if_detached(link, &result, bound);
        if bound && result == Err(IggyError::Unauthenticated) {
            return Err(IggyError::TransientNotAccepted);
        }
        result
    }

    async fn discover_or_reconnect(
        &self,
        target: Target,
        ready_links: &watch::Receiver<()>,
        deadline: Instant,
    ) -> Result<bool, Next> {
        let discovery = self.discover(deadline, None);
        let reconnected = async {
            let mut ready = ready_links.clone();
            loop {
                link_ready(ready).await;
                match self.links.link_or_wait(target) {
                    Ok(_) => return,
                    Err(receiver) => ready = receiver,
                }
            }
        };
        tokio::select! {
            () = reconnected => Err(Next::Again),
            refreshed = discovery => Ok(refreshed),
        }
    }

    /// Reads the roster on the ready links other than that of the metadata
    /// primary, after that link went away, until one roster names a new one.
    /// A silent replica holds up the next one for [`lookup_deadline`] only.
    /// Returns whether a read succeeded.
    async fn find_metadata_primary(&self, deadline: Instant) -> bool {
        let lost = self.links.metadata_primary();
        let mut others = self.links.ready_replicas();
        others.retain(|replica| Some(*replica) != lost);
        let count = others.len();
        let mut answered = false;
        for (asked, replica) in others.into_iter().enumerate() {
            let Ok(link) = self.links.link(Target::Replica(replica)) else {
                continue;
            };
            let answer_by = lookup_deadline(deadline, count - asked);
            answered |= self.read_roster(&link, answer_by).await;
            if self.links.metadata_primary() != lost {
                return true;
            }
        }
        answered
    }

    /// Reads the roster on `link`, so the next attempt finds the metadata
    /// primary that the roster names. Returns whether the read succeeded.
    async fn read_roster(&self, link: &Arc<Link>, deadline: Instant) -> bool {
        match timeout_at(deadline, self.links.refresh_roster(link)).await {
            Ok(Ok(())) => true,
            Ok(Err(error)) => {
                debug!("A roster read failed: {error}");
                false
            }
            Err(_) => false,
        }
    }

    fn routes(&self) -> MutexGuard<'_, RouteCache> {
        self.routes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Taken after [`Self::routes`] when a caller holds both.
    fn racks(&self) -> MutexGuard<'_, RackCache> {
        self.racks.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One call and what its attempts saw so far.
#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag is an independent fact about the call, which its attempts set one by one"
)]
struct Call {
    code: u32,
    payload: Bytes,
    partition: Option<PartitionCall>,
    /// The replica the caller chose, `None` when the driver routes the call.
    replica: Option<u8>,
    /// A call to a replica the roster did not name read the roster once.
    roster_read: bool,
    /// The primary and epoch last refreshed successfully for this call. A new destination permits another discovery.
    refreshed_route: Option<((u8, u64), Instant)>,
    started: Instant,
    deadline: Instant,
    ticket: Option<LaneTicket>,
    frame: Option<Frame>,
    /// Replaying a progress poll can advance its offset again without delivering the first result.
    progress_poll: bool,
    /// A poll that has the server store the offset of its last message.
    committing_poll: bool,
    /// An attempt of the frame can have taken effect, so the call never
    /// freezes again.
    uncertain: bool,
    /// The error at the deadline, unless an attempt can have taken effect.
    /// A call that waited for a link or a primary until then ends with 58.
    refusal: IggyError,
    retries: u32,
    /// The last attempt got `NotPrimary`. Another one in a row pauses first.
    not_primary: bool,
    /// An explicit send may retry its partition once under a new history.
    retry_history: bool,
    /// The request of a fetch. Its targets name the progress lanes and the
    /// routes of the call, and a refusal of the fetch concerns all of them.
    fetch: Option<FetchMessagesRequest>,
    /// The metadata commit that the last reply named.
    reply_commit: u64,
    /// The view that the reply of this attempt named, until a refusal
    /// takes it.
    reply_view: Option<u32>,
}

struct CallReply {
    body: Bytes,
    uncertain_fetch: Option<UncertainFetch>,
    commit: u64,
}

/// Whether a committing fetch that failed with `error` can have taken effect. The HTTP client
/// applies the same list to the error id of a deferred poll reply.
pub const fn fetch_error_is_uncertain(error: &IggyError) -> bool {
    !CommitErrorScope::Request.proves_nothing_stored(error)
}

/// Settles `settlement` with the reply to the cancel of the committing `request`. That reply can
/// come after the link left the table, so the callback holds `link`.
fn late_settlement(
    settlement: FetchSettlement,
    request: &RequestHeader,
    fetch: bool,
    link: Arc<Link>,
) -> LateReply {
    let request = *request;
    Box::new(move |reply| {
        if let Some(uncertain) = late_uncertain(&request, fetch, reply) {
            settlement.settle(uncertain);
        }
        drop(link);
    })
}

/// The targets whose outcome the reply to the cancel of a committing request leaves unknown, or
/// `None` when the reply proves nothing.
fn late_uncertain(
    request: &RequestHeader,
    fetch: bool,
    reply: Result<Reply, IggyError>,
) -> Option<Vec<u32>> {
    let reply = reply.ok()?;
    match decode_reply_for(request, &reply.header, reply.body)
        .ok()?
        .result
    {
        Err(error) if fetch_error_is_uncertain(&error) => None,
        Ok(body) if fetch => FetchMessagesSectionIterator::new(&body)
            .ok()
            .map(|sections| {
                sections
                    .filter(|section| {
                        section.header.status != STATUS_OK
                            && fetch_section_is_uncertain(&IggyError::from_code(
                                section.header.status,
                            ))
                    })
                    .map(|section| section.header.partition_id)
                    .collect()
            }),
        Ok(_) | Err(_) => Some(Vec::new()),
    }
}

const fn fetch_section_is_uncertain(error: &IggyError) -> bool {
    !CommitErrorScope::Section.proves_nothing_stored(error)
}

/// How a call ended without a reply.
#[derive(Debug)]
pub struct CallFailure {
    /// The error of the call, which is its uncertainty once it can have taken effect.
    pub(crate) error: IggyError,
    /// What ended the call before its deadline.
    cause: Option<Box<IggyError>>,
}

impl CallFailure {
    /// The refusal that a later replay of the same request meets again. One of a batch out of the
    /// sequence of its producer, `ProducerSequenceOutOfOrder` or `ProducerUnknown`, can end once
    /// the batch before it arrived.
    pub(crate) fn refusal(&self) -> Option<&IggyError> {
        self.cause.as_deref().filter(|cause| {
            !matches!(
                cause,
                IggyError::TransientNotAccepted
                    | IggyError::TransientNotCommitted
                    | IggyError::NotPrimary
                    | IggyError::Unauthenticated
                    | IggyError::StaleClient
            ) && !lost_link(cause)
        })
    }
}

impl From<IggyError> for CallFailure {
    fn from(error: IggyError) -> Self {
        Self { error, cause: None }
    }
}

struct UncertainFetch {
    operation_id: u64,
    partitions: Vec<u32>,
}

struct PartitionCall {
    key: PartitionKey,
    /// The context of the poll reply that the call continues. `None` takes
    /// the context of the route. [`OperationDriver::context`] fills an
    /// incarnation 0 here at the first attempt.
    context: Option<PartitionContext>,
}

/// The replica of one attempt.
struct Hop {
    link: Arc<Link>,
    /// The route that chose the replica, `None` for the metadata primary.
    route: Option<PartitionEpochRouteResponse>,
}

/// Cancellation discards only the session owned by this explicit attempt.
pub struct ExplicitSignIn<'a> {
    driver: &'a OperationDriver,
    lineage: BinaryOperationLineage,
    complete: bool,
}

impl ExplicitSignIn<'_> {
    pub(crate) const fn lineage(&self) -> BinaryOperationLineage {
        self.lineage
    }

    pub(crate) fn complete(mut self) {
        self.complete = true;
    }
}

impl Drop for ExplicitSignIn<'_> {
    fn drop(&mut self) {
        if !self.complete {
            self.driver
                .session
                .fail_sign_in(self.lineage.lineage(), || self.driver.links.disconnect());
        }
    }
}

/// Keeps `signing_out` active while a `LogoutUser` request is in flight and
/// ends the session without an owed sign-in if its outcome stays unknown.
struct SignOutGuard<'a> {
    driver: &'a OperationDriver,
    lineage: u64,
    call: &'a mut Call,
    status: SignOutStatus,
}

enum SignOutStatus {
    Unfinished,
    Completed,
    AlreadySignedOut,
}

impl Drop for SignOutGuard<'_> {
    fn drop(&mut self) {
        if matches!(self.status, SignOutStatus::Completed) {
            return;
        }
        let reset = matches!(self.status, SignOutStatus::AlreadySignedOut)
            || self.call.uncertain
            || self
                .call
                .ticket
                .as_mut()
                .is_some_and(|ticket| *ticket.sent_flag());
        self.driver.session.end_sign_out(self.lineage, reset, || {
            self.driver.links.signed_out();
            self.driver.links.disconnect();
        });
    }
}

#[derive(Clone, Copy)]
enum Attempts {
    Once,
    UntilDeadline,
}

/// What a call does after an attempt that did not end it.
enum Next {
    Again,
    Pause,
    /// No link serves the target yet. The pause also ends once a link starts to serve.
    AwaitLink(watch::Receiver<()>),
    Fail(IggyError),
    Committed(IggyError),
}

/// How a retry pause ended.
enum PauseOutcome {
    Continue,
    Expired,
    Cancelled,
}

/// How an attempt failed before a definitive outcome.
enum Failure {
    /// Refused with `TransientNotAccepted` in the view the reply named.
    Refused(Option<u32>),
    NotPrimary,
    LostLink,
}

impl Call {
    /// A read on the replica in the rack of the client. It never waits for
    /// that replica, and it leaves a session refusal for its caller, which
    /// reads from the primary instead.
    const fn reads_in_rack(&self) -> bool {
        self.code == FETCH_MESSAGES_FROM_REPLICA_CODE
    }

    fn committing_fetch(&self) -> bool {
        self.fetch
            .as_ref()
            .is_some_and(|request| request.auto_commit)
    }

    /// The server can store a consumer offset after the client loses the
    /// reply, so an unknown outcome blocks the progress lanes of the call
    /// until an abandon.
    fn committing(&self) -> bool {
        self.committing_poll || self.committing_fetch()
    }

    /// Validate the table while the progress gates still belong to the call.
    /// Records remain opaque so a decode failure keeps the normal rewind path.
    fn accept_fetch_reply(&mut self, body: &Bytes) -> Result<Option<UncertainFetch>, IggyError> {
        let Some(request) = &self.fetch else {
            return Ok(None);
        };
        let sections = FetchMessagesSectionIterator::new(body).map_err(|_| {
            self.uncertain |= request.auto_commit;
            IggyError::InvalidFormat
        })?;
        let mut targets: Vec<u32> = request
            .targets
            .iter()
            .map(|target| target.partition_id)
            .collect();
        targets.sort_unstable();
        let mut seen = vec![false; targets.len()];
        let mut uncertain = Vec::new();
        let mut messages = 0_u64;
        for section in sections {
            let partition_id = section.header.partition_id;
            messages += u64::from(section.header.messages_count);
            let first_of_target = targets
                .binary_search(&partition_id)
                .is_ok_and(|target| !std::mem::replace(&mut seen[target], true));
            if !first_of_target || messages > u64::from(request.count) {
                self.uncertain |= request.auto_commit;
                return Err(IggyError::InvalidFormat);
            }
            if request.auto_commit
                && section.header.status != STATUS_OK
                && fetch_section_is_uncertain(&IggyError::from_code(section.header.status))
            {
                uncertain.push(partition_id);
            }
        }
        if uncertain.is_empty() {
            return Ok(None);
        }
        let mut ticket = self.ticket.take().ok_or(IggyError::InvalidConfiguration)?;
        let operation_id = ticket
            .retain_fetch_targets(uncertain.clone())
            .ok_or(IggyError::InvalidConfiguration)?;
        drop(ticket);
        Ok(Some(UncertainFetch {
            operation_id,
            partitions: uncertain,
        }))
    }

    fn new(code: u32, payload: Bytes, target: RequestTarget<'_>, deadline: Instant) -> Self {
        let (partition, replica) = match target {
            RequestTarget::Metadata => (None, None),
            RequestTarget::Partition(target) => (
                Some(PartitionCall {
                    key: PartitionKey::from(&target),
                    context: target.context,
                }),
                None,
            ),
            RequestTarget::Replica(replica) => (None, Some(replica)),
        };
        Self {
            code,
            payload,
            partition,
            replica,
            roster_read: false,
            refreshed_route: None,
            started: Instant::now(),
            deadline,
            ticket: None,
            frame: None,
            progress_poll: false,
            committing_poll: false,
            uncertain: false,
            refusal: IggyError::TransientNotAccepted,
            retries: 0,
            not_primary: false,
            retry_history: code == SEND_MESSAGES_CODE,
            fetch: None,
            reply_commit: 0,
            reply_view: None,
        }
    }

    /// A replay of a retained operation, uncertain from its first attempt.
    fn resumed(ticket: LaneTicket, retained: RetainedOperation, deadline: Instant) -> Self {
        let RetainedOperation {
            code,
            frame,
            partition,
            ..
        } = retained;
        Self {
            partition: partition.map(|key| PartitionCall { key, context: None }),
            ticket: Some(ticket),
            frame: Some(frame),
            uncertain: true,
            ..Self::new(code, Bytes::new(), RequestTarget::Metadata, deadline)
        }
    }

    /// The fence of the frame, if the call froze one.
    fn fence(&self) -> Option<u64> {
        self.ticket.as_ref().map(LaneTicket::fence)
    }

    fn partition_id(&self) -> u32 {
        self.partition
            .as_ref()
            .map_or(0, |partition| partition.key.partition_id)
    }

    /// The frame of the call, its ticket and the partition of a partition
    /// call. The call freezes again only after it started over, and only in
    /// the `lineage` that it started in.
    fn frame(
        &mut self,
        ticket: LaneTicket,
        context: PartitionContext,
        lineage: u64,
    ) -> Result<(Frame, &mut LaneTicket, Option<&PartitionKey>), Next> {
        let payload = self.deferred_payload();
        let ticket = self.ticket.insert(ticket);
        let payload = payload.map_err(|error| {
            Next::Fail(if error == IggyError::TransientNotAccepted {
                self.refusal.clone()
            } else {
                error
            })
        })?;
        let mut frame = if let Some(frame) = &self.frame {
            if !ticket.revalidate(lineage).map_err(Next::Fail)? {
                return Err(Next::Again);
            }
            frame.clone()
        } else {
            let partition = self
                .partition
                .as_ref()
                .map(|partition| partition.key.clone());
            let frame = ticket
                .freeze_in(lineage, self.code, self.payload.clone(), context, partition)
                .map_err(Next::Fail)?;
            self.frame = Some(frame.clone());
            frame
        };
        if let Some(payload) = payload {
            // Non-replicated reads have no replay receipt; their budgets can shrink
            // without changing the request identity used to match replies.
            frame.body = payload;
        }
        let partition = self.partition.as_ref().map(|partition| &partition.key);
        Ok((frame, ticket, partition))
    }

    fn deferred_payload(&self) -> Result<Option<Bytes>, IggyError> {
        let remaining = |requested_wait_us: u64, requested_timeout_us: u64| {
            let now = Instant::now();
            let mut options = DeferredPollOptions {
                max_wait: requested_wait_us.into(),
                request_timeout: requested_timeout_us.into(),
                ..DeferredPollOptions::default()
            }
            .remaining(now.saturating_duration_since(self.started))?;
            options.request_timeout = options
                .request_timeout
                .get_duration()
                .min(self.deadline.saturating_duration_since(now))
                .into();
            let request_timeout_us = options.request_timeout.as_micros();
            if request_timeout_us == 0 {
                return Err(IggyError::TransientNotAccepted);
            }
            let wait_us = options
                .max_wait
                .as_micros()
                .min(request_timeout_us.saturating_sub(MIN_DEFERRED_POLL_REPLY_MARGIN_US));
            Ok((wait_us, request_timeout_us))
        };
        match self.code {
            POLL_MESSAGES_DEFERRED_CODE => {
                let mut request = DeferredPollMessagesRequest::decode_from(&self.payload)
                    .map_err(|_| IggyError::InvalidCommand)?;
                (request.wait_us, request.request_timeout_us) =
                    remaining(request.wait_us, request.request_timeout_us)?;
                Ok(Some(request.to_bytes()))
            }
            FETCH_MESSAGES_CODE | FETCH_MESSAGES_FROM_REPLICA_CODE => {
                let mut request = self.fetch.clone().ok_or(IggyError::InvalidCommand)?;
                (request.wait_us, request.request_timeout_us) =
                    remaining(request.wait_us, request.request_timeout_us)?;
                // A fetch needs the reply margin also without a wait.
                if request.request_timeout_us < MIN_DEFERRED_POLL_REPLY_MARGIN_US {
                    return Err(IggyError::TransientNotAccepted);
                }
                Ok(Some(request.to_bytes()))
            }
            _ => Ok(None),
        }
    }

    /// Whether a send that got `HistoryUnavailable` starts over under the
    /// next route. Only a send without a captured context starts over, and
    /// only once.
    fn restarts_on_new_history(&self) -> bool {
        self.retry_history
            && self
                .partition
                .as_ref()
                .is_some_and(|partition| partition.context.is_none())
            && !self.uncertain
    }

    /// Starts the call over as a new operation, in the lane of the next
    /// route.
    fn restart(&mut self) {
        if let Some(ticket) = self.ticket.take() {
            ticket.complete();
        }
        self.frame = None;
        self.retry_history = false;
    }

    /// Between attempts, the ticket counts the frame as sent only while an
    /// attempt can have taken effect. So a call dropped during a pause
    /// retains only such a frame.
    const fn settle_sent(&mut self) {
        let uncertain = self.uncertain;
        if let Some(ticket) = &mut self.ticket {
            *ticket.sent_flag() = uncertain;
        }
    }

    /// The next step after a route lookup of the call failed with `error`.
    fn lookup_failed(&mut self, error: IggyError) -> Next {
        if retries_lookup(&error) {
            self.refusal = IggyError::TransientNotAccepted;
            Next::Pause
        } else {
            Next::Fail(error)
        }
    }

    /// Fetches and deferred-poll retries leave time for the reply. The resend after a first
    /// `NotPrimary` is a retry too, although it does not pause.
    fn attempt_deadline(&self) -> Instant {
        if matches!(
            self.code,
            FETCH_MESSAGES_CODE | FETCH_MESSAGES_FROM_REPLICA_CODE
        ) || (self.code == POLL_MESSAGES_DEFERRED_CODE && (self.retries > 0 || self.not_primary))
        {
            self.deadline
                .checked_sub(Duration::from_micros(MIN_DEFERRED_POLL_REPLY_MARGIN_US))
                .unwrap_or(self.started)
        } else {
            self.deadline
        }
    }

    /// Sleeps before the next attempt, or less once `wake` resolves. Ends the
    /// pause if the attempt cannot start before the deadline, or if the caller
    /// of an unsent committing call cancels it.
    async fn pause(&mut self, wake: impl Future<Output = ()>) -> PauseOutcome {
        let retry = self.retries;
        self.retries = retry.saturating_add(1);
        let deadline = self.attempt_deadline();
        let cancel_unsent = self.committing() && !self.uncertain;
        let is_store = self.code == STORE_CONSUMER_OFFSET_CODE;
        tokio::select! {
            biased;
            // Cancel is checked first so no attempt starts after it.
            () = committing_cancelled(), if cancel_unsent => {
                mark_committing_cancelled();
                PauseOutcome::Cancelled
            }
            () = OperationDriver::store_deadline_reached(), if is_store => PauseOutcome::Expired,
            resumed = pause_before_retry(retry, deadline, rand::random()) => {
                if resumed {
                    PauseOutcome::Continue
                } else {
                    PauseOutcome::Expired
                }
            }
            () = wake => {
                if Instant::now() < deadline {
                    PauseOutcome::Continue
                } else {
                    PauseOutcome::Expired
                }
            }
        }
    }

    /// Ends the call with the outcome that it proved.
    fn complete(&mut self, outcome: Result<(), IggyError>) {
        if let Some(ticket) = self.ticket.take() {
            ticket.prove(outcome);
        }
    }

    /// Ends the call with `error`. A call that can have taken effect ends
    /// with its uncertainty instead.
    fn end(&mut self, error: IggyError) -> IggyError {
        match self.ticket.take() {
            Some(ticket) if self.uncertain => ticket.retain(),
            Some(ticket) => {
                ticket.complete();
                error
            }
            None => error,
        }
    }

    /// Ends the call at its deadline with its last refusal. A sign-in that no
    /// primary answered was not accepted, also after it was sent.
    fn expire(&mut self) -> IggyError {
        let refusal = std::mem::replace(&mut self.refusal, IggyError::TransientNotAccepted);
        if is_sign_in(self.code) {
            self.uncertain = false;
        }
        self.end(refusal)
    }
}

/// The new username a user patch sets, if it sets one.
fn patched_username(options: &WireOptions) -> Option<&str> {
    let key = <&str>::from(OptionKey::Username).as_bytes();
    options
        .into_iter()
        .find(|entry| entry.key == key && entry.value_kind.0 == HeaderKind::String.as_code())
        .and_then(|entry| std::str::from_utf8(entry.value).ok())
}

/// When a route or roster lookup gives up on a replica with `replicas` left to ask, this
/// one included. Each gets an equal share of the time to `deadline`, at most
/// [`ROUTE_PROGRESS_INTERVAL`], and the last one gets the rest.
fn lookup_deadline(deadline: Instant, replicas: usize) -> Instant {
    let replicas = u32::try_from(replicas).unwrap_or(u32::MAX);
    if replicas <= 1 {
        return deadline;
    }
    let now = Instant::now();
    let share = deadline.saturating_duration_since(now) / replicas;
    now + share.min(ROUTE_PROGRESS_INTERVAL)
}

const fn is_sign_in(code: u32) -> bool {
    matches!(code, LOGIN_REGISTER_CODE | LOGIN_REGISTER_WITH_PAT_CODE)
}

/// Where `route` stands in its history: routes of one history order by
/// configuration epoch, then by view.
const fn position(route: &PartitionEpochRouteResponse) -> (u64, u32) {
    (route.configuration_epoch, route.view)
}

/// Whether a context without an incarnation takes the route incarnation in
/// a request of `code`: a poll, an offset write or an offset lookup. The
/// server refuses incarnation 0 in their header. A fetch names a history per
/// target instead, and a send keeps the context of its caller.
const fn takes_route_incarnation(code: u32) -> bool {
    matches!(
        code,
        POLL_MESSAGES_CODE
            | POLL_MESSAGES_DEFERRED_CODE
            | GET_CONSUMER_OFFSET_CODE
            | STORE_CONSUMER_OFFSET_CODE
            | DELETE_CONSUMER_OFFSET_CODE
    )
}

/// Whether another replica, or the same one later, can answer a lookup that
/// failed with `error`.
const fn retries_lookup(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::TransientNotAccepted | IggyError::NotPrimary
    ) || lost_link(error)
}

/// Lowers the byte limits of `request` until its whole reply fits in
/// `limit`, the largest reply body that a link reads. A link fails on a
/// larger reply, so the server must not fill more.
fn fit_fetch_reply(request: &mut FetchMessagesRequest, limit: usize) -> Result<(), IggyError> {
    let records = limit
        .checked_sub(FetchMessagesResponse::head_size(request.targets.len()))
        .filter(|records| *records >= MIN_DEFERRED_POLL_MAX_BYTES)
        .ok_or(IggyError::InvalidSizeBytes)?;
    request.max_bytes = request
        .max_bytes
        .min(u32::try_from(records).unwrap_or(u32::MAX));
    for target in &mut request.targets {
        target.max_bytes = target.max_bytes.min(request.max_bytes);
    }
    Ok(())
}

/// Whether `error` tells that the metadata of the replica has no such
/// stream, topic or partition.
const fn is_namespace_miss(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::StreamIdNotFound(_)
            | IggyError::StreamNameNotFound(_)
            | IggyError::TopicIdNotFound(_, _)
            | IggyError::TopicNameNotFound(_, _)
            | IggyError::PartitionNotFound(_, _, _)
    )
}

/// State transfer can detach a link while its session remains live.
/// Rebinding distinguishes that case from an ended session that needs sign-in.
fn close_if_detached(link: &Link, result: &Result<Bytes, IggyError>, bound: bool) {
    if matches!(result, Err(IggyError::StaleClient))
        || (bound && matches!(result, Err(IggyError::Unauthenticated)))
    {
        link.close();
    }
}

/// Resolves once a link starts to serve requests after `ready_links` was taken.
async fn link_ready(mut ready_links: watch::Receiver<()>) {
    if ready_links.changed().await.is_err() {
        // The links closed, so only the backoff ends the pause.
        pending::<()>().await;
    }
}

#[cfg(test)]
mod tests;
