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
    BoundSession, IggyMetadata, MetadataSubmitError, StreamsFrontend, build_logout_request_message,
    build_partition_completion_request_message, build_prepare_message,
    build_register_request_message, resolve_replication_factor, static_roster_mask,
    unreplayable_secret_refusal, validate_partitions_limit,
};
use crate::impls::metadata::MetadataCutSeal;
use crate::impls::metadata::placement_admission::{changes_placement, has_pending};
use crate::stm::StateMachine;
use crate::stm::cluster::{BootstrapPhase, NodeBinding};
use crate::stm::consumer_group::CompleteConsumerGroupRevocationRequest;
use crate::stm::shadow::ShadowTopicRequest;
use crate::stm::store_duties::new_duty_holder;
use crate::stm::stream::TruncatePartitionRequest;
use crate::stm::user::{DeletePersonalAccessTokenRequest, Users};
use consensus::Sequencer;
use consensus::{
    Canceled, Consensus, EXPIRED_SESSION_REQUEST_ID, EvictionContext, Pipeline, PipelineEntry,
    PreflightOutcome, Project, RESERVED_CLIENT_ID, VsrConsensus, apply_preflight_consensus_plane,
    build_eviction_message, build_result_rejection_reply, is_applied_settled_primary,
    is_caught_up_primary, is_settled_primary, register_preflight, request_preflight,
};
use iggy_binary_protocol::requests::cluster::BindClusterNodeRequest;
use iggy_binary_protocol::requests::cluster::{
    ReportClusterTransitionRequest, WirePlacementStep, WireStoreDuty,
};
use iggy_binary_protocol::requests::streams::RewrapStreamKeysRequest;
use iggy_binary_protocol::requests::system::{FinalizeSessionRequest, RetirementDebt};
use iggy_binary_protocol::requests::topics::CreateTopicWithAssignmentsRequest as PersistedCreateTopicRequest;
use iggy_binary_protocol::requests::users::CreateUserRequest;
use iggy_binary_protocol::requests::users::login_register::{CredentialProof, RegisterRequest};
use iggy_binary_protocol::{
    GenericHeader, Operation, PrepareHeader, ReplyHeader, RoutedRequestHeader, WireEncode, WireName,
};
use iggy_common::wire_conversions::{resource_options_from_wire, resource_options_to_wire};
use iggy_common::{
    IggyError, OptionsProvenance, OptionsScope, StorageIncarnation, UserId, derived_defaults,
    drop_options_fixed_by_type,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::{ClientKind, MessageBus};
use server_common::Message;
use server_common::iobuf::Owned;
use std::mem::size_of;
use tracing::debug;

impl<B, J, S, M, SB> IggyMetadata<VsrConsensus<B>, J, S, M, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
    J: JournalHandle,
    J::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: StreamsFrontend
        + StateMachine<
            Input = Message<PrepareHeader>,
            Output = crate::stm::result::ApplyReply,
            Error = iggy_common::IggyError,
        >,
{
    /// Register a new identity or resolve a matching login retry to its original session.
    ///
    /// A primary behind its committed frontier queues the request and checks
    /// ownership and capacity after catch-up.
    ///
    /// # Errors
    /// Returns a terminal ownership conflict or a transient admission failure.
    ///
    /// # Panics
    /// If called with client zero or outside the metadata consensus shard.
    #[expect(
        clippy::expect_used,
        reason = "only shard 0 routes here, and shard 0 always owns the metadata consensus. A \
                  register is a client operation, so its prepare projection cannot fail"
    )]
    #[expect(
        clippy::panic,
        reason = "wire validation rejects client 0, so a caller that passes it has a bug"
    )]
    pub async fn submit_register_in_process(
        &self,
        client_id: u128,
        user_id: u32,
        registration: RegisterRequest,
    ) -> Result<BoundSession, MetadataSubmitError> {
        match ClientKind::of(client_id) {
            ClientKind::External => {}
            ClientKind::Reserved => panic!("client_id 0 is reserved for internal use"),
            ClientKind::Completion | ClientKind::Shared => {
                return Err(MetadataSubmitError::Unauthenticated);
            }
        }

        let consensus = self
            .consensus
            .as_ref()
            .expect("registration only exists on the metadata shard");
        if !(consensus.is_primary() && consensus.is_normal() && !consensus.is_transferring()) {
            return Err(MetadataSubmitError::NotPrimary);
        }
        if !is_settled_primary(consensus) {
            return Err(MetadataSubmitError::NotCaughtUp);
        }
        let refusal = |error| {
            if matches!(
                error,
                MetadataSubmitError::Unauthenticated
                    | MetadataSubmitError::ClientIdOwnedByAnotherUser
            ) && (!consensus.has_quorum_lease()
                || consensus.has_observed_newer_view()
                || consensus.is_transferring())
            {
                MetadataSubmitError::NotCaughtUp
            } else {
                error
            }
        };
        if is_caught_up_primary(consensus) {
            if !self.accepts_registration_proof(
                user_id,
                &registration.credential,
                consensus.clock_realtime_micros(),
            ) {
                return Err(refusal(MetadataSubmitError::Unauthenticated));
            }
            let table = self.client_table.borrow();
            match table.registered_session(
                client_id,
                user_id,
                registration.bind_verifier,
                registration.credential.token_id,
            ) {
                Ok(Some(epoch)) => {
                    return Ok(BoundSession {
                        epoch,
                        watermark: table.get_watermark(client_id).unwrap_or(0),
                    });
                }
                Err(_) => return Err(refusal(MetadataSubmitError::ClientIdOwnedByAnotherUser)),
                Ok(None) => {}
            }
            if !consensus.has_retry_capacity(&table, client_id) {
                return Err(MetadataSubmitError::PipelineFull);
            }
        }
        if consensus.pipeline_has_message_from_client(client_id) {
            return Err(MetadataSubmitError::InProgress);
        }
        let request = build_register_request_message(consensus, client_id, user_id, registration);
        let outcome = if !is_caught_up_primary(consensus)
            || consensus.pipeline_is_full()
            || self.metadata_cut_seal(consensus).is_some()
        {
            let (entry, receiver) = consensus::RequestEntry::with_subscriber(request);
            if consensus.push_queued_request(entry).is_err() {
                return Err(MetadataSubmitError::PipelineFull);
            }
            receiver.await
        } else {
            let prepare = self
                .prepare_request(request)
                .expect("Register is a client-allowed operation");
            self.dispatch_prepare_and_await(consensus, prepare).await
        };
        if outcome.is_ok_and(|reply| {
            iggy_binary_protocol::result_code(reply.body())
                == Some(IggyError::Unauthenticated.as_code())
        }) {
            return Err(MetadataSubmitError::Unauthenticated);
        }
        self.bound_session(
            client_id,
            user_id,
            registration,
            consensus.clock_realtime_micros(),
        )
        .map_err(refusal)
    }

    pub(super) fn accepts_registration_proof(
        &self,
        user_id: u32,
        credential: &CredentialProof,
        now_micros: u64,
    ) -> bool {
        self.mux_stm.users().read(|users| {
            users.accepts_credential_at(
                user_id,
                credential,
                iggy_common::IggyTimestamp::from(now_micros),
            )
        })
    }

    pub(super) fn bound_session(
        &self,
        client_id: u128,
        user_id: u32,
        registration: RegisterRequest,
        now_micros: u64,
    ) -> Result<BoundSession, MetadataSubmitError> {
        if !self.accepts_registration_proof(user_id, &registration.credential, now_micros) {
            return Err(MetadataSubmitError::Unauthenticated);
        }
        let table = self.client_table.borrow();
        let epoch = table
            .registered_session(
                client_id,
                user_id,
                registration.bind_verifier,
                registration.credential.token_id,
            )
            .map_err(|_| MetadataSubmitError::ClientIdOwnedByAnotherUser)?
            .ok_or(MetadataSubmitError::Canceled)?;
        Ok(BoundSession {
            epoch,
            watermark: table.get_watermark(client_id).unwrap_or(0),
        })
    }

    pub(super) fn fence_lifecycle_preflight(
        &self,
        outcome: PreflightOutcome,
        request: &Message<RoutedRequestHeader>,
    ) -> PreflightOutcome {
        if let PreflightOutcome::Replay(reply) = &outcome
            && let Some(bytes) = reply.as_slice().get(..size_of::<ReplyHeader>())
            && let Ok(header) = bytemuck::checked::try_from_bytes::<ReplyHeader>(bytes)
            && self.mux_stm.streams().lifecycle_reply_pending(
                header.op,
                request.header().operation,
                request.body(),
            )
        {
            return PreflightOutcome::NotReady;
        }
        if matches!(outcome, PreflightOutcome::Dispatch)
            && self
                .mux_stm
                .streams()
                .request_lifecycle_blocked(request.header().operation, request.body())
        {
            return PreflightOutcome::Reject(IggyError::TransientNotAccepted.as_code());
        }
        outcome
    }
    /// Run the admission preflight of a client request on the primary: a
    /// register goes through the register gate, every other request through
    /// the dedup and session check. The outcome (dedup, eviction send, cached
    /// reply replay) is applied on the consensus plane. Returns whether the
    /// request may be prepared. `on_request` calls it on arrival, and
    /// `drain_request_queue_into_prepares` again when it promotes a queued
    /// request.
    pub(super) async fn preflight_request(
        &self,
        consensus: &VsrConsensus<B>,
        message: &Message<RoutedRequestHeader>,
    ) -> bool {
        let client_id = message.header().client;
        let session = message.header().session;
        let request = message.header().request;
        let request_checksum = message.header().request_checksum;
        let operation = message.header().operation;
        let user_id = message.header().user_id;
        let outcome = if operation == Operation::Register {
            register_preflight(
                consensus,
                &self.client_table,
                client_id,
                user_id,
                message.body(),
                request_checksum,
                |credential| {
                    self.accepts_registration_proof(
                        user_id,
                        credential,
                        consensus.clock_realtime_micros(),
                    )
                },
            )
        } else {
            request_preflight(
                consensus,
                &self.client_table,
                client_id,
                session,
                request,
                operation,
            )
        };
        apply_preflight_consensus_plane(
            consensus,
            self.fence_lifecycle_preflight(outcome, message),
            client_id,
        )
        .await
    }

    /// Turn a non-`Dispatch` [`PreflightOutcome`] into the answer the home
    /// shard writes to the originating socket, or `None` to dispatch.
    ///
    /// Shard 0 cannot route by the VSR consensus `client_id` (its top bits are
    /// random, not home-shard routing bits), so the frame is returned to the
    /// home shard rather than sent from here;
    /// `handle_client_request` writes it by transport id, exactly like a fresh
    /// commit.
    pub(super) fn answer_preflight(
        consensus: &VsrConsensus<B>,
        users: &Users,
        request: &Message<RoutedRequestHeader>,
        outcome: PreflightOutcome,
    ) -> Option<Result<Message<GenericHeader>, MetadataSubmitError>> {
        let request_header = request.header();
        let client_id = request_header.client;
        match outcome {
            PreflightOutcome::Dispatch => None,
            PreflightOutcome::Replay(reply) => {
                if let Some(refusal) = unreplayable_secret_refusal(request, &reply, users) {
                    return Some(Ok(refusal));
                }
                let owned =
                    Owned::<{ server_common::MESSAGE_ALIGN }>::copy_from_slice(reply.as_slice());
                Some(
                    Message::<GenericHeader>::try_from(owned)
                        .map_err(|_| MetadataSubmitError::Canceled),
                )
            }
            PreflightOutcome::Evict(reason) => {
                let ctx = EvictionContext::from_consensus(consensus);
                Some(Ok(
                    build_eviction_message(ctx, client_id, reason).into_generic()
                ))
            }
            // In-flight prepare from this client: replaying the same request_id
            // is absorbed until the original commits, then served from cache.
            PreflightOutcome::NotReady => Some(Ok(build_result_rejection_reply(
                request_header,
                consensus.commit_max(),
                IggyError::TransientNotCommitted.as_code(),
            )
            .into_generic())),
            // Terminal refusal with a correlated reply so the SDK surfaces the
            // typed error instead of blocking until its read timeout.
            PreflightOutcome::Reject(code) => Some(Ok(build_result_rejection_reply(
                request_header,
                consensus.commit_max(),
                code,
            )
            .into_generic())),
        }
    }

    /// Submit `Logout` from in-process, await commit.
    ///
    /// # Returns
    /// Commit op for the logout. If the client session is already absent, this
    /// is idempotent and returns the current metadata commit.
    ///
    /// # Errors
    /// Returns a consensus submission error when this node cannot accept the
    /// logout prepare, the metadata pipeline is saturated, or the pending
    /// request is canceled before commit. Returns `RequestTooOld` when its
    /// receipt is unavailable, and `OperationMismatch` when the id belongs
    /// to another operation.
    ///
    /// # Panics
    /// Panics when called with the reserved client id `0`, on a non-consensus
    /// metadata shard, or if the prepare gate flips between validation and
    /// local dispatch.
    #[expect(
        clippy::expect_used,
        reason = "only shard 0 routes here, and shard 0 always owns the metadata consensus. A \
                  logout is a client operation, so its prepare projection cannot fail"
    )]
    pub async fn submit_logout_in_process(
        &self,
        client_id: u128,
        session: u64,
        request: u64,
    ) -> Result<u64, MetadataSubmitError> {
        assert!(client_id != 0, "client_id 0 is reserved for internal use");
        let consensus = self
            .consensus
            .as_ref()
            .expect("submit_logout_in_process: consensus only exists on shard 0");

        if !(consensus.is_primary() && consensus.is_normal() && !consensus.is_transferring()) {
            return Err(MetadataSubmitError::NotPrimary);
        }
        // A live commit window is safe to pipeline behind: the per-client
        // guard sees every unapplied request. Inherited history awaiting WAL
        // replay is absent from the pipeline and can hide a newer watermark.
        let committed_in_pipeline = consensus.with_pipeline(|pipeline| {
            (consensus.commit_min()..consensus.commit_max())
                .all(|previous_op| pipeline.entry_by_op(previous_op + 1).is_some())
        });
        if !is_settled_primary(consensus) || !committed_in_pipeline {
            return Err(MetadataSubmitError::NotCaughtUp);
        }

        if consensus.pipeline_has_message_from_client(client_id) {
            return Err(MetadataSubmitError::InProgress);
        }

        // Epoch guard: only propose a Logout when the slot still holds the
        // exact epoch this logout targets. A late disconnect-logout for a
        // reused client id (slot since rebound to a newer epoch) carries the
        // stale epoch and is dropped here, so it can never wipe the fresh
        // registration. A missing slot also fails the match and short-circuits.
        if self.client_table.borrow().get_epoch(client_id) != Some(session) {
            return Ok(consensus.commit_min());
        }

        match self.client_table.borrow().check_request(
            client_id,
            session,
            request,
            Operation::Logout,
        ) {
            consensus::client_table::RequestStatus::New => {}
            consensus::client_table::RequestStatus::Duplicate(reply) => {
                return Ok(reply.header().commit);
            }
            consensus::client_table::RequestStatus::AlreadyApplied { .. } => {
                return Err(MetadataSubmitError::RequestTooOld);
            }
            consensus::client_table::RequestStatus::OperationMismatch { .. } => {
                return Err(MetadataSubmitError::OperationMismatch);
            }
            consensus::client_table::RequestStatus::NoSession
            | consensus::client_table::RequestStatus::Fenced { .. }
            | consensus::client_table::RequestStatus::EpochAhead { .. } => {
                return Ok(consensus.commit_min());
            }
        }

        let request = build_logout_request_message(consensus, client_id, session, request);
        debug_assert!(
            {
                use iggy_binary_protocol::ConsensusHeader;
                request.header().validate().is_ok()
            },
            "build_logout_request_message produced a header that fails validate()"
        );

        // Prepare queue full: absorb into the request queue with this
        // caller's reply subscriber, promoted as
        // commits free slots.
        if consensus.pipeline_is_full() || self.metadata_cut_seal(consensus).is_some() {
            let (entry, receiver) = consensus::RequestEntry::with_subscriber(request);
            if consensus.push_queued_request(entry).is_err() {
                return Err(MetadataSubmitError::PipelineFull);
            }
            return match receiver.await {
                Ok(reply) => Ok(reply.header().commit),
                Err(Canceled) => {
                    if self.client_table.borrow().get_epoch(client_id).is_none() {
                        Ok(consensus.commit_min())
                    } else {
                        Err(MetadataSubmitError::Canceled)
                    }
                }
            };
        }
        let prepare = self
            .prepare_request(request)
            .expect("Operation::Logout is client-allowed; prepare projection cannot fail");

        match self.dispatch_prepare_and_await(consensus, prepare).await {
            Ok(reply) => Ok(reply.header().commit),
            Err(Canceled) => {
                if self.client_table.borrow().get_epoch(client_id).is_none() {
                    Ok(consensus.commit_min())
                } else {
                    Err(MetadataSubmitError::Canceled)
                }
            }
        }
    }

    /// Remove an expired consumer-group member only if its session is unchanged.
    /// The caller must establish timeout expiry on the caught-up metadata primary.
    /// Returns `Ok(None)` when the session changed or membership already ended.
    ///
    /// # Errors
    /// Returns a submission error while consensus cannot accept or commit the logout.
    ///
    /// # Panics
    /// Requires metadata shard 0 and a nonzero client id.
    #[expect(
        clippy::expect_used,
        reason = "session expiry runs only on shard 0, and shard 0 always owns the metadata \
                  consensus"
    )]
    pub async fn submit_expired_logout_in_process(
        &self,
        client_id: u128,
        expected_session: Option<u64>,
    ) -> Result<Option<u64>, MetadataSubmitError> {
        assert_ne!(client_id, 0, "client_id 0 is reserved for internal use");
        let consensus = self
            .consensus
            .as_ref()
            .expect("session expiry runs on shard 0");
        if !consensus.is_primary() || !consensus.is_normal() || consensus.is_transferring() {
            return Err(MetadataSubmitError::NotPrimary);
        }
        if !is_caught_up_primary(consensus) {
            return Err(MetadataSubmitError::NotCaughtUp);
        }
        if consensus.pipeline_has_message_from_client(client_id) {
            return Err(MetadataSubmitError::InProgress);
        }
        if consensus.pipeline_is_full() || self.metadata_cut_seal(consensus).is_some() {
            return Err(MetadataSubmitError::PipelineFull);
        }

        let (user_id, capacity) = {
            let table = self.client_table.borrow();
            if expected_session.is_none() || table.get_epoch(client_id) != expected_session {
                return Ok(None);
            }
            let user_id = table
                .get_user_id(client_id)
                .ok_or(MetadataSubmitError::NotCaughtUp)?;
            (user_id, consensus.retry_capacity(&table))
        };
        let header = RoutedRequestHeader {
            client: client_id,
            session: expected_session.unwrap_or_default(),
            user_id,
            request: EXPIRED_SESSION_REQUEST_ID,
            group: server_common::sharding::METADATA_GROUP,
            ..RoutedRequestHeader::default()
        };
        let prepare = consensus::seal_prepare_capacity(
            build_prepare_message(consensus, &header, Operation::Logout, &[]),
            capacity,
        );
        self.dispatch_prepare_and_await(consensus, prepare)
            .await
            .map(|reply| Some(reply.header().commit))
            .map_err(|Canceled| MetadataSubmitError::Canceled)
    }

    /// Finalize every ended session whose end op is at or below
    /// `retired_through`. Each partition incarnation must have proved all of
    /// them retired on a quorum of its members, or be listed in `debt`, which
    /// its next primary pays before serving sessions.
    ///
    /// # Errors
    /// Returns an admission or consensus error before finalization commits.
    pub async fn submit_session_finalization(
        &self,
        retired_through: u64,
        debt: Vec<RetirementDebt>,
    ) -> Result<Option<u64>, MetadataSubmitError> {
        let consensus = self
            .consensus
            .as_ref()
            .ok_or(MetadataSubmitError::NotPrimary)?;
        if !self.is_caught_up_primary() {
            return Err(MetadataSubmitError::NotCaughtUp);
        }
        if !self
            .client_table
            .borrow()
            .ended_sessions()
            .any(|ended| ended.metadata_watermark <= retired_through)
        {
            return Ok(None);
        }
        if consensus.pipeline_is_full() || self.metadata_cut_seal(consensus).is_some() {
            return Err(MetadataSubmitError::PipelineFull);
        }
        let capacity = consensus.retry_capacity(&self.client_table.borrow());
        let header = RoutedRequestHeader {
            client: message_bus::AUTO_COMMIT_CLIENT_ID,
            session: 1,
            request: retired_through,
            group: server_common::sharding::METADATA_GROUP,
            ..RoutedRequestHeader::default()
        };
        let prepare = consensus::seal_prepare_capacity(
            build_prepare_message(
                consensus,
                &header,
                Operation::FinalizeSession,
                &FinalizeSessionRequest {
                    retired_through,
                    debt,
                }
                .to_bytes(),
            ),
            capacity,
        );
        self.dispatch_prepare_and_await(consensus, prepare)
            .await
            .map(|reply| Some(reply.header().commit))
            .map_err(|Canceled| MetadataSubmitError::Canceled)
    }

    /// Submit a server-originated `CompleteConsumerGroupRevocation` through the
    /// metadata consensus group (shard 0). A partition reconciler, on this node
    /// or on a relaying backup, asks for this to complete a cooperative
    /// revocation once the source has drained the partition (or it timed out).
    /// `namespace` is the partition that `request` completes, and keys its
    /// internal client.
    ///
    /// Unlike a client op there is no session: a reserved internal client id
    /// (never coordinator-minted) carries it, `request_preflight` is skipped
    /// (server-originated), and the normal-op commit path skips reply-caching
    /// when the client has no session. The op is internal (not client-allowed),
    /// so it bypasses `prepare_request` and projects directly.
    ///
    /// # Errors
    /// `NotPrimary` / `NotCaughtUp` when this node cannot accept the prepare,
    /// `InProgress` / `PipelineFull` on pipeline pressure (the reconciler
    /// retries next tick; completion is idempotent), `Canceled` if the pending
    /// prepare was canceled before commit.
    ///
    /// # Panics
    /// On a shard without consensus (only shard 0 owns the metadata consensus
    /// group); callers must route here only on shard 0.
    pub async fn submit_complete_revocation_in_process(
        &self,
        request: CompleteConsumerGroupRevocationRequest,
        namespace: server_common::sharding::IggyNamespace,
    ) -> Result<u64, MetadataSubmitError> {
        self.submit_partition_completion(
            Operation::CompleteConsumerGroupRevocation,
            namespace.inner(),
            &request.to_bytes(),
        )
        .await
        .map(|reply| reply.header().commit)
    }

    /// Commit one batch of lifecycle completions on the metadata primary.
    /// `true` when the batch committed and applied.
    ///
    /// Each reporter shard owns one internal client, so batches of different
    /// shards share the pipeline. Partition namespaces never set
    /// `METADATA_GROUP`, so a reporter client cannot collide with the
    /// per-partition clients of revocations.
    ///
    /// # Errors
    /// Returns the same leadership, pipeline and cancellation errors as
    /// [`Self::submit_complete_revocation_in_process`].
    pub async fn submit_complete_lifecycle_in_process(
        &self,
        request: crate::stm::lifecycle::CompleteLifecycleRequest,
        reporter: u16,
    ) -> Result<bool, MetadataSubmitError> {
        let reply = self
            .submit_partition_completion(
                Operation::CompleteLifecycle,
                server_common::sharding::METADATA_GROUP | u64::from(reporter),
                &request.to_bytes(),
            )
            .await?;
        Ok(iggy_binary_protocol::result_code(reply.body()) == Some(0))
    }

    #[expect(
        clippy::expect_used,
        reason = "only shard 0 routes partition completions here, and shard 0 always owns the \
                  metadata consensus"
    )]
    async fn submit_partition_completion(
        &self,
        operation: Operation,
        internal_client: u64,
        body: &[u8],
    ) -> Result<Message<ReplyHeader>, MetadataSubmitError> {
        // One internal client per key serializes the completions of that key.
        const INTERNAL_REQUEST_ID: u64 = u64::MAX;
        let internal_client_id = message_bus::server_internal_client_id(internal_client);
        let consensus = self
            .consensus
            .as_ref()
            .expect("submit_partition_completion: consensus only exists on shard 0");

        // Deliberately bounce-based (no request-queue absorption, unlike the
        // client submit paths above): the caller is the partition
        // reconciler's completion loop, which retries on its own tick, and
        // parking internal completions would tie up request slots that
        // client submits compete for.
        if !is_caught_up_primary(consensus) {
            return Err(
                if consensus.is_primary() && consensus.is_normal() && !consensus.is_transferring() {
                    MetadataSubmitError::NotCaughtUp
                } else {
                    MetadataSubmitError::NotPrimary
                },
            );
        }
        if consensus.pipeline_has_message_from_client(internal_client_id) {
            return Err(MetadataSubmitError::InProgress);
        }
        if consensus.pipeline_is_full() || self.metadata_cut_seal(consensus).is_some() {
            return Err(MetadataSubmitError::PipelineFull);
        }

        let message = build_partition_completion_request_message(
            consensus,
            operation,
            internal_client_id,
            INTERNAL_REQUEST_ID,
            body,
        );
        let prepare = consensus::seal_prepare_capacity(
            message.project(consensus),
            consensus.retry_capacity(&self.client_table.borrow()),
        );

        self.dispatch_prepare_and_await(consensus, prepare)
            .await
            .map_err(|Canceled| MetadataSubmitError::Canceled)
    }

    /// `true` when this node is the caught-up primary of the metadata
    /// consensus group. Gates leader-only maintenance (the PAT cleaner)
    /// off backups and lagging primaries.
    #[must_use]
    pub fn is_caught_up_primary(&self) -> bool {
        self.consensus.as_ref().is_some_and(is_caught_up_primary)
    }

    /// `true` when this node is the primary of the metadata consensus group
    /// in a normal view, however far it is from applying what is committed.
    /// Enough for maintenance that acts only on state already applied here,
    /// and that a commit still to apply must not pause.
    #[must_use]
    pub fn is_settled_primary(&self) -> bool {
        self.consensus.as_ref().is_some_and(is_settled_primary)
    }

    /// Replicate initial root creation with a precomputed password hash.
    ///
    /// # Errors
    /// Returns a submission error if this replica cannot commit the initial root user.
    pub async fn submit_root_user_in_process(
        &self,
        request: &CreateUserRequest,
    ) -> Result<u32, MetadataSubmitError> {
        let consensus = self
            .consensus
            .as_ref()
            .ok_or(MetadataSubmitError::NotPrimary)?;
        if !is_caught_up_primary(consensus) {
            return Err(MetadataSubmitError::NotCaughtUp);
        }
        if !self.mux_stm.users().read(|users| users.items.is_empty()) {
            return Ok(0);
        }
        if consensus.pipeline_has_message_from_client(RESERVED_CLIENT_ID) {
            return Err(MetadataSubmitError::InProgress);
        }
        if consensus.pipeline_is_full() || self.metadata_cut_seal(consensus).is_some() {
            return Err(MetadataSubmitError::PipelineFull);
        }
        let header = RoutedRequestHeader {
            client: RESERVED_CLIENT_ID,
            group: server_common::sharding::METADATA_GROUP,
            ..RoutedRequestHeader::default()
        };
        let prepare = consensus::seal_prepare_capacity(
            build_prepare_message(
                consensus,
                &header,
                Operation::CreateUser,
                &request.to_bytes(),
            ),
            consensus.retry_capacity(&self.client_table.borrow()),
        );
        self.dispatch_prepare_and_await(consensus, prepare)
            .await
            .map(|reply| reply.header().status)
            .map_err(|Canceled| MetadataSubmitError::Canceled)
    }

    /// Submit a replicated `DeletePersonalAccessToken` originated by the
    /// server (the PAT cleaner), not a client.
    ///
    /// No client session exists, so this skips `request_preflight` (like
    /// the logout precedent) and uses the reserved internal `client` id
    /// `0`: never registered, so the commit path skips receipt caching,
    /// while the preflight and register asserts never run. Delete is
    /// idempotent, so a re-proposal on the next tick is a no-op.
    ///
    /// # Errors
    /// `NotPrimary` / `NotCaughtUp` when this node cannot replicate,
    /// `PipelineFull` under pipeline pressure, `Canceled` if the prepare is
    /// dropped before commit.
    ///
    /// # Panics
    /// If the prepare gate flips between validation and dispatch.
    pub async fn submit_delete_personal_access_token_in_process(
        &self,
        user_id: UserId,
        name: WireName,
    ) -> Result<u64, MetadataSubmitError> {
        let body = DeletePersonalAccessTokenRequest {
            user_id,
            name,
            // Expiry-gated: a token recreated under the same name between the
            // cleaner's snapshot and this commit must not be purged. Apply
            // re-checks the stored token's expiry against the prepare timestamp.
            only_if_expired: true,
        }
        .to_bytes();
        let reply = self
            .submit_internal_operation(Operation::DeletePersonalAccessToken, &body)
            .await?;
        Ok(reply.header().commit)
    }

    /// Submit a replicated `RewrapStreamKeys` originated by the server (the
    /// stream key rewrapper during a key-encryption key rotation).
    ///
    /// Same in-process path as the PAT cleaner's delete: the reserved
    /// internal client `0`, no request preflight. Apply skips any entry that
    /// no longer matches its stream, so a re-proposal on the next tick is
    /// harmless.
    ///
    /// # Errors
    /// `NotPrimary` / `NotCaughtUp` when this node cannot replicate,
    /// `PipelineFull` under pipeline pressure, `Canceled` if the prepare is
    /// dropped before commit.
    pub async fn submit_rewrap_stream_keys_in_process(
        &self,
        request: RewrapStreamKeysRequest,
    ) -> Result<u64, MetadataSubmitError> {
        let reply = self
            .submit_internal_operation(Operation::RewrapStreamKeys, &request.to_bytes())
            .await?;
        Ok(reply.header().commit)
    }

    /// Bind the disk `storage_incarnation` of a joining node to the admission
    /// `operation_id`, on behalf of the seed that verified the node's grant.
    ///
    /// Same in-process path as the PAT cleaner's delete: the reserved internal
    /// client `0`, which apply requires of a bind, and no request preflight.
    /// The op is internal, so no client can send it. A bind is single use per
    /// disk, so a retry from the same disk returns the binding and a
    /// re-proposal is harmless.
    ///
    /// # Errors
    /// `NotPrimary` / `NotCaughtUp` when this node cannot replicate,
    /// `PipelineFull` under pipeline pressure, `Canceled` if the prepare is
    /// dropped before commit or its reply cannot be read.
    pub async fn submit_bind_node_in_process(
        &self,
        operation_id: u64,
        storage_incarnation: StorageIncarnation,
        certificate: Option<[u8; 32]>,
    ) -> Result<NodeBinding, MetadataSubmitError> {
        // Apply also refuses disks in `released_disks` and `static_bindings`;
        // this check covers a `Released` admission that kind 37 has not recorded yet.
        let released = self.mux_stm.streams().read(|inner| {
            inner
                .cluster
                .admission(operation_id)
                .is_some_and(|admission| {
                    inner
                        .cluster
                        .is_released_disk(admission.slot.get(), storage_incarnation)
                })
        });
        if released {
            return Ok(NodeBinding::Refused(IggyError::ClusterAdmissionRefused));
        }
        let body = BindClusterNodeRequest {
            certificate,
            operation_id,
            storage_incarnation: storage_incarnation.into(),
        }
        .to_bytes();
        let reply = self
            .submit_internal_operation(Operation::BindClusterNode, &body)
            .await?;
        NodeBinding::try_from(reply.body()).map_err(|()| MetadataSubmitError::Canceled)
    }

    /// Submit a step of a cluster operation that this node observed, the way
    /// [`Self::submit_truncate_partition_in_process`] does. Metadata checks
    /// the step against the operation it names, so a repeated report changes
    /// nothing. `Ok(true)` when it committed and applied, `Ok(false)` when it
    /// committed as a refusal.
    ///
    /// # Errors
    /// `NotPrimary` / `NotCaughtUp` when this node cannot replicate,
    /// `PipelineFull` under pipeline pressure, `Canceled` if the prepare is
    /// dropped before commit.
    pub async fn submit_report_cluster_transition_in_process(
        &self,
        request: &ReportClusterTransitionRequest,
    ) -> Result<bool, MetadataSubmitError> {
        if self
            .consensus
            .as_ref()
            .is_some_and(|group| group.sequencer().current_sequence() == 0)
        {
            return Err(MetadataSubmitError::NotCaughtUp);
        }
        if matches!(
            request,
            ReportClusterTransitionRequest::AdvancePlacement {
                step: WirePlacementStep::Move { .. },
                ..
            }
        ) {
            self.check_pending_placement_changes()
                .map_err(|_| MetadataSubmitError::InProgress)?;
        } else if matches!(
            request,
            ReportClusterTransitionRequest::AdvancePlacement {
                step: WirePlacementStep::MetadataVoters { .. },
                ..
            }
        ) {
            self.check_pending_membership_changes()
                .map_err(|_| MetadataSubmitError::InProgress)?;
        }
        self.check_departing_duties(request)?;
        if self
            .mux_stm
            .streams()
            .read(|inner| inner.cluster.closes_release_cycle(request))
        {
            return Ok(false);
        }
        let mut report = *request;
        if let ReportClusterTransitionRequest::StoreDuty {
            node,
            duty:
                WireStoreDuty::FencedOwnerReleased {
                    incarnation,
                    successor,
                },
        } = report
        {
            let Ok(duty) = self.mux_stm.streams().read(|inner| {
                inner
                    .cluster
                    .fenced_owner_release(inner, node, incarnation.into(), successor)
            }) else {
                return Ok(false);
            };
            // ObjectsSettled omits the disk, so apply cannot check its fence. No
            // uncommitted operation may move the fence before this one applies.
            if matches!(duty, WireStoreDuty::ObjectsSettled { .. }) {
                let consensus = self
                    .consensus
                    .as_ref()
                    .ok_or(MetadataSubmitError::NotPrimary)?;
                let moves_fence = has_pending(consensus, |header| {
                    changes_placement(header) || header.operation == Operation::UpdateTopicResolved
                })
                .map_err(|_| MetadataSubmitError::NotCaughtUp)?;
                if moves_fence {
                    return Err(MetadataSubmitError::NotCaughtUp);
                }
            }
            report = ReportClusterTransitionRequest::StoreDuty { node, duty };
        }
        let reply = self
            .submit_internal_operation(Operation::ReportClusterTransition, &report.to_bytes())
            .await?;
        Ok(iggy_binary_protocol::result_code(reply.body()) == Some(0))
    }

    /// Refuse a report that gives a store duty to a voter that the open
    /// metadata transition removes, and the cut while such a voter holds one.
    /// Such a report also waits for each uncommitted cluster change, which can
    /// remove that voter. A cut waits for each uncommitted op that can start a
    /// duty.
    fn check_departing_duties(
        &self,
        report: &ReportClusterTransitionRequest,
    ) -> Result<(), MetadataSubmitError> {
        let consensus = self
            .consensus
            .as_ref()
            .ok_or(MetadataSubmitError::NotPrimary)?;
        let streams = self.mux_stm.streams();
        let static_nodes = self.static_roster.get();
        let roster = static_roster_mask(static_nodes.unwrap_or_else(|| consensus.replica_count()));
        let holder =
            streams.read(|inner| inner.cluster.departing_duty_holder(report, roster, inner));
        let cut = matches!(report, ReportClusterTransitionRequest::MetadataCut { .. });
        if let Some(node) = holder {
            if cut {
                debug!(
                    node,
                    "Node {node} still has a store duty, so its removal from the metadata voters waits."
                );
            } else {
                debug!(
                    node,
                    kind = ?report.kind(),
                    "Node {node} is leaving the metadata voters, so it takes over no store duty."
                );
            }
            return Err(MetadataSubmitError::DepartingVoterDuty(node));
        }
        let waits = if cut {
            streams.read(|inner| inner.cluster.departing_voters() != 0)
                && has_pending(consensus, |header| {
                    matches!(
                        header.operation,
                        Operation::CreateTopicWithAssignments
                            | Operation::UpdateTopicResolved
                            | Operation::ShadowTopic
                            | Operation::ManageClusterResolved
                    )
                })
                .map_err(|_| MetadataSubmitError::NotCaughtUp)?
        } else {
            new_duty_holder(report).is_some()
                && has_pending(consensus, |header| {
                    header.operation == Operation::ManageClusterResolved
                })
                .map_err(|_| MetadataSubmitError::NotCaughtUp)?
        };
        if waits {
            return Err(MetadataSubmitError::NotCaughtUp);
        }
        Ok(())
    }

    /// Submit a replicated `TruncatePartition` originated by the server (the
    /// retention of a tiered topic, decided by the partition primary, or a
    /// deletion floor every voter's retained start covers), not by a client
    /// `DeleteSegments`.
    ///
    /// Same in-process path as the PAT cleaner's delete: the reserved
    /// internal client `0`, no request preflight, no receipt. The watermark
    /// only rises, so a re-proposal on the next tick is harmless. `Ok(true)`
    /// when the truncation committed and applied, `Ok(false)` when it
    /// committed as a rejection.
    ///
    /// # Errors
    /// `NotPrimary` / `NotCaughtUp` when this node cannot replicate,
    /// `PipelineFull` under pipeline pressure, `Canceled` if the prepare is
    /// dropped before commit.
    pub async fn submit_truncate_partition_in_process(
        &self,
        request: &TruncatePartitionRequest,
    ) -> Result<bool, MetadataSubmitError> {
        let reply = self
            .submit_internal_operation(Operation::TruncatePartition, &request.to_bytes())
            .await?;
        Ok(iggy_binary_protocol::result_code(reply.body()) == Some(0))
    }

    async fn submit_internal_operation(
        &self,
        operation: Operation,
        body: &[u8],
    ) -> Result<Message<ReplyHeader>, MetadataSubmitError> {
        let consensus = self
            .consensus
            .as_ref()
            .ok_or(MetadataSubmitError::NotPrimary)?;
        if !is_caught_up_primary(consensus) {
            return Err(
                if consensus.is_primary() && consensus.is_normal() && !consensus.is_transferring() {
                    MetadataSubmitError::NotCaughtUp
                } else {
                    MetadataSubmitError::NotPrimary
                },
            );
        }
        if consensus.pipeline_is_full()
            || self.metadata_cut_seal(consensus).is_some_and(|seal| {
                !seal.admits(operation, body, consensus.sequencer().current_sequence())
            })
        {
            return Err(MetadataSubmitError::PipelineFull);
        }
        let header = RoutedRequestHeader {
            client: RESERVED_CLIENT_ID,
            group: server_common::sharding::METADATA_GROUP,
            ..RoutedRequestHeader::default()
        };
        let prepare = consensus::seal_prepare_capacity(
            build_prepare_message(consensus, &header, operation, body),
            consensus.retry_capacity(&self.client_table.borrow()),
        );
        // A retention start takes an empty placement reservation, so the
        // creates admitted while it waits are placed. A body of this node's
        // own encoding always decodes.
        let _: Option<Option<u64>> = self
            .placement
            .borrow_mut()
            .remember(&prepare, consensus.replica_count())
            .ok();
        self.dispatch_prepare_and_await(consensus, prepare)
            .await
            .map_err(|Canceled| MetadataSubmitError::Canceled)
    }

    /// The seal of an open metadata transition, mirroring the partition cut:
    /// the source is sealed once its cut committed or once the log holds an
    /// uncommitted transition report while a transition stages, since the
    /// header does not tell a cut from another report. VSR carries every
    /// committed op into the next view's log, so a new primary that could
    /// break the cut holds its prepare.
    ///
    /// A confirmed transition is no longer open, but a node that still runs
    /// below its target, as after a snapshot install that carried the
    /// confirmation, is sealed all the same.
    pub(super) fn metadata_cut_seal(&self, consensus: &VsrConsensus<B>) -> Option<MetadataCutSeal> {
        let configuration_epoch = consensus.configuration_epoch();
        // One pass over the history, which a current replica with no open
        // transition walks on every admission.
        let (open, confirmed_above) = self.mux_stm.streams().read(|inner| {
            let mut open = None;
            for record in inner.cluster.metadata_transitions.values() {
                if matches!(record.phase, BootstrapPhase::Confirmed { .. })
                    && record.target.epoch > configuration_epoch
                {
                    return (None, true);
                }
                if open.is_none() && record.is_open() {
                    open = Some((record.operation_id, record.target.epoch, record.phase));
                }
            }
            (open, false)
        });
        if confirmed_above {
            return Some(MetadataCutSeal::Source);
        }
        let (operation_id, target_epoch, phase) = open?;
        match phase {
            BootstrapPhase::Authorized => self
                .holds_uncommitted_transition_report(consensus)
                .then_some(MetadataCutSeal::Source),
            BootstrapPhase::Cut { cut_op, .. } => {
                Some(if consensus.configuration_epoch() < target_epoch {
                    MetadataCutSeal::Source
                } else {
                    MetadataCutSeal::Confirmation {
                        operation_id,
                        cut_op,
                    }
                })
            }
            BootstrapPhase::Confirmed { .. } | BootstrapPhase::Cancelled => None,
        }
    }

    /// Whether the local log seals this node's source configuration: an open
    /// cut out of the installed epoch, committed or staging, or a confirmed
    /// transition to an epoch above the node's own. Shard 0 withholds
    /// partition admission while it holds, so two isolated source voters cannot
    /// keep crediting admission from their matching, stale epoch and serve a
    /// principal the cut revoked past the freshness window.
    #[must_use]
    pub fn source_sealed_by_cut(&self, consensus: &VsrConsensus<B>) -> bool {
        matches!(
            self.metadata_cut_seal(consensus),
            Some(MetadataCutSeal::Source)
        )
    }

    /// Whether the pipeline or the journal holds a transition report above
    /// the applied point. The pipeline holds a fresh prepare before its
    /// append, the journal one a view change carried before the rebuild.
    fn holds_uncommitted_transition_report(&self, consensus: &VsrConsensus<B>) -> bool {
        let head = consensus.sequencer().current_sequence();
        (consensus.commit_min().saturating_add(1)..=head).any(|op| {
            let in_pipeline = consensus.with_pipeline(|pipeline| {
                pipeline.entry_by_op(op).is_some_and(|entry| {
                    entry.header.operation == Operation::ReportClusterTransition
                })
            });
            in_pipeline
                || self.journal.as_ref().is_some_and(|journal| {
                    usize::try_from(op)
                        .ok()
                        .and_then(|slot| journal.handle().header(slot))
                        .is_some_and(|header| {
                            header.operation == Operation::ReportClusterTransition
                        })
                })
        })
    }

    /// Submit a replicated `ShadowTopic` originated by the server (the shadow
    /// pass of the metadata primary), not by a client.
    ///
    /// Same in-process path as [`Self::submit_truncate_partition_in_process`].
    /// An `AdoptTopic` names the count of its partitions and its explicit
    /// options only: this fills in what the admission of a topic create
    /// resolves, the derived options with the node's default replication
    /// factor and a consensus group, members and an initial view for each
    /// partition. An `AddPartitions` or a `RestorePartitions` gets the same
    /// for each new partition, with the replication factor of the committed
    /// topic. Each creates no more partitions than fit, with their
    /// assignments, one prepare of `frame_limit` bytes, the configured
    /// `[message_bus] max_message_size`. Returns the committed result code,
    /// `0` when the op applied, or the code of the error that kept an
    /// adoption out of the pipeline.
    ///
    /// # Errors
    /// `NotPrimary` / `NotCaughtUp` when this node cannot replicate,
    /// `PipelineFull` under pipeline pressure, `Canceled` if the prepare is
    /// dropped before commit.
    pub async fn submit_shadow_topic_in_process(
        &self,
        mut request: ShadowTopicRequest,
        frame_limit: usize,
    ) -> Result<u32, MetadataSubmitError> {
        let consensus = self
            .consensus
            .as_ref()
            .ok_or(MetadataSubmitError::NotPrimary)?;
        if !is_caught_up_primary(consensus) {
            return Err(
                if consensus.is_primary() && consensus.is_normal() && !consensus.is_transferring() {
                    MetadataSubmitError::NotCaughtUp
                } else {
                    MetadataSubmitError::NotPrimary
                },
            );
        }
        if consensus.pipeline_is_full() || self.metadata_cut_seal(consensus).is_some() {
            return Err(MetadataSubmitError::PipelineFull);
        }
        if let Err(error) = self.assign_shadow_partitions(&mut request, frame_limit) {
            return Ok(error.as_code());
        }
        let header = RoutedRequestHeader {
            client: RESERVED_CLIENT_ID,
            group: server_common::sharding::METADATA_GROUP,
            ..RoutedRequestHeader::default()
        };
        let prepare = consensus::seal_prepare_capacity(
            build_prepare_message(
                consensus,
                &header,
                Operation::ShadowTopic,
                &request.to_bytes(),
            ),
            consensus.retry_capacity(&self.client_table.borrow()),
        );
        // The partitions of an adoption count toward placement while the
        // prepare waits in the pipeline, as those of a topic create do.
        if let Err(error) = self
            .placement
            .borrow_mut()
            .remember(&prepare, consensus.replica_count())
        {
            return Ok(error.as_code());
        }
        match self.dispatch_prepare_and_await(consensus, prepare).await {
            Ok(reply) => Ok(iggy_binary_protocol::result_code(reply.body()).unwrap_or(0)),
            Err(Canceled) => Err(MetadataSubmitError::Canceled),
        }
    }

    /// Fill in the partition assignments of a shadow topic operation that
    /// creates partitions, as the admission of a topic create or a create of
    /// partitions does, and the derived options of an adoption or a restore,
    /// which drop the keys a geo topic's mode fixes. The operation first
    /// lowers its count to what fits a prepare of `frame_limit` bytes. Its
    /// partitions count toward `[metadata] partitions_max` like any other.
    pub(super) fn assign_shadow_partitions(
        &self,
        request: &mut ShadowTopicRequest,
        frame_limit: usize,
    ) -> Result<(), IggyError> {
        let consensus = self
            .consensus
            .as_ref()
            .ok_or(IggyError::TransientNotAccepted)?;
        let replication_factor = match request {
            ShadowTopicRequest::AdoptTopic { create, .. }
            | ShadowTopicRequest::RestoreTopic { create, .. } => {
                Some(self.derive_shadow_options(create, consensus.replica_count())?)
            }
            ShadowTopicRequest::AddPartitions { create, .. }
            | ShadowTopicRequest::RestorePartitions { create, .. } => self
                .committed_replication_factor(
                    &create.request.stream_id,
                    &create.request.topic_id,
                )?,
            ShadowTopicRequest::CreateStream { .. }
            | ShadowTopicRequest::RenameStream { .. }
            | ShadowTopicRequest::RemoveStream { .. }
            | ShadowTopicRequest::DetachTopic { .. }
            | ShadowTopicRequest::RemoveTopic { .. }
            | ShadowTopicRequest::RestoreStream { .. }
            | ShadowTopicRequest::SetReadCache { .. }
            | ShadowTopicRequest::FollowSuccessor { .. }
            | ShadowTopicRequest::SetGeoMode { .. }
            | ShadowTopicRequest::StartTiering { .. }
            | ShadowTopicRequest::FinishRecovery { .. } => return Ok(()),
            ShadowTopicRequest::ProveTopics { .. } => {
                return if request.fit_proofs_to_frame(frame_limit) {
                    Ok(())
                } else {
                    Err(IggyError::InvalidCommand)
                };
            }
            ShadowTopicRequest::LegacyUnchecked(inner) => {
                return self.assign_shadow_partitions(inner, frame_limit);
            }
        };
        let members = replication_factor.map_or(0, usize::from);
        let partitions_count = request
            .fit_partitions_to_frame(members, frame_limit)
            .filter(|count| *count > 0)
            .ok_or(IggyError::InvalidCommand)?;
        let partitions_max = self.partitions_max.get();
        if partitions_max != 0 {
            let committed =
                u64::try_from(self.mux_stm.streams().partition_count()).unwrap_or(u64::MAX);
            validate_partitions_limit(
                partitions_max,
                partitions_count,
                committed.saturating_add(self.pending_partitions()?),
            )?;
        }
        request.set_assignments(self.assign_partitions(
            consensus.view(),
            partitions_count,
            replication_factor,
        )?);
        Ok(())
    }

    /// Fill in the derived options of an adopted shadow topic or a restored
    /// geo topic and return its replication factor, the node's default.
    fn derive_shadow_options(
        &self,
        create: &mut PersistedCreateTopicRequest,
        replica_count: u8,
    ) -> Result<u8, IggyError> {
        let mut explicit = resource_options_from_wire(&create.request.options, true)?;
        if drop_options_fixed_by_type(&mut explicit) {
            create.request.options = resource_options_to_wire(&explicit, OptionsProvenance::All)?;
        }
        let mut derived = derived_defaults(OptionsScope::Topic, &explicit)?;
        let replication_factor = resolve_replication_factor(
            None,
            self.default_replication_factor(replica_count),
            replica_count,
            &mut derived,
        )?;
        create.derived_options = resource_options_to_wire(&derived, OptionsProvenance::All)?;
        Ok(replication_factor)
    }
}

impl<B, P, J, S, M, SB> IggyMetadata<VsrConsensus<B, P>, J, S, M, SB>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
    M: StreamsFrontend,
{
    /// `true` when this node is the settled primary of the metadata consensus
    /// group, is not running behind a cut or confirmed metadata transition, and
    /// applied every op acknowledged before it took over. See
    /// [`consensus::is_applied_settled_primary`].
    #[must_use]
    pub fn is_applied_settled_primary(&self) -> bool {
        let Some(consensus) = self.consensus.as_ref() else {
            return false;
        };
        let settled = self.compute_applied_settled_primary(consensus);
        self.applied_frontier
            .set_applied_settled_primary_hint(settled);
        settled
    }

    /// Publish shard 0's current [`Self::is_applied_settled_primary`] answer to
    /// the shared [`AppliedFrontier`](crate::AppliedFrontier) hint. No-op on
    /// peer shards.
    pub fn refresh_applied_settled_primary_hint(&self) {
        if let Some(consensus) = self.consensus.as_ref() {
            let settled = self.compute_applied_settled_primary(consensus);
            self.applied_frontier
                .set_applied_settled_primary_hint(settled);
        }
    }

    fn compute_applied_settled_primary(&self, consensus: &VsrConsensus<B, P>) -> bool {
        if !is_applied_settled_primary(consensus) {
            return false;
        }
        let configuration_epoch = consensus.configuration_epoch();
        self.mux_stm.streams().read(|streams| {
            let cluster = &streams.cluster;
            cluster
                .metadata_configuration()
                .is_none_or(|configuration| configuration.epoch <= configuration_epoch)
                && !cluster.metadata_transitions.values().any(|record| {
                    record.phase != BootstrapPhase::Authorized
                        && record.target.epoch > configuration_epoch
                })
        })
    }
}
