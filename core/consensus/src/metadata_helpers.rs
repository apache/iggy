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

//! Metadata-plane helpers: register preflight, request dedup vs
//! `ClientTable`, eviction frame builders. Partition plane is
//! at-least-once and does not call into here.

use crate::client_table::{ClientTable, RequestStatus};
use crate::{Consensus, Pipeline, PipelineEntry, VsrConsensus};
use iggy_binary_protocol::requests::users::login_register::{CredentialProof, RegisterRequest};
use iggy_binary_protocol::{
    EvictionHeader, EvictionReason, HEADER_SIZE, IGGY_PROTOCOL_VERSION, IGGY_PROTOCOL_VERSION_MIN,
    Operation, PrepareHeader, WireDecode,
};
use iggy_common::IggyError;
use message_bus::MessageBus;
use server_common::iobuf::Frozen;
use server_common::{MESSAGE_ALIGN, Message};
use std::cell::RefCell;

/// What [`request_preflight`] decided, without touching the wire itself.
///
/// The preflight runs on shard 0 (the metadata owner), but the client's
/// transport connection lives on its home shard. Sending a resend/eviction
/// from here would route by the VSR consensus `client_id`, whose top bits are
/// random and carry no home-shard routing -- so it (almost) never reaches the
/// client. Returning the decision instead lets the home shard
/// (`submit_request_in_process` -> `handle_client_request`) emit the frame by
/// transport id, exactly like a fresh commit.
pub enum PreflightOutcome {
    /// New (client, request): dispatch a fresh prepare through consensus.
    Dispatch,
    /// Duplicate retry: resend this cached committed reply (wire bytes).
    Replay(Frozen<MESSAGE_ALIGN>),
    /// Session gone (`NoSession`) or rotated past the retry (`SessionTooLow`):
    /// the client must be told with an eviction frame.
    Evict(EvictionReason),
    /// Transient: the request could not be committed *right now* but a replay of
    /// the same `request_id` is expected to succeed (in-flight prepare,
    /// not-caught-up primary). The caller sends a `TransientNotCommitted` reply
    /// so the client replays immediately instead of waiting out its read-timeout.
    NotReady,
    /// Terminal: the request will never be executed and no cached reply
    /// exists, so the caller answers with this `IggyError` code. Distinct from
    /// [`Self::NotReady`] in that replaying the same `request_id` cannot change
    /// the answer.
    Reject(u32),
}

/// Request preflight (metadata only): epoch fence, watermark dedup,
/// in-flight check.
///
/// Pure decision -- emits no frames (see [`PreflightOutcome`]). Callers turn
/// the outcome into a reply: the home-shard path resends by transport id, the
/// message-plane paths fall back to [`apply_preflight_consensus_plane`].
///
/// `session` is the wire `session` field, which carries the entry's fence
/// epoch. Retry bodies do not affect identity; the operation must match.
///
/// ## What the catch-up gate below does and does not establish
///
/// It says this replica has APPLIED everything it holds and its log suffix has
/// re-earned quorum, which is what makes the eviction decisions below safe
/// against a stale in-memory table on a freshly promoted primary.
///
/// It says nothing about how the table was BUILT. Every clause of
/// `is_caught_up_primary` is about the log; recovery, meanwhile, replays from
/// this node's snapshot floor, and checkpointing is node-local, so two replicas
/// reconstruct their tables from different starting points. Epochs survive that
/// (they are op-derived), watermarks do not -- see
/// `metadata::impls::recovery`. So a caught-up primary is authoritative for its
/// own table, not for agreement with its peers' tables. Closing that needs the
/// table in the snapshot, not a stronger gate here.
pub fn request_preflight<B, P>(
    consensus: &VsrConsensus<B, P>,
    client_table: &RefCell<ClientTable>,
    client_id: u128,
    session: u64,
    request: u64,
    operation: Operation,
) -> PreflightOutcome
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    // In-flight dedup: a live prepare from this client absorbs the retry.
    // Pump delivers the reply at commit.
    if let Some((pending_session, pending_request, pending_operation)) =
        consensus.pending_request(client_id)
    {
        if pending_request != request {
            return PreflightOutcome::Reject(IggyError::TransientNotAccepted.as_code());
        }
        if pending_session != session
            || pending_operation.request_operation() != operation.request_operation()
        {
            return PreflightOutcome::Reject(IggyError::InvalidCommand.as_code());
        }
        tracing::debug!(
            client_id,
            request,
            "request_preflight: in-flight prepare, not ready"
        );
        return PreflightOutcome::NotReady;
    }

    // Catch-up gate: stale ClientTable on a new primary could return `New`
    // for a (client, request) already committed in inherited WAL but not yet
    // applied. Dispatching a fresh prepare -> two prepares for the same
    // request -> the second applies the operation twice.
    if !is_caught_up_primary(consensus) {
        tracing::debug!(
            client_id,
            request,
            is_primary = consensus.is_primary(),
            is_normal = consensus.is_normal(),
            is_transferring = consensus.is_transferring(),
            commit_min = consensus.commit_min(),
            commit_max = consensus.commit_max(),
            "request_preflight: not caught up, not ready"
        );
        return PreflightOutcome::NotReady;
    }

    let status = client_table
        .borrow()
        .check_request(client_id, session, request, operation);
    // A new primary admits requests before its backups confirm its view. One
    // that a newer view replaced meanwhile can lack the session it would end.
    if !matches!(status, RequestStatus::Duplicate(_) | RequestStatus::New)
        && !consensus.has_quorum_lease()
    {
        tracing::debug!(
            client_id,
            request,
            "request_preflight: no quorum lease for a terminal answer, not ready"
        );
        return PreflightOutcome::NotReady;
    }
    match status {
        // Frozen-backed cache -> refcount handoff to the home shard, no copy.
        RequestStatus::Duplicate(cached_reply) => {
            PreflightOutcome::Replay(cached_reply.into_wire_bytes())
        }
        // Unknown client id or restarted session. The catch-up gate makes this
        // replica authoritative for its own committed session state, which is
        // what an eviction frame reports.
        RequestStatus::NoSession => PreflightOutcome::Evict(EvictionReason::NoSession),
        // Zombie holdover from before a re-register: terminal for that holder.
        // Sound on any caught-up replica because the fence is op-derived, so
        // every replica that applied this register holds the same value.
        RequestStatus::Fenced { current, received } => {
            tracing::debug!(
                client_id,
                current,
                received,
                "request_preflight: fencing stale-epoch request"
            );
            PreflightOutcome::Evict(EvictionReason::SessionTooLow)
        }
        // Catch-up gate rules out network race; an epoch newer than any this
        // table minted = client bug. Error log, no eviction (transient bug
        // must not kill the session), no rate limit (per-event).
        RequestStatus::EpochAhead { current, received } => {
            tracing::error!(
                client_id,
                current,
                received,
                "request_preflight: ignoring future epoch (client bug)"
            );
            PreflightOutcome::Reject(IggyError::InvalidCommand.as_code())
        }
        RequestStatus::OperationMismatch {
            request: mismatched_request,
        } => {
            tracing::error!(
                client_id,
                request = mismatched_request,
                "request_preflight: request id reused for a different operation (client bug)"
            );
            PreflightOutcome::Reject(IggyError::InvalidCommand.as_code())
        }
        // Applied once, original reply aged out of the ring: refuse
        // re-execution, and say so. Re-executing would double-apply and no
        // cached reply survives, so the honest answer is a terminal code
        // rather than silence that costs the client a read timeout. A run of
        // these means the reply ring is too small for the client's retry
        // latency.
        RequestStatus::AlreadyApplied {
            request: applied_request,
            watermark,
        } => {
            tracing::warn!(
                client_id,
                request = applied_request,
                watermark,
                "request_preflight: duplicate whose reply aged out of the ring, refusing"
            );
            PreflightOutcome::Reject(IggyError::RequestTooOld.as_code())
        }
        RequestStatus::New => PreflightOutcome::Dispatch,
    }
}

/// Message-plane fallback for [`request_preflight`]: best-effort resend by the
/// consensus `client_id`.
///
/// The wire-path ingress (`on_request`) and the queued retry drain have no
/// home-shard transport context to route through, so they apply the outcome
/// here. Returns `true` iff the caller should dispatch a fresh prepare.
///
/// Delivery is best-effort: a VSR consensus id's top bits are random, so
/// `send_to_client` may not reach the client. The in-process client path
/// (`submit_request_in_process`) instead carries the outcome back to the home
/// shard and resends by transport id.
pub async fn apply_preflight_consensus_plane<B, P>(
    consensus: &VsrConsensus<B, P>,
    outcome: PreflightOutcome,
    client_id: u128,
) -> bool
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    match outcome {
        PreflightOutcome::Dispatch => true,
        PreflightOutcome::Replay(reply) => {
            // Best effort, see above: a failed send leaves the client to retry.
            let _: Option<()> = consensus
                .message_bus()
                .send_to_client(client_id, reply)
                .await
                .ok();
            false
        }
        PreflightOutcome::Evict(reason) => {
            send_eviction_to_client(consensus, client_id, reason).await;
            false
        }
        // The wire-ingress plane has no per-request transport context to build a
        // correlated `TransientNotCommitted` reply (that lives on the in-process
        // home-shard path); stay silent here as before.
        // `Reject` needs the request header to build a correlated reply, which
        // only the home-shard path holds; it degrades to silence here for the
        // same reason NotReady does.
        PreflightOutcome::NotReady | PreflightOutcome::Reject(_) => false,
    }
}

/// Authenticate a registration replay before reserving a new session slot.
pub fn register_preflight<B, P>(
    consensus: &VsrConsensus<B, P>,
    client_table: &RefCell<ClientTable>,
    client_id: u128,
    user_id: u32,
    verifier_body: &[u8],
    request_checksum: u128,
    accepts_credential: impl FnOnce(&CredentialProof) -> bool,
) -> PreflightOutcome
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    if message_bus::is_server_internal_client(client_id) {
        return PreflightOutcome::Reject(IggyError::Unauthenticated.as_code());
    }
    if !is_caught_up_primary(consensus) {
        return PreflightOutcome::NotReady;
    }
    let Ok(registration) = RegisterRequest::decode_from(verifier_body) else {
        return PreflightOutcome::Reject(IggyError::InvalidCommand.as_code());
    };
    let refuse_registration = || {
        if consensus.has_quorum_lease() {
            PreflightOutcome::Reject(IggyError::Unauthenticated.as_code())
        } else {
            PreflightOutcome::NotReady
        }
    };
    if !accepts_credential(&registration.credential) {
        return refuse_registration();
    }
    let table = client_table.borrow();
    match table.registered_session(
        client_id,
        user_id,
        registration.bind_verifier,
        registration.credential.token_id,
    ) {
        Ok(Some(epoch)) => {
            let header = PrepareHeader {
                cluster: consensus.cluster(),
                view: consensus.view(),
                operation: Operation::Register,
                client: client_id,
                op: epoch,
                request_checksum,
                user_id,
                ..Default::default()
            };
            PreflightOutcome::Replay(
                crate::build_reply_message(&header, &bytes::Bytes::new())
                    .into_generic()
                    .into_frozen(),
            )
        }
        Err(_) => refuse_registration(),
        Ok(None) if consensus.pipeline_has_message_from_client(client_id) => {
            PreflightOutcome::NotReady
        }
        Ok(None) if !consensus.has_retry_capacity(&table, client_id) => {
            PreflightOutcome::Reject(IggyError::TransientNotAccepted.as_code())
        }
        Ok(None) => PreflightOutcome::Dispatch,
    }
}

/// Stamping context for [`EvictionHeader`]. Filled once from
/// `VsrConsensus`, passed down without growing helper signatures.
#[derive(Debug, Clone, Copy)]
pub struct EvictionContext {
    /// Cluster of the evicting replica.
    pub cluster: u128,
    /// View in which the replica evicts.
    pub view: u32,
    /// Member index of the evicting replica.
    pub replica: u8,
}

impl EvictionContext {
    /// The stamping context of `consensus` now.
    #[must_use]
    pub const fn from_consensus<B, P>(consensus: &VsrConsensus<B, P>) -> Self
    where
        B: MessageBus,
        P: Pipeline<Entry = PipelineEntry>,
    {
        Self {
            cluster: consensus.cluster(),
            view: consensus.view(),
            replica: consensus.replica(),
        }
    }
}

/// Primary -> client `Eviction` frame. Session-level, no per-request correlation.
/// Typed reason on the wire so SDKs trigger their callback without string parsing.
///
/// # Panics
/// Unreachable: zeroed `HEADER_SIZE` buffer is always a valid `EvictionHeader`.
#[must_use]
pub fn build_eviction_message(
    ctx: EvictionContext,
    client_id: u128,
    reason: EvictionReason,
) -> Message<EvictionHeader> {
    debug_assert!(
        client_id != 0,
        "build_eviction_message: client_id != 0 (header validation rejects 0)"
    );
    debug_assert!(
        reason != EvictionReason::Reserved,
        "build_eviction_message: Reserved is sentinel; pick a real variant"
    );
    build_eviction_from_header(EvictionHeader::new(
        ctx.cluster,
        ctx.view,
        ctx.replica,
        client_id,
        reason,
    ))
}

/// `IncompatibleProtocol` eviction carrying the server's accepted protocol
/// window, see [`EvictionHeader::incompatible_protocol`].
///
/// # Panics
/// Unreachable: zeroed `HEADER_SIZE` buffer is always a valid `EvictionHeader`.
#[must_use]
pub fn build_incompatible_protocol_eviction_message(
    ctx: EvictionContext,
    client_id: u128,
) -> Message<EvictionHeader> {
    debug_assert!(
        client_id != 0,
        "build_incompatible_protocol_eviction_message: client_id != 0"
    );
    build_eviction_from_header(EvictionHeader::incompatible_protocol(
        ctx.cluster,
        ctx.view,
        ctx.replica,
        client_id,
        IGGY_PROTOCOL_VERSION,
        IGGY_PROTOCOL_VERSION_MIN,
    ))
}

/// # Panics
/// Unreachable: zeroed `HEADER_SIZE` buffer is always a valid `EvictionHeader`.
#[expect(
    clippy::expect_used,
    reason = "a fresh message is zeroed and aligned for its header, and all-zero bytes are a \
              valid `EvictionHeader`"
)]
fn build_eviction_from_header(header: EvictionHeader) -> Message<EvictionHeader> {
    let mut msg = Message::<EvictionHeader>::new(HEADER_SIZE);
    let slot = bytemuck::checked::try_from_bytes_mut::<EvictionHeader>(
        &mut msg.as_mut_slice()[..HEADER_SIZE],
    )
    .expect("zeroed bytes are valid");
    *slot = header;
    msg
}

/// [`is_settled_primary`] with `commit_min == commit_max`.
///
/// Safe to dispatch new replicated prepares, which still require a VSR
/// `PrepareOk` quorum to commit. Eviction signals, terminal refusals and
/// linearizable primary reads must additionally require
/// [`VsrConsensus::has_quorum_lease`] (fresh backup replies, no initial grace
/// period).
///
/// # Safety
///
/// - **Eviction**: partitioned-then-promoted primary emitting
///   `NoSession`/`SessionTooLow` against stale table erases live clients.
/// - **Dispatch**: primary with `commit_min < commit_max` may hold an
///   inherited `Register(client, op=N)` in WAL but not yet applied.
///   Admitting a fresh Register commits a second register, bumping the
///   epoch past the one the inherited register's reply handed the client
///   and fencing a live client for no reason.
///
/// `false` -> caller silent-drops; client retry lands on peer or here
/// post-catch-up.
///
/// `is_transferring` is real (state transfer replaces snapshot-shaped state
/// on a cluster-restart rejoin), but safety still rests on
/// `commit_min == commit_max` -- a transferring replica also fails that. Do
/// not weaken commit-equality.
pub fn is_caught_up_primary<B, P>(consensus: &VsrConsensus<B, P>) -> bool
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    is_settled_primary(consensus) && consensus.commit_min() == consensus.commit_max()
}

/// [`is_caught_up_primary`] without commit-equality.
///
/// The primary of a Normal view that it has not ceded, not syncing, without an
/// observed newer view, inside its monotonic quorum window (including the
/// initial post-election grace window), without a vote cast in a higher view,
/// and with its recovered suffix
/// re-committed, however far it still is from applying `commit_max`. Enough for
/// committed state transfers and write admission; linearizable primary reads
/// must also require [`VsrConsensus::has_quorum_lease`] so a multi-voter
/// primary never serves reads before backup heartbeat replies arrive.
pub fn is_settled_primary<B, P>(consensus: &VsrConsensus<B, P>) -> bool
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    is_unceded_normal_primary(consensus)
        // Recovery re-pipelines the WAL's prepared-but-uncommitted suffix;
        // those ops were acked to clients before the restart, so admitting
        // new requests (a login is a Register write) before the suffix
        // re-commits would serve state that rolls back committed history.
        // Held transient until the retransmit path re-earns quorum.
        && consensus.commit_max() >= consensus.recovery_barrier()
}

/// [`is_caught_up_primary`] without the recovery barrier.
///
/// The barrier holds back only the recovered suffix above `commit_max`. State at
/// or below `commit_min` is committed whatever becomes of that suffix, so a caller
/// that only hands out such state, as a state transfer does, needs no barrier.
/// Waiting for it can deadlock: when the only other live replica sits below this
/// primary's WAL floor, a transfer is its one route to acking the suffix.
pub fn is_caught_up_primary_except_barrier<B, P>(consensus: &VsrConsensus<B, P>) -> bool
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    is_unceded_normal_primary(consensus) && consensus.commit_min() == consensus.commit_max()
}

fn is_unceded_normal_primary<B, P>(consensus: &VsrConsensus<B, P>) -> bool
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    !consensus.is_transferring()
        && !consensus.has_observed_newer_view()
        && consensus.has_check_quorum_monotonic_lease()
        // A primary that voted in a higher view acknowledges nothing in this
        // one, so admitting a client write here would accept an op it can
        // never self-ack. The monotonic lease does not cover it: the initial
        // grace window holds whatever the local vote. Gate on `!acks_fenced()`
        // alone, not the full `may_acknowledge()`: the latter also demands a
        // history record and would wrongly refuse a legitimately empty primary.
        && !consensus.acks_fenced()
}

/// Build + best-effort send `Eviction`. `SendError` dropped: eviction is
/// terminal one-way; gone connection has nothing to recover.
pub async fn send_eviction_to_client<B, P>(
    consensus: &VsrConsensus<B, P>,
    client_id: u128,
    reason: EvictionReason,
) where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    let ctx = EvictionContext::from_consensus(consensus);
    let msg = build_eviction_message(ctx, client_id, reason);
    let _: Option<()> = consensus
        .message_bus()
        .send_to_client(client_id, msg.into_generic().into_frozen())
        .await
        .ok();
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use iggy_binary_protocol::WireEncode;
    use std::rc::Rc;

    use super::*;
    use crate::client_table::{REGISTER_REQUEST_ID, REPLY_RING_RETENTION_BYTES};
    use crate::impls::{ConsensusClock, FixedClock};
    use crate::{CLIENTS_TABLE_MAX, LocalPipeline, RequestEntry};
    use iggy_binary_protocol::{
        Command, CommitEntry, CommitReplyEntry, HeartbeatState, Operation, PrepareHeader,
        ReplyHeader, RoutedRequestHeader,
    };
    use message_bus::{BusMessage, SendError};

    /// Acting user for register fixtures; these tests exercise preflight /
    /// replay, not user resolution, so the exact value is immaterial.
    const ACTING_USER_ID: u32 = 1;

    /// Production-sized `ClientTable`.
    fn fresh_client_table() -> RefCell<ClientTable> {
        RefCell::new(ClientTable::new(CLIENTS_TABLE_MAX))
    }

    /// A 3-replica metadata primary that holds a fresh heartbeat quorum lease.
    fn leased_primary() -> VsrConsensus<ClientSpyBus> {
        let consensus = VsrConsensus::new(1, 0, 3, 0, ClientSpyBus::new(), LocalPipeline::new());
        consensus.init();
        grant_quorum_lease(&consensus);
        consensus
    }

    /// Grant a fresh heartbeat quorum lease to a 3-replica primary test fixture.
    fn grant_quorum_lease(consensus: &VsrConsensus<ClientSpyBus>) {
        consensus.tick_clock().advance();
        for action in consensus.tick(crate::PlaneKind::Metadata) {
            if let crate::VsrAction::SendCommit {
                view,
                group,
                timestamp_monotonic,
                ..
            } = action
            {
                consensus.handle_commit_reply(&CommitReplyEntry::new(
                    group,
                    consensus.partition_incarnation(),
                    view,
                    timestamp_monotonic,
                    1,
                    consensus.configuration_epoch(),
                ));
            }
        }
        assert!(
            consensus.has_quorum_lease(),
            "backup 1 reply must establish a fresh quorum lease"
        );
    }

    /// Records `send_to_client` for assertion.
    struct ClientSpyBus {
        client_sends: std::cell::RefCell<Vec<(u128, Frozen<MESSAGE_ALIGN>)>>,
    }

    impl ClientSpyBus {
        fn new() -> Self {
            Self {
                client_sends: std::cell::RefCell::new(Vec::new()),
            }
        }
    }

    #[expect(
        clippy::unused_async_trait_impl,
        reason = "the spy records sends in memory and never waits"
    )]
    impl MessageBus for ClientSpyBus {
        fn monotonic_micros(&self) -> u64 {
            0
        }

        fn track_background(&self, _handle: message_bus::JoinHandle<()>) {}

        async fn send_to_client(
            &self,
            client_id: u128,
            data: impl Into<BusMessage>,
        ) -> Result<(), SendError> {
            self.client_sends
                .borrow_mut()
                .push((client_id, data.into().into_contiguous()));
            Ok(())
        }

        async fn send_to_replica(
            &self,
            _replica: u8,
            _data: Frozen<MESSAGE_ALIGN>,
        ) -> Result<(), SendError> {
            Ok(())
        }

        fn set_connection_lost_fn(&self, _f: message_bus::ConnectionLostFn) {}
        fn set_replica_forward_fn(&self, _f: message_bus::ReplicaForwardFn) {}
    }

    // A registered client's fresh Register dispatches instead of being
    // absorbed: a bind is a fencing event and only a committed Register bumps
    // the entry's epoch. Absorbing here would leave two live holders sharing
    // one fence (the inert-fence bug).
    #[test]
    fn register_preflight_replays_original_session_for_registered_client() {
        let consensus = leased_primary();
        let client_table = fresh_client_table();

        let client_id: u128 = 0xBEEF;
        let initial_reply = synthesize_register_reply(&consensus, client_id, 17);
        client_table
            .borrow_mut()
            .commit_register(client_id, ACTING_USER_ID, [0x5a; 32], initial_reply)
            .unwrap();
        // Progress past registration; a rebind must dispatch regardless.
        let app_reply = synthesize_send_messages_reply(&consensus, client_id, 1, 18);
        client_table
            .borrow_mut()
            .commit_reply(client_id, ACTING_USER_ID, app_reply);

        assert!(
            matches!(
                register_preflight(
                    &consensus,
                    &client_table,
                    client_id,
                    ACTING_USER_ID,
                    &RegisterRequest {
                        credential: CredentialProof::account(1, 1),
                        bind_verifier: [0x5a; 32]
                    }
                    .to_bytes(),
                    0,
                    |_| true
                ),
                PreflightOutcome::Replay(_)
            ),
            "a login retry must recover the original session"
        );
        let sends = consensus.message_bus().client_sends.borrow();
        assert!(sends.is_empty(), "preflight itself sends nothing");
        assert!(
            matches!(
                register_preflight(
                    &consensus,
                    &client_table,
                    client_id,
                    ACTING_USER_ID,
                    &RegisterRequest {
                        credential: CredentialProof::account(1, 1),
                        bind_verifier: [0x5a; 32],
                    }
                    .to_bytes(),
                    0,
                    |credential| {
                        assert_eq!(*credential, CredentialProof::account(1, 1));
                        false
                    },
                ),
                PreflightOutcome::Reject(code) if code == IggyError::Unauthenticated.as_code()
            ),
            "a stale account cannot recover an existing session"
        );
    }

    // No-session: non-Register from unknown client -> Eviction(NoSession).
    #[test]
    fn request_preflight_no_session_evicts_client() {
        let consensus = leased_primary();
        let client_table = fresh_client_table();

        let client_id: u128 = 0xCAFE;

        let result = futures::executor::block_on(apply_preflight_consensus_plane(
            &consensus,
            request_preflight(
                &consensus,
                &client_table,
                client_id,
                10, // epoch (wire session field)
                1,  // request
                Operation::SendMessages,
            ),
            client_id,
        ));
        assert!(!result, "NoSession short-circuits");

        let sends = consensus.message_bus().client_sends.borrow();
        assert_eq!(sends.len(), 1, "one Eviction");
        assert_eq!(sends[0].0, client_id);

        let frozen = &sends[0].1;
        let header =
            bytemuck::checked::try_from_bytes::<EvictionHeader>(&frozen.as_slice()[..HEADER_SIZE])
                .expect("valid EvictionHeader");
        assert_eq!(header.command, Command::Eviction);
        assert_eq!(header.reason, EvictionReason::NoSession);
        assert_eq!(header.client, client_id);
    }

    // A new primary has one quorum window to hear from its backups. Until then
    // a newer view can hold the session that it does not know.
    #[test]
    fn given_an_unleased_primary_when_a_request_would_end_terminally_should_not_answer() {
        const CLIENT: u128 = 0xCAFE;
        const EPOCH: u64 = 5;
        const APPLIED: u64 = 2;
        const WATERMARK: u64 = 200;
        let consensus = VsrConsensus::new(1, 0, 3, 0, ClientSpyBus::new(), LocalPipeline::new());
        consensus.init();
        let client_table = fresh_client_table();
        client_table
            .borrow_mut()
            .commit_register(
                CLIENT,
                ACTING_USER_ID,
                [0x5a; 32],
                synthesize_register_reply(&consensus, CLIENT, EPOCH),
            )
            .unwrap();
        client_table.borrow_mut().commit_reply(
            CLIENT,
            ACTING_USER_ID,
            synthesize_send_messages_reply(&consensus, CLIENT, APPLIED, 99),
        );
        let preflight = |client, session, request, operation| {
            request_preflight(
                &consensus,
                &client_table,
                client,
                session,
                request,
                operation,
            )
        };
        let terminal = [
            ("no session", CLIENT + 1, EPOCH, WATERMARK),
            ("stale epoch", CLIENT, EPOCH - 1, WATERMARK),
            ("future epoch", CLIENT, EPOCH + 1, WATERMARK),
            ("receipt gone", CLIENT, EPOCH, APPLIED - 1),
        ];

        assert!(is_caught_up_primary(&consensus) && !consensus.has_quorum_lease());
        for (reason, client, session, request) in terminal {
            let outcome = preflight(client, session, request, Operation::SendMessages);
            assert!(matches!(outcome, PreflightOutcome::NotReady), "{reason}");
        }
        assert!(matches!(
            preflight(CLIENT, EPOCH, APPLIED, Operation::SendMessages),
            PreflightOutcome::Replay(_)
        ));
        assert!(matches!(
            preflight(CLIENT, EPOCH, WATERMARK, Operation::SendMessages),
            PreflightOutcome::Dispatch
        ));

        grant_quorum_lease(&consensus);
        for (reason, client, session, request) in terminal {
            let outcome = preflight(client, session, request, Operation::SendMessages);
            assert!(
                matches!(
                    outcome,
                    PreflightOutcome::Evict(_) | PreflightOutcome::Reject(_)
                ),
                "{reason}"
            );
        }
    }

    #[test]
    fn request_preflight_preserves_pending_operation_and_session() {
        const CLIENT: u128 = 0xCAFE;
        const SESSION: u64 = 10;
        const REQUEST: u64 = 1;
        const REQUEST_CHECKSUM: u128 = 0xAA;
        const CLOCK_MICROS: u64 = 1_000;
        let consensus = VsrConsensus::with_clock(
            1,
            0,
            3,
            0,
            ClientSpyBus::new(),
            LocalPipeline::new(),
            ConsensusClock::new(Rc::new(FixedClock(CLOCK_MICROS))),
        );
        consensus.init();
        let client_table = fresh_client_table();
        let mut message = Message::<RoutedRequestHeader>::new(HEADER_SIZE);
        let header =
            bytemuck::checked::try_from_bytes_mut::<RoutedRequestHeader>(message.as_mut_slice())
                .unwrap();
        *header = RoutedRequestHeader {
            command: Command::Request,
            operation: Operation::CreateStream,
            client: CLIENT,
            session: SESSION,
            request: REQUEST,
            request_checksum: REQUEST_CHECKSUM,
            size: u32::try_from(HEADER_SIZE).unwrap(),
            ..Default::default()
        };
        consensus
            .push_queued_request(RequestEntry::new(message))
            .unwrap();

        assert!(matches!(
            request_preflight(
                &consensus,
                &client_table,
                CLIENT,
                SESSION,
                REQUEST,
                Operation::CreateStream,
            ),
            PreflightOutcome::NotReady
        ));
        for (session, request, operation, expected) in [
            (
                SESSION + 1,
                REQUEST,
                Operation::CreateStream,
                IggyError::InvalidCommand,
            ),
            (
                SESSION,
                REQUEST,
                Operation::DeleteStream,
                IggyError::InvalidCommand,
            ),
            (
                SESSION,
                REQUEST + 1,
                Operation::CreateStream,
                IggyError::TransientNotAccepted,
            ),
        ] {
            assert!(matches!(
                request_preflight(&consensus, &client_table, CLIENT, session, request, operation),
                PreflightOutcome::Reject(code) if code == expected.as_code()
            ));
        }
        assert_eq!(consensus.request_queue_len(), 1);
        let queued_request = consensus.pop_queued_request().unwrap();
        assert_eq!(
            queued_request.message.header().request_checksum,
            REQUEST_CHECKSUM
        );
        consensus.with_pipeline_mut(|pipeline| {
            pipeline.push(PipelineEntry::new(PrepareHeader {
                command: Command::Prepare,
                operation: Operation::CreateTopicWithAssignments,
                client: CLIENT,
                session: SESSION,
                request: REQUEST,
                op: 1,
                ..Default::default()
            }));
        });
        assert!(matches!(
            request_preflight(
                &consensus,
                &client_table,
                CLIENT,
                SESSION,
                REQUEST,
                Operation::CreateTopic,
            ),
            PreflightOutcome::NotReady
        ));
        assert_eq!(consensus.pipeline_len(), 1);
    }

    // Zombie fencing: a request stamped with a pre-rebind epoch gets a
    // terminal SessionTooLow eviction.
    #[test]
    fn request_preflight_stale_epoch_evicts_client() {
        let consensus = leased_primary();
        let client_table = fresh_client_table();

        let client_id: u128 = 0xBEEF;

        // Register, then rebind: entry epoch is now 2.
        let initial_reply = synthesize_register_reply(&consensus, client_id, 17);
        client_table
            .borrow_mut()
            .commit_register(client_id, ACTING_USER_ID, [0x5a; 32], initial_reply)
            .unwrap();
        let rebind_reply = synthesize_register_reply(&consensus, client_id, 25);
        client_table
            .borrow_mut()
            .commit_register(client_id, ACTING_USER_ID, [0x5a; 32], rebind_reply)
            .unwrap();

        // Zombie still stamping epoch 1: fenced.
        let result = futures::executor::block_on(apply_preflight_consensus_plane(
            &consensus,
            request_preflight(
                &consensus,
                &client_table,
                client_id,
                1,
                1,
                Operation::SendMessages,
            ),
            client_id,
        ));
        assert!(!result, "Fenced short-circuits");

        let sends = consensus.message_bus().client_sends.borrow();
        assert_eq!(sends.len(), 1, "one Eviction");

        let frozen = &sends[0].1;
        let header =
            bytemuck::checked::try_from_bytes::<EvictionHeader>(&frozen.as_slice()[..HEADER_SIZE])
                .expect("valid EvictionHeader");
        assert_eq!(header.reason, EvictionReason::SessionTooLow);
        assert_eq!(header.client, client_id);
    }

    // Newer-than-minted epoch: epochs are only handed out by register
    // replies; healthy SDK can't reach this. Client bug -> silent drop, no
    // eviction.
    #[test]
    fn request_preflight_future_epoch_is_silent_drop() {
        let consensus = leased_primary();
        let client_table = fresh_client_table();

        let client_id: u128 = 0xBEEF;

        // Entry at epoch 1.
        let initial_reply = synthesize_register_reply(&consensus, client_id, 17);
        client_table
            .borrow_mut()
            .commit_register(client_id, ACTING_USER_ID, [0x5a; 32], initial_reply)
            .unwrap();

        // Client claims epoch 99 (> 1), client bug.
        let result = futures::executor::block_on(apply_preflight_consensus_plane(
            &consensus,
            request_preflight(
                &consensus,
                &client_table,
                client_id,
                99,
                1,
                Operation::SendMessages,
            ),
            client_id,
        ));
        assert!(!result, "EpochAhead short-circuits");

        let sends = consensus.message_bus().client_sends.borrow();
        assert!(sends.is_empty(), "future epoch must be silent drop");
    }

    // Backups never send NoSession: their ClientTable lags. Without gate,
    // partitioned-then-promoted backup would erase live sessions.
    #[test]
    fn request_preflight_no_session_silently_drops_on_backup() {
        // Replica 1, view 0, 3 replicas: primary=0 -> this is backup.
        let consensus = VsrConsensus::new(1, 1, 3, 0, ClientSpyBus::new(), LocalPipeline::new());
        consensus.init();
        let client_table = fresh_client_table();
        assert!(!consensus.is_primary(), "test setup: backup");

        let client_id: u128 = 0xCAFE;

        let result = futures::executor::block_on(apply_preflight_consensus_plane(
            &consensus,
            request_preflight(
                &consensus,
                &client_table,
                client_id,
                10, // epoch (wire session field)
                1,  // request
                Operation::SendMessages,
            ),
            client_id,
        ));
        assert!(!result, "NoSession short-circuits");

        let sends = consensus.message_bus().client_sends.borrow();
        assert!(
            sends.is_empty(),
            "backup must NOT evict, primary may hold live session"
        );
    }

    // Below-watermark retry whose reply is still cached: replayed, not
    // re-executed and not dropped.
    #[test]
    fn request_preflight_below_watermark_replays_ring_hit() {
        let consensus = leased_primary();
        let client_table = fresh_client_table();

        let client_id: u128 = 0xABCD;
        // Epoch = the register's commit op.
        let epoch: u64 = 5;

        let initial_reply = synthesize_register_reply(&consensus, client_id, 5);
        client_table
            .borrow_mut()
            .commit_register(client_id, ACTING_USER_ID, [0x5a; 32], initial_reply)
            .unwrap();
        for (request, commit) in [(3u64, 98u64), (5, 100)] {
            let reply = synthesize_send_messages_reply(&consensus, client_id, request, commit);
            client_table
                .borrow_mut()
                .commit_reply(client_id, ACTING_USER_ID, reply);
        }

        let result = futures::executor::block_on(apply_preflight_consensus_plane(
            &consensus,
            request_preflight(
                &consensus,
                &client_table,
                client_id,
                epoch,
                3,
                Operation::SendMessages,
            ),
            client_id,
        ));
        assert!(!result, "duplicate short-circuits");

        let sends = consensus.message_bus().client_sends.borrow();
        assert_eq!(sends.len(), 1, "ring hit replays the original reply");
        let header =
            bytemuck::checked::try_from_bytes::<ReplyHeader>(&sends[0].1.as_slice()[..HEADER_SIZE])
                .expect("valid ReplyHeader");
        assert_eq!(header.request, 3, "original reply for the retried request");
    }

    // A duplicate whose reply aged out of the ring must be refused with a
    // terminal code, not silently dropped: re-executing would double-apply,
    // and silence costs the client its read timeout with nothing learned.
    #[test]
    fn request_preflight_aged_out_duplicate_is_terminally_refused() {
        let consensus = leased_primary();
        let client_table = fresh_client_table();

        let client_id: u128 = 0xABCD;
        let epoch: u64 = 5;
        let initial_reply = synthesize_register_reply(&consensus, client_id, 5);
        client_table
            .borrow_mut()
            .commit_register(client_id, ACTING_USER_ID, [0x5a; 32], initial_reply)
            .unwrap();
        // Enough replies to exhaust the retention budget, so request 1's is
        // certain to have been dropped.
        let requests = (REPLY_RING_RETENTION_BYTES / size_of::<ReplyHeader>() + 8) as u64;
        for request in 1..=requests {
            let reply =
                synthesize_send_messages_reply(&consensus, client_id, request, 100 + request);
            client_table
                .borrow_mut()
                .commit_reply(client_id, ACTING_USER_ID, reply);
        }

        let outcome = request_preflight(
            &consensus,
            &client_table,
            client_id,
            epoch,
            1,
            Operation::SendMessages,
        );
        assert!(
            matches!(
                outcome,
                PreflightOutcome::Reject(code) if code == IggyError::RequestTooOld.as_code()
            ),
            "expected a terminal RequestTooOld refusal"
        );
    }

    // The promotion path and the wire ingress both land here, and neither has
    // a caller to return a typed error to, so an entry owned by another user is
    // refused by dropping the register. Without this a register queued while
    // the primary was catching up would commit at promotion and
    // `commit_register` would overwrite the entry's `user_id`, handing the
    // presenter that user's authority.
    #[test]
    fn register_preflight_drops_a_register_for_another_users_entry() {
        const OWNER: u32 = ACTING_USER_ID;
        const IMPOSTOR: u32 = ACTING_USER_ID + 1;

        let consensus = leased_primary();
        let client_table = fresh_client_table();
        let client_id: u128 = 0xBEEF;
        let initial_reply = synthesize_register_reply(&consensus, client_id, 17);
        client_table
            .borrow_mut()
            .commit_register(client_id, OWNER, [0x5a; 32], initial_reply)
            .unwrap();

        assert!(
            matches!(
                register_preflight(
                    &consensus,
                    &client_table,
                    client_id,
                    IMPOSTOR,
                    &RegisterRequest {
                        credential: CredentialProof::account(1, 1),
                        bind_verifier: [0x5a; 32]
                    }
                    .to_bytes(),
                    0,
                    |_| true
                ),
                PreflightOutcome::Reject(40)
            ),
            "a register for another user's entry must not dispatch"
        );
        assert!(
            matches!(
                register_preflight(
                    &consensus,
                    &client_table,
                    client_id,
                    OWNER,
                    &RegisterRequest {
                        credential: CredentialProof::account(1, 1),
                        bind_verifier: [0x5a; 32]
                    }
                    .to_bytes(),
                    0,
                    |_| true
                ),
                PreflightOutcome::Replay(_)
            ),
            "the owner must recover the original session"
        );
        assert_eq!(
            client_table.borrow().get_user_id(client_id),
            Some(OWNER),
            "the refused register must not have touched the entry"
        );
    }

    // Watermark jump: request numbers above the watermark dispatch even
    // when non-contiguous (there is no RequestGap).
    #[test]
    fn request_preflight_jump_above_watermark_dispatches() {
        let consensus = leased_primary();
        let client_table = fresh_client_table();

        let client_id: u128 = 0xABCD;
        // Epoch = the register's commit op.
        let epoch: u64 = 5;

        let initial_reply = synthesize_register_reply(&consensus, client_id, 5);
        client_table
            .borrow_mut()
            .commit_register(client_id, ACTING_USER_ID, [0x5a; 32], initial_reply)
            .unwrap();
        let advanced = synthesize_send_messages_reply(&consensus, client_id, 2, 99);
        client_table
            .borrow_mut()
            .commit_reply(client_id, ACTING_USER_ID, advanced);

        let outcome = request_preflight(
            &consensus,
            &client_table,
            client_id,
            epoch,
            9,
            Operation::SendMessages,
        );
        assert!(
            matches!(outcome, PreflightOutcome::Dispatch),
            "watermark jump must dispatch"
        );
    }

    // Catch-up gate prevents the WAL-replay race in commit_register: primary
    // with commit_min < commit_max may hold an inherited Register(client) in
    // WAL not yet applied. A fresh Register would commit a second register
    // and bump the epoch past the inherited reply's, fencing a live client.
    #[test]
    fn register_preflight_silently_drops_when_behind_on_commits() {
        let consensus = leased_primary();
        assert!(consensus.is_primary(), "test setup: primary");

        // commit_min=0, commit_max=5: behind on local execution.
        consensus.advance_commit_max(5);
        assert_ne!(consensus.commit_min(), consensus.commit_max());

        let client_table = fresh_client_table();
        let client_id: u128 = 0xC0DE;

        let result = register_preflight(
            &consensus,
            &client_table,
            client_id,
            ACTING_USER_ID,
            &RegisterRequest {
                credential: CredentialProof::account(1, 1),
                bind_verifier: [0x5a; 32],
            }
            .to_bytes(),
            0,
            |_| true,
        );
        assert!(
            matches!(result, PreflightOutcome::NotReady),
            "register dispatch must wait for metadata"
        );

        let sends = consensus.message_bus().client_sends.borrow();
        assert!(sends.is_empty(), "silent drop until catch-up");
    }

    // Direct gate test: primary, normal, commit_min == commit_max, and not
    // mid-state-transfer.
    #[test]
    fn is_caught_up_primary_gate_states() {
        // Primary, normal, equal commits -> false before any backup reply, true
        // once a fresh quorum reply establishes the lease.
        let primary = VsrConsensus::new(1, 0, 3, 0, ClientSpyBus::new(), LocalPipeline::new());
        primary.init();
        assert!(primary.is_primary());
        assert!(primary.is_normal());
        assert!(!primary.is_transferring());
        assert_eq!(primary.commit_min(), primary.commit_max());
        assert!(
            !primary.has_quorum_lease(),
            "multi-voter primary must not hold a read quorum lease before any backup replies"
        );
        assert!(
            is_settled_primary(&primary) && is_caught_up_primary(&primary),
            "initial grace window permits replicated writes and state transfer before the first heartbeat reply"
        );
        grant_quorum_lease(&primary);
        assert!(primary.has_quorum_lease());
        assert!(is_settled_primary(&primary));
        assert!(is_caught_up_primary(&primary));

        // Mid-transfer -> false, even with equal commits.
        primary.begin_state_transfer_await();
        assert!(primary.is_transferring());
        assert!(!is_caught_up_primary(&primary));
        primary.set_state_transfer_stage(crate::StateTransferStage::Idle);
        assert!(is_caught_up_primary(&primary));

        // commit_min < commit_max -> false, yet still the settled primary.
        primary.advance_commit_max(5);
        assert_ne!(primary.commit_min(), primary.commit_max());
        assert!(!is_caught_up_primary(&primary));
        assert!(is_settled_primary(&primary));

        // Mid-transfer -> not settled either.
        primary.begin_state_transfer_await();
        assert!(!is_settled_primary(&primary));

        // Backup -> false.
        let backup = VsrConsensus::new(1, 1, 3, 0, ClientSpyBus::new(), LocalPipeline::new());
        backup.init();
        assert!(!backup.is_primary());
        assert!(!is_caught_up_primary(&backup));
        assert!(!is_settled_primary(&backup));
        assert!(!is_caught_up_primary_except_barrier(&backup));

        // Recovered suffix above commit_max -> neither caught up nor settled, yet
        // its committed state is servable.
        let recovering = leased_primary();
        recovering.set_recovery_barrier(recovering.commit_max() + 1);
        assert!(!is_caught_up_primary(&recovering));
        assert!(!is_settled_primary(&recovering));
        assert!(is_caught_up_primary_except_barrier(&recovering));

        // The barrier is the only clause it drops.
        recovering.begin_state_transfer_await();
        assert!(!is_caught_up_primary_except_barrier(&recovering));
        recovering.set_state_transfer_stage(crate::StateTransferStage::Idle);
        recovering.advance_commit_max(5);
        assert!(!is_caught_up_primary_except_barrier(&recovering));
    }

    // Defense in depth: a primary that reached this view carrying a vote in a
    // higher one acknowledges nothing here, so the admission gates must refuse
    // it however it became primary. An unfenced primary of equal standing
    // still admits.
    #[test]
    fn given_fenced_primary_when_checking_admission_gates_should_refuse() {
        let fenced = VsrConsensus::new(1, 0, 3, 0, ClientSpyBus::new(), LocalPipeline::new());
        fenced.init();
        assert!(fenced.is_primary());
        assert!(fenced.is_normal());
        assert!(!fenced.is_transferring());
        assert_eq!(fenced.commit_min(), fenced.commit_max());
        // Not fenced yet: every gate opens.
        assert!(is_caught_up_primary(&fenced));
        assert!(is_settled_primary(&fenced));
        assert!(is_caught_up_primary_except_barrier(&fenced));

        fenced.fence_acks_for_tests();
        assert!(fenced.acks_fenced());
        // Still a normal, unceded, settled primary, yet it may not acknowledge.
        assert!(fenced.is_primary());
        assert!(fenced.is_normal());
        assert!(!fenced.is_transferring());
        // The lease gates alone still admit it: the initial grace window holds
        // whatever the local vote, so only the fence check refuses.
        assert!(!fenced.has_observed_newer_view());
        assert!(fenced.has_check_quorum_monotonic_lease());
        assert!(!is_caught_up_primary(&fenced));
        assert!(!is_settled_primary(&fenced));
        assert!(!is_caught_up_primary_except_barrier(&fenced));

        // A primary fenced after its backups granted a heartbeat lease is
        // refused as well.
        let leased = leased_primary();
        assert!(is_caught_up_primary(&leased));
        leased.fence_acks_for_tests();
        assert!(leased.has_check_quorum_monotonic_lease());
        assert!(!is_caught_up_primary(&leased));
        assert!(!is_settled_primary(&leased));
        assert!(!is_caught_up_primary_except_barrier(&leased));

        // A healthy, non-fenced primary of the same standing still admits.
        let healthy = VsrConsensus::new(1, 0, 3, 0, ClientSpyBus::new(), LocalPipeline::new());
        healthy.init();
        assert!(!healthy.acks_fenced());
        assert!(is_caught_up_primary(&healthy));
        assert!(is_settled_primary(&healthy));
        assert!(is_caught_up_primary_except_barrier(&healthy));
    }

    #[test]
    fn given_reserved_client_id_when_registering_should_reject_before_catchup() {
        let consensus = leased_primary();
        let client_table = fresh_client_table();
        let body = RegisterRequest {
            credential: CredentialProof::account(1, 1),
            bind_verifier: [0x5a; 32],
        }
        .to_bytes();
        for commit_max in [0, 1] {
            consensus.advance_commit_max(commit_max);
            for client_id in [
                message_bus::server_internal_client_id(0),
                message_bus::AUTO_COMMIT_CLIENT_ID,
            ] {
                assert!(matches!(
                    register_preflight(
                        &consensus,
                        &client_table,
                        client_id,
                        ACTING_USER_ID,
                        &body,
                        0,
                        |_| true,
                    ),
                    PreflightOutcome::Reject(code) if code == IggyError::Unauthenticated.as_code()
                ));
                assert_eq!(client_table.borrow().get_epoch(client_id), None);
            }
        }
    }

    #[test]
    fn given_an_unleased_primary_when_checking_registration_should_defer_terminal_refusals() {
        let consensus = VsrConsensus::new(1, 0, 3, 0, ClientSpyBus::new(), LocalPipeline::new());
        consensus.init();
        let table = fresh_client_table();
        let registration = RegisterRequest {
            credential: CredentialProof::account(1, 1),
            bind_verifier: [0x5a; 32],
        }
        .to_bytes();
        table
            .borrow_mut()
            .commit_register(
                1,
                ACTING_USER_ID,
                [0x5a; 32],
                synthesize_register_reply(&consensus, 1, 17),
            )
            .unwrap();
        let register = |client, valid| {
            register_preflight(
                &consensus,
                &table,
                client,
                ACTING_USER_ID + 1,
                &registration,
                0,
                |_| valid,
            )
        };
        assert!(matches!(register(1, true), PreflightOutcome::NotReady));
        assert!(matches!(register(2, false), PreflightOutcome::NotReady));
        assert!(matches!(register(2, true), PreflightOutcome::Dispatch));
        grant_quorum_lease(&consensus);
        for outcome in [register(1, true), register(2, false)] {
            assert!(
                matches!(outcome, PreflightOutcome::Reject(code) if code == IggyError::Unauthenticated.as_code())
            );
        }
    }

    #[test]
    fn register_preflight_new_client_does_not_send_reply() {
        let consensus = leased_primary();

        let client_table = fresh_client_table();
        let client_id = message_bus::server_internal_client_id(0) - 1;

        let result = register_preflight(
            &consensus,
            &client_table,
            client_id,
            ACTING_USER_ID,
            &RegisterRequest {
                credential: CredentialProof::account(1, 1),
                bind_verifier: [0x5a; 32],
            }
            .to_bytes(),
            0,
            |_| true,
        );
        assert!(
            matches!(result, PreflightOutcome::Dispatch),
            "New client proceeds through consensus"
        );

        let sends = consensus.message_bus().client_sends.borrow();
        assert!(sends.is_empty(), "no reply for New client");
    }

    #[test]
    fn given_a_login_retry_when_replaying_should_stamp_this_replica_and_echo_the_request() {
        const VIEW: u32 = 3;
        const REGISTER_COMMIT: u64 = 17;
        const REQUEST_CHECKSUM: u128 = 0xABCD;
        let mut consensus =
            VsrConsensus::new(1, 0, 3, 0, ClientSpyBus::new(), LocalPipeline::new());
        consensus.set_view(VIEW);
        consensus.init();
        grant_quorum_lease(&consensus);
        let client_table = fresh_client_table();
        let client_id: u128 = 0xBEEF;
        let registration = synthesize_register_reply(&consensus, client_id, REGISTER_COMMIT);
        client_table
            .borrow_mut()
            .commit_register(client_id, ACTING_USER_ID, [0x5a; 32], registration)
            .unwrap();

        let PreflightOutcome::Replay(frame) = register_preflight(
            &consensus,
            &client_table,
            client_id,
            ACTING_USER_ID,
            &RegisterRequest {
                credential: CredentialProof::account(1, 1),
                bind_verifier: [0x5a; 32],
            }
            .to_bytes(),
            REQUEST_CHECKSUM,
            |_| true,
        ) else {
            panic!("a login retry must replay its registration");
        };

        let header =
            bytemuck::checked::try_from_bytes::<ReplyHeader>(&frame.as_slice()[..HEADER_SIZE])
                .expect("valid ReplyHeader");
        assert_eq!((header.cluster, header.view), (1, VIEW));
        assert_eq!(header.request_checksum, REQUEST_CHECKSUM);
        assert_eq!(
            (header.client, header.commit, header.operation),
            (client_id, REGISTER_COMMIT, Operation::Register)
        );
    }

    #[test]
    fn given_a_new_client_when_its_register_is_pending_or_the_table_is_full_should_not_dispatch() {
        const PENDING: u128 = 0xBEEF;
        const OTHER: u128 = 0xCAFE;
        let consensus = leased_primary();
        let body = RegisterRequest {
            credential: CredentialProof::account(1, 1),
            bind_verifier: [0x5a; 32],
        }
        .to_bytes();
        let preflight = |table: &RefCell<ClientTable>, client_id| {
            register_preflight(
                &consensus,
                table,
                client_id,
                ACTING_USER_ID,
                &body,
                0,
                |_| true,
            )
        };

        let full = RefCell::new(ClientTable::new(1));
        let registration = synthesize_register_reply(&consensus, OTHER, 17);
        full.borrow_mut()
            .commit_register(OTHER, ACTING_USER_ID, [0x5a; 32], registration)
            .unwrap();
        assert!(matches!(
            preflight(&full, PENDING),
            PreflightOutcome::Reject(code) if code == IggyError::TransientNotAccepted.as_code()
        ));

        let open = fresh_client_table();
        consensus.with_pipeline_mut(|pipeline| {
            pipeline.push(PipelineEntry::new(PrepareHeader {
                command: Command::Prepare,
                operation: Operation::Register,
                client: PENDING,
                op: 1,
                ..Default::default()
            }));
        });
        assert!(matches!(
            preflight(&open, PENDING),
            PreflightOutcome::NotReady
        ));
        assert!(matches!(
            preflight(&open, OTHER),
            PreflightOutcome::Dispatch
        ));
    }

    #[test]
    fn given_an_unsupported_protocol_when_evicting_should_name_the_accepted_window() {
        let consensus = leased_primary();
        let client_id: u128 = 0xBEEF;

        let message = build_incompatible_protocol_eviction_message(
            EvictionContext::from_consensus(&consensus),
            client_id,
        );

        let header = message.header();
        assert_eq!(header.command, Command::Eviction);
        assert_eq!(header.reason, EvictionReason::IncompatibleProtocol);
        assert_eq!((header.cluster, header.client), (1, client_id));
        assert_eq!(
            (
                header.server_protocol_version,
                header.server_protocol_version_min
            ),
            (IGGY_PROTOCOL_VERSION, IGGY_PROTOCOL_VERSION_MIN)
        );
    }

    // Fixture: register reply mirroring `commit_register` storage.
    // `register_commit` stamps the reply's op/commit (recency for eviction
    // ordering); the entry's epoch is minted by the table, not read from it.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the size of a reply header fits in a `u32`"
    )]
    fn synthesize_register_reply<B, P>(
        consensus: &VsrConsensus<B, P>,
        client_id: u128,
        register_commit: u64,
    ) -> Message<ReplyHeader>
    where
        B: MessageBus,
        P: Pipeline<Entry = PipelineEntry>,
    {
        let header_size = std::mem::size_of::<ReplyHeader>();
        let mut msg = Message::<ReplyHeader>::new(header_size);
        let header = bytemuck::checked::try_from_bytes_mut::<ReplyHeader>(
            &mut msg.as_mut_slice()[..header_size],
        )
        .expect("zeroed bytes are valid");
        *header = ReplyHeader {
            cluster: consensus.cluster(),
            size: header_size as u32,
            view: consensus.view(),
            command: Command::Reply,
            replica: consensus.replica(),
            client: client_id,
            op: register_commit,
            commit: register_commit,
            request: REGISTER_REQUEST_ID,
            operation: Operation::Register,
            ..ReplyHeader::default()
        };
        msg
    }

    // SendMessages reply fixture: advances the cached watermark.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the size of a reply header fits in a `u32`"
    )]
    fn synthesize_send_messages_reply<B, P>(
        consensus: &VsrConsensus<B, P>,
        client_id: u128,
        request: u64,
        commit: u64,
    ) -> Message<ReplyHeader>
    where
        B: MessageBus,
        P: Pipeline<Entry = PipelineEntry>,
    {
        let header_size = std::mem::size_of::<ReplyHeader>();
        let mut msg = Message::<ReplyHeader>::new(header_size);
        let header = bytemuck::checked::try_from_bytes_mut::<ReplyHeader>(
            &mut msg.as_mut_slice()[..header_size],
        )
        .expect("zeroed bytes are valid");
        *header = ReplyHeader {
            cluster: consensus.cluster(),
            size: header_size as u32,
            view: consensus.view(),
            command: Command::Reply,
            replica: consensus.replica(),
            client: client_id,
            op: commit,
            commit,
            request,
            operation: Operation::SendMessages,
            ..ReplyHeader::default()
        };
        msg
    }

    #[test]
    fn given_primary_that_observed_newer_view_when_checking_primary_gates_should_refuse() {
        let consensus = leased_primary();
        let client_table = fresh_client_table();
        assert!(is_settled_primary(&consensus));
        assert!(is_caught_up_primary(&consensus));
        assert!(is_caught_up_primary_except_barrier(&consensus));

        let newer_commit = CommitEntry::new(0, 0, 1, 5, 1, HeartbeatState::Busy, 1, 0);
        let _: crate::CommitOutcome = consensus.handle_commit(&newer_commit);
        assert!(consensus.has_observed_newer_view());
        assert!(consensus.is_normal());

        assert!(
            !is_settled_primary(&consensus),
            "primary that observed a newer view must not count as settled"
        );
        assert!(
            !is_caught_up_primary(&consensus),
            "primary that observed a newer view must not count as caught up"
        );
        assert!(
            !is_caught_up_primary_except_barrier(&consensus),
            "primary that observed a newer view must not pass barrier-exempt check"
        );
        assert!(
            matches!(
                request_preflight(
                    &consensus,
                    &client_table,
                    0xCAFE,
                    1,
                    1,
                    Operation::CreateStream,
                ),
                PreflightOutcome::NotReady
            ),
            "stale primary that observed a newer view must return NotReady instead of evicting"
        );
    }
}
