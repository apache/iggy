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

//! Write submission: the gate-serialized control-plane submit run on a
//! detached task, the awaited/fire-and-forget partition write paths, and the
//! session logout teardown.

use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use configs::cluster::ClusterConfig;
use consensus::MetadataHandle;
use futures::channel::oneshot;
use iggy_binary_protocol::consensus::Command;
use iggy_binary_protocol::primitives::partition_history::PartitionContext;
use iggy_binary_protocol::{GenericHeader, Operation, ReplyHeader, RoutedRequestHeader};
use iggy_common::IggyError;
use metadata::impls::metadata::StreamsFrontend;
use server_common::sharding::IggyNamespace;
use server_common::{MESSAGE_ALIGN, Message, iobuf::Frozen};
use tracing::warn;

use crate::dispatch::ClientOrigin;
use crate::dispatch::partition::{
    PartitionAdmission, PartitionRequester, dispatch_partition_request,
    resolve_delete_segments_truncate,
};
use crate::dispatch::session_ops::submit_logout_on_owner;
use crate::dispatch::submit::{
    PartitionCreate, await_created_partitions, committed_reply_commit, submit_before_partition_wait,
};
use crate::http::admission::admit_partition_write;
use crate::http::error::{PartitionWriteError, WriteError};
use crate::http::reply::{classify_partition_reply, committed_payload, eviction_error};
use crate::http::session::HttpSession;
use crate::http::state::{HttpInner, ensure_active_user};
use crate::http::wire::build_request_message;
use crate::reply_frame::transient_code;
use crate::rewrite::http_chain;
use crate::shell::ServerShard;
use crate::wire::request_body;

/// Replay cadence for a control-plane write answered with the pre-consensus
/// `TransientNotCommitted` frame (not-caught-up primary, pipeline pressure,
/// or a view-change cancel). Mirrors the binary SDKs' in-client replay loop
/// (each TCP/QUIC/WS client's `NOT_READY_RETRY_INTERVAL`):
/// those transports absorb the frame client-side, HTTP has no SDK loop, so
/// the server replays here for transport parity.
const TRANSIENT_RETRY_INTERVAL: Duration = Duration::from_millis(50);

/// Total replay budget for one control-plane write, mirroring the binary
/// SDKs' `RESPONSE_READ_TIMEOUT` bound on the same loop. On exhaustion the op
/// has still not entered consensus, so the caller gets a retryable 503, never
/// a terminal error. The partition wait of a committed create ends with the
/// same budget, counted from the start of the write.
const TRANSIENT_RETRY_DEADLINE: Duration = Duration::from_secs(30);

/// Run one authenticated control-plane write to commit and hand back the
/// committed reply `Message`, the request header, and any raw PAT token minted
/// along the way. Shared core of every HTTP write: [`submit_write`] decodes the
/// reply body for the stream/topic/user routes, while [`create_pat`] needs the
/// raw `Message` + request header to substitute the one-time token.
///
/// Control-plane writes are authorized in-apply on the metadata STM, so this
/// runs no pre-submit gate; it drives the gate-locked submit
/// ([`submit_gated`]) on a detached shard-0 task and awaits its outcome over a
/// oneshot. Axum drops this handler future the moment the HTTP client
/// disconnects, and detaching keeps the whole gate-held critical section off
/// that cancellable future -- the submit always runs to completion and a
/// disconnect only drops the receiver half.
///
/// The collide-into-`Duplicate` hazard this originally guarded (a drop landing
/// between the consensus commit and the id advance, leaving a committed op's
/// reply cached under an id the session still thought unused) is now closed at
/// the source: [`submit_gated`] burns the id at stamp time, so no exit -- or
/// cancellation -- can leave it reusable. Detaching remains correct for the
/// other reason above.
pub(in crate::http) async fn submit_committed(
    state: &HttpInner,
    session: &Rc<HttpSession>,
    operation: Operation,
    body: Bytes,
) -> Result<(RoutedRequestHeader, Message<GenericHeader>, Option<String>), WriteError> {
    // Control writes are authorized in-apply on the metadata STM: a denial
    // comes back as `Unauthorized` in the committed result section, which
    // `committed_payload` maps to a 403. No pre-submit gate here, so the
    // in-apply check is the single source of truth. Self-scoped PAT ops (which
    // the in-apply gate skips) reach here as any authenticated user, matching
    // legacy parity.
    let (result_slot, committed) = oneshot::channel();
    let shard = Rc::clone(&state.shard);
    let server_config = Arc::clone(&state.server_config);
    let task_session = Rc::clone(session);
    let watermarks = Rc::clone(&state.metadata_watermarks);
    // Taken before the gate and the commit: a relay cuts its attempt at
    // `FORWARD_ATTEMPT_TIMEOUT` after it sent the write, so a wait that
    // starts after a late commit must not run for its full length.
    let partition_wait_end = Instant::now() + TRANSIENT_RETRY_DEADLINE;
    // Detached so a client disconnect cannot abandon the gate mid-submit;
    // the write runs to completion regardless of handler liveness.
    compio::runtime::spawn(async move {
        let result = submit_gated(
            &shard,
            &server_config.cluster,
            &task_session,
            operation,
            &body,
            partition_wait_end,
        )
        .await;
        // Recorded here rather than after the await below, for the same reason
        // the submit is detached: a caller that disconnected mid-write still
        // committed the op, and its next request as this user must not be
        // served state older than what committed. Ordered before the wake, so a
        // read issued the instant the response lands already sees the mark.
        //
        // A follower with HTTP forwarding ON never runs this task: the
        // middleware relays the write and records the floor from the serving
        // primary's applied op instead (`http::forward::record_relayed_floor`).
        // One gap survives that split - a relayed 504 carrying
        // `TransientNotCommitted` is passed through untouched rather than
        // retried, because its op may still commit, and only a 2xx records a
        // floor. A write that did commit behind that code therefore leaves
        // none, until this caller's next committed write raises it.
        if let Ok((_, reply, _)) = &result
            && let Some(commit) = committed_reply_commit(reply)
        {
            watermarks.record(task_session.user_id, commit);
        }
        // A failed send means the handler died mid-await; the submit itself
        // already completed, which is the invariant that matters.
        let _: Option<()> = result_slot.send(result).ok();
    })
    .detach();
    // `Canceled` = the task was dropped before sending (runtime teardown), a
    // transient server condition like an unanswered submit.
    let outcome = committed.await.map_err(|_| WriteError::Unavailable)?;
    // An eviction means this session's VSR slot is gone: forget the entry so
    // the caller's next request re-registers instead of 401-looping on it.
    if matches!(&outcome, Err(WriteError::Evicted(_))) {
        state.forget_session(session);
    }
    outcome
}

/// Gate-locked core of [`submit_committed`], run on a task the HTTP client
/// cannot cancel: serializes this session's writes behind its gate and holds
/// it across the submit so request ids reach the primary strictly in order.
///
/// The id is BURNED as soon as it is stamped into a request: it advances once,
/// up front, and no exit path can hand it to a later operation. A transient
/// frame is still replayed in place under that same id (see
/// [`TRANSIENT_RETRY_INTERVAL`]) -- replaying the identical request is what
/// dedup exists for -- but once this call returns, the id is spent.
///
/// It used to advance only on a genuine committed `Reply`, leaving the id free
/// after an unanswered submit, a `TransientNotCommitted` frame, or an
/// eviction. Under the old depth-1 contiguity rule that reuse was mandatory:
/// the next accepted request had to be `committed + 1`, so a
/// consumed-but-uncommitted id wedged the session on `RequestGap`. The client
/// table now dedups on a watermark instead -- `request > watermark` is New, so
/// gaps are free and `RequestGap` no longer exists -- which inverts the
/// requirement. Reusing the id became a wrong-answer hazard: the frame that
/// released it may still have committed (a view-change-canceled prepare can
/// reach quorum and be inherited by the new primary, which is exactly why the
/// budget-exhausted arm reports `TransientNotCommitted`), and then the reused
/// id sits at or below the watermark, so the caller's NEXT and DIFFERENT
/// operation is answered from the dedup cache with the previous operation's
/// reply -- under a 2xx, since the create endpoints return 204 and never
/// inspect the payload.
///
/// An eviction still means the session is dead: mapped to 401, and
/// [`submit_committed`] then forgets the entry so the caller's retry
/// re-registers cleanly.
///
/// The [`http_chain`] stages run here before consensus, mirroring the TCP
/// dispatch path: the PAT rewrite mints a raw token and replicates only its hash
/// (`CreatePersonalAccessToken`), the user-password rewrite hashes the new
/// password and, for `ChangePassword`, strips the current one and verifies it
/// against the stored hash (`CreateUser` / `ChangePassword`), the static bounds
/// admit every options block through the catalog, and the secret options
/// rewrite replaces a stream key with its wrap set (`CreateStream`). The
/// header this gateway builds leaves `request_checksum` zero, so no digest of
/// the original body rides the prepare either, and no plaintext secret from
/// an HTTP write enters consensus. A further resolution handles
/// `DeleteSegments`, which is not itself a consensus op: it is rewritten to the
/// metadata `TruncatePartition` that commits the trim (see
/// [`resolve_delete_segments_truncate`]), so the truncate rides
/// this session's gate id. A rejection (a malformed body or an unresolved
/// delete-segments namespace) still spends the id like any other exit. A failed
/// current-password check is not a rejection here: the op still commits with an
/// emptied new-password sentinel that the replicated apply grades to
/// `InvalidCredentials` (see `verify_and_rewrite_change_password`).
///
/// The committed success of a create that adds partitions returns only after
/// [`await_created_partitions`], as on the binary transports. That wait runs
/// after the gate is released, and it ends at `partition_wait_end` at the
/// latest. The create is committed by then, so the reply leaves unchanged and
/// a request that follows it can find a partition that is not built yet.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "a submit is answered with a `Reply` or an `Eviction`, and every other `Command` is refused as `InvalidCommand`"
)]
async fn submit_gated(
    shard: &Rc<ServerShard>,
    cluster: &ClusterConfig,
    session: &HttpSession,
    operation: Operation,
    body: &[u8],
    partition_wait_end: Instant,
) -> Result<(RoutedRequestHeader, Message<GenericHeader>, Option<String>), WriteError> {
    let mut next_request_id = session.gate.lock().await;
    let _: u64 = ensure_active_user(shard, session.user_id, &session.credential)
        .map_err(WriteError::Rejected)?;
    // Burn the id at stamp time: every exit below (rewrite rejection,
    // unresolved delete-segments, unanswered submit, exhausted transient
    // budget, eviction) then leaves it spent rather than handing it to a
    // later, different operation. See the doc block for why reuse was
    // mandatory under contiguity and is a wrong-answer hazard under the
    // watermark.
    let request_id = *next_request_id;
    *next_request_id += 1;
    let message = build_request_message(
        operation,
        session.client_id,
        session.session,
        request_id,
        body,
    );
    let (message, raw_token) =
        http_chain(shard, session.user_id, cluster, message).map_err(WriteError::Rejected)?;
    let deadline = Instant::now() + TRANSIENT_RETRY_DEADLINE;
    // `DeleteSegments` is not itself a consensus op: resolve it to the metadata
    // `TruncatePartition` that commits the trim before it reaches consensus,
    // mirroring the TCP dispatch. The truncate rides this session's burned
    // gate id; an unresolved namespace releases the gate with the id already
    // spent, like a rejected rewrite.
    let message = if message.header().operation == Operation::DeleteSegments {
        resolve_delete_segments_with_retry(shard, session, &message, deadline).await?
    } else {
        message
    };
    let request_header = *message.header();
    let create = PartitionCreate::named_by(&message);
    let mut request = message;
    let mut saw_not_committed = false;
    let reply = loop {
        // Retry the same rewritten body: a newly minted PAT token could differ
        // from the token hash protected by the first receipt.
        if let Err(error) = ensure_active_user(shard, session.user_id, &session.credential) {
            return Err(WriteError::Rejected(if saw_not_committed {
                IggyError::TransientNotCommitted
            } else {
                error
            }));
        }
        let retry_request = request.clone();
        // A missing verdict leaves the outcome unknown, as a canceled prepare does.
        let transient = match submit_before_partition_wait(shard, request).await {
            Some(reply) => {
                let transient = (reply.header().command == Command::Reply)
                    .then(|| transient_code(&reply))
                    .flatten();
                let Some(transient) = transient else {
                    break reply;
                };
                transient
            }
            None => IggyError::TransientNotCommitted,
        };
        saw_not_committed |= matches!(transient, IggyError::TransientNotCommitted);
        // This node is a normal backup now, and replaying here cannot reach
        // the primary. 58 tells the relay that sent it here, or the caller,
        // that nothing was admitted, unless an earlier frame was 57.
        if matches!(transient, IggyError::NotPrimary) {
            return Err(WriteError::Rejected(if saw_not_committed {
                IggyError::TransientNotCommitted
            } else {
                IggyError::TransientNotAccepted
            }));
        }
        // Pre-consensus transient frame: replay the SAME request id, mirroring
        // the binary SDKs' in-client loop. Safe to replay - the dominant
        // emissions never entered the pipeline, and the view-change cancel is
        // dedup-idempotent (the client table serves the cached reply). The
        // gate stays held across the replay on purpose: the request keeps its
        // serialization turn, and a queued same-session write would only hit
        // the same transient.
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            // Budget exhausted: surface the transient code (never the
            // catch-all 400), sticky across frames: a 503 when nothing was
            // admitted, else the 504 unknown outcome. Once ANY frame was
            // `TransientNotCommitted` the op may still commit cluster-wide (a
            // view-change-canceled prepare can reach quorum and be inherited
            // by the new primary), so a later `TransientNotAccepted` frame -
            // this node losing the primary role mid-replay - must not
            // downgrade it: `TransientNotAccepted` licenses a forwarding
            // follower to re-issue at the new primary under a fresh session,
            // which would double-apply the possibly-committed op.
            return Err(WriteError::Rejected(if saw_not_committed {
                IggyError::TransientNotCommitted
            } else {
                transient
            }));
        }
        compio::time::sleep(TRANSIENT_RETRY_INTERVAL.min(remaining)).await;
        request = retry_request;
    };

    match reply.header().command {
        Command::Reply => {
            // Already burned at stamp time; release the gate so the next
            // write on this session can take its turn.
            drop(next_request_id);
            // After the release: the wait can last as long as a partition
            // build, and the gate would stall every write of this login.
            if let Some(create) = &create {
                // A wait that ends here drops its reply receivers only: the
                // owners end their holds as they do after a read timeout.
                let _: Option<()> = compio::time::timeout(
                    partition_wait_end.saturating_duration_since(Instant::now()),
                    await_created_partitions(shard, create, &reply),
                )
                .await
                .ok();
            }
            Ok((request_header, reply, raw_token))
        }
        Command::Eviction => Err(WriteError::Evicted(eviction_error(&reply))),
        _ => Err(WriteError::Rejected(IggyError::InvalidCommand)),
    }
}

/// Resolve an HTTP `DeleteSegments` request into its metadata `TruncatePartition`
/// message, retrying transient pre-consensus refusals within `deadline`.
async fn resolve_delete_segments_with_retry(
    shard: &Rc<ServerShard>,
    session: &HttpSession,
    message: &Message<RoutedRequestHeader>,
    deadline: Instant,
) -> Result<Message<RoutedRequestHeader>, WriteError> {
    let template = *message.header();
    loop {
        match resolve_delete_segments_truncate(
            shard,
            &template,
            session.client_id,
            session.session,
            request_body(message),
        )
        .await
        {
            Ok(resolved) => return Ok(resolved),
            Err(IggyError::TransientNotAccepted) => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(WriteError::Rejected(IggyError::TransientNotAccepted));
                }
                compio::time::sleep(TRANSIENT_RETRY_INTERVAL.min(remaining)).await;
                let _: u64 = ensure_active_user(shard, session.user_id, &session.credential)
                    .map_err(WriteError::Rejected)?;
            }
            Err(error) => return Err(WriteError::Rejected(error)),
        }
    }
}

/// Run one authenticated control-plane write end to end and return the committed
/// reply's typed payload. Wraps [`submit_committed`] and decodes the reply body
/// via [`committed_payload`]: `create_stream` decodes the payload into an entity,
/// the update/delete routes ignore it (it is empty) and answer 204.
pub(in crate::http) async fn submit_write(
    state: &HttpInner,
    session: &Rc<HttpSession>,
    operation: Operation,
    body: Bytes,
) -> Result<Bytes, WriteError> {
    let (_request_header, reply, _raw_token) =
        submit_committed(state, session, operation, body).await?;
    Ok(Bytes::copy_from_slice(committed_payload(&reply)?))
}

/// Tear down a caller's session for `DELETE /users/logout`: submit the VSR
/// `Logout` that ends its logical session on every replica, then forget the
/// local entry and reply target. Partition retirement releases the shared slot.
///
/// Best-effort: a transient submit failure is logged and the local entry is
/// dropped anyway. An orphaned slot remains until lease expiry and retirement.
/// The bearer is not
/// revoked here - this listener's JWT half is issue+verify only, with no
/// revocation list - so the SDK dropping the token client-side is what ends the
/// credential; a caller that re-presents it just re-registers a fresh session.
pub(in crate::http) async fn logout_session(state: &HttpInner, session: &Rc<HttpSession>) {
    // Synthetic request id: the logout apply keys on (client, session) only and
    // is terminal for this session, so it needs no gate-issued id at all
    // (mirrors the disconnect path's `u64::MAX`).
    const LOGOUT_REQUEST_ID: u64 = u64::MAX;
    // Detached for the same reason as `submit_committed`: the submit drives
    // shared consensus machinery, and axum drops this handler future on
    // client disconnect. A cancel mid-await used to strand consensus state;
    // the detached task always drives the Logout to completion.
    let (result_slot, done) = oneshot::channel();
    let shard = Rc::clone(&state.shard);
    let vsr_client_id = session.client_id;
    let vsr_session = session.session;
    compio::runtime::spawn(async move {
        let result =
            submit_logout_on_owner(&shard, vsr_client_id, vsr_session, LOGOUT_REQUEST_ID).await;
        // A failed send means the handler was dropped; the Logout still ran.
        let _: Option<()> = result_slot.send(result).ok();
    })
    .detach();
    match done.await {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => warn!(
            ?error,
            "server HTTP: VSR Logout submit failed; session remains until lease expiry"
        ),
        Err(_canceled) => warn!(
            "server HTTP: VSR Logout task dropped before replying; session remains until lease expiry"
        ),
    }
    state.forget_session(session);
}

/// Choose the partition of a write by `client_id` once and fix its context:
/// the given one, else the context current on this node. A relayed write
/// reaches the primary with both, so a retry turn never places it again. The
/// node that serves the write checks it again under the caller's session.
pub(in crate::http) fn capture_partition_write(
    state: &HttpInner,
    client_id: u128,
    operation: Operation,
    body: &[u8],
    context: Option<PartitionContext>,
) -> Result<(IggyNamespace, PartitionContext), PartitionWriteError> {
    let namespace = IggyNamespace::from_raw(
        crate::namespace::resolve_partition_request_namespace(
            &state.shard,
            operation,
            body,
            client_id,
        )
        .map_err(PartitionWriteError::Rejected)?,
    );
    let metadata = crate::dispatch::partition::partition_write_metadata(
        state.shard.plane.metadata().mux_stm.streams(),
        namespace,
        body,
        client_id,
        operation,
    )
    .map_err(PartitionWriteError::Rejected)?;
    let context = context
        .unwrap_or_else(|| metadata.context(state.shard.plane.metadata().applied_frontier().get()));
    Ok((namespace, context))
}

/// Dispatch a captured write on this node and wait for its committed reply
/// until `deadline`. On expiry the caller gets 504 and must treat the outcome
/// as unknown: the prepare may still commit after the wait gave up, so the
/// server never retries on the caller's behalf.
pub(in crate::http) async fn partition_write_replicated(
    state: &HttpInner,
    session: &HttpSession,
    operation: Operation,
    body: &[u8],
    namespace: IggyNamespace,
    context: PartitionContext,
    deadline: Instant,
) -> Result<(Frozen<MESSAGE_ALIGN>, ReplyHeader), PartitionWriteError> {
    partition_write(
        state,
        session,
        PartitionWrite {
            operation,
            body,
            namespace,
            context,
        },
        deadline,
        &mut None,
    )
    .await
}

/// One write to a partition: its operation, its body, and the partition and
/// metadata it was resolved against.
struct PartitionWrite<'a> {
    operation: Operation,
    body: &'a [u8],
    namespace: IggyNamespace,
    context: PartitionContext,
}

async fn partition_write(
    state: &HttpInner,
    session: &HttpSession,
    PartitionWrite {
        operation,
        body,
        namespace,
        context,
    }: PartitionWrite<'_>,
    deadline: Instant,
    dispatched: &mut Option<oneshot::Sender<Result<(), PartitionWriteError>>>,
) -> Result<(Frozen<MESSAGE_ALIGN>, ReplyHeader), PartitionWriteError> {
    let namespace = namespace.inner();
    let gate = session.partition_gate(namespace);
    // The group retains one receipt per session. Keep its lane occupied through
    // the reply wait, including when NoAck has already returned after dispatch.
    let _partition_guard = compio::time::timeout(
        deadline.saturating_duration_since(Instant::now()),
        gate.lock(),
    )
    .await
    .map_err(|_| PartitionWriteError::Rejected(IggyError::TransientNotAccepted))?;
    let _in_flight = admit_partition_write(&session.in_flight_writes, &state.in_flight_writes)?;
    ensure_in_process_reply_target(state, session);
    let request_id = {
        let mut next_id = session.data_gate.lock().await;
        let _: u64 = ensure_active_user(&state.shard, session.user_id, &session.credential)
            .map_err(PartitionWriteError::Rejected)?;
        let request_id = *next_id;
        *next_id = next_id
            .checked_add(1)
            .ok_or(PartitionWriteError::Unavailable)?;
        request_id
    };
    let message = build_request_message(
        operation,
        session.client_id,
        session.session,
        request_id,
        body,
    );
    let message = message.transmute_header(|header, routed: &mut RoutedRequestHeader| {
        *routed = header;
        routed.partition_incarnation = context.incarnation;
        routed.owner_generation = context.owner_generation;
        routed.minimum_metadata_op = context.metadata_op;
    });
    let (guard, receiver) = state
        .shard
        .bus
        .clients()
        .install_reply_slot(session.client_id, request_id)
        .map_err(|error| {
            warn!(
                ?error,
                ?operation,
                "server HTTP: partition write reply slot install failed"
            );
            PartitionWriteError::Unavailable
        })?;
    let attachment = session.attachment.borrow().clone();
    let mut admitted = false;
    let outcome =
        compio::time::timeout(deadline.saturating_duration_since(Instant::now()), async {
            let admission = dispatch_partition_request(
                &state.shard,
                message,
                PartitionRequester {
                    vsr_client_id: session.client_id,
                    bound_session: session.session,
                    origin: ClientOrigin::capture(&state.shard.bus, session.client_id),
                    acting_user_id: Some(session.user_id),
                },
                Some((session.client_id, attachment)),
                Some(namespace),
                None,
            )
            .await;
            admitted = admission == PartitionAdmission::Admitted;
            // A deny is already in the reply slot, so NoAck answers it below.
            if admitted && let Some(dispatched) = dispatched.take() {
                // A failed send means the caller stopped waiting; the write
                // goes on.
                let _: Option<()> = dispatched.send(Ok(())).ok();
            }
            receiver.await
        })
        .await;
    drop(guard);
    match outcome {
        Ok(Ok(reply)) => {
            let reply = reply.into_contiguous();
            classify_partition_reply(&reply).map(|header| (reply, header))
        }
        // The deadline passed in a wait of the dispatch, before the partition
        // plane took the write. Nothing can commit, so the caller may send
        // the write again.
        Err(_) if !admitted => Err(PartitionWriteError::Rejected(
            IggyError::TransientNotAccepted,
        )),
        Ok(Err(_)) | Err(_) => Err(PartitionWriteError::Timeout(operation)),
    }
}

/// Return once the partition plane takes the write, while a detached task holds
/// the partition gate until the reply or deadline. A deny before the partition
/// returns as an error. A 202 still carries no commit guarantee, and the plane
/// can still refuse the write.
pub(in crate::http) async fn produce_unacked(
    state: &Rc<HttpInner>,
    session: &Rc<HttpSession>,
    body: Bytes,
    namespace: IggyNamespace,
    context: PartitionContext,
    deadline: Instant,
) -> Result<(), PartitionWriteError> {
    let state = Rc::clone(state);
    let session = Rc::clone(session);
    let (sent, dispatched) = oneshot::channel();
    compio::runtime::spawn(async move {
        let mut sent = Some(sent);
        let result = partition_write(
            &state,
            &session,
            PartitionWrite {
                operation: Operation::SendMessages,
                body: &body,
                namespace,
                context,
            },
            deadline,
            &mut sent,
        )
        .await;
        if let Some(sent) = sent {
            // A failed send means the caller stopped waiting.
            let _: Option<()> = sent.send(result.map(|_| ())).ok();
        } else if let Err(error) = result {
            tracing::debug!(
                ?error,
                "server HTTP: unacked produce resolved without a committed reply"
            );
        }
    })
    .detach();
    dispatched
        .await
        .map_err(|_| PartitionWriteError::Unavailable)?
}

/// Install this session's in-process reply target on first data-plane use.
///
/// The registry key is the session's shard-0 client id, and a write captures
/// this entry as its `ClientOrigin`, so its partition reply lands here and
/// resolves the request-keyed slot.
/// `None` from the registry means the key is already occupied; treat it as
/// installed but leave the token unset so this session never tears down an
/// entry it does not own.
fn ensure_in_process_reply_target(state: &HttpInner, session: &HttpSession) {
    if session.registry_token.get().is_some() {
        return;
    }
    if let Some(token) = state
        .shard
        .bus
        .clients()
        .insert_in_process(session.client_id)
    {
        session.registry_token.set(Some(token));
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::*;
    use crate::consumer_group::lease::SessionActivity;
    use crate::dispatch::test_support::{prepare_message, register_reply, request_message};
    use crate::http::reads::tests::{read_state, read_state_on};
    use crate::http::session::FIRST_REQUEST_ID;
    use crate::http::state::HttpState;
    use consensus::Plane;
    use futures::{FutureExt as _, poll};
    use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
    use iggy_binary_protocol::requests::segments::DeleteSegmentsRequest;
    use iggy_binary_protocol::requests::streams::CreateStreamRequest;
    use iggy_binary_protocol::requests::topics::{
        CreateTopicRequest, CreateTopicWithAssignmentsRequest,
    };
    use iggy_binary_protocol::requests::users::login_register::CredentialProof;
    use iggy_binary_protocol::{
        ConsumerSession, PrepareHeader, WireDecode, WireEncode, WireIdentifier, WireName,
        WireOptions,
    };
    use iggy_common::defaults::DEFAULT_ROOT_USER_ID;
    use metadata::stm::StateMachine as _;
    use metadata::stm::stream::TruncatePartitionRequest;
    use metadata::stm::user::{ROOT_USER_ACCESS_REVISION, ROOT_USER_CREATED_AT_MICROS};
    use server_common::sharding::{PartitionLocation, ShardId};
    use shard::shards_table::ShardsTable;
    use shard::{
        LifecycleFrame, PartitionRead, PartitionReadReply, Receiver, ShardFrame, shard_channel,
    };
    use std::cell::{Cell, RefCell};
    use std::mem::size_of;
    use std::pin::pin;
    use tokio::sync::Mutex;

    #[compio::test]
    async fn given_no_reply_owner_when_metadata_replays_should_not_fire_http_slot() {
        const CLIENT: u128 = 41;
        const SESSION: u64 = 1;
        const REQUEST: u64 = 7;
        let state = read_state();
        let metadata = state.shard.plane.metadata();
        metadata
            .client_table
            .borrow_mut()
            .commit_register(CLIENT, 0, [0x5a; 32], register_reply(CLIENT, SESSION))
            .unwrap();
        let committed = register_reply(CLIENT, SESSION + 1).transmute_header(
            |mut header, reply: &mut ReplyHeader| {
                header.operation = Operation::CreateStream;
                header.request = REQUEST;
                header.op = SESSION + 1;
                header.size = u32::try_from(size_of::<ReplyHeader>()).unwrap();
                *reply = header;
            },
        );
        metadata
            .client_table
            .borrow_mut()
            .commit_reply(CLIENT, 0, committed);
        state.shard.bus.clients().insert_in_process(CLIENT).unwrap();
        let (_slot, mut unrelated) = state
            .shard
            .bus
            .clients()
            .install_reply_slot(CLIENT, REQUEST)
            .unwrap();
        let request = request_message(Operation::CreateStream, CLIENT, SESSION, REQUEST, &[]);
        metadata.on_request(request.clone()).await;
        assert!(
            matches!(unrelated.try_recv(), Ok(None)),
            "a replay without its request owner must not fill an HTTP slot"
        );
        let reply = metadata.submit_request_in_process(request).await.unwrap();
        assert_eq!(reply.header().command, Command::Reply);
        assert!(
            matches!(unrelated.try_recv(), Ok(None)),
            "the legitimate metadata RPC returns through its carried receiver"
        );
    }

    #[compio::test]
    async fn given_no_reply_owner_when_metadata_evicts_should_not_fire_http_slot() {
        const CLIENT: u128 = 42;
        let state = read_state();
        state.shard.bus.clients().insert_in_process(CLIENT).unwrap();
        // An eviction has no request. The old raw-header lookup reads its reserved zeroes.
        let (_slot, mut unrelated) = state
            .shard
            .bus
            .clients()
            .install_reply_slot(CLIENT, 0)
            .unwrap();
        let request = request_message(Operation::CreateStream, CLIENT, 1, 1, &[]);
        state
            .shard
            .plane
            .metadata()
            .on_request(request.clone())
            .await;
        assert!(
            matches!(unrelated.try_recv(), Ok(None)),
            "an eviction without its request owner must not fill any HTTP slot"
        );
        let reply = state
            .shard
            .plane
            .metadata()
            .submit_request_in_process(request)
            .await
            .unwrap();
        assert_eq!(reply.header().command, Command::Eviction);
    }

    /// A login whose create of a one-partition topic is committed under
    /// `FIRST_REQUEST_ID`, while the owner shard of the new partition has not
    /// answered for it.
    struct PendingCreate {
        state: HttpState,
        session: HttpSession,
        owner_inbox: Receiver<ShardFrame>,
        _owner_replies: Receiver<ShardFrame>,
        topic_body: Bytes,
    }

    impl PendingCreate {
        const CLIENT: u128 = 43;
        /// The session that `prepare_message` stamps.
        const SESSION: u64 = 1;
        const CREATE_OP: u64 = 7;

        fn new() -> Self {
            let (sender, owner_inbox, owner_replies) = shard_channel(0, 1, 1);
            let state = read_state_on(Some(sender), None);
            let metadata = state.shard.plane.metadata();
            metadata
                .mux_stm
                .update(prepare_message(
                    Operation::CreateStream,
                    0,
                    1,
                    &Self::stream("stream"),
                ))
                .unwrap();
            let attachment = {
                let mut client_table = metadata.client_table.borrow_mut();
                client_table
                    .commit_register(
                        Self::CLIENT,
                        DEFAULT_ROOT_USER_ID,
                        [0x5a; 32],
                        register_reply(Self::CLIENT, Self::SESSION),
                    )
                    .unwrap();
                client_table
                    .attach_session(Self::CLIENT, Self::SESSION, DEFAULT_ROOT_USER_ID)
                    .unwrap()
            };
            let session = HttpSession {
                attachment: RefCell::new(attachment),
                activity: Rc::new(SessionActivity::new(
                    ConsumerSession {
                        client_id: Self::CLIENT,
                        session: Self::SESSION,
                    },
                    u64::MAX,
                )),
                key: String::new(),
                client_id: Self::CLIENT,
                session: Self::SESSION,
                user_id: DEFAULT_ROOT_USER_ID,
                credential: CredentialProof::account(
                    ROOT_USER_CREATED_AT_MICROS,
                    ROOT_USER_ACCESS_REVISION,
                ),
                expiry: u64::MAX,
                gate: Mutex::new(FIRST_REQUEST_ID),
                data_gate: Mutex::new(FIRST_REQUEST_ID),
                partition_gates: RefCell::default(),
                registry_token: Cell::new(None),
                in_flight_writes: Cell::new(0),
            };
            let topic = CreateTopicWithAssignmentsRequest {
                request: CreateTopicRequest {
                    stream_id: WireIdentifier::numeric(0),
                    partitions_count: 1,
                    name: WireName::new("topic").unwrap(),
                    options: WireOptions::empty(),
                },
                derived_options: WireOptions::empty(),
                partitions: vec![CreatedPartitionAssignment {
                    initial_view: 0,
                    partition_id: 0,
                    consensus_group_id: 1,
                    members: Vec::new(),
                }],
                initial_segments_count: 1,
            };
            let fixture = Self {
                state,
                session,
                owner_inbox,
                _owner_replies: owner_replies,
                topic_body: topic.request.to_bytes(),
            };
            fixture.commit(
                Operation::CreateTopicWithAssignments,
                FIRST_REQUEST_ID,
                Self::CREATE_OP,
                &topic.to_bytes(),
            );
            fixture
        }

        /// A `SendMessages` to the partition of the topic. That partition
        /// has no routing row, so the dispatch asks its owner first.
        async fn send_messages(
            &self,
        ) -> Result<(Frozen<MESSAGE_ALIGN>, ReplyHeader), PartitionWriteError> {
            const DEADLINE: Duration = Duration::from_millis(50);
            partition_write_replicated(
                &self.state,
                &self.session,
                Operation::SendMessages,
                &[],
                IggyNamespace::new(0, 0, 0),
                PartitionContext::default(),
                Instant::now() + DEADLINE,
            )
            .await
        }

        fn stream(name: &str) -> Bytes {
            CreateStreamRequest {
                name: WireName::new(name).unwrap(),
                options: WireOptions::empty(),
            }
            .to_bytes()
        }

        /// Commits a write of the session whose reply never reached the
        /// caller, so the submit of that request id gets the cached reply.
        fn commit(&self, operation: Operation, request: u64, op: u64, body: &[u8]) {
            let metadata = self.state.shard.plane.metadata();
            let prepare = prepare_message(operation, Self::CLIENT, request, body).transmute_header(
                |old, header: &mut PrepareHeader| {
                    *header = old;
                    header.op = op;
                },
            );
            metadata::apply_committed_prepare(
                &*metadata.mux_stm,
                &metadata.client_table,
                true,
                |_| {},
                prepare,
            );
        }
    }

    #[compio::test]
    async fn given_a_lagging_owner_when_deleting_segments_should_retry_with_the_same_request() {
        let fixture = PendingCreate::new();
        let namespace = IggyNamespace::new(0, 0, 0);
        let created_revision = fixture
            .state
            .shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .created_revision_for_namespace(namespace)
            .unwrap();
        fixture.state.shard.shards_table().insert(
            namespace,
            PartitionLocation::new(ShardId::new(0), created_revision),
        );
        let body = DeleteSegmentsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: 0,
            segments_count: 2,
        }
        .to_bytes();
        let request = build_request_message(
            Operation::DeleteSegments,
            PendingCreate::CLIENT,
            PendingCreate::SESSION,
            FIRST_REQUEST_ID + 1,
            &body,
        );
        let mut resolve = pin!(resolve_delete_segments_with_retry(
            &fixture.state.shard,
            &fixture.session,
            &request,
            Instant::now() + Duration::from_secs(2),
        ));
        let owner = async {
            for lagging in [true, false] {
                let ShardFrame::Lifecycle(LifecycleFrame::PartitionRead {
                    read: PartitionRead::Primary,
                    reply,
                    ..
                }) = fixture.owner_inbox.recv().await.unwrap()
                else {
                    panic!("expected a partition primary lookup");
                };
                reply
                    .try_send(PartitionReadReply::Primary {
                        configuration_epoch: 0,
                        view: 0,
                        primary: 0,
                    })
                    .unwrap();
                let ShardFrame::Lifecycle(LifecycleFrame::PartitionRead {
                    read: PartitionRead::ResolveSegmentDeleteOffset { count: 2 },
                    reply: offset_reply,
                    ..
                }) = fixture.owner_inbox.recv().await.unwrap()
                else {
                    panic!("expected an offset lookup");
                };
                offset_reply
                    .try_send(PartitionReadReply::SegmentDeleteOffset {
                        up_to_offset: Some(if lagging { 7 } else { 17 }),
                        lagging,
                        created_revision,
                    })
                    .unwrap();
            }
        };
        futures::select_biased! {
            () = owner.fuse() => {},
            _ = resolve.as_mut().fuse() => panic!("resolution finished before the retry"),
        }
        let Ok(resolved) = resolve.await else {
            panic!("the second offset lookup should succeed")
        };
        assert_eq!(resolved.header().operation, Operation::TruncatePartition);
        assert_eq!(resolved.header().request, request.header().request);
        let truncate = TruncatePartitionRequest::decode_from(request_body(&resolved)).unwrap();
        assert_eq!(truncate.up_to_offset, 17);
        assert_eq!(truncate.expected_history, Some(created_revision));
    }

    /// The owner shard of the new partition has not answered, so the create
    /// waits. The next write of the same login must not wait behind it.
    #[compio::test]
    async fn given_committed_create_over_http_when_the_build_is_pending_should_release_the_session_gate()
     {
        const NEXT_REQUEST_ID: u64 = FIRST_REQUEST_ID + 1;
        const NEXT_OP: u64 = PendingCreate::CREATE_OP + 1;
        let fixture = PendingCreate::new();
        let mut created = pin!(submit_gated(
            &fixture.state.shard,
            &fixture.state.server_config.cluster,
            &fixture.session,
            Operation::CreateTopic,
            &fixture.topic_body,
            Instant::now() + TRANSIENT_RETRY_DEADLINE,
        ));
        assert!(
            poll!(created.as_mut()).is_pending(),
            "the create waits for the owner of its partition"
        );
        let Ok(ShardFrame::Lifecycle(LifecycleFrame::PartitionRead {
            read: PartitionRead::Primary,
            reply: built,
            ..
        })) = fixture.owner_inbox.try_recv()
        else {
            panic!("the owner is asked for the new partition");
        };

        let next_body = PendingCreate::stream("next");
        fixture.commit(
            Operation::CreateStream,
            NEXT_REQUEST_ID,
            NEXT_OP,
            &next_body,
        );
        let Some(Ok((_, next_reply, _))) = submit_gated(
            &fixture.state.shard,
            &fixture.state.server_config.cluster,
            &fixture.session,
            Operation::CreateStream,
            &next_body,
            Instant::now() + TRANSIENT_RETRY_DEADLINE,
        )
        .now_or_never() else {
            panic!("the next write of the session must pass the gate while the create waits");
        };
        assert_eq!(committed_reply_commit(&next_reply), Some(NEXT_OP));
        assert!(
            poll!(created.as_mut()).is_pending(),
            "the create still waits for its partition"
        );

        built
            .try_send(PartitionReadReply::Primary {
                configuration_epoch: 0,
                view: 0,
                primary: 0,
            })
            .unwrap();
        let Ok((_, create_reply, _)) = created.await else {
            panic!("the create is committed");
        };
        assert_eq!(
            committed_reply_commit(&create_reply),
            Some(PendingCreate::CREATE_OP)
        );
    }

    /// The write waits for the owner of a partition without a routing row. A
    /// deadline that ends in that wait is before the partition plane took the
    /// write, so the caller gets the retryable refusal and not the unknown
    /// outcome.
    #[compio::test]
    async fn given_partition_write_over_http_when_the_deadline_ends_before_dispatch_should_refuse_as_transient()
     {
        let fixture = PendingCreate::new();

        let outcome = fixture.send_messages().await;

        assert!(
            matches!(
                outcome,
                Err(PartitionWriteError::Rejected(
                    IggyError::TransientNotAccepted
                ))
            ),
            "a write that reached no partition is safe to send again"
        );
        let frames: Vec<_> = std::iter::from_fn(|| fixture.owner_inbox.try_recv().ok()).collect();
        assert!(
            matches!(
                frames.as_slice(),
                [ShardFrame::Lifecycle(LifecycleFrame::PartitionRead {
                    read: PartitionRead::Primary,
                    ..
                })]
            ),
            "the deadline ended in the wait for the owner, before any submit"
        );
    }

    /// The partition plane took the write and no reply came before the
    /// deadline. The write can still commit, so the caller gets the unknown
    /// outcome and not a refusal that invites a second send.
    #[compio::test]
    async fn given_partition_write_over_http_when_the_deadline_ends_after_dispatch_should_report_an_unknown_outcome()
     {
        let fixture = PendingCreate::new();
        let mut write = pin!(fixture.send_messages());
        assert!(
            poll!(write.as_mut()).is_pending(),
            "the write waits for the owner of its partition"
        );
        let Ok(ShardFrame::Lifecycle(LifecycleFrame::PartitionRead {
            read: PartitionRead::Primary,
            reply: owner,
            ..
        })) = fixture.owner_inbox.try_recv()
        else {
            panic!("the owner is asked for the partition");
        };
        owner
            .try_send(PartitionReadReply::Primary {
                configuration_epoch: 0,
                view: 0,
                primary: 0,
            })
            .unwrap();

        let outcome = write.await;

        assert!(
            matches!(
                outcome,
                Err(PartitionWriteError::Timeout(Operation::SendMessages))
            ),
            "a write that the partition plane took may commit after the deadline"
        );
        assert!(
            fixture.owner_inbox.try_recv().is_ok(),
            "the owner got the write before the deadline ended"
        );
    }

    /// A relay cuts its attempt soon after the budget of the write. A create
    /// that commits at the end of that budget must not add its partition wait.
    #[compio::test]
    async fn given_committed_create_over_http_when_the_wait_budget_ended_should_reply_without_the_build()
     {
        /// Far below the read timeout that ends a wait which no budget cut.
        const NO_WAIT_BOUND: Duration = Duration::from_secs(1);
        let fixture = PendingCreate::new();
        let created = submit_gated(
            &fixture.state.shard,
            &fixture.state.server_config.cluster,
            &fixture.session,
            Operation::CreateTopic,
            &fixture.topic_body,
            Instant::now(),
        );
        let Ok(Ok((_, create_reply, _))) =
            Box::pin(compio::time::timeout(NO_WAIT_BOUND, created)).await
        else {
            panic!("a committed create must not wait for its partition past the budget");
        };
        assert_eq!(
            committed_reply_commit(&create_reply),
            Some(PendingCreate::CREATE_OP)
        );
    }
}
