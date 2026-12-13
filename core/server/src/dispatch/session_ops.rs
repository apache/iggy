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

//! Session lifecycle: login/register, logout, evictions, and their
//! replication plumbing.
//!
//! Credentials (password + PAT) verify locally against replicated state on
//! whichever node the client dialed; only the consensus `Register` / `Logout`
//! proposal runs on the metadata owner, forwarded at most one hop to the
//! current primary (`submit_*_local_or_forward`, shard 0 only) with both ends
//! of that replica protocol on this page. Terminal failures surface as typed
//! `Eviction` frames, transient ones as result-framed replay hints.
//!
//! The per-shard `SessionManager` owns local connection bindings, heartbeats,
//! and SDK info; the consensus `ClientTable` owns replicated logical sessions
//! and retry protection. Disconnect and heartbeat eviction remove only the
//! local binding. Explicit logout or committed lease expiry retires the shared
//! session and its consumer-group membership.

use crate::dispatch::complete_session_binding;
use crate::dispatch::failure::{
    ClientOrigin, FrameChannel, send_eviction, send_host_frame, send_result_rejection,
};
use crate::dispatch::login_error::LoginRegisterError;
use crate::external_auth::{
    AccountRejection, CalloutGuard, CalloutRefusal, Credentials, ExternalAuthRequest,
    ValidatedDecision, callout_external_auth, log_callout_refusal,
};
use crate::reply_frame::{
    build_deny_reply, build_empty_reply, build_login_register_reply, current_metadata_commit,
};
use crate::session_manager::{ClientSdkInfo, SessionManager};
use crate::shell::{ShellBus, ShellShard};
use crate::wire::request_body;
use configs::external_auth::ExternalAuthCredentialType;
use consensus::client_table::bind_verifier;
use consensus::{Consensus, MetadataHandle};
use iggy_binary_protocol::PrepareHeader;
use iggy_binary_protocol::requests::system::SessionIdentity;
use iggy_binary_protocol::requests::users::login_register::{
    BindSecret, CredentialProof, RegisterRequest,
};
use iggy_binary_protocol::requests::users::{LoginRegisterRequest, LoginRegisterWithPatRequest};
use iggy_binary_protocol::{
    ClientVersionInfo, Command, ConsensusHeader, EvictionReason, ForwardLogoutHeader,
    ForwardLogoutOutcome, ForwardLogoutResultHeader, ForwardRegisterHeader, ForwardRegisterOutcome,
    ForwardRegisterResultHeader, HEADER_SIZE, ProtocolVersion, ROUTES_BY_EPOCH,
    RoutedRequestHeader, WireDecode, WireEncode, is_protocol_compatible,
};
use iggy_common::defaults::{
    MAX_PASSWORD_LENGTH, MAX_USERNAME_LENGTH, MIN_PASSWORD_LENGTH, MIN_USERNAME_LENGTH,
};
use iggy_common::{
    IggyError, IggyTimestamp, PersonalAccessToken, UserStatus, check_critical_options,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use metadata::MetadataSubmitError;
use metadata::impls::metadata::{BoundSession, StreamsFrontend};
use nix::time::{ClockId, clock_gettime};
use secrecy::ExposeSecret;
use server_common::Message;
use server_common::crypto;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::LazyLock;
use std::time::Duration;
use tracing::{debug, warn};

/// A well-formed Argon2 hash to verify against on the unknown-user login
/// branch, so a missing username costs the same single `verify_password` a real
/// user's wrong-password branch costs. Closes the username-existence timing
/// oracle without changing the returned error. On the unknown-username branch
/// the verify result is discarded, so even a request presenting the exact dummy
/// plaintext cannot authenticate; the literal only needs to be a fixed input
/// hashed by the same Argon2 hasher real users use, so the dummy verify runs an
/// identical Argon2 KDF.
static DUMMY_PASSWORD_HASH: LazyLock<String> =
    LazyLock::new(|| crypto::hash_password("http-login-timing-guard"));

/// Pay the one-time Argon2 cost of [`DUMMY_PASSWORD_HASH`] at boot instead of
/// inside the first unknown-username login request.
pub fn warm_dummy_password_hash() {
    let _: &String = LazyLock::force(&DUMMY_PASSWORD_HASH);
}

/// The id of the account `username` names and what its password proved, read
/// in the same read as the verified hash. A password change or a revocation
/// committed after this read refuses the proof.
pub fn verify_login_credentials<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    username: &str,
    password: &str,
) -> Result<(u32, CredentialProof), LoginRegisterError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    // Same bounds the legacy server enforces before any lookup or hashing;
    // also keeps arbitrary-length input out of the password hash. Collapsed
    // to InvalidCredentials on purpose (legacy: InvalidUsername /
    // InvalidPassword): don't leak which field failed.
    if !(MIN_USERNAME_LENGTH..=MAX_USERNAME_LENGTH).contains(&username.len())
        || !(MIN_PASSWORD_LENGTH..=MAX_PASSWORD_LENGTH).contains(&password.len())
    {
        return Err(LoginRegisterError::InvalidCredentials);
    }
    let cpu_before = thread_cpu_time();
    let verified = shard.plane.metadata().mux_stm.users().read(|users| {
        if users.items.is_empty() {
            return Err(LoginRegisterError::Transient(
                MetadataSubmitError::NotCaughtUp,
            ));
        }
        let Some(user) = users.user_by_name(username) else {
            // Constant-cost path: verify against a dummy hash so a missing
            // username is indistinguishable by response timing from a wrong
            // password. UserNotFound lets the ext-auth guard distinguish the
            // two cases; on the wire both surface as InvalidCredentials.
            #[expect(
                clippy::let_underscore_must_use,
                reason = "the verify against the dummy hash only spends the time of a real one, and its verdict is not used"
            )]
            let _: bool = crypto::verify_password(password, DUMMY_PASSWORD_HASH.as_str());
            return Err(LoginRegisterError::UserNotFound);
        };
        // Verify before the status check and collapse inactive to
        // InvalidCredentials: an inactive account must answer exactly like a
        // wrong password (same error, same Argon2 cost), or login could probe
        // which accounts exist but are disabled. An account holding critical
        // options this build cannot read answers the same way.
        if !crypto::verify_password(password, user.password_hash.as_ref())
            || user.status != UserStatus::Active
            || check_critical_options(&user.options).is_err()
        {
            return Err(LoginRegisterError::InvalidCredentials);
        }
        Ok((
            user.id,
            CredentialProof::account(user.created_at.as_micros(), user.access_revision),
        ))
    });
    shard.note_password_check(thread_cpu_time().saturating_sub(cpu_before));
    verified
}

/// The CPU time of this thread so far. Zero where the clock is missing.
fn thread_cpu_time() -> Duration {
    clock_gettime(ClockId::CLOCK_THREAD_CPUTIME_ID).map_or(Duration::ZERO, Duration::from)
}

pub fn verify_pat_credentials<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    token: &str,
) -> Result<(u32, CredentialProof), LoginRegisterError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    verify_pat_credentials_with_expiry(shard, token)
        .map(|(user_id, credential, _)| (user_id, credential))
}

/// Like [`verify_pat_credentials`] but also surfaces the token's expiry (Unix
/// microseconds, `u64::MAX` when the PAT never expires). The proof names the token
/// by the op that created it and its owner by `created_at`, both from the same
/// read. The HTTP extractor keys a per-token VSR session table on this expiry
/// for lazy eviction. The wire and login paths go through
/// [`verify_pat_credentials`].
pub fn verify_pat_credentials_with_expiry<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    token: &str,
) -> Result<(u32, CredentialProof, u64), LoginRegisterError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let token_hash = PersonalAccessToken::hash_token(token);
    verify_pat_hash_with_expiry(shard, &token_hash)
}

fn verify_pat_hash_with_expiry<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    token_hash: &str,
) -> Result<(u32, CredentialProof, u64), LoginRegisterError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    // PAT expiry gates the login accept/reject, and that outcome folds into
    // the reply, so read the environment-injected bus clock (seed-derived
    // under the simulator), not the wall clock, or a replayed login diverges.
    // The two sibling wall-clock reads in `dispatch` stay direct because both
    // are off the reply path (diagnostic-only). The bus seam exists on every
    // shard, so this holds even when login lands on an entry shard that does
    // not own the metadata consensus.
    let now = IggyTimestamp::from(shard.bus.realtime_micros());
    shard.plane.metadata().mux_stm.users().read(|users| {
        if users.items.is_empty() {
            return Err(LoginRegisterError::Transient(
                MetadataSubmitError::NotCaughtUp,
            ));
        }
        let Some((user_id, token_name, token_id)) =
            users.personal_access_token_index.get(token_hash)
        else {
            return Err(LoginRegisterError::InvalidToken);
        };
        let Some(pat) = users
            .personal_access_tokens
            .get(user_id)
            .and_then(|tokens| tokens.get(token_name))
        else {
            return Err(LoginRegisterError::InvalidToken);
        };
        if pat.is_expired(now) {
            return Err(LoginRegisterError::InvalidToken);
        }
        let Some(user) = users.items.get(*user_id as usize) else {
            return Err(LoginRegisterError::InvalidToken);
        };
        if user.status != UserStatus::Active || check_critical_options(&user.options).is_err() {
            return Err(LoginRegisterError::UserInactive);
        }
        // `expiry_at == None` is a never-expiring PAT; map it to `u64::MAX` so
        // the HTTP session table never expiry-evicts its entry.
        let expiry = pat
            .expiry_at
            .map_or(u64::MAX, |expiry_at| expiry_at.as_micros());
        Ok((
            user.id,
            CredentialProof::token(user.created_at.as_micros(), *token_id),
            expiry,
        ))
    })
}

/// What a client sends with its login to register a session: its version and
/// its bind secret.
struct ClientRegistration<'a> {
    client_version: &'a ClientVersionInfo,
    secret: &'a BindSecret,
}

async fn complete_login_register<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    origin: ClientOrigin,
    vsr_client_id: u128,
    request_header: &RoutedRequestHeader,
    (user_id, credential): (u32, CredentialProof),
    ClientRegistration {
        client_version,
        secret,
    }: ClientRegistration<'_>,
) -> Result<(), LoginRegisterError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    let sdk_info = ClientSdkInfo {
        sdk_name: client_version.sdk_name.as_str().to_owned(),
        sdk_version: client_version.sdk_version.as_str().to_owned(),
        protocol_version: client_version.protocol_version & !ROUTES_BY_EPOCH,
    };
    // Submit Register and await the commit. The SessionManager is left
    // untouched until the op commits cluster-wide (post-quorum): there is no
    // optimistic Authenticated transition, so a transient submit failure
    // needs no rollback -- the connection stays Connected and the SDK
    // read-timeout replays.
    let registration = RegisterRequest {
        credential,
        bind_verifier: bind_verifier(vsr_client_id, user_id, secret.expose_secret()),
    };
    let session = match submit_register_on_owner(shard, vsr_client_id, user_id, registration).await
    {
        // The wire reply carries only the fence epoch; the SDK numbers its
        // own requests, so the bind watermark is not surfaced (see the
        // BoundSession doc for who does consume it).
        Ok(bound) => bound.epoch,
        Err(error) => {
            return Err(LoginRegisterError::Transient(error));
        }
    };

    let _: (u32, u64) = complete_session_binding(
        shard,
        sessions,
        transport_client_id,
        SessionIdentity {
            client_id: vsr_client_id,
            session,
            metadata_watermark: session,
        },
        secret.clone(),
    )
    .await
    .map_err(LoginRegisterError::Binding)?;
    {
        let mut connections = sessions.borrow_mut();
        connections.record_sdk_info(transport_client_id, sdk_info);
        connections.record_protocol_version(transport_client_id, client_version.protocol_version);
    }

    // `session` IS the register's commit op, and on a backup that forwarded
    // the proposal the local applied commit still lags it. Reporting the
    // lower number would make one frame contradict itself.
    let commit = current_metadata_commit(shard).max(session);
    let reply = build_login_register_reply(request_header, vsr_client_id, session, commit, user_id);
    send_host_frame(
        shard,
        origin,
        reply.into_generic().into_frozen(),
        FrameChannel::Reply,
        "login_register_reply",
    )
    .await;

    Ok(())
}

/// Decide whether a failed login/register gets a terminal eviction or a
/// transient replay hint.
///
/// A transient consensus failure ([`LoginRegisterError::is_terminal`] is
/// `false`) means the cluster could not commit *right now* (a freshly booted
/// primary still catching up, or a cross-shard submit canceled). Those get a
/// result-framed replay hint instead of silence, so the SDK replays at once
/// rather than waiting out its read-timeout; replying empty would surface as
/// a hard `InvalidFormat` decode failure and break the replay.
///
/// Terminal auth errors (`InvalidCredentials` / `InvalidToken` /
/// `UserInactive` / `Session`) fast-fail with a typed `Eviction` frame so the
/// SDK surfaces the real reason (every frame transport decodes
/// `Command::Eviction`) instead of a decode error or a timeout.
async fn surface_login_failure<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    request_header: &RoutedRequestHeader,
    error: &LoginRegisterError,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if error.is_terminal() {
        send_eviction(
            shard,
            origin,
            request_header.client,
            eviction_reason_for(error),
            "login_rejection",
        )
        .await;
    } else {
        // Which code the hint carries is what tells the client whether the
        // replay may move to another node: see `transient_login_code`.
        send_result_rejection(
            shard,
            origin,
            request_header,
            &transient_login_code(error),
            "login_transient_replay_hint",
        )
        .await;
    }
}

/// Wire code for a transient (non-terminal) login/register failure.
///
/// `TransientNotAccepted` asserts nothing was committed: the register never
/// entered a pipeline (not primary / not caught up / pipeline full) or never
/// left this node (primary unreachable). The client may re-issue it anywhere,
/// including under a fresh identity after failing over to another node.
///
/// A forward timeout, an in-progress proposal, or a canceled proposal has an
/// UNKNOWN outcome, so none can ride that assertion. `TransientNotCommitted`
/// pins the replay to this connection and its client id, where a register that
/// did commit rebinds its own client-table entry. Re-issuing under a freshly
/// minted id would instead orphan that entry until ordered retirement reclaims
/// it. Binding follows a committed Register, so a transient bind refusal also
/// retains the registration identity.
const fn transient_login_code(error: &LoginRegisterError) -> IggyError {
    match error {
        LoginRegisterError::Transient(
            MetadataSubmitError::ForwardTimedOut
            | MetadataSubmitError::InProgress
            | MetadataSubmitError::Canceled,
        )
        | LoginRegisterError::Binding(
            IggyError::TransientNotCommitted | IggyError::TransientNotAccepted,
        ) => IggyError::TransientNotCommitted,
        LoginRegisterError::InvalidCredentials
        | LoginRegisterError::UserNotFound
        | LoginRegisterError::InvalidToken
        | LoginRegisterError::UserInactive
        | LoginRegisterError::Binding(_)
        | LoginRegisterError::Transient(_)
        | LoginRegisterError::ExternalAuthUnavailable
        | LoginRegisterError::CredentialChanged => IggyError::TransientNotAccepted,
    }
}

/// Wire reason for a terminal login/register failure. Session-level
/// rejections (including the non-retryable submit refusal, where the
/// presented client id belongs to another user) collapse to
/// `SessionError`; the SDK maps it to `Unauthenticated`.
const fn eviction_reason_for(error: &LoginRegisterError) -> EvictionReason {
    match error {
        LoginRegisterError::InvalidCredentials | LoginRegisterError::UserNotFound => {
            EvictionReason::InvalidCredentials
        }
        LoginRegisterError::InvalidToken => EvictionReason::InvalidToken,
        LoginRegisterError::UserInactive => EvictionReason::UserInactive,
        LoginRegisterError::Binding(_)
        | LoginRegisterError::Transient(_)
        | LoginRegisterError::ExternalAuthUnavailable
        | LoginRegisterError::CredentialChanged => EvictionReason::SessionError,
    }
}

/// Per-shard heartbeat verifier: every `interval`, evict group-member
/// connections that sent nothing for `max_age`, the session timeout.
///
/// Mirrors the legacy `verify_heartbeats` periodic task. Eviction
/// removes the connection binding and sends `Eviction(StaleClient)`. The
/// shared logical session and its group membership remain until committed
/// lease expiry or explicit logout.
pub async fn run_heartbeat_verifier<B, MJ, S, SB>(
    shard: Rc<ShellShard<B, MJ, S, SB>>,
    sessions: Rc<RefCell<SessionManager>>,
    interval: std::time::Duration,
    max_age: std::time::Duration,
    stop_rx: shard::Receiver<()>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    loop {
        if shard::bus_timeout(&shard.bus, interval, stop_rx.recv())
            .await
            .is_some()
        {
            break;
        }
        let stale = sessions
            .borrow()
            .collect_stale(max_age, shard.bus.monotonic_now());
        for transport_client_id in stale {
            // Preserve idle admin connections. Group-member connections get an
            // eviction notice; membership ends through committed lease expiry.
            let is_group_member = sessions
                .borrow()
                .bound_client_id(transport_client_id)
                .is_some_and(|vsr_client_id| {
                    !shard
                        .plane
                        .metadata()
                        .mux_stm
                        .streams()
                        .consumer_group_memberships(vsr_client_id)
                        .is_empty()
                });
            if is_group_member {
                evict_stale_client(&shard, &sessions, transport_client_id).await;
            }
        }
    }
}

/// Remove one stale connection binding and notify it with `Eviction(StaleClient)`.
async fn evict_stale_client<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    transport_client_id: u128,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let _: Option<(u128, u64)> = sessions.borrow_mut().remove_connection(transport_client_id);
    warn!(
        transport_client_id,
        "evicted stale client (missed heartbeat); sending the eviction notice"
    );
    // The verifier found the binding stale just now, so the notice goes to
    // the installation serving the transport id at this moment.
    send_eviction(
        shard,
        ClientOrigin::capture(&shard.bus, transport_client_id),
        transport_client_id,
        EvictionReason::StaleClient,
        "stale_client_eviction",
    )
    .await;
}

/// Answer a backup's forwarded `Register` from the node it named primary.
///
/// Proposes in process, never through [`submit_register_local_or_forward`]:
/// that is what bounds a forward at one hop. A node that has since lost
/// primaryship answers `NotPrimary`, and the origin's client replays against
/// whichever node it names next.
pub(in crate::dispatch) async fn answer_forwarded_register<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    vsr_client_id: u128,
    user_id: u32,
    registration: RegisterRequest,
    nonce: u128,
    origin_replica: u8,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let Some((cluster, view, replica)) = shard
        .plane
        .metadata()
        .consensus
        .as_ref()
        .map(|consensus| (consensus.cluster(), consensus.view(), consensus.node_id()))
    else {
        warn!("ForwardedRegister submit reached a shard without metadata consensus");
        return;
    };
    let bound = shard
        .plane
        .metadata()
        .submit_register_in_process(vsr_client_id, user_id, registration)
        .await;
    // `view` predates the await above, which parks with no deadline, so the
    // sealed value can be stale by send time. The origin routes the result by
    // `(nonce, client)` alone; this field must never become a freshness fence.
    let result =
        build_forward_register_result_message(cluster, view, replica, vsr_client_id, nonce, &bound);
    if let Err(error) = shard
        .bus
        .send_to_replica(origin_replica, result.into_generic().into_frozen())
        .await
    {
        warn!(
            origin_replica,
            error = %error,
            "failed to answer a forwarded register"
        );
    }
}

/// How long a login waits for the primary's verdict on a forwarded register.
///
/// Expiry does NOT prove the peer or the frame was lost. The primary answers
/// only once the proposal resolves, and its own submit parks with no deadline:
/// a primary that is not caught up, or whose pipeline is full, absorbs the
/// register into its request queue and answers when that drains. So a slow but
/// healthy primary commits the register after this node has stopped waiting,
/// which is why expiry surfaces as `TransientNotCommitted` rather than the
/// not-accepted flavor.
///
/// The budget stays well under the SDK's response-read timeout on purpose: the
/// client only replays a login while it is still reading, so a longer wait
/// here turns a transient into a torn-down socket.
const FORWARD_SUBMIT_TIMEOUT: Duration = Duration::from_secs(5);

/// Run the `Register` proposal for a login this node has already
/// authenticated, wherever the metadata primary currently is. Shard 0 only.
///
/// A client may dial any node in the cluster. Credentials verify against the
/// replicated users table, which every node holds, so the whole login except
/// the consensus proposal already works on a backup. Only the verified
/// identity crosses the replica interconnect -- never the client's frame and
/// never its credentials -- and the session bind, the reply, and the
/// connection all stay on the node the client dialed.
///
/// The hop does not move any credential decision:
/// - `verify_login_credentials` reads the backup's applied replicated user
///   state.
/// - `verify_pat_credentials` reads the same state, so a PAT minted on the
///   primary that has not replicated here yet is refused until it does.
///   Fail-closed on purpose, the same parity the HTTP forward keeps: it too
///   answers 401 until replication catches up rather than relaying an
///   unverified bearer. When external auth forwards PATs, the backup answers
///   retryable for a token it does not know, because only the primary calls
///   out.
/// - `ClientIdOwnedByAnotherUser` stays a decision of the caught-up primary
///   and round-trips as a terminal refusal.
///
/// The primary checks the proof against its applied state. After a successful
/// Register the backup waits for that epoch before binding the connection.
pub(in crate::dispatch) async fn submit_register_local_or_forward<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    vsr_client_id: u128,
    user_id: u32,
    registration: RegisterRequest,
) -> Result<BoundSession, MetadataSubmitError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let Some(consensus) = shard.plane.metadata().consensus.as_ref() else {
        return Err(MetadataSubmitError::NotPrimary);
    };
    let (cluster, view, self_replica) =
        (consensus.cluster(), consensus.view(), consensus.node_id());
    let target = consensus.primary_node(view);
    // Forward only as a healthy backup. Everything else answers locally: the
    // in-process submit proposes when this node is the serving primary and
    // re-derives `NotPrimary` otherwise -- mid view change there is nobody to
    // forward to (the node the view names has not finished taking over, the
    // SDK replays once it settles), and the view's own primary under state
    // transfer has nowhere to forward to and nothing to commit yet.
    if target == self_replica || !consensus.is_normal() {
        return shard
            .plane
            .metadata()
            .submit_register_in_process(vsr_client_id, user_id, registration)
            .await;
    }

    let nonce = shard.next_forward_nonce(self_replica);
    let (reply, outcome) = shard::channel::<ForwardRegisterResultHeader>(1);
    shard.park_register_forward(nonce, vsr_client_id, reply);
    let forward = build_forward_register_message(
        cluster,
        view,
        self_replica,
        vsr_client_id,
        nonce,
        user_id,
        registration,
    );
    if let Err(error) = shard
        .bus
        .send_to_replica(target, forward.into_generic().into_frozen())
        .await
    {
        shard.cancel_register_forward(nonce, vsr_client_id);
        warn!(
            target,
            error = %error,
            "failed to forward register to the metadata primary"
        );
        return Err(MetadataSubmitError::PrimaryUnreachable);
    }

    match shard::bus_timeout(&shard.bus, FORWARD_SUBMIT_TIMEOUT, outcome.recv()).await {
        Some(Ok(result)) => forward_register_result(&result),
        // Shard-0 teardown dropped the sender without answering.
        Some(Err(_)) => Err(MetadataSubmitError::Canceled),
        None => {
            shard.cancel_register_forward(nonce, vsr_client_id);
            warn!(target, "forwarded register timed out");
            Err(MetadataSubmitError::ForwardTimedOut)
        }
    }
}

/// The primary's verdict, back in the vocabulary the login path speaks.
const fn forward_register_result(
    result: &ForwardRegisterResultHeader,
) -> Result<BoundSession, MetadataSubmitError> {
    match result.outcome {
        ForwardRegisterOutcome::Ok => Ok(BoundSession {
            epoch: result.epoch,
            watermark: result.watermark,
        }),
        ForwardRegisterOutcome::NotPrimary => Err(MetadataSubmitError::NotPrimary),
        ForwardRegisterOutcome::NotCaughtUp => Err(MetadataSubmitError::NotCaughtUp),
        ForwardRegisterOutcome::PipelineFull => Err(MetadataSubmitError::PipelineFull),
        ForwardRegisterOutcome::InProgress => Err(MetadataSubmitError::InProgress),
        ForwardRegisterOutcome::Canceled => Err(MetadataSubmitError::Canceled),
        ForwardRegisterOutcome::ClientIdOwnedByAnotherUser => {
            Err(MetadataSubmitError::ClientIdOwnedByAnotherUser)
        }
        ForwardRegisterOutcome::Unauthenticated => Err(MetadataSubmitError::Unauthenticated),
    }
}

/// Inverse of [`forward_register_result`], for the answering primary.
const fn forward_register_outcome(
    bound: &Result<BoundSession, MetadataSubmitError>,
) -> (BoundSession, ForwardRegisterOutcome) {
    let zero = BoundSession {
        epoch: 0,
        watermark: 0,
    };
    match bound {
        Ok(bound) => (*bound, ForwardRegisterOutcome::Ok),
        Err(MetadataSubmitError::NotPrimary) => (zero, ForwardRegisterOutcome::NotPrimary),
        Err(MetadataSubmitError::NotCaughtUp) => (zero, ForwardRegisterOutcome::NotCaughtUp),
        Err(MetadataSubmitError::PipelineFull) => (zero, ForwardRegisterOutcome::PipelineFull),
        Err(MetadataSubmitError::InProgress) => (zero, ForwardRegisterOutcome::InProgress),
        Err(MetadataSubmitError::ClientIdOwnedByAnotherUser) => {
            (zero, ForwardRegisterOutcome::ClientIdOwnedByAnotherUser)
        }
        Err(MetadataSubmitError::Unauthenticated) => {
            (zero, ForwardRegisterOutcome::Unauthenticated)
        }
        // `MetadataSubmitError` is `#[non_exhaustive]`. The remaining errors
        // are transient; `Canceled` claims nothing beyond "retry".
        Err(_) => (zero, ForwardRegisterOutcome::Canceled),
    }
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "the frame is one header and a `RegisterRequest` body of `REGISTER_REQUEST_BYTES` \
              (56) bytes"
)]
fn build_forward_register_message(
    cluster: u128,
    view: u32,
    replica: u8,
    client: u128,
    nonce: u128,
    user_id: u32,
    registration: RegisterRequest,
) -> Message<ForwardRegisterHeader> {
    let body = registration.to_bytes();
    let mut message = Message::<ForwardRegisterHeader>::new(HEADER_SIZE + body.len());
    message.as_mut_slice()[HEADER_SIZE..].copy_from_slice(&body);
    message.transmute_header(|_, header: &mut ForwardRegisterHeader| {
        header.command = Command::ForwardRegister;
        header.cluster = cluster;
        header.view = view;
        header.replica = replica;
        header.client = client;
        header.nonce = nonce;
        header.user_id = user_id;
        header.size = (HEADER_SIZE + body.len()) as u32;
        header.checksum_body = u128::from(iggy_common::calculate_checksum(&body));
        header.seal();
    })
}

#[expect(clippy::cast_possible_truncation, reason = "the frame is one header")]
fn build_forward_register_result_message(
    cluster: u128,
    view: u32,
    replica: u8,
    client: u128,
    nonce: u128,
    bound: &Result<BoundSession, MetadataSubmitError>,
) -> Message<ForwardRegisterResultHeader> {
    let (session, outcome) = forward_register_outcome(bound);
    Message::<ForwardRegisterResultHeader>::new(HEADER_SIZE).transmute_header(
        |_, header: &mut ForwardRegisterResultHeader| {
            header.command = Command::ForwardRegisterResult;
            header.cluster = cluster;
            header.view = view;
            header.replica = replica;
            header.client = client;
            header.nonce = nonce;
            header.epoch = session.epoch;
            header.watermark = session.watermark;
            header.outcome = outcome;
            header.size = HEADER_SIZE as u32;
            header.seal();
        },
    )
}

/// Answer a backup's forwarded Logout from the node it named primary.
pub(in crate::dispatch) async fn answer_forwarded_logout<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    vsr_client_id: u128,
    session: u64,
    request: u64,
    nonce: u128,
    origin_replica: u8,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let Some((cluster, view, replica)) = shard
        .plane
        .metadata()
        .consensus
        .as_ref()
        .map(|consensus| (consensus.cluster(), consensus.view(), consensus.node_id()))
    else {
        warn!("ForwardedLogout submit reached a shard without metadata consensus");
        return;
    };
    let outcome = shard
        .plane
        .metadata()
        .submit_logout_in_process(vsr_client_id, session, request)
        .await;
    let result =
        build_forward_logout_result_message(cluster, view, replica, vsr_client_id, nonce, &outcome);
    if let Err(error) = shard
        .bus
        .send_to_replica(origin_replica, result.into_generic().into_frozen())
        .await
    {
        warn!(
            origin_replica,
            error = %error,
            "failed to answer a forwarded logout"
        );
    }
}

/// Commit a Logout locally when this node is primary, otherwise forward it
/// once to the primary named by the current normal view.
pub(in crate::dispatch) async fn submit_logout_local_or_forward<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    vsr_client_id: u128,
    session: u64,
    request: u64,
) -> Result<u64, MetadataSubmitError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let Some(consensus) = shard.plane.metadata().consensus.as_ref() else {
        return Err(MetadataSubmitError::NotPrimary);
    };
    let (cluster, view, self_replica) =
        (consensus.cluster(), consensus.view(), consensus.node_id());
    let target = consensus.primary_node(view);
    if target == self_replica || !consensus.is_normal() {
        return shard
            .plane
            .metadata()
            .submit_logout_in_process(vsr_client_id, session, request)
            .await;
    }

    let nonce = shard.next_forward_nonce(self_replica);
    let (reply, outcome) = shard::channel::<ForwardLogoutResultHeader>(1);
    shard.park_logout_forward(nonce, vsr_client_id, reply);
    let forward = build_forward_logout_message(
        cluster,
        view,
        self_replica,
        vsr_client_id,
        nonce,
        session,
        request,
    );
    if let Err(error) = shard
        .bus
        .send_to_replica(target, forward.into_generic().into_frozen())
        .await
    {
        shard.cancel_logout_forward(nonce, vsr_client_id);
        warn!(
            target,
            error = %error,
            "failed to forward logout to the metadata primary"
        );
        return Err(MetadataSubmitError::PrimaryUnreachable);
    }

    match shard::bus_timeout(&shard.bus, FORWARD_SUBMIT_TIMEOUT, outcome.recv()).await {
        Some(Ok(result)) => forward_logout_result(&result),
        Some(Err(_)) => Err(MetadataSubmitError::Canceled),
        None => {
            shard.cancel_logout_forward(nonce, vsr_client_id);
            warn!(target, "forwarded logout timed out");
            Err(MetadataSubmitError::ForwardTimedOut)
        }
    }
}

const fn forward_logout_result(
    result: &ForwardLogoutResultHeader,
) -> Result<u64, MetadataSubmitError> {
    match result.outcome {
        ForwardLogoutOutcome::Ok => Ok(result.commit),
        ForwardLogoutOutcome::NotPrimary => Err(MetadataSubmitError::NotPrimary),
        ForwardLogoutOutcome::PipelineFull => Err(MetadataSubmitError::PipelineFull),
        ForwardLogoutOutcome::InProgress => Err(MetadataSubmitError::InProgress),
        ForwardLogoutOutcome::Canceled => Err(MetadataSubmitError::Canceled),
        ForwardLogoutOutcome::RequestTooOld => Err(MetadataSubmitError::RequestTooOld),
        ForwardLogoutOutcome::OperationMismatch => Err(MetadataSubmitError::OperationMismatch),
    }
}

const fn forward_logout_outcome(
    outcome: &Result<u64, MetadataSubmitError>,
) -> (u64, ForwardLogoutOutcome) {
    match outcome {
        Ok(commit) => (*commit, ForwardLogoutOutcome::Ok),
        Err(MetadataSubmitError::NotPrimary) => (0, ForwardLogoutOutcome::NotPrimary),
        Err(MetadataSubmitError::PipelineFull) => (0, ForwardLogoutOutcome::PipelineFull),
        Err(MetadataSubmitError::InProgress) => (0, ForwardLogoutOutcome::InProgress),
        Err(MetadataSubmitError::RequestTooOld) => (0, ForwardLogoutOutcome::RequestTooOld),
        Err(MetadataSubmitError::OperationMismatch) => (0, ForwardLogoutOutcome::OperationMismatch),
        Err(_) => (0, ForwardLogoutOutcome::Canceled),
    }
}

#[expect(clippy::cast_possible_truncation, reason = "the frame is one header")]
fn build_forward_logout_message(
    cluster: u128,
    view: u32,
    replica: u8,
    client: u128,
    nonce: u128,
    session: u64,
    request: u64,
) -> Message<ForwardLogoutHeader> {
    Message::<ForwardLogoutHeader>::new(HEADER_SIZE).transmute_header(
        |_, header: &mut ForwardLogoutHeader| {
            header.command = Command::ForwardLogout;
            header.cluster = cluster;
            header.view = view;
            header.replica = replica;
            header.client = client;
            header.nonce = nonce;
            header.session = session;
            header.request = request;
            header.size = HEADER_SIZE as u32;
            header.seal();
        },
    )
}

#[expect(clippy::cast_possible_truncation, reason = "the frame is one header")]
fn build_forward_logout_result_message(
    cluster: u128,
    view: u32,
    replica: u8,
    client: u128,
    nonce: u128,
    result: &Result<u64, MetadataSubmitError>,
) -> Message<ForwardLogoutResultHeader> {
    let (commit, outcome) = forward_logout_outcome(result);
    Message::<ForwardLogoutResultHeader>::new(HEADER_SIZE).transmute_header(
        |_, header: &mut ForwardLogoutResultHeader| {
            header.command = Command::ForwardLogoutResult;
            header.cluster = cluster;
            header.view = view;
            header.replica = replica;
            header.client = client;
            header.nonce = nonce;
            header.commit = commit;
            header.outcome = outcome;
            header.size = HEADER_SIZE as u32;
            header.seal();
        },
    )
}

/// Run the consensus `Register` proposal on the metadata owner (shard 0)
/// and return the committed session.
///
/// Credential verification and session binding stay on the calling (home)
/// shard -- only this consensus step must execute where the metadata
/// consensus group lives. On shard 0 it goes straight to
/// [`submit_register_local_or_forward`]; on a peer it forwards a
/// [`shard::MetadataSubmit`] to shard 0 and awaits the committed op. A dropped
/// reply (shard-0 inbox full / shutdown) maps to a transient `Canceled`, which
/// the caller wraps so the SDK replays.
pub async fn submit_register_on_owner<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    vsr_client_id: u128,
    user_id: u32,
    registration: RegisterRequest,
) -> Result<BoundSession, MetadataSubmitError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if shard.id == 0 {
        return submit_register_local_or_forward(shard, vsr_client_id, user_id, registration).await;
    }
    let (reply, rx) = shard::channel::<Result<BoundSession, MetadataSubmitError>>(1);
    shard.forward_metadata_submit(shard::MetadataSubmit::Register {
        vsr_client_id,
        user_id,
        registration,
        reply,
    });
    // The owner's outcome, verbatim in both directions. `Canceled` is only for a
    // dropped channel, where nothing came back to classify.
    rx.recv()
        .await
        .unwrap_or(Err(MetadataSubmitError::Canceled))
}

/// Logout counterpart of [`submit_register_on_owner`].
pub async fn submit_logout_on_owner<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    vsr_client_id: u128,
    session: u64,
    request: u64,
) -> Result<u64, MetadataSubmitError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if shard.id == 0 {
        return submit_logout_local_or_forward(shard, vsr_client_id, session, request).await;
    }
    let (reply, rx) = shard::channel::<Result<u64, MetadataSubmitError>>(1);
    shard.forward_metadata_submit(shard::MetadataSubmit::Logout {
        vsr_client_id,
        session,
        request,
        reply,
    });
    rx.recv()
        .await
        .unwrap_or(Err(MetadataSubmitError::Canceled))
}
pub(in crate::dispatch) async fn handle_logout_request<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    origin: ClientOrigin,
    request: Message<RoutedRequestHeader>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    let Some((vsr_client_id, session)) = sessions.borrow().get_session(transport_client_id) else {
        // Logout on an unbound transport: the desired state already holds,
        // so answer ok. A silent drop would wedge the lockstep SDK on this
        // connection until its socket read timeout, and the SDK routinely
        // sends a logout before each re-login.
        warn!(
            transport_client_id,
            "logout for unbound VSR session; answering ok"
        );
        let commit = current_metadata_commit(shard);
        let reply = build_empty_reply(request.header(), transport_client_id, 0, commit);
        send_host_frame(
            shard,
            origin,
            reply.into_generic().into_frozen(),
            FrameChannel::Reply,
            "unbound_logout_reply",
        )
        .await;
        return;
    };

    let request_id = request.header().request;
    let commit = match submit_logout_on_owner(shard, vsr_client_id, session, request_id).await {
        Ok(commit) => commit,
        Err(error) => {
            // Deny as transient instead of dropping the frame: the submit
            // usually fails because this replica is not the metadata owner
            // right now, and the SDK replays a transient rejection.
            warn!(transport_client_id, error = %error, "logout/unregister failed; denying logout");
            let commit = current_metadata_commit(shard);
            let reply = build_deny_reply(
                request.header(),
                vsr_client_id,
                session,
                commit,
                logout_deny_code(&error).as_code(),
            );
            send_host_frame(
                shard,
                origin,
                reply.into_generic().into_frozen(),
                FrameChannel::TypedDeny,
                "logout_transient_deny",
            )
            .await;
            return;
        }
    };

    let _: Option<(u128, u64)> = sessions.borrow_mut().remove_connection(transport_client_id);

    let reply = build_empty_reply(request.header(), vsr_client_id, session, commit);
    send_host_frame(
        shard,
        origin,
        reply.into_generic().into_frozen(),
        FrameChannel::Reply,
        "logout_reply",
    )
    .await;
}

/// Preserve the client identity when a Logout may already have entered the
/// primary's pipeline. Moving an unknown-outcome replay to another connection
/// could race a later Register and obscure whether the old epoch was removed.
const fn logout_deny_code(error: &MetadataSubmitError) -> IggyError {
    match error {
        MetadataSubmitError::RequestTooOld => IggyError::RequestTooOld,
        MetadataSubmitError::OperationMismatch => IggyError::InvalidCommand,
        MetadataSubmitError::ForwardTimedOut
        | MetadataSubmitError::InProgress
        | MetadataSubmitError::Canceled => IggyError::TransientNotCommitted,
        MetadataSubmitError::NotPrimary
        | MetadataSubmitError::NotCaughtUp
        | MetadataSubmitError::PipelineFull
        | MetadataSubmitError::DepartingVoterDuty(_)
        | MetadataSubmitError::PrimaryUnreachable
        | MetadataSubmitError::ClientIdOwnedByAnotherUser
        | MetadataSubmitError::Unauthenticated
        | _ => IggyError::TransientNotAccepted,
    }
}

pub(in crate::dispatch) async fn handle_login_register_request<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    ext_auth: &configs::external_auth::ExternalAuthConfig,
    origin: ClientOrigin,
    request: Message<RoutedRequestHeader>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    let body = request_body(&request);
    let vsr_client_id = request.header().client;

    if message_bus::is_server_internal_client(vsr_client_id) {
        send_eviction(
            shard,
            origin,
            vsr_client_id,
            EvictionReason::MalformedLogin,
            "login_rejection",
        )
        .await;
        return;
    }

    // Both login-register shapes share the ClientVersionInfo prefix, so the
    // protocol gate decodes it once and runs before any credential work; the
    // body shapes below parse from past the prefix. Only VSR clients reach
    // this gate -- legacy SDKs use LOGIN_USER_CODE, a separate path. A
    // pre-versioning VSR client sends the old prefix-less body, which fails
    // ClientVersionInfo::decode (-> MalformedLogin) or the version gate
    // (-> IncompatibleProtocol) right here, not dropped earlier.
    let Ok((version_info, prefix_len)) = ClientVersionInfo::decode(body) else {
        warn!(
            transport_client_id,
            "rejecting login: body has no decodable version prefix"
        );
        send_eviction(
            shard,
            origin,
            vsr_client_id,
            EvictionReason::MalformedLogin,
            "login_rejection",
        )
        .await;
        return;
    };
    if !is_protocol_compatible(version_info.protocol_version) {
        warn!(
            transport_client_id,
            client_protocol_version = %ProtocolVersion(version_info.protocol_version),
            sdk_name = %version_info.sdk_name,
            sdk_version = %version_info.sdk_version,
            "rejecting login: incompatible protocol version"
        );
        send_eviction(
            shard,
            origin,
            vsr_client_id,
            EvictionReason::IncompatibleProtocol,
            "login_rejection",
        )
        .await;
        return;
    }

    let body_tail = &body[prefix_len..];

    // A body that decodes as LoginRegisterRequest is always treated as a
    // password login. A wrong password is final: the handler returns without
    // trying PAT decode. The context length prevents cross-decode: a PAT
    // body runs out of bytes before a LoginRegisterRequest can fully parse.
    if let Ok((wire_request, _)) =
        LoginRegisterRequest::decode_after_prefix(version_info.clone(), body_tail)
    {
        register_with_password(
            shard,
            sessions,
            ext_auth,
            origin,
            vsr_client_id,
            request.header(),
            &wire_request,
        )
        .await;
        return;
    }

    if let Ok((wire_request, _)) =
        LoginRegisterWithPatRequest::decode_after_prefix(version_info, body_tail)
    {
        register_with_pat(
            shard,
            sessions,
            ext_auth,
            origin,
            vsr_client_id,
            request.header(),
            &wire_request,
        )
        .await;
        return;
    }

    warn!(
        transport_client_id,
        "rejecting register request with unsupported payload shape"
    );
    send_eviction(
        shard,
        origin,
        request.header().client,
        EvictionReason::MalformedLogin,
        "login_rejection",
    )
    .await;
}

/// Register a session for a password login. A wrong password is final.
async fn register_with_password<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    ext_auth: &configs::external_auth::ExternalAuthConfig,
    origin: ClientOrigin,
    vsr_client_id: u128,
    header: &RoutedRequestHeader,
    wire_request: &LoginRegisterRequest,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    // verify_login_credentials handles not-caught-up (transient),
    // unknown users (constant-cost dummy hash), and wrong passwords in
    // one call. On UserNotFound with ext-auth enabled, the dummy
    // hash has already equalized timing before the callout adds to it.
    match verify_login_credentials(
        shard,
        wire_request.username.as_str(),
        wire_request.password.expose_secret(),
    ) {
        Ok(account) => {
            if let Err(error) = complete_login_register(
                shard,
                sessions,
                origin,
                vsr_client_id,
                header,
                account,
                ClientRegistration {
                    client_version: &wire_request.version_info,
                    secret: &wire_request.bind_secret,
                },
            )
            .await
            {
                warn!(transport_client_id, error = %error, "login/register failed");
                surface_login_failure(shard, origin, header, &error).await;
            }
        }
        Err(LoginRegisterError::UserNotFound)
            if ext_auth.forwards(ExternalAuthCredentialType::UsernamePassword) =>
        {
            external_auth_login(
                shard,
                sessions,
                ext_auth,
                origin,
                header,
                LocalLookup::Username(wire_request.username.as_str()),
                Credentials::UsernamePassword {
                    username: wire_request.username.as_str(),
                    password: &wire_request.password,
                },
                ClientRegistration {
                    client_version: &wire_request.version_info,
                    secret: &wire_request.bind_secret,
                },
            )
            .await;
        }
        Err(error) => {
            warn!(transport_client_id, error = %error, "login/register failed");
            surface_login_failure(shard, origin, header, &error).await;
        }
    }
}

/// Register a session for a personal access token login.
async fn register_with_pat<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    ext_auth: &configs::external_auth::ExternalAuthConfig,
    origin: ClientOrigin,
    vsr_client_id: u128,
    header: &RoutedRequestHeader,
    wire_request: &LoginRegisterWithPatRequest,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    let token_hash = PersonalAccessToken::hash_token(wire_request.token.expose_secret());
    match verify_pat_hash_with_expiry(shard, &token_hash) {
        Ok((user_id, credential, _)) => {
            if let Err(error) = complete_login_register(
                shard,
                sessions,
                origin,
                vsr_client_id,
                header,
                (user_id, credential),
                ClientRegistration {
                    client_version: &wire_request.version_info,
                    secret: &wire_request.bind_secret,
                },
            )
            .await
            {
                warn!(
                    transport_client_id,
                    error = %error,
                    "login/register with PAT failed"
                );
                surface_login_failure(shard, origin, header, &error).await;
            }
        }
        // Unknown and expired tokens both call out, so callout latency
        // cannot tell them apart. An empty token stays local, like a
        // password outside its length bounds.
        Err(LoginRegisterError::InvalidToken)
            if !wire_request.token.expose_secret().is_empty()
                && ext_auth.forwards(ExternalAuthCredentialType::PersonalAccessToken) =>
        {
            external_auth_login(
                shard,
                sessions,
                ext_auth,
                origin,
                header,
                LocalLookup::PatHash(&token_hash),
                Credentials::PersonalAccessToken {
                    token: &wire_request.token,
                },
                ClientRegistration {
                    client_version: &wire_request.version_info,
                    secret: &wire_request.bind_secret,
                },
            )
            .await;
        }
        Err(error) => {
            warn!(
                transport_client_id,
                error = %error,
                "login/register with PAT failed"
            );
            surface_login_failure(shard, origin, header, &error).await;
        }
    }
}

/// Key for re-checking whether a credential became local while a peer shard
/// waited on shard 0's role answer. Reuses the PAT digest computed on the
/// initial lookup instead of hashing the token again.
#[derive(Clone, Copy)]
enum LocalLookup<'a> {
    Username(&'a str),
    PatHash(&'a str),
}

impl LocalLookup<'_> {
    const fn credential_type(self) -> ExternalAuthCredentialType {
        match self {
            Self::Username(_) => ExternalAuthCredentialType::UsernamePassword,
            Self::PatHash(_) => ExternalAuthCredentialType::PersonalAccessToken,
        }
    }
}

/// `Some(true)` when this node is the metadata primary and applied the log it
/// inherited, `Some(false)` when it is not, and `None` when a peer shard's
/// query was dropped by shard 0 (inbox full or shutdown). On shard 0 the
/// consensus instance is checked directly. On peer shards (`consensus: None`)
/// the question is forwarded to shard 0 over the existing `MetadataSubmit`
/// channel, because all shards on the same node share the same `LeftRight`
/// user store and the only missing piece is the consensus role.
async fn node_is_applied_settled_primary<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
) -> Option<bool>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let metadata = shard.plane.metadata();
    if metadata.consensus.is_some() {
        return Some(metadata.is_applied_settled_primary());
    }
    // Non-metadata shard: ask shard 0 for the consensus role.
    let (reply, rx) = shard::channel::<bool>(1);
    shard.forward_metadata_submit(shard::MetadataSubmit::IsAppliedSettledPrimary { reply });
    rx.recv().await.ok()
}

/// `true` when the local user store still has no valid match for `lookup`. An
/// expired local token counts as no match, like the caller's lookup.
fn is_unknown_locally<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    lookup: LocalLookup<'_>,
) -> bool
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    match lookup {
        LocalLookup::Username(username) => shard
            .plane
            .metadata()
            .mux_stm
            .users()
            .read(|users| users.user_by_name(username).is_none()),
        LocalLookup::PatHash(token_hash) => matches!(
            verify_pat_hash_with_expiry(shard, token_hash),
            Err(LoginRegisterError::InvalidToken)
        ),
    }
}

/// Gate and run the external auth callout for a credential with no local match.
/// Refused logins answer retryable without boxing the HTTP callout state
/// machine.
#[expect(
    clippy::too_many_arguments,
    reason = "forwarding the login context into the boxed callout helper keeps the refused path unboxed"
)]
async fn external_auth_login<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    ext_auth: &configs::external_auth::ExternalAuthConfig,
    origin: ClientOrigin,
    header: &RoutedRequestHeader,
    lookup: LocalLookup<'_>,
    credentials: Credentials<'_>,
    registration: ClientRegistration<'_>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let Some(slot) = reserve_callout(shard, ext_auth, origin.id, lookup).await else {
        surface_login_failure(
            shard,
            origin,
            header,
            &LoginRegisterError::ExternalAuthUnavailable,
        )
        .await;
        return;
    };

    // Boxed to keep the ext-auth HTTP state machine out of the
    // handle_client_request future, which every request pays.
    Box::pin(complete_external_auth_login(
        shard,
        sessions,
        ext_auth,
        origin,
        header,
        credentials,
        registration,
        slot,
    ))
    .await;
}

/// Run the admitted external auth callout and, on success, resolve the returned
/// username to a pre-provisioned Iggy user and complete the login.
///
/// Only a primary that applied its inherited log does callouts. Backups and
/// new primaries can miss an acknowledged user or token, and nodes in a view
/// change cannot complete the Register proposal. All answer retryable: peer
/// shards forward the check to shard 0 (the only shard that holds a consensus
/// instance).
///
/// The SDK may replay a login after a transient failure, so the callout can
/// fire more than once for a single logical login. The external service must
/// be idempotent; one-time passwords will not work across replays.
#[expect(
    clippy::too_many_arguments,
    reason = "takes the admitted callout slot alongside the borrowed login context"
)]
async fn complete_external_auth_login<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    ext_auth: &configs::external_auth::ExternalAuthConfig,
    origin: ClientOrigin,
    header: &RoutedRequestHeader,
    credentials: Credentials<'_>,
    registration: ClientRegistration<'_>,
    slot: CalloutGuard,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    let vsr_client_id = header.client;
    let rejection = credentials.rejection();

    // If the client disconnected while queued, the session slot is gone.
    // Firing the callout would waste a round-trip and widen the window where
    // a committed Register holds a slot for a gone connection.
    let (transport, client_address) = match sessions.borrow().client_record(transport_client_id) {
        Some(r) => (r.transport.as_str(), r.address.to_string()),
        None => return,
    };
    let connection_id = uuid::Uuid::from_u128(transport_client_id).to_string();

    let ext_request = ExternalAuthRequest {
        transport,
        client_address: &client_address,
        connection_id: &connection_id,
        credentials,
    };

    let started_at_op = shard.plane.metadata().applied_frontier().get();
    let decision = match callout_external_auth(ext_auth, ext_request, slot).await {
        Ok(decision) => decision,
        Err(error) => {
            warn!(transport_client_id, error = %error, "external auth callout failed");
            let login_error = if error.is_transient() {
                LoginRegisterError::ExternalAuthUnavailable
            } else {
                rejection
            };
            surface_login_failure(shard, origin, header, &login_error).await;
            return;
        }
    };

    let login_error = match decision {
        ValidatedDecision::Allow { username } => {
            let resolve = shard.plane.metadata().mux_stm.users().read(|users| {
                crate::external_auth::resolve_username(users, &username, started_at_op)
            });
            match resolve {
                Ok(account) => {
                    match complete_login_register(
                        shard,
                        sessions,
                        origin,
                        vsr_client_id,
                        header,
                        account,
                        registration,
                    )
                    .await
                    {
                        Ok(()) => return,
                        Err(error) => {
                            warn!(
                                transport_client_id,
                                error = %error,
                                "ext-auth login/register failed"
                            );
                            error.after_external_verification()
                        }
                    }
                }
                Err(AccountRejection::CredentialChanged) => LoginRegisterError::CredentialChanged,
                Err(
                    AccountRejection::NotFound
                    | AccountRejection::Root
                    | AccountRejection::Inactive
                    | AccountRejection::CriticalOptions,
                ) => rejection,
            }
        }
        ValidatedDecision::Deny { reason } => {
            warn!(
                transport_client_id,
                reason = %reason,
                "external auth denied login"
            );
            rejection
        }
    };
    surface_login_failure(shard, origin, header, &login_error).await;
}

/// Take a callout slot when this node may call out for `lookup`.
/// `None` means that the login must answer retryable. The reason is logged.
async fn reserve_callout<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    ext_auth: &configs::external_auth::ExternalAuthConfig,
    transport_client_id: u128,
    lookup: LocalLookup<'_>,
) -> Option<CalloutGuard>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let credential_type = lookup.credential_type();

    let slot = match CalloutGuard::acquire(credential_type, ext_auth.max_concurrent_callouts) {
        Ok(slot) => slot,
        Err(refusal) => {
            log_callout_refusal(refusal, credential_type, Some(transport_client_id));
            return None;
        }
    };

    match node_is_applied_settled_primary(shard).await {
        Some(true) => {}
        Some(false) => {
            log_callout_refusal(
                CalloutRefusal::NotPrimary,
                credential_type,
                Some(transport_client_id),
            );
            return None;
        }
        None => {
            log_callout_refusal(
                CalloutRefusal::RoleCheckDropped,
                credential_type,
                Some(transport_client_id),
            );
            return None;
        }
    }

    // The caller's lookup ran before shard 0 answered a peer shard, so an op
    // applied in between can make the credential local. The replayed login
    // then finds it.
    if !is_unknown_locally(shard, lookup) {
        debug!(
            transport_client_id,
            credential_type = %credential_type,
            "external auth callout skipped: credential became local during the gate check"
        );
        return None;
    }

    Some(slot)
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    reason = "test code discards the results that it does not assert on, reuses names for each \
              step and drops the values that it does not check with `let _`"
)]
mod tests {
    use super::*;
    use crate::dispatch::test_support::{
        FIRST_BOOT, SECOND_BOOT, SpyBus, TestMux, TestShard, acknowledge_heartbeat,
        prepare_message, register_reply, request_message, test_shard,
    };
    use crate::session_manager::SessionBinding;
    use consensus::{LocalPipeline, Plane as _, PlaneKind, VsrConsensus};
    use iggy_binary_protocol::Operation;
    use iggy_binary_protocol::WireName;
    use iggy_binary_protocol::requests::streams::CreateStreamRequest;
    use iggy_binary_protocol::requests::users::CreateUserRequest;
    use iggy_binary_protocol::{PrepareOkHeader, ReplyHeader, WireEncode, WireOptions};
    use iggy_common::eviction_reason_to_error;
    use iggy_common::wire_conversions::resource_options_to_wire;
    use iggy_common::{
        HeaderKey, HeaderValue, OptionKey, OptionValue, OptionsProvenance, ResourceOptions,
    };
    use journal::prepare_journal::PrepareJournal;
    use message_bus::installer::conn_info::ClientTransportKind;
    use metadata::IggyMetadata;
    use metadata::impls::metadata::IggySnapshot;
    use metadata::stm::StateMachine as _;
    use metadata::stm::user::{ChangePasswordRequest, CreatePersonalAccessTokenRequest};
    use partitions::{IggyPartitions, PartitionPathLayout, PartitionsConfig};
    use secrecy::SecretString;
    use server_common::MessageBag;
    use server_common::sharding::ShardId;
    use shard::shards_table::PapayaShardsTable;
    use shard::{PartitionConsensusConfig, ReplicaTopology, ShardIdentity};
    use std::future::Future;
    use std::mem::size_of;
    use std::sync::Arc;

    #[test]
    fn given_a_thread_that_waits_and_works_when_reading_its_cpu_time_should_count_only_the_work() {
        const WAIT: Duration = Duration::from_millis(50);
        let before_the_wait = thread_cpu_time();
        std::thread::sleep(WAIT);
        let after_the_wait = thread_cpu_time();
        let hash = crypto::hash_password("password");
        let after_the_work = thread_cpu_time();

        assert!(crypto::verify_password("password", &hash));
        let waiting = after_the_wait.saturating_sub(before_the_wait);
        assert!(waiting < WAIT / 2, "{waiting:?}");
        assert!(after_the_work > after_the_wait);
    }

    #[test]
    fn given_uninitialized_root_when_verifying_credentials_should_return_a_retryable_failure() {
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 0, 3, FIRST_BOOT));
        for result in [
            verify_login_credentials(&shard, "iggy", "iggy"),
            verify_pat_credentials(&shard, "test-token"),
        ] {
            assert!(matches!(
                result,
                Err(LoginRegisterError::Transient(
                    MetadataSubmitError::NotCaughtUp
                ))
            ));
        }
    }

    #[test]
    fn given_user_with_unknown_critical_option_when_logging_in_should_refuse_it() {
        const PASSWORD: &str = "user-password";
        const TOKEN: &str = "user-personal-access-token";
        let unreadable = ResourceOptions::from([
            (
                HeaderKey::from(OptionKey::CriticalKeys),
                OptionValue::explicit(HeaderValue::try_from("a_future_key").expect("marker fits")),
            ),
            (
                HeaderKey::try_from("a_future_key").expect("key fits"),
                OptionValue::explicit(HeaderValue::from(7u64)),
            ),
        ]);
        for (options, refused) in [(ResourceOptions::new(), false), (unreadable, true)] {
            let bus = SpyBus::default();
            let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
            let mux_stm = &shard.plane.metadata().mux_stm;
            mux_stm.users().ensure_root_user("root", "hash");
            mux_stm
                .update(prepare_message(
                    Operation::CreateUser,
                    0,
                    1,
                    &CreateUserRequest {
                        username: WireName::new("user").expect("name fits"),
                        password: server_common::crypto::hash_password(PASSWORD),
                        status: UserStatus::Active.as_code(),
                        permissions: None,
                        options: resource_options_to_wire(&options, OptionsProvenance::All)
                            .expect("options encode"),
                    }
                    .to_bytes(),
                ))
                .expect("user create applies");
            mux_stm
                .update(prepare_message(
                    Operation::CreatePersonalAccessToken,
                    0,
                    2,
                    &CreatePersonalAccessTokenRequest {
                        user_id: 1,
                        name: WireName::new("token").expect("name fits"),
                        expiry: 0,
                        token_hash: PersonalAccessToken::hash_token(TOKEN)
                            .as_bytes()
                            .try_into()
                            .expect("hash fits"),
                    }
                    .to_bytes(),
                ))
                .expect("token create applies");

            let password_login = verify_login_credentials(&shard, "user", PASSWORD);
            let token_login = verify_pat_credentials(&shard, TOKEN);

            if refused {
                assert!(matches!(
                    password_login,
                    Err(LoginRegisterError::InvalidCredentials)
                ));
                assert!(matches!(token_login, Err(LoginRegisterError::UserInactive)));
            } else {
                assert!(password_login.is_ok(), "{password_login:?}");
                assert!(token_login.is_ok(), "{token_login:?}");
            }
        }
    }

    #[test]
    fn terminal_vs_transient() {
        assert!(LoginRegisterError::InvalidCredentials.is_terminal());
        assert!(LoginRegisterError::InvalidToken.is_terminal());
        assert!(!LoginRegisterError::CredentialChanged.is_terminal());
        assert_eq!(
            transient_login_code(&LoginRegisterError::CredentialChanged),
            IggyError::TransientNotAccepted
        );
        assert!(LoginRegisterError::UserInactive.is_terminal());
        assert!(LoginRegisterError::Binding(IggyError::Unauthenticated).is_terminal());
        // Transient is the only recoverable variant: never terminal.
        assert!(!LoginRegisterError::Transient(MetadataSubmitError::PipelineFull).is_terminal());
    }

    #[test]
    fn given_refused_register_or_bind_when_externally_verified_should_retry_at_the_right_stage() {
        for (error, expected) in [
            (
                LoginRegisterError::Transient(MetadataSubmitError::Unauthenticated),
                IggyError::TransientNotAccepted,
            ),
            (
                LoginRegisterError::Binding(IggyError::Unauthenticated),
                IggyError::TransientNotCommitted,
            ),
        ] {
            assert!(error.is_terminal());
            let external = error.after_external_verification();
            assert!(!external.is_terminal());
            assert_eq!(transient_login_code(&external), expected);
        }
        assert!(
            LoginRegisterError::Transient(MetadataSubmitError::ClientIdOwnedByAnotherUser)
                .after_external_verification()
                .is_terminal()
        );
    }

    /// The reasons this module emits must map back to the credential
    /// errors the SDK is expected to surface (the shared
    /// `eviction_reason_to_error` grading both ends).
    #[test]
    fn terminal_login_errors_map_to_typed_sdk_errors() {
        let cases = [
            (
                eviction_reason_for(&LoginRegisterError::InvalidCredentials),
                IggyError::InvalidCredentials,
            ),
            (
                eviction_reason_for(&LoginRegisterError::InvalidToken),
                IggyError::InvalidPersonalAccessToken,
            ),
            (
                eviction_reason_for(&LoginRegisterError::UserInactive),
                IggyError::Unauthenticated,
            ),
        ];
        for (reason, expected) in cases {
            let error = eviction_reason_to_error(reason, 0, 0);
            assert_eq!(
                error.as_code(),
                expected.as_code(),
                "reason {reason:?} must surface as {expected:?}"
            );
        }
    }

    #[test]
    fn unknown_register_outcomes_pin_the_client_identity() {
        for error in [
            IggyError::TransientNotAccepted,
            IggyError::TransientNotCommitted,
        ] {
            assert_eq!(
                transient_login_code(&LoginRegisterError::Binding(error)),
                IggyError::TransientNotCommitted,
                "a post-commit bind refusal must retain the registration identity",
            );
        }
        for error in [
            MetadataSubmitError::ForwardTimedOut,
            MetadataSubmitError::InProgress,
            MetadataSubmitError::Canceled,
        ] {
            assert_eq!(
                transient_login_code(&LoginRegisterError::Transient(error)),
                IggyError::TransientNotCommitted,
            );
        }
        for error in [
            MetadataSubmitError::NotPrimary,
            MetadataSubmitError::NotCaughtUp,
            MetadataSubmitError::PipelineFull,
            MetadataSubmitError::PrimaryUnreachable,
        ] {
            assert_eq!(
                transient_login_code(&LoginRegisterError::Transient(error)),
                IggyError::TransientNotAccepted,
            );
        }
    }

    /// Regression test for the production failure chain "CLI stream
    /// create succeeded, logout failed: Disconnected".
    ///
    /// Why the logout of a CLI invocation used to fail during ITS OWN
    /// successful `stream create`: the catch-up gate was GLOBAL. The suite
    /// runs many CLI invocations against one shared single-node server;
    /// each one is three replicated ops (Register, work, Logout). When
    /// THIS client's logout frame arrived, some SIBLING client's op was
    /// regularly sitting between quorum-ack (`commit_max` advanced inside
    /// `on_ack`) and apply (`commit_min` still behind, driver parked at
    /// the journal read). `submit_logout_in_process` then rejected
    /// `NotCaughtUp`, and `handle_logout_request` swallowed the error: no
    /// reply frame, session left bound. A one-shot CLI saw only a dead
    /// connection — "Problem with server logout / Disconnected" — and
    /// exited non-zero although its create committed; the harness retry
    /// then tripped "already exists".
    ///
    /// This test rebuilds that interleaving deterministically (client B =
    /// the sibling parked mid-commit; client A = the CLI logging out) and
    /// pins the contract that fixed it (non-register ops carry no
    /// catch-up gate, see `submit_logout_in_process`):
    ///
    ///   a client-initiated logout must always produce a reply frame and
    ///   unbind the transport session, even while a sibling's commit is
    ///   in flight — the logout simply pipelines behind it.
    #[compio::test]
    async fn logout_rejected_by_closed_gate_must_still_reply_to_client() {
        const CLIENT_A: u128 = 1;
        const CLIENT_B: u128 = 2;
        const SESSION: u64 = 1;
        const ACTING_USER: u32 = 7;
        const TRANSPORT_A: u128 = 77;

        let dir = tempfile::tempdir().unwrap();
        let journal = PrepareJournal::open(&dir.path().join("journal.wal"), 0)
            .await
            .unwrap();
        let bus = SpyBus::default();
        let consensus = VsrConsensus::new(
            1,
            0,
            1,
            server_common::sharding::METADATA_GROUP,
            bus.clone(),
            LocalPipeline::new(),
        );
        consensus.init();
        let metadata: IggyMetadata<_, PrepareJournal, IggySnapshot, TestMux> = IggyMetadata::new(
            Some(consensus),
            Some(journal),
            None,
            None,
            TestMux::default(),
            None,
        );
        let partitions = IggyPartitions::new(
            ShardId::new(0),
            PartitionsConfig {
                messages_required_to_save: 1,
                size_of_messages_required_to_save: iggy_common::IggyByteSize::from(1024_u64),
                disk_io: server_common::disk_io::DiskIo::Buffered,
                validate_checksum: true,
                segment_size: iggy_common::IggyByteSize::from(1_048_576_u64),
                preallocate_segments: false,
                key_context: Arc::default(),
                path_layout: PartitionPathLayout::default(),
            },
        );
        let shard = Rc::new(TestShard::without_inbox(
            ShardIdentity::new(0, "logout-window-test".to_string()),
            bus.clone(),
            metadata,
            partitions,
            PapayaShardsTable::new(),
            PartitionConsensusConfig::new(1, ReplicaTopology::new(0, 1), bus.clone()),
        ));
        let md = shard.plane.metadata();
        let consensus = md.consensus.as_ref().unwrap();

        // A and B hold committed sessions (as after their CLI logins).
        for client in [CLIENT_A, CLIENT_B] {
            md.client_table
                .borrow_mut()
                .commit_register(
                    client,
                    ACTING_USER,
                    [0x5a; 32],
                    register_reply(client, SESSION),
                )
                .unwrap();
        }
        // A's transport connection, authenticated + bound — the state a
        // CLI connection is in right after its create-stream reply.
        let sessions = Rc::new(RefCell::new(SessionManager::new()));
        sessions.borrow_mut().ensure_connection(
            TRANSPORT_A,
            "127.0.0.1:34567".parse().unwrap(),
            ClientTransportKind::Tcp,
            std::time::Instant::now(),
        );
        let attachment = md
            .client_table
            .borrow_mut()
            .attach_session(CLIENT_A, SESSION, ACTING_USER)
            .unwrap();
        sessions
            .borrow_mut()
            .bind_authenticated_connection(
                TRANSPORT_A,
                SessionBinding {
                    client_id: CLIENT_A,
                    session: SESSION,
                    user_id: ACTING_USER,
                },
                attachment,
                SESSION,
                std::time::Instant::now(),
            )
            .unwrap();

        // Sibling B's op: prepared, journaled, self-acked through the real
        // replicate path. (The public submit API cannot be used to open
        // the window: `dispatch_prepare_and_await` pumps its own loopback
        // inline, committing before it returns. Production's window is a
        // sibling submit task parked INSIDE `on_ack`'s awaits — modeled
        // below by driving `on_ack` by hand.)
        let create_body = CreateStreamRequest {
            name: iggy_binary_protocol::primitives::identifier::WireName::new("s1").unwrap(),
            options: WireOptions::empty(),
        }
        .to_bytes();
        let prepare = prepare_message(Operation::CreateStream, CLIENT_B, 1, &create_body)
            .transmute_header(|old, header| {
                *header = old;
                header.user_id = ACTING_USER;
                header.checksum = header.identity_checksum();
            });
        consensus.pipeline_message(PlaneKind::Metadata, &prepare);
        md.on_replicate(prepare).await;
        let mut loopback = Vec::new();
        consensus.drain_loopback_into(&mut loopback);
        let ack = loopback
            .pop()
            .expect("one self-ack per replicated prepare")
            .try_into_typed::<PrepareOkHeader>()
            .expect("loopback holds self PrepareOks");

        // Open the window: first poll of `on_ack` advances commit_max at
        // quorum, then parks at the journal read — commit_min unchanged.
        // Every production NotCaughtUp logout was submitted exactly here.
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let mut driver = Box::pin(md.on_ack(ack));
        assert!(
            driver.as_mut().poll(&mut cx).is_pending(),
            "driver must park mid-commit at the journal read"
        );
        assert_eq!(consensus.commit_max(), 1);
        assert_eq!(consensus.commit_min(), 0);

        // A's logout lands in the window, through the real dispatch path.
        let logout = request_message(Operation::Logout, CLIENT_A, SESSION, 2, &[]);
        handle_logout_request(
            &shard,
            &sessions,
            ClientOrigin::capture(&shard.bus, TRANSPORT_A),
            logout,
        )
        .await;

        // DESIRED CONTRACT (red on current code): the client must never be
        // left in silence — that silence is what a one-shot CLI reports as
        // "Problem with server logout / Disconnected".
        assert!(
            bus.client_replies
                .borrow()
                .iter()
                .any(|(client, _)| *client == TRANSPORT_A),
            "logout must produce a reply frame to the client even while the \
             catch-up gate is closed (silence = CLI 'Disconnected', exit 1)"
        );
        assert_eq!(
            sessions.borrow().get_session(TRANSPORT_A),
            None,
            "transport session must be unbound by a client-initiated logout; \
             the VSR slot may lapse to the eviction sweep"
        );
    }

    #[compio::test]
    async fn given_a_lagging_backup_when_the_primary_checks_its_password_proof_should_refuse_the_old_revision()
     {
        const CLIENT: u128 = 7;
        const EPOCH: u64 = 2;
        const ROTATION: u64 = EPOCH + 1;
        const VERIFIER: [u8; 32] = [0x5a; 32];
        let primary_bus = SpyBus::default();
        // Password hashing is slow, so a running clock could end the lease.
        primary_bus.monotonic.set(Some(1));
        let primary = Rc::new(test_shard(&primary_bus, 0, 3, FIRST_BOOT));
        let backup = Rc::new(test_shard(&SpyBus::default(), 1, 3, FIRST_BOOT));
        let original_hash = server_common::crypto::hash_password("original");
        for shard in [&primary, &backup] {
            shard
                .plane
                .metadata()
                .mux_stm
                .users()
                .ensure_root_user("root", &original_hash);
        }
        let metadata = primary.plane.metadata();
        acknowledge_heartbeat(metadata.consensus.as_ref().expect("metadata consensus"));
        metadata
            .client_table
            .borrow_mut()
            .commit_register(CLIENT, 0, VERIFIER, register_reply(CLIENT, EPOCH))
            .expect("existing registration");
        let change = ChangePasswordRequest {
            keep_session: true,
            user_id: iggy_binary_protocol::WireIdentifier::numeric(0),
            access_revision: 1,
            password_hash: server_common::crypto::hash_password("rotated"),
        };
        let prepare = prepare_message(Operation::ChangePassword, CLIENT, 1, &change.to_bytes())
            .transmute_header(|old, header: &mut PrepareHeader| {
                *header = old;
                header.op = ROTATION;
                header.session = EPOCH;
            });
        let changed = metadata::apply_committed_prepare(
            &*metadata.mux_stm,
            &metadata.client_table,
            true,
            |_| {},
            prepare,
        );
        assert_eq!(
            iggy_binary_protocol::result_code(changed.reply.body()),
            Some(0)
        );

        for (shard, password, expected) in [
            (&backup, "original", ForwardRegisterOutcome::Unauthenticated),
            (&primary, "rotated", ForwardRegisterOutcome::Ok),
        ] {
            let (user_id, credential) = verify_login_credentials(shard, "root", password)
                .expect("current password on the verifying replica");
            primary_bus.replica_sends.borrow_mut().clear();
            answer_forwarded_register(
                &primary,
                CLIENT,
                user_id,
                RegisterRequest {
                    credential,
                    bind_verifier: VERIFIER,
                },
                1,
                1,
            )
            .await;
            let (target, reply) = primary_bus.sole_replica_send::<ForwardRegisterResultHeader>();
            assert_eq!(target, 1);
            assert_eq!(reply.outcome, expected);
            assert_eq!(
                reply.epoch,
                if expected == ForwardRegisterOutcome::Ok {
                    EPOCH
                } else {
                    0
                }
            );
        }
    }

    /// A backup's login: it forwards the register it authenticated to the
    /// view's primary and completes on the primary's verdict, with the whole
    /// round trip going through the real shard ingest arm.
    #[compio::test]
    async fn backup_forwards_register_and_completes_on_the_primary_verdict() {
        const CLIENT: u128 = 0xCAFE;
        const USER: u32 = 7;
        const EPOCH: u64 = 41;
        const WATERMARK: u64 = 9;

        let bus = SpyBus::default();
        // Replica 1 of 3, view 0: `primary_index(0)` is replica 0.
        let shard = Rc::new(test_shard(&bus, 1, 3, FIRST_BOOT));
        let login = {
            let shard = Rc::clone(&shard);
            compio::runtime::spawn(async move {
                submit_register_local_or_forward(
                    &shard,
                    CLIENT,
                    USER,
                    RegisterRequest {
                        credential: CredentialProof::account(1, 1),
                        bind_verifier: [0x5a; 32],
                    },
                )
                .await
            })
        };
        await_forward(&bus).await;
        let (target, forward) = bus.sole_replica_send::<ForwardRegisterHeader>();
        assert_eq!(target, 0, "forward must address the view's primary");
        assert_eq!(forward.command, Command::ForwardRegister);
        assert_eq!(forward.client, CLIENT);
        assert_eq!(
            forward.user_id, USER,
            "the forwarded identity is the payload"
        );
        assert_eq!(forward.replica, 1, "the origin names itself for the answer");
        assert_ne!(forward.nonce, 0);
        assert_eq!(forward.verify_frame(), Ok(()), "the frame must be sealed");
        assert_eq!(forward.validate(), Ok(()));

        shard
            .on_message(forward_register_result(
                &forward,
                ForwardRegisterOutcome::Ok,
                EPOCH,
                WATERMARK,
            ))
            .await;
        assert_eq!(
            login.await.expect("the login task ran to completion"),
            Ok(BoundSession {
                epoch: EPOCH,
                watermark: WATERMARK,
            })
        );
    }

    #[compio::test]
    async fn backup_forwards_logout_and_completes_on_the_primary_verdict() {
        const CLIENT: u128 = 0xCAFE;
        const SESSION: u64 = 41;
        const REQUEST: u64 = 9;
        const COMMIT: u64 = 42;

        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 1, 3, FIRST_BOOT));
        let logout = {
            let shard = Rc::clone(&shard);
            compio::runtime::spawn(async move {
                submit_logout_local_or_forward(&shard, CLIENT, SESSION, REQUEST).await
            })
        };
        await_forward(&bus).await;
        let (target, forward) = bus.sole_replica_send::<ForwardLogoutHeader>();
        assert_eq!(target, 0, "forward must address the view's primary");
        assert_eq!(forward.command, Command::ForwardLogout);
        assert_eq!(forward.client, CLIENT);
        assert_eq!(forward.session, SESSION);
        assert_eq!(forward.request, REQUEST);
        assert_eq!(forward.replica, 1);
        assert_ne!(forward.nonce, 0);
        assert_eq!(forward.verify_frame(), Ok(()));
        assert_eq!(forward.validate(), Ok(()));

        shard
            .on_message(forward_logout_result_message(&forward, &Ok(COMMIT)))
            .await;
        assert_eq!(
            logout.await.expect("the logout task ran to completion"),
            Ok(COMMIT)
        );
    }

    #[compio::test]
    async fn unanswered_logout_forward_times_out_and_clears_the_waiter() {
        let bus = SpyBus::default();
        bus.instant_timers.set(true);
        let shard = Rc::new(test_shard(&bus, 1, 3, FIRST_BOOT));

        let outcome = submit_logout_local_or_forward(&shard, 0xCAFE, 41, 9).await;
        assert_eq!(outcome, Err(MetadataSubmitError::ForwardTimedOut));

        let (_, forward) = bus.sole_replica_send::<ForwardLogoutHeader>();
        shard
            .on_message(forward_logout_result_message(&forward, &Ok(42)))
            .await;
    }

    #[test]
    fn unknown_logout_outcomes_pin_the_session() {
        for error in [
            MetadataSubmitError::ForwardTimedOut,
            MetadataSubmitError::InProgress,
            MetadataSubmitError::Canceled,
        ] {
            assert_eq!(logout_deny_code(&error), IggyError::TransientNotCommitted);
        }
        for error in [
            MetadataSubmitError::NotPrimary,
            MetadataSubmitError::PipelineFull,
            MetadataSubmitError::PrimaryUnreachable,
        ] {
            assert_eq!(logout_deny_code(&error), IggyError::TransientNotAccepted);
        }
    }

    /// The ownership refusal is the one terminal verdict, and it has to stay
    /// terminal across the hop or the SDK replays a login that cannot succeed.
    #[compio::test]
    async fn forwarded_register_keeps_the_ownership_refusal_terminal() {
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 1, 3, FIRST_BOOT));
        let login = {
            let shard = Rc::clone(&shard);
            compio::runtime::spawn(async move {
                submit_register_local_or_forward(
                    &shard,
                    0xCAFE,
                    7,
                    RegisterRequest {
                        credential: CredentialProof::account(1, 1),
                        bind_verifier: [0x5a; 32],
                    },
                )
                .await
            })
        };
        await_forward(&bus).await;
        let (_, forward) = bus.sole_replica_send::<ForwardRegisterHeader>();
        shard
            .on_message(forward_register_result(
                &forward,
                ForwardRegisterOutcome::ClientIdOwnedByAnotherUser,
                0,
                0,
            ))
            .await;
        let error = login
            .await
            .expect("the login task ran to completion")
            .expect_err("the refusal must surface");
        assert_eq!(error, MetadataSubmitError::ClientIdOwnedByAnotherUser);
        assert!(!error.is_transient(), "the refusal must stay terminal");
    }

    /// A primary that never answers must not strand the login or leak its
    /// parked entry; the client gets a transient failure and replays.
    #[compio::test]
    async fn unanswered_forward_times_out_and_clears_the_parked_login() {
        let bus = SpyBus::default();
        bus.instant_timers.set(true);
        let shard = Rc::new(test_shard(&bus, 1, 3, FIRST_BOOT));

        let outcome = submit_register_local_or_forward(
            &shard,
            0xCAFE,
            7,
            RegisterRequest {
                credential: CredentialProof::account(1, 1),
                bind_verifier: [0x5a; 32],
            },
        )
        .await;
        assert_eq!(outcome, Err(MetadataSubmitError::ForwardTimedOut));
        assert!(
            outcome.unwrap_err().is_transient(),
            "a lost answer is replayable"
        );

        // The parked entry is gone: the answer that arrives late finds nothing
        // and is dropped rather than completing a login nobody is waiting on.
        let (_, forward) = bus.sole_replica_send::<ForwardRegisterHeader>();
        shard
            .on_message(forward_register_result(
                &forward,
                ForwardRegisterOutcome::Ok,
                41,
                0,
            ))
            .await;
    }

    /// The reply frame is where an unknown outcome has to be told apart from a
    /// refusal: a forward that timed out may still commit, so the client must
    /// replay under the same client id instead of failing over under a fresh
    /// one. A verdict that refused the register carries no such doubt.
    #[compio::test]
    async fn transient_login_reply_marks_a_timed_out_forward_not_committed() {
        const TRANSPORT: u128 = 91;
        const VSR_CLIENT: u128 = 0xCAFE;
        const RESULT_OFFSET: usize = size_of::<ReplyHeader>() + 8;

        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 1, 3, FIRST_BOOT));
        let request = request_message(Operation::Register, VSR_CLIENT, 0, 0, &[]);

        for (submit_error, expected) in [
            (
                MetadataSubmitError::ForwardTimedOut,
                IggyError::TransientNotCommitted,
            ),
            (
                MetadataSubmitError::NotPrimary,
                IggyError::TransientNotAccepted,
            ),
        ] {
            let error = LoginRegisterError::Transient(submit_error);
            surface_login_failure(
                &shard,
                ClientOrigin::capture(&shard.bus, TRANSPORT),
                request.header(),
                &error,
            )
            .await;

            let replies = bus.client_replies.borrow();
            assert_eq!(replies.len(), 1, "a transient login must answer a frame");
            let (client, frame) = &replies[0];
            assert_eq!(*client, TRANSPORT, "reply must target the transport id");
            let result =
                u32::from_le_bytes(frame[RESULT_OFFSET..RESULT_OFFSET + 4].try_into().unwrap());
            assert_eq!(result, expected.as_code(), "{error} must reply {expected}");
            drop(replies);
            bus.client_replies.borrow_mut().clear();
        }
    }

    /// A restart must not re-mint the nonce sequence of the boot before it. The
    /// nonce is never persisted, and an answer to a pre-restart forward can
    /// still be in flight: routed by a repeated nonce it would confirm a login
    /// the cluster never committed, with another client's epoch.
    #[compio::test]
    async fn a_restart_moves_the_forward_nonce_sequence() {
        assert_ne!(
            first_forward_nonce(FIRST_BOOT).await,
            first_forward_nonce(SECOND_BOOT).await,
            "each boot must start its nonce sequence somewhere the other did not"
        );
    }

    /// Seeding the counter from the incarnation means it can start one step
    /// short of wrapping, and a zero nonce is a frame every replica rejects.
    #[compio::test]
    async fn wrapping_forward_nonce_counter_skips_zero() {
        let nonce = first_forward_nonce(u128::from(u64::MAX)).await;
        assert_ne!(
            nonce & u128::from(u64::MAX),
            0,
            "a counter that wrapped must not contribute a zero nonce half"
        );
    }

    /// An answer echoing a client the nonce was never parked for must neither
    /// complete that login nor evict it, since a repeated nonce is exactly what
    /// a late cross-boot answer carries.
    #[compio::test]
    async fn forward_result_for_another_client_leaves_the_login_parked() {
        const CLIENT: u128 = 0xCAFE;
        const EPOCH: u64 = 41;
        const WATERMARK: u64 = 9;
        const FOREIGN_EPOCH: u64 = 77;

        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 1, 3, FIRST_BOOT));
        let login = {
            let shard = Rc::clone(&shard);
            compio::runtime::spawn(async move {
                submit_register_local_or_forward(
                    &shard,
                    CLIENT,
                    7,
                    RegisterRequest {
                        credential: CredentialProof::account(1, 1),
                        bind_verifier: [0x5a; 32],
                    },
                )
                .await
            })
        };
        await_forward(&bus).await;
        let (_, forward) = bus.sole_replica_send::<ForwardRegisterHeader>();

        let mut foreign = forward;
        foreign.client = CLIENT + 1;
        shard
            .on_message(forward_register_result(
                &foreign,
                ForwardRegisterOutcome::Ok,
                FOREIGN_EPOCH,
                0,
            ))
            .await;
        shard
            .on_message(forward_register_result(
                &forward,
                ForwardRegisterOutcome::Ok,
                EPOCH,
                WATERMARK,
            ))
            .await;
        assert_eq!(
            login.await.expect("the login task ran to completion"),
            Ok(BoundSession {
                epoch: EPOCH,
                watermark: WATERMARK,
            }),
            "the login must bind the epoch addressed to it, and must still be \
             parked to receive it"
        );
    }

    /// A node that is primary itself never forwards -- that is what bounds a
    /// forward at one hop.
    #[compio::test]
    async fn primary_proposes_locally_instead_of_forwarding() {
        let bus = SpyBus::default();
        // Replica 0 of 3, view 0: this node IS the primary.
        let shard = Rc::new(test_shard(&bus, 0, 3, FIRST_BOOT));

        // No journal on the test shard, so the proposal cannot commit; what
        // matters is that nothing left over the interconnect.
        let _ = compio::time::timeout(
            Duration::from_millis(50),
            Box::pin(submit_register_local_or_forward(
                &shard,
                0xCAFE,
                7,
                RegisterRequest {
                    credential: CredentialProof::account(1, 1),
                    bind_verifier: [0x5a; 32],
                },
            )),
        )
        .await;
        assert!(
            bus.replica_sends.borrow().is_empty(),
            "a primary must propose in process"
        );
    }

    /// The nonce a shard booted at `incarnation` stamps on its first forward.
    /// Nobody answers, so the login abandons on the instant timer; the frame it
    /// left on the bus is what the caller is after.
    async fn first_forward_nonce(incarnation: u128) -> u128 {
        let bus = SpyBus::default();
        bus.instant_timers.set(true);
        let shard = Rc::new(test_shard(&bus, 1, 3, incarnation));
        let outcome = submit_register_local_or_forward(
            &shard,
            0xCAFE,
            7,
            RegisterRequest {
                credential: CredentialProof::account(1, 1),
                bind_verifier: [0x5a; 32],
            },
        )
        .await;
        assert_eq!(outcome, Err(MetadataSubmitError::ForwardTimedOut));
        bus.sole_replica_send::<ForwardRegisterHeader>().1.nonce
    }

    /// Let a spawned login run until it has parked on the primary's answer.
    async fn await_forward(bus: &SpyBus) {
        for _ in 0..1000 {
            if !bus.replica_sends.borrow().is_empty() {
                return;
            }
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        panic!("the login never forwarded a register");
    }

    /// A sealed `ForwardRegisterResult` addressed to `forward`'s nonce.
    fn forward_register_result(
        forward: &ForwardRegisterHeader,
        outcome: ForwardRegisterOutcome,
        epoch: u64,
        watermark: u64,
    ) -> MessageBag {
        let bound = match outcome {
            ForwardRegisterOutcome::Ok => Ok(BoundSession { epoch, watermark }),
            ForwardRegisterOutcome::ClientIdOwnedByAnotherUser => {
                Err(MetadataSubmitError::ClientIdOwnedByAnotherUser)
            }
            ForwardRegisterOutcome::NotPrimary
            | ForwardRegisterOutcome::NotCaughtUp
            | ForwardRegisterOutcome::PipelineFull
            | ForwardRegisterOutcome::InProgress
            | ForwardRegisterOutcome::Canceled
            | ForwardRegisterOutcome::Unauthenticated => Err(MetadataSubmitError::NotPrimary),
        };
        MessageBag::ForwardRegisterResult(build_forward_register_result_message(
            forward.cluster,
            forward.view,
            0,
            forward.client,
            forward.nonce,
            &bound,
        ))
    }

    fn forward_logout_result_message(
        forward: &ForwardLogoutHeader,
        outcome: &Result<u64, MetadataSubmitError>,
    ) -> MessageBag {
        MessageBag::ForwardLogoutResult(build_forward_logout_result_message(
            forward.cluster,
            forward.view,
            0,
            forward.client,
            forward.nonce,
            outcome,
        ))
    }

    // ── node_is_applied_settled_primary ────────────────────────────────

    #[compio::test]
    async fn given_backup_shard_0_when_checking_primary_should_return_false() {
        let bus = SpyBus::default();
        // Replica 1 of 3 at view 0: primary_index(0) == 0, so this is a backup.
        let shard = Rc::new(test_shard(&bus, 1, 3, FIRST_BOOT));
        assert_eq!(node_is_applied_settled_primary(&shard).await, Some(false));
    }

    #[compio::test]
    async fn given_primary_shard_0_when_checking_primary_should_return_true() {
        let bus = SpyBus::default();
        // Replica 0 of 3 at view 0: primary_index(0) == 0, so this IS the primary.
        let shard = Rc::new(test_shard(&bus, 0, 3, FIRST_BOOT));
        assert_eq!(node_is_applied_settled_primary(&shard).await, Some(true));
    }

    #[compio::test]
    async fn given_standalone_shard_0_when_checking_primary_should_return_true() {
        let bus = SpyBus::default();
        // Solo replica: always primary.
        let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
        assert_eq!(node_is_applied_settled_primary(&shard).await, Some(true));
    }

    #[compio::test]
    async fn given_primary_with_unapplied_recovered_log_when_checking_primary_should_return_false()
    {
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 0, 3, FIRST_BOOT));
        let consensus = shard.plane.metadata().consensus.as_ref().expect("shard 0");
        consensus.set_recovery_barrier(1);
        consensus.advance_commit_max(1);
        assert!(consensus.is_normal() && consensus.is_primary());
        assert_eq!(
            node_is_applied_settled_primary(&shard).await,
            Some(false),
            "the unapplied op can create the credential of the login"
        );

        consensus.advance_commit_min(1);
        assert_eq!(node_is_applied_settled_primary(&shard).await, Some(true));
    }

    /// The caller found no token, then shard 0 applied its create op before the
    /// gate answered. No session is bound, so only the local recheck replies.
    #[compio::test]
    async fn given_token_applied_after_lookup_when_calling_out_should_answer_retryable() {
        const TRANSPORT: u128 = 7;
        const TOKEN: &str = "late-token";
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
        let mux_stm = &shard.plane.metadata().mux_stm;
        mux_stm.users().ensure_root_user("root", "hash");
        let token = SecretString::from(TOKEN.to_owned());
        let token_hash = PersonalAccessToken::hash_token(TOKEN);
        assert!(is_unknown_locally(
            &shard,
            LocalLookup::PatHash(&token_hash)
        ));

        mux_stm
            .update(prepare_message(
                Operation::CreatePersonalAccessToken,
                0,
                1,
                &CreatePersonalAccessTokenRequest {
                    user_id: 0,
                    name: WireName::new("token").expect("name fits"),
                    expiry: 0,
                    token_hash: token_hash.as_bytes().try_into().expect("hash fits"),
                }
                .to_bytes(),
            ))
            .expect("token create applies");

        let request = request_message(Operation::Register, 0xCAFE, 0, 1, &[]);
        external_auth_login(
            &shard,
            &Rc::new(RefCell::new(SessionManager::new())),
            &configs::external_auth::ExternalAuthConfig::default(),
            ClientOrigin::capture(&bus, TRANSPORT),
            request.header(),
            LocalLookup::PatHash(&token_hash),
            Credentials::PersonalAccessToken { token: &token },
            ClientRegistration {
                client_version: &ClientVersionInfo {
                    protocol_version: 0,
                    sdk_name: WireName::new("test").expect("name fits"),
                    sdk_version: WireName::new("0").expect("version fits"),
                },
                secret: &BindSecret::new(Box::new([0x5a; 32])),
            },
        )
        .await;
        let replies = bus.client_replies.borrow();
        assert_eq!(
            replies.len(),
            1,
            "a token that became local must be refused before the callout"
        );
        let (client, frame) = &replies[0];
        assert_eq!(*client, TRANSPORT);
        let header: &ReplyHeader = bytemuck::checked::from_bytes(&frame[..HEADER_SIZE]);
        assert_eq!(
            header.command,
            Command::Reply,
            "refusal must be a retryable Reply, not a terminal Eviction"
        );
        assert_eq!(
            iggy_binary_protocol::result_code(&frame[HEADER_SIZE..]),
            Some(IggyError::TransientNotAccepted.as_code()),
            "a token that became local must answer TransientNotAccepted"
        );
    }

    /// Build a peer shard (id=1, no consensus) with a shard-0 inbox for
    /// forwarded `IsAppliedSettledPrimary` queries, then run `node_is_applied_settled_primary`
    /// and answer with `shard0_answer` (`None` drops the reply sender).
    async fn peer_shard_primary_check(shard0_answer: Option<bool>) -> Option<bool> {
        let bus = SpyBus::default();

        let (senders, mut inboxes, _reply_inboxes) = shard::shard_mesh_channels(2, 16, 16);
        let shard0_inbox = inboxes[0].take().expect("shard 0 inbox");

        let metadata: IggyMetadata<VsrConsensus<SpyBus>, PrepareJournal, IggySnapshot, TestMux> =
            IggyMetadata::new(None, None, None, None, TestMux::default(), None);
        let partitions = IggyPartitions::new(
            ShardId::new(1),
            PartitionsConfig {
                messages_required_to_save: 1,
                size_of_messages_required_to_save: iggy_common::IggyByteSize::from(1024_u64),
                disk_io: server_common::disk_io::DiskIo::Buffered,
                validate_checksum: true,
                segment_size: iggy_common::IggyByteSize::from(1_048_576_u64),
                preallocate_segments: false,
                key_context: Arc::default(),
                path_layout: PartitionPathLayout::default(),
            },
        );
        let mut peer = TestShard::without_inbox(
            ShardIdentity::new(1, "peer-shard-test".to_string()),
            bus.clone(),
            metadata,
            partitions,
            PapayaShardsTable::new(),
            PartitionConsensusConfig::new(1, ReplicaTopology::new(0, 3), bus.clone()),
        );
        peer.attach_senders(senders);
        let peer = Rc::new(peer);

        let peer_clone = Rc::clone(&peer);
        let check =
            compio::runtime::spawn(
                async move { node_is_applied_settled_primary(&peer_clone).await },
            );

        let frame = shard0_inbox.recv().await.expect("frame from peer");
        match frame {
            shard::ShardFrame::Lifecycle(shard::LifecycleFrame::MetadataSubmit(
                shard::MetadataSubmit::IsAppliedSettledPrimary { reply },
            )) => {
                if let Some(answer) = shard0_answer {
                    let _ = reply.try_send(answer);
                }
            }
            shard::ShardFrame::Consensus { .. }
            | shard::ShardFrame::Replica { .. }
            | shard::ShardFrame::Lifecycle(_)
            | _ => panic!("expected IsAppliedSettledPrimary"),
        }

        check.await.expect("join")
    }

    /// A non-metadata shard (id > 0, consensus = None) forwards the check to
    /// shard 0. When shard 0's consensus says "backup", the peer shard must
    /// get `Some(false)` back (not the primary).
    #[compio::test]
    async fn given_peer_shard_on_backup_node_when_checking_primary_should_return_false() {
        assert_eq!(
            peer_shard_primary_check(Some(false)).await,
            Some(false),
            "peer shard on a backup node must not report primary"
        );
    }

    /// Same as above but shard 0 is the primary: the peer shard must get
    /// `Some(true)` back.
    #[compio::test]
    async fn given_peer_shard_on_primary_node_when_checking_primary_should_return_true() {
        assert_eq!(
            peer_shard_primary_check(Some(true)).await,
            Some(true),
            "peer shard on the primary node must report primary"
        );
    }

    /// When shard 0 drops the query without answering (inbox full or shutdown),
    /// the peer shard must see `None` rather than misreporting `NotPrimary`.
    #[compio::test]
    async fn given_peer_shard_when_shard_0_drops_role_check_should_return_none() {
        assert_eq!(
            peer_shard_primary_check(None).await,
            None,
            "a dropped role check must be distinct from an explicit false"
        );
    }
}
