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

use crate::session::ConsensusSession;
use iggy_binary_protocol::codec::WireEncode;
use iggy_binary_protocol::codes::LOGOUT_USER_CODE;
use iggy_binary_protocol::requests::system::SessionIdentity;
use iggy_binary_protocol::requests::users::LogoutUserRequest;
use iggy_binary_protocol::requests::users::login_register::BindSecret;
use iggy_binary_protocol::{
    ClientVersionInfo, HEADER_SIZE, IGGY_PROTOCOL_VERSION_MIN, ROUTES_BY_EPOCH,
};
use iggy_common::{
    AutoLogin, BinaryOperationLineage, ConsumerGroupClientState, Credentials, IdKind, Identifier,
    IggyError, PendingOperationsConfig,
};
use lanes::{Lanes, ProvedOutcomes};
use pending::PendingOperations;
use secrecy::{ExposeSecret, SecretString};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::sync::watch;

mod lanes;
mod pending;
mod producer_ids;

pub use lanes::{FetchSettlement, LaneKey, LaneTicket, RetainedOperation};

/// The session state that every link of one client shares: the consensus
/// session, its epoch, the lanes, the metadata watermark and the sign-in.
///
/// Lock order is session, lanes, then either the proved outcomes or the
/// pending-operation usage. The sign-in also comes after the session. The epoch
/// is read and written under session or lanes, never the other way round. No
/// lock is held across an await.
#[derive(Debug)]
pub struct SessionOwner {
    /// The initial client id identifies this owner even after session replacement.
    operation_owner: u128,
    session: Mutex<ConsensusSession>,
    /// Changed only under the `session` lock. Every reset raises the fence,
    /// so a route, a link binding or a frame made under an older fence
    /// belongs to a replaced session.
    epoch: watch::Sender<SessionEpoch>,
    lanes: Mutex<Lanes>,
    proved: Mutex<ProvedOutcomes>,
    pending: Arc<PendingOperations>,
    /// Fetch blocks outlive sessions, unlike replayable mutation reservations.
    pending_fetches: Arc<PendingOperations>,
    consumer_group_state: Arc<ConsumerGroupClientState>,
    /// The highest metadata commit a reply showed. A reset keeps it.
    metadata_watermark: AtomicU64,
    protocol: AtomicU32,
    sign_in: Mutex<SignIn>,
    auto_login: AutoLogin,
}

/// The fence of the current session, whether the session is bound, and the
/// lineage of its sign-in.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SessionEpoch {
    pub(crate) fence: u64,
    pub(crate) bound: bool,
    /// A link reset the session because the server lost it, so the client
    /// still signs in again by itself. Only a sign-in, the start of an
    /// explicit one, an explicit reset or a forget clears it.
    pub(crate) sign_in_owed: bool,
    /// Rises when the caller signs in or out, and when the server refuses a
    /// sign-in of the client. A call continues only in the lineage that it
    /// started in, so it never runs under a session that the caller signed
    /// in to later. A recovery by the client keeps the lineage.
    pub(crate) lineage: u64,
}

/// Whether logout ended an owed sign-in locally or must send a request in the captured session.
pub enum SignOut {
    /// An owed automatic sign-in was cancelled locally without contacting the server.
    SignedOutLocally,
    /// A bound session was captured and requires a `LOGOUT_USER` request.
    Started(SessionEpoch),
}

/// An active in-flight `LogoutUser` sequence scoped to a caller lineage.
#[derive(Debug, Clone, Copy)]
struct ActiveSignOut {
    lineage: u64,
    in_flight: usize,
}

#[derive(Debug, Default)]
struct SignIn {
    /// Explicit attempts and credential refusals require another caller sign-in.
    blocked: bool,
    /// Suppresses automatic sign-in after a completed or uncertain logout while
    /// keeping configured `AutoLogin` credentials visible to raw admission checks.
    /// Cleared on the next explicit sign-in or disconnect.
    signed_out: bool,
    /// Lets a reconnect, to this node or after a failover to another one,
    /// sign in again instead of surfacing `Unauthenticated`. A logout and an
    /// explicit disconnect clear it.
    remembered: Option<RememberedSignIn>,
    /// In-flight `LogoutUser` requests for a lineage. While non-empty, losing
    /// the session must not schedule an automatic sign-in that would undo the
    /// logout.
    signing_out: Option<ActiveSignOut>,
    /// A committed change for the user of a configured `AutoLogin`. The
    /// configuration cannot be rewritten, and every login replaces
    /// `remembered`, so only here does the change reach every later sign-in.
    configured_password: Option<SecretString>,
    configured_username: Option<String>,
    /// User id verified for the configured `AutoLogin` user, so a stale
    /// username refresh cannot switch automatic sign-in to another user.
    configured_user_id: Option<u32>,
}

impl SignIn {
    const fn is_signing_out(&self, lineage: u64) -> bool {
        matches!(
            self.signing_out,
            Some(ActiveSignOut {
                lineage: active,
                in_flight,
            }) if active == lineage && in_flight > 0
        )
    }

    fn decrement_signing_out(&mut self, lineage: u64) {
        if let Some(ActiveSignOut {
            lineage: active,
            in_flight,
        }) = self.signing_out
            && active == lineage
        {
            self.signing_out = in_flight
                .checked_sub(1)
                .filter(|&left| left > 0)
                .map(|left| ActiveSignOut {
                    lineage,
                    in_flight: left,
                });
        }
    }
}

/// The sign-in a login on this client succeeded with. A password change can
/// target any user, so the id decides whether a change applies here.
#[derive(Debug)]
struct RememberedSignIn {
    credentials: Credentials,
    user_id: u32,
}

impl SessionOwner {
    #[cfg(test)]
    pub(crate) fn new(auto_login: AutoLogin) -> Self {
        Self::with_pending_operations(auto_login, PendingOperationsConfig::default())
    }

    pub(crate) fn with_pending_operations(
        auto_login: AutoLogin,
        pending_operations: PendingOperationsConfig,
    ) -> Self {
        let session = ConsensusSession::new();
        Self {
            operation_owner: session.client_id(),
            session: Mutex::new(session),
            epoch: watch::Sender::new(SessionEpoch::default()),
            lanes: Mutex::default(),
            proved: Mutex::new(ProvedOutcomes::new(pending_operations.max_operations)),
            pending: Arc::new(PendingOperations::new(pending_operations)),
            pending_fetches: Arc::new(PendingOperations::new(pending_operations)),
            consumer_group_state: Arc::default(),
            metadata_watermark: AtomicU64::new(0),
            protocol: AtomicU32::new(IGGY_PROTOCOL_VERSION_MIN),
            sign_in: Mutex::default(),
            auto_login,
        }
    }

    pub(crate) fn record_protocol(&self, version: u32) {
        self.protocol.store(version, Ordering::Release);
    }

    pub(crate) fn uses_static_routes(&self) -> bool {
        self.protocol.load(Ordering::Acquire) & ROUTES_BY_EPOCH == 0
    }

    pub(crate) fn sdk_version_info(&self, version: &str) -> Result<ClientVersionInfo, IggyError> {
        let mut info = iggy_common::rust_sdk_version_info(version)?;
        info.protocol_version = self.protocol.load(Ordering::Acquire);
        Ok(info)
    }

    pub(crate) fn consumer_group_state(&self) -> Arc<ConsumerGroupClientState> {
        Arc::clone(&self.consumer_group_state)
    }

    /// A fresh random producer id for the authenticated client.
    pub(crate) fn next_producer_id(&self) -> Result<u64, IggyError> {
        let number = self
            .session()?
            .session()
            .ok_or(IggyError::Unauthenticated)?;
        producer_ids::next(number)
    }

    /// The caller must not replace the session through the guard, because
    /// only [`Self::reset`] raises the fence.
    pub(crate) fn session(&self) -> Result<MutexGuard<'_, ConsensusSession>, IggyError> {
        self.session
            .lock()
            .map_err(|_| IggyError::InvalidConfiguration)
    }

    pub(crate) fn identity(&self) -> Result<SessionIdentity, IggyError> {
        let session = self.session()?;
        Ok(SessionIdentity {
            client_id: session.client_id(),
            session: session.session().ok_or(IggyError::Unauthenticated)?,
            metadata_watermark: self.metadata_watermark(),
        })
    }

    pub(crate) fn bind_secret(&self) -> Result<BindSecret, IggyError> {
        Ok(self.session()?.bind_secret())
    }

    /// [`Self::bind_at`] at the current fence.
    #[cfg(test)]
    pub(crate) fn bind(&self, session: u64) -> Result<bool, IggyError> {
        self.bind_at(self.fence(), session)
    }

    /// Binds `session`, but only while the fence is `fence`. So the reply to
    /// a Register of a replaced session cannot bind the new session. Returns
    /// true on the first bind of the session. A resume binds the session
    /// again and keeps the fence.
    pub(crate) fn bind_at(&self, fence: u64, session: u64) -> Result<bool, IggyError> {
        self.bind_session_at(fence, session, None)
    }

    pub(crate) fn publish_registered(
        &self,
        fence: u64,
        session: u64,
        protocol: u32,
    ) -> Result<bool, IggyError> {
        self.bind_session_at(fence, session, Some(protocol))
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "the session stays locked until the epoch shows the bind, so no reset comes in between"
    )]
    fn bind_session_at(
        &self,
        fence: u64,
        session: u64,
        protocol: Option<u32>,
    ) -> Result<bool, IggyError> {
        let mut consensus_session = self.session()?;
        if self.fence() != fence {
            return Err(IggyError::InvalidSession(session));
        }
        let first_bind = !consensus_session.is_bound();
        consensus_session.bind(session)?;
        if let Some(version) = protocol {
            self.record_protocol(version);
        }
        let _: bool = self.epoch.send_if_modified(|epoch| {
            let before = *epoch;
            epoch.bound = true;
            epoch.sign_in_owed = false;
            *epoch != before
        });
        Ok(first_bind)
    }

    /// Replaces the session, raises the fence and drops replayable retained
    /// mutations. Local fetch progress blocks survive. The request counter,
    /// the proved outcomes, the watermark and
    /// the sign-in stay. The caller ended the session, so no sign-in is owed,
    /// and the lineage ends.
    pub(crate) fn reset(&self) -> Result<(), IggyError> {
        let mut session = self.session()?;
        self.replace(&mut session, false, true);
        Ok(())
    }

    /// [`Self::reset`], but only while the fence is `fence`. So when every
    /// link finds the session gone, only one of them resets it. Returns the
    /// new fence if this call reset the session and the caller should sign in
    /// again. While an explicit sign-in or a logout is in flight, a lost
    /// session still resets without scheduling an automatic sign-in or ending
    /// the caller's lineage.
    pub(crate) fn reset_if_fence(
        &self,
        fence: u64,
        sign_in_owed: bool,
    ) -> Result<Option<u64>, IggyError> {
        let mut session = self.session()?;
        if self.fence() != fence {
            return Ok(None);
        }
        let suppress_auto = sign_in_owed && {
            let sign_in = self.sign_in();
            sign_in.blocked || sign_in.is_signing_out(self.epoch().lineage)
        };
        if suppress_auto {
            self.replace(&mut session, false, false);
            return Ok(None);
        }
        self.replace(&mut session, sign_in_owed, !sign_in_owed);
        Ok(Some(self.fence()))
    }

    /// One caller lineage owns preparation, Register and final publication.
    /// Returns the lineage and whether existing links may already have sent a
    /// Register for an earlier unbound attempt and must be disconnected first.
    pub(crate) fn begin_sign_in(&self) -> Result<(BinaryOperationLineage, bool), IggyError> {
        let mut session = self.session()?;
        let epoch = self.epoch();
        let was_blocked = {
            let mut sign_in = self.sign_in();
            let was = sign_in.blocked;
            sign_in.signed_out = false;
            sign_in.remembered = None;
            sign_in.blocked = true;
            sign_in.signing_out = None;
            was
        };
        let needs_fresh_link = epoch.sign_in_owed || (!epoch.bound && was_blocked);
        if epoch.bound {
            self.epoch.send_modify(|current| current.lineage += 1);
            self.consumer_group_state.clear_session_scoped();
        } else {
            self.replace(&mut session, false, true);
        }
        Ok((
            BinaryOperationLineage::new(self.operation_owner, self.epoch().lineage),
            needs_fresh_link,
        ))
    }

    /// Decides whether to sign out locally under the same lock that prevents a reset from
    /// scheduling another sign-in.
    pub(crate) fn begin_sign_out(
        &self,
        lineage: u64,
        on_signed_out: impl FnOnce(),
    ) -> Result<SignOut, IggyError> {
        let mut session = self.session()?;
        let epoch = self.epoch();
        if epoch.lineage != lineage {
            return Err(IggyError::Unauthenticated);
        }
        let mut sign_in = self.sign_in();
        if !epoch.bound {
            if !epoch.sign_in_owed {
                return Err(IggyError::Unauthenticated);
            }
            sign_in.remembered = None;
            sign_in.signing_out = None;
            sign_in.signed_out = !sign_in.blocked;
            let blocked = sign_in.blocked;
            drop(sign_in);
            self.replace(&mut session, false, !blocked);
            if !blocked {
                on_signed_out();
            }
            return Ok(SignOut::SignedOutLocally);
        }
        sign_in.signing_out = match sign_in.signing_out {
            Some(ActiveSignOut {
                lineage: active,
                in_flight,
            }) if active == lineage => Some(ActiveSignOut {
                lineage,
                in_flight: in_flight.saturating_add(1),
            }),
            _ => Some(ActiveSignOut {
                lineage,
                in_flight: 1,
            }),
        };
        drop(sign_in);
        Ok(SignOut::Started(epoch))
    }

    /// Completes or cancels an in-flight logout attempt. When `uncertain` is
    /// true, the server may have committed the logout, so remembered
    /// credentials are dropped and the session ends without an owed sign-in.
    /// An explicit login that is logging out its old session keeps its own
    /// lineage so it can proceed to Register.
    pub(crate) fn end_sign_out(&self, lineage: u64, uncertain: bool, on_uncertain: impl FnOnce()) {
        let Ok(mut session) = self.session() else {
            return;
        };
        let blocked = {
            let mut sign_in = self.sign_in();
            sign_in.decrement_signing_out(lineage);
            if uncertain && self.epoch().lineage == lineage {
                sign_in.signed_out = !sign_in.blocked;
                sign_in.remembered = None;
                sign_in.signing_out = None;
            }
            sign_in.blocked
        };
        if uncertain && self.epoch().lineage == lineage {
            if !blocked {
                self.replace(&mut session, false, true);
                on_uncertain();
            } else if self.epoch().bound {
                self.replace(&mut session, false, false);
            }
        }
    }

    pub(crate) fn reset_for_sign_in(&self, lineage: u64) -> Result<(), IggyError> {
        let mut session = self.session()?;
        if self.epoch().lineage != lineage {
            return Err(IggyError::Unauthenticated);
        }
        self.replace(&mut session, false, false);
        Ok(())
    }

    pub(crate) fn fail_sign_in(&self, lineage: u64, disconnect: impl FnOnce()) {
        let Ok(mut session) = self.session() else {
            return;
        };
        if self.epoch().lineage != lineage {
            return;
        }
        {
            let mut sign_in = self.sign_in();
            sign_in.remembered = None;
            sign_in.blocked = true;
            sign_in.signing_out = None;
        }
        self.replace(&mut session, false, true);
        disconnect();
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "the sign-in is remembered and published under the lock that checked the epoch"
    )]
    pub(crate) fn finish_sign_in(
        &self,
        lineage: u64,
        credentials: Credentials,
        user_id: u32,
        publish: impl FnOnce(),
    ) -> Result<(), IggyError> {
        let _session = self.session()?;
        let epoch = self.epoch();
        if epoch.lineage != lineage || !epoch.bound {
            return Err(IggyError::Unauthenticated);
        }
        let mut sign_in = self.sign_in();
        sign_in.remembered = Some(RememberedSignIn {
            credentials,
            user_id,
        });
        sign_in.blocked = false;
        publish();
        Ok(())
    }

    pub(crate) fn finish_sign_out(
        &self,
        lineage: u64,
        signing_in: bool,
        publish: impl FnOnce(),
    ) -> Result<(), IggyError> {
        let mut session = self.session()?;
        if self.epoch().lineage != lineage {
            self.sign_in().decrement_signing_out(lineage);
            return Ok(());
        }
        {
            let mut sign_in = self.sign_in();
            sign_in.remembered = None;
            sign_in.signing_out = None;
            sign_in.signed_out = !signing_in;
        }
        self.replace(&mut session, false, !signing_in);
        publish();
        Ok(())
    }

    pub(crate) fn in_operation_lineage(&self, action: impl FnOnce()) {
        self.in_lineage(self.operation_lineage().lineage(), action);
    }

    pub(crate) fn in_lineage(&self, lineage: u64, action: impl FnOnce()) {
        if let Ok(_session) = self.session()
            && self.epoch().lineage == lineage
        {
            action();
        }
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "the sign-in and the epoch change under one lock"
    )]
    pub(crate) fn forget_in_operation(&self) {
        self.in_operation_lineage(|| {
            let mut sign_in = self.sign_in();
            sign_in.remembered = None;
            let _: bool = self
                .epoch
                .send_if_modified(|epoch| std::mem::take(&mut epoch.sign_in_owed));
        });
    }

    pub(crate) fn sign_in_blocked(&self) -> bool {
        self.sign_in().blocked
    }

    pub(crate) fn fence(&self) -> u64 {
        self.epoch.borrow().fence
    }

    pub(crate) fn operation_lineage(&self) -> BinaryOperationLineage {
        BinaryOperationLineage::capture(self.operation_owner, self.epoch().lineage)
    }

    pub(crate) fn epoch(&self) -> SessionEpoch {
        *self.epoch.borrow()
    }

    pub(crate) fn subscribe_epoch(&self) -> watch::Receiver<SessionEpoch> {
        self.epoch.subscribe()
    }

    pub(crate) fn metadata_watermark(&self) -> u64 {
        self.metadata_watermark.load(Ordering::Acquire)
    }

    pub(crate) fn observe_metadata_reply(&self, header: &[u8; HEADER_SIZE]) {
        crate::vsr::observe_metadata_reply(&self.metadata_watermark, header);
    }

    /// Raises the watermark to the commit of a read whose answer the session acts on.
    pub(crate) fn observe_metadata_commit(&self, commit: u64) {
        let _: u64 = self.metadata_watermark.fetch_max(commit, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn remember(&self, credentials: Credentials, user_id: u32) {
        self.sign_in().remembered = Some(RememberedSignIn {
            credentials,
            user_id,
        });
    }

    /// Keeps committed credential updates that completed while Register was in flight.
    /// The lock also prevents a late recovery from undoing an explicit forget or
    /// switching the remembered sign-in to a different user id.
    pub(crate) fn remember_recovered_unless(
        &self,
        withdrawn: impl FnOnce() -> bool,
        user_id: u32,
    ) -> bool {
        let mut sign_in = self.sign_in();
        let Some((credentials, expected_user_id)) = self.credentials_with_user(&sign_in) else {
            return false;
        };
        if expected_user_id.is_some_and(|expected| expected != user_id) {
            return false;
        }
        if withdrawn() {
            return false;
        }
        if sign_in.remembered.is_none()
            && matches!(
                self.auto_login,
                AutoLogin::Enabled(Credentials::UsernamePassword(..))
            )
        {
            sign_in.configured_user_id = Some(user_id);
        }
        sign_in.remembered = Some(RememberedSignIn {
            credentials,
            user_id,
        });
        true
    }

    /// Clears remembered credentials and replaces the session under one lock,
    /// so neither a racing explicit login nor a racing recovery can store its
    /// credentials after disconnect begins.
    pub(crate) fn forget_and_reset(&self) -> Result<(), IggyError> {
        let mut session = self.session()?;
        // Advance fence and lineage before clearing `sign_in`, so a concurrent
        // `remember_recovered_unless` sees the new fence and aborts before it
        // can publish or store credentials.
        self.replace(&mut session, false, true);
        let mut sign_in = self.sign_in();
        sign_in.remembered = None;
        sign_in.signing_out = None;
        sign_in.signed_out = false;
        drop(sign_in);
        drop(session);
        Ok(())
    }

    /// Also ends the session and clears an owed sign-in under one lock, so
    /// neither a racing login nor a keepalive can resurrect credentials.
    #[cfg(test)]
    pub(crate) fn forget(&self) {
        let _: Option<()> = self.forget_and_reset().ok();
    }

    /// [`Self::forget_and_reset`] for a sign-in of the session at `fence` that the
    /// server refused. No session comes without the caller then, so the
    /// lineage ends and every call that waits for a session fails. A refusal
    /// that comes after another sign-in replaced or bound that session leaves
    /// the newer sign-in alone. Returns true when a committed credential update
    /// superseded the rejected credentials and the same owner should retry.
    pub(crate) fn refuse_sign_in(&self, started: SessionEpoch, rejected: &Credentials) -> bool {
        self.refuse_sign_in_with(started, Some(rejected))
    }

    /// Refuses an automatic sign-in whose server reply named a different user
    /// id than the remembered or configured user. Never retries with those
    /// credentials.
    pub(crate) fn refuse_user_mismatch(&self, started: SessionEpoch) {
        let _: bool = self.refuse_sign_in_with(started, None);
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "the sign-in and the epoch change under one lock"
    )]
    fn refuse_sign_in_with(&self, started: SessionEpoch, rejected: Option<&Credentials>) -> bool {
        let Ok(_session) = self.session() else {
            return false;
        };
        let epoch = self.epoch();
        if epoch.fence != started.fence || epoch.lineage != started.lineage || epoch.bound {
            return false;
        }
        let mut sign_in = self.sign_in();
        if let Some(rejected) = rejected
            && self
                .credentials(&sign_in)
                .is_some_and(|current| !same_credentials(&current, rejected))
        {
            return true;
        }
        let from_configured = sign_in.remembered.is_none();
        sign_in.remembered = None;
        sign_in.blocked = true;
        sign_in.signing_out = None;
        if rejected.is_none() && from_configured {
            sign_in.configured_password = None;
            sign_in.configured_username = None;
            sign_in.configured_user_id = None;
        }
        self.consumer_group_state.clear_session_scoped();
        self.epoch.send_modify(|current| {
            current.sign_in_owed = false;
            current.lineage += 1;
        });
        false
    }

    /// Encodes a best-effort `LogoutUser` frame for an unbound `Register` reply
    /// whose user id mismatched, so the server does not keep the wrong-user
    /// session until timeout.
    /// Encodes a `LogoutUser` frame for `registered_session` under the `client_id` that
    /// registered it, even if the local session has since been replaced with a new client ID.
    pub(crate) fn encode_logout_for_session(
        client_id: u128,
        registered_session: u64,
    ) -> Result<crate::links::Frame, IggyError> {
        let mut temp = ConsensusSession::with_client_id(client_id);
        temp.bind(registered_session)?;
        let body = LogoutUserRequest.to_bytes();
        let (header, _) = crate::vsr::encode_request_header(&mut temp, LOGOUT_USER_CODE, &body)?;
        Ok(crate::links::Frame { header, body })
    }

    /// Encodes a Register frame from the exact session checked against
    /// `started`, so a concurrent explicit login cannot swap the client id
    /// between the epoch check and header encoding.
    pub(crate) fn encode_register_at(
        &self,
        started: SessionEpoch,
        credentials: &Credentials,
        sdk_version: &str,
    ) -> Result<(crate::links::Frame, u32), IggyError> {
        let mut session = self.session()?;
        let epoch = self.epoch();
        if epoch.fence != started.fence || epoch.lineage != started.lineage || epoch.bound {
            return Err(IggyError::Unauthenticated);
        }
        let info = self.sdk_version_info(sdk_version)?;
        let declared = info.protocol_version;
        let (code, body) = iggy_common::sign_in_request(credentials, info, session.bind_secret())?;
        let (header, _) = crate::vsr::encode_request_header(&mut session, code, &body)?;
        drop(session);
        Ok((crate::links::Frame { header, body }, declared))
    }

    /// The last successful sign-in, else the configured `AutoLogin` with the
    /// changes this client committed for its user.
    pub(crate) fn sign_in_credentials(&self) -> Option<Credentials> {
        self.credentials(&self.sign_in())
    }

    /// Like [`Self::sign_in_credentials`], together with the user id expected
    /// for automatic recovery when one was previously verified.
    pub(crate) fn sign_in_target(&self) -> Option<(Credentials, Option<u32>)> {
        let lineage = self.epoch().lineage;
        let sign_in = self.sign_in();
        if sign_in.signed_out || sign_in.is_signing_out(lineage) {
            return None;
        }
        let target = self.credentials_with_user(&sign_in);
        drop(sign_in);
        target
    }

    fn credentials(&self, sign_in: &SignIn) -> Option<Credentials> {
        self.credentials_with_user(sign_in)
            .map(|(credentials, _)| credentials)
    }

    fn credentials_with_user(&self, sign_in: &SignIn) -> Option<(Credentials, Option<u32>)> {
        if sign_in.blocked {
            return None;
        }
        // A client is whoever it last signed in as, so a reconnect restores
        // the sign-in the caller last asked for. A configured `AutoLogin`
        // signs in through this path too.
        if let Some(remembered) = &sign_in.remembered {
            return Some((remembered.credentials.clone(), Some(remembered.user_id)));
        }
        match &self.auto_login {
            AutoLogin::Enabled(Credentials::UsernamePassword(username, password)) => Some((
                Credentials::UsernamePassword(
                    sign_in
                        .configured_username
                        .clone()
                        .unwrap_or_else(|| username.clone()),
                    sign_in
                        .configured_password
                        .clone()
                        .unwrap_or_else(|| password.clone()),
                ),
                sign_in.configured_user_id,
            )),
            AutoLogin::Enabled(credentials) => Some((credentials.clone(), None)),
            AutoLogin::Disabled => None,
        }
    }

    /// Applies a committed password change to the remembered sign-in and to
    /// the configured `AutoLogin`, each only if the change targets its user.
    /// For a string identifier, a mismatched `current_password` proves the name
    /// resolved to another user even before reconnect.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the remembered and the configured sign-in change under one lock"
    )]
    pub(crate) fn refresh_password_matching(
        &self,
        user: &Identifier,
        current_password: &str,
        new_password: &str,
    ) {
        let mut sign_in = self.sign_in();
        let SignIn {
            remembered,
            configured_password,
            configured_username,
            ..
        } = &mut *sign_in;
        // A personal access token is not derived from the password.
        let session_username = match remembered {
            Some(RememberedSignIn {
                credentials: Credentials::UsernamePassword(username, password),
                user_id,
            }) if matches_session_user(user, *user_id, username)
                && (user.kind == IdKind::Numeric
                    || current_password == password.expose_secret()) =>
            {
                *password = SecretString::from(new_password.to_owned());
                Some(username.as_str())
            }
            _ => None,
        };
        let Some(configured) = configured_user(&self.auto_login, configured_username.as_deref())
        else {
            return;
        };
        let configured_current = match &self.auto_login {
            AutoLogin::Enabled(Credentials::UsernamePassword(_, password)) => configured_password
                .as_ref()
                .unwrap_or(password)
                .expose_secret(),
            AutoLogin::Disabled | AutoLogin::Enabled(Credentials::PersonalAccessToken(_)) => return,
        };
        // Only the remembered login reports a user id, so a numeric id names
        // the configured user only through the signed-in user. A change made
        // from another user's session has to name the configured user.
        let targets_configured_user = match user.kind {
            IdKind::String => {
                user.get_cow_str_value()
                    .is_ok_and(|name| name.as_ref() == configured)
                    && current_password == configured_current
            }
            IdKind::Numeric => session_username == Some(configured),
        };
        if targets_configured_user {
            *configured_password = Some(SecretString::from(new_password.to_owned()));
        }
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "the remembered and the configured sign-in change under one lock"
    )]
    pub(crate) fn refresh_username(&self, user: &Identifier, new_username: &str) {
        let mut sign_in = self.sign_in();
        let SignIn {
            remembered,
            configured_username,
            ..
        } = &mut *sign_in;
        let renamed = match remembered {
            Some(RememberedSignIn {
                credentials: Credentials::UsernamePassword(username, _),
                user_id,
            }) if matches_session_user(user, *user_id, username) => {
                Some(std::mem::replace(username, new_username.to_owned()))
            }
            _ => None,
        };
        let Some(configured) = configured_user(&self.auto_login, configured_username.as_deref())
        else {
            return;
        };
        if renamed.as_deref() == Some(configured)
            || user
                .get_cow_str_value()
                .is_ok_and(|name| name.as_ref() == configured)
        {
            *configured_username = Some(new_username.to_owned());
        }
    }

    fn sign_in(&self) -> MutexGuard<'_, SignIn> {
        self.sign_in.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn lanes(&self) -> MutexGuard<'_, Lanes> {
        self.lanes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn proved(&self) -> MutexGuard<'_, ProvedOutcomes> {
        self.proved.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn replace(&self, session: &mut ConsensusSession, sign_in_owed: bool, end_lineage: bool) {
        let mut lanes = self.lanes();
        *session = ConsensusSession::with_next_request_id(session.current_request_id());
        self.epoch.send_modify(|epoch| {
            epoch.fence += 1;
            epoch.bound = false;
            epoch.sign_in_owed = sign_in_owed;
            if end_lineage {
                epoch.lineage += 1;
            }
        });
        self.pending.reset(self.fence());
        self.consumer_group_state.clear_session_scoped();
        lanes::drop_retained(&mut lanes);
    }
}

fn same_credentials(left: &Credentials, right: &Credentials) -> bool {
    match (left, right) {
        (
            Credentials::UsernamePassword(left_name, left_password),
            Credentials::UsernamePassword(right_name, right_password),
        ) => {
            left_name == right_name
                && left_password.expose_secret() == right_password.expose_secret()
        }
        (Credentials::PersonalAccessToken(left), Credentials::PersonalAccessToken(right)) => {
            left.expose_secret() == right.expose_secret()
        }
        _ => false,
    }
}

/// The username a configured `AutoLogin` signs in as, after the renames this
/// client committed.
fn configured_user<'a>(auto_login: &'a AutoLogin, renamed: Option<&'a str>) -> Option<&'a str> {
    let AutoLogin::Enabled(Credentials::UsernamePassword(configured, _)) = auto_login else {
        return None;
    };
    Some(renamed.unwrap_or(configured))
}

fn matches_session_user(user: &Identifier, user_id: u32, username: &str) -> bool {
    match user.kind {
        IdKind::Numeric => user.get_u32_value().is_ok_and(|id| id == user_id),
        IdKind::String => user
            .get_cow_str_value()
            .is_ok_and(|name| name.as_ref() == username),
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use super::*;
    use crate::vsr::metadata_reply_header;
    use iggy_binary_protocol::batch::BatchProducer;
    use secrecy::ExposeSecret;
    use std::collections::HashSet;

    const SESSION_USER_ID: u32 = 7;
    const BOUND_SESSION: u64 = 3;
    const NEXT_SESSION: u64 = 4;
    const METADATA_COMMIT: u64 = 11;
    /// A source session whose producers a destination imported.
    const IMPORTED_SESSION: u64 = 4711;

    #[test]
    fn given_shared_group_assignments_when_any_link_resets_should_invalidate_the_session_cache() {
        let owner = SessionOwner::new(AutoLogin::Disabled);
        let first_link = owner.consumer_group_state();
        let second_link = owner.consumer_group_state();
        assert!(Arc::ptr_eq(&first_link, &second_link));
        for explicit in [true, false] {
            first_link.set_assignment("stream|topic|group".to_owned(), 1, vec![0]);
            assert!(second_link.has_assignment("stream|topic|group"));
            if explicit {
                owner.reset().unwrap();
            } else {
                owner.reset_if_fence(owner.fence(), true).unwrap();
            }
            assert!(!second_link.has_assignment("stream|topic|group"));
        }
    }

    #[test]
    fn given_a_reset_when_the_session_is_replaced_should_raise_the_fence_and_keep_the_watermark_and_sign_in()
     {
        let owner = SessionOwner::new(AutoLogin::Disabled);
        owner.bind(BOUND_SESSION).unwrap();
        owner.observe_metadata_reply(&metadata_reply_header(METADATA_COMMIT));
        owner.remember(user_password("iggy", "iggy"), SESSION_USER_ID);
        let replaced = owner.identity().unwrap();
        let fence = owner.fence();

        owner.reset().unwrap();

        assert_eq!(owner.fence(), fence + 1);
        assert_eq!(owner.metadata_watermark(), METADATA_COMMIT);
        assert_eq!(
            username_and_password(owner.sign_in_credentials()),
            ("iggy".to_owned(), "iggy".to_owned())
        );
        let session = owner.session().unwrap();
        assert!(!session.is_bound());
        assert_ne!(session.client_id(), replaced.client_id);
    }

    #[test]
    fn given_a_disconnect_when_an_older_login_finishes_should_not_remember_its_credentials() {
        let owner = SessionOwner::new(AutoLogin::Disabled);
        let (lineage, _) = owner.begin_sign_in().unwrap();
        owner.bind(BOUND_SESSION).unwrap();

        owner.forget();
        let finished = owner.finish_sign_in(
            lineage.lineage(),
            user_password("alice", "secret"),
            SESSION_USER_ID,
            || {},
        );

        assert_eq!(finished, Err(IggyError::Unauthenticated));
        assert!(owner.sign_in_credentials().is_none());
    }

    #[test]
    fn given_a_replaced_session_when_encoding_register_at_old_epoch_should_refuse_it() {
        let owner = owner_with_auto_login("iggy", "iggy");
        let started = owner.epoch();
        let (credentials, _) = owner.sign_in_target().unwrap();

        let _: (BinaryOperationLineage, bool) = owner.begin_sign_in().unwrap();
        let encoded = owner.encode_register_at(started, &credentials, crate::SDK_VERSION);

        assert_eq!(encoded.unwrap_err(), IggyError::Unauthenticated);
    }

    #[test]
    fn given_a_session_reset_when_old_replies_arrive_should_not_complete_new_calls() {
        let owner = SessionOwner::new(AutoLogin::Disabled);
        owner.bind(BOUND_SESSION).unwrap();
        let old_request = owner.session().unwrap().next_request_id().unwrap();

        owner.reset().unwrap();
        owner.bind(NEXT_SESSION).unwrap();

        let new_request = owner.session().unwrap().next_request_id().unwrap();
        assert!(
            new_request > old_request,
            "request {new_request} after a reset can take the reply of request {old_request}"
        );
    }

    #[test]
    fn given_a_resumed_session_when_bound_again_should_keep_the_fence() {
        let owner = SessionOwner::new(AutoLogin::Disabled);
        assert!(owner.bind(BOUND_SESSION).unwrap(), "the first bind");
        let fence = owner.fence();

        assert!(!owner.bind(BOUND_SESSION).unwrap(), "a resume");

        assert_eq!(owner.fence(), fence);
    }

    #[test]
    fn given_a_lost_session_when_two_links_reset_it_should_reset_it_once() {
        let owner = SessionOwner::new(AutoLogin::Disabled);
        owner.bind(BOUND_SESSION).unwrap();
        let fence = owner.fence();

        let first = owner.reset_if_fence(fence, true).unwrap();
        let second = owner.reset_if_fence(fence, true).unwrap();

        assert_eq!(first, Some(owner.fence()));
        assert_eq!(second, None);
        assert_eq!(owner.fence(), fence + 1);
    }

    #[test]
    fn given_a_reset_during_a_register_when_its_reply_binds_should_leave_the_new_session_unbound() {
        let owner = SessionOwner::new(AutoLogin::Disabled);
        let fence = owner.fence();
        owner.reset().unwrap();

        let bound = owner.bind_at(fence, BOUND_SESSION);

        assert_eq!(bound.unwrap_err(), IggyError::InvalidSession(BOUND_SESSION));
        assert!(!owner.epoch().bound);
    }

    #[test]
    fn given_no_auto_login_when_a_sign_in_is_remembered_should_offer_it() {
        let owner = SessionOwner::new(AutoLogin::Disabled);
        assert!(owner.sign_in_credentials().is_none());

        owner.remember(user_password("iggy", "iggy"), SESSION_USER_ID);
        assert!(owner.sign_in_credentials().is_some());

        // An explicit logout leaves no session to restore, and a reconnect
        // must not resurrect one.
        owner.forget();
        assert!(owner.sign_in_credentials().is_none());
    }

    // Otherwise the next reconnect replays the old password and fails an
    // unrelated request with `InvalidCredentials`.
    #[test]
    fn given_a_remembered_sign_in_when_its_user_changes_password_should_use_the_new_password() {
        let owner = SessionOwner::new(AutoLogin::Disabled);
        for user in [
            Identifier::numeric(SESSION_USER_ID).unwrap(),
            Identifier::named("iggy").unwrap(),
        ] {
            owner.remember(user_password("iggy", "old"), SESSION_USER_ID);

            owner.refresh_password_matching(&user, "old", "new");

            assert_eq!(
                username_and_password(owner.sign_in_credentials()).1,
                "new",
                "for user: {user}"
            );
        }
    }

    #[test]
    fn given_a_remembered_sign_in_when_another_user_changes_password_should_keep_it() {
        let owner = SessionOwner::new(AutoLogin::Disabled);
        owner.remember(user_password("iggy", "old"), SESSION_USER_ID);

        for user in [
            Identifier::numeric(SESSION_USER_ID + 1).unwrap(),
            Identifier::named("someone-else").unwrap(),
        ] {
            owner.refresh_password_matching(&user, "old", "new");

            assert_eq!(
                username_and_password(owner.sign_in_credentials()).1,
                "old",
                "for user: {user}"
            );
        }
    }

    #[test]
    fn given_a_remembered_sign_in_when_recovered_under_another_user_id_should_refuse_it() {
        let owner = SessionOwner::new(AutoLogin::Disabled);
        owner.remember(user_password("alice", "old"), SESSION_USER_ID);
        owner.refresh_password_matching(&Identifier::named("alice").unwrap(), "old", "other-new");

        let accepted = owner.remember_recovered_unless(|| false, SESSION_USER_ID + 1);

        assert!(!accepted);
    }

    #[test]
    fn given_a_remembered_token_when_a_password_changes_should_keep_the_token() {
        let owner = SessionOwner::new(AutoLogin::Disabled);
        owner.remember(
            Credentials::PersonalAccessToken("token".into()),
            SESSION_USER_ID,
        );

        owner.refresh_password_matching(
            &Identifier::numeric(SESSION_USER_ID).unwrap(),
            "old",
            "new",
        );

        match owner.sign_in_credentials() {
            Some(Credentials::PersonalAccessToken(token)) => {
                assert_eq!(token.expose_secret(), "token");
            }
            other => panic!("expected the remembered token, got {other:?}"),
        }
    }

    #[test]
    fn given_a_configured_auto_login_when_its_user_changes_password_should_use_the_new_password() {
        let owner = owner_with_auto_login("iggy", "old");
        owner.remember(user_password("iggy", "old"), SESSION_USER_ID);

        owner.refresh_password_matching(
            &Identifier::numeric(SESSION_USER_ID).unwrap(),
            "old",
            "new",
        );

        // Each reconnect signs in and remembers that sign-in again, and the
        // configured password is dead for good.
        for reconnect in 0..3 {
            let (username, password) = username_and_password(owner.sign_in_credentials());
            assert_eq!(
                (username.as_str(), password.as_str()),
                ("iggy", "new"),
                "reconnect {reconnect}"
            );
            owner.remember(user_password(&username, &password), SESSION_USER_ID);
        }
    }

    #[test]
    fn given_a_configured_auto_login_when_another_user_changes_password_should_keep_it() {
        let owner = owner_with_auto_login("configured", "old");
        owner.remember(user_password("signed-in", "old"), SESSION_USER_ID);

        owner.refresh_password_matching(
            &Identifier::numeric(SESSION_USER_ID).unwrap(),
            "old",
            "new",
        );

        owner.forget();
        assert_eq!(
            username_and_password(owner.sign_in_credentials()),
            ("configured".to_owned(), "old".to_owned())
        );
    }

    #[test]
    fn given_another_session_when_a_change_names_the_configured_user_should_refresh_it() {
        let owner = owner_with_auto_login("configured", "old");
        owner.remember(
            Credentials::PersonalAccessToken("token".into()),
            SESSION_USER_ID,
        );

        owner.refresh_password_matching(&Identifier::named("configured").unwrap(), "old", "new");

        owner.forget();
        assert_eq!(
            username_and_password(owner.sign_in_credentials()),
            ("configured".to_owned(), "new".to_owned())
        );
    }

    #[test]
    fn given_a_remembered_sign_in_and_auto_login_when_choosing_should_prefer_the_remembered_one() {
        let owner = owner_with_auto_login("configured", "iggy");
        owner.remember(user_password("signed-in", "iggy"), SESSION_USER_ID);

        assert_eq!(
            username_and_password(owner.sign_in_credentials()).0,
            "signed-in"
        );
        owner.forget();
        assert_eq!(
            username_and_password(owner.sign_in_credentials()).0,
            "configured"
        );
    }

    #[test]
    fn given_a_renamed_session_user_when_signing_in_again_should_use_the_new_username() {
        let owner = owner_with_auto_login("old-name", "password");
        owner.remember(user_password("old-name", "password"), SESSION_USER_ID);

        owner.refresh_username(&Identifier::numeric(SESSION_USER_ID).unwrap(), "new-name");

        assert_eq!(
            username_and_password(owner.sign_in_credentials()).0,
            "new-name"
        );
        owner.forget();
        assert_eq!(
            username_and_password(owner.sign_in_credentials()).0,
            "new-name"
        );
    }

    #[test]
    fn given_clients_of_two_clusters_with_one_session_number_when_taking_producer_ids_should_never_share_one()
     {
        let source = SessionOwner::new(AutoLogin::Disabled);
        let destination = SessionOwner::new(AutoLogin::Disabled);
        source.bind(IMPORTED_SESSION).unwrap();
        destination.bind(IMPORTED_SESSION).unwrap();

        let imported: Vec<u64> = (0..1_000)
            .map(|_| source.next_producer_id().unwrap())
            .collect();
        let created: Vec<u64> = (0..1_000)
            .map(|_| destination.next_producer_id().unwrap())
            .collect();

        assert!(
            created.iter().all(|id| !imported.contains(id)),
            "a destination producer took the id of an imported one"
        );
    }

    #[test]
    fn given_many_producer_ids_across_sessions_when_taking_them_should_never_repeat_one() {
        let owner = SessionOwner::new(AutoLogin::Disabled);
        owner.bind(BOUND_SESSION).unwrap();
        let mut ids: Vec<u64> = (0..1_000)
            .map(|_| owner.next_producer_id().unwrap())
            .collect();
        owner.reset().unwrap();
        owner.bind(NEXT_SESSION).unwrap();
        ids.extend((0..1_000).map(|_| owner.next_producer_id().unwrap()));

        let distinct: HashSet<u64> = ids.iter().copied().collect();
        assert_eq!(distinct.len(), ids.len(), "an id came twice");
        assert!(
            ids.iter()
                .all(|id| *id != 0 && BatchProducer::new(*id, 0, 0).is_some()),
            "an id outside the producer id range"
        );
    }

    #[test]
    fn given_mismatched_remembered_user_when_refusing_should_keep_configured_password_override() {
        let owner = owner_with_auto_login("configured", "old-cfg");
        owner.refresh_password_matching(
            &Identifier::named("configured").unwrap(),
            "old-cfg",
            "new-cfg",
        );
        owner.remember(user_password("other", "secret"), SESSION_USER_ID);
        let started = owner.epoch();

        owner.refuse_user_mismatch(started);

        // Next explicit login clears `blocked`; verify configured override stayed intact.
        let (lineage, _) = owner.begin_sign_in().unwrap();
        owner.bind(BOUND_SESSION).unwrap();
        owner
            .finish_sign_in(
                lineage.lineage(),
                user_password("other", "secret"),
                SESSION_USER_ID,
                || {},
            )
            .unwrap();
        owner.forget();
        assert_eq!(
            username_and_password(owner.sign_in_credentials()),
            ("configured".to_owned(), "new-cfg".to_owned())
        );
    }

    #[test]
    fn given_finish_sign_out_on_stale_lineage_when_checked_should_not_wedge_sign_in_target() {
        let owner = owner_with_auto_login("alice", "pass");
        owner.bind(BOUND_SESSION).unwrap();
        let lineage = owner.epoch().lineage;
        assert!(matches!(
            owner.begin_sign_out(lineage, || {}),
            Ok(SignOut::Started(_))
        ));
        assert!(owner.sign_in_target().is_none());

        // Move lineage while logout is finishing (e.g. concurrent reset).
        owner.forget();
        owner.finish_sign_out(lineage, false, || {}).unwrap();

        assert!(owner.sign_in_target().is_some());
    }

    #[test]
    fn given_unbound_owed_sign_in_when_ending_sign_out_locally_should_clear_owed_and_suppress_auto_sign_in()
     {
        let owner = owner_with_auto_login("alice", "pass");
        owner.bind(BOUND_SESSION).unwrap();
        owner.remember(user_password("alice", "pass"), SESSION_USER_ID);
        let started = owner.epoch();
        let _: Option<u64> = owner.reset_if_fence(started.fence, true).unwrap();
        assert!(owner.epoch().sign_in_owed);
        assert!(!owner.epoch().bound);

        let mut published = false;
        assert!(matches!(
            owner.begin_sign_out(started.lineage, || published = true),
            Ok(SignOut::SignedOutLocally)
        ));
        assert!(published);
        assert!(!owner.epoch().sign_in_owed);
        assert!(owner.sign_in_target().is_none());
    }

    fn owner_with_auto_login(username: &str, password: &str) -> SessionOwner {
        SessionOwner::new(AutoLogin::Enabled(user_password(username, password)))
    }

    fn user_password(username: &str, password: &str) -> Credentials {
        Credentials::UsernamePassword(username.to_owned(), password.into())
    }

    fn username_and_password(credentials: Option<Credentials>) -> (String, String) {
        match credentials {
            Some(Credentials::UsernamePassword(username, password)) => {
                (username, password.expose_secret().to_owned())
            }
            other => panic!("expected a username and a password, got {other:?}"),
        }
    }
}
