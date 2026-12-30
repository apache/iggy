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

//! Turning SASL credentials into a verified Iggy identity.
//!
//! The gateway keeps no credential store and no user mapping. A Kafka principal's username and
//! password are an Iggy username and password, so authenticating is forwarding them to an Iggy
//! login and seeing whether it succeeds. [`CachedAuthenticator`] answers a repeat of a login that
//! succeeded without a new Iggy login. `docs/AUTHENTICATION.md` has the reasoning.

use std::collections::{BTreeSet, HashMap};
use std::net::{IpAddr, Ipv6Addr};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use iggy::prelude::{
    AutoLogin, Client, Credentials, Identifier, IggyError, Permissions, TcpClient,
    TcpClientConfigBuilder, UserClient, UserInfoDetails, UserStatus,
};
use iggy_common::without_transient_retries;
use tokio::sync::SemaphorePermit;
use tokio::time::error::Elapsed;
use tracing::{debug, warn};

use crate::bridge::config::{DEFAULT_IGGY_ADDR, IggyTls};
use crate::bridge::nodes::{KnownNodes, SecondOpinion, is_unreachable};
use crate::bridge::sign_ins::SignIns;
use crate::protocol::acl::PrincipalPermissions;
use crate::protocol::sasl::PlainCredentials;

mod credential_cache;

pub use credential_cache::{CachedAuthenticator, DEFAULT_CREDENTIAL_CACHE_LIFETIME};

/// Bound on one credential verification.
///
/// Covers the dial and the login only. The teardown has its own, much smaller budget
/// ([`TEARDOWN_TIMEOUT`]). The permission read has none of its own: it is the only request on its
/// connection, and the caller's pre-authentication budget bounds it from outside along with
/// everything else, including a permit wait that is not covered here at all.
///
/// A verification that has not answered inside this is indistinguishable, from the Kafka client's
/// side, from one that failed, and the client is holding a connection open waiting for it. Shorter
/// than the bridge's own 15s request budget because a login is a bounded handshake against a
/// server that is either reachable or not, not an arbitrary data operation.
///
/// "Bounded" is not "one round trip". `establish_session` also performs a cluster-metadata lookup
/// for leader settlement, and on a redirect it reconnects and logs in a second time, so a single
/// verification can cost two logins against a clustered deployment. The measurements in
/// `docs/MANUAL_TESTING.md` were taken against one node and therefore never exercise that path.
const VERIFY_TIMEOUT: Duration = Duration::from_secs(10);

/// How long the other nodes of a cluster get together to confirm that the credentials are wrong.
///
/// Much shorter than [`VERIFY_TIMEOUT`], because a wrong password can use all of it while nodes are
/// down, and the check holds a slot of the sign-in gate for that long. Each node gets an equal
/// share of the time that is left, so one that does not answer leaves time for the next one.
const CONFIRM_TIMEOUT: Duration = Duration::from_secs(2);

/// Retries the dial makes before giving up, not the SDK's unlimited default.
///
/// The SDK counts passes after the first, so zero still makes one full pass over the endpoints.
/// Any retry adds a second pass plus a `reconnection.interval` sleep while an authentication slot
/// is held, and a Kafka client retries the whole authentication itself anyway, so an inner loop
/// would only hide the failure underneath one the client cannot see.
const VERIFY_RECONNECTION_RETRIES: u32 = 0;

/// Budget for signing the verification client out and tearing it down again.
///
/// Deliberately far shorter than [`VERIFY_TIMEOUT`]. The authentication slot is already released by
/// the time teardown runs, but every second here still comes out of the caller's own
/// pre-authentication budget. Little is lost by cutting it short: dropping the client closes the
/// socket regardless, and Iggy ends a session that did not sign out when its lease runs out.
const TEARDOWN_TIMEOUT: Duration = Duration::from_secs(1);

/// Delay imposed on a peer after its first rejected login, doubled on every further rejection.
const THROTTLE_BASE_DELAY: Duration = Duration::from_millis(500);

/// Ceiling on the doubling, and how long a peer stays remembered once its delay has run out.
const THROTTLE_MAX_DELAY: Duration = Duration::from_secs(30);

/// Peers remembered at once.
///
/// Bounds the table against a sweep of source addresses. Once it is full of peers still inside
/// their delay, new peers go untracked, which is no worse than having no throttle at all.
const THROTTLE_MAX_PEERS: usize = 4096;

/// Refuses verifications from a peer whose last login was rejected, for an escalating delay.
///
/// Every guess costs a full Argon2id hash on an Iggy shard thread, and reconnecting is free, so
/// without this a single peer can keep every authentication slot busy with wrong passwords.
/// Keyed on the IP rather than the socket address because the port changes on every reconnect,
/// and on the /64 for IPv6 because a single host is routinely handed a whole /64 to draw from.
/// Peers sharing a NAT share a delay, which is why it starts short.
#[derive(Debug, Default)]
pub struct FailedLoginThrottle {
    peers: Mutex<HashMap<IpAddr, Strikes>>,
}

#[derive(Debug, Clone, Copy)]
struct Strikes {
    rejections: u32,
    blocked_until: Instant,
}

impl Strikes {
    fn is_forgotten(&self, now: Instant) -> bool {
        now >= self.blocked_until + THROTTLE_MAX_DELAY
    }
}

impl FailedLoginThrottle {
    /// Whether `peer` is still inside the delay its last rejection earned.
    #[must_use]
    pub fn is_blocked(&self, peer: IpAddr) -> bool {
        self.is_blocked_at(peer, Instant::now())
    }

    /// Records a rejected login from `peer` and extends its delay.
    pub fn record_rejection(&self, peer: IpAddr) {
        self.record_rejection_at(peer, Instant::now());
    }

    /// Forgets `peer` once it has proven a credential.
    pub fn record_success(&self, peer: IpAddr) {
        let _: Option<Strikes> = self
            .peers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&throttle_key(peer));
    }

    fn is_blocked_at(&self, peer: IpAddr, now: Instant) -> bool {
        let peers = self.peers.lock().unwrap_or_else(PoisonError::into_inner);
        peers
            .get(&throttle_key(peer))
            .is_some_and(|strikes| now < strikes.blocked_until)
    }

    fn record_rejection_at(&self, peer: IpAddr, now: Instant) {
        let peer = throttle_key(peer);
        let mut peers = self.peers.lock().unwrap_or_else(PoisonError::into_inner);
        if !peers.contains_key(&peer) && peers.len() >= THROTTLE_MAX_PEERS {
            peers.retain(|_, strikes| !strikes.is_forgotten(now));
            if peers.len() >= THROTTLE_MAX_PEERS {
                return;
            }
        }
        let rejections = peers
            .get(&peer)
            .filter(|strikes| !strikes.is_forgotten(now))
            .map_or(1, |strikes| strikes.rejections.saturating_add(1));
        let doublings = (rejections - 1).min(16);
        let delay = THROTTLE_BASE_DELAY
            .saturating_mul(1 << doublings)
            .min(THROTTLE_MAX_DELAY);
        let _: Option<Strikes> = peers.insert(
            peer,
            Strikes {
                rejections,
                blocked_until: now + delay,
            },
        );
    }
}

/// The address a peer is throttled under: IPv4 as is, IPv6 truncated to its /64.
///
/// An IPv4-mapped IPv6 address is unwrapped first, so a dual-stack listener throttles the same
/// client under the same key whichever socket family it arrived on.
fn throttle_key(peer: IpAddr) -> IpAddr {
    match peer {
        IpAddr::V4(_) => peer,
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or_else(
            || {
                let prefix = v6.to_bits() & !u128::from(u64::MAX);
                IpAddr::V6(Ipv6Addr::from_bits(prefix))
            },
            IpAddr::V4,
        ),
    }
}

/// Why a SASL exchange did not produce a verified identity.
///
/// Only [`Self::Rejected`] reaches the client as `SASL_AUTHENTICATION_FAILED`, which is final for a
/// Kafka client. The others close the connection, so that the client tries again, and the
/// gateway's own log tells an operator which one it was.
#[derive(Debug)]
pub enum AuthError {
    /// Iggy rejected the credentials.
    Rejected,
    /// A node rejected the credentials and no two nodes of the cluster did, so that node can be
    /// behind the others. It counts as a failed login of the peer all the same: without that, a
    /// peer could guess passwords with no delay while a node is down.
    Unconfirmed,
    /// Iggy could not be reached, or did not answer inside the verification timeout.
    Unavailable,
}

/// Who authenticated, and what Iggy already allows them to do.
///
/// The permissions are a snapshot taken during the login that verified the credentials. Reading
/// them again would mean either holding an Iggy session open per connection, which the
/// authentication design rejects on cost, or keeping the password, which it rejects outright. So
/// the connection applies the later changes that Iggy's metadata change log shows for the user
/// instead (`PermissionFollow` in `server.rs`). When the bridge user cannot read that log, a
/// permission changed mid-connection is invisible until the client reconnects.
#[derive(Debug, Clone)]
pub struct AuthenticatedPrincipal {
    /// The name the client authenticated as, or [`Self::ANONYMOUS`].
    pub username: String,
    /// The Iggy user, as the change log names it. `None` for `ANONYMOUS`, and when the read of
    /// the user failed.
    pub user: Option<UserKey>,
    /// The user's global Iggy permissions, projected onto Kafka.
    pub permissions: PrincipalPermissions,
    /// The topics that the principal's stream and topic grants let it read. Each commit checks
    /// them.
    pub topic_reads: Arc<TopicReads>,
    /// Whether [`Self::permissions`] and [`Self::topic_reads`] are a real answer or a fallback.
    ///
    /// A read that failed after a successful login degrades to an empty set, which is
    /// indistinguishable on the wire from a principal that genuinely holds nothing. Silently
    /// reporting "no access" for "we could not tell" is the wrong answer to give an operator
    /// debugging access, so the two are kept apart here and answered differently.
    ///
    /// This matters more once Produce and Fetch consume the snapshot: nothing may authorize off a
    /// value that was never read.
    pub permissions_known: bool,
    /// Set when the SASL credential cache admitted the connection: the board's revision from
    /// before the Iggy login whose password the cache matched. The connection closes at its next
    /// request while the bridge does not follow the change log, and once the bridge finds a gap
    /// in it or stops reading it, since a password change can then go unseen. Its client then
    /// signs in again. `None` when Iggy checked the credentials of this connection itself.
    pub cached_login: Option<u64>,
}

impl AuthenticatedPrincipal {
    /// Kafka's name for a client that proved no identity, as `DescribeAcls` renders it.
    pub const ANONYMOUS: &'static str = "ANONYMOUS";

    /// A connection that proved no identity on a gateway that authenticates somewhere: it holds
    /// nothing, and that is a real answer rather than a failed read. It is "authenticated" only in
    /// the sense that the connection's identity has been decided.
    #[must_use]
    pub fn anonymous() -> Self {
        Self {
            username: Self::ANONYMOUS.to_string(),
            user: None,
            permissions: PrincipalPermissions::default(),
            topic_reads: Arc::default(),
            permissions_known: true,
            cached_login: None,
        }
    }

    /// Whether this is [`Self::anonymous`]: a connection on a listener that authenticates no one.
    /// A login whose user could not be read has no user either, but its permissions are unknown.
    #[must_use]
    pub fn is_anonymous(&self) -> bool {
        self.user.is_none() && self.permissions_known && self.username == Self::ANONYMOUS
    }
}

/// One Iggy user. Iggy gives the id and name of a deleted user to new users, never its creation
/// time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct UserKey {
    /// The id that Iggy gave the user.
    pub user_id: u32,
    /// In microseconds.
    pub created_at: u64,
}

impl From<&UserInfoDetails> for UserKey {
    fn from(user: &UserInfoDetails) -> Self {
        Self {
            user_id: user.id,
            created_at: user.created_at.as_micros(),
        }
    }
}

/// Verifies Kafka-supplied credentials.
///
/// A trait rather than a concrete type so the protocol tests can drive the whole SASL exchange
/// over a socket without an Iggy server behind it.
#[async_trait]
pub trait SaslAuthenticator: Send + Sync + std::fmt::Debug {
    /// Returns the principal when `credentials` name a real, active Iggy user.
    ///
    /// `slot` is the caller's authentication slot, which bounds how many logins run against Iggy at
    /// once. An implementation should release it as soon as the credentials are checked: whatever
    /// follows the login costs Iggy no password verify, and holding the slot across it makes other
    /// connections queue behind work the slot does not exist to bound.
    ///
    /// # Errors
    ///
    /// Returns [`AuthError::Rejected`] when Iggy refuses the credentials,
    /// [`AuthError::Unconfirmed`] when only one node of a cluster could say so, and
    /// [`AuthError::Unavailable`] when Iggy cannot be asked.
    async fn authenticate(
        &self,
        credentials: &PlainCredentials,
        slot: SemaphorePermit<'_>,
    ) -> Result<AuthenticatedPrincipal, AuthError>;
}

/// Names an Iggy user a listener authenticated by some means other than a password.
///
/// An `SSL` listener that verifies client certificates maps each certificate's subject to a
/// username and asks this whether that user exists and what it may do. The bridge implements it
/// over its own session; the protocol tests drive the certificate path without an Iggy server
/// through a stub.
#[async_trait]
pub trait PrincipalResolver: Send + Sync + std::fmt::Debug {
    /// Returns the principal when `username` names an active Iggy user.
    ///
    /// # Errors
    ///
    /// Returns [`AuthError::Rejected`] when no such active user exists and
    /// [`AuthError::Unavailable`] when Iggy cannot be asked.
    async fn resolve(&self, username: &str) -> Result<AuthenticatedPrincipal, AuthError>;
}

/// Verifies credentials by logging into a real Iggy server with them.
///
/// Every verification opens its own connection, logs in, and shuts down again. That is one Argon2
/// verify, one replicated `Register` and one replicated `Logout` per verification, which is the
/// cost `docs/AUTHENTICATION.md` describes and does not hide. In a cluster, a refused login costs
/// one or two more verifies on other nodes instead. [`CachedAuthenticator`] in front of it keeps
/// that to one verification per user while the change log shows no change of the user.
#[derive(Debug)]
pub struct IggyAuthenticator {
    address: String,
    tls: IggyTls,
    /// The nodes a login dials after `address`. Empty unless the bridge shares its roster.
    nodes: KnownNodes,
    /// The gate each login waits at. Its own unless the bridge shares its gate.
    sign_ins: SignIns,
}

/// The sign-in of one verification client, and what it gave.
struct Attempt {
    address: String,
    client: TcpClient,
    signed_in: Result<Result<(), IggyError>, Elapsed>,
}

impl Attempt {
    /// Whether the node answered, whatever it said about the credentials.
    fn is_answered(&self) -> bool {
        matches!(&self.signed_in, Ok(result) if !result.as_ref().is_err_and(is_unreachable))
    }

    const fn is_accepted(&self) -> bool {
        matches!(&self.signed_in, Ok(Ok(())))
    }

    /// Whether the node said that the credentials are wrong.
    const fn is_refused(&self) -> bool {
        matches!(&self.signed_in, Ok(Err(error)) if is_refusal(error))
    }
}

impl IggyAuthenticator {
    /// The complete set of `IGGY_KAFKA_*` vars this type reads, for `main`'s unknown-var guard.
    ///
    /// `IGGY_KAFKA_IGGY_ADDR` is listed here even though `bridge::config` also carries it. This
    /// type reads it directly, and relying on the bridge's list to cover it is the cross-list
    /// coupling the guard exists to avoid: a bridge rename would then break SASL startup on a
    /// variable SASL reads itself.
    pub const KNOWN_ENV_VARS: &'static [&'static str] = &[
        "IGGY_KAFKA_IGGY_ADDR",
        "IGGY_KAFKA_IGGY_TLS_ENABLED",
        "IGGY_KAFKA_IGGY_TLS_DOMAIN",
        "IGGY_KAFKA_IGGY_TLS_CA_FILE",
    ];

    /// An authenticator that checks each login at the Iggy server at `address` (`host:port`), over
    /// plain TCP and with no other node to fall back to.
    #[must_use]
    pub fn new(address: String) -> Self {
        Self {
            address,
            tls: IggyTls {
                enabled: false,
                domain: String::new(),
                ca_file: None,
            },
            nodes: KnownNodes::default(),
            sign_ins: SignIns::default(),
        }
    }

    /// Dials `nodes` after the configured address, so that a login still succeeds while that
    /// node is down. `main` passes the roster that the bridge keeps.
    #[must_use]
    pub fn with_nodes(mut self, nodes: KnownNodes) -> Self {
        self.nodes = nodes;
        self
    }

    /// Waits at `sign_ins` before each login, so that the logins and the bridge's own sign-ins
    /// take turns. `main` passes the bridge's gate.
    #[must_use]
    pub fn with_sign_ins(mut self, sign_ins: SignIns) -> Self {
        self.sign_ins = sign_ins;
        self
    }

    #[must_use]
    pub(crate) fn with_tls(mut self, tls: IggyTls) -> Self {
        self.tls = tls;
        self
    }

    /// Whether the logins reach Iggy over TLS.
    #[must_use]
    pub const fn is_tls_enabled(&self) -> bool {
        self.tls.enabled
    }

    /// Reads the Iggy address and transport security from the environment.
    ///
    /// No credentials of its own: every verification uses the credentials the Kafka client
    /// presented, which is the whole point of forwarding them rather than mapping them.
    ///
    /// # Errors
    ///
    /// Returns a message naming the offending variable when `IGGY_KAFKA_IGGY_TLS_ENABLED` is set
    /// to anything but `true` or `false`. Defaulting a mistyped security switch to off is how a
    /// deployment ends up sending passwords in the clear while believing it does not.
    pub fn from_env() -> Result<Self, String> {
        let address =
            std::env::var("IGGY_KAFKA_IGGY_ADDR").unwrap_or_else(|_| DEFAULT_IGGY_ADDR.to_string());
        Ok(Self::new(address).with_tls(IggyTls::from_env()?))
    }

    /// A client that dials `address` and signs in with `credentials`.
    ///
    /// A bare transport client, not an `IggyClient`. The wrapper starts a heartbeat the moment it
    /// connects, and on a lockstep connection that ping queues the permission read behind it.
    /// Nothing here needs a heartbeat anyway: the client lives for one login and one read.
    ///
    /// It stays on TCP, unlike the bridge's clients. For one login and one read, a move to the
    /// shared memory link would only add a socket bind.
    fn verifier(
        &self,
        address: &str,
        credentials: &PlainCredentials,
    ) -> Result<TcpClient, IggyError> {
        let auto_login = AutoLogin::Enabled(Credentials::UsernamePassword(
            credentials.username.clone(),
            credentials.password.clone(),
        ));
        let mut builder = TcpClientConfigBuilder::new()
            .with_server_address(address.to_owned())
            .with_auto_sign_in(auto_login)
            .with_reconnection_max_retries(Some(VERIFY_RECONNECTION_RETRIES));
        if self.tls.enabled {
            builder = builder.with_tls_enabled(true);
            if !self.tls.domain.is_empty() {
                builder = builder.with_tls_domain(self.tls.domain.clone());
            }
            if let Some(ref ca_file) = self.tls.ca_file {
                builder = builder.with_tls_ca_file(ca_file.clone());
            }
        }
        builder
            .build()
            .and_then(|config| TcpClient::create(Arc::new(config)))
    }

    /// Checks `credentials` at the first node that answers. In a cluster, a refusal counts only
    /// once two nodes of the roster gave it: a node that is behind does not know a new user or
    /// password yet, and a Kafka client gives up on a refusal.
    ///
    /// So the other nodes are asked in turn, the metadata primary first, because it knows every
    /// user. Its refusal needs a second one too: the roster can be a minute old, and a primary that
    /// lost its role can be behind.
    async fn check(&self, credentials: &PlainCredentials) -> Result<Attempt, AuthError> {
        let first = self.dial(credentials).await?;
        if !first.is_refused() {
            return Ok(first);
        }
        let Some(SecondOpinion {
            nodes,
            mut refusals_needed,
        }) = self.nodes.second_opinion(&first.address)
        else {
            return Ok(first);
        };
        let until = tokio::time::Instant::now() + CONFIRM_TIMEOUT;
        let mut nodes_left = u32::try_from(nodes.len()).unwrap_or(u32::MAX);
        for address in nodes {
            let share = until.duration_since(tokio::time::Instant::now()) / nodes_left;
            nodes_left -= 1;
            // A node that cannot tell asks the client to try again. Each retry would cost it
            // another password hash, while the next node can answer at once.
            let next =
                without_transient_retries(self.sign_in_at(address, credentials, share)).await?;
            if next.is_accepted() {
                warn!(
                    refused_by = %first.address,
                    accepted_by = %next.address,
                    "one Iggy node refused a login and another one accepted it: the first one can \
                     be behind the others"
                );
                return Ok(next);
            }
            if next.is_refused() {
                refusals_needed -= 1;
                if refusals_needed == 0 {
                    return Ok(next);
                }
            }
        }
        debug!(refused_by = %first.address, "no second Iggy node confirmed a refused login");
        Err(AuthError::Unconfirmed)
    }

    /// Signs in to the configured node first, then the others, with `credentials`, until one
    /// answers. [`AuthError::Unavailable`] when no node was tried.
    async fn dial(&self, credentials: &PlainCredentials) -> Result<Attempt, AuthError> {
        let mut last = None;
        for address in self.nodes.dial_order(&self.address) {
            let attempt = self
                .sign_in_at(address, credentials, VERIFY_TIMEOUT)
                .await?;
            let answered = attempt.is_answered();
            last = Some(attempt);
            if answered {
                break;
            }
        }
        last.ok_or(AuthError::Unavailable)
    }

    /// Signs in to the node at `address` within `limit`, and notes whether it answered.
    async fn sign_in_at(
        &self,
        address: String,
        credentials: &PlainCredentials,
        limit: Duration,
    ) -> Result<Attempt, AuthError> {
        let client = self
            .verifier(&address, credentials)
            .map_err(|error| classify(&error))?;
        let signed_in = tokio::time::timeout(limit, client.connect()).await;
        let attempt = Attempt {
            address,
            client,
            signed_in,
        };
        if attempt.is_answered() {
            self.nodes.mark_reachable(&attempt.address);
        } else {
            self.nodes.mark_unreachable(&attempt.address);
        }
        Ok(attempt)
    }
}

impl std::fmt::Display for IggyAuthenticator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.tls.enabled {
            write!(f, "{} over TLS", self.address)
        } else {
            write!(f, "{} in the clear", self.address)
        }
    }
}

#[async_trait]
impl SaslAuthenticator for IggyAuthenticator {
    async fn authenticate(
        &self,
        credentials: &PlainCredentials,
        slot: SemaphorePermit<'_>,
    ) -> Result<AuthenticatedPrincipal, AuthError> {
        let attempt = self.sign_ins.run(self.check(credentials)).await?;
        // The password verify the slot bounds is done. Holding it across the permission read and
        // teardown would keep a slot busy for two more round trips per login.
        drop(slot);
        let signed_in = attempt.is_accepted();
        let client = attempt.client;
        let outcome = match attempt.signed_in {
            Err(_elapsed) => Err(AuthError::Unavailable),
            Ok(Err(error)) => Err(classify(&error)),
            // The login already proved the credentials. Reading the principal's own record on the
            // same session is the one extra round trip that lets `DescribeAcls` answer later
            // without a second login or a stored password. A user may always read itself, with no
            // permission required (`dispatch/authz.rs` exempts a self-targeted read), so this
            // cannot fail for want of a grant.
            Ok(Ok(())) => fetch_permissions(&client, &credentials.username).await,
        };

        // Sign out first: a shutdown only closes the socket, and Iggy keeps the session in its
        // clients table until the lease runs out, 36 s by default. A full table refuses every new
        // login, so a burst of Kafka logins would lock out the cluster's other clients. Then shut
        // down rather than drop, so the socket closes cleanly.
        //
        // Both failure shapes are reported, and separately: the outer `Elapsed` and the inner
        // `IggyError` mean different things, and folding them together would log "timed out" for a
        // shutdown that failed immediately. Neither leaks the client, since dropping it closes the
        // socket regardless, but an invisible failure here would hide a real one.
        let teardown = async {
            if signed_in && let Err(error) = client.logout_user().await {
                debug!(%error, "a credential-verification client did not sign out");
            }
            client.shutdown().await
        };
        match tokio::time::timeout(TEARDOWN_TIMEOUT, teardown).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                warn!(%error, "failed to shut down a credential-verification client");
            }
            Err(_elapsed) => {
                warn!("timed out signing out and shutting down a credential-verification client");
            }
        }

        outcome.map(|(grants, user)| AuthenticatedPrincipal {
            username: credentials.username.clone(),
            user,
            permissions: grants.permissions,
            topic_reads: grants.topic_reads,
            permissions_known: user.is_some(),
            cached_login: None,
        })
    }
}

/// Looks up a user Iggy did not authenticate itself, for a listener where the client's
/// certificate is the credential.
///
/// `client` is a session the gateway holds in its own name, so reading another account's record
/// needs `read_users` on that session. A record that resolves to nothing is a rejection here,
/// unlike [`fetch_permissions`]'s empty fallback: there a login had already proven the account
/// exists, and here nothing has.
///
/// # Errors
///
/// Returns [`AuthError::Rejected`] when `username` names no active user and
/// [`AuthError::Unavailable`] when the lookup itself failed, including for want of `read_users`.
pub(crate) async fn resolve_principal(
    client: &impl Client,
    username: &str,
) -> Result<AuthenticatedPrincipal, AuthError> {
    let Ok(identifier) = Identifier::named(username) else {
        debug!(
            username,
            "the certificate's mapped name is not a valid Iggy identifier"
        );
        return Err(AuthError::Rejected);
    };
    let user = match client.get_user(&identifier).await {
        Ok(Some(user)) => user,
        Ok(None) => {
            debug!(
                username,
                "the certificate's mapped name is not an Iggy user"
            );
            return Err(AuthError::Rejected);
        }
        Err(IggyError::Unauthorized) => {
            // Not a rejection: the account may well exist. The session doing the lookup lacks
            // `read_users`, which is the operator's to fix, and reporting it as an unknown user
            // would send them to provision an account they already have.
            warn!(
                "the bridge's Iggy user lacks read_users, so certificate identities cannot be resolved"
            );
            return Err(AuthError::Unavailable);
        }
        Err(error) => {
            warn!(%error, "could not look up the certificate's Iggy user");
            return Err(AuthError::Unavailable);
        }
    };
    if user.status != UserStatus::Active {
        debug!(username, "the certificate names an inactive Iggy user");
        return Err(AuthError::Rejected);
    }
    let grants = Grants::of(user.permissions.as_ref());
    Ok(AuthenticatedPrincipal {
        username: username.to_string(),
        user: Some(UserKey::from(&user)),
        permissions: grants.permissions,
        topic_reads: grants.topic_reads,
        permissions_known: true,
        cached_login: None,
    })
}

/// Reads the just-authenticated user's own record: its global permissions, projected, and its
/// key. The key is `None` when the read gave no usable record, so the permissions are a fallback.
///
/// A missing record or absent permissions both yield an empty set rather than an error: the
/// credentials were already accepted, so refusing the connection here would reject a valid login
/// over an authorization view it never asked for.
async fn fetch_permissions(
    client: &impl Client,
    username: &str,
) -> Result<(Grants, Option<UserKey>), AuthError> {
    // Unreachable in practice: a username that reached a successful login is already inside
    // Identifier's own length bounds. Propagating rather than degrading is still the wrong shape
    // for this function, so it degrades like every other failure below.
    let Ok(identifier) = Identifier::named(username) else {
        warn!("authenticated, but the principal's name is not a valid Iggy identifier");
        return Ok((Grants::default(), None));
    };
    // Deliberately not propagated as a failure. The credentials were already accepted by the login
    // above, so turning a stumble on this second round trip into a rejection would answer a correct
    // password with `SASL_AUTHENTICATION_FAILED`, which a Kafka client treats as fatal and raises
    // to the application. Losing the ACL view is the lesser harm, and it degrades to an empty one.
    //
    // Not bounded here either. The SDK runs the exchange on a task of its own that holds the
    // connection until the server answers or its own response deadline passes, so cancelling this
    // future would stop only the waiting, not the read, and leave a live session behind the slot
    // this login already gave back. The caller's pre-authentication budget still bounds the wait.
    let fetched = client.get_user(&identifier).await;
    let user = match fetched {
        Ok(None) => {
            // Distinct from an error: the login succeeded, so the account exists. A record that
            // resolves to nothing here means the read raced a deletion, and silently reporting an
            // empty ACL view for it would look identical to a principal with no grants.
            warn!("authenticated, but the principal's own record resolved to nothing");
            None
        }
        Ok(user) => user,
        Err(error) => {
            warn!(%error, "authenticated, but could not read the principal's permissions");
            None
        }
    };

    // A record that resolved but carries no permissions is a real answer: the principal holds
    // nothing. Only a read that did not resolve is unknown.
    Ok((
        Grants::of(user.as_ref().and_then(|user| user.permissions.as_ref())),
        user.as_ref().map(UserKey::from),
    ))
}

/// What Iggy lets a principal do, as far as the gateway checks it: the global permissions
/// projected onto Kafka, and the topics that stream and topic grants let it read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Grants {
    /// The global permissions of the user, projected onto Kafka.
    pub permissions: PrincipalPermissions,
    pub(crate) topic_reads: Arc<TopicReads>,
}

impl Grants {
    /// The grants of a user's `permissions`. A user record without permissions grants nothing.
    #[must_use]
    pub fn of(permissions: Option<&Permissions>) -> Self {
        permissions.map_or_else(Self::default, |permissions| Self {
            permissions: principal_permissions(permissions),
            topic_reads: Arc::new(TopicReads::of(permissions)),
        })
    }
}

/// The topics that a principal's stream and topic grants let it read, by Iggy's numeric ids.
///
/// Iggy creates a consumer group for a user that may read the topic: `create_consumer_group` is
/// `get_topic` in `core/metadata/src/permissioner/permissioner_rules/`. A global grant covers
/// every topic, and [`PrincipalPermissions::read_topics`] holds it. A stream grant covers the
/// topics of its stream, and a topic grant its topic. Kafka has no resource above a topic, so only
/// `OffsetCommit` and the requests of consumer groups read these.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TopicReads {
    /// Streams whose every topic the principal may read.
    streams: BTreeSet<usize>,
    /// Topics the principal may read, as `(stream, topic)`.
    topics: BTreeSet<(usize, usize)>,
}

impl TopicReads {
    /// The stream and topic grants of `permissions`, with the flags that Iggy's `get_topic`
    /// accepts.
    #[must_use]
    pub fn of(permissions: &Permissions) -> Self {
        let mut reads = Self::default();
        for (&stream, stream_grant) in permissions.streams.iter().flatten() {
            if stream_grant.manage_stream
                || stream_grant.read_stream
                || stream_grant.manage_topics
                || stream_grant.read_topics
            {
                let _: bool = reads.streams.insert(stream);
            }
            for (&topic, granted) in stream_grant.topics.iter().flatten() {
                if granted.manage_topic || granted.read_topic {
                    let _: bool = reads.topics.insert((stream, topic));
                }
            }
        }
        reads
    }

    /// Whether no stream or topic grant lets the principal read a topic.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.streams.is_empty() && self.topics.is_empty()
    }

    /// Whether a grant lets the principal read topic `topic` of stream `stream`.
    #[must_use]
    pub fn covers(&self, stream: u32, topic: u32) -> bool {
        let (Ok(stream), Ok(topic)) = (usize::try_from(stream), usize::try_from(topic)) else {
            return false;
        };
        self.streams.contains(&stream) || self.topics.contains(&(stream, topic))
    }
}

/// Projects Iggy's global permissions onto the subset that has a Kafka meaning.
///
/// Stream flags fold into the topic ones because Kafka has no resource above a topic and every
/// Kafka topic lives inside an Iggy stream, so a stream grant is in practice a grant over the
/// topics a Kafka client can reach. `docs/ACL_MAPPING.md` has the full table.
pub(crate) const fn principal_permissions(permissions: &Permissions) -> PrincipalPermissions {
    let global = &permissions.global;
    // Iggy's enforcement is hierarchical, so a flag-for-flag copy describes a principal that
    // cannot do things Iggy will in fact let it do. The rules are in
    // `core/metadata/src/permissioner/permissioner_rules/`: polling is granted by any of the
    // four read/manage flags on topics or streams, appending by either manage flag, and
    // reading server state by either server flag. Mirroring that here is the difference
    // between describing a consumer and describing a principal that appears unable to consume.
    let manages = global.manage_topics || global.manage_streams;
    let reads = global.read_topics || global.read_streams;
    PrincipalPermissions {
        read_servers: global.read_servers || global.manage_servers,
        read_topics: reads || manages,
        manage_topics: manages,
        poll_messages: global.poll_messages || reads || manages,
        send_messages: global.send_messages || manages,
    }
}

/// Splits Iggy's errors into "the credentials are wrong" and "we could not ask".
///
/// Everything unrecognised is treated as unavailable rather than rejected. A gateway that reports
/// an unfamiliar server-side failure as a bad password sends the user to change a password that
/// was never the problem, and it hides a real outage behind what looks like user error.
fn classify(error: &IggyError) -> AuthError {
    if is_refusal(error) {
        debug!("Iggy rejected the presented credentials");
        AuthError::Rejected
    } else {
        warn!(%error, "could not verify credentials against Iggy");
        AuthError::Unavailable
    }
}

/// Whether `error` says that the credentials are wrong.
const fn is_refusal(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::InvalidCredentials
            | IggyError::InvalidUsername
            | IggyError::InvalidPassword
            | IggyError::UserInactive
            | IggyError::Unauthorized
    )
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use iggy::prelude::{StreamPermissions, TopicPermissions};
    use secrecy::SecretString;
    use serial_test::serial;
    use tokio::sync::Semaphore;

    use super::*;

    /// Leaves every variable [`IggyAuthenticator::from_env`] reads unset, so one case's value
    /// cannot decide another's result.
    #[expect(
        unsafe_code,
        reason = "every caller is a `#[serial]` test, which holds off every other test of this \
                  binary that writes the environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` \
                  variable, and this crate's code reads it only through `std::env`, which \
                  `set_var` allows"
    )]
    fn clear_authenticator_env() {
        for key in IggyAuthenticator::KNOWN_ENV_VARS {
            // SAFETY: every test that calls this is `#[serial]`, which is what makes an env
            // mutation sound under edition 2024 - see the note on the tests below.
            unsafe {
                std::env::remove_var(key);
            }
        }
    }

    fn credentials() -> PlainCredentials {
        PlainCredentials {
            username: "alice".to_string(),
            password: SecretString::from("s3cret".to_string()),
        }
    }

    /// Iggy grants polling to anyone holding any of the four read/manage flags on topics or
    /// streams, not only to the explicit `poll_messages` flag. Copying flags one for one described
    /// such a principal as unable to consume, which is the exact falsehood the derived group
    /// binding exists to avoid.
    #[test]
    fn given_only_read_topics_when_projected_should_still_be_able_to_poll() {
        let mut permissions = Permissions::default();
        permissions.global.read_topics = true;
        let projected = principal_permissions(&permissions);
        assert!(
            projected.poll_messages,
            "read_topics grants polling in Iggy"
        );
        assert!(projected.read_topics);
        assert!(!projected.send_messages, "it does not grant appending");
    }

    #[test]
    fn given_only_manage_streams_when_projected_should_grant_both_directions() {
        // Managing streams grants appending and polling, and implies the topic-level reads.
        let mut permissions = Permissions::default();
        permissions.global.manage_streams = true;
        let projected = principal_permissions(&permissions);
        assert!(projected.send_messages);
        assert!(projected.poll_messages);
        assert!(projected.manage_topics);
    }

    #[test]
    fn given_only_manage_servers_when_projected_should_also_allow_describing_the_cluster() {
        let mut permissions = Permissions::default();
        permissions.global.manage_servers = true;
        let projected = principal_permissions(&permissions);
        assert!(
            projected.read_servers,
            "managing implies reading, as the permissioner's own rule does"
        );
    }

    #[test]
    fn given_no_grants_when_projected_should_stay_empty() {
        let projected = principal_permissions(&Permissions::default());
        assert_eq!(projected, PrincipalPermissions::default());
    }

    /// The reads of a principal whose only grant is `granted` on stream 3.
    fn on_stream(granted: StreamPermissions) -> TopicReads {
        TopicReads::of(&Permissions {
            streams: Some(BTreeMap::from([(3, granted)])),
            ..Permissions::default()
        })
    }

    /// The reads of a principal whose only grant is `granted` on topic 9 of stream 3.
    fn on_topic(granted: TopicPermissions) -> TopicReads {
        on_stream(StreamPermissions {
            topics: Some(BTreeMap::from([(9, granted)])),
            ..StreamPermissions::default()
        })
    }

    /// Iggy's `get_topic`, which also decides `create_consumer_group`, accepts four flags on a
    /// stream. Polling and sending let no one read a topic there.
    #[test]
    fn given_a_stream_grant_should_cover_every_topic_of_that_stream_only() {
        let flags = [
            StreamPermissions {
                manage_stream: true,
                ..StreamPermissions::default()
            },
            StreamPermissions {
                read_stream: true,
                ..StreamPermissions::default()
            },
            StreamPermissions {
                manage_topics: true,
                ..StreamPermissions::default()
            },
            StreamPermissions {
                read_topics: true,
                ..StreamPermissions::default()
            },
        ];
        for granted in flags {
            let reads = on_stream(granted.clone());
            assert!(reads.covers(3, 1) && reads.covers(3, 9), "{granted:?}");
            assert!(!reads.covers(4, 1), "{granted:?} is on stream 3 only");
        }
        let polls = on_stream(StreamPermissions {
            poll_messages: true,
            send_messages: true,
            ..StreamPermissions::default()
        });
        assert!(polls.is_empty(), "polling and sending read no topic");
    }

    #[test]
    fn given_a_topic_grant_should_cover_that_topic_only() {
        let flags = [
            TopicPermissions {
                manage_topic: true,
                ..TopicPermissions::default()
            },
            TopicPermissions {
                read_topic: true,
                ..TopicPermissions::default()
            },
        ];
        for granted in flags {
            let reads = on_topic(granted.clone());
            assert!(reads.covers(3, 9), "{granted:?}");
            assert!(!reads.covers(3, 8), "{granted:?} is on topic 9 only");
            assert!(!reads.covers(4, 9), "topic 9 of stream 3, not of stream 4");
        }
        let polls = on_topic(TopicPermissions {
            poll_messages: true,
            send_messages: true,
            ..TopicPermissions::default()
        });
        assert!(polls.is_empty(), "polling and sending read no topic");
    }

    #[test]
    fn given_a_user_record_without_permissions_should_grant_nothing() {
        assert_eq!(Grants::of(None), Grants::default());
        assert!(Grants::of(None).topic_reads.is_empty());
    }

    #[test]
    fn given_a_credential_rejection_when_classified_should_not_look_like_an_outage() {
        assert!(matches!(
            classify(&IggyError::InvalidCredentials),
            AuthError::Rejected
        ));
        assert!(matches!(
            classify(&IggyError::InvalidPassword),
            AuthError::Rejected
        ));
        assert!(matches!(
            classify(&IggyError::UserInactive),
            AuthError::Rejected
        ));
    }

    #[test]
    fn given_an_unfamiliar_error_when_classified_should_be_unavailable_not_rejected() {
        // Reporting an unrecognised server-side failure as a bad password sends the user to change
        // a password that was never wrong, and buries the real outage.
        assert!(matches!(
            classify(&IggyError::CannotEstablishConnection),
            AuthError::Unavailable
        ));
        assert!(matches!(
            classify(&IggyError::Disconnected),
            AuthError::Unavailable
        ));
        assert!(matches!(
            classify(&IggyError::TransientNotCommitted),
            AuthError::Unavailable
        ));
    }

    /// `#[serial]`, unkeyed: this crate's lib test binary shares one default group, and
    /// `bridge::config`'s and `server`'s env-touching tests are in it too. Edition 2024's
    /// `env::set_var`/`remove_var` are unsound against *any* concurrent env read on another
    /// thread, whichever key either side happens to touch.
    #[test]
    #[serial]
    fn given_an_empty_environment_when_read_should_reach_the_shared_default_in_the_clear() {
        clear_authenticator_env();
        let authenticator = IggyAuthenticator::from_env().expect("an empty environment is valid");
        assert!(!authenticator.is_tls_enabled());
        assert_eq!(
            authenticator.to_string(),
            format!("{DEFAULT_IGGY_ADDR} in the clear"),
            "the address falls back to the same constant the bridge defaults to"
        );
    }

    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn given_a_mistyped_tls_switch_when_read_should_refuse_to_start() {
        clear_authenticator_env();
        // SAFETY: `#[serial]` excludes every other env-touching test in this binary.
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_TLS_ENABLED", "TRUE");
        }
        let result = IggyAuthenticator::from_env();
        clear_authenticator_env();
        assert!(
            result.is_err(),
            "defaulting a mistyped security switch to off is how a deployment sends passwords in \
             the clear while believing it does not"
        );
    }

    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn given_tls_material_without_the_switch_when_read_should_refuse_to_start() {
        clear_authenticator_env();
        // SAFETY: `#[serial]` excludes every other env-touching test in this binary.
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_TLS_CA_FILE", "/etc/iggy/ca.pem");
        }
        let result = IggyAuthenticator::from_env();
        clear_authenticator_env();
        assert!(
            result.is_err(),
            "configured TLS material with the switch unset is the same mistake reached through \
             the unset path instead of a typo"
        );
    }

    #[test]
    #[serial]
    #[expect(
        unsafe_code,
        reason = "`#[serial]` holds off every other test of this binary that writes the \
                  environment or reads an `IGGY_KAFKA_*` or `RUST_LOG` variable, and this crate's \
                  code reads it only through `std::env`, which `set_var` allows"
    )]
    fn given_a_complete_tls_configuration_when_read_should_carry_it_through() {
        clear_authenticator_env();
        // SAFETY: `#[serial]` excludes every other env-touching test in this binary.
        unsafe {
            std::env::set_var("IGGY_KAFKA_IGGY_ADDR", "iggy.internal:8090");
            std::env::set_var("IGGY_KAFKA_IGGY_TLS_ENABLED", "true");
            std::env::set_var("IGGY_KAFKA_IGGY_TLS_DOMAIN", "iggy.internal");
        }
        let result = IggyAuthenticator::from_env();
        clear_authenticator_env();

        let authenticator = result.expect("a complete TLS configuration is valid");
        assert!(authenticator.is_tls_enabled());
        assert_eq!(authenticator.to_string(), "iggy.internal:8090 over TLS");
    }

    #[test]
    fn given_a_rejected_peer_when_throttled_should_block_until_the_delay_runs_out() {
        let throttle = FailedLoginThrottle::default();
        let peer: IpAddr = [192, 0, 2, 1].into();
        let other: IpAddr = [192, 0, 2, 2].into();
        let start = Instant::now();

        throttle.record_rejection_at(peer, start);
        assert!(throttle.is_blocked_at(peer, start));
        assert!(
            !throttle.is_blocked_at(other, start),
            "the delay is per peer"
        );
        assert!(!throttle.is_blocked_at(peer, start + THROTTLE_BASE_DELAY));

        // A second rejection before the peer is forgotten doubles the delay.
        let second = start + THROTTLE_BASE_DELAY;
        throttle.record_rejection_at(peer, second);
        assert!(throttle.is_blocked_at(peer, second + THROTTLE_BASE_DELAY));
        assert!(!throttle.is_blocked_at(peer, second + THROTTLE_BASE_DELAY * 2));
    }

    #[test]
    fn given_a_throttled_peer_when_it_authenticates_should_be_forgotten() {
        let throttle = FailedLoginThrottle::default();
        let peer: IpAddr = [192, 0, 2, 1].into();
        let start = Instant::now();
        throttle.record_rejection_at(peer, start);
        throttle.record_rejection_at(peer, start);
        throttle.record_success(peer);
        assert!(!throttle.is_blocked_at(peer, start));

        // The escalation restarts from the base delay rather than where it left off.
        throttle.record_rejection_at(peer, start);
        assert!(!throttle.is_blocked_at(peer, start + THROTTLE_BASE_DELAY));
    }

    #[test]
    fn given_an_ipv6_peer_should_share_a_delay_across_its_slash_64() {
        let throttle = FailedLoginThrottle::default();
        let start = Instant::now();
        let first: IpAddr = "2001:db8:1:2::1".parse().expect("valid address");
        let same_prefix: IpAddr = "2001:db8:1:2:ffff::9".parse().expect("valid address");
        let other_prefix: IpAddr = "2001:db8:1:3::1".parse().expect("valid address");

        throttle.record_rejection_at(first, start);
        assert!(throttle.is_blocked_at(same_prefix, start));
        assert!(!throttle.is_blocked_at(other_prefix, start));

        let mapped: IpAddr = "::ffff:192.0.2.7".parse().expect("valid address");
        let plain: IpAddr = [192, 0, 2, 7].into();
        throttle.record_rejection_at(mapped, start);
        assert!(throttle.is_blocked_at(plain, start));
    }

    #[test]
    fn given_repeated_rejections_should_cap_the_delay() {
        let throttle = FailedLoginThrottle::default();
        let peer: IpAddr = [192, 0, 2, 1].into();
        let start = Instant::now();
        for _ in 0..64 {
            throttle.record_rejection_at(peer, start);
        }
        assert!(throttle.is_blocked_at(peer, start + THROTTLE_MAX_DELAY / 2));
        assert!(!throttle.is_blocked_at(peer, start + THROTTLE_MAX_DELAY));
    }

    #[tokio::test]
    async fn given_an_unreachable_iggy_when_authenticating_should_report_unavailable() {
        // Port 1 on loopback refuses immediately, so this exercises the failure path without
        // waiting out VERIFY_TIMEOUT.
        let authenticator = IggyAuthenticator::new("127.0.0.1:1".to_string());
        let slots = Semaphore::new(1);
        let result = authenticator
            .authenticate(
                &credentials(),
                slots.acquire().await.expect("an open semaphore"),
            )
            .await;
        assert!(
            matches!(result, Err(AuthError::Unavailable)),
            "an unreachable server must never be reported as a credential rejection: {result:?}"
        );
    }
}
