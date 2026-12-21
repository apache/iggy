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

//! Replica handshake halves, run on the OWNING shard.
//!
//! Shard 0 accepts / dials raw TCP and delegates the fd to the shard that
//! owns the link; on the accepting node it first reads the placement
//! preamble (see [`crate::replica::preamble`]) and nothing else. The
//! owning shard then runs one of the two halves here. The acceptor half
//! reads the `ReplicaHello`, enforces command / cluster / directional /
//! placement checks, and (when auth is configured) the acceptor side of
//! the 3-message mutual BLAKE3 keyed-MAC handshake over the
//! `reserved_command` bytes (see [`crate::replica::auth`]). The dialer
//! half announces this replica's id and link placement and runs the
//! dialer side of the same exchange.
//!
//! # Trust boundary (PSK handshake)
//!
//! When `cluster.auth.enabled` is set the acceptor REJECTS any peer that
//! does not complete the handshake. The MAC proves the peer possesses
//! the cluster PSK: it authenticates cluster MEMBERSHIP, not per-replica
//! identity. The peer id that keys the registry is the announced
//! `ReplicaHello` header byte. It is folded into the keyed MAC (a dialer
//! cannot MAC one id and announce another), but the MAC key is a single
//! cluster-wide PSK-derived subkey, not a per-replica key, so any PSK
//! holder can mint a valid MAC for any (smaller) replica id - there is
//! no anti-Sybil guarantee. With auth disabled the `ReplicaHello` id is
//! trusted unverified after the build-identity check. CA TLS with voter certificate fingerprints additionally binds each voter ID to its leaf certificate. Every admitted learner also holds the cluster PSK
//! and can authenticate as a voter with an ID below the accepting node.
//!
//! Enabling auth requires restarting every node together. The earlier change from a constant cluster ID to one derived from the cluster name also required a coordinated restart.
//!
//! Because the PSK gates membership and not identity, an on-wire
//! attacker who learns the cluster id (auth off) OR an insider
//! key-holder (auth on) can register as any peer with a smaller replica
//! id, so operators MUST either enable `cluster.tls` (the owning shard
//! wraps the delegated stream in TLS 1.3 before any handshake frame
//! flows; see [`ReplicaTlsCtx`]) or deploy the replica port on a
//! trusted L2 boundary (cluster-local VPC, dedicated private subnet,
//! encrypted overlay such as `WireGuard`, or an air-gapped management
//! network).
//!
//! # Release compatibility
//!
//! A node accepts its own build identity. Across stable releases, the table of either node can list the other release if the client protocol, replica wire revision and storage marker match. Each node hashes one identity per release its row lists
//! ([`CompatibleRelease`]). A hello carries the identity of the dialer in
//! its header and the listed identities as its body. The acceptor picks the
//! identity the link runs under, which is that of the listed release, and
//! the challenge, the finish and both MACs use it. The node without the row
//! only ever sees its own identity, so a release needs no knowledge of the
//! releases published after it. Both MACs also cover the complete hello,
//! binding the selected identity to the offer the dialer actually sent.
//!
//! Rotating the PSK is NOT a coordinated-restart change: a verify-only
//! acceptance window for the retiring key
//! (`cluster.auth.previous_shared_secret`) lets a rolling three-step
//! rotation keep every mid-roll handshake verifiable; see the
//! [`ReplicaAuth`] rustdoc for the procedure.

use crate::framing;
use crate::replica::auth::{
    self, ChannelBinding, DirectoryBinding, HandshakeStatus, HeartbeatTimings, LinkExtension,
    LinkPlacement, ReplicaAuth, Transcript,
};
use crate::replica::directory::{PeerDirectory, roster_slot_available};
use crate::{GenericHeader, Message};
use aws_lc_rs::digest::{SHA256, digest};
use compio::io::{AsyncRead, AsyncWrite};
use iggy_binary_protocol::{Command, HEADER_SIZE};
use iggy_common::{IggyError, StorageIncarnation};
use rustls::pki_types::ServerName;
use std::collections::HashMap;
use std::mem::size_of;
use std::rc::Rc;
use std::sync::Arc;
use tracing::{debug, info, warn};

/// Most identities a hello body carries. An acceptor reads a hello before it
/// authenticates the dialer, so this bounds that read at 4 KiB of body. Changing the limit requires a replica wire revision bump.
pub const MAX_COMPATIBLE_RELEASES: usize = 128;

/// Identity and auth parameters the owning shard needs to run a
/// delegated replica handshake. Built once at bootstrap and installed on
/// every shard's bus via `IggyMessageBus::set_replica_handshake_ctx`.
///
/// `auth` carries the PSK-derived MAC keys; `tls` the rustls material
/// for wrapping the delegated stream before the handshake frames flow.
/// `Rc`-shared clones are cheap.
#[derive(Clone)]
pub struct ReplicaHandshakeCtx {
    /// Build identity of this node, see [`binary_identity`].
    pub binary_identity: [u8; auth::IDENTITY_LEN],
    /// The releases this one lists in the release compatibility table.
    pub compatible_releases: Rc<[CompatibleRelease]>,
    /// Cluster id that every hello and challenge must carry.
    pub cluster_id: u128,
    /// Replica id of this node.
    pub self_id: u8,
    /// Number of roster nodes; ids from here up are directory peers.
    pub replica_count: u8,
    /// Values that the peer must match, or the handshake fails.
    pub heartbeat: HeartbeatTimings,
    /// MAC keys of the cluster PSK; `None` runs the handshake without auth.
    pub auth: Option<Rc<ReplicaAuth>>,
    /// TLS material; `None` keeps the replica plane in plaintext.
    pub tls: Option<Rc<ReplicaTlsCtx>>,
}

impl ReplicaHandshakeCtx {
    /// The identity a link runs under when this node accepts `hello`, or
    /// `None` if the body ends in a partial identity or neither node accepts the other's identity.
    ///
    /// It is the identity of the dialer when the dialer runs this release
    /// or one that this release lists, and the identity of this node when
    /// the hello body, the identities the dialer lists, contains it. The
    /// node without the row therefore only ever answers under its own
    /// identity and needs no knowledge of the other release.
    pub(crate) fn link_identity_of_hello(
        &self,
        dialer_identity: [u8; auth::IDENTITY_LEN],
        body: &[u8],
    ) -> Option<[u8; auth::IDENTITY_LEN]> {
        let (listed, rest) = body.as_chunks::<{ auth::IDENTITY_LEN }>();
        if !rest.is_empty() {
            return None;
        }
        if accepts_identity(
            &self.binary_identity,
            &self.compatible_releases,
            &dialer_identity,
        ) {
            return Some(dialer_identity);
        }
        listed
            .contains(&self.binary_identity)
            .then_some(self.binary_identity)
    }

    /// The storage incarnations a link with `peer` binds, this node's first,
    /// `UNBOUND` for a roster node. `None` for a peer in neither roster nor directory.
    fn link_incarnations(
        &self,
        directory: &PeerDirectory,
        peer: u8,
    ) -> Option<(StorageIncarnation, StorageIncarnation)> {
        let own = directory.self_incarnation();
        let (peers, released) = directory.snapshot();
        let other = peers
            .iter()
            .find(|entry| entry.slot == peer)
            .map(|peer| peer.storage_incarnation)
            .or_else(|| {
                (peer < self.replica_count && roster_slot_available(released, peer))
                    .then_some(StorageIncarnation::UNBOUND)
            })?;
        Some((own, other))
    }

    /// Build a [`crate::replica::join_handshake::JoinerCtx`] from this
    /// handshake context when cluster auth is enabled.
    #[must_use]
    pub fn joiner_ctx(&self) -> Option<crate::replica::join_handshake::JoinerCtx> {
        let auth = self.auth.clone()?;
        Some(crate::replica::join_handshake::JoinerCtx {
            cluster_id: self.cluster_id,
            binary_identity: self.binary_identity,
            compatible_releases: std::rc::Rc::clone(&self.compatible_releases),
            heartbeat: self.heartbeat,
            auth,
            tls: self
                .tls
                .as_ref()
                .map(|tls| std::sync::Arc::clone(&tls.client)),
        })
    }

    fn listed(&self, identity: &[u8; auth::IDENTITY_LEN]) -> Option<&CompatibleRelease> {
        self.compatible_releases
            .iter()
            .find(|release| release.identity == *identity)
    }

    /// Log that the peer of an admitted link runs another release.
    /// `hello_identity` is what the dialer of the link announced.
    fn log_other_release(
        &self,
        replica: u8,
        link_identity: &[u8; auth::IDENTITY_LEN],
        hello_identity: &[u8; auth::IDENTITY_LEN],
    ) {
        if *link_identity != self.binary_identity {
            if let Some(listed) = self.listed(link_identity) {
                info!(
                    replica,
                    release = %listed.release,
                    "replica runs a release that this one lists as compatible"
                );
            }
        } else if *hello_identity != self.binary_identity {
            info!(
                replica,
                "replica runs a release that lists this one as compatible"
            );
        }
    }
}

/// A release that this node links with although it is not its own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompatibleRelease {
    /// Version string of the release, as in the compatibility table.
    pub release: String,
    /// Build identity of `release` under the formats of this build.
    pub identity: [u8; auth::IDENTITY_LEN],
}

impl CompatibleRelease {
    /// `release` under the protocol, replica wire revision and storage
    /// format of this build. A release that differs in one of them has
    /// another identity, so listing it links nothing.
    #[must_use]
    pub fn new(release: &str, storage_format: &[u8]) -> Self {
        Self {
            release: release.to_owned(),
            identity: binary_identity(release, storage_format),
        }
    }
}

/// TLS material for the replica plane.
///
/// `server` drives the acceptor (TLS server) role on a delegated inbound
/// connection; `client` drives the dialer role on a delegated outbound
/// one. `peer_names` maps a replica id to the name the dialer presents
/// in SNI and verifies the peer's certificate against; keyed explicitly
/// by id (not roster position) so sparse ids from dynamic replica join
/// cannot verify against another peer's name. In self-signed mode the
/// client config's verifier accepts any certificate and only the PSK
/// handshake authenticates the peer, so the name only feeds SNI.
///
/// Both configs are TLS 1.3 only with the `iggy-replica` ALPN
/// ([`crate::transports::tls::REPLICA_ALPN`]); a client-plane TLS
/// endpoint mistakenly dialed into the replica port fails the ALPN
/// negotiation instead of reaching the replica handshake.
pub struct ReplicaTlsCtx {
    /// Config of the acceptor (TLS server) role.
    pub server: Arc<rustls::ServerConfig>,
    /// Config of the dialer (TLS client) role.
    pub client: Arc<rustls::ClientConfig>,
    /// Keyed by replica id; one entry per roster node.
    pub peer_names: HashMap<u8, ServerName<'static>>,
    /// SHA-256 of the leaf certificate pinned to each voter, indexed by
    /// replica id. Empty turns pinning off. A slot without a pin refuses a
    /// certificate that is pinned to another voter.
    pub voter_certificates: Vec<Option<[u8; 32]>>,
}

impl ReplicaTlsCtx {
    pub(crate) fn certificate_digest(
        peer: Option<&[rustls::pki_types::CertificateDer<'_>]>,
    ) -> Option<[u8; 32]> {
        let leaf = peer?.first()?;
        digest(&SHA256, leaf.as_ref()).as_ref().try_into().ok()
    }

    pub(crate) fn certificate_matches_slot(
        &self,
        slot: u8,
        digest: Option<[u8; 32]>,
        directory: &PeerDirectory,
    ) -> bool {
        let (peers, released) = directory.snapshot();
        let pin = match peers.iter().find(|entry| entry.slot == slot) {
            Some(peer) => peer.certificate,
            None if roster_slot_available(released, slot) => self
                .voter_certificates
                .get(usize::from(slot))
                .copied()
                .flatten(),
            None => return false,
        };
        if let Some(pin) = pin {
            return Some(pin) == digest;
        }
        self.voter_certificates.is_empty()
            || digest.is_some_and(|digest| {
                !self.voter_certificates.contains(&Some(digest))
                    && !peers.iter().any(|peer| peer.certificate == Some(digest))
            })
    }
}

/// Run the acceptor half on a delegated inbound stream of link
/// `placement.link` from `expected_peer`, both named by the placement
/// preamble.
///
/// Reads the `ReplicaHello` frame, enforces command and cluster matches,
/// release compatibility, the directional rule and the link placement,
/// then (when `auth` is configured) runs the acceptor side of the mutual
/// MAC handshake with `binding` folded into every MAC (the TLS exporter
/// on a TLS link, see [`ChannelBinding`]). With `auth = None` it sends a
/// challenge under the identity of the link and accepts the announced id
/// without authenticating it.
///
/// The dialer (the peer) holds the strictly lower id; this acceptor
/// holds the higher id (see the directional rule). The transcript
/// therefore binds `dialer_id = peer_id`, `acceptor_id = self_id`.
///
/// The hello must name this node's link count, the peer and the link of
/// the preamble. With another link count, the node with more links would
/// wait for a link that never forms.
///
/// Command, cluster, build-identity, direction and placement rejections
/// send a nonzero-status `ReplicaChallenge`, including when auth is
/// disabled. Oversized hellos, missing nonces and post-challenge failures close without a response.
///
/// # Errors
///
/// Returns an error on any framing failure or rejected handshake; the
/// caller drops the stream.
pub async fn acceptor_handshake<S: AsyncRead + AsyncWrite>(
    stream: &mut S,
    ctx: &ReplicaHandshakeCtx,
    directory: &PeerDirectory,
    expected_peer: u8,
    placement: LinkPlacement,
    binding: ChannelBinding,
) -> Result<(), IggyError> {
    let our_cluster = ctx.cluster_id;
    let self_id = ctx.self_id;
    let auth = ctx.auth.as_deref();
    let hello_limit = HEADER_SIZE + MAX_COMPATIBLE_RELEASES * auth::IDENTITY_LEN;
    let msg = framing::read_message(stream, hello_limit).await?;
    let header = msg.header();
    let peer_id = header.replica;
    let has_nonce = auth::has_nonce(&header.reserved_command);
    // Modern peers read the build-gate response even with auth disabled.
    // Legacy unauthenticated peers discard the challenge in consensus dispatch.

    let CheckedHello {
        hello_identity,
        link_identity,
        directory_binding,
    } = check_hello(stream, ctx, directory, &msg).await?;
    check_link_settings(stream, ctx, header, expected_peer, placement).await?;

    let Some(auth) = auth else {
        framing::write_message(
            stream,
            with_timings(
                with_identity(
                    build_challenge_message(our_cluster, self_id, HandshakeStatus::Ok, None),
                    &link_identity,
                ),
                ctx.heartbeat,
            ),
        )
        .await?;
        ctx.log_other_release(peer_id, &link_identity, &hello_identity);
        return Ok(());
    };

    if !has_nonce {
        return reject(
            stream,
            our_cluster,
            self_id,
            peer_id,
            HandshakeStatus::AuthRequired,
            false,
        )
        .await;
    }

    let nonce_d = auth::read_nonce(&header.reserved_command);
    let nonce_a = auth::random_nonce()?;
    let transcript = Transcript {
        hello_hash: blake3::hash(msg.as_slice()),
        binary_identity: link_identity,
        placement,
        cluster_id: our_cluster,
        dialer_id: peer_id,
        acceptor_id: self_id,
        nonce_d,
        nonce_a,
        binding,
        extension: directory_binding.map(LinkExtension::Directory),
    };
    let mac_a = auth.acceptor_mac(&transcript);
    framing::write_message(
        stream,
        with_timings(
            with_identity(
                build_challenge_message(
                    our_cluster,
                    self_id,
                    HandshakeStatus::Ok,
                    Some((&nonce_a, &mac_a)),
                ),
                &link_identity,
            ),
            ctx.heartbeat,
        ),
    )
    .await?;

    acceptor_finish(stream, ctx, auth, &transcript, &hello_identity).await
}

/// The parts of an accepted `ReplicaHello` that the rest of
/// [`acceptor_handshake`] uses.
struct CheckedHello {
    /// The identity the dialer announced in the header.
    hello_identity: [u8; auth::IDENTITY_LEN],
    /// The identity the link runs under, see
    /// [`ReplicaHandshakeCtx::link_identity_of_hello`].
    link_identity: [u8; auth::IDENTITY_LEN],
    /// `Some` when either end is outside the static roster.
    directory_binding: Option<DirectoryBinding>,
}

/// Check the command, cluster, build identity and direction of a
/// `ReplicaHello`, and that a link with a node outside the roster runs
/// with auth. Each refusal sends a reject challenge.
async fn check_hello<S: AsyncRead + AsyncWrite>(
    stream: &mut S,
    ctx: &ReplicaHandshakeCtx,
    directory: &PeerDirectory,
    msg: &Message<GenericHeader>,
) -> Result<CheckedHello, IggyError> {
    let our_cluster = ctx.cluster_id;
    let self_id = ctx.self_id;
    let auth = ctx.auth.as_deref();
    let header = msg.header();
    let peer_id = header.replica;
    if header.command != Command::ReplicaHello {
        return reject(
            stream,
            our_cluster,
            self_id,
            peer_id,
            HandshakeStatus::UnknownCommand,
            true,
        )
        .await;
    }
    if header.cluster != our_cluster {
        return reject(
            stream,
            our_cluster,
            self_id,
            peer_id,
            HandshakeStatus::ClusterMismatch,
            true,
        )
        .await;
    }
    let hello_identity = auth::read_identity(&header.reserved_command);
    let Some(link_identity) = ctx.link_identity_of_hello(hello_identity, msg.body()) else {
        return reject(
            stream,
            our_cluster,
            self_id,
            peer_id,
            HandshakeStatus::IncompatibleBuild,
            true,
        )
        .await;
    };
    // Directional rule: a replica only accepts inbound from peers with
    // strictly lower ids. The peer is responsible for not dialing us if
    // it has the higher id; this is just defensive.
    let Some((own_incarnation, peer_incarnation)) = ctx
        .link_incarnations(directory, peer_id)
        .filter(|_| peer_id < self_id)
    else {
        return reject(
            stream,
            our_cluster,
            self_id,
            peer_id,
            HandshakeStatus::DirectionalRule,
            true,
        )
        .await;
    };
    let directory_binding = directory_binding(peer_incarnation, own_incarnation);
    if directory_binding.is_some() && auth.is_none() {
        return reject(
            stream,
            our_cluster,
            self_id,
            peer_id,
            HandshakeStatus::JoinRequiresAuth,
            true,
        )
        .await;
    }
    Ok(CheckedHello {
        hello_identity,
        link_identity,
        directory_binding,
    })
}

/// Check that a `ReplicaHello` names the link placement and the heartbeat
/// timings of this node. Each refusal sends a reject challenge.
async fn check_link_settings<S: AsyncRead + AsyncWrite>(
    stream: &mut S,
    ctx: &ReplicaHandshakeCtx,
    header: &GenericHeader,
    expected_peer: u8,
    placement: LinkPlacement,
) -> Result<(), IggyError> {
    let our_cluster = ctx.cluster_id;
    let self_id = ctx.self_id;
    let peer_id = header.replica;
    let announced = LinkPlacement::read(&header.reserved_command);
    let placement_status = if announced.links != placement.links {
        warn!(
            replica = peer_id,
            local_links = placement.links,
            peer_links = announced.links,
            "cluster.coordinator.replica_connections_per_peer must resolve to the same count on both nodes"
        );
        HandshakeStatus::LinkCountMismatch
    } else if peer_id != expected_peer || announced.link != placement.link {
        HandshakeStatus::PlacementMismatch
    } else {
        HandshakeStatus::Ok
    };
    if placement_status != HandshakeStatus::Ok {
        warn!(
            replica = peer_id,
            expected_peer,
            ?announced,
            expected = ?placement,
            "replica link placement differs from this node"
        );
        return reject(
            stream,
            our_cluster,
            self_id,
            peer_id,
            placement_status,
            true,
        )
        .await;
    }

    if let Some(mismatch) = ctx
        .heartbeat
        .first_mismatch(HeartbeatTimings::read(&header.reserved_command))
    {
        tracing::error!(replica = peer_id, "rejecting replica link: {mismatch}");
        // The dialer reads these values to name the option in its own log.
        let reject = with_timings(
            build_challenge_message(
                our_cluster,
                self_id,
                HandshakeStatus::HeartbeatMismatch,
                None,
            ),
            ctx.heartbeat,
        );
        if let Err(e) = framing::write_message(stream, reject).await {
            debug!(
                replica = peer_id,
                "failed to send replica handshake reject: {e}"
            );
        }
        return Err(IggyError::InvalidCommand);
    }
    Ok(())
}

/// Read the `ReplicaFinish` of the dialer and verify its MAC over
/// `transcript`.
async fn acceptor_finish<S: AsyncRead + AsyncWrite>(
    stream: &mut S,
    ctx: &ReplicaHandshakeCtx,
    auth: &ReplicaAuth,
    transcript: &Transcript,
    hello_identity: &[u8; auth::IDENTITY_LEN],
) -> Result<(), IggyError> {
    let our_cluster = ctx.cluster_id;
    let self_id = ctx.self_id;
    let peer_id = transcript.dialer_id;
    let link_identity = transcript.binary_identity;
    let finish = framing::read_message(stream, HEADER_SIZE).await?;
    // Past this point the dialer has been installed on its owning shard (or
    // bailed on `mac_a`) and is no longer reading handshake frames, so every
    // reject here is log-only (no frame).
    // Check the command before the MAC: the finish frame is identified by its
    // own discriminant, not by handshake position.
    if finish.header().command != Command::ReplicaFinish
        || finish.header().cluster != our_cluster
        || finish.header().replica != peer_id
        || auth::read_identity(&finish.header().reserved_command) != link_identity
    {
        return reject(
            stream,
            our_cluster,
            self_id,
            peer_id,
            HandshakeStatus::UnknownCommand,
            false,
        )
        .await;
    }
    let mac_d = auth::read_mac(&finish.header().reserved_command);
    if !auth.verify_dialer_mac(transcript, &mac_d) {
        return reject(
            stream,
            our_cluster,
            self_id,
            peer_id,
            HandshakeStatus::MacMismatch,
            false,
        )
        .await;
    }
    ctx.log_other_release(peer_id, &link_identity, hello_identity);
    Ok(())
}

/// Run the dialer half on a delegated outbound stream of link
/// `placement.link`.
///
/// Logs and returns `Err(())` on any failure; the caller drops the
/// stream and the shard-0 periodic sweep retries once the pending-dial
/// entry clears. With `auth = None` it sends `ReplicaHello` and waits
/// for a challenge under an identity it accepts. `binding` is folded into every
/// MAC; both ends must derive it from the same channel (see [`ChannelBinding`]).
/// The hello announces `placement`, which the acceptor compares with its
/// own.
///
/// The dialer holds the strictly lower id, the acceptor the higher; the
/// transcript binds `dialer_id = self_id`, `acceptor_id = peer_id`. If
/// the acceptor answers with a nonzero `ReplicaChallenge` status (a
/// reject), the reason is logged and the dial is abandoned.
///
/// # Errors
///
/// Returns `Err(())` on any write, read, command, status, or MAC
/// failure (already logged).
pub(crate) async fn dialer_handshake<S: AsyncRead + AsyncWrite>(
    stream: &mut S,
    ctx: &ReplicaHandshakeCtx,
    directory: &PeerDirectory,
    peer_id: u8,
    placement: LinkPlacement,
    binding: ChannelBinding,
) -> Result<(), ()> {
    let cluster_id = ctx.cluster_id;
    let self_id = ctx.self_id;
    let auth = ctx.auth.as_deref();
    let Some((own_incarnation, peer_incarnation)) = ctx.link_incarnations(directory, peer_id)
    else {
        warn!(
            replica = peer_id,
            "replica is neither a roster member nor a directory peer, dropping the dialed link"
        );
        return Err(());
    };
    let directory_binding = directory_binding(own_incarnation, peer_incarnation);
    if directory_binding.is_some() && auth.is_none() {
        warn!(
            replica = peer_id,
            "a replica link with a node outside the static roster requires cluster.auth.enabled"
        );
        return Err(());
    }
    let nonce_d = match if auth.is_some() {
        auth::random_nonce()
    } else {
        Ok([0; auth::NONCE_LEN])
    } {
        Ok(nonce) => nonce,
        Err(e) => {
            warn!(replica = peer_id, "nonce generation failed: {e}");
            return Err(());
        }
    };
    let hello = with_timings(
        with_identity(
            build_hello_message(
                cluster_id,
                self_id,
                placement,
                auth.map(|_| &nonce_d),
                &ctx.compatible_releases,
            ),
            &ctx.binary_identity,
        ),
        ctx.heartbeat,
    );
    let hello_hash = blake3::hash(hello.as_slice());
    if let Err(e) = framing::write_message(stream, hello).await {
        warn!(replica = peer_id, "handshake write failed: {e}");
        return Err(());
    }

    let (challenge, link_identity) = read_challenge(stream, ctx, peer_id, placement.links).await?;
    let Some(auth) = auth else {
        ctx.log_other_release(peer_id, &link_identity, &ctx.binary_identity);
        return Ok(());
    };
    let nonce_a = auth::read_nonce(&challenge.header().reserved_command);
    let mac_a = auth::read_mac(&challenge.header().reserved_command);
    let transcript = Transcript {
        hello_hash,
        binary_identity: link_identity,
        placement,
        cluster_id,
        dialer_id: self_id,
        acceptor_id: peer_id,
        nonce_d,
        nonce_a,
        binding,
        extension: directory_binding.map(LinkExtension::Directory),
    };
    if !auth.verify_acceptor_mac(&transcript, &mac_a) {
        warn!(
            replica = peer_id,
            "replica handshake MAC verification failed"
        );
        return Err(());
    }
    let mac_d = auth.dialer_mac(&transcript);
    if let Err(e) = framing::write_message(
        stream,
        with_identity(
            build_finish_message(cluster_id, self_id, &mac_d),
            &link_identity,
        ),
    )
    .await
    {
        warn!(replica = peer_id, "handshake finish write failed: {e}");
        return Err(());
    }
    ctx.log_other_release(peer_id, &link_identity, &ctx.binary_identity);
    Ok(())
}

/// Read the `ReplicaChallenge` of the acceptor and check its command,
/// status, heartbeat timings, cluster, replica and identity. Returns the
/// challenge and the identity the link runs under. `local_links` is the link
/// count of this node, logged when the peer refuses it.
async fn read_challenge<S: AsyncRead + AsyncWrite>(
    stream: &mut S,
    ctx: &ReplicaHandshakeCtx,
    peer_id: u8,
    local_links: u16,
) -> Result<(Message<GenericHeader>, [u8; auth::IDENTITY_LEN]), ()> {
    let cluster_id = ctx.cluster_id;
    let challenge = match framing::read_message(stream, HEADER_SIZE).await {
        Ok(msg) => msg,
        Err(e) => {
            warn!(replica = peer_id, "handshake read failed: {e}");
            return Err(());
        }
    };
    if challenge.header().command != Command::ReplicaChallenge {
        warn!(
            replica = peer_id,
            command = ?challenge.header().command,
            "unexpected replica handshake response command"
        );
        return Err(());
    }
    // Read command + status before nonce/MAC: a reject (or garbage) status
    // carries no valid nonce/MAC, so parsing them would be meaningless.
    let status = auth::read_status(&challenge.header().reserved_command);
    let peer_heartbeat = HeartbeatTimings::read(&challenge.header().reserved_command);
    if let Some(mismatch) = ctx.heartbeat.first_mismatch(peer_heartbeat)
        && matches!(
            status,
            HandshakeStatus::Ok | HandshakeStatus::HeartbeatMismatch
        )
    {
        tracing::error!(replica = peer_id, "replica link refused: {mismatch}");
        return Err(());
    }
    if status == HandshakeStatus::LinkCountMismatch {
        warn!(
            replica = peer_id,
            reason = status.as_str(),
            local_links,
            "peer requires a different link count: set cluster.coordinator.replica_connections_per_peer to the same value on both nodes"
        );
        return Err(());
    }
    if status != HandshakeStatus::Ok {
        warn!(
            replica = peer_id,
            reason = status.as_str(),
            "peer rejected replica handshake"
        );
        return Err(());
    }
    let header = challenge.header();
    let link_identity = auth::read_identity(&header.reserved_command);
    if header.cluster != cluster_id
        || header.replica != peer_id
        || !accepts_identity(
            &ctx.binary_identity,
            &ctx.compatible_releases,
            &link_identity,
        )
    {
        warn!(
            replica = peer_id,
            "incompatible replica identity in handshake response"
        );
        return Err(());
    }
    Ok((challenge, link_identity))
}

/// `None` between two roster nodes, so a static link signs the bytes it always signed.
fn directory_binding(
    dialer: StorageIncarnation,
    acceptor: StorageIncarnation,
) -> Option<DirectoryBinding> {
    (dialer.is_bound() || acceptor.is_bound()).then(|| DirectoryBinding {
        dialer_incarnation: dialer.into(),
        acceptor_incarnation: acceptor.into(),
    })
}

/// Whether a node under `own_identity` listing `compatible_releases` links with `identity`.
pub(crate) fn accepts_identity(
    own_identity: &[u8; auth::IDENTITY_LEN],
    compatible_releases: &[CompatibleRelease],
    identity: &[u8; auth::IDENTITY_LEN],
) -> bool {
    identity == own_identity
        || compatible_releases
            .iter()
            .any(|release| release.identity == *identity)
}

/// Log a rejected handshake with its `reason` and, when `nack` is set, send a
/// best-effort reject [`build_challenge_message`] (a `ReplicaChallenge` with a
/// nonzero status and no nonce/MAC) so a waiting dialer learns the cause.
/// Early validation rejects send a frame even to legacy unauthenticated
/// peers, whose consensus dispatch safely discards the unexpected challenge.
/// Missing-nonce and post-challenge rejects set `nack` to false.
/// Always returns `Err` so callers `return`.
pub(crate) async fn reject<S: AsyncRead + AsyncWrite, T>(
    stream: &mut S,
    cluster_id: u128,
    self_id: u8,
    peer_id: u8,
    reason: HandshakeStatus,
    nack: bool,
) -> Result<T, IggyError> {
    warn!(
        replica = peer_id,
        reason = reason.as_str(),
        "rejecting replica handshake"
    );
    if nack
        && let Err(e) = framing::write_message(
            stream,
            build_challenge_message(cluster_id, self_id, reason, None),
        )
        .await
    {
        debug!(
            replica = peer_id,
            "failed to send replica handshake reject: {e}"
        );
    }
    Err(IggyError::InvalidCommand)
}

/// Build the acceptor's `ReplicaChallenge` frame. `status` goes at
/// [`auth::STATUS_OFFSET`] ([`HandshakeStatus::Ok`] writes the implicit zero).
/// On success pass `Some((nonce_a, mac_a))`, placed at `reserved_command[0..32]`
/// and `[32..64]`; on a reject pass `None` (no nonce/MAC). The three disjoint
/// regions (nonce / MAC / status) never overlap.
pub(crate) fn build_challenge_message(
    cluster_id: u128,
    replica_id: u8,
    status: HandshakeStatus,
    nonce_mac: Option<(&[u8; auth::NONCE_LEN], &[u8; auth::MAC_LEN])>,
) -> Message<GenericHeader> {
    #[expect(clippy::cast_possible_truncation, reason = "`HEADER_SIZE` is 256")]
    Message::<GenericHeader>::new(size_of::<GenericHeader>()).transmute_header(
        |_, h: &mut GenericHeader| {
            h.command = Command::ReplicaChallenge;
            h.cluster = cluster_id;
            h.replica = replica_id;
            h.size = HEADER_SIZE as u32;
            h.reserved_command[auth::STATUS_OFFSET] = status as u8;
            if let Some((nonce_a, mac_a)) = nonce_mac {
                h.reserved_command[..auth::NONCE_LEN].copy_from_slice(nonce_a);
                h.reserved_command[auth::NONCE_LEN..auth::NONCE_LEN + auth::MAC_LEN]
                    .copy_from_slice(mac_a);
            }
        },
    )
}

/// Build a `ReplicaHello` frame announcing this replica's id, `cluster_id`
/// and the link `placement`. When `nonce_d` is set it is placed in
/// `reserved_command[0..32]` to open the authenticated handshake; otherwise
/// the caller adds only the build identity for the unauthenticated exchange.
/// The body is the identities of `compatible_releases`, so an acceptor of
/// one of them finds its own there. Without any the frame has no body.
fn build_hello_message(
    cluster_id: u128,
    replica_id: u8,
    placement: LinkPlacement,
    nonce_d: Option<&[u8; auth::NONCE_LEN]>,
    compatible_releases: &[CompatibleRelease],
) -> Message<GenericHeader> {
    let size = HEADER_SIZE + compatible_releases.len() * auth::IDENTITY_LEN;
    #[expect(
        clippy::cast_possible_truncation,
        reason = "`set_replica_handshake_ctx` caps the release row at `MAX_COMPATIBLE_RELEASES` \
                  identities, so the frame is under 5 KiB"
    )]
    let mut hello =
        Message::<GenericHeader>::new(size).transmute_header(|_, h: &mut GenericHeader| {
            h.command = Command::ReplicaHello;
            h.cluster = cluster_id;
            h.replica = replica_id;
            h.size = size as u32;
            if let Some(nonce) = nonce_d {
                h.reserved_command[..auth::NONCE_LEN].copy_from_slice(nonce);
            }
            placement.write(&mut h.reserved_command);
        });
    let (listed, _) = hello.as_mut_slice()[HEADER_SIZE..].as_chunks_mut::<{ auth::IDENTITY_LEN }>();
    for (identity, release) in listed.iter_mut().zip(compatible_releases) {
        *identity = release.identity;
    }
    hello
}

/// Build the dialer's `ReplicaFinish` frame carrying `mac_d` in
/// `reserved_command[32..64]`.
pub(crate) fn build_finish_message(
    cluster_id: u128,
    replica_id: u8,
    mac_d: &[u8; auth::MAC_LEN],
) -> Message<GenericHeader> {
    #[expect(clippy::cast_possible_truncation, reason = "`HEADER_SIZE` is 256")]
    Message::<GenericHeader>::new(size_of::<GenericHeader>()).transmute_header(
        |_, h: &mut GenericHeader| {
            h.command = Command::ReplicaFinish;
            h.cluster = cluster_id;
            h.replica = replica_id;
            h.size = HEADER_SIZE as u32;
            h.reserved_command[auth::NONCE_LEN..auth::NONCE_LEN + auth::MAC_LEN]
                .copy_from_slice(mac_d);
        },
    )
}

pub(crate) fn with_timings(
    message: Message<GenericHeader>,
    timings: HeartbeatTimings,
) -> Message<GenericHeader> {
    message.transmute_header(|old, new: &mut GenericHeader| {
        *new = old;
        timings.write(&mut new.reserved_command);
    })
}

pub(crate) fn with_identity(
    message: Message<GenericHeader>,
    identity: &[u8; auth::IDENTITY_LEN],
) -> Message<GenericHeader> {
    message.transmute_header(|old, new: &mut GenericHeader| {
        *new = old;
        new.reserved_command[auth::IDENTITY_OFFSET..auth::IDENTITY_OFFSET + auth::IDENTITY_LEN]
            .copy_from_slice(identity);
    })
}

/// Protocol, replica wire, release and storage identity, independent of
/// executable packaging.
#[must_use]
pub fn binary_identity(release: &str, storage_format: &[u8]) -> [u8; auth::IDENTITY_LEN] {
    identity_at(
        iggy_binary_protocol::REPLICA_WIRE_REVISION,
        release,
        storage_format,
    )
}

fn identity_at(
    wire_revision: u32,
    release: &str,
    storage_format: &[u8],
) -> [u8; auth::IDENTITY_LEN] {
    let mut hasher = blake3::Hasher::new_derive_key("apache.iggy replica identity v2");
    *hasher
        .update(&iggy_binary_protocol::IGGY_PROTOCOL_VERSION.to_le_bytes())
        .update(&wire_revision.to_le_bytes())
        .update(&(release.len() as u64).to_le_bytes())
        .update(release.as_bytes())
        .update(&(storage_format.len() as u64).to_le_bytes())
        .update(storage_format)
        .finalize()
        .as_bytes()
}

#[cfg(all(test, target_os = "linux"))]
#[expect(
    unused_results,
    reason = "test code stops at the first broken assumption and ignores the results it does not assert on"
)]
mod tests {
    use super::{CompatibleRelease, binary_identity};
    use crate::replica::auth::IDENTITY_LEN;
    use server_common::tracing_capture::logged_events;
    use std::io::Write;
    use std::process::Command;
    use std::rc::Rc;
    use tracing::Level;

    const OWN: [u8; IDENTITY_LEN] = [1; IDENTITY_LEN];
    const FIRST_LISTED: [u8; IDENTITY_LEN] = [2; IDENTITY_LEN];
    const SECOND_LISTED: [u8; IDENTITY_LEN] = [3; IDENTITY_LEN];
    const UNLISTED: [u8; IDENTITY_LEN] = [4; IDENTITY_LEN];

    /// Each row names the release that the operator must see for one pair
    /// of link and hello identities, `None` when the peer runs this one.
    #[test]
    fn given_link_and_hello_identities_when_logging_other_release_should_name_the_listing_side() {
        const PEER: u8 = 3;
        const THIS_LISTS: &str = "replica runs a release that this one lists as compatible";
        const PEER_LISTS: &str = "replica runs a release that lists this one as compatible";
        let mut ctx = crate::tests::handshake_ctx(0, 3);
        ctx.binary_identity = OWN;
        ctx.compatible_releases = Rc::from([
            CompatibleRelease {
                release: "0.9.0".to_owned(),
                identity: FIRST_LISTED,
            },
            CompatibleRelease {
                release: "0.10.0".to_owned(),
                identity: SECOND_LISTED,
            },
        ]);
        let rows = [
            (
                SECOND_LISTED,
                SECOND_LISTED,
                Some((THIS_LISTS, Some("0.10.0"))),
            ),
            (OWN, UNLISTED, Some((PEER_LISTS, None))),
            (OWN, OWN, None),
        ];

        for (link_identity, hello_identity, expected) in rows {
            let events =
                logged_events(|| ctx.log_other_release(PEER, &link_identity, &hello_identity));
            let logged: Vec<_> = events
                .iter()
                .map(|event| {
                    assert_eq!(event.level, Level::INFO);
                    assert_eq!(event.field("replica"), Some("3"));
                    (
                        event.field("message").unwrap_or_default(),
                        event.field("release"),
                    )
                })
                .collect();
            assert_eq!(
                logged,
                Vec::from_iter(expected),
                "link {:?}, hello {:?}",
                link_identity[0],
                hello_identity[0]
            );
        }
    }

    #[test]
    fn given_identical_release_when_executable_bytes_differ_should_keep_peer_identity() {
        const OUTPUT_ENV: &str = "IGGY_TEST_PEER_IDENTITY_OUTPUT";
        const RELEASE: &str = "test-release";
        let identity = binary_identity(RELEASE, b"test-storage");
        if let Some(output) = std::env::var_os(OUTPUT_ENV) {
            std::fs::write(output, identity).unwrap();
            return;
        }

        let directory = tempfile::tempdir().unwrap();
        let executable = directory.path().join("identity-probe");
        let output = directory.path().join("identity");
        std::fs::copy(std::env::current_exe().unwrap(), &executable).unwrap();
        // Trailing bytes change the artifact digest without changing the ELF program.
        std::fs::OpenOptions::new()
            .append(true)
            .open(&executable)
            .unwrap()
            .write_all(b"different packaging")
            .unwrap();
        let probe = Command::new(executable)
            .args([
                "--exact",
                "replica::handshake::tests::given_identical_release_when_executable_bytes_differ_should_keep_peer_identity",
            ])
            .env(OUTPUT_ENV, &output)
            .output()
            .unwrap();
        assert!(
            probe.status.success(),
            "identity probe failed: {}",
            String::from_utf8_lossy(&probe.stderr)
        );
        assert_eq!(
            std::fs::read(output).unwrap(),
            identity,
            "packaging bytes must not make compatible replicas reject each other"
        );
    }

    #[test]
    fn given_a_listed_release_when_identifying_should_match_only_that_release_on_this_storage() {
        let listed = CompatibleRelease::new("release-1", b"storage-1");
        assert_eq!(listed.identity, binary_identity("release-1", b"storage-1"));
        assert_ne!(
            listed.identity,
            binary_identity("release-1", b"storage-2"),
            "a listed release on another storage format has another identity"
        );
        assert_ne!(
            listed.identity,
            super::identity_at(
                iggy_binary_protocol::REPLICA_WIRE_REVISION - 1,
                "release-1",
                b"storage-1"
            ),
            "a listed release on another wire revision has another identity"
        );
    }

    #[test]
    fn given_different_release_or_storage_when_identifying_peers_should_reject_mixing() {
        let identity = binary_identity("release-1", b"storage-1");
        assert_ne!(identity, binary_identity("release-2", b"storage-1"));
        assert_ne!(identity, binary_identity("release-1", b"storage-2"));
        assert_ne!(
            identity,
            super::identity_at(
                iggy_binary_protocol::REPLICA_WIRE_REVISION + 1,
                "release-1",
                b"storage-1"
            ),
            "builds that send replicas different encodings refuse each other"
        );
        assert_ne!(
            identity,
            super::identity_at(1, "release-1", b"storage-1"),
            "a revision 1 node sends single-group Commit frames"
        );
        assert_ne!(
            binary_identity("release", b"-storage"),
            binary_identity("release-", b"storage")
        );
    }
}
