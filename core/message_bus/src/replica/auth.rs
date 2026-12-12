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

//! Replica-to-replica authentication primitives.
//!
//! All crypto for the PSK + BLAKE3 keyed-MAC handshake lives here so the
//! hot transport files (`listener`, `connector`) carry no cipher logic.
//!
//! The handshake is a 3-message mutual challenge-response riding the
//! already-zeroed `reserved_command` bytes of the 256-byte `GenericHeader`.
//! Each message has its own `Command` discriminant (no Ping/Pong reuse):
//!
//! 1. `ReplicaHello`     dialer -> acceptor: `nonce_d` (no MAC; the dialer has
//!    no acceptor nonce yet);
//! 2. `ReplicaChallenge` acceptor -> dialer: a `status` byte, plus `nonce_a` +
//!    `mac_a` when the status is `Ok` (a nonzero status is a reject, no nonce/MAC);
//! 3. `ReplicaFinish`    dialer -> acceptor: `mac_d` (dialer direction).
//!
//! Each MAC is `keyed_hash(key, DOMAIN_TAG || hello_hash || binary_identity ||
//! placement || cluster_id || dialer_id || acceptor_id || nonce_d || nonce_a ||
//! mode || tls_exporter || dir)`, where `placement` is the link count and link
//! index the hello carries ([`LinkPlacement`]). `hello_hash` is the BLAKE3
//! digest of the complete `ReplicaHello` frame and `binary_identity` is the
//! identity the link runs under.
//! Binding both nonces, the ordered peer pair, and a direction byte
//! defeats replay and reflection. The MAC key is a subkey derived from
//! the configured shared secret, so the raw secret never reaches the
//! wire transcript.
//!
//! A join link appends [`JoinHello`], and a link with an end outside the
//! static roster [`DirectoryBinding`], right before `dir`, each behind its own
//! mode byte. The fields have fixed lengths, so no two kinds of transcript
//! collide, and a static link signs the bytes it always signed.
//!
//! `mode || tls_exporter` is the channel binding ([`ChannelBinding`]).
//! On a TLS link both ends derive the exporter from the session's master
//! secret, so a MAC only verifies inside the SAME TLS session: a relay
//! MITM terminating two separate TLS sessions (possible in the
//! accept-any `cluster.tls.self_signed` mode) produces two different
//! exporter values and both MACs fail. The mode byte domain-separates
//! plaintext transcripts (exporter zeroed) from TLS ones.

use crate::replica::join::JoinHello;
use blake3::Hash;
use iggy_binary_protocol::RESERVED_COMMAND_LEN;
use iggy_common::IggyError;
use ring::rand::{SecureRandom, SystemRandom};
use std::mem::size_of;
use zeroize::Zeroizing;

/// Length of each handshake nonce, in bytes.
pub const NONCE_LEN: usize = 32;
/// Length of each handshake MAC, in bytes.
pub const MAC_LEN: usize = 32;
/// Length of the TLS exporter value bound into the MAC transcript, in bytes.
pub const EXPORTER_LEN: usize = 32;
/// rustls `export_keying_material` label for the replica channel binding.
pub const EXPORTER_LABEL: &[u8] = b"iggy replica psk binding";
/// Offset of the `status` byte in a `ReplicaChallenge` frame's `reserved_command`.
///
/// Past the nonce (`[0..32]`) and MAC (`[32..64]`) regions a successful
/// challenge uses. Byte `0` is [`HandshakeStatus::Ok`]; any nonzero value is a
/// reject reason, so a zeroed (`Ok`) challenge carries `nonce_a` + `mac_a` while
/// a reject carries the reason here and leaves the nonce/MAC regions zero.
pub const STATUS_OFFSET: usize = NONCE_LEN + MAC_LEN;
/// Offset of the build identity in the `reserved_command` of a handshake
/// frame, right past the status byte.
pub const IDENTITY_OFFSET: usize = STATUS_OFFSET + 1;
/// Length of a build identity: a BLAKE3 hash of the protocol version, the
/// replica wire revision, the release and the storage format.
pub const IDENTITY_LEN: usize = 32;
/// Offset of the [`LinkPlacement`] fields in a `ReplicaHello` frame's
/// `reserved_command`, right past the build identity.
pub const PLACEMENT_OFFSET: usize = IDENTITY_OFFSET + IDENTITY_LEN;
/// Length of the [`LinkPlacement`] fields: two little-endian `u16`.
pub(crate) const PLACEMENT_LEN: usize = 2 * size_of::<u16>();
const _: () = assert!(PLACEMENT_OFFSET + PLACEMENT_LEN <= RESERVED_COMMAND_LEN);
/// Start of the heartbeat timings in the hello and the challenge.
pub const HEARTBEAT_OFFSET: usize = PLACEMENT_OFFSET + PLACEMENT_LEN;
/// Length of the heartbeat timings: five little-endian `u32`.
pub(crate) const HEARTBEAT_LEN: usize = HeartbeatTimings::FIELDS * size_of::<u32>();
const _: () = assert!(HEARTBEAT_OFFSET + HEARTBEAT_LEN <= RESERVED_COMMAND_LEN);

/// Domain separation tag mixed into every MAC transcript.
const DOMAIN_TAG: &[u8] = b"apache-iggy replica-auth v1";
/// Domain separation tag of the frames a join link carries after the finish.
const JOIN_FRAME_TAG: &[u8] = b"apache-iggy replica-join frame v1";
const JOIN_MODE: u8 = 1;
const DIRECTORY_MODE: u8 = 2;
/// Context for deriving the MAC subkey from the configured secret.
const KEY_CONTEXT: &str = "apache-iggy replica-auth v1 psk->mac-key";
/// Direction byte for a MAC produced by the dialer.
const DIR_DIALER: u8 = 1;
/// Direction byte for a MAC produced by the acceptor.
const DIR_ACCEPTOR: u8 = 2;

/// Stable domain-separation cluster id derived from the cluster name.
///
/// Byte-identical across the roster because every node shares the same
/// `cluster.name`. It is a domain-separation tag, not the security gate
/// (the PSK is).
#[must_use]
pub fn cluster_domain_id(name: &str) -> u128 {
    let digest = blake3::hash(name.as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest.as_bytes()[..16]);
    u128::from_le_bytes(bytes)
}

/// Generate a fresh CSPRNG nonce.
///
/// # Errors
///
/// Returns [`IggyError::IoError`] if the system CSPRNG fails (a catastrophic
/// condition). The caller drops the handshake: the dialer's periodic sweep
/// retries it, the acceptor fails the inbound and the peer sees EOF.
pub fn random_nonce() -> Result<[u8; NONCE_LEN], IggyError> {
    let mut nonce = [0u8; NONCE_LEN];
    SystemRandom::new()
        .fill(&mut nonce)
        .map_err(|_| IggyError::IoError("replica-auth CSPRNG failure".to_owned()))?;
    Ok(nonce)
}

/// Extract the nonce from `reserved_command[0..32]` of a handshake frame.
#[must_use]
pub fn read_nonce(reserved_command: &[u8; RESERVED_COMMAND_LEN]) -> [u8; NONCE_LEN] {
    let mut nonce = [0u8; NONCE_LEN];
    nonce.copy_from_slice(&reserved_command[..NONCE_LEN]);
    nonce
}

/// Extract the MAC from `reserved_command[32..64]` of a handshake frame.
#[must_use]
pub fn read_mac(reserved_command: &[u8; RESERVED_COMMAND_LEN]) -> [u8; MAC_LEN] {
    let mut mac = [0u8; MAC_LEN];
    mac.copy_from_slice(&reserved_command[NONCE_LEN..NONCE_LEN + MAC_LEN]);
    mac
}

/// Extract the build identity from
/// `reserved_command[IDENTITY_OFFSET..IDENTITY_OFFSET + IDENTITY_LEN]`.
#[must_use]
pub fn read_identity(reserved_command: &[u8; RESERVED_COMMAND_LEN]) -> [u8; IDENTITY_LEN] {
    let mut identity = [0; IDENTITY_LEN];
    identity.copy_from_slice(&reserved_command[IDENTITY_OFFSET..IDENTITY_OFFSET + IDENTITY_LEN]);
    identity
}

/// Whether a frame's `reserved_command` carries a handshake nonce (i.e. the
/// peer speaks the authenticated protocol) versus an all-zero legacy frame.
#[must_use]
pub fn has_nonce(reserved_command: &[u8; RESERVED_COMMAND_LEN]) -> bool {
    reserved_command[..NONCE_LEN] != [0u8; NONCE_LEN]
}

/// Placement fields of a `ReplicaHello`: the dialer's link count and the
/// index of the link the connection carries.
///
/// The acceptor refuses a hello whose link count differs from its own,
/// because the node with more links would wait for a link that never forms,
/// and a link other than the one its preamble named. Shard counts may
/// differ: each node places links on its own shards. With auth on, the
/// fields are part of the MAC transcript.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LinkPlacement {
    /// Number of links the node keeps to each peer.
    pub links: u16,
    /// Index of the link this connection carries, below `links`.
    pub link: u16,
}

impl LinkPlacement {
    /// Read the fields from `reserved_command[PLACEMENT_OFFSET..]`.
    #[must_use]
    pub fn read(reserved_command: &[u8; RESERVED_COMMAND_LEN]) -> Self {
        let field = |index: usize| {
            let at = PLACEMENT_OFFSET + index * size_of::<u16>();
            u16::from_le_bytes([reserved_command[at], reserved_command[at + 1]])
        };
        Self {
            links: field(0),
            link: field(1),
        }
    }

    /// Write the fields to `reserved_command[PLACEMENT_OFFSET..]`.
    pub fn write(self, reserved_command: &mut [u8; RESERVED_COMMAND_LEN]) {
        reserved_command[PLACEMENT_OFFSET..PLACEMENT_OFFSET + PLACEMENT_LEN]
            .copy_from_slice(&self.to_le_bytes());
    }

    fn to_le_bytes(self) -> [u8; PLACEMENT_LEN] {
        let mut bytes = [0u8; PLACEMENT_LEN];
        let (fields, _) = bytes.as_chunks_mut::<{ size_of::<u16>() }>();
        for (chunk, field) in fields.iter_mut().zip([self.links, self.link]) {
            *chunk = field.to_le_bytes();
        }
        bytes
    }
}

/// The five Commit heartbeat options of a node, in milliseconds.
///
/// Every node of a cluster must use the same values. The dialer sends its
/// values in the hello, and the acceptor sends its values in the challenge.
/// Each side refuses the link if a value differs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HeartbeatTimings {
    /// `cluster.commit_heartbeat_grid`.
    pub grid_ms: u32,
    /// `cluster.commit_busy_heartbeat_interval`.
    pub busy_interval_ms: u32,
    /// `cluster.commit_busy_heartbeat_timeout`.
    pub busy_timeout_ms: u32,
    /// `cluster.commit_idle_heartbeat_interval`.
    pub idle_interval_ms: u32,
    /// `cluster.commit_idle_heartbeat_timeout`.
    pub idle_timeout_ms: u32,
}

impl HeartbeatTimings {
    const FIELDS: usize = 5;
    const NAMES: [&'static str; Self::FIELDS] = [
        "cluster.commit_heartbeat_grid",
        "cluster.commit_busy_heartbeat_interval",
        "cluster.commit_busy_heartbeat_timeout",
        "cluster.commit_idle_heartbeat_interval",
        "cluster.commit_idle_heartbeat_timeout",
    ];

    const fn fields(self) -> [u32; Self::FIELDS] {
        [
            self.grid_ms,
            self.busy_interval_ms,
            self.busy_timeout_ms,
            self.idle_interval_ms,
            self.idle_timeout_ms,
        ]
    }

    /// Read the values from `reserved_command[HEARTBEAT_OFFSET..]`.
    #[must_use]
    pub fn read(reserved_command: &[u8; RESERVED_COMMAND_LEN]) -> Self {
        let field = |index: usize| {
            let at = HEARTBEAT_OFFSET + index * size_of::<u32>();
            let mut bytes = [0u8; size_of::<u32>()];
            bytes.copy_from_slice(&reserved_command[at..at + size_of::<u32>()]);
            u32::from_le_bytes(bytes)
        };
        Self {
            grid_ms: field(0),
            busy_interval_ms: field(1),
            busy_timeout_ms: field(2),
            idle_interval_ms: field(3),
            idle_timeout_ms: field(4),
        }
    }

    /// Write the values to `reserved_command[HEARTBEAT_OFFSET..]`.
    pub fn write(self, reserved_command: &mut [u8; RESERVED_COMMAND_LEN]) {
        for (index, value) in self.fields().into_iter().enumerate() {
            let at = HEARTBEAT_OFFSET + index * size_of::<u32>();
            reserved_command[at..at + size_of::<u32>()].copy_from_slice(&value.to_le_bytes());
        }
    }

    /// The first option whose value differs, with the value of this node and
    /// the value of the peer.
    #[must_use]
    pub fn first_mismatch(self, peer: Self) -> Option<HeartbeatMismatch> {
        self.fields()
            .into_iter()
            .zip(peer.fields())
            .zip(Self::NAMES)
            .find(|((ours, theirs), _)| ours != theirs)
            .map(|((ours_ms, peer_ms), option)| HeartbeatMismatch {
                option,
                ours_ms,
                peer_ms,
            })
    }
}

/// A heartbeat option that differs between this node and a peer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeartbeatMismatch {
    /// Config key of the option, for example `cluster.commit_heartbeat_grid`.
    pub option: &'static str,
    /// Value on this node, in milliseconds.
    pub ours_ms: u32,
    /// Value on the peer, in milliseconds.
    pub peer_ms: u32,
}

impl std::fmt::Display for HeartbeatMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} is {}ms on this node but {}ms on the peer. All nodes of a cluster must use the same value",
            self.option, self.ours_ms, self.peer_ms
        )
    }
}

/// Outcome of a replica handshake, carried as the `status` byte of a
/// `ReplicaChallenge` frame at [`STATUS_OFFSET`].
///
/// [`Self::Ok`] (byte `0`) means the challenge carries `nonce_a` + `mac_a`. A
/// nonzero reject reason is sent back only to an authenticated, still-waiting
/// dialer so the joining node learns the cause from its own logs instead of
/// seeing a bare connection close. [`Self::AuthRequired`] and
/// [`Self::MacMismatch`] are log-only labels: their peer is not reading a
/// response, so no frame is emitted for them and those bytes never reach the wire.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum HandshakeStatus {
    /// Challenge accepted; `nonce_a` + `mac_a` follow.
    Ok = 0,
    /// A handshake frame carried the wrong command for its position: a non-
    /// `ReplicaHello` first frame, or a non-`ReplicaFinish` finish frame. As a
    /// `read_status` result it also covers byte 1 and any unrecognised byte.
    UnknownCommand = 1,
    /// Frame's cluster id did not match ours.
    ClusterMismatch = 2,
    /// Peer id was out of range or not strictly lower than the acceptor's id.
    DirectionalRule = 3,
    /// Enforcement is on and the peer sent no handshake nonce (log-only).
    AuthRequired = 4,
    /// The dialer's finish MAC did not verify (log-only).
    MacMismatch = 5,
    /// Neither peer accepts the other's build identity, or the hello body ends in a partial identity.
    IncompatibleBuild = 6,
    /// The hello names a link count other than the acceptor's.
    LinkCountMismatch = 7,
    /// The hello names a peer or a link other than its placement preamble.
    PlacementMismatch = 8,
    /// A Commit heartbeat option differs between the two nodes.
    HeartbeatMismatch = 9,
    /// A join or directory link reached a node without replica auth to authenticate it.
    JoinRequiresAuth = 10,
}

impl HandshakeStatus {
    /// Stable lowercase label for structured logs.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::UnknownCommand => "unknown_command",
            Self::ClusterMismatch => "cluster_mismatch",
            Self::DirectionalRule => "directional_rule",
            Self::AuthRequired => "auth_required",
            Self::MacMismatch => "mac_mismatch",
            Self::IncompatibleBuild => "incompatible_build",
            Self::LinkCountMismatch => "link_count_mismatch",
            Self::PlacementMismatch => "placement_mismatch",
            Self::HeartbeatMismatch => "heartbeat_mismatch",
            Self::JoinRequiresAuth => "join_requires_auth",
        }
    }
}

/// Decode the `status` byte of a `ReplicaChallenge` response frame.
///
/// Total: byte `0` is [`HandshakeStatus::Ok`], `1..=10` map to their reason, and
/// any other (garbage) byte is treated as [`HandshakeStatus::UnknownCommand`] so the
/// dialer rejects rather than mistaking it for success. Discriminants must stay
/// in sync with [`HandshakeStatus`]; the `status_round_trips` test enforces it.
#[must_use]
pub const fn read_status(reserved_command: &[u8; RESERVED_COMMAND_LEN]) -> HandshakeStatus {
    match reserved_command[STATUS_OFFSET] {
        0 => HandshakeStatus::Ok,
        2 => HandshakeStatus::ClusterMismatch,
        3 => HandshakeStatus::DirectionalRule,
        4 => HandshakeStatus::AuthRequired,
        5 => HandshakeStatus::MacMismatch,
        6 => HandshakeStatus::IncompatibleBuild,
        7 => HandshakeStatus::LinkCountMismatch,
        8 => HandshakeStatus::PlacementMismatch,
        9 => HandshakeStatus::HeartbeatMismatch,
        10 => HandshakeStatus::JoinRequiresAuth,
        // 1 and every unrecognised byte: a reject the dialer must not read as Ok.
        _ => HandshakeStatus::UnknownCommand,
    }
}

/// Channel binding folded into every handshake MAC.
///
/// `Tls` carries the rustls exporter value for the session the
/// handshake frames flow over. Both ends derive it from the TLS master
/// secret (same label, empty context), so a MAC bound to it verifies
/// only inside that exact session; a relay MITM terminates two distinct
/// sessions and both directions' MACs fail. `Plaintext` contributes a
/// zeroed exporter; the mode byte keeps the two domains separate.
#[derive(Clone, Copy)]
pub enum ChannelBinding {
    /// Plaintext replica link; nothing to bind.
    Plaintext,
    /// TLS link with the session's exporter value.
    Tls([u8; EXPORTER_LEN]),
}

impl ChannelBinding {
    const fn mode(self) -> u8 {
        match self {
            Self::Plaintext => 0,
            Self::Tls(_) => 1,
        }
    }

    const fn exporter(&self) -> &[u8; EXPORTER_LEN] {
        match self {
            Self::Plaintext => &[0u8; EXPORTER_LEN],
            Self::Tls(exporter) => exporter,
        }
    }
}

/// The fields bound into a handshake MAC. Identical on both peers.
pub struct Transcript {
    /// BLAKE3 hash of the complete hello frame the dialer sent.
    pub hello_hash: Hash,
    /// The build identity the link runs under.
    pub binary_identity: [u8; IDENTITY_LEN],
    /// Link count and link index the hello announced.
    pub placement: LinkPlacement,
    /// Cluster id both ends share.
    pub cluster_id: u128,
    /// Replica id of the dialer, the lower id of a replica link;
    /// `JOIN_DIALER_ID` on a join link.
    pub dialer_id: u8,
    /// Replica id of the acceptor.
    pub acceptor_id: u8,
    /// Random nonce of the dialer, from the hello.
    pub nonce_d: [u8; NONCE_LEN],
    /// Random nonce of the acceptor, from the challenge.
    pub nonce_a: [u8; NONCE_LEN],
    /// What ties the MACs to the channel, see [`ChannelBinding`].
    pub binding: ChannelBinding,
    /// Fields that only a join link or a directory link binds.
    pub extension: Option<LinkExtension>,
}

/// Extra transcript fields of a link that is not between two roster nodes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LinkExtension {
    /// A join link: the operation and storage incarnation of the joiner.
    Join(JoinHello),
    /// A link with a directory peer: the storage incarnations of both ends.
    Directory(DirectoryBinding),
}

/// Storage incarnations authenticated by a directory link, zero for a static voter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DirectoryBinding {
    /// Storage incarnation of the dialer.
    pub dialer_incarnation: u128,
    /// Storage incarnation of the acceptor.
    pub acceptor_incarnation: u128,
}

/// Which end of a join link sent a frame that follows the finish.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinFrameSender {
    /// The node that asks to join; it dials the link.
    Joiner,
    /// The cluster member that answers; it accepts the link.
    Seed,
}

impl JoinFrameSender {
    const fn direction(self) -> u8 {
        match self {
            Self::Joiner => DIR_DIALER,
            Self::Seed => DIR_ACCEPTOR,
        }
    }
}

/// Cluster-wide replica authentication context.
///
/// Holds the derived MAC subkey (never the raw secret). Threaded as
/// `Option<ReplicaAuth>`; `None` means auth is disabled and the handshake stays
/// in legacy unauthenticated mode. `Some` means auth is enabled and enforced -
/// a peer that does not complete the handshake is rejected.
///
/// # Key rotation
///
/// A second, verify-only subkey ([`Self::with_previous_secret`]) widens
/// verification to `{current, previous}` while every MAC this node PRODUCES
/// uses the current key. That makes a rolling PSK rotation possible in two
/// coordinated rolls with no auth outage:
///
/// 1. roll every node to `shared_secret = old, previous_shared_secret = new`
///    (all nodes still sign with the old key; the new key is pre-trusted);
/// 2. roll every node to `shared_secret = new, previous_shared_secret = old`
///    (mid-roll mixes verify because each side trusts the other's signer);
/// 3. roll every node to `shared_secret = new` alone, closing the window.
#[derive(Clone)]
pub struct ReplicaAuth {
    key: Zeroizing<[u8; 32]>,
    /// Rotation acceptance window: verified against, never signed with.
    previous_key: Option<Zeroizing<[u8; 32]>>,
}

impl ReplicaAuth {
    /// Derive the MAC subkey from the configured secret material.
    #[must_use]
    pub fn new(secret_material: &[u8]) -> Self {
        Self {
            key: Zeroizing::new(blake3::derive_key(KEY_CONTEXT, secret_material)),
            previous_key: None,
        }
    }

    /// Additionally accept MACs keyed by `secret_material` (the retiring
    /// PSK) during a rotation window. Verification-only: outbound MACs
    /// always use the key from [`Self::new`]. See the type-level rotation
    /// procedure.
    #[must_use]
    pub fn with_previous_secret(mut self, secret_material: &[u8]) -> Self {
        self.previous_key = Some(Zeroizing::new(blake3::derive_key(
            KEY_CONTEXT,
            secret_material,
        )));
        self
    }

    /// MAC the acceptor sends in the `ReplicaChallenge` frame.
    #[must_use]
    pub fn acceptor_mac(&self, transcript: &Transcript) -> [u8; MAC_LEN] {
        *Self::mac(&self.key, DIR_ACCEPTOR, transcript).as_bytes()
    }

    /// MAC the dialer sends in the finish frame.
    #[must_use]
    pub fn dialer_mac(&self, transcript: &Transcript) -> [u8; MAC_LEN] {
        *Self::mac(&self.key, DIR_DIALER, transcript).as_bytes()
    }

    /// Verify the acceptor's MAC in constant time.
    #[must_use]
    pub fn verify_acceptor_mac(&self, transcript: &Transcript, received: &[u8; MAC_LEN]) -> bool {
        self.verify(received, |key| Self::mac(key, DIR_ACCEPTOR, transcript))
    }

    /// Verify the dialer's MAC in constant time.
    #[must_use]
    pub fn verify_dialer_mac(&self, transcript: &Transcript, received: &[u8; MAC_LEN]) -> bool {
        self.verify(received, |key| Self::mac(key, DIR_DIALER, transcript))
    }

    /// MAC of a frame a join link carries after the finish, sent by `sender`.
    #[must_use]
    pub fn join_frame_mac(
        &self,
        transcript: &Transcript,
        sender: JoinFrameSender,
        body: &[u8],
    ) -> [u8; MAC_LEN] {
        *Self::frame_mac(&self.key, sender.direction(), transcript, body).as_bytes()
    }

    /// Verify a join frame MAC like [`Self::verify_dialer_mac`].
    #[must_use]
    pub fn verify_join_frame_mac(
        &self,
        transcript: &Transcript,
        sender: JoinFrameSender,
        body: &[u8],
        received: &[u8; MAC_LEN],
    ) -> bool {
        self.verify(received, |key| {
            Self::frame_mac(key, sender.direction(), transcript, body)
        })
    }

    /// Accept a MAC produced under the current key or, during a rotation
    /// window, under the previous key. Each comparison is constant-time
    /// (`blake3::Hash` equality). Trying the second key only reveals WHICH
    /// cluster key signed, which any PSK holder already knows.
    fn verify(&self, received: &[u8; MAC_LEN], mac: impl Fn(&[u8; 32]) -> Hash) -> bool {
        let received = Hash::from_bytes(*received);
        if mac(&self.key) == received {
            return true;
        }
        self.previous_key
            .as_ref()
            .is_some_and(|previous_key| mac(previous_key) == received)
    }

    fn mac(key: &[u8; 32], dir: u8, transcript: &Transcript) -> Hash {
        let mut hasher = blake3::Hasher::new_keyed(key);
        absorb_transcript(hasher.update(DOMAIN_TAG), transcript);
        hasher.update(&[dir]).finalize()
    }

    fn frame_mac(key: &[u8; 32], dir: u8, transcript: &Transcript, body: &[u8]) -> Hash {
        let mut hasher = blake3::Hasher::new_keyed(key);
        absorb_transcript(hasher.update(JOIN_FRAME_TAG), transcript);
        hasher
            .update(&[dir])
            .update(&(body.len() as u64).to_le_bytes())
            .update(body)
            .finalize()
    }
}

fn absorb_transcript(hasher: &mut blake3::Hasher, transcript: &Transcript) {
    let _: &mut blake3::Hasher = hasher
        .update(transcript.hello_hash.as_bytes())
        .update(&transcript.binary_identity)
        .update(&transcript.placement.to_le_bytes())
        .update(&transcript.cluster_id.to_le_bytes())
        .update(&[transcript.dialer_id, transcript.acceptor_id])
        .update(&transcript.nonce_d)
        .update(&transcript.nonce_a)
        .update(&[transcript.binding.mode()])
        .update(transcript.binding.exporter());
    if let Some(LinkExtension::Join(join)) = transcript.extension {
        let _: &mut blake3::Hasher = hasher
            .update(&[JOIN_MODE])
            .update(&join.operation_id.to_le_bytes())
            .update(&join.storage_incarnation.to_le_bytes());
    }
    if let Some(LinkExtension::Directory(directory)) = transcript.extension {
        let _: &mut blake3::Hasher = hasher
            .update(&[DIRECTORY_MODE])
            .update(&directory.dialer_incarnation.to_le_bytes())
            .update(&directory.acceptor_incarnation.to_le_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &[u8] = b"0123456789abcdef0123456789abcdef";

    fn transcript() -> Transcript {
        Transcript {
            hello_hash: blake3::hash(b"hello"),
            binary_identity: [0x5a; IDENTITY_LEN],
            placement: LinkPlacement { links: 2, link: 1 },
            cluster_id: 0xDEAD_BEEF,
            dialer_id: 3,
            acceptor_id: 1,
            nonce_d: [0x11; NONCE_LEN],
            nonce_a: [0x22; NONCE_LEN],
            binding: ChannelBinding::Plaintext,
            extension: None,
        }
    }

    fn join_transcript(operation_id: u64, storage_incarnation: u128) -> Transcript {
        Transcript {
            extension: Some(LinkExtension::Join(JoinHello {
                operation_id,
                storage_incarnation,
            })),
            ..transcript()
        }
    }

    fn directory_transcript(dialer_incarnation: u128, acceptor_incarnation: u128) -> Transcript {
        Transcript {
            extension: Some(LinkExtension::Directory(DirectoryBinding {
                dialer_incarnation,
                acceptor_incarnation,
            })),
            ..transcript()
        }
    }

    #[test]
    fn macs_round_trip() {
        let auth = ReplicaAuth::new(SECRET);
        let t = transcript();
        assert!(auth.verify_acceptor_mac(&t, &auth.acceptor_mac(&t)));
        assert!(auth.verify_dialer_mac(&t, &auth.dialer_mac(&t)));
    }

    #[test]
    fn given_static_transcript_when_signing_should_keep_the_mac_bytes_of_earlier_releases() {
        let auth = ReplicaAuth::new(SECRET);
        let t = transcript();
        assert_eq!(
            Hash::from_bytes(auth.dialer_mac(&t)).to_hex().as_str(),
            "e4aaecb125d44807996c4064b9fff19459991a0a13a1213b7b4349ff012ab6c1",
        );
        assert_eq!(
            Hash::from_bytes(auth.acceptor_mac(&t)).to_hex().as_str(),
            "d7e37999462440ce29de044c155a9239d9d0f8a3502a0b3c8bf9ec9dae35283b",
        );
    }

    #[test]
    fn given_join_or_directory_transcript_when_verifying_should_refuse_the_mac_of_any_other() {
        const INCARNATION: u128 = 0x0123_4567_89ab_cdef;
        let auth = ReplicaAuth::new(SECRET);
        let transcripts = [
            transcript(),
            join_transcript(7, INCARNATION),
            join_transcript(8, INCARNATION),
            join_transcript(7, INCARNATION - 1),
            directory_transcript(0, INCARNATION),
            directory_transcript(0, INCARNATION - 1),
            directory_transcript(INCARNATION, 0),
        ];
        for (index, bound) in transcripts.iter().enumerate() {
            assert!(auth.verify_dialer_mac(bound, &auth.dialer_mac(bound)));
            assert!(auth.verify_acceptor_mac(bound, &auth.acceptor_mac(bound)));
            for other in &transcripts[index + 1..] {
                assert!(!auth.verify_dialer_mac(other, &auth.dialer_mac(bound)));
                assert!(!auth.verify_acceptor_mac(other, &auth.acceptor_mac(bound)));
            }
        }
    }

    #[test]
    fn given_join_frame_when_verifying_should_bind_body_sender_transcript_and_key() {
        let auth = ReplicaAuth::new(SECRET);
        let join = join_transcript(7, 0x0123_4567_89ab_cdef);
        let body = b"bind request";
        let mac = auth.join_frame_mac(&join, JoinFrameSender::Joiner, body);
        assert!(auth.verify_join_frame_mac(&join, JoinFrameSender::Joiner, body, &mac));
        assert!(!auth.verify_join_frame_mac(&join, JoinFrameSender::Seed, body, &mac));
        assert!(!auth.verify_join_frame_mac(&join, JoinFrameSender::Joiner, b"bind Request", &mac));
        let other_link = Transcript {
            nonce_a: [0x44; NONCE_LEN],
            ..join
        };
        assert!(!auth.verify_join_frame_mac(&other_link, JoinFrameSender::Joiner, body, &mac));
        let stranger = ReplicaAuth::new(NEW_SECRET);
        assert!(
            !stranger.verify_join_frame_mac(&join, JoinFrameSender::Joiner, body, &mac),
            "a listener without the cluster secret cannot forge a frame"
        );
        assert_ne!(
            mac,
            auth.dialer_mac(&join),
            "a frame MAC never doubles as the finish MAC"
        );
        let window = ReplicaAuth::new(NEW_SECRET).with_previous_secret(SECRET);
        assert!(window.verify_join_frame_mac(&join, JoinFrameSender::Joiner, body, &mac));
    }

    #[test]
    fn wrong_key_is_rejected() {
        let signer = ReplicaAuth::new(SECRET);
        let attacker = ReplicaAuth::new(b"ffffffffffffffffffffffffffffffff");
        let t = transcript();
        assert!(!attacker.verify_dialer_mac(&t, &signer.dialer_mac(&t)));
    }

    const NEW_SECRET: &[u8] = b"fedcba9876543210fedcba9876543210";

    #[test]
    fn rotation_window_accepts_both_keys_in_both_directions() {
        // Mid-roll shape: the peer signs with either the retiring or the new
        // PSK; a node carrying the window must verify both, in both handshake
        // directions.
        let old_signer = ReplicaAuth::new(SECRET);
        let new_signer = ReplicaAuth::new(NEW_SECRET);
        let window = ReplicaAuth::new(NEW_SECRET).with_previous_secret(SECRET);
        let t = transcript();
        assert!(window.verify_dialer_mac(&t, &old_signer.dialer_mac(&t)));
        assert!(window.verify_dialer_mac(&t, &new_signer.dialer_mac(&t)));
        assert!(window.verify_acceptor_mac(&t, &old_signer.acceptor_mac(&t)));
        assert!(window.verify_acceptor_mac(&t, &new_signer.acceptor_mac(&t)));
    }

    #[test]
    fn rotation_window_signs_with_current_key_only() {
        // The previous key must never sign: a window node's MAC verifies
        // under the current key alone, not under the retiring one.
        let window = ReplicaAuth::new(NEW_SECRET).with_previous_secret(SECRET);
        let old_only = ReplicaAuth::new(SECRET);
        let new_only = ReplicaAuth::new(NEW_SECRET);
        let t = transcript();
        let mac = window.dialer_mac(&t);
        assert!(new_only.verify_dialer_mac(&t, &mac));
        assert!(!old_only.verify_dialer_mac(&t, &mac));
    }

    #[test]
    fn closed_window_rejects_the_retired_key() {
        // Step 3 of the rotation: dropping previous_shared_secret must stop
        // accepting MACs keyed by the retired PSK.
        let old_signer = ReplicaAuth::new(SECRET);
        let closed = ReplicaAuth::new(NEW_SECRET);
        let t = transcript();
        assert!(!closed.verify_dialer_mac(&t, &old_signer.dialer_mac(&t)));
        assert!(!closed.verify_acceptor_mac(&t, &old_signer.acceptor_mac(&t)));
    }

    #[test]
    fn rotation_window_still_rejects_a_third_key() {
        // The window widens acceptance to exactly {current, previous}; any
        // other key keeps failing.
        let window = ReplicaAuth::new(NEW_SECRET).with_previous_secret(SECRET);
        let attacker = ReplicaAuth::new(b"ffffffffffffffffffffffffffffffff");
        let t = transcript();
        assert!(!window.verify_dialer_mac(&t, &attacker.dialer_mac(&t)));
    }

    #[test]
    fn direction_is_not_reflectable() {
        // The acceptor's MAC must not validate as a dialer MAC (reflection).
        let auth = ReplicaAuth::new(SECRET);
        let t = transcript();
        assert!(!auth.verify_dialer_mac(&t, &auth.acceptor_mac(&t)));
        assert!(!auth.verify_acceptor_mac(&t, &auth.dialer_mac(&t)));
    }

    #[test]
    fn changed_hello_is_rejected_in_both_directions() {
        let auth = ReplicaAuth::new(SECRET);
        let original = transcript();
        let changed = Transcript {
            hello_hash: blake3::hash(b"another hello"),
            ..transcript()
        };
        assert!(!auth.verify_dialer_mac(&changed, &auth.dialer_mac(&original)));
        assert!(!auth.verify_acceptor_mac(&changed, &auth.acceptor_mac(&original)));
    }

    #[test]
    fn changed_binary_identity_is_rejected_in_both_directions() {
        let auth = ReplicaAuth::new(SECRET);
        let original = transcript();
        let changed = Transcript {
            binary_identity: [0x33; IDENTITY_LEN],
            ..transcript()
        };
        assert!(!auth.verify_dialer_mac(&changed, &auth.dialer_mac(&original)));
        assert!(!auth.verify_acceptor_mac(&changed, &auth.acceptor_mac(&original)));
    }

    #[test]
    fn changed_placement_is_rejected_in_both_directions() {
        let auth = ReplicaAuth::new(SECRET);
        let original = transcript();
        for placement in [
            LinkPlacement {
                links: 4,
                ..original.placement
            },
            LinkPlacement {
                link: 0,
                ..original.placement
            },
        ] {
            let changed = Transcript {
                placement,
                ..transcript()
            };
            assert!(!auth.verify_dialer_mac(&changed, &auth.dialer_mac(&original)));
            assert!(!auth.verify_acceptor_mac(&changed, &auth.acceptor_mac(&original)));
        }
    }

    #[test]
    fn placement_round_trips_through_the_hello_tail() {
        let placement = LinkPlacement {
            links: 0x0102,
            link: 0x0304,
        };
        let mut reserved = [0u8; RESERVED_COMMAND_LEN];
        placement.write(&mut reserved);
        assert_eq!(LinkPlacement::read(&reserved), placement);
        assert_eq!(
            reserved[PLACEMENT_OFFSET..PLACEMENT_OFFSET + PLACEMENT_LEN],
            [0x02, 0x01, 0x04, 0x03]
        );
        assert!(
            reserved[IDENTITY_OFFSET..PLACEMENT_OFFSET]
                .iter()
                .all(|&byte| byte == 0),
            "the placement must not overlap the build identity"
        );
    }

    #[test]
    fn changed_nonce_is_rejected() {
        // A captured MAC cannot be replayed against a fresh nonce.
        let auth = ReplicaAuth::new(SECRET);
        let t = transcript();
        let mac = auth.dialer_mac(&t);
        let replayed = Transcript {
            nonce_a: [0x33; NONCE_LEN],
            ..transcript()
        };
        assert!(!auth.verify_dialer_mac(&replayed, &mac));
    }

    #[test]
    fn swapped_peer_pair_is_rejected() {
        let auth = ReplicaAuth::new(SECRET);
        let t = transcript();
        let mac = auth.dialer_mac(&t);
        let swapped = Transcript {
            dialer_id: t.acceptor_id,
            acceptor_id: t.dialer_id,
            ..transcript()
        };
        assert!(!auth.verify_dialer_mac(&swapped, &mac));
    }

    #[test]
    fn different_tls_sessions_are_rejected() {
        // The MITM-relay defence: a MAC bound to one TLS session's
        // exporter must not verify against another session's exporter.
        let auth = ReplicaAuth::new(SECRET);
        let session_a = Transcript {
            binding: ChannelBinding::Tls([0xAA; EXPORTER_LEN]),
            ..transcript()
        };
        let session_b = Transcript {
            binding: ChannelBinding::Tls([0xBB; EXPORTER_LEN]),
            ..transcript()
        };
        let mac = auth.dialer_mac(&session_a);
        assert!(auth.verify_dialer_mac(&session_a, &mac));
        assert!(!auth.verify_dialer_mac(&session_b, &mac));
    }

    #[test]
    fn zeroed_exporter_does_not_alias_plaintext() {
        // Mode byte domain separation: a TLS transcript whose exporter is
        // all zeroes must still differ from the plaintext transcript.
        let auth = ReplicaAuth::new(SECRET);
        let plaintext = transcript();
        let tls_zeroed = Transcript {
            binding: ChannelBinding::Tls([0u8; EXPORTER_LEN]),
            ..transcript()
        };
        let mac = auth.dialer_mac(&plaintext);
        assert!(!auth.verify_dialer_mac(&tls_zeroed, &mac));
    }

    #[test]
    fn cluster_domain_id_is_stable_and_distinct() {
        assert_eq!(
            cluster_domain_id("iggy-cluster"),
            cluster_domain_id("iggy-cluster")
        );
        assert_ne!(
            cluster_domain_id("iggy-cluster"),
            cluster_domain_id("other")
        );
    }

    #[test]
    fn random_nonces_differ() {
        assert_ne!(random_nonce().unwrap(), random_nonce().unwrap());
    }

    #[test]
    fn given_heartbeat_timings_when_written_should_lay_out_five_little_endian_words() {
        let timings = HeartbeatTimings {
            grid_ms: 0x0102_0304,
            busy_interval_ms: 0x1112_1314,
            busy_timeout_ms: 0x2122_2324,
            idle_interval_ms: 0x3132_3334,
            idle_timeout_ms: 0x4142_4344,
        };
        let mut reserved = [0u8; RESERVED_COMMAND_LEN];
        timings.write(&mut reserved);
        assert_eq!(
            reserved[HEARTBEAT_OFFSET..HEARTBEAT_OFFSET + HEARTBEAT_LEN],
            [
                0x04, 0x03, 0x02, 0x01, 0x14, 0x13, 0x12, 0x11, 0x24, 0x23, 0x22, 0x21, 0x34, 0x33,
                0x32, 0x31, 0x44, 0x43, 0x42, 0x41,
            ]
        );
        assert!(
            reserved[..HEARTBEAT_OFFSET]
                .iter()
                .chain(&reserved[HEARTBEAT_OFFSET + HEARTBEAT_LEN..])
                .all(|&byte| byte == 0),
            "the timings must not overlap any other field"
        );
        assert_eq!(HeartbeatTimings::read(&reserved), timings);
    }

    #[test]
    fn given_each_status_when_labeled_should_use_its_stable_name() {
        for (status, label) in [
            (HandshakeStatus::Ok, "ok"),
            (HandshakeStatus::UnknownCommand, "unknown_command"),
            (HandshakeStatus::ClusterMismatch, "cluster_mismatch"),
            (HandshakeStatus::DirectionalRule, "directional_rule"),
            (HandshakeStatus::AuthRequired, "auth_required"),
            (HandshakeStatus::MacMismatch, "mac_mismatch"),
            (HandshakeStatus::IncompatibleBuild, "incompatible_build"),
            (HandshakeStatus::LinkCountMismatch, "link_count_mismatch"),
            (HandshakeStatus::PlacementMismatch, "placement_mismatch"),
            (HandshakeStatus::HeartbeatMismatch, "heartbeat_mismatch"),
            (HandshakeStatus::JoinRequiresAuth, "join_requires_auth"),
        ] {
            assert_eq!(status.as_str(), label);
        }
    }

    #[test]
    fn status_round_trips() {
        const ALL: [HandshakeStatus; 11] = [
            HandshakeStatus::Ok,
            HandshakeStatus::UnknownCommand,
            HandshakeStatus::ClusterMismatch,
            HandshakeStatus::DirectionalRule,
            HandshakeStatus::AuthRequired,
            HandshakeStatus::MacMismatch,
            HandshakeStatus::IncompatibleBuild,
            HandshakeStatus::LinkCountMismatch,
            HandshakeStatus::PlacementMismatch,
            HandshakeStatus::HeartbeatMismatch,
            HandshakeStatus::JoinRequiresAuth,
        ];
        for status in ALL {
            let mut reserved = [0u8; RESERVED_COMMAND_LEN];
            // Mirror the on-wire write path (build_challenge_message reject).
            reserved[STATUS_OFFSET] = status as u8;
            assert_eq!(read_status(&reserved), status);
        }
    }

    #[test]
    fn ok_status_reads_ok() {
        // nonce[0..32] + mac[32..64] filled, the status byte stays zero.
        let mut reserved = [0u8; RESERVED_COMMAND_LEN];
        reserved[..NONCE_LEN].fill(0xAB);
        reserved[NONCE_LEN..NONCE_LEN + MAC_LEN].fill(0xCD);
        assert_eq!(read_status(&reserved), HandshakeStatus::Ok);
    }

    #[test]
    fn unknown_status_byte_reads_reject() {
        // A garbage status byte must NOT read as Ok (else the dialer would parse
        // a bogus MAC). It collapses to a reject.
        let mut reserved = [0u8; RESERVED_COMMAND_LEN];
        reserved[STATUS_OFFSET] = 200;
        assert_ne!(read_status(&reserved), HandshakeStatus::Ok);
    }
}
