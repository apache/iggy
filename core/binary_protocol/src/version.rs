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

//! Binary protocol versioning.
//!
//! The wire version is an explicit packed semver, maintained manually for
//! stable Iggy releases and independent of server and SDK package versions.
//! It is exchanged during the login/register
//! handshake: clients send [`ClientVersionInfo`] as the body prefix of both
//! login-register request shapes, the server gates on
//! [`is_protocol_compatible`] before touching credentials and advertises
//! its own version in the response. Incompatible clients are rejected with
//! an `EvictionReason::IncompatibleProtocol` frame carrying the accepted
//! range.
//!
//! # Wire spec (language-neutral)
//!
//! Reference for SDKs that do not consume this crate. All integers are
//! little-endian on the wire.
//!
//! ## Packed protocol version
//!
//! A semver `major.minor.patch` packs into one `u32`, 10 bits per
//! component (each must be < 1024):
//!
//! ```text
//! bit  31      reserved (zero)
//! bit  30      ROUTES_BY_EPOCH, client to server only
//! bits 29..20  major
//! bits 19..10  minor
//! bits  9..0   patch
//! value = major << 20 | minor << 10 | patch
//! ```
//!
//! Integer order equals semver order. Every component participates in the
//! compatibility check; a patch increment does not imply wire compatibility.
//!
//! A client sets bit 30 in the version it sends at login and at `BindSession`
//! when it reads partition routes with their configuration epoch through
//! `GetPartitionEpochRoute` (110). The gate ignores the bit, and the server
//! records it for the connection. A partition whose voter set moved, or is
//! moving, answers `EpochRoutesRequired` (98) to every partition request of a
//! connection without it and to every `GetPartitionRoute` (105). A partition
//! that never moved serves every client as before. A server never sets the bit.
//!
//! ## `ClientVersionInfo` body prefix
//!
//! ```text
//! [protocol_version: u32]
//! [sdk_name_len: u8][sdk_name: UTF-8, 1-255 bytes]
//! [sdk_version_len: u8][sdk_version: UTF-8, 1-255 bytes]
//! ```
//!
//! ## Request framing
//!
//! `ClientVersionInfo` is the leading bytes of the login-register request
//! *body*, which itself rides inside a 256-byte VSR `RequestHeader` (see
//! `consensus::header`): `command` = `Command::Request`, `operation` =
//! `Operation::Register`, client id in `RequestHeader.client`. The client
//! sends no group; the server derives it. A foreign SDK emits that header,
//! then the body starting with this prefix, to reach the gate.
//!
//! ## Login gate
//!
//! The server accepts a client when its packed version is in the inclusive
//! range `IGGY_PROTOCOL_VERSION_MIN..=IGGY_PROTOCOL_VERSION`, including patch.
//! Set both bounds manually for each stable release. Keep them equal unless
//! every released protocol in a wider range is deliberately supported.
//!
//! Compatibility is defined between stable releases. Intermediate development
//! and edge builds may share a protocol number while their layouts change;
//! they require matching client and server builds. Such changes do not require
//! a protocol bump for each commit.
//!
//! ## Rejection frame
//!
//! An incompatible login is answered with a header-only 256-byte
//! `Eviction` frame (`EvictionHeader` in `consensus::header`): `reason`
//! at byte 255 is `IncompatibleProtocol` (14), and the accepted window
//! sits at fixed offsets: `server_protocol_version` (max) at byte 144,
//! `server_protocol_version_min` at byte 148, both packed `u32`.
//!
//! A login body without a decodable `ClientVersionInfo` prefix is
//! rejected with reason `MalformedLogin` (15) instead; the window bytes
//! are zero.

use crate::WireError;
use crate::codec::{WireDecode, WireEncode, read_u32_le};
use crate::primitives::identifier::WireName;
use bytes::{BufMut, BytesMut};

/// Bits per packed semver component (each must be < 1024).
const COMPONENT_BITS: u32 = 10;

/// Set by a client in the packed version it sends when it reads partition
/// routes with their configuration epoch. See the module docs.
pub const ROUTES_BY_EPOCH: u32 = 1 << 30;
const COMPONENT_MAX: u32 = (1 << COMPONENT_BITS) - 1;
const PATCH_MASK: u32 = COMPONENT_MAX;

/// Current development protocol version, independent of package versions.
///
/// Version 0.11.1 requires the session-binding secret in login requests.
/// Version 0.12.0 replaces the per-resource update commands with the generic
/// `UpdateResource` patch, drops the message expiry, compression and size cap
/// fields from the topic header (50 to 33 fixed bytes, the values live in the
/// option blocks), adds derived option blocks to stream and user responses and
/// a flags byte to each `DescribeOptions` descriptor.
/// Version 0.12.1 replaces `WaitForMessages` (107) with `FetchMessages` (109).
/// Version 0.12.2 gives each `GetTopic` partition its `members` and
/// `in_sync_members` node lists, so a partition record is no longer 64 bytes.
/// Version 0.12.3 adds a required page block to `GetStreams`, `GetTopics`,
/// `GetConsumerGroups` and `GetUsers`, answers each of them with one page, and
/// adds `GetPartitions` (404).
/// Version 0.12.4 adds epoch-aware routes and placement operation status.
/// Version 0.12.5 adds release activation operation status.
/// Version 0.12.6 adds `ManageCluster` actions 19 through 25, migration status, the
/// `AttestMigration` command (703) and the `ImportPartition` command (704).
/// Finalize this number and the minimum during stable release preparation.
/// Released servers using protocol 0.11.0 accept every 0.11.x patch, so an
/// incompatible release needs a new minor version for those servers to reject it.
/// Version 0.12.7 carries signed preparation, expiry and producer history.
/// Version 0.12.8 carries the link generation in `owner_generation` of a
/// `StoreConsumerOffset` of an external group, with the full revision of the
/// shadow partition after the body, and adds `GetPartitionEnd` (406), which
/// only a peer cluster's link sends. A `CreateConsumerGroup`
/// (602) of a link group may end with the revision of its topic. An earlier
/// server would commit it unchecked, so a link sends it only to a node
/// bound at 0.12.8 or later.
pub const IGGY_PROTOCOL_VERSION: u32 = LINK_GENERATION_PROTOCOL;
/// First client protocol with signed preparation and per-replica range checks.
pub const SUPERVISED_MIGRATION_PROTOCOL: u32 = pack_protocol_version(0, 12, 7);

/// First client protocol that reads the link generation of a store.
///
/// A `StoreConsumerOffset` of an external group may name a link generation in
/// `owner_generation` and end with the revision of the shadow partition. An
/// earlier server refuses such a store unless the field is zero, and ignores
/// what follows the body.
pub const LINK_GENERATION_PROTOCOL: u32 = pack_protocol_version(0, 12, 8);

/// First client protocol that can represent placement operation status.
pub const PLACEMENT_STATUS_PROTOCOL: u32 = pack_protocol_version(0, 12, 4);

/// First client protocol that can represent release activation status.
pub const RELEASE_ACTIVATION_PROTOCOL: u32 = pack_protocol_version(0, 12, 5);

/// First client protocol that can represent migration operation status.
pub const MIGRATION_PROTOCOL: u32 = pack_protocol_version(0, 12, 6);

/// Revision of what replicas send each other, which clients never see.
///
/// Bump this revision when replicas can no longer read each other's frames or state transfer artifacts, including metadata snapshots, client tables, state manifests and partition transfers. The same rule applies to incompatible changes to the HTTP relay between nodes or configuration defaults required for interoperability. If a shared setting supports both releases, pin it on every node before upgrading the first binary and switch to the new default only after the last node rejoins. For a metadata journal capacity increase, raise the backups first and the metadata primary last.
///
/// Revision 1 adds partition member lists, partition status bodies on metadata probes and
/// replies, retirement debt on session finalization and the paid-through mark
/// on session retirement. Revision 2 batches `Commit` and `CommitReply`
/// frames, one entry per group. Revision 3 retires ended sessions in batches:
/// retirement reports and session finalization carry a walk watermark instead
/// of one session and a namespace revision. Revision 4 binds sessions to the
/// credential that opened them: `Register` carries an access revision and a
/// token id, a password change carries the revision it verified, and the client
/// table transfer carries each session's token. Revision 5 lets a `ReplicaHello`
/// carry, as its body, the identities of the releases its sender lists as
/// compatible. An earlier build ignores that body, so it must never match a
/// listed identity. Revision 6 adds a `ShadowTopic` kind that sets the read
/// cache options of a shadow topic, lets an update of a geo topic set
/// `read_cache_size` and `read_ahead`, refuses at commit a topic update that
/// leaves that pair invalid, stores persisted durability for the consumer
/// offsets of geo and shadow topics, and sends in a partition state transfer
/// every segment of the stored front as its chain record alone, even while
/// its `.log` is still on the sender's disk. An earlier build cannot decode
/// the new kind, and it reaches other verdicts and stores other options for
/// the same metadata operations. Revision 7 adds the replicated
/// `RollSegment` operation, which an earlier build cannot decode or dispatch.
/// Revision 8 adds the metadata operations
/// `ManageClusterResolved` (77) and `BindClusterNode` (78) and writes the
/// cluster admission records into the metadata snapshot, format 22. Join links use preamble
/// version 2. Admitted nodes use `DirectoryBinding` and handshake status 10 (`JoinRequiresAuth`). It adds
/// the storage recovery probe and reply, `PrepareProgress` kinds 2 and 3, and
/// sets bit 1 of the `DoViewChange` flags, `FLAG_LOG_SCANNED`, on every vote
/// built from a journal. Every `DoViewChange` and recovery frame carries its
/// sender's per-boot incarnation at bytes 160 and 192, and a recovery reply
/// flags a copy this disk never built, a copy possibly lost on an earlier disk,
/// and a sender that cannot serve its history yet. A receiver counts a
/// `DoViewChange` only from the incarnation it registered for the sender.
/// Its bits 2 and 3 distinguish the two kinds of missing copies. A
/// `CommitReply` entry flags at byte 29 a sender in storage recovery and one
/// that voted in a higher view and so acknowledges nothing in its own. Bit 2 marks a
/// departing voter that still answers heartbeats but cannot accept handoff. An
/// earlier build cannot decode these operations, read the snapshot or accept
/// the recovery kinds, and it rejects such a vote. Revision 9 adds the
/// `ShadowTopic` kind that adds partitions to a shadow topic, lets a geo
/// topic take new partitions under its policy `grow_only`, and gives the
/// partitions added to a geo or shadow topic the topic's created revision.
/// An earlier build cannot decode the new kind, refuses the growth of a geo
/// topic and stamps those partitions with another revision. Revision 10 raises
/// the metadata snapshot to format 23, whose streams section can list segment
/// files, and a state transfer ships each listed file as an artifact of kind 5.
/// An earlier build reads no such snapshot and no such artifact. Revision 10
/// still reads a snapshot of format 21 or 22.
/// Revision 12 binds each replica header to a configuration epoch at bytes 120 to 128.
/// `Commit` and `CommitReply` entries carry their own epoch and occupy 48 and 40 bytes.
/// The prepare identity excludes the epoch so transferred history keeps its checksums.
/// Snapshot format 24 records disk bindings, group membership and transitions. Operation 79
/// reports progress. Partition status entries occupy 68 bytes with the epoch at bytes 16 to 24.
/// HTTP relay requests and redirections also identify the configuration epoch.
/// Revision 12 writes snapshot format 24 and still reads formats 21 through 24.
/// Revision 11 was reserved for the `geo_link` change, which landed after 12 as
/// revision 13, so no build uses 11. Revision 13 adds the `geo_link`
/// mode of a geo topic: the adoption of a shadow topic carries mode code 2,
/// the metadata snapshot and the options of a topic name `geo_link`, and a
/// `geo_link` topic and its shadow store `tiered_storage` and persisted
/// durability as derived options. A `SendMessages` prepare of a linked shadow
/// partition carries node-internal batch flags: its batch keeps the offsets
/// and timestamps of the cluster it was pulled from, a batch after a gap
/// holds the offset where the gap starts at bytes 72..80, and the batch
/// checksum covers both. The partitions added to a `geo_link` topic or its
/// shadow take the topic's created revision. The `ShadowTopic` kind 12 moves
/// the shadow streams of a peer to the cluster that took back the peer's
/// store in an origin recovery, and a partition that such a recovery restores
/// from a `geo_link` topic installs a plan of its stored segments and of the
/// tail a linked peer held. Revision 13 also raises the metadata snapshot to
/// format 25, which records the clusters an origin recovery took over. An
/// earlier build cannot decode the mode or kind 12, refuses the flags, stamps
/// such a batch with offsets of its own, gives those partitions another
/// revision, and reads no such plan and no such snapshot. Revision 13 also
/// admits the `geo_tiered` mode and lets an `UpdateTopicResolved` switch a
/// geo topic between `geo` and `geo_tiered`, so a partition of a geo topic
/// holds segments of placed batches and segments of whole batches side by
/// side, and a state transfer ships each segment in its own shape. The
/// `ShadowTopic` kind 13 makes a shadow topic follow its peer's switch
/// between the two. An earlier build refuses the switch at apply, cannot
/// decode kind 13, and reads every transferred segment in the shape of its
/// partition's mode. The partition manifest that the peer manifests of a
/// snapshot and a recovery plan embed carries the cluster and the view of
/// the primary that wrote it after its publication time, which an earlier
/// build cannot decode.
/// Revision 14 adds activation transition kinds 25 through 28, replica command 37 for authenticated readiness, and partition command kind 12 for machine 6. Activated metadata uses snapshot format 26 and activated partitions use checkpoint format 10. Revisions 13 and 14 refuse links in both directions.
///
/// Revision 15 adds DNS endpoints to join requests, answers and voter records.
/// Reconfigured voters also carry released slots. Revision 14 cannot read them.
/// It rejects DNS hosts when applying an `AdmitNode` prepare or restoring
/// an admission from a format 26 metadata snapshot.
/// Applying an admission stores a canonical IP or lowercase hostname in `ip`.
///
/// Revision 16 adds transition kind 29 for a source release that checks the bound admission before the static disk at epoch zero. Kind 4 keeps the original disk lookup on replay. The primary excludes conflicting promotions and departures at admission and defers settlement while the leaving node is being promoted.
///
/// Revision 17 records the initial segment count in `CreateTopicWithAssignments`
/// so journal replay reproduces the original reply. Older entries omit the count
/// and replay with zero. Older builds reject the new section as an empty member list.
///
/// Revision 18 separates partition copy health from handoff eligibility.
/// Earlier replicas reject bit 3 of the `CommitReply` entry flags.
///
/// Revision 19 runs migration actions 19 through 25, including `ImportCatalog`,
/// and serves `AttestMigration` (703) and `ImportPartition` (704). Revision 18
/// builds with client protocol 0.12.6 can decode these client requests but
/// cannot apply the replica transitions 30 through 32 or the new partition commands.
/// Machine 7 seals and unseals with commands 13 and 14. Machine 8 fences imports
/// with command 15. Imported logs accept linked batches before the fence and
/// client batches afterwards. Partition checkpoints preserve both machines.
/// Migration records require metadata snapshot format 27. Revisions 18 and
/// 19 refuse replica links in both directions.
///
/// Revision 20 adds move abandonment, deadline aborts, producer state in import fences
/// and signed preparation. Metadata formats 28 through 30 and partition formats
/// 11 and 12 carry the corresponding recovery state.
///
/// Revision 21 counts a partition learner as staged only once the learner
/// confirms its durable applied prefix in a `PrepareProgress` of kind 1 with
/// `replica = 255`. An earlier learner never sends that frame, so a move to one
/// would stay in staging, and an earlier source drops it. A
/// `ReplaceWaivedTarget` step is refused at four moves in flight even when the
/// move it replaces is one of them, which an earlier build applies.
///
/// Revision 22 adds transition kind 35, which releases the donors of an abandoned
/// move whose partition is gone, and kind 36, which drops a closed metadata voter
/// change from a full history. Kind 37 records a disk that its slot released for
/// good, and kind 38 drops a store duty release that a cancelled evacuation left
/// behind. The metadata primary proposes all four, and older operations replay
/// with their original results. The recorded disks extend the metadata snapshot
/// under format 31 only once there is one. A member of the directory can ask a
/// seed for the current voters with a join request of operation 0, and a seed
/// refuses a released disk with code 9. A learner that restarted on its disk sets bit 126
/// of the nonce in its answer to a voter readiness probe, which a revision 21
/// primary discards. Revisions 21 and 22 refuse replica links in both directions.
///
/// Revision 23 sets bit 7 on the kind byte of `ShadowTopic` follow operations
/// (`CreateStream`, `RenameStream`, `AdoptTopic`, `DetachTopic`,
/// `FollowSuccessor`, `ProveTopics` and `FollowProvenSuccessor`) so they are
/// refused once their origin is retired. Legacy journal entries without bit 7
/// replay under the original rules so replicas with different checkpoints
/// converge to the same state. Earlier builds reject the flagged kinds and
/// apply unflagged operations after retirement.
///
/// Revision 24 adds partition transfer offsets artifact version 13. An offer
/// can carry a reserved append position separately from its committed frontier.
/// Learner-only `PrepareProgress` kinds prove that position before a singleton cut.
///
/// Revision 25 binds a reserved append position to its preceding sealed segment
/// in partition offsets artifact version 14 and in the learner's cut proof.
///
/// Revision 26 branches from revision 23. It distinguishes a sealed first
/// offset from an empty partition in a segment delete reply and in the
/// replicated truncate. Unmarked entries replay with the original zero-watermark
/// rules.
///
/// In 0.10.1-edge.16, revision 27 adds offsets artifact version 15 for
/// verified gaps between populated partition segments. One revision 28 build
/// adds revision 26's first-offset truncate to that format. Another adds
/// transfer-only artifact version 16 for an empty non-tiered singleton, with
/// or without an append reservation. Its record binds the last expired offset
/// to the partition group and creation revision. Revision 29 combines the
/// first-offset truncate, populated gap proofs and local expiry transfer.
///
/// In 0.10.1-edge.17, revision 27 branches from revision 26 and includes the
/// batch in the identity of a `SendMessages` prepare. The seal binds the header
/// and the stored message checksums of a whole batch. It retains source stamps
/// on imports and excludes fields the primary stamps on local sends. Older
/// message prepares have a zero body seal. Builds from the edge.16 line cannot
/// replay the new sealed entries.
///
/// In 0.10.1-edge.17, revision 28 marks `NOTE_GEO_POSITIONS` and `ADOPT_GEO_POSITIONS` with bit 15 of the row count. Bit 14 on adoptions reserves active entries for returning local readers even when the forgotten list is full. New notes preserve peer resets on first bind and support `GeoNote::Forget`. New adoptions refuse new holders at capacity. Replicas prefix offset prepares with `0xff` so only new stores clear stale bases and only new deletes reset adopted positions at commit. Unmarked operations replay under their original rules.
///
/// Forgotten records use `GeoPositions` snapshot version 3, `IGGYPOS3` objects and `GetGeoPositions` kinds 3 and 4. Origin recovery plans with positions use `IGGYRPL2`.
///
/// Revision 30 combines edge.17's sealed prepares with edge.16 revision 29's
/// truncate and partition transfer formats.
///
/// Revision 31 adds partition offsets artifact version 17 for recorded local
/// expiry with a nonzero first offset.
///
/// Revision 32 combines the edge.17 revision 28 geo position changes with
/// revision 31's sealed prepares, truncation and expiry transfer formats.
///
/// Revision 33 branches from revision 32. It adds partition command kind 17 for
/// machine 9, which commits how far a `geo_link` partition that a peer holds
/// may remove segments. The machine's trim point is part of the partition's
/// state machine snapshot, so checkpoints and state transfers carry it. Revision 33 also keeps the
/// link generation that a `StoreConsumerOffset` of an external group names
/// in `owner_generation`, with the full revision after the body. A partition
/// refuses a store that names a lower generation than the one that stored
/// the offset, ordered by the revision and then the view, and an apply
/// leaves such a store without effect. The offset file of such a group holds
/// the revision and the view after the offset record, and partition offsets
/// artifact version 18 carries both in a checkpoint or a state transfer, with
/// the append reservation of versions 13 and 14 when an offer has one.
/// Versions 15, 16 and 17 may wrap version 18. Earlier revisions cannot apply kind 17,
/// refuse a snapshot that holds machine 9, refuse a store that names a
/// generation, apply one without the check and read no version 18. An
/// offset of `u64::MAX` that a peer's link group stores holds every offset
/// of the partition, which earlier revisions take for a hold of nothing.
/// A `CreateConsumerGroup` that names a topic revision commits
/// `HistoryUnavailable` on a topic of another incarnation, where a server
/// before client protocol 0.12.8 creates the group. Revisions 32 and 33
/// refuse replica links in both directions.
///
/// Revision 34 branches from revision 33. It lets a `FOLLOW_PEER_MANIFEST`
/// command (kind 7) of a shadow partition name the cluster that wrote the
/// peer manifest it leads to, in flag bit 3 and 16 bytes after its header,
/// and drop segments from the end of the committed manifest, in flag bit 4,
/// once an origin recovery retired that writer. The committed peer manifest
/// in the partition snapshot then names that writer, in the `IGGYMAN2`
/// layout it already had. After such a drop, and until a later manifest
/// reaches the end that the committed manifest had before it, the peer
/// manifest machine's state in partition checkpoints and state transfers
/// leads the manifest with `IGGYPMR1` and that end as a little-endian u64.
/// An earlier build refuses both flags and that state, so its copy of a
/// shadow partition would stop at the first such command while the others
/// go on. Revisions 33 and 34 refuse replica links in both directions.
///
/// Revision 35 branches from revision 34. It adds transition kind 39,
/// `RetentionStart`, by which a voter tells the metadata primary the first
/// offset it still retains after local retention trimmed its prefix. The
/// metadata primary raises the partition's deletion floor to the offset below
/// the lowest start every voter reports, so a source that retention trimmed
/// equally on all voters covers its promised range. A start at or below the
/// first offset that the committed floor keeps retracts the voter's report,
/// which a voter sends when its first retained offset fell back, as after a
/// state transfer installed earlier segments. An earlier build cannot decode
/// the report. It carries no snapshot state, so metadata and partition
/// transfer formats are unchanged. Revisions 34 and 35 refuse replica links in
/// both directions. Revision 35 also adds `ManageCluster` action kind 28,
/// `BeginUntrimmedMigration`, which the metadata primary commits for a new
/// `BeginMigration`. It refuses to begin an export whose catalog holds a topic
/// with a finite message expiry or size limit, which an earlier build freezes.
/// A `BeginMigration` already in the journal replays with its original result.
///
/// Revision 36 branches from revision 35. It changes the learner staging
/// progress exchange during partition moves: a source primary's kind 0
/// `PrepareProgress` probe carries the active move's `operation_id` in
/// `observed_op` and a fresh `nonce`, a learner answers only for that active
/// move and sends `ready = 0` withdrawals when unready, and the source ignores
/// unsolicited `ready = 1` reports until a probe is answered on the current
/// link and view or the locally committed cut is confirmed. Metadata and
/// partition transfer formats are unchanged. Revisions 35 and 36 refuse replica
/// links in both directions.
///
/// Revision 37 branches from revision 36. It adds partition offsets artifact
/// version 19, a transfer-only wrapper marking that the donor's last offered
/// segment on an ordinary (non-tiered) topic is already sealed so the receiver
/// keeps it sealed and opens an empty active segment after it. Earlier builds
/// reject version 19. Revisions 36 and 37 refuse replica links in both
/// directions.
pub const REPLICA_WIRE_REVISION: u32 = 37;

/// The highest mutually supported client version with epoch routing when available.
#[must_use]
pub const fn server_protocol(maximum: u32) -> u32 {
    let version = if maximum < IGGY_PROTOCOL_VERSION {
        maximum
    } else {
        IGGY_PROTOCOL_VERSION
    };
    if version < PLACEMENT_STATUS_PROTOCOL {
        IGGY_PROTOCOL_VERSION_MIN
    } else {
        version | ROUTES_BY_EPOCH
    }
}

/// Oldest protocol version this build accepts at login.
///
/// Version 0.11.0 has no session-binding secret, and 0.11.1 still sends the
/// per-resource update commands, decodes the 50-byte topic header and reads
/// single-block stream and user responses, so both are incompatible.
///
/// Keep this equal to the current protocol unless compatibility with older
/// released protocols has been verified. Decide the range per stable release.
///
/// Version 0.12.0 clients can send the retired `WaitForMessages` (107) command,
/// 0.12.1 clients read every `GetTopic` partition as a 64-byte record, and
/// 0.12.2 clients send the list commands without a page block and read each
/// list whole.
pub const IGGY_PROTOCOL_VERSION_MIN: u32 = pack_protocol_version(0, 12, 3);
const _: () =
    assert!(IGGY_PROTOCOL_VERSION_MIN > 0 && IGGY_PROTOCOL_VERSION_MIN <= IGGY_PROTOCOL_VERSION);

/// Range check used by the server-side login gate.
///
/// Packed component order preserves semver ordering, so plain integer
/// comparisons enforce both inclusive bounds, including patch versions.
/// [`ROUTES_BY_EPOCH`] is a capability, not part of the version.
#[must_use]
pub const fn is_protocol_compatible(client: u32) -> bool {
    let version = client & !ROUTES_BY_EPOCH;
    version >= IGGY_PROTOCOL_VERSION_MIN && version <= IGGY_PROTOCOL_VERSION
}

/// Whether a client that sent `client` reads partition routes with their
/// configuration epoch.
#[must_use]
pub const fn routes_by_epoch(client: u32) -> bool {
    client & ROUTES_BY_EPOCH != 0
}

/// Pack semver components: `major << 20 | minor << 10 | patch`.
///
/// # Panics
/// At compile time (const context) when any component exceeds 1023.
#[must_use]
pub const fn pack_protocol_version(major: u32, minor: u32, patch: u32) -> u32 {
    assert!(
        major <= COMPONENT_MAX && minor <= COMPONENT_MAX && patch <= COMPONENT_MAX,
        "semver component exceeds 10-bit packing range"
    );
    (major << (2 * COMPONENT_BITS)) | (minor << COMPONENT_BITS) | patch
}

/// Display adapter for a packed protocol version (`major.minor.patch`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProtocolVersion(pub u32);

impl std::fmt::Display for ProtocolVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}.{}.{}",
            self.0 >> (2 * COMPONENT_BITS),
            (self.0 >> COMPONENT_BITS) & COMPONENT_MAX,
            self.0 & PATCH_MASK
        )
    }
}

/// Client identity sent as the prefix of every login-register request body.
///
/// Wire format:
/// ```text
/// [protocol_version:u32 LE][sdk_name_len:u8][sdk_name:N][sdk_version_len:u8][sdk_version:N]
/// ```
///
/// `protocol_version` is the packed wire version the client implements;
/// `sdk_version` is the client crate's own version
/// (e.g. the `iggy` crate for the Rust SDK). Encoded first so the server can
/// parse and gate on it regardless of how the rest of the body evolves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientVersionInfo {
    /// Wire version that the client implements, packed by [`pack_protocol_version`]. The login
    /// gate admits it when [`is_protocol_compatible`] holds.
    pub protocol_version: u32,
    /// SDK identifier, e.g. `rust-sdk`, `go-sdk`.
    pub sdk_name: WireName,
    /// SDK build version, e.g. `0.10.1`.
    pub sdk_version: WireName,
}

impl WireEncode for ClientVersionInfo {
    fn encoded_size(&self) -> usize {
        4 + self.sdk_name.encoded_size() + self.sdk_version.encoded_size()
    }

    fn encode(&self, buf: &mut BytesMut) {
        buf.put_u32_le(self.protocol_version);
        self.sdk_name.encode(buf);
        self.sdk_version.encode(buf);
    }
}

impl WireDecode for ClientVersionInfo {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let protocol_version = read_u32_le(buf, 0)?;
        let mut pos = 4;
        let (sdk_name, sdk_name_len) = WireName::decode(&buf[pos..])?;
        pos += sdk_name_len;
        let (sdk_version, sdk_version_len) = WireName::decode(&buf[pos..])?;
        pos += sdk_version_len;
        Ok((
            Self {
                protocol_version,
                sdk_name,
                sdk_version,
            },
            pos,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> ClientVersionInfo {
        ClientVersionInfo {
            protocol_version: IGGY_PROTOCOL_VERSION,
            sdk_name: WireName::new("rust-sdk").unwrap(),
            sdk_version: WireName::new("0.10.1").unwrap(),
        }
    }

    #[test]
    fn roundtrip() {
        let info = sample();
        let bytes = info.to_bytes();
        let (decoded, consumed) = ClientVersionInfo::decode(&bytes).unwrap();
        assert_eq!(consumed, bytes.len());
        assert_eq!(decoded, info);
    }

    #[test]
    fn encoded_size_matches_output() {
        let info = sample();
        assert_eq!(info.encoded_size(), info.to_bytes().len());
    }

    #[test]
    fn truncated_returns_error() {
        let bytes = sample().to_bytes();
        for i in 0..bytes.len() {
            assert!(
                ClientVersionInfo::decode(&bytes[..i]).is_err(),
                "expected error for truncation at byte {i}"
            );
        }
    }

    #[test]
    fn wire_layout_protocol_version_first() {
        let bytes = sample().to_bytes();
        assert_eq!(
            u32::from_le_bytes(bytes[..4].try_into().unwrap()),
            IGGY_PROTOCOL_VERSION
        );
        assert_eq!(bytes[4], 8); // sdk_name len
        assert_eq!(&bytes[5..13], b"rust-sdk");
    }

    #[test]
    fn login_from_an_older_protocol_is_outside_the_compatible_window() {
        assert!(!is_protocol_compatible(pack_protocol_version(0, 11, 0)));
        assert!(!is_protocol_compatible(pack_protocol_version(0, 11, 1)));
        assert!(!is_protocol_compatible(pack_protocol_version(0, 12, 0)));
        assert!(!is_protocol_compatible(pack_protocol_version(0, 12, 1)));
        assert!(!is_protocol_compatible(pack_protocol_version(0, 12, 2)));
        assert!(is_protocol_compatible(pack_protocol_version(0, 12, 3)));
        assert!(is_protocol_compatible(pack_protocol_version(0, 12, 4)));
        assert!(is_protocol_compatible(pack_protocol_version(0, 12, 5)));
        assert!(is_protocol_compatible(pack_protocol_version(0, 12, 6)));
        assert!(is_protocol_compatible(pack_protocol_version(0, 12, 7)));
        assert!(is_protocol_compatible(pack_protocol_version(0, 12, 8)));
        assert!(!is_protocol_compatible(pack_protocol_version(0, 12, 9)));
    }

    #[test]
    fn packing_preserves_semver_order() {
        assert!(pack_protocol_version(0, 9, 999) < pack_protocol_version(0, 10, 0));
        assert!(pack_protocol_version(0, 10, 1) < pack_protocol_version(1, 0, 0));
    }

    #[test]
    fn min_requires_the_page_block_protocol() {
        assert_eq!(IGGY_PROTOCOL_VERSION_MIN, pack_protocol_version(0, 12, 3));
    }

    #[test]
    fn compatibility_range_boundaries() {
        assert!(is_protocol_compatible(IGGY_PROTOCOL_VERSION_MIN));
        assert!(is_protocol_compatible(IGGY_PROTOCOL_VERSION));
        assert!(
            !is_protocol_compatible(IGGY_PROTOCOL_VERSION + 1),
            "a newer patch must not pass the current release's protocol gate"
        );
        assert!(!is_protocol_compatible(IGGY_PROTOCOL_VERSION_MIN - 1));
        assert!(!is_protocol_compatible(u32::MAX));
    }

    #[test]
    fn given_routes_by_epoch_bit_when_gating_should_ignore_it_and_report_the_capability() {
        let capable = IGGY_PROTOCOL_VERSION | ROUTES_BY_EPOCH;
        assert!(is_protocol_compatible(capable));
        assert!(routes_by_epoch(capable));
        assert!(!routes_by_epoch(IGGY_PROTOCOL_VERSION));
        assert!(!is_protocol_compatible(
            pack_protocol_version(0, 12, 2) | ROUTES_BY_EPOCH
        ));
        assert!(
            !is_protocol_compatible(IGGY_PROTOCOL_VERSION | 1 << 31),
            "bit 31 stays reserved"
        );
    }

    #[test]
    fn protocol_version_display() {
        assert_eq!(
            ProtocolVersion(pack_protocol_version(0, 10, 1)).to_string(),
            "0.10.1"
        );
    }
}
