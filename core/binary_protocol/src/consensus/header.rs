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

//! All consensus headers are exactly 256 bytes with `#[repr(C)]` layout.
//! Size and field offsets are enforced at compile time. Deserialization
//! is a pointer cast (zero-copy) via `bytemuck::try_from_bytes`.
//!
//! # Wire compatibility
//!
//! The replica-to-replica control headers are a BREAKING, non-negotiable change
//! against any build predating [`ConsensusHeader::FRAME_SEALED`]: `checksum` went
//! from a field nobody wrote to one every receiver verifies, so each side reads the
//! other's frames as corrupt. `release` must be zero on every header, so there is no
//! version channel to gate on and no way for the two to detect each other.
//!
//! Replicas must therefore be upgraded together, with the cluster down. A rolling
//! upgrade does not degrade, it stops the cluster: every control frame between a
//! mixed pair is dropped, so no view change reaches a quorum. Nothing enforces this,
//! because there is nothing left to enforce it with; this note is the declaration.
//!
//! The forwarding commands at discriminants 26 through 29 are same-release
//! replica messages. A build whose command bit-pattern predates them drops the
//! frames as unparsable and never sends a result, so backup-dialed session
//! operations wait for their forward timeout in a mixed fleet. These commands are
//! another reason the release cannot be rolled node by node.
//!
//! Consumer-session heartbeats (command 30) also require a coordinated upgrade.
//! Older replicas reject this command and close the replica connection each time
//! a new backup reports its sessions.
//! Older replicas cannot report live sessions to a new primary, which would
//! expire their consumer-group memberships after the configured timeout.
//!
//! Session retirement progress (31), forwarding completion (32), and the
//! partition incarnation fields in control headers also require matching
//! replicas. The incarnation occupies bytes older builds treated as reserved;
//! a mixed cluster cannot safely identify the partition history of a frame.
//!
//! Frame sealing does not change `Prepare`, `Request`, `Reply`, or `Eviction`.
//! Prepares keep `checksum` as their view-independent identity, and the three
//! client-facing headers are sealed on neither side. Separate client protocol
//! changes, including partition routes and replica IDs in cluster metadata,
//! require a coordinated SDK upgrade as well.

use super::{Command, ConsensusError, Operation};
use crate::WireIdentifier;
use crate::requests::cluster::ReportClusterTransitionRequest;
use crate::requests::partitions::InstallConsumerGroupOwnerRequest;
use bytemuck::{CheckedBitPattern, NoUninit};
use std::mem::offset_of;

/// Size in bytes of every consensus header. A frame is one header followed by `size - HEADER_SIZE`
/// body bytes.
pub const HEADER_SIZE: usize = 256;

/// Shared client id for server requests, including auto-commits and linked imports.
/// The high 16 bits cannot name a real shard, and the id satisfies request validation.
pub const AUTO_COMMIT_CLIENT_ID: u128 = u128::MAX;

/// Length of [`GenericHeader::reserved_command`], the per-command scratch area
/// the replica-auth handshake writes its nonce / MAC / reject-reason into.
pub const RESERVED_COMMAND_LEN: usize = 128;

/// Byte offset of [`GenericHeader::size`] within the on-wire header.
///
/// Single source of truth for transports that decode the size field
/// before constructing the typed header (WS Binary frames, streaming
/// TLS pumps that need the total length to size their accumulator).
/// The `const _: ()` block on [`GenericHeader`] re-asserts the field
/// offset matches this constant, so layout drift trips the build
/// before any caller reads the wrong bytes.
pub const SIZE_FIELD_OFFSET: usize = 48;

/// Byte offset of `configuration_epoch` in every replica header that carries
/// one. Client headers keep these bytes reserved and zero.
pub const CONFIGURATION_EPOCH_OFFSET: usize = 120;

/// Read the four-byte little-endian size field at
/// [`SIZE_FIELD_OFFSET`] from a wire header buffer.
///
/// Returns `None` if `header` is shorter than `SIZE_FIELD_OFFSET + 4`;
/// callers that already validated `header.len() >= HEADER_SIZE` are
/// safe but should still propagate the `Option` rather than `unwrap`.
#[inline]
#[must_use]
pub fn read_size_field(header: &[u8]) -> Option<u32> {
    header
        .get(SIZE_FIELD_OFFSET..SIZE_FIELD_OFFSET + 4)
        .and_then(|s| s.try_into().ok())
        .map(u32::from_le_bytes)
}

/// Frame checksum over a raw header: every byte past `checksum` itself.
///
/// Byte-level twin of [`ConsensusHeader::frame_checksum`], which delegates here so
/// the typed and raw seals cannot disagree. For callers that do not know the
/// concrete header type statically, such as a wire-level test fixture.
#[must_use]
pub fn frame_checksum_bytes(header: &[u8; HEADER_SIZE]) -> u128 {
    u128::from(twox_hash::XxHash3_64::oneshot(&header[size_of::<u128>()..]))
}

/// Trait implemented by all consensus header types.
///
/// Every header is exactly [`HEADER_SIZE`] bytes, `#[repr(C)]`, and supports
/// zero-copy deserialization via `bytemuck`.
///
/// # Alignment
///
/// All headers contain `u128` fields → 16-byte alignment required by
/// `bytemuck::checked::try_from_bytes`. Production uses `Owned<MESSAGE_ALIGN>`
/// / `Frozen<MESSAGE_ALIGN>` (4096-aligned). `Vec<u8>` / `bytes::BytesMut`
/// request align=1; they over-align under glibc by accident but fail under
/// strict allocators (Miri, jemalloc, arenas). Use
/// `aligned_vec::AVec<u8, ConstAlign<16>>` for explicit alignment.
pub trait ConsensusHeader: Sized + CheckedBitPattern + NoUninit {
    /// The command a frame of this header type carries. [`Self::accepts`] matches it by default.
    const COMMAND: Command;
    /// Whether `checksum` carries the prepare identity, which covers the
    /// operation byte: an unknown operation on such a frame can be
    /// authenticated from the raw bytes even though the typed view refuses to
    /// cast. False wherever `checksum` seals the frame or crosses the client
    /// boundary.
    const IDENTITY_CHECKSUMMED: bool = false;

    /// Byte offset of this header's `operation` field, `None` when it carries
    /// none.
    ///
    /// The typed decode reads the raw byte here after a failed checked cast,
    /// so an operation a newer release added is reported as version skew
    /// rather than corruption. An offset rather than a getter because the cast
    /// has already failed by then, so no typed view of the header exists.
    const OPERATION_OFFSET: Option<usize> = None;

    /// Whether a frame carrying `command` may be typed as this header.
    /// Defaults to an exact match; a header that serves several commands
    /// with one layout (e.g. `RepairDone` / `RangeEvicted`) widens it.
    #[must_use]
    fn accepts(command: Command) -> bool {
        command == Self::COMMAND
    }

    /// Whether this header's `checksum` field seals the frame.
    ///
    /// True for replica-to-replica control frames, whose header carries every
    /// decision field: view number, commit point, and the nack bitset that
    /// authorises truncation. TCP's 16-bit checksum does not reliably catch a
    /// flipped bit on a plaintext replica link.
    ///
    /// False for three groups: [`PrepareHeader`] / [`RepairPrepareHeader`] spend
    /// `checksum` on [`PrepareHeader::identity_checksum`], which excludes `view` so
    /// a re-stamped prepare keeps one identity, and a seal cannot share the field;
    /// [`RequestHeader`] / [`ReplyHeader`] / [`EvictionHeader`] cross the client
    /// boundary, so sealing them is an SDK change on both ends; [`GenericHeader`] is
    /// the type-erased pre-dispatch view and defers to the typed parse, where
    /// [`Self::verify_frame`] runs.
    ///
    /// Required, not defaulted: [`Self::seal`] on an unsealed type overwrites the
    /// identity checksum with a frame checksum, and in release only a `debug_assert`
    /// stands in the way.
    const FRAME_SEALED: bool;

    /// # Errors
    /// Returns `ConsensusError` if the header fields are inconsistent.
    fn validate(&self) -> Result<(), ConsensusError>;
    /// The operation this frame carries, or [`Operation::Reserved`] for a header without an
    /// `operation` field.
    fn operation(&self) -> Operation;
    /// The `command` byte of this frame.
    fn command(&self) -> Command;
    /// Total frame length in bytes, header included, from the `size` field.
    fn size(&self) -> u32;

    /// The `checksum` field, whatever this header spends it on.
    fn checksum(&self) -> u128;

    /// Overwrite the `checksum` field.
    fn set_checksum(&mut self, checksum: u128);

    /// Checksum over every byte of the header past `checksum` itself.
    ///
    /// `checksum_body` sits inside that range, so sealing the header also
    /// pins the body seal, and the two together cover the whole frame.
    #[must_use]
    #[expect(
        clippy::expect_used,
        reason = "a consensus header is HEADER_SIZE bytes by the trait contract, and every \
                  header of this crate asserts its size at compile time"
    )]
    fn frame_checksum(&self) -> u128 {
        let bytes: &[u8; HEADER_SIZE] = bytemuck::bytes_of(self)
            .try_into()
            .expect("every consensus header is HEADER_SIZE bytes");
        frame_checksum_bytes(bytes)
    }

    /// Stamp [`Self::frame_checksum`]. Call last when building a frame: it covers
    /// every other field, `checksum_body` included, so later writes are uncovered.
    fn seal(&mut self) {
        debug_assert!(
            Self::FRAME_SEALED,
            "sealing a header whose checksum field means something else",
        );
        let checksum = self.frame_checksum();
        self.set_checksum(checksum);
    }

    /// Reject a frame whose header does not match its own checksum.
    ///
    /// Runs before [`Self::validate`] on every typed parse: a header that did not
    /// arrive intact cannot have any field believed, `validate`'s included.
    ///
    /// # Errors
    /// [`ConsensusError::FrameChecksumMismatch`] on a bad seal. Unsealed header
    /// types return `Ok` unconditionally.
    fn verify_frame(&self) -> Result<(), ConsensusError> {
        if !Self::FRAME_SEALED {
            return Ok(());
        }
        let expected = self.frame_checksum();
        let found = self.checksum();
        if found == expected {
            Ok(())
        } else {
            Err(ConsensusError::FrameChecksumMismatch {
                command: self.command(),
                expected,
                found,
            })
        }
    }
}

// GenericHeader - type-erased dispatch

/// Type-erased 256-byte header for initial message dispatch.
#[repr(C)]
#[derive(Debug, Clone, Copy, CheckedBitPattern, NoUninit)]
pub struct GenericHeader {
    /// Bytes 0..16. A frame seal, a prepare identity or zero, depending on the command. The typed
    /// header decides which, and checks it.
    pub checksum: u128,
    /// Bytes 16..32. Checksum of the body where the command seals one, zero otherwise.
    pub checksum_body: u128,
    /// Bytes 32..48. Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Bytes 48..52, at [`SIZE_FIELD_OFFSET`]. Total frame length in bytes: [`HEADER_SIZE`] plus
    /// the body.
    pub size: u32,
    /// Bytes 52..56. Consensus view, as each command defines it.
    pub view: u32,
    /// Bytes 56..60. Zero on every header: the wire has no release channel (see the module docs).
    pub release: u32,
    /// Byte 60. Selects the typed header that the frame is cast to.
    pub command: Command,
    /// Byte 61. The command determines whether this holds a group member index, node id or zero.
    pub replica: u8,
    /// Reserved bytes 62..120 of the shared frame prefix. Zero. Some commands refuse a frame with
    /// a nonzero byte here.
    pub reserved_frame: [u8; 58],
    /// Configuration epoch of the sender's group, 0 for a static roster.
    pub configuration_epoch: u64,
    /// Bytes 128..256, the command-specific part, which the typed header defines. The replica
    /// handshake writes its nonce, MAC and reject reason here.
    pub reserved_command: [u8; RESERVED_COMMAND_LEN],
}
const _: () = {
    assert!(size_of::<GenericHeader>() == HEADER_SIZE);
    assert!(
        offset_of!(GenericHeader, size) == SIZE_FIELD_OFFSET,
        "GenericHeader.size offset drifted; transports decode wrong bytes",
    );
    assert!(offset_of!(GenericHeader, configuration_epoch) == CONFIGURATION_EPOCH_OFFSET);
    assert!(
        offset_of!(GenericHeader, reserved_command)
            == offset_of!(GenericHeader, configuration_epoch) + size_of::<u64>()
    );
    assert!(
        offset_of!(GenericHeader, reserved_command) + size_of::<[u8; RESERVED_COMMAND_LEN]>()
            == HEADER_SIZE
    );
};

impl ConsensusHeader for GenericHeader {
    const COMMAND: Command = Command::Reserved;
    const FRAME_SEALED: bool = false;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        Operation::Reserved
    }
    fn command(&self) -> Command {
        self.command
    }
    fn validate(&self) -> Result<(), ConsensusError> {
        Ok(())
    }
    fn size(&self) -> u32 {
        self.size
    }
}

// RequestHeader - client -> primary

/// Client -> primary request header. 256 bytes.
#[repr(C)]
#[derive(Debug, Clone, Copy, CheckedBitPattern, NoUninit)]
pub struct RequestHeader {
    /// Unused on the client wire: clients send zero, and nothing verifies it.
    pub checksum: u128,
    /// Unused on the client wire: clients send zero. The server seals the body when it builds the
    /// prepare.
    pub checksum_body: u128,
    /// Cluster id. Clients send zero.
    pub cluster: u128,
    /// Total frame length in bytes: [`HEADER_SIZE`] plus the body.
    pub size: u32,
    /// Consensus view. Clients send zero.
    pub view: u32,
    /// Zero: the wire has no release channel (see the module docs).
    pub release: u32,
    /// [`Command::Request`]. `validate` refuses any other command.
    pub command: Command,
    /// Clients send zero.
    pub replica: u8,
    /// Rest of the shared frame prefix, bytes 62..128. Clients send zero.
    pub reserved_frame: [u8; 66],

    /// Client identity, nonzero: `validate` refuses zero. A new logical client mints a fresh id and
    /// keeps it when it resumes.
    pub client: u128,
    /// Random identifier for a logical metadata or session request. The client
    /// keeps it across retries and reconnect resends. Partition and
    /// non-replicated operations leave it zero. The server seals the prepared
    /// body separately with `checksum_body`.
    pub request_checksum: u128,
    /// Client timestamp, may be zero. A direct reply can echo it, while a committed prepare carries
    /// a timestamp that the server assigns.
    pub timestamp: u64,
    /// Request number, per client. `validate` requires zero on `Register` and a nonzero value on
    /// every other operation except `NonReplicated`. A retry keeps the number.
    pub request: u64,
    /// The state machine operation, never `Reserved`. `NonReplicated` carries reads and ping, with
    /// the command code in `reserved`.
    pub operation: Operation,
    /// Zero padding up to `session` at byte 184.
    pub operation_padding: [u8; 7],
    /// Session fence epoch: the commit op of the `Register` that created this
    /// client's logical session, returned by its reply and echoed on subsequent
    /// requests.
    ///
    /// `BindSession` and matching registration retries preserve this epoch.
    /// A new registration after retirement establishes a new epoch, fencing
    /// requests from the old session. Using the log position keeps the epoch
    /// monotonic when a registry slot is reused.
    ///
    /// Header validation requires zero on `Register` itself. `NonReplicated`
    /// operations also permit zero before a client has registered.
    pub session: u64,
    /// Acting user id, stamped by the server for metadata and partition ops
    /// so every replica uses the authenticated identity for RBAC and dedup.
    /// On `Register` it carries the freshly authenticated user.
    /// The submitter's wire value is never trusted.
    pub user_id: u32,
    /// Little-endian command code in `reserved[0..4]` for `NonReplicated`.
    pub reserved: [u8; 4],
    /// Captured with the request and retained across retries and route refreshes.
    /// A poll reply carries its served context in the body
    /// (`PollMessagesResponseHeader::context`). Clients set the three context
    /// fields with [`PartitionContext::stamp`](crate::PartitionContext::stamp),
    /// and [`PartitionContext`](crate::PartitionContext) documents each value.
    pub partition_incarnation: u64,
    /// Consumer-group owner generation captured with the request. Zero for a
    /// request without a group: a plain-consumer poll or offset write that
    /// carries a nonzero value is refused with `ConsumerGroupPartitionNotOwned`.
    /// On a group poll or group offset write, zero means that no owner was
    /// captured: the server binds the request to the caller's installed owner,
    /// or refuses it, and a poll reply names the bound owner in its body
    /// context.
    ///
    /// A store of an external group's offset may name a link generation
    /// instead, from client protocol 0.12.8. The partition refuses one below
    /// the generation that stored the offset, with the same error. A delete
    /// of an external group's offset carries zero. On an offset store or
    /// delete, `u64::MAX` is reserved for the offsets that a migration import
    /// stores: a client request that names it is refused with the same error.
    pub owner_generation: u64,
    /// Minimum committed metadata operation needed to interpret this request.
    pub minimum_metadata_op: u64,
    /// Bytes 224..256. Zero on client requests. [`RoutedRequestHeader`] claims the last 16 bytes
    /// for its routing fields.
    pub reserved_tail: [u8; 32],
}
const _: () = {
    assert!(size_of::<RequestHeader>() == HEADER_SIZE);
    assert!(
        offset_of!(RequestHeader, client)
            == offset_of!(RequestHeader, reserved_frame) + size_of::<[u8; 66]>()
    );
    assert!(
        offset_of!(RequestHeader, user_id) == offset_of!(RequestHeader, session) + size_of::<u64>()
    );
    assert!(offset_of!(RequestHeader, partition_incarnation) == 200);
    assert!(offset_of!(RequestHeader, owner_generation) == 208);
    assert!(offset_of!(RequestHeader, minimum_metadata_op) == 216);
    assert!(offset_of!(RequestHeader, reserved_tail) + size_of::<[u8; 32]>() == HEADER_SIZE);
};

/// A [`RequestHeader`] AFTER the receiving node resolved its target.
///
/// The server-internal shape a client request travels in between shards
/// (and follower to primary), never on the client wire. `group` carries the
/// resolved consensus group so the owner shard can route, park, and fence
/// WITHOUT re-decoding the payload -- clients no longer send any namespace
/// (it is derived: plane from `operation`, partition group from the body),
/// so this is where the derivation result lives for the internal hop.
///
/// Layout: identical to [`RequestHeader`] with server routing fields claiming
/// bytes 240..256; captured incarnation and ownership retain their client-wire offsets.
#[repr(C)]
#[derive(Debug, Clone, Copy, CheckedBitPattern, NoUninit)]
pub struct RoutedRequestHeader {
    /// As [`RequestHeader::checksum`]. Promotion keeps the client's value at the same offset.
    pub checksum: u128,
    /// As [`RequestHeader::checksum_body`]. Promotion keeps the client's value at the same offset.
    pub checksum_body: u128,
    /// As [`RequestHeader::cluster`]. Promotion keeps the client's value at the same offset.
    pub cluster: u128,
    /// As [`RequestHeader::size`]. Promotion keeps the client's value at the same offset.
    pub size: u32,
    /// As [`RequestHeader::view`]. Promotion keeps the client's value at the same offset.
    pub view: u32,
    /// As [`RequestHeader::release`]. Promotion keeps the client's value at the same offset.
    pub release: u32,
    /// As [`RequestHeader::command`]. Promotion keeps the client's value at the same offset.
    pub command: Command,
    /// As [`RequestHeader::replica`]. Promotion keeps the client's value at the same offset.
    pub replica: u8,
    /// As [`RequestHeader::reserved_frame`]. Promotion keeps the client's value at the same offset.
    pub reserved_frame: [u8; 66],

    /// As [`RequestHeader::client`]. Promotion keeps the client's value at the same offset.
    pub client: u128,
    /// As [`RequestHeader::request_checksum`]. Promotion keeps the client's value at the same
    /// offset.
    pub request_checksum: u128,
    /// As [`RequestHeader::timestamp`]. Promotion keeps the client's value at the same offset.
    pub timestamp: u64,
    /// As [`RequestHeader::request`]. Promotion keeps the client's value at the same offset.
    pub request: u64,
    /// As [`RequestHeader::operation`]. Promotion keeps the client's value at the same offset.
    pub operation: Operation,
    /// As [`RequestHeader::operation_padding`]. Promotion keeps the client's value at the same
    /// offset.
    pub operation_padding: [u8; 7],
    /// As [`RequestHeader::session`]. Promotion keeps the client's value at the same offset.
    pub session: u64,
    /// Acting user id that the server stamps, as in [`RequestHeader::user_id`].
    pub user_id: u32,
    /// Little-endian command code in `reserved[0..4]` for `NonReplicated`.
    pub reserved: [u8; 4],
    /// Captured with the request and retained across retries and route refreshes.
    pub partition_incarnation: u64,
    /// As [`RequestHeader::owner_generation`]. Promotion keeps the client's value at the same
    /// offset.
    pub owner_generation: u64,
    /// Minimum committed metadata operation needed to interpret this request.
    pub minimum_metadata_op: u64,
    /// Bytes 224..240. Zero. The routed form takes the last 16 bytes of the client's
    /// `reserved_tail` for `metadata_watermark` and `group`.
    pub reserved_tail: [u8; 16],
    /// Server-observed metadata frontier at partition admission.
    pub metadata_watermark: u64,
    /// The resolved consensus group id (see `binary_protocol::namespace`),
    /// claiming the TAIL of the client header's reserved area.
    pub group: u64,
}
const _: () = {
    assert!(size_of::<RoutedRequestHeader>() == HEADER_SIZE);
    // Every field shared with `RequestHeader` sits at the same offset --
    // including the data-bearing prefix of `reserved` (the non-replicated
    // code range) -- so promotion preserves everything a client sent.
    assert!(offset_of!(RoutedRequestHeader, client) == offset_of!(RequestHeader, client));
    assert!(offset_of!(RoutedRequestHeader, session) == offset_of!(RequestHeader, session));
    assert!(offset_of!(RoutedRequestHeader, user_id) == offset_of!(RequestHeader, user_id));
    assert!(offset_of!(RoutedRequestHeader, reserved) == offset_of!(RequestHeader, reserved));
    assert!(
        offset_of!(RoutedRequestHeader, partition_incarnation)
            == offset_of!(RequestHeader, partition_incarnation)
    );
    assert!(
        offset_of!(RoutedRequestHeader, owner_generation)
            == offset_of!(RequestHeader, owner_generation)
    );
    assert!(
        offset_of!(RoutedRequestHeader, minimum_metadata_op)
            == offset_of!(RequestHeader, minimum_metadata_op)
    );
    assert!(offset_of!(RoutedRequestHeader, group) + size_of::<u64>() == HEADER_SIZE);
};

impl Default for RoutedRequestHeader {
    fn default() -> Self {
        Self {
            checksum: 0,
            checksum_body: 0,
            cluster: 0,
            size: 0,
            view: 0,
            release: 0,
            command: Command::Reserved,
            replica: 0,
            reserved_frame: [0; 66],
            client: 0,
            request_checksum: 0,
            timestamp: 0,
            request: 0,
            operation: Operation::Reserved,
            operation_padding: [0; 7],
            session: 0,
            user_id: 0,
            reserved: [0; 4],
            partition_incarnation: 0,
            owner_generation: 0,
            minimum_metadata_op: 0,
            reserved_tail: [0; 16],
            metadata_watermark: 0,
            group: 0,
        }
    }
}

impl Default for RequestHeader {
    fn default() -> Self {
        Self {
            checksum: 0,
            checksum_body: 0,
            cluster: 0,
            size: 0,
            view: 0,
            release: 0,
            command: Command::Reserved,
            replica: 0,
            reserved_frame: [0; 66],
            client: 0,
            request_checksum: 0,
            timestamp: 0,
            request: 0,
            operation: Operation::Reserved,
            operation_padding: [0; 7],
            session: 0,
            user_id: 0,
            reserved: [0; 4],
            partition_incarnation: 0,
            owner_generation: 0,
            minimum_metadata_op: 0,
            reserved_tail: [0; 32],
        }
    }
}

/// Field rules shared by the client-wire [`RequestHeader`] and the
/// server-internal [`RoutedRequestHeader`]. The routed shape is decoded
/// straight off the peer wire (`MessageBag`), so it must reject everything
/// the client boundary rejects; validating only the command byte there
/// would let a peer frame carry `client = 0` into the client table's hard
/// assert, or `operation = Reserved` into a cached-register replay.
fn validate_request_fields(
    client: u128,
    operation: Operation,
    session: u64,
    request: u64,
) -> Result<(), ConsensusError> {
    if client == 0 {
        return Err(ConsensusError::InvalidField(
            "request: client must be != 0".to_string(),
        ));
    }
    // Reserved is the zero value, never a real client op
    // (`is_client_allowed` rejects it). Refusing it here rather than after
    // the dedup preflight matters: a bound client sending
    // `Reserved, request = 0` used to pass validation, reach
    // `request_preflight`, hit its own watermark and get its register
    // reply replayed before the operation gate ever ran.
    if operation == Operation::Reserved {
        return Err(ConsensusError::InvalidField(
            "operation must not be Reserved".to_string(),
        ));
    }
    // Register: session must be 0, request must be 0.
    // NonReplicated: sessionless by design (the `ClientTable` ignores
    // these ops and the server routes/auth-gates them by transport id),
    // so a pre-register client may legitimately send session 0 --
    // ping must work before authentication.
    // Other non-register ops: session must be > 0, request must be > 0.
    if operation == Operation::Register {
        if session != 0 {
            return Err(ConsensusError::InvalidField(
                "register: session must be 0".to_string(),
            ));
        }
        if request != 0 {
            return Err(ConsensusError::InvalidField(
                "register: request must be 0".to_string(),
            ));
        }
    } else if operation != Operation::NonReplicated {
        if session == 0 {
            return Err(ConsensusError::InvalidField(
                "non-register: session must be > 0".to_string(),
            ));
        }
        if request == 0 {
            return Err(ConsensusError::InvalidField(
                "non-register: request must be > 0".to_string(),
            ));
        }
    }
    Ok(())
}

impl ConsensusHeader for RoutedRequestHeader {
    const OPERATION_OFFSET: Option<usize> = Some(core::mem::offset_of!(Self, operation));
    const COMMAND: Command = Command::Request;
    /// The client-wire [`RequestHeader`] this is promoted from is unsealed, and the
    /// promotion copies `checksum` verbatim, so there is nothing here to verify.
    const FRAME_SEALED: bool = false;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        self.operation
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::Request {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::Request,
                found: self.command,
            });
        }
        validate_request_fields(self.client, self.operation, self.session, self.request)
    }
}

impl ConsensusHeader for RequestHeader {
    const OPERATION_OFFSET: Option<usize> = Some(core::mem::offset_of!(Self, operation));
    const COMMAND: Command = Command::Request;
    const FRAME_SEALED: bool = false;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        self.operation
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::Request {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::Request,
                found: self.command,
            });
        }
        validate_request_fields(self.client, self.operation, self.session, self.request)
    }
}

// ReplyHeader - primary -> client

/// Primary -> client reply header. 256 bytes.
#[repr(C)]
#[derive(Debug, Clone, Copy, CheckedBitPattern, NoUninit)]
pub struct ReplyHeader {
    /// Zero: frames to clients are not sealed.
    pub checksum: u128,
    /// Zero: frames to clients are not sealed.
    pub checksum_body: u128,
    /// Cluster id, copied from the prepare or the request that the reply answers.
    pub cluster: u128,
    /// Total frame length in bytes: [`HEADER_SIZE`] plus the body.
    pub size: u32,
    /// View of the reply. A committed reply carries the view of its prepare, which a cached reply
    /// keeps. A direct reply echoes the request.
    pub view: u32,
    /// Zero: the wire has no release channel.
    pub release: u32,
    /// [`Command::Reply`]. `validate` refuses any other command.
    pub command: Command,
    /// Id of the primary that built the reply. A cached committed reply keeps the original
    /// primary's id.
    pub replica: u8,
    /// Rest of the shared frame prefix, bytes 62..128. Zero.
    pub reserved_frame: [u8; 66],

    /// The original request's integrity stamp, preserved with its receipt.
    /// A replay retains this value even if a retry supplies a different stamp.
    /// See [`RequestHeader::request_checksum`].
    pub request_checksum: u128,
    /// Reserved for a server context. [`Self::from_prepare`] and [`Self::echoing`] leave it zero.
    pub context: u128,
    /// Client id that the reply answers. [`Self::echoing`] leaves it to the caller, which stamps
    /// the transport or the consensus client id.
    pub client: u128,
    /// Log position of the committed prepare. A direct reply can carry the session epoch or zero
    /// instead, so this field alone does not prove a commit.
    pub op: u64,
    /// Commit position of the reply. A committed reply carries the prepare's own `op`, so every
    /// replica builds the same bytes.
    pub commit: u64,
    /// Timestamp of the committed prepare, or the request's timestamp on a direct reply.
    pub timestamp: u64,
    /// Request number, echoed from the request. Non-replicated requests can reuse a number, so it
    /// does not identify concurrent reads.
    pub request: u64,
    /// Operation of the reply. Preparation can rewrite the client's operation, and
    /// [`Operation::request_operation`] maps it back.
    pub operation: Operation,
    /// Zero padding up to `status` at byte 216.
    pub operation_padding: [u8; 7],
    /// Request-level status: 0 = ok; nonzero = the `IggyError` code for a
    /// failure decided before commit (e.g. a dispatch-time authorization
    /// denial, or the partition primary rejecting a consumer-offset op).
    ///
    /// Contract: a nonzero status always carries an EMPTY body. With status
    /// zero, result-framed operations must still decode the result section:
    /// it can carry a committed result or a pre-commit transient rejection.
    /// Neither a zero status nor a result section alone proves commitment.
    /// Carved from `reserved` like `user_id` in `RequestHeader` / `PrepareHeader`;
    /// no existing field offset moves and `validate` does not inspect it.
    pub status: u32,
    /// Byte 220 is [`Self::COMMITTED_RESULT`] only for a final committed result.
    /// Replayed successful PAT creation preserves this proof but returns
    /// `PersonalAccessTokenAlreadyExists` because its secret cannot be recovered.
    /// Zero and unknown values carry no commitment proof.
    pub reserved: [u8; 4],
    /// Echoes the request, and the plain poll reply overwrites it with the
    /// served incarnation. Clients read the served context from the poll
    /// reply body (`PollMessagesResponseHeader::context`).
    pub partition_incarnation: u64,
    /// Bytes 232..256. Zero.
    pub reserved_tail: [u8; 24],
}
const _: () = {
    assert!(size_of::<ReplyHeader>() == HEADER_SIZE);
    assert!(offset_of!(ReplyHeader, reserved) == 220);
    assert!(
        offset_of!(ReplyHeader, request_checksum)
            == offset_of!(ReplyHeader, reserved_frame) + size_of::<[u8; 66]>()
    );
    assert!(
        offset_of!(ReplyHeader, reserved) + size_of::<[u8; 4]>()
            == offset_of!(ReplyHeader, partition_incarnation)
    );
    assert!(offset_of!(ReplyHeader, partition_incarnation) == 224);
    assert!(offset_of!(ReplyHeader, reserved_tail) == 232);
    assert!(offset_of!(ReplyHeader, reserved_tail) + size_of::<[u8; 24]>() == HEADER_SIZE);
};

impl Default for ReplyHeader {
    fn default() -> Self {
        Self {
            checksum: 0,
            checksum_body: 0,
            cluster: 0,
            size: 0,
            view: 0,
            release: 0,
            command: Command::Reserved,
            replica: 0,
            reserved_frame: [0; 66],
            request_checksum: 0,
            context: 0,
            client: 0,
            op: 0,
            commit: 0,
            timestamp: 0,
            request: 0,
            operation: Operation::Reserved,
            operation_padding: [0; 7],
            status: 0,
            reserved: [0; 4],
            partition_incarnation: 0,
            reserved_tail: [0; 24],
        }
    }
}

impl ReplyHeader {
    /// Wire marker for a final committed result, stored in `reserved[0]`.
    pub const COMMITTED_RESULT: u8 = 1;

    /// The reply to a committed prepare.
    ///
    /// Fields come from the prepare and fixed protocol values, never from the
    /// primary's live state, so a cached reply replayed by any replica carries the same
    /// bytes for `(client, request)`: `view` is the commit-time view and
    /// `replica` the original primary's id. `commit` is the prepare's `op`, not
    /// `commit_max`, because it drives the `ClientTable` eviction order and
    /// must be deterministic across replicas.
    #[must_use]
    pub fn from_prepare(prepare_header: &PrepareHeader, size: u32) -> Self {
        Self {
            cluster: prepare_header.cluster,
            size,
            view: prepare_header.view,
            release: prepare_header.release,
            command: Command::Reply,
            replica: prepare_header.replica,
            request_checksum: prepare_header.request_checksum,
            client: prepare_header.client,
            op: prepare_header.op,
            commit: prepare_header.op,
            timestamp: prepare_header.timestamp,
            request: prepare_header.request,
            operation: prepare_header.operation,
            reserved: [Self::COMMITTED_RESULT, 0, 0, 0],
            partition_incarnation: prepare_header.partition_incarnation,
            ..Self::default()
        }
    }

    /// The base of a reply that answers `request_header` without a prepare
    /// (rejections, denials, non-replicated reads): `cluster`, `view`,
    /// `release`, `replica`, `request_checksum`, `timestamp`, `request`,
    /// `operation` and `partition_incarnation` echo the
    /// request, `command` is `Reply`, `size` is the
    /// caller's frame length, and every other field is zero.
    ///
    /// `client`, `op`, `commit` and `status` stay zero. Callers stamp two
    /// deliberately different client identities (the transport client id on
    /// the dispatch paths, the VSR client id elsewhere), so every site names
    /// `client` itself instead of inheriting one that is right for only half
    /// of them.
    #[must_use]
    pub fn echoing(request_header: &RoutedRequestHeader, size: u32) -> Self {
        Self {
            cluster: request_header.cluster,
            size,
            view: request_header.view,
            release: request_header.release,
            command: Command::Reply,
            replica: request_header.replica,
            request_checksum: request_header.request_checksum,
            timestamp: request_header.timestamp,
            request: request_header.request,
            operation: request_header.operation,
            partition_incarnation: request_header.partition_incarnation,
            ..Self::default()
        }
    }

    /// Header evidence of a final committed result. The caller must also validate
    /// the result body and its correlation with the original request.
    /// PAT creation can replace a committed success with an already-exists error
    /// when replay cannot recover the original secret.
    #[must_use]
    pub fn has_committed_result(&self) -> bool {
        self.command == Command::Reply
            && self.status == 0
            && self.reserved[0] == Self::COMMITTED_RESULT
    }

    /// Withdraw the committed-result marker and keep every other byte, for a
    /// reply to a committed prepare whose final result is still pending.
    pub const fn clear_committed_result(&mut self) {
        self.reserved[0] = 0;
    }
}

impl ConsensusHeader for ReplyHeader {
    const OPERATION_OFFSET: Option<usize> = Some(core::mem::offset_of!(Self, operation));
    const COMMAND: Command = Command::Reply;
    const FRAME_SEALED: bool = false;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        self.operation
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::Reply {
            return Err(ConsensusError::ReplyInvalidCommand);
        }
        Ok(())
    }
}

// EvictionReason, wire-level reason in EvictionHeader.
//
// Discriminants pinned: any reorder/reuse breaks SDK decoders. New
// variants also break old SDKs (CheckedBitPattern fails). Coordinate
// SDK releases on every extension.

/// Wire reason on [`EvictionHeader`]. Session-terminal; never transient.
/// No `Default`: callers must name reason so `..default()` can't ship
/// `Reserved`.
///
/// **Wire-version pinned.**
#[derive(Debug, Clone, Copy, PartialEq, Eq, NoUninit, CheckedBitPattern)]
#[repr(u8)]
pub enum EvictionReason {
    /// Sentinel; rejected on wire.
    Reserved = 0,

    /// No session for `client_id`.
    NoSession = 1,
    /// Client release < cluster min.
    ClientReleaseTooLow = 2,
    /// Client release > cluster max.
    ClientReleaseTooHigh = 3,
    /// Invalid operation discriminant.
    InvalidRequestOperation = 4,
    /// Body failed state-machine validation.
    InvalidRequestBody = 5,
    /// Body size mismatch.
    InvalidRequestBodySize = 6,
    /// Session < cluster retained minimum.
    SessionTooLow = 7,
    /// Session release ≠ client's current release.
    SessionReleaseMismatch = 8,

    // iggy-specific (9..).
    /// Login refused: bad username or password.
    InvalidCredentials = 9,
    /// Login refused: bad personal access token.
    InvalidToken = 10,
    /// Login refused: the user is inactive.
    UserInactive = 11,
    /// A session-level failure that no other reason names.
    SessionError = 12,
    /// Client missed heartbeats past the configured threshold; the server
    /// evicted the session (and dropped it from any consumer groups).
    StaleClient = 13,
    /// Client protocol version outside the server's accepted range; the
    /// header carries `server_protocol_version{,_min}` so the SDK can
    /// report the exact window.
    IncompatibleProtocol = 14,
    /// Login body without a decodable `ClientVersionInfo` prefix.
    MalformedLogin = 15,
}

// EvictionHeader - primary -> client (session-terminal, no body)

/// Primary→client: session-terminal eviction. 256 bytes, header-only.
/// Session-level ("your session is dead, deinit"), no per-request
/// correlation. SDK fires eviction callback and stops. Never transient.
#[repr(C)]
#[derive(Debug, Clone, Copy, CheckedBitPattern, NoUninit)]
pub struct EvictionHeader {
    /// Zero: frames to clients are not sealed.
    pub checksum: u128,
    /// Zero: an eviction has no body.
    pub checksum_body: u128,
    /// Cluster id of the evicting node.
    pub cluster: u128,
    /// Always [`HEADER_SIZE`]: an eviction has no body, and `validate` refuses any other size.
    pub size: u32,
    /// View of the evicting node.
    pub view: u32,
    /// Zero: the wire has no release channel.
    pub release: u32,
    /// [`Command::Eviction`]. `validate` refuses any other command.
    pub command: Command,
    /// Id of the evicting node.
    pub replica: u8,
    /// Rest of the shared frame prefix, bytes 62..128. Zero: `validate` refuses a nonzero byte, so
    /// a later field here cannot pass older peers unseen.
    pub reserved_frame: [u8; 66],

    /// The evicted client id, nonzero (`validate` refuses zero), so the SDK can route the eviction
    /// to its handler.
    pub client: u128,
    /// Accepted protocol window on `IncompatibleProtocol`; zero otherwise.
    pub server_protocol_version: u32,
    /// Lowest client protocol version the server accepts, packed like `server_protocol_version`.
    /// Set only on `IncompatibleProtocol`, zero otherwise.
    pub server_protocol_version_min: u32,
    /// Bytes 152..255. Zero: `validate` refuses a nonzero byte.
    pub reserved: [u8; 103],
    /// Byte 255. Why the session ended, never `Reserved`.
    pub reason: EvictionReason,
}
const _: () = {
    assert!(size_of::<EvictionHeader>() == HEADER_SIZE);
    assert!(
        offset_of!(EvictionHeader, client)
            == offset_of!(EvictionHeader, reserved_frame) + size_of::<[u8; 66]>()
    );
    assert!(offset_of!(EvictionHeader, server_protocol_version) == 144);
    assert!(offset_of!(EvictionHeader, server_protocol_version_min) == 148);
    assert!(offset_of!(EvictionHeader, reason) + size_of::<EvictionReason>() == HEADER_SIZE);
};

// No `Default`: forces use of [`EvictionHeader::new`] so wire-required
// `reason` can't be filled via `..default()`.

impl EvictionHeader {
    /// Build well-formed header. Wire-required fields set; rest zeroed.
    ///
    /// # Panics (debug)
    /// On `ClientReleaseTooLow`/`ClientReleaseTooHigh`: `release` hardcoded
    /// to 0, those reasons need real bounds. Add `release_min`/`release_max`
    /// params before emitting them. On `IncompatibleProtocol`: needs the
    /// accepted protocol window, use [`Self::incompatible_protocol`] instead.
    ///
    /// # Safety
    /// `client` must be non-zero , `validate` rejects zero so SDKs can
    /// route the frame back to the originating handler.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "`HEADER_SIZE` is 256 bytes, which fits in u32"
    )]
    pub const fn new(
        cluster: u128,
        view: u32,
        replica: u8,
        client: u128,
        reason: EvictionReason,
    ) -> Self {
        debug_assert!(
            !matches!(
                reason,
                EvictionReason::ClientReleaseTooLow
                    | EvictionReason::ClientReleaseTooHigh
                    | EvictionReason::IncompatibleProtocol,
            ),
            "EvictionHeader::new: ClientRelease*/IncompatibleProtocol need extra fields",
        );
        // Cap from consensus REPLICAS_MAX=32; literal here to avoid
        // wire-proto crate depending on consensus crate.
        debug_assert!(
            replica < 32,
            "EvictionHeader::new: replica >= REPLICAS_MAX(32)",
        );
        Self {
            checksum: 0,
            checksum_body: 0,
            cluster,
            size: HEADER_SIZE as u32,
            view,
            release: 0,
            command: Command::Eviction,
            replica,
            reserved_frame: [0; 66],
            client,
            server_protocol_version: 0,
            server_protocol_version_min: 0,
            reserved: [0; 103],
            reason,
        }
    }

    /// Protocol-version rejection carrying the accepted window so the SDK
    /// can report `client X, server accepts [min, max]`.
    #[must_use]
    pub const fn incompatible_protocol(
        cluster: u128,
        view: u32,
        replica: u8,
        client: u128,
        server_protocol_version: u32,
        server_protocol_version_min: u32,
    ) -> Self {
        let mut header = Self::new(cluster, view, replica, client, EvictionReason::NoSession);
        header.reason = EvictionReason::IncompatibleProtocol;
        header.server_protocol_version = server_protocol_version;
        header.server_protocol_version_min = server_protocol_version_min;
        header
    }
}

impl ConsensusHeader for EvictionHeader {
    const COMMAND: Command = Command::Eviction;
    const FRAME_SEALED: bool = false;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    /// Session-level (not per-op): always `Reserved`.
    fn operation(&self) -> Operation {
        Operation::Reserved
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "`HEADER_SIZE` is 256 bytes, which fits in u32"
    )]
    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::Eviction {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::Eviction,
                found: self.command,
            });
        }
        if self.size as usize != HEADER_SIZE {
            return Err(ConsensusError::InvalidSize {
                expected: HEADER_SIZE as u32,
                found: self.size,
            });
        }
        // Non-zero client_id so SDK can route back to client handler.
        if self.client == 0 {
            return Err(ConsensusError::InvalidField(
                "eviction: client must be != 0".to_string(),
            ));
        }

        // Validate BOTH reserved regions to block forward-compat smuggling:
        // a future field carved from reserved_frame would be silently zero
        // on old peers. Strict zero-check forces release bump.
        if self.reserved_frame.iter().any(|&b| b != 0) {
            return Err(ConsensusError::InvalidField(
                "eviction: reserved_frame bytes must be zero".to_string(),
            ));
        }
        if self.reserved.iter().any(|&b| b != 0) {
            return Err(ConsensusError::InvalidField(
                "eviction: reserved bytes must be zero".to_string(),
            ));
        }
        // Reserved on wire = sender forgot to set reason.
        if self.reason == EvictionReason::Reserved {
            return Err(ConsensusError::InvalidField(
                "eviction: reason must not be Reserved".to_string(),
            ));
        }
        // Protocol window only travels on IncompatibleProtocol; anywhere
        // else a nonzero value is smuggling (same rule as reserved bytes).
        if self.reason == EvictionReason::IncompatibleProtocol {
            if self.server_protocol_version_min == 0
                || self.server_protocol_version < self.server_protocol_version_min
            {
                return Err(ConsensusError::InvalidField(
                    "eviction: incompatible-protocol window must satisfy 1 <= min <= max"
                        .to_string(),
                ));
            }
        } else if self.server_protocol_version != 0 || self.server_protocol_version_min != 0 {
            return Err(ConsensusError::InvalidField(
                "eviction: protocol window bytes must be zero".to_string(),
            ));
        }
        Ok(())
    }
}

// PrepareHeader - primary -> replicas (replication)

/// Primary -> replicas: replicate this operation.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
pub struct PrepareHeader {
    /// Prepare identity, [`Self::identity_checksum`], or [`CHECKSUM_UNSEALED`] from a producer that
    /// does not seal. The next prepare names it as its `parent`.
    pub checksum: u128,
    /// Checksum of the body, the bytes from [`HEADER_SIZE`] up to `size`. The identity covers it.
    /// A `SendMessages` body leaves out the batch bytes that its primary stamps after projection,
    /// see [`crate::prepare_body_checksum`]. Zero in an entry that an older build wrote.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Total frame length in bytes: [`HEADER_SIZE`] plus the operation body.
    pub size: u32,
    /// View in which the primary sent the prepare. The identity leaves it out, so a re-sent prepare
    /// keeps its identity.
    pub view: u32,
    /// Zero: the wire has no release channel (see the module docs).
    pub release: u32,
    /// [`Command::Prepare`]. `validate` refuses any other command. A repaired copy travels as
    /// [`RepairPrepareHeader`].
    pub command: Command,
    /// Group member index of the primary.
    pub replica: u8,
    /// Reserved bytes 62..120 of the shared frame prefix. Zero: the identity covers it, and `validate`
    /// refuses a nonzero byte.
    pub reserved_frame: [u8; 58],
    /// Configuration epoch of the sender's group, 0 for a static roster.
    pub configuration_epoch: u64,

    /// Client id, copied from the admitted request.
    pub client: u128,
    /// Identity of the prepare at `op - 1` in this group, zero before op 1. It links the log into a
    /// hash chain.
    pub parent: u128,
    /// Copied verbatim from the admitted `RequestHeader`; see that field.
    pub request_checksum: u128,
    /// Log position of the prepare in its group, from 1.
    pub op: u64,
    /// The primary's commit point (`commit_max`) when it built the prepare.
    pub commit: u64,
    /// Microseconds since the Unix epoch, stamped by the primary. Each value is greater than every
    /// timestamp that primary stamped or observed before.
    pub timestamp: u64,
    /// Request number of the client, copied from the admitted request.
    pub request: u64,
    /// The state machine operation that the body carries.
    pub operation: Operation,
    /// Zero padding up to `group` at byte 216.
    pub operation_padding: [u8; 7],
    /// Consensus group id: which of the node's multiplexed VSR groups this
    /// frame belongs to. `METADATA_GROUP` (top bit) for the metadata plane,
    /// otherwise the partition's packed stream-topic-partition key. The
    /// demux and repair-replay routing key; see `binary_protocol::namespace`
    /// for the value-space contract.
    pub group: u64,
    /// Acting user id, copied verbatim from the admitted `RequestHeader`; see
    /// that field for the stamping contract.
    pub user_id: u32,
    /// Immutable capacity nominated by the first committed prepare in this group.
    pub retry_capacity: u32,
    /// Partition incarnation of the group when the primary built the prepare. It names the
    /// partition history that the prepare belongs to.
    pub partition_incarnation: u64,
    /// Bytes 240..248. Zero: the identity covers it, and `validate` refuses a nonzero byte.
    pub reserved: [u8; 8],
    /// Metadata Register commit identifying the authenticated session.
    /// Zero is reserved for registration and server-originated operations.
    pub session: u64,
}
const _: () = {
    assert!(size_of::<PrepareHeader>() == HEADER_SIZE);
    assert!(
        offset_of!(PrepareHeader, client)
            == offset_of!(PrepareHeader, configuration_epoch) + size_of::<u64>()
    );
    assert!(
        offset_of!(PrepareHeader, user_id) == offset_of!(PrepareHeader, group) + size_of::<u64>()
    );
    assert!(offset_of!(PrepareHeader, retry_capacity) == 228);
    assert!(offset_of!(PrepareHeader, partition_incarnation) == 232);
    assert!(offset_of!(PrepareHeader, reserved) == 240);
    assert!(offset_of!(PrepareHeader, session) == 248);
    assert!(offset_of!(PrepareHeader, session) + size_of::<u64>() == HEADER_SIZE);
};

impl Default for PrepareHeader {
    fn default() -> Self {
        Self {
            checksum: 0,
            checksum_body: 0,
            cluster: 0,
            size: 0,
            view: 0,
            release: 0,
            command: Command::Reserved,
            replica: 0,
            reserved_frame: [0; 58],
            configuration_epoch: 0,
            client: 0,
            parent: 0,
            request_checksum: 0,
            op: 0,
            commit: 0,
            timestamp: 0,
            request: 0,
            operation: Operation::Reserved,
            operation_padding: [0; 7],
            group: 0,
            user_id: 0,
            retry_capacity: 0,
            partition_incarnation: 0,
            reserved: [0; 8],
            session: 0,
        }
    }
}

impl ConsensusHeader for PrepareHeader {
    const IDENTITY_CHECKSUMMED: bool = true;
    const OPERATION_OFFSET: Option<usize> = Some(core::mem::offset_of!(Self, operation));
    const COMMAND: Command = Command::Prepare;
    const FRAME_SEALED: bool = false;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        self.operation
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::Prepare {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::Prepare,
                found: self.command,
            });
        }
        // Both reserved regions must be zero. They sit inside
        // [`Self::identity_checksum`], so a peer that fills them changes the op's
        // identity while changing nothing the merge can see; and `dvc_blank`
        // classifies a slot by exact struct equality, so a non-zero reserved byte
        // turns a blank into a `Valid` header the merge then indexes.
        if self.reserved_frame.iter().any(|&byte| byte != 0) {
            return Err(ConsensusError::InvalidField(
                "prepare: reserved_frame bytes must be zero".to_string(),
            ));
        }
        if self.reserved.iter().any(|&byte| byte != 0) {
            return Err(ConsensusError::InvalidField(
                "prepare: reserved bytes must be zero".to_string(),
            ));
        }
        Ok(())
    }
}

/// `checksum` of a prepare no producer sealed.
///
/// Used by in-process producers that do not seal frames. A zero checksum does
/// not grant storage-format compatibility; boot validates that separately.
pub const CHECKSUM_UNSEALED: u128 = 0;

/// The frame's body, bounded by `size`. What `checksum_body` covers, except in a
/// `SendMessages` prepare, see [`super::prepare_body_checksum`].
///
/// Not `&frame[HEADER_SIZE..]`: `Message::try_from` accepts a buffer longer than
/// `size` without trimming, while the WAL scan reads exactly `size`, so slicing to
/// the end makes the two disagree. Empty when `size` overruns the buffer.
#[must_use]
pub fn frame_body(frame: &[u8], size: u32) -> &[u8] {
    let end = size as usize;
    if end <= HEADER_SIZE || end > frame.len() {
        return &[];
    }
    &frame[HEADER_SIZE..end]
}

/// Byte-level twin of [`PrepareHeader::identity_checksum`].
///
/// For a frame whose operation byte does not cast: an unknown discriminant
/// blocks the typed view, but the identity covers the operation byte, so
/// recomputing it over the raw bytes authenticates that byte before anything
/// is claimed about it. Must agree with the typed method byte for byte; a unit
/// test pins the equality.
#[must_use]
pub fn prepare_identity_checksum_bytes(header: &[u8; HEADER_SIZE]) -> u128 {
    let mut covered = *header;
    let checksum_at = core::mem::offset_of!(PrepareHeader, checksum);
    covered[checksum_at..checksum_at + size_of::<u128>()].fill(0);
    let view_at = core::mem::offset_of!(PrepareHeader, view);
    covered[view_at..view_at + size_of::<u32>()].fill(0);
    let epoch_at = core::mem::offset_of!(PrepareHeader, configuration_epoch);
    covered[epoch_at..epoch_at + size_of::<u64>()].fill(0);
    u128::from(twox_hash::XxHash3_64::oneshot(&covered))
}

impl PrepareHeader {
    /// Which prepare this is, independent of which view re-sent it.
    ///
    /// Covers the whole 256-byte header except `checksum` (a field cannot hash
    /// itself), `view` and `configuration_epoch`, so a retransmission that
    /// re-stamps either, including after the group moves, stays valid.
    /// The body reaches the value through the covered `checksum_body`.
    ///
    /// Lives here, not in the consensus crate, because the WAL scan verifies it too
    /// and the two must agree byte for byte: it hashes this struct's layout.
    #[must_use]
    pub fn identity_checksum(&self) -> u128 {
        let mut covered = *self;
        covered.checksum = 0;
        covered.view = 0;
        covered.configuration_epoch = 0;
        u128::from(twox_hash::XxHash3_64::oneshot(bytemuck::bytes_of(&covered)))
    }

    /// Whether a parent chain can be proven down from this header. An unsealed
    /// header names no identity, and a zero `parent` would link anything below it;
    /// op 1 is the one prepare whose real parent is zero.
    #[must_use]
    pub const fn anchors_chain(&self) -> bool {
        self.checksum != CHECKSUM_UNSEALED && (self.parent != CHECKSUM_UNSEALED || self.op == 1)
    }
}

// RepairPrepareHeader - repair peer -> recovering replica (journal repair)

/// A stored prepare served for journal repair.
///
/// Byte-identical to [`PrepareHeader`] except the command, so the recovering
/// replica routes it to the fence-free repair ingest instead of live
/// replication. The newtype keeps the frame typed as `RepairPrepare` across
/// every parse; converting to a live `Prepare` happens once, at the apply
/// site.
#[repr(transparent)]
#[derive(Debug, Clone, Copy, CheckedBitPattern, NoUninit)]
pub struct RepairPrepareHeader(pub PrepareHeader);

impl ConsensusHeader for RepairPrepareHeader {
    // Transparent over `PrepareHeader`, so the operation sits at the same
    // offset and its checksum field carries the same identity. Without these a
    // repaired prepare carrying a newer release's operation is classified as a
    // corrupt header instead of version skew.
    const IDENTITY_CHECKSUMMED: bool = true;
    const OPERATION_OFFSET: Option<usize> = Some(core::mem::offset_of!(PrepareHeader, operation));
    const COMMAND: Command = Command::RepairPrepare;
    const FRAME_SEALED: bool = false;

    fn checksum(&self) -> u128 {
        self.0.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.0.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        self.0.operation
    }
    fn command(&self) -> Command {
        self.0.command
    }
    fn size(&self) -> u32 {
        self.0.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.0.command != Command::RepairPrepare {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::RepairPrepare,
                found: self.0.command,
            });
        }
        // Same rule as `PrepareHeader::validate`, same reason: the regions sit inside
        // `identity_checksum`, and a repaired prepare is journaled and later re-read
        // as a DVC suffix entry, where `dvc_blank`'s exact-equality classification is
        // what a dirty byte defeats. Not delegated, so the command check above stays
        // `RepairPrepare`.
        if self.0.reserved_frame.iter().any(|&byte| byte != 0) {
            return Err(ConsensusError::InvalidField(
                "repair_prepare: reserved_frame bytes must be zero".to_string(),
            ));
        }
        if self.0.reserved.iter().any(|&byte| byte != 0) {
            return Err(ConsensusError::InvalidField(
                "repair_prepare: reserved bytes must be zero".to_string(),
            ));
        }
        Ok(())
    }
}

// PrepareOkHeader - replica -> primary (acknowledgement)

/// Replica -> primary: acknowledge a Prepare.
#[repr(C)]
#[derive(Debug, Clone, Copy, CheckedBitPattern, NoUninit)]
pub struct PrepareOkHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Unused: the frame is header-only.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Total frame length in bytes. The frame is header-only, so [`HEADER_SIZE`].
    pub size: u32,
    /// View of the acknowledging backup.
    pub view: u32,
    /// Zero: the wire has no release channel (see the module docs).
    pub release: u32,
    /// [`Command::PrepareOk`]. `validate` refuses any other command.
    pub command: Command,
    /// Group member index of the backup.
    pub replica: u8,
    /// Reserved bytes 62..120 of the shared frame prefix. Zero.
    pub reserved_frame: [u8; 58],
    /// Configuration epoch of the sender's group, 0 for a static roster.
    pub configuration_epoch: u64,

    /// `parent` of the acknowledged prepare.
    pub parent: u128,
    /// Identity of the acknowledged prepare: its `checksum` field.
    pub prepare_checksum: u128,
    /// Log position of the acknowledged prepare.
    pub op: u64,
    /// The backup's commit point (`commit_max`) when it acknowledged.
    pub commit: u64,
    /// Timestamp of the acknowledged prepare.
    pub timestamp: u64,
    /// Request number of the acknowledged prepare.
    pub request: u64,
    /// Operation of the acknowledged prepare.
    pub operation: Operation,
    /// Zero padding up to `group` at byte 200.
    pub operation_padding: [u8; 7],
    /// Consensus group id: [`METADATA_GROUP`](crate::namespace::METADATA_GROUP) for the metadata
    /// plane, otherwise the packed stream, topic and partition key of [`crate::namespace`].
    pub group: u64,
    /// Bytes 208..256. Zero.
    pub reserved: [u8; 48],
}
const _: () = {
    assert!(size_of::<PrepareOkHeader>() == HEADER_SIZE);
    assert!(
        offset_of!(PrepareOkHeader, parent)
            == offset_of!(PrepareOkHeader, configuration_epoch) + size_of::<u64>()
    );
    assert!(offset_of!(PrepareOkHeader, reserved) + size_of::<[u8; 48]>() == HEADER_SIZE);
};

impl Default for PrepareOkHeader {
    fn default() -> Self {
        Self {
            checksum: 0,
            checksum_body: 0,
            cluster: 0,
            size: 0,
            view: 0,
            release: 0,
            command: Command::Reserved,
            replica: 0,
            reserved_frame: [0; 58],
            configuration_epoch: 0,
            parent: 0,
            prepare_checksum: 0,
            op: 0,
            commit: 0,
            timestamp: 0,
            request: 0,
            operation: Operation::Reserved,
            operation_padding: [0; 7],
            group: 0,
            reserved: [0; 48],
        }
    }
}

impl ConsensusHeader for PrepareOkHeader {
    const OPERATION_OFFSET: Option<usize> = Some(core::mem::offset_of!(Self, operation));
    const FRAME_SEALED: bool = true;

    const COMMAND: Command = Command::PrepareOk;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        self.operation
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::PrepareOk {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::PrepareOk,
                found: self.command,
            });
        }
        Ok(())
    }
}

// CommitHeader - primary -> peer node (batch of Commit entries)

/// Primary -> peer node: a batch of [`super::CommitEntry`], one per group.
///
/// `replica` is the id of the sending node. The body holds `entry_count`
/// entries and `checksum_body` covers it. A lone `Commit` is a batch of one.
#[repr(C)]
#[derive(Debug, Clone, Copy, CheckedBitPattern, NoUninit)]
pub struct CommitHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Checksum of the body, the bytes from [`HEADER_SIZE`] up to `size`, where the sender seals
    /// it, and zero where it does not. The frame seal covers this field.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Total frame length in bytes: [`HEADER_SIZE`] plus `entry_count` entries of 40 bytes.
    /// `validate` checks that the two agree.
    pub size: u32,
    /// Not used: each entry carries the view of its own group.
    pub view: u32,
    /// Zero: the wire has no release channel (see the module docs).
    pub release: u32,
    /// [`Command::Commit`]. `validate` refuses any other command.
    pub command: Command,
    /// Id of the sending node.
    pub replica: u8,
    /// Rest of the shared frame prefix, bytes 62..128. Zero.
    pub reserved_frame: [u8; 66],

    /// Number of [`super::CommitEntry`] entries in the body, at least 1.
    pub entry_count: u32,
    /// Bytes 132..256. Zero.
    pub reserved: [u8; 124],
}
const _: () = {
    assert!(size_of::<CommitHeader>() == HEADER_SIZE);
    assert!(offset_of!(CommitHeader, entry_count) == 128);
    assert!(offset_of!(CommitHeader, reserved) + size_of::<[u8; 124]>() == HEADER_SIZE);
};

impl ConsensusHeader for CommitHeader {
    const FRAME_SEALED: bool = true;

    const COMMAND: Command = Command::Commit;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        Operation::Reserved
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::Commit {
            return Err(ConsensusError::CommitInvalidCommand);
        }
        validate_batch_size::<super::CommitEntry>(self.size, self.entry_count)
    }
}

/// Backup -> primary node: a batch of [`super::CommitReplyEntry`], each
/// echoing a heartbeat counter for quorum liveness.
///
/// This acknowledges connectivity, not journal or state-machine durability.
/// `replica` is the id of the sending node. The body holds `entry_count`
/// entries and `checksum_body` covers it.
#[repr(C)]
#[derive(Debug, Clone, Copy, CheckedBitPattern, NoUninit)]
pub struct CommitReplyHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Checksum of the body, the bytes from [`HEADER_SIZE`] up to `size`, where the sender seals
    /// it, and zero where it does not. The frame seal covers this field.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Total frame length in bytes: [`HEADER_SIZE`] plus `entry_count` entries of 32 bytes.
    /// `validate` checks that the two agree.
    pub size: u32,
    /// Not used: each entry carries the view of its own group.
    pub view: u32,
    /// Zero: the wire has no release channel. `validate` refuses any other value.
    pub release: u32,
    /// [`Command::CommitReply`]. `validate` refuses any other command.
    pub command: Command,
    /// Id of the sending node.
    pub replica: u8,
    /// Rest of the shared frame prefix, bytes 62..128. Zero.
    pub reserved_frame: [u8; 66],
    /// Number of [`super::CommitReplyEntry`] entries in the body, at least 1.
    pub entry_count: u32,
    /// Bytes 132..256. Zero.
    pub reserved: [u8; 124],
}

const _: () = {
    assert!(size_of::<CommitReplyHeader>() == HEADER_SIZE);
    assert!(offset_of!(CommitReplyHeader, entry_count) == 128);
    assert!(offset_of!(CommitReplyHeader, reserved) + size_of::<[u8; 124]>() == HEADER_SIZE);
};

impl ConsensusHeader for CommitReplyHeader {
    const FRAME_SEALED: bool = true;
    const COMMAND: Command = Command::CommitReply;

    fn checksum(&self) -> u128 {
        self.checksum
    }
    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        Operation::Reserved
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Self::COMMAND {
            return Err(ConsensusError::InvalidCommand {
                expected: Self::COMMAND,
                found: self.command,
            });
        }
        if self.release != 0 {
            return Err(ConsensusError::InvalidField("release != 0".to_string()));
        }
        validate_batch_size::<super::CommitReplyEntry>(self.size, self.entry_count)
    }
}

/// A batch holds at least one entry, and its size matches its entry count.
/// A revision 1 frame fails here: its bytes at the count either read zero or
/// name a count that does not match its 256-byte size.
fn validate_batch_size<E>(size: u32, entry_count: u32) -> Result<(), ConsensusError> {
    let expected = usize::try_from(entry_count)
        .ok()
        .filter(|count| *count > 0)
        .and_then(super::batch_frame_size::<E>);
    if expected != Some(size) {
        return Err(ConsensusError::InvalidField(format!(
            "batch of {entry_count} entries cannot be {size} bytes"
        )));
    }
    Ok(())
}

/// Correlates a replication checkpoint with the backup's contiguous prefixes.
///
/// Probes must stay ordered with prepares on the sender's queue, so a reply
/// proves that the backup consumed every frame sent before its probe. That FIFO
/// position, not an op, releases transport credit. Progress never counts toward
/// a commit quorum.
/// Replies echo the nonce and observed op. `held_op` is the end of the prefix
/// that the backup holds with proof in the current view, so the primary finds
/// replication gaps from it. `received_op <= held_op` is the part of that
/// prefix that meets the prepare acknowledgment rules, and `ready` certifies it. Probes advertise the primary's applied frontier for retention
/// fallback.
///
/// Recovery probes (kind 2) and replies (kind 3) carry a 128-bit challenge
/// in `nonce` and `observed_op`. A reply echoes the challenge from the probe.
/// `retired_nodes` carries the nodes a metadata probe asks to retire, or the
/// nodes a reply's sender has retired.
///
/// Nodes using this message require a coordinated cluster upgrade.
#[repr(C)]
#[derive(Debug, Clone, Copy, CheckedBitPattern, NoUninit)]
pub struct PrepareProgressHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Unused: the frame is header-only.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Always [`HEADER_SIZE`]: the frame is header-only, and `validate` refuses any other size.
    pub size: u32,
    /// View of the sender in this group. A recovery reply carries its durable view.
    pub view: u32,
    /// Zero: the wire has no release channel. `validate` refuses any other value.
    pub release: u32,
    /// [`Command::PrepareProgress`]. `validate` refuses any other command.
    pub command: Command,
    /// Group member index of the sender.
    pub replica: u8,
    /// Reserved bytes 62..120 of the shared frame prefix. Zero.
    pub reserved_frame: [u8; 58],
    /// Configuration epoch of the sender's group, 0 for a static roster.
    pub configuration_epoch: u64,
    /// Probe id, echoed by the reply. The recovery kinds carry the low 64 bits of the 128-bit
    /// challenge here.
    pub nonce: u64,
    /// Consensus group id: [`METADATA_GROUP`](crate::namespace::METADATA_GROUP) for the metadata
    /// plane, otherwise the packed stream, topic and partition key of [`crate::namespace`].
    pub group: u64,
    /// Partition incarnation of the group, echoed by the reply.
    pub partition_incarnation: u64,
    /// Replication kinds: the op through which the primary sent prepares before this probe, or for
    /// a source primary's learner staging probe the active move `operation_id`, echoed by the
    /// reply. Recovery kinds: the high 64 bits of the challenge. Learner append kinds: the
    /// source's reserved append offset, echoed by the learner.
    pub observed_op: u64,
    /// Set by a reply: the end of the prefix that meets the prepare acknowledgment rules, at most
    /// `held_op`. A learner append frame carries the preceding segment start plus one,
    /// or zero for an empty history. Zero in the recovery kinds.
    pub received_op: u64,
    /// Set by a reply: the end of the prefix that the backup holds with proof in the current view.
    /// The primary finds replication gaps from it. A learner append frame carries the
    /// committed offset frontier. Zero in the recovery kinds.
    pub held_op: u64,
    /// Probe: the primary's applied frontier (`commit_min`), for retention fallback. The reply
    /// echoes it. Zero in the recovery kinds.
    pub commit_op: u64,
    /// [`Self::PROBE`], [`Self::REPLY`], [`Self::RECOVERY_PROBE`], [`Self::RECOVERY_REPLY`],
    /// [`Self::LEARNER_APPEND_PROBE`] or [`Self::LEARNER_APPEND_REPLY`].
    /// `validate` refuses any other value.
    pub kind: u8,
    /// 0 or 1. A reply sets 1 when it certifies `received_op`, and a recovery reply when the
    /// sender's storage is trusted. Recovery and learner append probes send 0. A learner append
    /// reply sends 1 after the learner proves the challenged position on disk.
    pub ready: u8,
    /// Recovery replies only, see [`Self::NO_HISTORY_RECORD`],
    /// [`Self::HISTORY_MISSING`] and [`Self::COPY_GONE`].
    pub recovery_flags: u8,
    /// Zero padding that aligns `incarnation` to 16 bytes.
    pub reserved_gap: [u8; 5],
    /// Recovery kinds only: the sender's per-boot incarnation. A probe whose
    /// challenge differs from it asks which incarnation the receiver runs.
    pub incarnation: u128,
    /// Recovery kinds only, a bitmask of node ids: in a metadata probe the nodes
    /// it asks the receiver to retire as lost, in a reply the nodes its sender retired.
    pub retired_nodes: u32,
    /// Bytes 212..256. Zero.
    pub reserved: [u8; 44],
}

const _: () = {
    assert!(size_of::<PrepareProgressHeader>() == HEADER_SIZE);
    assert!(offset_of!(PrepareProgressHeader, nonce) == 128);
    assert!(offset_of!(PrepareProgressHeader, partition_incarnation) == 144);
    assert!(offset_of!(PrepareProgressHeader, kind) == 184);
    assert!(offset_of!(PrepareProgressHeader, recovery_flags) == 186);
    assert!(offset_of!(PrepareProgressHeader, incarnation) == 192);
    assert!(offset_of!(PrepareProgressHeader, retired_nodes) == 208);
    assert!(offset_of!(PrepareProgressHeader, reserved) + size_of::<[u8; 44]>() == HEADER_SIZE);
};

impl ConsensusHeader for PrepareProgressHeader {
    const FRAME_SEALED: bool = true;
    const COMMAND: Command = Command::PrepareProgress;

    fn checksum(&self) -> u128 {
        self.checksum
    }
    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        Operation::Reserved
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Self::COMMAND {
            return Err(ConsensusError::InvalidCommand {
                expected: Self::COMMAND,
                found: self.command,
            });
        }
        if usize::try_from(self.size) != Ok(HEADER_SIZE) {
            return Err(ConsensusError::InvalidField(
                "prepare_progress: invalid size".to_string(),
            ));
        }
        if self.release != 0 {
            return Err(ConsensusError::InvalidField("release != 0".to_string()));
        }
        let recovery = matches!(self.kind, Self::RECOVERY_PROBE | Self::RECOVERY_REPLY);
        let learner_append = self.is_learner_append();
        if self.kind > Self::LEARNER_APPEND_REPLY
            || self.ready > 1
            || (recovery
                && ((self.nonce == 0 && self.observed_op == 0)
                    || self.received_op != 0
                    || self.held_op != 0
                    || self.commit_op != 0
                    || self.incarnation == 0
                    || (self.kind == Self::RECOVERY_PROBE
                        && (self.ready != 0 || self.recovery_flags & !Self::STORAGE_EMPTY != 0))
                    || (self.kind == Self::RECOVERY_REPLY
                        && self.recovery_flags & Self::STORAGE_EMPTY != 0)))
            || (!recovery
                && (self.incarnation != 0 || self.recovery_flags != 0 || self.retired_nodes != 0))
            || (learner_append
                && (self.group == crate::namespace::METADATA_GROUP
                    || self.nonce == 0
                    || self.observed_op <= self.held_op
                    || self.received_op > self.held_op
                    || (self.kind == Self::LEARNER_APPEND_REPLY) != (self.replica == u8::MAX)
                    || self.ready != u8::from(self.kind == Self::LEARNER_APPEND_REPLY)))
            || self.recovery_flags
                & !(Self::NO_HISTORY_RECORD
                    | Self::HISTORY_MISSING
                    | Self::COPY_GONE
                    | Self::STORAGE_EMPTY)
                != 0
        {
            return Err(ConsensusError::InvalidField(
                "prepare_progress: invalid fields".to_string(),
            ));
        }
        Ok(())
    }
}

impl PrepareProgressHeader {
    /// [`Self::kind`] of a replication progress probe, from the primary.
    pub const PROBE: u8 = 0;
    /// A backup's answer to a [`Self::PROBE`] or a partition learner's
    /// staging readiness report (`replica = 255`): `ready = 1` confirms its
    /// durable applied prefix, while `ready = 0` with zeroed `held_op` and
    /// `received_op` withdraws readiness.
    pub const REPLY: u8 = 1;
    /// [`Self::kind`] of a storage recovery probe, which carries a 128-bit challenge.
    pub const RECOVERY_PROBE: u8 = 2;
    /// [`Self::kind`] of the answer to a [`Self::RECOVERY_PROBE`], which echoes its challenge.
    pub const RECOVERY_REPLY: u8 = 3;
    /// Challenge from a singleton source primary to its partition learner.
    /// `commit_op` is the exact durable applied op to prove, and `observed_op`
    /// is the source's reserved append position, not an op. `nonce` binds the
    /// reply to this cut attempt. `held_op` is the committed next offset.
    /// `received_op` is the sealed predecessor's start plus one or zero for none.
    pub const LEARNER_APPEND_PROBE: u8 = 4;
    /// A learner (`replica = 255`) proved the challenged op and append position
    /// on its own disk. Echoes the probe's witness and nonce with `ready = 1`.
    pub const LEARNER_APPEND_REPLY: u8 = 5;
    /// [`Self::recovery_flags`] bit: the sender's copy can have acknowledged nothing.
    pub const NO_HISTORY_RECORD: u8 = 1;
    /// [`Self::recovery_flags`] bit: the sender's copy cannot serve its history yet.
    pub const HISTORY_MISSING: u8 = 1 << 1;
    /// [`Self::recovery_flags`] bit: the sender's disk began after the partition
    /// was created and holds no record of it.
    pub const COPY_GONE: u8 = 1 << 2;
    /// [`Self::recovery_flags`] bit of a metadata probe: the sender's metadata
    /// store held nothing when it booted.
    pub const STORAGE_EMPTY: u8 = 1 << 3;

    /// Whether this frame is a singleton partition handover append check.
    #[must_use]
    pub const fn is_learner_append(&self) -> bool {
        matches!(
            self.kind,
            Self::LEARNER_APPEND_PROBE | Self::LEARNER_APPEND_REPLY
        )
    }

    /// Store a 128-bit recovery challenge: the low 64 bits in `nonce`, the high 64 bits in
    /// `observed_op`. The inverse of [`Self::recovery_challenge`].
    pub const fn set_recovery_challenge(&mut self, challenge: u128) {
        let bytes = challenge.to_le_bytes();
        let (words, _) = bytes.as_chunks::<8>();
        self.nonce = u64::from_le_bytes(words[0]);
        self.observed_op = u64::from_le_bytes(words[1]);
    }

    /// The 128-bit challenge a recovery frame carries in `nonce` and `observed_op`.
    #[must_use]
    pub fn recovery_challenge(&self) -> u128 {
        (u128::from(self.observed_op) << 64) | u128::from(self.nonce)
    }
}

// StartViewChangeHeader - failure detection (header-only)

/// Replica suspects primary failure. Header-only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
#[repr(C)]
pub struct StartViewChangeHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Unused: the frame is header-only.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Total frame length in bytes. The frame is header-only, so [`HEADER_SIZE`].
    pub size: u32,
    /// The view that the sender proposes to move to.
    pub view: u32,
    /// Zero: the wire has no release channel. `validate` refuses any other value.
    pub release: u32,
    /// [`Command::StartViewChange`]. `validate` refuses any other command.
    pub command: Command,
    /// Group member index of the sender.
    pub replica: u8,
    /// Reserved bytes 62..120 of the shared frame prefix. Zero.
    pub reserved_frame: [u8; 58],
    /// Configuration epoch of the sender's group, 0 for a static roster.
    pub configuration_epoch: u64,

    /// Consensus group id: [`METADATA_GROUP`](crate::namespace::METADATA_GROUP) for the metadata
    /// plane, otherwise the packed stream, topic and partition key of [`crate::namespace`].
    pub group: u64,
    /// Partition incarnation of the group. It fences frames of an old partition history.
    pub partition_incarnation: u64,
    /// Bytes 144..256. Zero.
    pub reserved: [u8; 112],
}
const _: () = {
    assert!(size_of::<StartViewChangeHeader>() == HEADER_SIZE);
    assert!(
        offset_of!(StartViewChangeHeader, group)
            == offset_of!(StartViewChangeHeader, configuration_epoch) + size_of::<u64>()
    );
    assert!(offset_of!(StartViewChangeHeader, reserved) + size_of::<[u8; 112]>() == HEADER_SIZE);
    assert!(offset_of!(StartViewChangeHeader, partition_incarnation) == 136);
};

impl ConsensusHeader for StartViewChangeHeader {
    const FRAME_SEALED: bool = true;

    const COMMAND: Command = Command::StartViewChange;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        Operation::Reserved
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::StartViewChange {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::StartViewChange,
                found: self.command,
            });
        }
        if self.release != 0 {
            return Err(ConsensusError::InvalidField("release != 0".to_string()));
        }
        Ok(())
    }
}

// DoViewChangeHeader - view change vote with log suffix

/// Replica -> replicas: vote for view change, carrying a log-header suffix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
#[repr(C)]
pub struct DoViewChangeHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Checksum of the body, the bytes from [`HEADER_SIZE`] up to `size`, where the sender seals
    /// it, and zero where it does not. The frame seal covers this field.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Total frame length in bytes: [`HEADER_SIZE`] plus a suffix of whole [`PrepareHeader`]s, at
    /// most [`DVC_HEADERS_MAX`].
    pub size: u32,
    /// The view that the vote is for. `validate` refuses a `log_view` above it.
    pub view: u32,
    /// Zero: the wire has no release channel. `validate` refuses any other value.
    pub release: u32,
    /// [`Command::DoViewChange`]. `validate` refuses any other command.
    pub command: Command,
    /// Group member index of the sender.
    pub replica: u8,
    /// Reserved bytes 62..120 of the shared frame prefix. Zero.
    pub reserved_frame: [u8; 58],
    /// Configuration epoch of the sender's group, 0 for a static roster.
    pub configuration_epoch: u64,

    /// Highest op-number in this replica's log.
    pub op: u64,
    /// Highest committed op.
    pub commit: u64,
    /// Consensus group id: [`METADATA_GROUP`](crate::namespace::METADATA_GROUP) for the metadata
    /// plane, otherwise the packed stream, topic and partition key of [`crate::namespace`].
    pub group: u64,
    /// View when status was last normal (key for log selection).
    pub log_view: u32,
    /// Bit 0, [`Self::FLAG_UNTRUSTED_LOG`]: the sender recovered a `replicated`
    /// log after a restart and has not adopted a settled view since, so ops past
    /// its head may be ones it acknowledged and lost. Such a log can neither be
    /// canonical nor nack anything while a quorum of trusted senders reports.
    ///
    /// Bit 1, [`Self::FLAG_LOG_SCANNED`]: the sender built this vote from its
    /// own journal. Only this bit tells the log-less vote of a replica barred
    /// from electing from a vote over an empty journal.
    ///
    /// Bit 2, [`Self::FLAG_NO_HISTORY_RECORD`]: the sender's copy held no record
    /// that it could have acknowledged anything. It then acknowledges nothing in
    /// a lower view, and a receiver drops the vote once it registers another
    /// life of the sender, so the claim holds at merge time.
    ///
    /// Bit 3, [`Self::FLAG_COPY_GONE`]: the sender's disk began after the
    /// partition was created and holds no record of it, so the copy was either
    /// lost with an earlier disk or never built. Unlike a copy that holds its
    /// record and is barred, it hides an acknowledgement only behind a storage
    /// fault.
    ///
    /// Carved from the head of the former `reserved` region. Zero reads as
    /// "trusted", which is what a build predating the flag sends, so the
    /// protection holds once every replica runs a build that sets it.
    ///
    /// Every bit is must-understand: `validate` rejects one outside
    /// [`Self::FLAGS_KNOWN`]. `reserved` is not checked, so a later field carved
    /// from it must be safe for an older receiver to ignore, or its release must
    /// forbid mixed versions (see `core/server/README.md`, Upgrading).
    pub flags: u8,
    /// Bytes 157..160. Zero. `validate` does not check it, so a field taken from it later must be
    /// safe for an older receiver to ignore.
    pub reserved: [u8; 3],
    /// The sender's per-boot incarnation. A receiver counts the vote only from
    /// the incarnation it registered for the sender.
    pub incarnation: u128,
    /// Bytes 176..216. Zero.
    pub reserved_tail: [u8; 40],
    /// Partition incarnation of the group. It fences frames of an old partition history.
    pub partition_incarnation: u64,
    /// Bit `i` set means the sender proves it never prepared suffix entry `i`, so
    /// that entry never reached a replication quorum through this replica. A new
    /// primary may truncate only once `quorum_nack_prepare` senders nack an entry;
    /// short of that it might be committed and must be preserved.
    ///
    /// A corrupt local entry is deliberately NOT nacked: the sender cannot tell a
    /// prepare it never saw from one it saw and lost, and only the former is proof.
    /// Silence costs availability; a false nack costs data.
    ///
    /// Carved from the tail of the former `reserved` region, with `present_bitset`
    /// LAST so both land 16-aligned with no padding and `op`/`commit`/`group`/
    /// `log_view` keep their offsets. A sender with nothing to nack sends zeros,
    /// decoding as "nacks nothing": safe, since that can only slow a view change.
    pub nack_bitset: u128,
    /// Bit `i` set means the sender can serve the BODY of suffix entry `i`, not just
    /// its header. The new primary needs one such sender per surviving entry, since
    /// a header whose body it cannot fetch is an entry it can never commit.
    ///
    /// Zero from a sender offering nothing, reading as "offers no bodies": safe,
    /// since the new primary waits rather than adopting an entry it cannot complete.
    pub present_bitset: u128,
}
const _: () = {
    assert!(size_of::<DoViewChangeHeader>() == HEADER_SIZE);
    assert!(
        offset_of!(DoViewChangeHeader, op)
            == offset_of!(DoViewChangeHeader, configuration_epoch) + size_of::<u64>()
    );
    // op/commit/group/log_view keep their pre-bitset offsets.
    assert!(offset_of!(DoViewChangeHeader, op) == 128);
    assert!(offset_of!(DoViewChangeHeader, commit) == 136);
    assert!(offset_of!(DoViewChangeHeader, group) == 144);
    assert!(offset_of!(DoViewChangeHeader, log_view) == 152);
    assert!(offset_of!(DoViewChangeHeader, flags) == 156);
    assert!(offset_of!(DoViewChangeHeader, reserved) == 157);
    assert!(offset_of!(DoViewChangeHeader, incarnation) == 160);
    assert!(offset_of!(DoViewChangeHeader, reserved_tail) == 176);
    // Both bitsets are last and 16-aligned, so the struct has no padding
    // (`NoUninit` would reject any).
    assert!(offset_of!(DoViewChangeHeader, nack_bitset) % 16 == 0);
    assert!(offset_of!(DoViewChangeHeader, present_bitset) % 16 == 0);
    assert!(
        offset_of!(DoViewChangeHeader, nack_bitset)
            == offset_of!(DoViewChangeHeader, partition_incarnation) + size_of::<u64>()
    );
    assert!(offset_of!(DoViewChangeHeader, present_bitset) + size_of::<u128>() == HEADER_SIZE);
    assert!(offset_of!(DoViewChangeHeader, partition_incarnation) == 216);
    assert!(offset_of!(DoViewChangeHeader, reserved_tail) + size_of::<[u8; 40]>() == 216);
};

/// Suffix headers a `DoViewChange` may carry: one bit per entry in each of the two
/// `u128` bitsets.
///
/// Mirrors `consensus::DVC_HEADERS_MAX` as a literal so this crate need not depend
/// on the consensus crate, as with `REPLICAS_MAX` in [`EvictionHeader::new`].
pub const DVC_HEADERS_MAX: usize = 128;

impl ConsensusHeader for DoViewChangeHeader {
    const FRAME_SEALED: bool = true;

    const COMMAND: Command = Command::DoViewChange;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        Operation::Reserved
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::DoViewChange {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::DoViewChange,
                found: self.command,
            });
        }
        if self.release != 0 {
            return Err(ConsensusError::InvalidField(
                "release must be 0".to_string(),
            ));
        }
        if self.log_view > self.view {
            return Err(ConsensusError::InvalidField(
                "log_view cannot exceed view".to_string(),
            ));
        }
        if self.commit > self.op {
            return Err(ConsensusError::InvalidField(
                "commit cannot exceed op".to_string(),
            ));
        }
        // A bit this build cannot read may carry a claim the merge must honor, and
        // reading past it could seat an untrusted log as canonical. Dropping the
        // vote costs only availability.
        if self.flags & !Self::FLAGS_KNOWN != 0 {
            return Err(ConsensusError::InvalidField(format!(
                "do_view_change: unknown flag bits {:#04x}",
                self.flags & !Self::FLAGS_KNOWN
            )));
        }
        let suffix_len = self.suffix_len()?;
        // Bits past the suffix describe entries never sent: unchecked, a peer could
        // smuggle a nack for an op the new primary would then truncate.
        if suffix_len < DVC_HEADERS_MAX {
            let beyond = !((1u128 << suffix_len) - 1);
            if self.nack_bitset & beyond != 0 || self.present_bitset & beyond != 0 {
                return Err(ConsensusError::InvalidField(format!(
                    "do_view_change: bitset bits set past the {suffix_len}-entry suffix"
                )));
            }
        }
        Ok(())
    }
}

impl DoViewChangeHeader {
    /// See [`Self::flags`].
    pub const FLAG_UNTRUSTED_LOG: u8 = 1;
    /// See [`Self::flags`].
    pub const FLAG_LOG_SCANNED: u8 = 1 << 1;
    /// See [`Self::flags`].
    pub const FLAG_NO_HISTORY_RECORD: u8 = 1 << 2;
    /// See [`Self::flags`].
    pub const FLAG_COPY_GONE: u8 = 1 << 3;
    /// Every flag bit this build understands.
    pub const FLAGS_KNOWN: u8 = Self::FLAG_UNTRUSTED_LOG
        | Self::FLAG_LOG_SCANNED
        | Self::FLAG_NO_HISTORY_RECORD
        | Self::FLAG_COPY_GONE;

    /// Whether the sender marked its log untrusted. See [`Self::flags`].
    #[must_use]
    pub const fn untrusted_log(&self) -> bool {
        self.flags & Self::FLAG_UNTRUSTED_LOG != 0
    }

    /// Whether the sender built the vote from its own journal. See [`Self::flags`].
    #[must_use]
    pub const fn log_scanned(&self) -> bool {
        self.flags & Self::FLAG_LOG_SCANNED != 0
    }

    /// Whether the sender holds no history record. See [`Self::flags`].
    #[must_use]
    pub const fn no_history_record(&self) -> bool {
        self.flags & Self::FLAG_NO_HISTORY_RECORD != 0
    }

    /// Whether the sender's copy is gone from its disk. See [`Self::flags`].
    #[must_use]
    pub const fn copy_gone(&self) -> bool {
        self.flags & Self::FLAG_COPY_GONE != 0
    }

    /// Number of `PrepareHeader`s in the body.
    ///
    /// Zero is valid and means "no suffix": a replica with nothing uncommitted
    /// contributes numbers only.
    ///
    /// # Errors
    /// [`ConsensusError::InvalidField`] when `size` is short of the header, is not a
    /// whole number of headers, or exceeds what the bitsets can address.
    pub fn suffix_len(&self) -> Result<usize, ConsensusError> {
        suffix_len_of("do_view_change", self.size)
    }
}

/// Body length of a suffix-carrying control frame, in whole [`PrepareHeader`]s.
///
/// Shared by `DoViewChange` and `StartView`: same layout, same `DVC_HEADERS_MAX`
/// bound. `frame` only names the sender in the error text.
///
/// # Errors
/// [`ConsensusError::InvalidField`] when `size` is short of the header, is not a
/// whole number of headers, or exceeds what a view change can address.
fn suffix_len_of(frame: &str, size: u32) -> Result<usize, ConsensusError> {
    let size = size as usize;
    let Some(body_len) = size.checked_sub(HEADER_SIZE) else {
        return Err(ConsensusError::InvalidField(format!(
            "{frame}: size {size} is shorter than the {HEADER_SIZE}-byte header"
        )));
    };
    if body_len % HEADER_SIZE != 0 {
        return Err(ConsensusError::InvalidField(format!(
            "{frame}: body of {body_len} bytes is not a whole number of headers"
        )));
    }
    let suffix_len = body_len / HEADER_SIZE;
    if suffix_len > DVC_HEADERS_MAX {
        return Err(ConsensusError::InvalidField(format!(
            "{frame}: {suffix_len} suffix entries exceeds the maximum {DVC_HEADERS_MAX}"
        )));
    }
    Ok(suffix_len)
}

// StartViewHeader - new view announcement with log suffix

/// New primary -> replicas: start a new view, with an optional log-header suffix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
#[repr(C)]
pub struct StartViewHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Checksum of the body, the bytes from [`HEADER_SIZE`] up to `size`, where the sender seals
    /// it, and zero where it does not. The frame seal covers this field.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Total frame length in bytes: [`HEADER_SIZE`] plus a suffix of whole [`PrepareHeader`]s, at
    /// most [`DVC_HEADERS_MAX`].
    pub size: u32,
    /// The new view.
    pub view: u32,
    /// Zero: the wire has no release channel. `validate` refuses any other value.
    pub release: u32,
    /// [`Command::StartView`]. `validate` refuses any other command.
    pub command: Command,
    /// Group member index of the new primary.
    pub replica: u8,
    /// Reserved bytes 62..120 of the shared frame prefix. Zero.
    pub reserved_frame: [u8; 58],
    /// Configuration epoch of the sender's group, 0 for a static roster.
    pub configuration_epoch: u64,

    /// Highest op in the new primary's log.
    pub op: u64,
    /// max(commit) from all DVCs.
    pub commit: u64,
    /// Consensus group id: [`METADATA_GROUP`](crate::namespace::METADATA_GROUP) for the metadata
    /// plane, otherwise the packed stream, topic and partition key of [`crate::namespace`].
    pub group: u64,
    /// Partition incarnation of the group. It fences frames of an old partition history.
    pub partition_incarnation: u64,
    /// Bytes 160..240. Zero.
    pub reserved: [u8; 80],
    /// Sender's incarnation, echoed from the `RequestStartView` this answers so a
    /// recovering replica can prove the reply post-dates its restart (see
    /// `RequestStartViewHeader::incarnation`). `0` on an unsolicited `StartView`
    /// (a normal view-change completion), which carries no freshness claim.
    ///
    /// Carved from the tail of the former `reserved` region and placed LAST so it
    /// lands 16-aligned with no padding WITHOUT moving `op`/`commit`/`group`.
    /// Zero is "no claim", which is what `handle_start_view` keys on and what the
    /// unsolicited completion path sends. NOT mixed-version tolerance: the frame seal
    /// drops a pre-seal peer before any field is read (see this module's header).
    pub incarnation: u128,
}
const _: () = {
    assert!(size_of::<StartViewHeader>() == HEADER_SIZE);
    // op/commit/group keep their pre-incarnation offsets.
    assert!(
        offset_of!(StartViewHeader, op)
            == offset_of!(StartViewHeader, configuration_epoch) + size_of::<u64>()
    );
    // `incarnation` is last and 16-aligned, so the struct has no padding.
    assert!(offset_of!(StartViewHeader, incarnation) + size_of::<u128>() == HEADER_SIZE);
    assert!(offset_of!(StartViewHeader, incarnation) % 16 == 0);
    assert!(offset_of!(StartViewHeader, partition_incarnation) == 152);
    assert!(
        offset_of!(StartViewHeader, reserved) + size_of::<[u8; 80]>()
            == offset_of!(StartViewHeader, incarnation)
    );
};

impl ConsensusHeader for StartViewHeader {
    const FRAME_SEALED: bool = true;

    const COMMAND: Command = Command::StartView;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        Operation::Reserved
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::StartView {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::StartView,
                found: self.command,
            });
        }
        if self.release != 0 {
            return Err(ConsensusError::InvalidField(
                "release must be 0".to_string(),
            ));
        }
        if self.commit > self.op {
            return Err(ConsensusError::InvalidField(
                "commit cannot exceed op".to_string(),
            ));
        }
        let _: usize = self.suffix_len()?;
        Ok(())
    }
}

impl StartViewHeader {
    /// Number of `PrepareHeader`s in the body: the view's suffix, high-to-low op
    /// from `op` down toward `commit`.
    ///
    /// Zero means numbers only, which is what the probe-answer path sends. A backup
    /// then falls back to trusting `op`.
    ///
    /// # Errors
    /// [`ConsensusError::InvalidField`] when `size` is short of the header, is not a
    /// whole number of headers, or exceeds what a view change can address.
    pub fn suffix_len(&self) -> Result<usize, ConsensusError> {
        suffix_len_of("start_view", self.size)
    }
}

// RequestStartViewHeader - restarted replica asking for the current view

/// Recovering replica -> all replicas: resend me the current `StartView`.
///
/// Header-only; only the current view's primary answers, with a targeted
/// `StartView`. Adoption is fenced by the receiver's view monotonicity and the
/// sender-is-primary check; `incarnation` additionally proves the reply
/// post-dates this replica's restart, so a `StartView` from a previous
/// incarnation still in flight cannot be adopted (see the `handle_start_view`
/// recovering-status guard).
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
#[repr(C)]
pub struct RequestStartViewHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Unused: the frame is header-only.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Total frame length in bytes. The frame is header-only, so [`HEADER_SIZE`].
    pub size: u32,
    /// The requester's view. Peers use it to fence stale duplicates.
    pub view: u32,
    /// Zero: the wire has no release channel. `validate` refuses any other value.
    pub release: u32,
    /// [`Command::RequestStartView`]. `validate` refuses any other command.
    pub command: Command,
    /// Group member index of the requester.
    pub replica: u8,
    /// Reserved bytes 62..120 of the shared frame prefix. Zero.
    pub reserved_frame: [u8; 58],
    /// Configuration epoch of the sender's group, 0 for a static roster.
    pub configuration_epoch: u64,

    /// Consensus group id: [`METADATA_GROUP`](crate::namespace::METADATA_GROUP) for the metadata
    /// plane, otherwise the packed stream, topic and partition key of [`crate::namespace`].
    pub group: u64,
    /// Partition incarnation of the group. It fences frames of an old partition history.
    pub partition_incarnation: u64,
    /// Bytes 144..240. Zero.
    pub reserved: [u8; 96],
    /// The requester's per-boot incarnation, echoed back in the answering
    /// `StartView` so a reply from a previous incarnation is detectable.
    ///
    /// Carved from the tail of the former `reserved` region and placed LAST so it
    /// lands 16-aligned with no padding WITHOUT moving `group`. Zero is "no claim
    /// to echo"; see [`StartViewHeader::incarnation`] on why that is not
    /// mixed-version tolerance.
    pub incarnation: u128,
}
const _: () = {
    assert!(size_of::<RequestStartViewHeader>() == HEADER_SIZE);
    // group keeps its pre-incarnation offset.
    assert!(
        offset_of!(RequestStartViewHeader, group)
            == offset_of!(RequestStartViewHeader, configuration_epoch) + size_of::<u64>()
    );
    // `incarnation` is last and 16-aligned, so the struct has no padding.
    assert!(offset_of!(RequestStartViewHeader, incarnation) + size_of::<u128>() == HEADER_SIZE);
    assert!(offset_of!(RequestStartViewHeader, incarnation) % 16 == 0);
    assert!(offset_of!(RequestStartViewHeader, partition_incarnation) == 136);
    assert!(
        offset_of!(RequestStartViewHeader, reserved) + size_of::<[u8; 96]>()
            == offset_of!(RequestStartViewHeader, incarnation)
    );
};

impl ConsensusHeader for RequestStartViewHeader {
    const FRAME_SEALED: bool = true;

    const COMMAND: Command = Command::RequestStartView;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        Operation::Reserved
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::RequestStartView {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::RequestStartView,
                found: self.command,
            });
        }
        if self.release != 0 {
            return Err(ConsensusError::InvalidField(
                "release must be 0".to_string(),
            ));
        }
        Ok(())
    }
}

// RequestPreparesHeader - ask a peer for a range of committed prepares

/// Recovering/holed replica -> a Normal peer: request a repair stream.
///
/// Sent to the primary first. Asks for the journaled prepares in
/// `[from_op, to_op]` for `group`. Header-only. The peer answers with
/// `RepairPrepare` frames in op order, terminated by `RepairDone` or
/// `RangeEvicted`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
#[repr(C)]
pub struct RequestPreparesHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Unused: the frame is header-only.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Total frame length in bytes. The frame is header-only, so [`HEADER_SIZE`].
    pub size: u32,
    /// View of the sender in this group.
    pub view: u32,
    /// Zero: the wire has no release channel (see the module docs).
    pub release: u32,
    /// [`Command::RequestPrepares`]. `validate` refuses any other command.
    pub command: Command,
    /// Group member index of the requester.
    pub replica: u8,
    /// Reserved bytes 62..120 of the shared frame prefix. Zero.
    pub reserved_frame: [u8; 58],
    /// Configuration epoch of the sender's group, 0 for a static roster.
    pub configuration_epoch: u64,

    /// Repair request id. The `RepairDone` or `RangeEvicted` frame that ends the stream echoes it.
    pub nonce: u128,
    /// First op of the requested range, from 1. `validate` refuses 0 and a `from_op` above `to_op`.
    pub from_op: u64,
    /// Last op of the requested range, inclusive.
    pub to_op: u64,
    /// Consensus group id: [`METADATA_GROUP`](crate::namespace::METADATA_GROUP) for the metadata
    /// plane, otherwise the packed stream, topic and partition key of [`crate::namespace`].
    pub group: u64,
    /// Partition incarnation of the group. It fences frames of an old partition history.
    pub partition_incarnation: u64,
    /// Bytes 176..256. Zero.
    pub reserved: [u8; 80],
}
const _: () = {
    assert!(size_of::<RequestPreparesHeader>() == HEADER_SIZE);
    assert!(
        offset_of!(RequestPreparesHeader, nonce)
            == offset_of!(RequestPreparesHeader, configuration_epoch) + size_of::<u64>()
    );
    assert!(offset_of!(RequestPreparesHeader, reserved) + size_of::<[u8; 80]>() == HEADER_SIZE);
    assert!(offset_of!(RequestPreparesHeader, partition_incarnation) == 168);
};

impl ConsensusHeader for RequestPreparesHeader {
    const FRAME_SEALED: bool = true;

    const COMMAND: Command = Command::RequestPrepares;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        Operation::Reserved
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::RequestPrepares {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::RequestPrepares,
                found: self.command,
            });
        }
        if self.from_op == 0 || self.from_op > self.to_op {
            return Err(ConsensusError::InvalidField(
                "repair range must be non-empty and 1-based".to_string(),
            ));
        }
        Ok(())
    }
}

// RepairRangeReplyHeader - RepairDone / RangeEvicted terminators

/// Serving peer -> requester: terminates a repair stream.
///
/// As `RepairDone`, `through_op` is the last op served. As `RangeEvicted`,
/// `retained_from` is the peer's oldest retained op -- everything older must
/// come from bulk state sync (phase 3). One layout serves both commands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
#[repr(C)]
pub struct RepairRangeReplyHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Checksum of the body, the bytes from [`HEADER_SIZE`] up to `size`, where the sender seals
    /// it, and zero where it does not. The frame seal covers this field.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Total frame length in bytes: [`HEADER_SIZE`] plus the body.
    pub size: u32,
    /// View of the sender in this group.
    pub view: u32,
    /// Zero: the wire has no release channel (see the module docs).
    pub release: u32,
    /// [`Command::RepairDone`] or [`Command::RangeEvicted`]: one layout serves both. `validate`
    /// refuses any other command.
    pub command: Command,
    /// Group member index of the sender.
    pub replica: u8,
    /// Reserved bytes 62..120 of the shared frame prefix. Zero.
    pub reserved_frame: [u8; 58],
    /// Configuration epoch of the sender's group, 0 for a static roster.
    pub configuration_epoch: u64,

    /// Echo of the [`RequestPreparesHeader::nonce`] that this frame answers.
    pub nonce: u128,
    /// `RepairDone`: last op served. `RangeEvicted`: oldest retained op.
    pub op: u64,
    /// Consensus group id: [`METADATA_GROUP`](crate::namespace::METADATA_GROUP) for the metadata
    /// plane, otherwise the packed stream, topic and partition key of [`crate::namespace`].
    pub group: u64,
    /// Partition incarnation of the group. It fences frames of an old partition history.
    pub partition_incarnation: u64,
    /// Bytes 168..256. Zero.
    pub reserved: [u8; 88],
}
const _: () = {
    assert!(size_of::<RepairRangeReplyHeader>() == HEADER_SIZE);
    assert!(
        offset_of!(RepairRangeReplyHeader, nonce)
            == offset_of!(RepairRangeReplyHeader, configuration_epoch) + size_of::<u64>()
    );
    assert!(offset_of!(RepairRangeReplyHeader, reserved) + size_of::<[u8; 88]>() == HEADER_SIZE);
    assert!(offset_of!(RepairRangeReplyHeader, partition_incarnation) == 160);
};

impl ConsensusHeader for RepairRangeReplyHeader {
    const FRAME_SEALED: bool = true;

    const COMMAND: Command = Command::RepairDone;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    // One layout, two commands: `RepairDone` terminates a stream,
    // `RangeEvicted` prefixes it. Without this widening, `try_into_typed`
    // rejects `RangeEvicted` frames before `validate` ever sees them.
    fn accepts(command: Command) -> bool {
        command == Command::RepairDone || command == Command::RangeEvicted
    }
    fn operation(&self) -> Operation {
        Operation::Reserved
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::RepairDone && self.command != Command::RangeEvicted {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::RepairDone,
                found: self.command,
            });
        }
        Ok(())
    }
}

// State transfer: descriptor + chunk pull frames.
//
// Plane-agnostic: the descriptor's BODY carries a state manifest (see the
// consensus crate's `state_manifest`) listing N artifacts, and the chunk
// frames address bytes by `(manifest index, offset)`. The metadata plane
// ships two artifacts (snapshot + client table); the partition plane ships
// its own set (segment logs, offsets) through the same frames.

// RequestStateTransferHeader - restarted replica -> current primary

/// Ask the current primary for a state-transfer target descriptor.
///
/// Answered with `StateTransferTarget`. Sent by a restarted replica after it
/// adopts a view from a live primary; `nonce` correlates the whole transfer
/// session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
#[repr(C)]
pub struct RequestStateTransferHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Unused: the frame is header-only.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Always [`HEADER_SIZE`]: the frame is header-only, and `validate` refuses any other size.
    pub size: u32,
    /// View of the sender in this group.
    pub view: u32,
    /// Zero: the wire has no release channel (see the module docs).
    pub release: u32,
    /// [`Command::RequestStateTransfer`]. `validate` refuses any other command.
    pub command: Command,
    /// Group member index of the requester.
    pub replica: u8,
    /// Reserved bytes 62..120 of the shared frame prefix. Zero.
    pub reserved_frame: [u8; 58],
    /// Configuration epoch of the sender's group, 0 for a static roster.
    pub configuration_epoch: u64,

    /// Transfer session id, minted by the requester. Every frame of the transfer carries it.
    pub nonce: u128,
    /// Consensus group id: [`METADATA_GROUP`](crate::namespace::METADATA_GROUP) for the metadata
    /// plane, otherwise the packed stream, topic and partition key of [`crate::namespace`].
    pub group: u64,
    /// Partition incarnation of the group. It fences frames of an old partition history.
    pub partition_incarnation: u64,
    /// Bytes 160..256. Zero.
    pub reserved: [u8; 96],
}
const _: () = {
    assert!(size_of::<RequestStateTransferHeader>() == HEADER_SIZE);
    assert!(
        offset_of!(RequestStateTransferHeader, nonce)
            == offset_of!(RequestStateTransferHeader, configuration_epoch) + size_of::<u64>()
    );
    assert!(
        offset_of!(RequestStateTransferHeader, reserved) + size_of::<[u8; 96]>() == HEADER_SIZE
    );
    assert!(offset_of!(RequestStateTransferHeader, partition_incarnation) == 152);
};

impl ConsensusHeader for RequestStateTransferHeader {
    const FRAME_SEALED: bool = true;

    const COMMAND: Command = Command::RequestStateTransfer;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        Operation::Reserved
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "`HEADER_SIZE` is 256 bytes, which fits in u32"
    )]
    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::RequestStateTransfer {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::RequestStateTransfer,
                found: self.command,
            });
        }
        // Header-only frame, so the size is fully determined. `EvictionHeader`
        // pins the same way; the generic `Message::try_from` bound makes this
        // safe either way, but a validate that checks what it can keeps the
        // surface uniform across frames.
        if self.size as usize != HEADER_SIZE {
            return Err(ConsensusError::InvalidSize {
                expected: HEADER_SIZE as u32,
                found: self.size,
            });
        }
        Ok(())
    }
}

// StateTransferTargetHeader - serving primary -> requester

/// The transfer target descriptor.
///
/// The artifact list rides the BODY as an encoded state manifest (`size`
/// spans header + manifest); the header carries only the session nonce and
/// the serving peer's applied frontier. `available == 0` means the serving
/// peer cannot serve right now (not a caught-up primary, or it has never
/// checkpointed, so the requester's journal repair can cover the whole gap)
/// and the frame is header-only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
#[repr(C)]
pub struct StateTransferTargetHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Checksum of the body, the bytes from [`HEADER_SIZE`] up to `size`, where the sender seals
    /// it, and zero where it does not. The frame seal covers this field.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Total frame length in bytes: [`HEADER_SIZE`] plus the state manifest. Exactly
    /// [`HEADER_SIZE`] on a refusal (`available == 0`).
    pub size: u32,
    /// View of the sender in this group. A partition offer repeated under the same nonce
    /// carries the view that first served it instead, beside the sender's current
    /// `commit_max`: the offer holds ops through a commit of that view.
    pub view: u32,
    /// Zero: the wire has no release channel (see the module docs).
    pub release: u32,
    /// [`Command::StateTransferTarget`]. `validate` refuses any other command.
    pub command: Command,
    /// Group member index of the sender.
    pub replica: u8,
    /// Reserved bytes 62..120 of the shared frame prefix. Zero.
    pub reserved_frame: [u8; 58],
    /// Configuration epoch of the sender's group, 0 for a static roster.
    pub configuration_epoch: u64,

    /// Echo of the [`RequestStateTransferHeader::nonce`] that this descriptor answers.
    pub nonce: u128,
    /// Serving primary's applied frontier (`commit_min`) when the descriptor
    /// was built. The receiver's tail repair targets past this.
    pub commit_op: u64,
    /// Consensus group id: [`METADATA_GROUP`](crate::namespace::METADATA_GROUP) for the metadata
    /// plane, otherwise the packed stream, topic and partition key of [`crate::namespace`].
    pub group: u64,
    /// 1 when the body carries the state manifest, 0 for a header-only refusal. `validate` refuses
    /// any other value.
    pub available: u8,
    /// Set on an `available == 0` refusal that means "not right now" rather than
    /// "this node is broken".
    ///
    /// Partition receivers re-arm without charging exponential failure backoff.
    /// Metadata receivers awaiting a descriptor retain their session and retry
    /// on the normal interval while the peer's checkpoint writer is busy.
    ///
    /// This and `commit_max` below claim the HEAD of what used to be the
    /// reserved tail, so every pre-existing field keeps its published offset.
    /// Layout compatibility only: the size assert cannot catch an equal-size
    /// reshuffle, so a mid-struct insertion would silently move every field
    /// after it. It says nothing about the semantics of these two -- an older
    /// peer presents zeros here and serves no partition transfers at all.
    pub unavailable_transient: u8,
    /// Explicit padding so `commit_max` sits 8-aligned without the implicit
    /// padding `NoUninit` forbids.
    pub reserved_alignment: [u8; 6],
    /// Serving replica's `commit_max` when the descriptor was built.
    ///
    /// Read by the partition receiver only. Metadata receivers use `available`
    /// and `unavailable_transient` to select transfer retry or journal repair.
    ///
    /// A partition receiver refuses to accept an offer from a replica that
    /// knows LESS than it does:
    /// without this the descriptor carried no proof of the sender's own
    /// progress, and a phantom view-0 primary (a group whose directory vanished
    /// boots `init()` rather than `init_as_backup()`, comes up Normal at view 0,
    /// and an empty log is trivially caught up) could hand a data-holding
    /// rejoiner an empty offer that unlinks its chain.
    ///
    /// The rule holds only for the first acceptance. A repeat of the accepted
    /// offer under the same nonce carries the donor's progress at the repeat,
    /// which can trail what a newer primary told the receiver, and the
    /// receiver keeps the pull when the repeat names the same artifacts.
    pub commit_max: u64,
    /// Partition incarnation of the group. It fences frames of an old partition history.
    pub partition_incarnation: u64,
    /// Bytes 184..256. Zero.
    pub reserved: [u8; 72],
}
const _: () = {
    assert!(size_of::<StateTransferTargetHeader>() == HEADER_SIZE);
    assert!(
        offset_of!(StateTransferTargetHeader, nonce)
            == offset_of!(StateTransferTargetHeader, configuration_epoch) + size_of::<u64>()
    );
    // The pre-existing published offsets. New fields grow into the reserved
    // tail only; a change that moves one of these is a wire break.
    assert!(offset_of!(StateTransferTargetHeader, commit_op) == 144);
    assert!(offset_of!(StateTransferTargetHeader, group) == 152);
    assert!(offset_of!(StateTransferTargetHeader, available) == 160);
    assert!(offset_of!(StateTransferTargetHeader, unavailable_transient) == 161);
    assert!(offset_of!(StateTransferTargetHeader, commit_max) == 168);
    assert!(offset_of!(StateTransferTargetHeader, reserved) + size_of::<[u8; 72]>() == HEADER_SIZE);
    assert!(offset_of!(StateTransferTargetHeader, partition_incarnation) == 176);
};

impl ConsensusHeader for StateTransferTargetHeader {
    const FRAME_SEALED: bool = true;

    const COMMAND: Command = Command::StateTransferTarget;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        Operation::Reserved
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::StateTransferTarget {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::StateTransferTarget,
                found: self.command,
            });
        }
        if self.available > 1 {
            return Err(ConsensusError::InvalidField(
                "available must be 0 or 1".to_string(),
            ));
        }
        if self.unavailable_transient > 1 {
            return Err(ConsensusError::InvalidField(
                "unavailable_transient must be 0 or 1".to_string(),
            ));
        }
        // The flag qualifies a refusal, so it is meaningless on an offer. Inert
        // today (the receiver reads it only inside the `available == 0` arm),
        // rejected anyway because a self-contradictory descriptor says the
        // sender is not the build this field was designed for.
        if self.available == 1 && self.unavailable_transient == 1 {
            return Err(ConsensusError::InvalidField(
                "unavailable_transient must be 0 on an available offer".to_string(),
            ));
        }
        // Unavailable is a bare refusal; a manifest body on it would be
        // ambiguous (which offer would the chunks belong to?). An
        // `available == 1` body is left unbounded here on purpose: it carries
        // the state manifest, whose entry count and per-artifact/total lengths
        // are bounded where it is decoded (`STATE_MANIFEST_ENTRIES_MAX`, plus
        // the receiver's artifact caps), and the generic `Message::try_from`
        // bound already keeps `size` inside the frame.
        if self.available == 0 && self.size as usize != HEADER_SIZE {
            return Err(ConsensusError::InvalidField(
                "unavailable descriptor must be header-only".to_string(),
            ));
        }
        Ok(())
    }
}

// RequestStateChunkHeader - requester -> serving primary

/// Pull one bounded chunk of an artifact.
///
/// Lockstep per artifact: the requester keeps at most one chunk in flight,
/// so the bounded per-peer bus queue can never drop a burst tail.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
#[repr(C)]
pub struct RequestStateChunkHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Unused: the frame is header-only.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Always [`HEADER_SIZE`]: the frame is header-only, and `validate` refuses any other size.
    pub size: u32,
    /// View of the sender in this group.
    pub view: u32,
    /// Zero: the wire has no release channel (see the module docs).
    pub release: u32,
    /// [`Command::RequestStateChunk`]. `validate` refuses any other command.
    pub command: Command,
    /// Group member index of the requester.
    pub replica: u8,
    /// Reserved bytes 62..120 of the shared frame prefix. Zero.
    pub reserved_frame: [u8; 58],
    /// Configuration epoch of the sender's group, 0 for a static roster.
    pub configuration_epoch: u64,

    /// Transfer session id, see [`RequestStateTransferHeader::nonce`].
    pub nonce: u128,
    /// Byte offset of the requested chunk in the artifact.
    pub offset: u64,
    /// Consensus group id: [`METADATA_GROUP`](crate::namespace::METADATA_GROUP) for the metadata
    /// plane, otherwise the packed stream, topic and partition key of [`crate::namespace`].
    pub group: u64,
    /// Requested chunk length in bytes, nonzero. The serving node clamps it to its own chunk size
    /// and the bus limit.
    pub len: u32,
    /// Index into the offered state manifest. Range-checked by the serving
    /// handler against the cached offer (the header cannot know the count).
    pub artifact: u32,
    /// Partition incarnation of the group. It fences frames of an old partition history.
    pub partition_incarnation: u64,
    /// Bytes 176..256. Zero.
    pub reserved: [u8; 80],
}
const _: () = {
    assert!(size_of::<RequestStateChunkHeader>() == HEADER_SIZE);
    assert!(
        offset_of!(RequestStateChunkHeader, nonce)
            == offset_of!(RequestStateChunkHeader, configuration_epoch) + size_of::<u64>()
    );
    assert!(offset_of!(RequestStateChunkHeader, reserved) + size_of::<[u8; 80]>() == HEADER_SIZE);
    assert!(offset_of!(RequestStateChunkHeader, partition_incarnation) == 168);
};

impl ConsensusHeader for RequestStateChunkHeader {
    const FRAME_SEALED: bool = true;

    const COMMAND: Command = Command::RequestStateChunk;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        Operation::Reserved
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "`HEADER_SIZE` is 256 bytes, which fits in u32"
    )]
    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::RequestStateChunk {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::RequestStateChunk,
                found: self.command,
            });
        }
        if self.len == 0 {
            return Err(ConsensusError::InvalidField(
                "chunk len must be non-zero".to_string(),
            ));
        }
        // Header-only frame; the requested `len` describes the REPLY, which the
        // serving side clamps against its own chunk size and the bus ceiling.
        if self.size as usize != HEADER_SIZE {
            return Err(ConsensusError::InvalidSize {
                expected: HEADER_SIZE as u32,
                found: self.size,
            });
        }
        Ok(())
    }
}

// StateChunkHeader - serving primary -> requester (carries payload)

/// One chunk of artifact bytes at `offset`.
///
/// The payload rides the body (`size` spans header + payload). Transit
/// integrity is checked at the artifact level (descriptor checksums), not
/// per chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
#[repr(C)]
pub struct StateChunkHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Checksum of the body, the bytes from [`HEADER_SIZE`] up to `size`, where the sender seals
    /// it, and zero where it does not. The frame seal covers this field.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Total frame length in bytes: [`HEADER_SIZE`] plus the chunk payload. `validate` refuses a
    /// size below [`HEADER_SIZE`].
    pub size: u32,
    /// View of the sender in this group.
    pub view: u32,
    /// Zero: the wire has no release channel (see the module docs).
    pub release: u32,
    /// [`Command::StateChunk`]. `validate` refuses any other command.
    pub command: Command,
    /// Group member index of the sender.
    pub replica: u8,
    /// Reserved bytes 62..120 of the shared frame prefix. Zero.
    pub reserved_frame: [u8; 58],
    /// Configuration epoch of the sender's group, 0 for a static roster.
    pub configuration_epoch: u64,

    /// Transfer session id, see [`RequestStateTransferHeader::nonce`].
    pub nonce: u128,
    /// Byte offset of this chunk in the artifact. The body is the chunk.
    pub offset: u64,
    /// Consensus group id: [`METADATA_GROUP`](crate::namespace::METADATA_GROUP) for the metadata
    /// plane, otherwise the packed stream, topic and partition key of [`crate::namespace`].
    pub group: u64,
    /// Index into the offered state manifest. Range-checked by the receiving
    /// handler against its accepted manifest.
    pub artifact: u32,
    /// Bytes 164..248. Zero.
    pub reserved: [u8; 84],
    /// Partition incarnation of the group. It fences frames of an old partition history.
    pub partition_incarnation: u64,
}
const _: () = {
    assert!(size_of::<StateChunkHeader>() == HEADER_SIZE);
    assert!(
        offset_of!(StateChunkHeader, nonce)
            == offset_of!(StateChunkHeader, configuration_epoch) + size_of::<u64>()
    );
    assert!(
        offset_of!(StateChunkHeader, reserved) + size_of::<[u8; 84]>()
            == offset_of!(StateChunkHeader, partition_incarnation)
    );
    assert!(offset_of!(StateChunkHeader, partition_incarnation) == 248);
    assert!(offset_of!(StateChunkHeader, partition_incarnation) + size_of::<u64>() == HEADER_SIZE);
};

impl ConsensusHeader for StateChunkHeader {
    const FRAME_SEALED: bool = true;

    const COMMAND: Command = Command::StateChunk;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        Operation::Reserved
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::StateChunk {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::StateChunk,
                found: self.command,
            });
        }
        if (self.size as usize) < HEADER_SIZE {
            return Err(ConsensusError::InvalidField(
                "state chunk size below header size".to_string(),
            ));
        }
        Ok(())
    }
}

// ForwardRegisterHeader - backup shard 0 -> primary shard 0

/// A backup relays a login it has already authenticated.
///
/// Credential verification runs on the node the client dialed, against the
/// replicated users table, so neither the client's frame nor its credentials
/// travel: this header carries the VERIFIED identity and nothing else. The
/// backup keeps the session bind, the reply build, and the connection.
///
/// The trust boundary is the replica interconnect's network placement: by
/// default the replica port trusts any peer that reaches it (the PSK
/// handshake and TLS ship disabled and are what upgrade the boundary), and
/// the seal is an unkeyed integrity check, not a MAC. Trusting `user_id`
/// here adds no capability the port did not already expose, since that same
/// peer could inject a `Request` + `Register` directly. Clients cannot
/// reach this command, because every client frame is typed through
/// [`RequestHeader`], whose `validate` rejects any command but
/// [`Command::Request`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
#[repr(C)]
pub struct ForwardRegisterHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Checksum of the body, the bytes from [`HEADER_SIZE`] up to `size`, where the sender seals
    /// it, and zero where it does not. The frame seal covers this field.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// [`HEADER_SIZE`] plus the fixed-size register request body. `validate` refuses any other
    /// size.
    pub size: u32,
    /// View of the sender.
    pub view: u32,
    /// Zero: the wire has no release channel (see the module docs).
    pub release: u32,
    /// [`Command::ForwardRegister`]. `validate` refuses any other command.
    pub command: Command,
    /// Id of the backup that forwards the login.
    pub replica: u8,
    /// Rest of the shared frame prefix, bytes 62..128. Zero.
    pub reserved_frame: [u8; 66],

    /// The login frame's consensus client id, proposed verbatim by the primary.
    pub client: u128,
    /// Correlation minted by the backup, echoed verbatim in the result. Unique
    /// per in-flight forward on the originating node, across its restarts as
    /// well: an answer that outlives the login it was minted for must not match
    /// the one holding that nonce next.
    pub nonce: u128,
    /// The acting user the backup authenticated. The trust payload: the primary
    /// proposes the register under this id without re-verifying credentials.
    pub user_id: u32,
    /// Bytes 164..256. Zero: `validate` refuses a nonzero byte.
    pub reserved: [u8; 92],
}
const _: () = {
    assert!(size_of::<ForwardRegisterHeader>() == HEADER_SIZE);
    assert!(
        offset_of!(ForwardRegisterHeader, client)
            == offset_of!(ForwardRegisterHeader, reserved_frame) + size_of::<[u8; 66]>()
    );
    assert!(offset_of!(ForwardRegisterHeader, nonce) == 144);
    assert!(offset_of!(ForwardRegisterHeader, user_id) == 160);
    assert!(offset_of!(ForwardRegisterHeader, reserved) + size_of::<[u8; 92]>() == HEADER_SIZE);
};

impl ConsensusHeader for ForwardRegisterHeader {
    // The seal covers `user_id`, which is the whole reason this frame is
    // believed: a flipped bit there would commit a register under another user.
    const FRAME_SEALED: bool = true;

    const COMMAND: Command = Command::ForwardRegister;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        Operation::Reserved
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    #[expect(
        clippy::expect_used,
        reason = "the header plus the fixed register body is a few hundred bytes, far below \
                  u32::MAX"
    )]
    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::ForwardRegister {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::ForwardRegister,
                found: self.command,
            });
        }
        let expected = HEADER_SIZE + crate::requests::users::login_register::REGISTER_REQUEST_BYTES;
        if self.size as usize != expected {
            return Err(ConsensusError::InvalidSize {
                expected: u32::try_from(expected).expect("fixed register frame fits u32"),
                found: self.size,
            });
        }
        validate_forward_register_frame(
            u32::try_from(HEADER_SIZE).expect("fixed header fits u32"),
            self.client,
            self.nonce,
            &self.reserved,
        )
    }
}

// ForwardRegisterResultHeader - primary shard 0 -> backup shard 0

/// The primary's verdict on a [`ForwardRegisterHeader`].
///
/// Header-only: the backup owns the client connection and builds the wire
/// reply itself, so only the committed bind (or the refusal) crosses the
/// interconnect.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
#[repr(C)]
pub struct ForwardRegisterResultHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Unused: the frame is header-only.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Always [`HEADER_SIZE`]: the frame is header-only, and `validate` refuses any other size.
    pub size: u32,
    /// View of the sender.
    pub view: u32,
    /// Zero: the wire has no release channel (see the module docs).
    pub release: u32,
    /// [`Command::ForwardRegisterResult`]. `validate` refuses any other command.
    pub command: Command,
    /// Id of the metadata primary.
    pub replica: u8,
    /// Rest of the shared frame prefix, bytes 62..128. Zero.
    pub reserved_frame: [u8; 66],

    /// Echo of [`ForwardRegisterHeader::nonce`]; with `client`, the backup's
    /// routing key.
    pub nonce: u128,
    /// Echo of [`ForwardRegisterHeader::client`]. Half of the routing key, not a
    /// diagnostic: the backup drops an answer whose client disagrees with the
    /// login it parked under `nonce`.
    pub client: u128,
    /// The committed register's op number, which fences the session. Zero
    /// unless `outcome` is [`ForwardRegisterOutcome::Ok`].
    pub epoch: u64,
    /// The client-table entry's highest committed request number, for a caller
    /// that must resume numbering. Zero unless `outcome` is
    /// [`ForwardRegisterOutcome::Ok`].
    pub watermark: u64,
    /// Bytes 176..255. Zero: `validate` refuses a nonzero byte.
    pub reserved: [u8; 79],
    /// Byte 255. The primary's verdict.
    pub outcome: ForwardRegisterOutcome,
}
const _: () = {
    assert!(size_of::<ForwardRegisterResultHeader>() == HEADER_SIZE);
    assert!(
        offset_of!(ForwardRegisterResultHeader, nonce)
            == offset_of!(ForwardRegisterResultHeader, reserved_frame) + size_of::<[u8; 66]>()
    );
    assert!(offset_of!(ForwardRegisterResultHeader, client) == 144);
    assert!(offset_of!(ForwardRegisterResultHeader, epoch) == 160);
    assert!(offset_of!(ForwardRegisterResultHeader, watermark) == 168);
    assert!(
        offset_of!(ForwardRegisterResultHeader, outcome) + size_of::<ForwardRegisterOutcome>()
            == HEADER_SIZE
    );
};

/// Wire verdict on a forwarded register.
///
/// Mirrors the server-side submit error one-for-one so the backup can surface
/// the primary's exact answer. Ownership and authentication refusals are
/// terminal; other errors are transient and replayable.
///
/// **Wire-version pinned**, like [`EvictionReason`]: reordering or reusing a
/// discriminant silently reinterprets a live cluster's frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq, NoUninit, CheckedBitPattern)]
#[repr(u8)]
pub enum ForwardRegisterOutcome {
    /// Committed; `epoch` and `watermark` carry the bind.
    Ok = 0,
    /// Transient: the receiver is not the metadata primary in a normal view.
    NotPrimary = 1,
    /// Reserved: the register submit parks instead of bouncing when the
    /// primary is not caught up, so nothing produces this today. Wire-pinned,
    /// so it must keep its discriminant either way.
    NotCaughtUp = 2,
    /// Transient: the primary's prepare queue is full.
    PipelineFull = 3,
    /// Transient: a prepare of this client is already in flight.
    InProgress = 4,
    /// Transient: the prepare was canceled before commit, for example when a view change reset the
    /// pipeline. Any other transient submit error maps here too.
    Canceled = 5,
    /// Terminal: the presented client id belongs to another user.
    ClientIdOwnedByAnotherUser = 6,
    /// Terminal: the verified account was deleted, replaced, or disabled.
    Unauthenticated = 7,
}

impl ConsensusHeader for ForwardRegisterResultHeader {
    const FRAME_SEALED: bool = true;

    const COMMAND: Command = Command::ForwardRegisterResult;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }
    fn operation(&self) -> Operation {
        Operation::Reserved
    }
    fn command(&self) -> Command {
        self.command
    }
    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::ForwardRegisterResult {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::ForwardRegisterResult,
                found: self.command,
            });
        }
        validate_forward_register_frame(self.size, self.client, self.nonce, &self.reserved)?;
        if self.outcome != ForwardRegisterOutcome::Ok && (self.epoch != 0 || self.watermark != 0) {
            return Err(ConsensusError::InvalidField(
                "forward register result bind must be zero on failure".to_string(),
            ));
        }
        Ok(())
    }
}

/// Shared field rules of the two register-forwarding headers.
///
/// Reserved bytes are strict-zero rather than ignored: this pair only ever
/// travels between replicas of one release (see the wire-compatibility note at
/// the top of this module), so there is no forward-compatibility to preserve
/// and a nonzero byte can only mean a builder bug or a mangled frame.
fn validate_forward_register_frame(
    size: u32,
    client: u128,
    nonce: u128,
    reserved: &[u8],
) -> Result<(), ConsensusError> {
    validate_forward_frame(size, client, nonce, reserved)
}

// ForwardLogoutHeader - backup shard 0 -> primary shard 0

/// A backup asks the metadata primary to tear down a session it owns.
///
/// The client-facing Logout request stays on the backup. Only the replicated
/// session identity and request number cross the replica interconnect, and the
/// primary's epoch guard makes a delayed forward harmless after a rebind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
#[repr(C)]
pub struct ForwardLogoutHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Unused: the frame is header-only.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Always [`HEADER_SIZE`]: the frame is header-only, and `validate` refuses any other size.
    pub size: u32,
    /// View of the sender.
    pub view: u32,
    /// Zero: the wire has no release channel (see the module docs).
    pub release: u32,
    /// [`Command::ForwardLogout`]. `validate` refuses any other command.
    pub command: Command,
    /// Id of the backup that owns the session.
    pub replica: u8,
    /// Rest of the shared frame prefix, bytes 62..128. Zero.
    pub reserved_frame: [u8; 66],

    /// The consensus client id whose table entry should be removed.
    pub client: u128,
    /// Correlation minted by the backup and echoed in the result.
    pub nonce: u128,
    /// The exact register epoch being logged out.
    pub session: u64,
    /// The client's request number, or the server's synthetic disconnect id.
    pub request: u64,
    /// Bytes 176..256. Zero: `validate` refuses a nonzero byte.
    pub reserved: [u8; 80],
}
const _: () = {
    assert!(size_of::<ForwardLogoutHeader>() == HEADER_SIZE);
    assert!(
        offset_of!(ForwardLogoutHeader, client)
            == offset_of!(ForwardLogoutHeader, reserved_frame) + size_of::<[u8; 66]>()
    );
    assert!(offset_of!(ForwardLogoutHeader, nonce) == 144);
    assert!(offset_of!(ForwardLogoutHeader, session) == 160);
    assert!(offset_of!(ForwardLogoutHeader, request) == 168);
    assert!(offset_of!(ForwardLogoutHeader, reserved) + size_of::<[u8; 80]>() == HEADER_SIZE);
};

impl ConsensusHeader for ForwardLogoutHeader {
    const FRAME_SEALED: bool = true;
    const COMMAND: Command = Command::ForwardLogout;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }

    fn operation(&self) -> Operation {
        Operation::Reserved
    }

    fn command(&self) -> Command {
        self.command
    }

    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::ForwardLogout {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::ForwardLogout,
                found: self.command,
            });
        }
        validate_forward_logout_frame(
            self.size,
            self.client,
            self.nonce,
            self.session,
            self.request,
            &self.reserved,
        )
    }
}

// ForwardLogoutResultHeader - primary shard 0 -> backup shard 0

/// The metadata primary's verdict on a [`ForwardLogoutHeader`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
#[repr(C)]
pub struct ForwardLogoutResultHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Unused: the frame is header-only.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Always [`HEADER_SIZE`]: the frame is header-only, and `validate` refuses any other size.
    pub size: u32,
    /// View of the sender.
    pub view: u32,
    /// Zero: the wire has no release channel (see the module docs).
    pub release: u32,
    /// [`Command::ForwardLogoutResult`]. `validate` refuses any other command.
    pub command: Command,
    /// Id of the metadata primary.
    pub replica: u8,
    /// Rest of the shared frame prefix, bytes 62..128. Zero.
    pub reserved_frame: [u8; 66],

    /// Echo of [`ForwardLogoutHeader::nonce`].
    pub nonce: u128,
    /// Echo of [`ForwardLogoutHeader::client`].
    pub client: u128,
    /// Committed Logout op, or the current commit for an idempotent no-op.
    /// Zero unless `outcome` is [`ForwardLogoutOutcome::Ok`].
    pub commit: u64,
    /// Bytes 168..255. Zero: `validate` refuses a nonzero byte.
    pub reserved: [u8; 87],
    /// Byte 255. The primary's verdict.
    pub outcome: ForwardLogoutOutcome,
}
const _: () = {
    assert!(size_of::<ForwardLogoutResultHeader>() == HEADER_SIZE);
    assert!(
        offset_of!(ForwardLogoutResultHeader, nonce)
            == offset_of!(ForwardLogoutResultHeader, reserved_frame) + size_of::<[u8; 66]>()
    );
    assert!(offset_of!(ForwardLogoutResultHeader, client) == 144);
    assert!(offset_of!(ForwardLogoutResultHeader, commit) == 160);
    assert!(
        offset_of!(ForwardLogoutResultHeader, outcome) + size_of::<ForwardLogoutOutcome>()
            == HEADER_SIZE
    );
};

/// Wire verdict on a forwarded logout.
#[derive(Debug, Clone, Copy, PartialEq, Eq, NoUninit, CheckedBitPattern)]
#[repr(u8)]
pub enum ForwardLogoutOutcome {
    /// Committed: `commit` carries the Logout op, or the current commit when the session was
    /// already gone.
    Ok = 0,
    /// Transient: the receiver is not the metadata primary in a normal view.
    NotPrimary = 1,
    /// Transient: the primary's prepare queue is full.
    PipelineFull = 2,
    /// Transient: a prepare of this client is already in flight.
    InProgress = 3,
    /// Transient: the prepare was canceled before commit, for example when a view change reset the
    /// pipeline.
    Canceled = 4,
    /// The request is at or below the client's watermark, and its receipt is gone.
    RequestTooOld = 5,
    /// The request identity belongs to another operation.
    OperationMismatch = 6,
}

impl ConsensusHeader for ForwardLogoutResultHeader {
    const FRAME_SEALED: bool = true;
    const COMMAND: Command = Command::ForwardLogoutResult;

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }

    fn operation(&self) -> Operation {
        Operation::Reserved
    }

    fn command(&self) -> Command {
        self.command
    }

    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::ForwardLogoutResult {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::ForwardLogoutResult,
                found: self.command,
            });
        }
        validate_forward_frame(self.size, self.client, self.nonce, &self.reserved)?;
        if self.outcome != ForwardLogoutOutcome::Ok && self.commit != 0 {
            return Err(ConsensusError::InvalidField(
                "forward logout result commit must be zero on failure".to_string(),
            ));
        }
        Ok(())
    }
}

fn validate_forward_logout_frame(
    size: u32,
    client: u128,
    nonce: u128,
    session: u64,
    request: u64,
    reserved: &[u8],
) -> Result<(), ConsensusError> {
    validate_forward_frame(size, client, nonce, reserved)?;
    if session == 0 {
        return Err(ConsensusError::InvalidField(
            "forward logout session must be non-zero".to_string(),
        ));
    }
    if request == 0 {
        return Err(ConsensusError::InvalidField(
            "forward logout request must be non-zero".to_string(),
        ));
    }
    Ok(())
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "`HEADER_SIZE` is 256 bytes, which fits in u32"
)]
fn validate_forward_frame(
    size: u32,
    client: u128,
    nonce: u128,
    reserved: &[u8],
) -> Result<(), ConsensusError> {
    if size as usize != HEADER_SIZE {
        return Err(ConsensusError::InvalidSize {
            expected: HEADER_SIZE as u32,
            found: size,
        });
    }
    if client == 0 {
        return Err(ConsensusError::InvalidField(
            "forward client must be non-zero".to_string(),
        ));
    }
    if nonce == 0 {
        return Err(ConsensusError::InvalidField(
            "forward nonce must be non-zero".to_string(),
        ));
    }
    if reserved.iter().any(|&byte| byte != 0) {
        return Err(ConsensusError::InvalidField(
            "forward reserved bytes must be zero".to_string(),
        ));
    }
    Ok(())
}

// ForwardCompletionHeader - backup shard 0 -> primary shard 0

/// Upper bound on the targets of one `CompleteLifecycle` batch, which keeps
/// one metadata prepare small. A reporter with more ready targets sends the
/// rest in its next batch.
pub const LIFECYCLE_COMPLETIONS_MAX: usize = 1024;
/// `metadata_op`, `stream_id` and the completion count of a lifecycle batch.
pub const LIFECYCLE_BATCH_HEADER_SIZE: usize = size_of::<u64>() + 2 * size_of::<u32>();
/// `topic_id`, `partition_id` and `partition_op` of one lifecycle completion.
pub const LIFECYCLE_COMPLETION_SIZE: usize = 2 * size_of::<u32>() + size_of::<u64>();

/// A backup relays the body of a partition completion to the metadata primary,
/// which proposes it as `operation`.
///
/// The partition replicas prove a completion, and the primary may hold none of
/// them, so a backup that holds one relays its evidence. No result frame comes
/// back: the backup sees the commit through replication.
///
/// A `TruncatePartition` rides the same frame for the same reason: the primary
/// of a tiered partition decides its retention, and it can sit on a metadata
/// backup. A build that predates it refuses the operation in `validate`, so
/// the frame is dropped there and the sender decides again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, CheckedBitPattern, NoUninit)]
#[repr(C)]
pub struct ForwardCompletionHeader {
    /// Frame seal: [`ConsensusHeader::frame_checksum`] over bytes 16..256, stamped last by
    /// [`ConsensusHeader::seal`]. Typed parses check it with `verify_frame` before `validate`.
    pub checksum: u128,
    /// Checksum of the body, the bytes from [`HEADER_SIZE`] up to `size`, where the sender seals
    /// it, and zero where it does not. The frame seal covers this field.
    pub checksum_body: u128,
    /// Cluster id, equal on every node of one cluster.
    pub cluster: u128,
    /// Total frame length in bytes: [`HEADER_SIZE`] plus the body, whose size `operation` fixes.
    /// `validate` refuses any other size.
    pub size: u32,
    /// View of the sender.
    pub view: u32,
    /// Zero: the wire has no release channel. `validate` refuses any other value.
    pub release: u32,
    /// [`Command::ForwardCompletion`]. `validate` refuses any other command.
    pub command: Command,
    /// Id of the backup that relays the completion.
    pub replica: u8,
    /// Rest of the shared frame prefix, bytes 62..128. Zero: `validate` refuses a nonzero byte.
    pub reserved_frame: [u8; 66],

    /// The shard that built a lifecycle batch. Zero for a revocation.
    pub reporter: u16,
    /// The operation the primary proposes: `CompleteLifecycle`, `CompleteConsumerGroupRevocation`
    /// or `TruncatePartition`. `validate` refuses any other.
    pub operation: Operation,
    /// Bytes 131..256. Zero: `validate` refuses a nonzero byte.
    pub reserved: [u8; 125],
}
const _: () = {
    assert!(size_of::<ForwardCompletionHeader>() == HEADER_SIZE);
    assert!(
        offset_of!(ForwardCompletionHeader, reporter)
            == offset_of!(ForwardCompletionHeader, reserved_frame) + size_of::<[u8; 66]>()
    );
    assert!(offset_of!(ForwardCompletionHeader, operation) == 130);
    assert!(offset_of!(ForwardCompletionHeader, reserved) + size_of::<[u8; 125]>() == HEADER_SIZE);
};

impl ForwardCompletionHeader {
    /// The relay names the stream and topic by number, then carries the
    /// partition id, the installation and the partition op.
    const REVOCATION_BODY_SIZE: usize = 2 * WireIdentifier::NUMERIC_ENCODED_SIZE
        + size_of::<u32>()
        + InstallConsumerGroupOwnerRequest::ENCODED_SIZE
        + size_of::<u64>();

    /// The relay names the stream and topic by number, then carries the
    /// partition id, the offset and the incarnation the offset was read from.
    /// The incarnation is not optional here: a truncation without it would
    /// apply to whatever partition holds the slot at commit.
    const RETENTION_TRUNCATION_BODY_SIZE: usize =
        2 * WireIdentifier::NUMERIC_ENCODED_SIZE + size_of::<u32>() + 2 * size_of::<u64>();
}

impl ConsensusHeader for ForwardCompletionHeader {
    const FRAME_SEALED: bool = true;
    const COMMAND: Command = Command::ForwardCompletion;
    const OPERATION_OFFSET: Option<usize> = Some(offset_of!(Self, operation));

    fn checksum(&self) -> u128 {
        self.checksum
    }

    fn set_checksum(&mut self, checksum: u128) {
        self.checksum = checksum;
    }

    fn operation(&self) -> Operation {
        self.operation
    }

    fn command(&self) -> Command {
        self.command
    }

    fn size(&self) -> u32 {
        self.size
    }

    fn validate(&self) -> Result<(), ConsensusError> {
        if self.command != Command::ForwardCompletion {
            return Err(ConsensusError::InvalidCommand {
                expected: Command::ForwardCompletion,
                found: self.command,
            });
        }
        let body_size = (self.size as usize).saturating_sub(HEADER_SIZE);
        let body_fits = match self.operation {
            Operation::CompleteLifecycle => body_size
                .checked_sub(LIFECYCLE_BATCH_HEADER_SIZE)
                .is_some_and(|completions| {
                    completions.is_multiple_of(LIFECYCLE_COMPLETION_SIZE)
                        && (1..=LIFECYCLE_COMPLETIONS_MAX)
                            .contains(&(completions / LIFECYCLE_COMPLETION_SIZE))
                }),
            Operation::CompleteConsumerGroupRevocation => body_size == Self::REVOCATION_BODY_SIZE,
            Operation::TruncatePartition => body_size == Self::RETENTION_TRUNCATION_BODY_SIZE,
            Operation::ReportClusterTransition => {
                ReportClusterTransitionRequest::is_encoded_size(body_size)
            }
            Operation::Reserved
            | Operation::Register
            | Operation::NonReplicated
            | Operation::Logout
            | Operation::CreateTopicWithAssignments
            | Operation::CreatePartitionsWithAssignments
            | Operation::RemoveConsumerGroupMember
            | Operation::FinalizeSession
            | Operation::UpdateStreamResolved
            | Operation::UpdateTopicResolved
            | Operation::UpdateUserResolved
            | Operation::RewrapStreamKeys
            | Operation::ShadowTopic
            | Operation::ManageClusterResolved
            | Operation::BindClusterNode
            | Operation::CreateStream
            | Operation::DeleteStream
            | Operation::CreateTopic
            | Operation::DeleteTopic
            | Operation::CreatePartitions
            | Operation::DeletePartitions
            | Operation::DeleteSegments
            | Operation::CreateConsumerGroup
            | Operation::DeleteConsumerGroup
            | Operation::CreateUser
            | Operation::DeleteUser
            | Operation::ChangePassword
            | Operation::UpdatePermissions
            | Operation::CreatePersonalAccessToken
            | Operation::DeletePersonalAccessToken
            | Operation::JoinConsumerGroup
            | Operation::LeaveConsumerGroup
            | Operation::UpdateResource
            | Operation::RetireGeoOrigin
            | Operation::ManageCluster
            | Operation::SendMessages
            | Operation::StoreConsumerOffset
            | Operation::DeleteConsumerOffset
            | Operation::RetireSession
            | Operation::InstallConsumerGroupOwner
            | Operation::TransitionPartitionHistory
            | Operation::RetireConsumerGroupOwners
            | Operation::StateMachineCommand
            | Operation::RollSegment => {
                return Err(ConsensusError::InvalidField(
                    "forward completion operation must be a partition completion, a \
                     retention truncation or a cluster transition report"
                        .to_string(),
                ));
            }
        };
        if !body_fits {
            return Err(ConsensusError::InvalidField(
                "forward completion body must have the size of its operation".to_string(),
            ));
        }
        if self.operation != Operation::CompleteLifecycle && self.reporter != 0 {
            return Err(ConsensusError::InvalidField(
                "only a forward lifecycle batch names a reporter".to_string(),
            ));
        }
        if self.release != 0 {
            return Err(ConsensusError::InvalidField(
                "forward completion release must be zero".to_string(),
            ));
        }
        if self.reserved_frame != [0; 66] || self.reserved != [0; 125] {
            return Err(ConsensusError::InvalidField(
                "forward completion reserved bytes must be zero".to_string(),
            ));
        }
        Ok(())
    }
}

// Tests

#[cfg(test)]
mod tests;
