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

//! The VSR client table: client sessions, request dedup and committed
//! replies, and its checkpoint and state-transfer encodings.

use crate::le_cursor::{LeCursor, Truncated, split_verified_trailer};
use iggy_binary_protocol::consensus::ConsensusError;
use iggy_binary_protocol::requests::users::login_register::RegisterRequest;
use iggy_binary_protocol::{GenericHeader, Operation, ReplyHeader};
use iggy_common::IggyError;
use serde::{Deserialize, Serialize};
use server_common::{
    MESSAGE_ALIGN, Message,
    iobuf::{Frozen, Owned},
};
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::mem::size_of;
use std::sync::{Arc, Weak};

/// Refcounted wrapper around a committed reply.
///
/// Bytes are deterministic across replicas: `build_reply_message` reads
/// only from the prepare header, so a backup-promoted primary replays
/// the exact bytes the original primary produced.
///
/// Immutable by construction: [`Frozen`] has no mutable accessor.
#[derive(Debug, Clone)]
pub struct CachedReply {
    bytes: Frozen<MESSAGE_ALIGN>,
}

impl CachedReply {
    /// The cached reply as a message, for a resend.
    ///
    /// # Panics
    /// Only if immutable bytes cease to match the validated reply stored here.
    #[must_use]
    #[expect(
        clippy::expect_used,
        reason = "the bytes were a valid reply when cached, and `Frozen` cannot change them"
    )]
    pub fn into_message(self) -> Message<ReplyHeader> {
        Message::try_from(Owned::<MESSAGE_ALIGN>::copy_from_slice(
            self.bytes.as_slice(),
        ))
        .expect("immutable cached reply was validated before storage")
    }

    /// Reply header view.
    ///
    /// # Panics
    /// Unreachable: prefix validated by [`Message::try_from`] at construction;
    /// `Frozen` has no mutable accessor.
    #[must_use]
    #[expect(
        clippy::expect_used,
        reason = "the bytes were a valid reply when cached, and `Frozen` cannot change them"
    )]
    pub fn header(&self) -> &ReplyHeader {
        bytemuck::checked::try_from_bytes(&self.bytes.as_slice()[..size_of::<ReplyHeader>()])
            .expect("cached reply bytes contain a valid ReplyHeader (validated at storage time)")
    }

    /// Consume into wire-shareable [`Frozen`] buffer.
    ///
    /// `MessageBus::send_to_client` takes `Frozen<MESSAGE_ALIGN>` directly.
    /// To retain the cached entry, `.clone()` (Arc bump) first.
    #[must_use]
    pub fn into_wire_bytes(self) -> Frozen<MESSAGE_ALIGN> {
        self.bytes
    }
}

impl From<Message<ReplyHeader>> for CachedReply {
    fn from(message: Message<ReplyHeader>) -> Self {
        Self {
            bytes: message.into_generic().into_frozen(),
        }
    }
}

impl CachedReply {
    /// Raw reply bytes for checkpoint serialization, validated on decode.
    const fn as_bytes(&self) -> &[u8] {
        self.bytes.as_slice()
    }

    /// Wire size of this reply, the unit [`REPLY_RING_RETENTION_BYTES`] budgets.
    const fn byte_len(&self) -> usize {
        self.bytes.len()
    }
}

/// Reserved request number for [`Operation::Register`].
/// Real requests start at 1 (header validation enforces `request > 0`).
pub const REGISTER_REQUEST_ID: u64 = 0;

/// Server-originated operations have no session or cached receipt. Wire
/// validation rejects this id, so no external client can claim it.
pub const RESERVED_CLIENT_ID: u128 = 0;

/// True iff a partition group keeps a dedup receipt for `operation`: the
/// writes a client can retry.
#[must_use]
pub const fn is_partition_receipt_operation(operation: Operation) -> bool {
    matches!(
        operation,
        Operation::SendMessages | Operation::StoreConsumerOffset | Operation::DeleteConsumerOffset
    )
}

pub use iggy_binary_protocol::requests::users::login_register::BIND_SECRET_BYTES;
const BIND_VERIFIER_CONTEXT: &str = "apache.iggy session bind verifier v1";

/// The value the table stores in place of a session's bind secret: a keyed
/// BLAKE3 hash of the client, the user and the secret. A later bind proves the
/// secret by hashing it again.
#[must_use]
pub fn bind_verifier(
    client_id: u128,
    user_id: u32,
    secret: &[u8; BIND_SECRET_BYTES],
) -> [u8; BIND_SECRET_BYTES] {
    let mut hasher = blake3::Hasher::new_derive_key(BIND_VERIFIER_CONTEXT);
    let _: &mut blake3::Hasher = hasher.update(&client_id.to_le_bytes());
    let _: &mut blake3::Hasher = hasher.update(&user_id.to_le_bytes());
    let _: &mut blake3::Hasher = hasher.update(secret);
    hasher.finalize().into()
}

/// Server-owned request number for lease expiry, which has no client-issued ID.
pub const EXPIRED_SESSION_REQUEST_ID: u64 = u64::MAX;

/// Exclusive ceiling on a checkpointed slot index.
///
/// Bounds the table [`ClientTable::from_snapshot`] allocates from an index it read off
/// disk. Mirrors the config's `MAX_METADATA_CLIENTS_TABLE_MAX`, the largest capacity an
/// operator can configure, so no valid checkpoint can carry an index at or above it.
pub const CLIENTS_TABLE_SLOT_MAX: usize = 1 << 16;

/// Minimum reply-cache depth. The latest unresolved result is always retained.
///
/// Metadata checkpoints retain the latest reply, and transfer preserves this
/// floor. Older cached replies may be lost across recovery; their request IDs
/// remain protected and cannot execute again. One unresolved request per group
/// makes the latest reply sufficient for the durable retry contract.
pub const REPLY_RING_CAPACITY: usize = 5;

/// Byte budget for the replies retained past [`REPLY_RING_CAPACITY`].
///
/// Deep retention exists for the slow retrier: a request whose reply aged out
/// can only be answered "already applied, reply gone", which tells the caller
/// its operation succeeded but hands back no result. Budgeting in bytes rather
/// than in replies puts the depth where it is cheapest: a session sending
/// metadata operations keeps a long history, one pulling large batches keeps
/// none past the floor.
///
/// # Depth
///
/// A reply is never shorter than its 256-byte [`ReplyHeader`], so this budget
/// is also the only thing bounding the ring's length: 8 KiB / 256 B = 32
/// replies at the deepest, against a floor of [`REPLY_RING_CAPACITY`].
///
/// The 32 is a chosen bound, not a measured one. The SDK holds one request in
/// flight per session, so what has to fit is the number of newer requests the
/// same session commits between a reply going unacknowledged and its retry
/// landing, and nothing in the tree measures that today.
///
/// # Cost
///
/// Not a wash on the common case. The common metadata reply is header-only, so
/// per-slot retention goes from 5 x 256 B = 1.25 KiB to 8 KiB, a 6.4x rise: a
/// saturated table at the default `clients_table_max` of 8192 goes from 10 MiB
/// to 64 MiB, and from 41k live [`Frozen`] buffers to 262k. At the
/// [`CLIENTS_TABLE_SLOT_MAX`] ceiling it is 512 MiB. Replies carrying a payload
/// exhaust the budget sooner and cost proportionally less; above roughly
/// 1.6 KiB apiece the [`REPLY_RING_CAPACITY`] floor dominates and this budget
/// adds nothing at all.
pub const REPLY_RING_RETENTION_BYTES: usize = 8 * 1024;

/// Registered identity, immutable epoch and principal, and committed retry protection.
#[derive(Debug)]
struct ClientEntry {
    bind_verifier: [u8; 32],
    ended_op: Option<u64>,
    /// Original Register commit. Matching login retries retain this epoch.
    epoch: u64,
    attachment: Option<Arc<()>>,
    /// Principal that owns the registration and its retry protection.
    user_id: u32,
    /// The op that created the personal access token the session was opened
    /// with, zero for any other credential. Deleting that token ends it.
    token_id: u64,
    /// Highest committed request number. `REGISTER_REQUEST_ID` (0) until the
    /// first app op commits. Survives re-register: a resumed session keeps
    /// its dedup history.
    watermark: u64,
    /// Partition-slice only: bit `i` set means request `watermark - i` has
    /// committed, bit 0 being the watermark itself. A request in the retained
    /// window with its bit clear has no commit recorded on this replica and
    /// executes; below the window the outcome is unknown and refused. Zero
    /// on the metadata plane, whose reply ring plays this role.
    committed_window: u128,
    /// Latest reply is protected while live; older cached results are bounded.
    ring: VecDeque<CachedReply>,
    /// Reply identity retained for checkpoint validation without header casts.
    client_id: u128,
    latest_commit: u64,
}

/// A local attachment to one authenticated metadata session.
///
/// It cannot keep the session alive. Logout and table replacement invalidate
/// every attachment, including those held by other shard threads. Matching
/// registration retries preserve existing attachments.
#[derive(Debug, Clone)]
pub struct SessionAttachment {
    session: Weak<()>,
    user_id: u32,
    /// Microsecond expiry of the credential the binding proved, `u64::MAX` for none.
    expires_at: u64,
}

impl SessionAttachment {
    /// Authenticated owner of this session, retained for permission rechecks.
    #[must_use]
    pub const fn user_id(&self) -> u32 {
        self.user_id
    }

    /// Whether the session is still live: no logout, expiry or table
    /// replacement since the attachment was made.
    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.session.strong_count() != 0
    }

    /// Whether the session is live and its credential unexpired at `now_micros`.
    #[must_use]
    pub fn is_valid_at(&self, now_micros: u64) -> bool {
        self.is_valid() && now_micros < self.expires_at
    }

    /// The same attachment, refused from `expires_at` microseconds on.
    #[must_use]
    pub const fn expiring_at(mut self, expires_at: u64) -> Self {
        self.expires_at = expires_at;
        self
    }
}

/// Serializable form of one occupied slot.
///
/// Folded into the metadata checkpoint (`MetadataSnapshot`) so fence epochs and
/// dedup watermarks survive a restart that drained the WAL prefix they committed
/// in. Carries `client_id` explicitly because the index is rebuilt from it on
/// decode.
///
/// The latest result is sufficient because a session permits one unresolved
/// request per group. Older request numbers remain fenced without cached bytes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientEntrySnapshot {
    /// See [`bind_verifier`].
    pub bind_verifier: [u8; 32],
    /// The op that ended the session, `None` while it is live.
    pub ended_op: Option<u64>,
    /// Client the slot belongs to.
    pub client_id: u128,
    /// Session epoch: the commit op of the original Register.
    pub epoch: u64,
    /// Principal that owns the registration.
    pub user_id: u32,
    /// The op that created the token the session was opened with, zero for none.
    pub token_id: u64,
    /// Highest committed request number.
    pub watermark: u64,
    /// Wire bytes of the latest committed reply, validated as [`Message<ReplyHeader>`]
    /// on restore. Never empty: registration seeds the ring.
    ///
    /// Serialized as a msgpack `bin` blob, not the integer array a plain `Vec<u8>`
    /// produces, which spends 2 bytes on every byte >= 0x80 and runs a checkpoint's
    /// reply payload up to roughly double on disk.
    #[serde(with = "reply_bytes")]
    pub reply: Vec<u8>,
}

/// Committed capacity and occupied slots. Local configuration cannot shrink
/// recovered protection; sparse slots avoid serializing unused capacity.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientTableSnapshot {
    /// Committed slot count of the table.
    pub capacity: usize,
    /// The occupied slots, as slot index and entry, in slot order.
    pub slots: Vec<(u32, ClientEntrySnapshot)>,
}

/// Serializes reply bytes as a msgpack `bin` blob. See [`ClientEntrySnapshot::reply`].
///
/// `bin` is the only accepted encoding; the `visit_seq` arm that also took the older
/// integer-array form is gone. `SNAPSHOT_FORMAT_VERSION` decides readability in one
/// place, and a second decoder quietly accepting a retired layout makes that stamp a
/// lie.
mod reply_bytes {
    use serde::de::{Error, Visitor};
    use serde::{Deserializer, Serializer};
    use std::fmt;

    pub fn serialize<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(bytes)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
        deserializer.deserialize_byte_buf(BytesVisitor)
    }

    struct BytesVisitor;

    impl Visitor<'_> for BytesVisitor {
        type Value = Vec<u8>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("reply bytes")
        }

        fn visit_bytes<E: Error>(self, bytes: &[u8]) -> Result<Self::Value, E> {
            Ok(bytes.to_vec())
        }

        fn visit_byte_buf<E: Error>(self, bytes: Vec<u8>) -> Result<Self::Value, E> {
            Ok(bytes)
        }
    }
}

/// A [`ClientTableSnapshot`] could not be decoded into a [`ClientTable`], so a
/// corrupt or torn checkpoint refuses boot with a typed error rather than
/// panicking mid-decode.
#[derive(Debug)]
pub enum ClientTableDecodeError {
    /// A slot's ids, epoch, watermark and latest reply do not agree.
    InvalidEntry {
        /// Slot of the inconsistent entry.
        slot: usize,
    },
    /// A slot's serialized reply bytes are not a valid reply message.
    InvalidReply {
        /// Slot whose reply bytes failed to decode.
        slot: usize,
        /// The underlying wire-decode failure.
        source: ConsensusError,
    },
    /// Two occupied slots carry the same `client_id`. Rebuilding the index would
    /// collapse them onto one slot and leave the other occupied but unindexed, so
    /// the decode is rejected.
    DuplicateClientId {
        /// Slot repeating an already-seen `client_id`.
        slot: usize,
        /// Slot that first declared it.
        first_slot: usize,
        /// The duplicated client id.
        client_id: u128,
    },
    /// Two entries claim the same slot index. The second would overwrite the first,
    /// leaving that client indexed onto another's state, so the decode is rejected.
    DuplicateSlot {
        /// The repeated slot index.
        slot: usize,
    },
    /// A slot index is past what any configured capacity can produce, so honouring
    /// it would size the table from a corrupt length.
    SlotOutOfRange {
        /// The out-of-range slot index.
        slot: usize,
        /// Exclusive ceiling on a slot index.
        max: usize,
    },
}

impl fmt::Display for ClientTableDecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidEntry { slot } => write!(
                f,
                "client-table checkpoint slot {slot} has inconsistent protection"
            ),
            Self::InvalidReply { slot, source } => write!(
                f,
                "client-table checkpoint slot {slot} holds invalid reply bytes: {source}"
            ),
            Self::DuplicateClientId {
                slot,
                first_slot,
                client_id,
            } => write!(
                f,
                "client-table checkpoint slot {slot} repeats client_id {client_id} already in \
                 slot {first_slot}"
            ),
            Self::DuplicateSlot { slot } => write!(
                f,
                "client-table checkpoint holds two entries for slot {slot}"
            ),
            Self::SlotOutOfRange { slot, max } => write!(
                f,
                "client-table checkpoint slot index {slot} is past the {max}-slot ceiling"
            ),
        }
    }
}

impl std::error::Error for ClientTableDecodeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidReply { source, .. } => Some(source),
            Self::DuplicateClientId { .. }
            | Self::DuplicateSlot { .. }
            | Self::InvalidEntry { .. }
            | Self::SlotOutOfRange { .. } => None,
        }
    }
}

/// Result of checking a request against the client table.
///
/// In-progress dedup is the caller's job, preflights consult
/// `pipeline.has_message_from_client(client_id)`. `ClientTable` only sees
/// committed state.
#[derive(Debug)]
pub enum RequestStatus {
    /// Above the watermark; proceed with consensus. Jumps are allowed: the
    /// watermark records the highest committed request, not a contiguous
    /// sequence, so `watermark + k` for any `k >= 1` is new.
    New,
    /// At or below the watermark with the original reply still cached;
    /// re-send it.
    Duplicate(CachedReply),
    /// At or below the watermark, original reply no longer cached. Applied
    /// once already; must not re-execute, nothing to replay.
    AlreadyApplied {
        /// The request number checked.
        request: u64,
        /// Highest committed request number of the client.
        watermark: u64,
    },
    /// The retained receipt belongs to a different operation.
    OperationMismatch {
        /// The request number checked.
        request: u64,
    },
    /// No entry for this client; must register first.
    NoSession,
    /// Stamped epoch is older than the entry's: a zombie holdover from
    /// before a re-register. Terminal for that holder.
    Fenced {
        /// Epoch of the live registration.
        current: u64,
        /// Epoch the request carries.
        received: u64,
    },
    /// Stamped epoch is newer than any this table minted: client bug
    /// (epochs are only handed out by register replies).
    EpochAhead {
        /// Epoch of the live registration.
        current: u64,
        /// Epoch the request carries.
        received: u64,
    },
}

/// Committed-window verdict for a partition dedup slice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SliceRequestStatus {
    /// No retained commit mark for this request.
    New,
    /// A retained commit mark protects this request from execution.
    Committed,
    /// The request is outside the retained window and its outcome is unknown.
    AgedOut,
}

/// Result of retaining a committed metadata receipt.
///
/// Real client operations fail closed on `NoEntry` and `SkippedRegression`;
/// server-originated operations have no registered entry or receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitReply {
    /// Reply cached and the watermark advanced (or refreshed in place).
    Cached,
    /// The op committed after its session ended at `ended_op`. Nothing is
    /// retained, so its outcome stays uncertain and the end marker still
    /// bounds the latest receipt.
    SessionEnded {
        /// The op that ended the session.
        ended_op: u64,
    },
    /// No registered entry, including for server-originated operations.
    NoEntry,
    /// A replayed op is older than the restored protection frontier.
    SkippedRegression {
        /// Commit op of the protection already retained.
        stored: u64,
        /// Commit op of the replayed reply.
        received: u64,
    },
}

/// Which of the table's mechanisms an instance runs.
///
/// Metadata registers sessions and keeps a reply ring in preallocated slots.
/// Partition slices grow lazily and retain one session-qualified receipt per client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientTableMode {
    /// Metadata plane: replies cached, epoch fenced, slots preallocated.
    Metadata,
    /// One partition consensus group's receipt protection.
    PartitionSlice,
}

impl ClientTableMode {
    /// Cache metadata replies in a ring. Partition receipts use
    /// [`ClientTable::commit_partition_reply`] independently of this setting.
    #[must_use]
    pub const fn cache_replies(self) -> bool {
        matches!(self, Self::Metadata)
    }

    /// Enforce the metadata registration fence in `check_request`.
    /// Partition admission checks its receipt's epoch independently.
    #[must_use]
    pub const fn fence_epoch(self) -> bool {
        matches!(self, Self::Metadata)
    }

    /// Allocate every slot up front. Off: slots grow to the cap on demand.
    /// Slot assignment is identical either way -- both hand out the lowest free
    /// index -- so slot identities and wire encoding are unchanged.
    #[must_use]
    pub const fn preallocate_slots(self) -> bool {
        matches!(self, Self::Metadata)
    }
}

/// One partition slice entry in its wire and install form.
///
/// Named fields rather than a tuple because `watermark` and `latest_commit`
/// are both `u64` and a positional swap would decode cleanly into the wrong
/// dedup decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DedupWatermark {
    /// Client the receipt protects.
    pub client: u128,
    /// Acting user the watermark belongs to. A different user committing under
    /// the same client ID cannot inherit a live session's protection.
    pub user_id: u32,
    /// Highest committed request number.
    pub watermark: u64,
    /// Commit op of the protected result.
    pub latest_commit: u64,
    /// Bit `i` set: request `watermark - i` committed. See
    /// [`COMMITTED_WINDOW_BITS`].
    pub committed_window: u128,
    /// Session epoch the receipt belongs to.
    pub session: u64,
    /// Wire bytes of the protected reply. Never empty.
    pub reply: Vec<u8>,
}

/// Width of the per-entry committed-request window below the watermark.
///
/// A client that pipelines writes can see one of them refused transiently and
/// replay it after later ids have committed, so "at or below the watermark"
/// alone would absorb that replay as a duplicate and lose the write. The window
/// records which ids under the watermark this replica saw commit; an unmarked
/// one inside it executes, while one that has aged out below it reads as
/// [`IggyError::RequestTooOld`] because its outcome is unknown.
///
/// The width is in the CLIENT's request-id space, not in this group's writes:
/// `ConsensusSession` uses one counter for mutations, bound reads and pings
/// across all groups. Reads bypass dedup and do not advance this watermark,
/// but a later committed mutation brings their skipped ids into the window.
/// Thus 128 ids is not a guarantee of retaining 128 writes: even 16 writes per
/// group across 8 partitions assumes no intervening reads or metadata calls.
/// A delayed replay below that window returns an unknown outcome. A wider
/// bitmap retains the same limitation; different numbering needs a separate
/// contract that preserves unique request ids for multiplexed replies.
pub const COMMITTED_WINDOW_BITS: u64 = 128;

/// VSR client table: per-session fence epoch + request-watermark dedup.
///
/// Fixed-size slot array (source of truth) + `HashMap` index (O(1) lookup).
///
/// Metadata registration stores an immutable principal, epoch and bind
/// verifier. Matching login retries resolve that same registration. Explicit
/// logout or lease expiry ends it. Removal follows its retirement in every
/// partition group, or a retirement debt the group pays before it serves
/// sessions again. Capacity pressure never evicts a live registration.
///
/// Partition slices retain session-qualified receipts, committed windows
/// and exact results. The first committed prepare fixes the group's capacity.
/// Pending queues reserve slots before admission. Apply, checkpoint recovery and
/// state transfer preserve that committed capacity and all live protection.
///
/// Metadata checkpoints retain the latest result and session tombstones.
/// Partition receipt checkpoints publish protection before WAL reclamation.
/// Missing or malformed referenced protection is refused, never replaced by an
/// empty table beside recovered data.
///
/// ## Serialization (wire)
///
/// [`Self::encode`] / [`Self::decode`] carry the table across state transfer
/// (a rejoin behind the peers' retained floor replaces its table with the
/// primary's copy). Deterministic: slot-order walk over apply-derived state,
/// so every caught-up replica encodes identical bytes. Distinct from the
/// checkpoint form above: that one is local-recovery durability, this one is
/// the transfer wire format.
#[derive(Debug)]
pub struct ClientTable {
    /// `None` = free slot. Deterministic iteration for serialization.
    ///
    /// Under [`ClientTableMode::preallocate_slots`] this is sized to
    /// `clients_max` at construction; otherwise it grows to that cap on demand.
    /// Every `Some` has exactly one `index` entry, so `index.len()` is the
    /// occupied count.
    slots: Vec<Option<ClientEntry>>,
    /// `client_id` -> slot index. Rebuilt on decode.
    index: HashMap<u128, usize>,
    /// Slot ceiling. Tracked explicitly because `slots.len()` is the allocated
    /// length, which only equals the cap when slots are preallocated.
    clients_max: usize,
    capacity_committed: bool,
    mode: ClientTableMode,
}

impl ClientTable {
    /// `max_clients` caps slots; index pre-sized to avoid rehash storms.
    #[must_use]
    pub fn new(max_clients: usize) -> Self {
        Self::with_mode(max_clients, ClientTableMode::Metadata)
    }

    /// `max_clients` caps slots; `mode` selects which mechanisms run.
    #[must_use]
    pub fn with_mode(max_clients: usize, mode: ClientTableMode) -> Self {
        let (slots, index) = if mode.preallocate_slots() {
            let mut slots = Vec::with_capacity(max_clients);
            slots.resize_with(max_clients, || None);
            (slots, HashMap::with_capacity(max_clients))
        } else {
            (Vec::new(), HashMap::new())
        };
        Self {
            slots,
            index,
            clients_max: max_clients,
            capacity_committed: false,
            mode,
        }
    }

    /// Resize the table to `max_clients` slots. Boot-only: reallocating a
    /// populated table would silently drop live sessions, so this must run
    /// before any client registers (the server bootstrap applies the configured
    /// `[metadata] clients_table_max` here).
    ///
    /// # Panics
    /// If the table already holds a client.
    pub fn set_capacity(&mut self, max_clients: usize) {
        if self.capacity_committed {
            return;
        }
        assert!(
            self.index.is_empty(),
            "set_capacity must run before any client registers"
        );
        *self = Self::with_mode(max_clients, self.mode);
    }

    /// Whether the ordered log has fixed the capacity, so local configuration
    /// no longer changes it.
    #[must_use]
    pub const fn capacity_committed(&self) -> bool {
        self.capacity_committed
    }

    /// Whether `client_id` holds a slot, live or ended.
    #[must_use]
    pub fn contains(&self, client_id: u128) -> bool {
        self.index.contains_key(&client_id)
    }

    /// Verify a binding credential, resolving a zero epoch to its original
    /// registration. Returns the owner, the epoch, the attachment and the
    /// op that created the token the session was opened with, zero for none.
    ///
    /// # Errors
    /// Returns `TransientNotAccepted` while an uncertain registration is not visible,
    /// `Unauthenticated` for an absent known session, bad proof or ended session,
    /// and `InvalidSession` for a different nonzero epoch.
    pub fn bind_session(
        &mut self,
        client_id: u128,
        session: u64,
        secret: &[u8; BIND_SECRET_BYTES],
    ) -> Result<(u32, u64, SessionAttachment, u64), IggyError> {
        let missing = if session == 0 {
            IggyError::TransientNotAccepted
        } else {
            IggyError::Unauthenticated
        };
        let user_id = self.get_user_id(client_id).ok_or(missing)?;
        let token_id = self.token_id(client_id);
        let epoch = self
            .registered_session(
                client_id,
                user_id,
                bind_verifier(client_id, user_id, secret),
                token_id,
            )?
            .ok_or(IggyError::Unauthenticated)?;
        if session != 0 && session != epoch {
            return Err(IggyError::InvalidSession(session));
        }
        let attachment = self
            .attach_session(client_id, epoch, user_id)
            .ok_or(IggyError::Unauthenticated)?;
        Ok((user_id, epoch, attachment, token_id))
    }

    /// The op that created the token `client_id` signed in with, zero for none or an unknown client.
    #[must_use]
    pub fn token_id(&self, client_id: u128) -> u64 {
        self.index
            .get(&client_id)
            .and_then(|&slot| self.slots[slot].as_ref())
            .map_or(0, |entry| entry.token_id)
    }

    /// Resolve an idempotent registration for the same principal and verifier.
    ///
    /// # Errors
    /// Returns `Unauthenticated` when a registered identity has different credentials.
    ///
    /// # Panics
    /// Only if the private index refers to an unoccupied slot.
    #[expect(
        clippy::expect_used,
        reason = "the index maps each client to an occupied slot"
    )]
    pub fn registered_session(
        &self,
        client_id: u128,
        user_id: u32,
        verifier: [u8; BIND_SECRET_BYTES],
        token_id: u64,
    ) -> Result<Option<u64>, IggyError> {
        let Some(&slot) = self.index.get(&client_id) else {
            return Ok(None);
        };
        let entry = self.slots[slot].as_ref().expect("index/slot mismatch");
        if entry.user_id != user_id
            || entry.token_id != token_id
            || entry.ended_op.is_some()
            || blake3::Hash::from_bytes(entry.bind_verifier) != blake3::Hash::from_bytes(verifier)
        {
            return Err(IggyError::Unauthenticated);
        }
        Ok(Some(entry.epoch))
    }

    /// End the live session `session` of `client_id` at `ended_op`, if
    /// `user_id` owns it. Its receipts stay until it is forgotten. Returns
    /// whether a session ended.
    pub fn end_session(
        &mut self,
        client_id: u128,
        user_id: u32,
        session: u64,
        ended_op: u64,
    ) -> bool {
        if let Some(&slot) = self.index.get(&client_id)
            && let Some(entry) = &mut self.slots[slot]
            && entry.user_id == user_id
            && entry.epoch == session
            && entry.ended_op.is_none()
        {
            entry.ended_op = Some(ended_op);
            entry.attachment = None;
            return true;
        }
        false
    }

    /// Revoke a principal's bindings while retaining receipts until ordered retirement.
    pub fn end_user_sessions(
        &mut self,
        user_id: u32,
        ended_op: u64,
    ) -> Vec<iggy_binary_protocol::requests::system::SessionIdentity> {
        self.end_user_sessions_except(user_id, RESERVED_CLIENT_ID, ended_op)
    }

    /// [`Self::end_user_sessions`], keeping the session of `kept_client`.
    pub fn end_user_sessions_except(
        &mut self,
        user_id: u32,
        kept_client: u128,
        ended_op: u64,
    ) -> Vec<iggy_binary_protocol::requests::system::SessionIdentity> {
        self.end_sessions(user_id, ended_op, |entry| entry.client_id != kept_client)
    }

    /// End the live sessions `user_id` opened with the token created at op
    /// `token_id`, retaining their receipts like [`Self::end_user_sessions`].
    pub fn end_token_sessions(
        &mut self,
        user_id: u32,
        token_id: u64,
        ended_op: u64,
    ) -> Vec<iggy_binary_protocol::requests::system::SessionIdentity> {
        self.end_sessions(user_id, ended_op, |entry| entry.token_id == token_id)
    }

    fn end_sessions(
        &mut self,
        user_id: u32,
        ended_op: u64,
        matches: impl Fn(&ClientEntry) -> bool,
    ) -> Vec<iggy_binary_protocol::requests::system::SessionIdentity> {
        let mut ended = Vec::new();
        for entry in self.slots.iter_mut().flatten() {
            if entry.user_id == user_id && entry.ended_op.is_none() && matches(entry) {
                entry.ended_op = Some(ended_op);
                entry.attachment = None;
                ended.push(iggy_binary_protocol::requests::system::SessionIdentity {
                    client_id: entry.client_id,
                    session: entry.epoch,
                    metadata_watermark: ended_op,
                });
            }
        }
        ended
    }

    /// Retain the exact Logout result before ending its session.
    ///
    /// # Errors
    /// Returns an error if a new Logout receipt cannot be retained.
    ///
    /// # Panics
    /// Only if the private index refers to an unoccupied slot.
    #[expect(
        clippy::expect_used,
        reason = "the index maps each client to an occupied slot"
    )]
    pub fn commit_logout(
        &mut self,
        client_id: u128,
        user_id: u32,
        session: u64,
        reply: Message<ReplyHeader>,
    ) -> Result<bool, ClientTableWireError> {
        let Some(&slot) = self.index.get(&client_id) else {
            return Ok(false);
        };
        let entry = self.slots[slot].as_ref().expect("index/slot mismatch");
        if entry.epoch != session
            || entry.user_id != user_id
            || entry.ended_op.is_some()
            || (reply.header().request <= entry.watermark
                && reply.header().request != EXPIRED_SESSION_REQUEST_ID)
        {
            return Ok(false);
        }
        let ended_op = reply.header().commit;
        if self.commit_reply(client_id, user_id, reply) != CommitReply::Cached {
            return Err(ClientTableWireError::InvalidWatermark { client_id });
        }
        Ok(self.end_session(client_id, user_id, session, ended_op))
    }

    /// The sessions that ended but are not forgotten yet, with the op that
    /// ended each one.
    pub fn ended_sessions(
        &self,
    ) -> impl Iterator<Item = iggy_binary_protocol::requests::system::SessionIdentity> + '_ {
        self.slots.iter().flatten().filter_map(|entry| {
            entry.ended_op.map(
                |ended_op| iggy_binary_protocol::requests::system::SessionIdentity {
                    client_id: entry.client_id,
                    session: entry.epoch,
                    metadata_watermark: ended_op,
                },
            )
        })
    }

    /// Free the slot of `client_id` if it still holds session `session`.
    /// Returns whether a slot was freed.
    pub fn forget_session(&mut self, client_id: u128, session: u64) -> bool {
        let Some(&slot) = self.index.get(&client_id) else {
            return false;
        };
        if self.slots[slot]
            .as_ref()
            .is_none_or(|entry| entry.epoch != session)
        {
            return false;
        }
        let _: Option<usize> = self.index.remove(&client_id);
        self.slots[slot] = None;
        true
    }

    /// Forget every ended session whose end op is at or below
    /// `retired_through`, and return how many it forgot.
    pub fn finalize_sessions_through(&mut self, retired_through: u64) -> usize {
        let mut finalized = 0;
        for slot in &mut self.slots {
            if slot
                .as_ref()
                .and_then(|entry| entry.ended_op)
                .is_some_and(|ended_op| ended_op <= retired_through)
                && let Some(entry) = slot.take()
            {
                let _: Option<usize> = self.index.remove(&entry.client_id);
                finalized += 1;
            }
        }
        finalized
    }

    /// Apply the limit carried by the ordered log, independent of local configuration.
    ///
    /// # Errors
    /// Refuses an invalid limit, a changed committed limit, or one below live protection.
    pub fn commit_capacity(&mut self, capacity: usize) -> Result<(), ClientTableWireError> {
        if capacity == 0
            || capacity > CLIENTS_TABLE_SLOT_MAX
            || self.count() > capacity
            || (self.capacity_committed && self.clients_max != capacity)
        {
            return Err(ClientTableWireError::InvalidCapacity { capacity });
        }
        self.clients_max = capacity;
        if self.mode.preallocate_slots() {
            self.slots.resize_with(capacity, || None);
        }
        self.capacity_committed = true;
        Ok(())
    }

    /// Preserve committed capacity, live sessions, tombstones, and the latest result.
    #[must_use]
    pub fn to_snapshot(&self) -> ClientTableSnapshot {
        let slots = self
            .slots
            .iter()
            .enumerate()
            .filter_map(|(slot_idx, slot)| {
                let entry = slot.as_ref()?;
                let slot_idx = u32::try_from(slot_idx).ok()?;
                Some((
                    slot_idx,
                    ClientEntrySnapshot {
                        bind_verifier: entry.bind_verifier,
                        ended_op: entry.ended_op,
                        client_id: entry.client_id,
                        epoch: entry.epoch,
                        user_id: entry.user_id,
                        token_id: entry.token_id,
                        watermark: entry.watermark,
                        reply: entry.latest().as_bytes().to_vec(),
                    },
                ))
            })
            .collect();
        ClientTableSnapshot {
            capacity: self.clients_max,
            slots,
        }
    }

    /// Restore the committed limit without consulting local configuration.
    ///
    /// # Errors
    /// Refuses invalid slots, duplicate identities, and malformed receipts.
    pub fn from_snapshot(snapshot: ClientTableSnapshot) -> Result<Self, ClientTableDecodeError> {
        // Bound the capacity on a slot index read off disk before allocating from it,
        // as the superblock and WAL do with their length fields.
        let capacity = snapshot.capacity;
        if capacity == 0 || capacity > CLIENTS_TABLE_SLOT_MAX {
            return Err(ClientTableDecodeError::SlotOutOfRange {
                slot: capacity,
                max: CLIENTS_TABLE_SLOT_MAX,
            });
        }
        for (slot_idx, _) in &snapshot.slots {
            let slot = *slot_idx as usize;
            if slot >= capacity {
                return Err(ClientTableDecodeError::SlotOutOfRange {
                    slot,
                    max: capacity,
                });
            }
        }

        let mut index = HashMap::with_capacity(snapshot.slots.len());
        let mut slots = Vec::with_capacity(capacity);
        slots.resize_with(capacity, || None);
        for (slot_idx, entry) in snapshot.slots {
            let slot_idx = slot_idx as usize;
            let reply = Message::<ReplyHeader>::try_from(Owned::<MESSAGE_ALIGN>::copy_from_slice(
                &entry.reply,
            ))
            .map_err(|source| ClientTableDecodeError::InvalidReply {
                slot: slot_idx,
                source,
            })?;
            // Reject rather than collapse the index onto one slot, leaving the
            // other occupied but unindexed. Slot `client_id`s are unique in a
            // table this crate produced, so a duplicate means a corrupt or
            // foreign checkpoint.
            if let Some(first_slot) = index.insert(entry.client_id, slot_idx) {
                return Err(ClientTableDecodeError::DuplicateClientId {
                    slot: slot_idx,
                    first_slot,
                    client_id: entry.client_id,
                });
            }
            let latest_commit = reply.header().commit;
            let mut ring = VecDeque::with_capacity(REPLY_RING_CAPACITY);
            ring.push_back(CachedReply::from(reply));
            // Two entries claiming one slot would silently drop the first, leaving it
            // indexed but pointing at another client's state.
            if slots[slot_idx].is_some() {
                return Err(ClientTableDecodeError::DuplicateSlot { slot: slot_idx });
            }
            let restored = ClientEntry {
                bind_verifier: entry.bind_verifier,
                ended_op: entry.ended_op,
                epoch: entry.epoch,
                attachment: None,
                user_id: entry.user_id,
                token_id: entry.token_id,
                watermark: entry.watermark,
                committed_window: 0,
                ring,
                client_id: entry.client_id,
                latest_commit,
            };
            if !restored.valid_metadata_protection() {
                return Err(ClientTableDecodeError::InvalidEntry { slot: slot_idx });
            }
            slots[slot_idx] = Some(restored);
        }
        let clients_max = slots.len();
        let table = Self {
            slots,
            index,
            clients_max,
            capacity_committed: true,
            mode: ClientTableMode::Metadata,
        };
        Ok(table)
    }

    /// Check a request against the table. Epoch fence first, then the
    /// watermark. Register does not come through here: every bind proposes
    /// unconditionally so its fence actually moves, see
    /// [`Self::commit_register`].
    ///
    /// The first committed result wins even when a retry changes its body.
    /// Reusing an ID for another operation cannot replay that result.
    ///
    /// # Panics
    /// If index points to empty slot (invariant violation).
    #[must_use]
    #[expect(
        clippy::expect_used,
        reason = "the index maps each client to an occupied slot"
    )]
    pub fn check_request(
        &self,
        client_id: u128,
        epoch: u64,
        request: u64,
        operation: Operation,
    ) -> RequestStatus {
        assert!(
            client_id != RESERVED_CLIENT_ID,
            "client_id 0 is reserved for internal use"
        );
        // Header validation guarantees both > 0 at wire layer.
        debug_assert!(
            epoch > 0 || !self.mode.fence_epoch(),
            "check_request: epoch must be > 0 when fencing"
        );
        debug_assert!(request > 0, "check_request: request must be > 0");

        // Epoch check before request: a fenced zombie must be rejected even
        // if its request number would read as a clean duplicate.
        let Some(&slot_idx) = self.index.get(&client_id) else {
            return RequestStatus::NoSession;
        };
        let entry = self.slots[slot_idx].as_ref().expect("index/slot mismatch");

        if entry.ended_op.is_some() {
            if epoch == entry.epoch
                && let Some(cached) = entry.find_cached(request)
                && cached.header().operation == iggy_binary_protocol::Operation::Logout
            {
                return if cached.header().operation.request_operation()
                    == operation.request_operation()
                {
                    RequestStatus::Duplicate(cached.clone())
                } else {
                    RequestStatus::OperationMismatch { request }
                };
            }
            return RequestStatus::NoSession;
        }

        // A plane with no register mints no epoch, so there is nothing to
        // fence against and the presented value is ignored.
        if self.mode.fence_epoch() {
            if epoch < entry.epoch {
                return RequestStatus::Fenced {
                    current: entry.epoch,
                    received: epoch,
                };
            }
            if epoch > entry.epoch {
                return RequestStatus::EpochAhead {
                    current: entry.epoch,
                    received: epoch,
                };
            }
        }

        if request > entry.watermark {
            return RequestStatus::New;
        }

        match entry.find_cached(request) {
            Some(cached)
                if cached.header().operation.request_operation()
                    != operation.request_operation() =>
            {
                RequestStatus::OperationMismatch { request }
            }
            Some(cached) => RequestStatus::Duplicate(cached.clone()),
            None => RequestStatus::AlreadyApplied {
                request,
                watermark: entry.watermark,
            },
        }
    }

    /// Register once. Matching login retries preserve the original epoch and history.
    ///
    /// # Errors
    /// Refuses conflicting ownership, ended identities, and exhausted capacity.
    pub fn commit_register(
        &mut self,
        client_id: u128,
        user_id: u32,
        bind_verifier: [u8; BIND_SECRET_BYTES],
        reply: Message<ReplyHeader>,
    ) -> Result<(), ClientTableWireError> {
        self.insert_registration(client_id, user_id, bind_verifier, 0, reply)
    }

    /// [`Self::commit_register`] for the committed body of a Register, which
    /// also records the token its credential names.
    ///
    /// # Errors
    /// Refuses conflicting ownership, ended identities, and exhausted capacity.
    pub fn commit_registration(
        &mut self,
        client_id: u128,
        user_id: u32,
        registration: &RegisterRequest,
        reply: Message<ReplyHeader>,
    ) -> Result<(), ClientTableWireError> {
        self.insert_registration(
            client_id,
            user_id,
            registration.bind_verifier,
            registration.credential.token_id,
            reply,
        )
    }

    fn insert_registration(
        &mut self,
        client_id: u128,
        user_id: u32,
        bind_verifier: [u8; BIND_SECRET_BYTES],
        token_id: u64,
        reply: Message<ReplyHeader>,
    ) -> Result<(), ClientTableWireError> {
        if client_id == 0
            || client_id != reply.header().client
            || reply.header().commit == 0
            || token_id >= reply.header().commit
            || reply.header().request != REGISTER_REQUEST_ID
            || reply.header().operation != iggy_binary_protocol::Operation::Register
        {
            return Err(ClientTableWireError::InvalidReply);
        }
        if let Some(&slot) = self.index.get(&client_id) {
            let entry = self.slots[slot]
                .as_ref()
                .ok_or(ClientTableWireError::InvalidWatermark { client_id })?;
            return if entry.user_id == user_id
                && entry.token_id == token_id
                && entry.bind_verifier == bind_verifier
                && entry.ended_op.is_none()
            {
                Ok(())
            } else {
                Err(ClientTableWireError::InvalidWatermark { client_id })
            };
        }
        if self.index.len() >= self.clients_max {
            return Err(ClientTableWireError::TooManyEntries {
                count: u32::try_from(self.count() + 1).unwrap_or(u32::MAX),
                max: self.clients_max,
            });
        }
        let slot = self
            .first_free_slot()
            .ok_or(ClientTableWireError::InvalidCapacity {
                capacity: self.clients_max,
            })?;
        let epoch = reply.header().commit;
        let mut ring = VecDeque::with_capacity(REPLY_RING_CAPACITY);
        ring.push_back(CachedReply::from(reply));
        self.slots[slot] = Some(ClientEntry {
            bind_verifier,
            ended_op: None,
            epoch,
            attachment: None,
            user_id,
            token_id,
            client_id,
            latest_commit: epoch,
            watermark: REGISTER_REQUEST_ID,
            committed_window: 0,
            ring,
        });
        let _: Option<usize> = self.index.insert(client_id, slot);
        Ok(())
    }

    /// Retain a committed metadata result before advancing the applied frontier.
    /// Missing ownership or regressing protection is a commit failure.
    /// Server-originated operations return [`CommitReply::NoEntry`]. An op
    /// committed after its session ended returns [`CommitReply::SessionEnded`].
    /// # Panics
    /// If the client id differs from the reply or the private index is inconsistent.
    #[expect(
        clippy::expect_used,
        reason = "the index maps each client to an occupied slot"
    )]
    pub fn commit_reply(
        &mut self,
        client_id: u128,
        user_id: u32,
        reply: Message<ReplyHeader>,
    ) -> CommitReply {
        let new_header = reply.header();
        let new_client = new_header.client;
        let new_request = new_header.request;
        let new_commit = new_header.commit;
        assert_eq!(
            client_id, new_client,
            "commit_reply: client_id mismatch (arg={client_id}, header={new_client})",
        );
        // Ahead of the register guard below, which the default `request` 0 of
        // a server-originated header would trip.
        if client_id == RESERVED_CLIENT_ID {
            return CommitReply::NoEntry;
        }
        debug_assert!(
            new_request > REGISTER_REQUEST_ID,
            "commit_reply: register replies go through commit_register"
        );

        let Some(&slot_idx) = self.index.get(&client_id) else {
            return CommitReply::NoEntry;
        };

        let entry = self.slots[slot_idx].as_mut().expect("index/slot mismatch");
        if entry.user_id != user_id {
            return CommitReply::NoEntry;
        }
        if new_commit < entry.latest_commit {
            return CommitReply::SkippedRegression {
                stored: entry.latest_commit,
                received: new_commit,
            };
        }
        if new_request < entry.watermark {
            return CommitReply::SkippedRegression {
                stored: entry.watermark,
                received: new_request,
            };
        }
        // A request admitted before its session ended can commit after the end.
        // Decoders refuse a receipt above the end marker, so that op stays
        // uncertain. The op that ended the session commits at the marker.
        if let Some(ended_op) = entry.ended_op.filter(|&ended_op| new_commit > ended_op) {
            return CommitReply::SessionEnded { ended_op };
        }

        // Freeze once; later dedup-hit clones Arc-bump.
        let cached = CachedReply::from(reply);
        if new_request == entry.watermark {
            // Same request re-committed (WAL replay shape): replace in
            // place, never push a stale twin - two cached replies for one
            // request number would make lookups ambiguous.
            if let Some(stored) = entry
                .ring
                .iter_mut()
                .find(|stored| stored.header().request == new_request)
            {
                *stored = cached;
                entry.latest_commit = entry.latest().header().commit;
            } else {
                entry.push_latest(cached);
            }
        } else {
            entry.push_latest(cached);
            entry.watermark = new_request;
        }
        CommitReply::Cached
    }

    #[must_use]
    /// # Panics
    /// Only if the private index refers to an unoccupied slot.
    #[expect(
        clippy::expect_used,
        reason = "the index maps each client to an occupied slot"
    )]
    pub fn check_partition_request(
        &self,
        client_id: u128,
        user_id: u32,
        session: u64,
        request: u64,
        operation: Operation,
    ) -> RequestStatus {
        let Some(&slot) = self.index.get(&client_id) else {
            return RequestStatus::New;
        };
        let entry = self.slots[slot].as_ref().expect("index/slot mismatch");
        if entry.user_id != user_id || entry.epoch != session {
            return RequestStatus::Fenced {
                current: entry.epoch,
                received: session,
            };
        }
        match entry.check_slice_request(request) {
            SliceRequestStatus::New => RequestStatus::New,
            SliceRequestStatus::Committed => match entry.find_cached(request) {
                Some(reply) if reply.header().operation != operation => {
                    RequestStatus::OperationMismatch { request }
                }
                Some(reply) => RequestStatus::Duplicate(reply.clone()),
                None => RequestStatus::AlreadyApplied {
                    request,
                    watermark: entry.watermark,
                },
            },
            SliceRequestStatus::AgedOut => RequestStatus::AlreadyApplied {
                request,
                watermark: entry.watermark,
            },
        }
    }

    /// Retain a partition receipt and return a shared handle to its first committed result.
    ///
    /// # Errors
    /// Refuses invalid or inconsistent receipts and exhausted protection capacity.
    ///
    /// # Panics
    /// Only if the private index refers to an unoccupied slot.
    #[expect(
        clippy::expect_used,
        reason = "the index maps each client to an occupied slot"
    )]
    pub fn commit_partition_reply(
        &mut self,
        user_id: u32,
        session: u64,
        reply: Message<ReplyHeader>,
    ) -> Result<CachedReply, ClientTableWireError> {
        let header = *reply.header();
        if header.client == 0
            || session == 0
            || header.commit == 0
            || !is_partition_receipt_operation(header.operation)
        {
            return Err(ClientTableWireError::InvalidReply);
        }
        if let Some(&slot) = self.index.get(&header.client)
            && self.slots[slot]
                .as_ref()
                .is_some_and(|entry| entry.epoch != session)
        {
            return Err(ClientTableWireError::InvalidWatermark {
                client_id: header.client,
            });
        }
        self.commit_request(header.client, user_id, header.request, header.commit)?;
        let slot = self.index[&header.client];
        let entry = self.slots[slot].as_mut().expect("index/slot mismatch");
        entry.epoch = session;
        if let Some(cached) = entry.find_cached(header.request) {
            return Ok(cached.clone());
        }
        let cached = CachedReply::from(reply);
        // A lower request does not acknowledge the watermark's result.
        if let Some(pinned) = entry.ring.back()
            && header.request < entry.watermark
        {
            entry.latest_commit = pinned.header().commit;
            return Ok(cached);
        }
        entry.ring.clear();
        entry.latest_commit = cached.header().commit;
        entry.ring.push_back(cached.clone());
        Ok(cached)
    }

    /// Fold a partition receipt's identity into its committed request window.
    ///
    /// Replay is idempotent and order-insensitive within the retained window.
    /// The first committed request fixes its principal. Entries are never
    /// replaced or evicted to admit another client. Explicit writes use
    /// [`Self::commit_partition_reply`] to retain their original result.
    ///
    /// # Panics
    /// If called on a table whose mode caches replies -- that plane must go
    /// through [`Self::commit_reply`] so the ring stays populated.
    /// # Errors
    /// Returns an error for zero identities, a changed principal, or exhausted
    /// committed protection capacity.
    #[expect(
        clippy::expect_used,
        reason = "the index maps each client to an occupied slot"
    )]
    pub(crate) fn commit_request(
        &mut self,
        client_id: u128,
        user_id: u32,
        request: u64,
        commit_op: u64,
    ) -> Result<(), ClientTableWireError> {
        debug_assert!(
            !self.mode.cache_replies(),
            "commit_request: a reply-caching table must use commit_reply"
        );
        if client_id == 0 {
            return Err(ClientTableWireError::InvalidWatermark { client_id });
        }

        if let Some(&slot_idx) = self.index.get(&client_id) {
            let entry = self.slots[slot_idx].as_mut().expect("index/slot mismatch");
            if entry.user_id != user_id {
                return Err(ClientTableWireError::InvalidWatermark { client_id });
            } else if request > entry.watermark {
                let gap = request - entry.watermark;
                entry.committed_window = if gap >= COMMITTED_WINDOW_BITS {
                    1
                } else {
                    (entry.committed_window << gap) | 1
                };
                entry.watermark = request;
                entry.latest_commit = commit_op;
            } else {
                let below = entry.watermark - request;
                if below < COMMITTED_WINDOW_BITS && entry.committed_window & (1 << below) == 0 {
                    entry.committed_window |= 1 << below;
                    // Commits walk in op order, so a newly folded reordered id
                    // is the newest commit unless an install re-walk replays an
                    // older one.
                    entry.latest_commit = entry.latest_commit.max(commit_op);
                }
            }
            return Ok(());
        }

        if self.index.len() >= self.clients_max {
            return Err(ClientTableWireError::TooManyEntries {
                count: u32::try_from(self.index.len() + 1).unwrap_or(u32::MAX),
                max: self.clients_max,
            });
        }
        let Some(slot_idx) = self.first_free_slot() else {
            return Err(ClientTableWireError::InvalidCapacity {
                capacity: self.clients_max,
            });
        };
        let _: Option<usize> = self.index.insert(client_id, slot_idx);
        self.slots[slot_idx] = Some(ClientEntry::watermark_only(
            client_id, user_id, request, 1, commit_op,
        ));
        Ok(())
    }

    /// Replace partition protection atomically. Invalid protection leaves the
    /// existing table intact; a smaller local limit cannot discard live receipts.
    ///
    /// # Errors
    /// Refuses duplicate identities, invalid capacity, inconsistent windows, or receipts.
    #[expect(
        clippy::suspicious_operation_groupings,
        reason = "each check compares a different field of the receipt with its entry on purpose"
    )]
    pub fn install_watermarks(
        &mut self,
        capacity: usize,
        entries: impl IntoIterator<Item = DedupWatermark>,
    ) -> Result<(), ClientTableWireError> {
        debug_assert!(
            !self.mode.cache_replies(),
            "install_watermarks: a reply-caching table installs via decode"
        );
        let mut replacement = Self::with_mode(capacity, self.mode);
        replacement.commit_capacity(capacity)?;
        for entry in entries {
            let slot = replacement.slots.len();
            if slot >= capacity {
                return Err(ClientTableWireError::TooManyEntries {
                    count: u32::try_from(slot + 1).unwrap_or(u32::MAX),
                    max: capacity,
                });
            }
            if entry.client == 0 || entry.session == 0 || entry.committed_window & 1 == 0 {
                return Err(ClientTableWireError::InvalidWatermark {
                    client_id: entry.client,
                });
            }
            if replacement.index.insert(entry.client, slot).is_some() {
                return Err(ClientTableWireError::DuplicateClientId {
                    slot,
                    client_id: entry.client,
                });
            }
            let mut restored = ClientEntry::watermark_only(
                entry.client,
                entry.user_id,
                entry.watermark,
                entry.committed_window,
                entry.latest_commit,
            );
            restored.epoch = entry.session;
            if entry.reply.is_empty() {
                return Err(ClientTableWireError::EmptyRing);
            }
            {
                let reply = Message::<ReplyHeader>::try_from(
                    Owned::<MESSAGE_ALIGN>::copy_from_slice(&entry.reply),
                )
                .map_err(|_| ClientTableWireError::InvalidReply)?;
                let header = reply.header();
                if header.client != entry.client
                    || header.request > entry.watermark
                    || entry.watermark - header.request >= COMMITTED_WINDOW_BITS
                    || entry.committed_window & (1_u128 << (entry.watermark - header.request)) == 0
                    || header.commit != entry.latest_commit
                    || header.commit == 0
                    || header.size as usize != entry.reply.len()
                    || !is_partition_receipt_operation(header.operation)
                {
                    return Err(ClientTableWireError::InvalidReply);
                }
                restored.ring.push_back(CachedReply::from(reply));
            }
            replacement.slots.push(Some(restored));
        }
        *self = replacement;
        Ok(())
    }

    /// Every entry ascending by client: the deterministic form a wire encoding
    /// needs.
    #[must_use]
    pub fn watermarks_sorted(&self) -> Vec<DedupWatermark> {
        let mut entries: Vec<DedupWatermark> = self
            .slots
            .iter()
            .flatten()
            .map(|entry| DedupWatermark {
                client: entry.client_id,
                user_id: entry.user_id,
                watermark: entry.watermark,
                latest_commit: entry.latest_commit,
                committed_window: entry.committed_window,
                session: entry.epoch,
                reply: entry
                    .ring
                    .back()
                    .map_or_else(Vec::new, |reply| reply.as_bytes().to_vec()),
            })
            .collect();
        entries.sort_unstable_by_key(|entry| entry.client);
        entries
    }

    /// Resolve ownership for an exact epoch, including a retained Logout replay.
    #[must_use]
    pub fn user_id_for_session(&self, client_id: u128, session: u64) -> Option<u32> {
        let &slot = self.index.get(&client_id)?;
        let entry = self.slots[slot].as_ref()?;
        (entry.epoch == session).then_some(entry.user_id)
    }

    /// Lowest free slot, growing the array when slots are allocated lazily.
    /// Assignment is identical to the preallocated case: both hand out the
    /// lowest free index, so slot identities and wire encoding do not
    /// depend on the mode.
    ///
    /// The hole scan runs only when a hole exists (`index.len()` is the
    /// occupied count): a lazily grown table below its cap has none, and
    /// scanning it before every push would make the fill quadratic on the
    /// commit path.
    fn first_free_slot(&mut self) -> Option<usize> {
        if self.index.len() < self.slots.len()
            && let Some(index) = self.slots.iter().position(Option::is_none)
        {
            return Some(index);
        }
        (self.slots.len() < self.clients_max).then(|| {
            self.slots.push(None);
            self.slots.len() - 1
        })
    }

    /// Latest cached reply for a client.
    ///
    /// Borrow avoids Arc bump for header-only inspection. Wire-senders
    /// `.clone()` (Arc bump) then `.into_wire_bytes()`.
    #[must_use]
    pub fn get_reply(&self, client_id: u128) -> Option<&CachedReply> {
        let &slot_idx = self.index.get(&client_id)?;
        self.slots[slot_idx].as_ref().map(ClientEntry::latest)
    }

    /// Fence epoch for a registered client. This is the u64 the register
    /// reply hands the client and the wire `session` field carries back.
    #[must_use]
    pub fn get_epoch(&self, client_id: u128) -> Option<u64> {
        let &slot_idx = self.index.get(&client_id)?;
        self.slots[slot_idx]
            .as_ref()
            .filter(|entry| entry.ended_op.is_none())
            .map(|entry| entry.epoch)
    }

    /// Epoch of the session `client_id` holds a slot for, ended or not.
    #[must_use]
    pub fn session_epoch(&self, client_id: u128) -> Option<u64> {
        let &slot_idx = self.index.get(&client_id)?;
        self.slots[slot_idx].as_ref().map(|entry| entry.epoch)
    }

    /// Attach only after the caller has authenticated `user_id` and waited
    /// for the local metadata frontier to cover the requested session.
    /// The registered user owns the session, matching authenticated login
    /// resume. Client ids and epochs are identifiers, not authentication secrets.
    pub fn attach_session(
        &mut self,
        client_id: u128,
        session: u64,
        user_id: u32,
    ) -> Option<SessionAttachment> {
        let &slot_idx = self.index.get(&client_id)?;
        let entry = self.slots[slot_idx].as_mut()?;
        if entry.epoch != session
            || entry.user_id != user_id
            || session == 0
            || entry.ended_op.is_some()
        {
            return None;
        }
        let attachment = entry.attachment.get_or_insert_with(|| Arc::new(()));
        Some(SessionAttachment {
            session: Arc::downgrade(attachment),
            user_id,
            expires_at: u64::MAX,
        })
    }

    /// Every registered client id, in slot order.
    pub fn client_ids(&self) -> impl Iterator<Item = u128> + '_ {
        self.slots
            .iter()
            .filter_map(|slot| slot.as_ref().map(|entry| entry.client_id))
    }

    /// Committed-request watermark for a registered client.
    ///
    /// NOT yet surfaced to clients: `LoginRegisterResponse` carries only
    /// `{user_id, session, server_protocol_version, server_version}` and
    /// `ReplyHeader.context` is hardcoded `0`, so there is no channel for it.
    /// Until one exists, a client that restarts and resumes numbering from
    /// below this value has those requests answered as duplicates
    /// ([`RequestStatus::Duplicate`] / [`RequestStatus::AlreadyApplied`])
    /// rather than executed. Returning it on (re)bind is the missing half of
    /// SDK-side resume; used by tests and recovery assertions today.
    #[must_use]
    pub fn get_watermark(&self, client_id: u128) -> Option<u64> {
        let &slot_idx = self.index.get(&client_id)?;
        self.slots[slot_idx].as_ref().map(|entry| entry.watermark)
    }

    /// Acting user id captured when the client registered.
    #[must_use]
    pub fn get_user_id(&self, client_id: u128) -> Option<u32> {
        let &slot_idx = self.index.get(&client_id)?;
        self.slots[slot_idx].as_ref().map(|entry| entry.user_id)
    }

    /// Active committed entries.
    #[must_use]
    pub fn count(&self) -> usize {
        self.index.len()
    }

    /// Sessions not yet ended, as `(client_id, user_id, epoch)` in slot order.
    /// Never the bind verifier or a cached reply.
    pub fn active_sessions(&self) -> impl Iterator<Item = (u128, u32, u64)> + '_ {
        self.slots
            .iter()
            .flatten()
            .filter(|entry| entry.ended_op.is_none())
            .map(|entry| (entry.client_id, entry.user_id, entry.epoch))
    }
}

/// Failure decoding the state-transfer WIRE encoding of a client table
/// ([`ClientTable::encode`] / [`ClientTable::decode`]).
///
/// Distinct from [`ClientTableDecodeError`], which covers the msgpack
/// CHECKPOINT encoding read off local disk. The two formats validate the same
/// invariants against differently-trusted inputs: a checkpoint is this node's
/// own bytes, while these arrive from a peer.
#[derive(Debug)]
pub enum ClientTableWireError {
    /// Byte stream ended mid-field.
    Truncated,
    /// Leading magic is not [`CLIENT_TABLE_MAGIC`].
    BadMagic,
    /// Trailing hash does not match the content.
    ChecksumMismatch {
        /// Checksum the trailer carries.
        expected: u64,
        /// Checksum of the content.
        actual: u64,
    },
    /// Encoded entry count exceeds [`CLIENTS_TABLE_SLOT_MAX`], the allocation
    /// ceiling no valid table can reach.
    TooManyEntries {
        /// Entry count the table would reach.
        count: u32,
        /// Ceiling on the entry count.
        max: usize,
    },
    /// A cached reply's bytes do not parse as a valid reply message.
    InvalidReply,
    /// A client's protection cannot be committed or installed: client id 0, a
    /// different owner or session, or a receipt that is not a valid window.
    InvalidWatermark {
        /// The client whose protection was refused.
        client_id: u128,
    },
    /// A capacity of zero, above [`CLIENTS_TABLE_SLOT_MAX`], below the live
    /// entries or unlike the committed one, or no free slot under it.
    InvalidCapacity {
        /// The refused capacity.
        capacity: usize,
    },
    /// An entry carries an empty reply ring (violates the never-empty
    /// invariant registration establishes).
    EmptyRing,
    /// Two entries claim the same `client_id`. Indexing them would leave one
    /// slot occupied but unindexed, which desynchronizes the capacity check in
    /// [`ClientTable::commit_register`] from the actual occupancy.
    DuplicateClientId {
        /// Entry that repeats the client.
        slot: usize,
        /// The repeated client id.
        client_id: u128,
    },
    /// A reply ring longer than [`REPLY_RING_CAPACITY`], which is every reply
    /// `transferable_replies` ever writes. `encode` writes the length as a
    /// `u8`, and a peer that sends more replies than this crate transfers is
    /// reporting state this one cannot have produced.
    RingTooLong {
        /// Entry with the long ring.
        slot: usize,
        /// Replies the entry carries.
        len: u8,
        /// Most replies an entry may carry.
        max: usize,
    },
}

impl std::fmt::Display for ClientTableWireError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Truncated => write!(f, "encoded client table truncated"),
            Self::BadMagic => write!(f, "encoded client table has wrong magic"),
            Self::ChecksumMismatch { expected, actual } => write!(
                f,
                "client table checksum mismatch: expected {expected:#018x}, actual {actual:#018x}"
            ),
            Self::TooManyEntries { count, max } => {
                write!(f, "encoded client table holds {count} entries, max {max}")
            }
            Self::InvalidReply => write!(f, "encoded client table holds an invalid cached reply"),
            Self::InvalidWatermark { client_id } => {
                write!(f, "invalid committed watermark for client {client_id}")
            }
            Self::InvalidCapacity { capacity } => write!(
                f,
                "invalid or conflicting committed retry capacity {capacity}"
            ),
            Self::EmptyRing => write!(f, "encoded client table entry has an empty reply ring"),
            Self::DuplicateClientId { slot, client_id } => write!(
                f,
                "encoded client table repeats client {client_id} at entry {slot}"
            ),
            Self::RingTooLong { slot, len, max } => write!(
                f,
                "encoded client table entry {slot} has a {len}-reply ring, max {max}"
            ),
        }
    }
}

impl std::error::Error for ClientTableWireError {}

impl From<Truncated> for ClientTableWireError {
    fn from(_: Truncated) -> Self {
        Self::Truncated
    }
}

/// Format tag for [`ClientTable::encode`]; bump on layout change.
///
/// That includes any `ReplyHeader` layout move -- cached replies are embedded
/// as raw wire bytes, so an artifact written under an older header layout must
/// be refused, not silently misread. `ICT2`: `status` sits at offset 216 (the
/// pre-`ICT2` layout carried a `namespace` word before it).
/// `ICT6`: every entry carries the token it was opened with.
pub const CLIENT_TABLE_MAGIC: [u8; 4] = *b"ICT6";

/// Per-entry fixed fields in the wire encoding: `client(u128) epoch(u64)
/// user_id(u32) token_id(u64) watermark(u64) bind_verifier([u8; 32]) ended_op(u64)
/// ring_len(u8)`.
const ENCODED_ENTRY_FIXED_LEN: usize = size_of::<u128>()
    + size_of::<u64>()
    + size_of::<u32>()
    + size_of::<u64>()
    + size_of::<u64>()
    + size_of::<u8>()
    + BIND_SECRET_BYTES
    + size_of::<u64>();

impl ClientTable {
    /// Encode committed capacity and session protection for state transfer.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "capacity is at most `CLIENTS_TABLE_SLOT_MAX` (2^16), an entry carries at most \
                  `REPLY_RING_CAPACITY` replies, and a reply is a wire message with a `u32` size"
    )]
    pub fn encode(&self) -> Vec<u8> {
        // Size exactly rather than guess: each cached reply is a full wire
        // message, so at the default client cap a guessed reservation is off by
        // orders of magnitude and costs several reallocs of a multi-MB buffer
        // on the serving primary's pump, once per offer build.
        let entries = self.slots.iter().flatten();
        let reserved = CLIENT_TABLE_MAGIC.len()
            + 2 * size_of::<u32>()
            + entries
                .map(|entry| {
                    ENCODED_ENTRY_FIXED_LEN
                        + entry
                            .transferable_replies()
                            .map(|reply| size_of::<u32>() + reply.bytes.len())
                            .sum::<usize>()
                })
                .sum::<usize>()
            + size_of::<u64>();
        let mut out = Vec::with_capacity(reserved);
        out.extend_from_slice(&CLIENT_TABLE_MAGIC);
        out.extend_from_slice(&(self.clients_max as u32).to_le_bytes());
        out.extend_from_slice(&(self.index.len() as u32).to_le_bytes());
        for (slot_idx, slot) in self.slots.iter().enumerate() {
            let Some(entry) = slot else { continue };
            debug_assert_eq!(self.index.get(&entry.client_id), Some(&slot_idx));
            out.extend_from_slice(&entry.client_id.to_le_bytes());
            out.extend_from_slice(&entry.epoch.to_le_bytes());
            out.extend_from_slice(&entry.user_id.to_le_bytes());
            out.extend_from_slice(&entry.token_id.to_le_bytes());
            out.extend_from_slice(&entry.watermark.to_le_bytes());
            out.extend_from_slice(&entry.bind_verifier);
            out.extend_from_slice(&entry.ended_op.unwrap_or(0).to_le_bytes());
            out.push(entry.transferable_replies().count() as u8);
            for reply in entry.transferable_replies() {
                let bytes = reply.bytes.as_slice();
                out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                out.extend_from_slice(bytes);
            }
        }
        debug_assert_eq!(out.len() + size_of::<u64>(), reserved, "encode reservation");
        let trailer = crate::state_manifest::state_artifact_checksum(&out);
        out.extend_from_slice(&trailer.to_le_bytes());
        out
    }

    /// Decode the current format, retaining its committed capacity.
    ///
    /// # Errors
    /// Refuses corrupt, truncated, unsupported, or internally inconsistent protection.
    pub fn decode(bytes: &[u8]) -> Result<Self, ClientTableWireError> {
        let content = split_verified_trailer(bytes).map_err(|mismatch| match mismatch {
            Some((expected, actual)) => ClientTableWireError::ChecksumMismatch { expected, actual },
            None => ClientTableWireError::Truncated,
        })?;

        let mut reader = LeCursor::new(content);
        let magic = reader.take(CLIENT_TABLE_MAGIC.len())?;
        if magic != CLIENT_TABLE_MAGIC {
            return Err(ClientTableWireError::BadMagic);
        }
        let capacity = reader.u32()? as usize;
        let count = reader.u32()?;
        // Bound the allocation on the same slot ceiling `from_snapshot` uses;
        // `count` is a peer-supplied u32 and this is the only check between it
        // and `Self::new`'s eager Vec resize.
        if count as usize > capacity || capacity > CLIENTS_TABLE_SLOT_MAX {
            return Err(ClientTableWireError::TooManyEntries {
                count,
                max: capacity.min(CLIENTS_TABLE_SLOT_MAX),
            });
        }

        let mut table = Self::new(capacity);
        table.commit_capacity(capacity)?;
        for slot_idx in 0..count as usize {
            let client_id = reader.u128()?;
            let epoch = reader.u64()?;
            let user_id = reader.u32()?;
            let token_id = reader.u64()?;
            let watermark = reader.u64()?;
            let bind_verifier = reader
                .take(BIND_SECRET_BYTES)?
                .try_into()
                .map_err(|_| ClientTableWireError::Truncated)?;
            let ended_op = match reader.u64()? {
                0 => None,
                op => Some(op),
            };
            let ring_len = reader.u8()?;
            if ring_len == 0 {
                return Err(ClientTableWireError::EmptyRing);
            }
            // The artifact checksum only proves the bytes survived transit; it
            // says nothing about the peer that computed them. Bounding at what
            // `transferable_replies` emits keeps an installed ring inside the
            // unconditional floor, so it satisfies `trim_ring`'s byte budget on
            // arrival and needs no trimming of its own.
            if usize::from(ring_len) > REPLY_RING_CAPACITY {
                return Err(ClientTableWireError::RingTooLong {
                    slot: slot_idx,
                    len: ring_len,
                    max: REPLY_RING_CAPACITY,
                });
            }
            let mut ring = VecDeque::with_capacity(REPLY_RING_CAPACITY);
            for _ in 0..ring_len {
                let reply_len = reader.u32()? as usize;
                let reply_bytes = reader.take(reply_len)?;
                let owned = Owned::<MESSAGE_ALIGN>::copy_from_slice(reply_bytes);
                let message = Message::<GenericHeader>::try_from(owned)
                    .map_err(|_| ClientTableWireError::InvalidReply)?
                    .try_into_typed::<ReplyHeader>()
                    .map_err(|_| ClientTableWireError::InvalidReply)?;
                ring.push_back(CachedReply::from(message));
            }
            let latest_commit = ring
                .back()
                .ok_or(ClientTableWireError::EmptyRing)?
                .header()
                .commit;
            let restored = ClientEntry {
                bind_verifier,
                ended_op,
                epoch,
                attachment: None,
                user_id,
                token_id,
                watermark,
                committed_window: 0,
                ring,
                client_id,
                latest_commit,
            };
            if !restored.valid_metadata_protection() {
                return Err(ClientTableWireError::InvalidWatermark { client_id });
            }
            table.slots[slot_idx] = Some(restored);
            // Reject rather than overwrite, as the checkpoint decoder does. An
            // overwrite would leave an occupied slot outside the index, breaking
            // capacity accounting and session lookup.
            if let Some(first_slot) = table.index.insert(client_id, slot_idx) {
                return Err(ClientTableWireError::DuplicateClientId {
                    slot: first_slot,
                    client_id,
                });
            }
        }
        if !reader.remaining().is_empty() {
            return Err(ClientTableWireError::Truncated);
        }
        Ok(table)
    }

    /// Protection slots fixed by the first committed prepare's capacity.
    /// Recovery and transfer preserve that limit over local configuration.
    #[must_use]
    pub const fn capacity(&self) -> usize {
        self.clients_max
    }
}

impl ClientEntry {
    /// Partition identity initialized before its session and receipt are installed.
    /// Bit 0 is always set because the watermark itself is committed.
    const fn watermark_only(
        client_id: u128,
        user_id: u32,
        watermark: u64,
        committed_window: u128,
        commit_op: u64,
    ) -> Self {
        Self {
            bind_verifier: [0; 32],
            ended_op: None,
            epoch: 0,
            attachment: None,
            user_id,
            token_id: 0,
            watermark,
            committed_window: committed_window | 1,
            ring: VecDeque::new(),
            client_id,
            latest_commit: commit_op,
        }
    }

    const fn check_slice_request(&self, request: u64) -> SliceRequestStatus {
        if request > self.watermark {
            return SliceRequestStatus::New;
        }
        let below = self.watermark - request;
        if below >= COMMITTED_WINDOW_BITS {
            return SliceRequestStatus::AgedOut;
        }
        if self.committed_window & (1 << below) == 0 {
            SliceRequestStatus::New
        } else {
            SliceRequestStatus::Committed
        }
    }

    fn valid_metadata_protection(&self) -> bool {
        if self.client_id == 0
            || self.epoch == 0
            || self.token_id >= self.epoch
            || self.latest_commit < self.epoch
        {
            return false;
        }
        let Some(latest) = self.ring.back() else {
            return false;
        };
        let header = latest.header();
        if header.request != self.watermark
            || header.commit != self.latest_commit
            || self.ended_op.is_some_and(|ended| {
                ended < self.latest_commit
                    || (ended == self.latest_commit
                        && !matches!(
                            header.operation,
                            Operation::Logout
                                | Operation::UpdateUserResolved
                                | Operation::DeleteUser
                                | Operation::DeletePersonalAccessToken
                                | Operation::ChangePassword
                        ))
            })
        {
            return false;
        }
        let mut previous = None;
        for receipt in &self.ring {
            let receipt_header = receipt.header();
            if receipt_header.client != self.client_id
                || receipt_header.commit < self.epoch
                || receipt_header.request > self.watermark
                || (receipt_header.request == REGISTER_REQUEST_ID
                    && (receipt_header.operation != iggy_binary_protocol::Operation::Register
                        || receipt_header.commit != self.epoch))
                || (receipt_header.request != REGISTER_REQUEST_ID
                    && receipt_header.operation == iggy_binary_protocol::Operation::Register)
                || previous.is_some_and(|(request, commit)| {
                    receipt_header.request <= request || receipt_header.commit <= commit
                })
            {
                return false;
            }
            previous = Some((receipt_header.request, receipt_header.commit));
        }
        true
    }

    /// Latest committed reply (register or app op).
    ///
    /// # Panics
    /// Unreachable: registration seeds the ring and pops happen only when
    /// displaced by a newer push.
    #[expect(
        clippy::expect_used,
        reason = "registration seeds the ring, and a pop only follows a newer push"
    )]
    fn latest(&self) -> &CachedReply {
        self.ring
            .back()
            .expect("ring is never empty after registration")
    }

    /// The newest replies a state transfer carries, oldest first.
    ///
    /// Capped at [`REPLY_RING_CAPACITY`] rather than shipping whatever
    /// retention holds locally: an artifact a recovering node has to fetch is
    /// worth keeping small, and the deeper history rebuilds itself from the
    /// receiver's own commits. The cost is a late retrier's result bytes on the
    /// transferred node, never its at-most-once fence, which is the bound
    /// [`REPLY_RING_CAPACITY`] documents.
    fn transferable_replies(&self) -> impl Iterator<Item = &CachedReply> {
        self.ring
            .iter()
            .skip(self.ring.len().saturating_sub(REPLY_RING_CAPACITY))
    }

    /// Cached reply whose `request` matches (scan order is irrelevant
    /// because request numbers in the ring are unique).
    fn find_cached(&self, request: u64) -> Option<&CachedReply> {
        self.ring
            .iter()
            .find(|cached| cached.header().request == request)
    }

    /// Push the newest committed reply, drop the oldest ones retention no
    /// longer covers, and refresh the denormalized `latest_commit`.
    fn push_latest(&mut self, cached: CachedReply) {
        self.latest_commit = cached.header().commit;
        self.ring.push_back(cached);
        self.trim_ring();
    }

    /// Drop the oldest replies once the entry holds more than
    /// [`REPLY_RING_CAPACITY`] and exceeds [`REPLY_RING_RETENTION_BYTES`].
    ///
    /// The total is summed here rather than denormalized onto the entry: no
    /// reply is shorter than a header, so the budget holds the ring to 32
    /// entries and this is a bounded walk of buffer lengths with no header
    /// casts, and it leaves no running total for the sites that write the ring
    /// to drift out of sync with.
    #[expect(
        clippy::expect_used,
        reason = "the loop runs only while the ring holds more than `REPLY_RING_CAPACITY` replies"
    )]
    fn trim_ring(&mut self) {
        let mut bytes: usize = self.ring.iter().map(CachedReply::byte_len).sum();
        while self.ring.len() > REPLY_RING_CAPACITY && bytes > REPLY_RING_RETENTION_BYTES {
            let dropped = self.ring.pop_front().expect("length checked above");
            bytes -= dropped.byte_len();
        }
    }
}

#[cfg(test)]
#[expect(
    clippy::cast_possible_truncation,
    reason = "test fixtures cast small header sizes and table limits into wire fields"
)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests;
