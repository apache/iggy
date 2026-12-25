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

//! The metadata checkpoint: its format, its versions, and the capture that
//! encodes it a step at a time.

use crate::change_log::{ChangeLogEncoder, ChangeLogSnapshot, RingSnapshot};
use crate::stm::segment::StreamSegmentRef;
use crate::stm::stream::{Stream, StreamsCapture, StreamsEncoder, StreamsSnapshot};
use crate::stm::user::{UsersEncoder, UsersSnapshot};
use iggy_binary_protocol::IGGY_PROTOCOL_VERSION;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::fmt;
use std::sync::Arc;

/// The snapshot format written before the metadata activation barrier.
///
/// Each version identifies a serialized shape and its invariants. Bump it when
/// fields change, including nested fields: `MessagePack` encodes structs
/// positionally, so a layout change can reinterpret bytes without an error.
///
/// [`MetadataSnapshot::decode`] accepts versions 21 through 31. It checks the
/// version before deserializing the payload.
///
/// Version 2: `status` sits at reply-header offset 216 (version 1 carried a
/// `namespace` word before it), which the client table's cached replies embed as raw
/// wire bytes msgpack cannot introspect.
///
/// Version 3: `TopicSnapshot` dropped `replication_factor` from the middle of the
/// struct and gained `options`. Both changes land in the same element count, so a
/// version 2 file decoded under this shape does not fail cleanly: msgpack reads the
/// old `replication_factor` byte as `message_expiry` and walks every later field one
/// position out of place. The bump is what turns that into
/// `UnsupportedFormatVersion` instead of an opaque deserializer error, or worse a
/// silent misread.
///
/// Version 5: `PartitionSnapshot` gained `created_view` as a trailing, defaulted
/// field.
///
/// Version 7: session protection no longer stores a payload fingerprint.
///
/// Version 8: streams persist the revision of their partition incarnations.
///
/// Version 10: `PartitionSnapshot` dropped `purge_generation`.
///
/// Version 11: streams also persist pending lifecycle intents, and each
/// `TopicSnapshot` the op of its last consumer group catalog change.
///
/// Version 12: pending consumer group owner generations equal their metadata
/// operation, replacing independently incremented generations.
///
/// Version 13: `TopicSnapshot` dropped its typed expiry, compression and size
/// fields, which the options map already holds, and `StreamSnapshot` gained
/// `created_op`, the identity of a stream incarnation.
///
/// Version 14: `TopicSnapshot` gained `created_op`, the identity of a topic
/// incarnation, and the snapshot carries the metadata change log.
///
/// Version 15: `PartitionSnapshot` gained `members` and `retirement_debt_op`,
/// and each pending lifecycle target `retired_members`, as trailing, defaulted
/// fields.
///
/// Version 16: `PartitionSnapshot` gained `created_op`, the metadata op of a
/// partition incarnation, as a trailing, defaulted field.
///
/// Version 17: `StreamSnapshot` and `TopicSnapshot` gained `shadow`, the peer
/// stream or topic incarnation that a shadow stream or topic serves, as
/// trailing, defaulted fields.
///
/// Version 18: `TopicSnapshot` gained `recovered_from`, the cluster that lost
/// every disk whose geo topic a recovery restored, as a trailing, defaulted
/// field.
///
/// Version 19: `StreamsSnapshot` gained `retired_origins`, the geo peers that
/// never return, and the shadow record of a topic its peer's `retention`,
/// both as trailing, defaulted fields.
///
/// Version 20: the shadow record of a topic gained the peer's `geo_mode`, as a
/// trailing, defaulted field.
///
/// Version 21: `UserSnapshot` gained `access_revision`, each
/// `PersonalAccessTokenSnapshot` the `id` of the op that created it, and each
/// `ClientEntrySnapshot` the `token_id` of the token it was opened with. None
/// has a default that could stand in for the real value.
///
/// Version 22: `StreamsSnapshot` gained `cluster`, the membership revision,
/// the admission operations and their request identities, as a trailing,
/// defaulted field, so version 21 stays readable.
///
/// Version 23: `StreamsSnapshot` gained `segments`, the segment files that
/// hold the streams, as a trailing, defaulted field. A root lists its streams
/// inline or in segment files, never both. A snapshot of version 21 or 22 has
/// no list, so it reads as a root with every stream inline.
///
/// Version 24: `ClusterState` gained the static disk bindings, the partition
/// moves, the metadata group's committed voters and the transitions of its
/// own voters, the store claim and the settled store objects of each node,
/// and each `PartitionSnapshot` its configuration epoch, member
/// disks, epoch view and move in progress, all as trailing, defaulted fields,
/// so versions 21 through 23 stay readable.
///
/// Version 25: `StreamsSnapshot` gained `predecessors`, the clusters whose geo
/// topics a recovery restored, and `restored_revision`, the shadow record of a topic `origin_tiers` and
/// `unproven`, and `PartitionSnapshot` `first_offset_deleted`, as trailing,
/// defaulted fields, so versions 21 through 24 stay readable. A cluster before
/// its first release activation can go back to the previous build, so
/// `restored_revision` and `first_offset_deleted` are written only once set.
pub const SNAPSHOT_FORMAT_VERSION: u32 = 25;
/// Snapshot with movement and cancellation records.
pub const MOVEMENT_SNAPSHOT_FORMAT_VERSION: u32 = 28;
/// Metadata format after the ordered activation barrier.
pub const ACTIVATED_SNAPSHOT_FORMAT_VERSION: u32 = 29;
/// Metadata format once the cluster holds migration state: `ClusterState`
/// gained `migration` as a trailing field after `activation`, which a
/// migration requires to be present.
pub const MIGRATION_SNAPSHOT_FORMAT_VERSION: u32 = 30;
/// Metadata format once `ClusterState` records a released disk.
///
/// `ClusterState` gained `released_disks` as a trailing field after
/// `migration`, written only while the set is non-empty so older builds report
/// [`SnapshotError::UnsupportedFormatVersion`] instead of a length mismatch.
pub const RELEASED_DISKS_SNAPSHOT_FORMAT_VERSION: u32 = 31;

/// Oldest format version [`MetadataSnapshot::decode`] still reads.
///
/// Version 21 carries the access revision every credential check compares and
/// the token each session was opened with. An older snapshot has neither, so
/// it could only restore accounts and sessions that no credential proves, and
/// is refused.
///
/// A node keeps a root of format 21 through 23 until its first checkpoint above the
/// op of that root. A state transfer ships such a root as it is, and the receiver
/// writes the bytes that it received. So a node of this build can hold one
/// at any time: raise this minimum only together with the storage format
/// marker of the server.
///
/// The minimum bounds the records of the segment files too. Each listed file
/// holds records in the layout of its root, because the first checkpoint of a
/// build on a root of another version writes every stream to new files.
pub const MIN_READABLE_SNAPSHOT_FORMAT_VERSION: u32 = 21;

/// The release that wrote a snapshot: the packed `iggy_binary_protocol` semver of
/// this build. [`iggy_binary_protocol::ProtocolVersion`] documents the packing and
/// renders it as `major.minor.patch`.
///
/// Provenance, never a gate. The format version says whether the bytes are
/// readable; this says which build produced them, which matters most for a snapshot
/// that arrived over state transfer from a machine whose build this node otherwise
/// has no record of.
///
/// A build constant, identical on every replica, so two replicas holding identical
/// state still serialize identically (see [`MetadataSnapshot`]).
pub const SNAPSHOT_WRITER_RELEASE: u32 = IGGY_PROTOCOL_VERSION;

const _: () = assert!(SNAPSHOT_WRITER_RELEASE > 0);

/// Why a snapshot could not be written, read, restored or installed.
#[derive(Debug)]
pub enum SnapshotError {
    /// The state of the snapshot breaks the named rule.
    InvalidState(&'static str),
    /// Serialization failed.
    Serialize(rmp_serde::encode::Error),
    /// Deserialization failed.
    Deserialize(rmp_serde::decode::Error),
    /// The embedded client table contains invalid sessions or retry receipts.
    ClientTable(consensus::client_table::ClientTableDecodeError),
    /// Committed retry protection is absent from the snapshot.
    MissingClientTable,
    /// I/O error during snapshot persist/load.
    Io(std::io::Error),
    /// A segment listed by the snapshot could not be loaded.
    ReferencedSegment {
        /// Path of the segment named by the snapshot.
        path: std::path::PathBuf,
        /// Reason the segment could not be read or decoded.
        source: Box<Self>,
    },
    /// I/O error during a specific stage of snapshot persistence.
    /// The caller can inspect the stage to decide whether to retry
    /// (e.g. `Rename`) or start from scratch (e.g. `Write`, `Sync`).
    Persist {
        /// The stage that failed.
        stage: PersistStage,
        /// The error of the stage.
        source: std::io::Error,
    },
    /// The snapshot's integrity trailer does not match its payload: a torn or
    /// bit-rotted checkpoint. Refuse to restore from it rather than feed corrupt state
    /// into the state machine.
    ChecksumMismatch {
        /// The checksum that the trailer records.
        expected: u128,
        /// The checksum of the payload.
        actual: u128,
    },
    /// Snapshot integrity framing is absent or damaged.
    InvalidTrailer,
    /// Snapshot file is too short to contain a valid checksum.
    Truncated {
        /// The size of the file in bytes.
        size: u64,
    },
    /// The snapshot was written in a format version this build does not read: a
    /// different build wrote it, on this disk or on a state-transfer peer. Refuse it
    /// rather than let msgpack read one field's bytes as another's. The version is
    /// peeked ahead of the rest of the payload, so this fires even when nothing past
    /// it is recognizable.
    UnsupportedFormatVersion {
        /// The version of the snapshot.
        found: u32,
        /// The version that this build writes.
        expected: u32,
    },
    /// A state-transfer descriptor's frontiers contradict its artifacts: a
    /// `commit_op` below the snapshot the same offer ships, or a client-table
    /// frontier outside the snapshot-to-commit range. Both are impossible from a
    /// caught-up-primary offer, so the install is refused and the receiver falls
    /// back to journal repair rather than moving its frontiers off a bad
    /// manifest.
    IncoherentManifest {
        /// The sequence number of the offered snapshot.
        snapshot_seq: u64,
        /// The commit op of the offer.
        commit_op: u64,
        /// The frontier of the offered client table.
        table_frontier: u64,
    },
    /// A state transfer needed a superblock write before truncating the WAL
    /// above `snapshot_seq` and that write failed. Two causes require the write:
    /// a lowered history certificate binding (removing the entry the durable
    /// certificate names would leave boot certifying no view) or the storage
    /// recovery flag (removing uncommitted entries this replica may have acked
    /// requires marking the replica untrusted first). The WAL suffix stays.
    TransferSuperblockNotDurable {
        /// The sequence number of the installed snapshot.
        snapshot_seq: u64,
    },
    /// A state transfer leaves `tail` ops between the journal floor and the
    /// frontier of its client table, more than the WAL has slots. No checkpoint
    /// runs below that frontier, so the replica could never journal the tail.
    TransferTailExceedsJournal {
        /// The ops between the journal floor and the client table frontier.
        tail: u64,
        /// The slots of the WAL.
        journal_slots: usize,
    },
}

/// Stage at which snapshot persistence failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PersistStage {
    /// Creating or writing the temp file failed. The temp file may contain
    /// partial data. Safe to delete and retry from scratch.
    Write,
    /// Fsync of the temp file failed. The data may not be durable.
    /// Safe to delete the temp file and retry from scratch.
    Sync,
    /// Atomic rename of temp -> final path failed. The temp file contains
    /// a complete, synced snapshot. Safe to retry just the rename.
    Rename,
    /// Fsync of the parent directory after rename failed. The rename
    /// succeeded but may not be durable. Safe to retry just the dir sync.
    DirSync,
}

impl fmt::Display for SnapshotError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidState(reason) => write!(f, "invalid snapshot state: {reason}"),
            Self::Serialize(e) => write!(f, "snapshot serialization failed: {e}"),
            Self::Deserialize(e) => write!(f, "snapshot deserialization failed: {e}"),
            Self::ClientTable(e) => write!(f, "snapshot client table is invalid: {e}"),
            Self::MissingClientTable => write!(f, "snapshot client table is missing"),
            Self::Io(e) => write!(f, "snapshot I/O error: {e}"),
            Self::ReferencedSegment { path, source } => {
                write!(
                    f,
                    "referenced metadata segment {}: {source}",
                    path.display()
                )
            }
            Self::Persist { stage, source } => {
                write!(f, "snapshot persist failed at {stage:?} stage: {source}")
            }
            Self::ChecksumMismatch { expected, actual } => {
                write!(
                    f,
                    "snapshot checksum mismatch: expected {expected:#034x}, actual {actual:#034x}"
                )
            }
            Self::InvalidTrailer => write!(f, "snapshot integrity trailer is absent or damaged"),
            Self::Truncated { size } => {
                write!(
                    f,
                    "snapshot file truncated: {size} bytes (too short for checksum)"
                )
            }
            Self::UnsupportedFormatVersion { found, expected } => {
                write!(
                    f,
                    "snapshot format version {found} is incompatible with this build, which \
                     reads version {expected}"
                )
            }
            Self::IncoherentManifest {
                snapshot_seq,
                commit_op,
                table_frontier,
            } => {
                write!(
                    f,
                    "incoherent state transfer manifest: snapshot at op {snapshot_seq}, \
                     commit_op {commit_op}, table frontier {table_frontier}"
                )
            }
            Self::TransferSuperblockNotDurable { snapshot_seq } => {
                write!(
                    f,
                    "state transfer to op {snapshot_seq} failed to write its superblock update \
                     (history certificate binding or storage recovery flag); the WAL suffix \
                     above it was kept"
                )
            }
            Self::TransferTailExceedsJournal {
                tail,
                journal_slots,
            } => {
                write!(
                    f,
                    "state transfer tail of {tail} ops does not fit the WAL: \
                     `metadata.journal_slots` is {journal_slots}"
                )
            }
        }
    }
}

impl std::error::Error for SnapshotError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Serialize(e) => Some(e),
            Self::Deserialize(e) => Some(e),
            Self::ClientTable(e) => Some(e),
            Self::Io(e) | Self::Persist { source: e, .. } => Some(e),
            Self::ReferencedSegment { source, .. } => Some(source.as_ref()),
            Self::InvalidState(..)
            | Self::ChecksumMismatch { .. }
            | Self::MissingClientTable
            | Self::InvalidTrailer
            | Self::Truncated { .. }
            | Self::UnsupportedFormatVersion { .. }
            | Self::IncoherentManifest { .. }
            | Self::TransferSuperblockNotDurable { .. }
            | Self::TransferTailExceedsJournal { .. } => None,
        }
    }
}

impl From<std::io::Error> for SnapshotError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

/// The snapshot container for all metadata state machines.
/// Each field corresponds to one state machine's serialized state.
///
/// Serialized-form invariant: every collection here and in the nested `*Snapshot`
/// types must keep a deterministic order (`Vec` or `BTreeMap`, never an unordered
/// `HashMap`/`HashSet`/`AHashMap`). The checkpoint pairing hashes bytes on both sides
/// (`impls::metadata::checkpoint_checksum`), so it no longer depends on this, but
/// cross-replica state comparison and any future content-addressed transfer do: two
/// replicas with identical state must serialize identically. Regression guards:
/// `stream::tests::snapshots::populated_streams_snapshot_reencode_is_byte_stable` and
/// `impls::metadata::tests::snapshots::populated_snapshot_reencode_and_checksum_are_stable`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetadataSnapshot {
    /// The version of the snapshot format in use, reserved for breaking changes.
    /// See [`SNAPSHOT_FORMAT_VERSION`]; [`Self::decode`] reads back to
    /// [`MIN_READABLE_SNAPSHOT_FORMAT_VERSION`] and refuses anything else.
    ///
    /// First field deliberately: msgpack encodes the struct positionally, so this is
    /// the one element [`peek_format_version`] can pull out before it knows the rest
    /// of the layout.
    pub version: u32,
    /// Timestamp when the snapshot was created (microseconds since epoch).
    pub created_at: u64,
    /// Monotonically increasing snapshot sequence number.
    pub sequence_number: u64,
    /// Users state machine snapshot data.
    pub users: Option<UsersSnapshot>,
    /// Streams state machine snapshot data (consumer groups are nested inside
    /// each topic).
    pub streams: Option<StreamsSnapshot>,
    /// Client-table state (sessions + at-most-once dedup replies) at the checkpoint
    /// op. Not a state machine, but folded in so a restart that drained the WAL
    /// prefix still recovers pre-checkpoint sessions.
    pub client_table: Option<consensus::ClientTableSnapshot>,
    /// The change log at the checkpoint op. Not a state machine either, it
    /// is folded in so a restart or a transfer keeps the history readers
    /// resume from.
    pub change_log: ChangeLogSnapshot,
    /// The release that wrote this snapshot, as a packed `iggy_binary_protocol`
    /// semver. Provenance only, never a gate. See [`SNAPSHOT_WRITER_RELEASE`].
    pub writer_release: u32,
}

impl Default for MetadataSnapshot {
    fn default() -> Self {
        Self::new(0)
    }
}

impl MetadataSnapshot {
    /// Create a new snapshot with the given sequence number.
    #[must_use]
    pub const fn new(sequence_number: u64) -> Self {
        Self {
            version: SNAPSHOT_FORMAT_VERSION,
            // Deterministic placeholder. The real creation time is stamped by
            // `Snapshot::create` from the consensus-injected clock (see
            // `VsrConsensus::clock_realtime_micros`) so a replayed simulator
            // seed reproduces identical snapshot bytes; reading the wall clock
            // here would reintroduce a nondeterministic input.
            created_at: 0,
            sequence_number,
            users: None,
            streams: None,
            client_table: None,
            change_log: ChangeLogSnapshot {
                log_id: None,
                last_record_op: 0,
                resource: RingSnapshot {
                    evicted_through_op: 0,
                    evicted_through_ordinal: 0,
                    evicted_through_timestamp: 0,
                    entries: Vec::new(),
                },
                activity: RingSnapshot {
                    evicted_through_op: 0,
                    evicted_through_ordinal: 0,
                    evicted_through_timestamp: 0,
                    entries: Vec::new(),
                },
            },
            writer_release: SNAPSHOT_WRITER_RELEASE,
        }
    }

    /// Encode the snapshot to msgpack bytes.
    ///
    /// # Errors
    /// Returns `SnapshotError::Serialize` if msgpack serialization fails.
    pub fn encode(&self) -> Result<Vec<u8>, SnapshotError> {
        rmp_serde::to_vec(self).map_err(SnapshotError::Serialize)
    }

    /// Decode a self-contained snapshot from msgpack bytes, refusing a format
    /// version this build does not read.
    ///
    /// The version is checked before the payload is deserialized, so a snapshot
    /// whose layout past that field is unknown is refused by version rather than by
    /// whichever later field happened to misparse.
    ///
    /// # Errors
    /// [`SnapshotError::UnsupportedFormatVersion`] when the stamped version is
    /// outside [`MIN_READABLE_SNAPSHOT_FORMAT_VERSION`]..=[`RELEASED_DISKS_SNAPSHOT_FORMAT_VERSION`],
    /// or [`SnapshotError::Deserialize`] if `MessagePack` deserialization fails.
    /// [`SnapshotError::InvalidState`] for a root that lists segment files and
    /// for state that does not restore.
    pub fn decode(bytes: &[u8]) -> Result<Self, SnapshotError> {
        let snapshot = Self::decode_root(bytes)?;
        snapshot.validate()?;
        Ok(snapshot)
    }

    /// Decode a root, which can list segment files in place of its streams.
    /// The state is not validated: the streams of such a root are in its
    /// files.
    ///
    /// # Errors
    /// As [`Self::decode`] for the version and the layout, and
    /// [`SnapshotError::InvalidState`] for a root that holds streams inline
    /// and lists segment files.
    pub(crate) fn decode_root(bytes: &[u8]) -> Result<Self, SnapshotError> {
        // Bytes carrying no readable version are not a snapshot at all, so they fall
        // through to the deserializer, whose error names what actually went wrong.
        if let Some(version) = peek_format_version(bytes) {
            ensure_readable_format_version(version)?;
        }
        let mut snapshot: Self =
            rmp_serde::from_slice(bytes).map_err(SnapshotError::Deserialize)?;
        if let Some(streams) = &mut snapshot.streams
            && !streams.cluster.migration.is_empty()
        {
            streams.cluster.migration.local_cluster = snapshot.change_log.log_id;
        }
        if snapshot
            .streams
            .as_ref()
            .is_some_and(|streams| !streams.items.is_empty() && !streams.segments.is_empty())
        {
            return Err(SnapshotError::InvalidState(
                "a root holds streams inline and lists segment files",
            ));
        }
        Ok(snapshot)
    }

    /// Encode this self-contained snapshot as a root that lists `segments` in
    /// place of its streams. The streams leave the snapshot for the encode
    /// and return after it, so no stream is copied.
    ///
    /// # Errors
    /// [`SnapshotError::InvalidState`] without a streams section, else as
    /// [`Self::encode`].
    pub(crate) fn encode_root(
        &mut self,
        segments: &[StreamSegmentRef],
    ) -> Result<Vec<u8>, SnapshotError> {
        let Some(streams_section) = &mut self.streams else {
            return Err(SnapshotError::InvalidState(
                "a snapshot without a streams section lists no segment file",
            ));
        };
        let items = std::mem::take(&mut streams_section.items);
        streams_section.segments = segments.to_vec();
        let root = self.encode();
        if let Some(streams) = &mut self.streams {
            streams.items = items;
            streams.segments.clear();
        }
        root
    }

    /// Every restore validates first, so the refusal of listed segment files
    /// here keeps a root from restoring as an empty catalog.
    pub(crate) fn validate(&self) -> Result<(), SnapshotError> {
        let activated = self
            .streams
            .as_ref()
            .is_some_and(|streams| streams.cluster.activation.requires_activated_snapshot());
        let migrated = self
            .streams
            .as_ref()
            .is_some_and(|streams| !streams.cluster.migration.is_empty());
        let has_released_disks = self
            .streams
            .as_ref()
            .is_some_and(|streams| !streams.cluster.released_disks.is_empty());
        if has_released_disks != (self.version == RELEASED_DISKS_SNAPSHOT_FORMAT_VERSION) {
            return Err(SnapshotError::InvalidState(
                "snapshot reader version disagrees with the released disks set",
            ));
        }
        if has_released_disks {
            if migrated && !activated {
                return Err(SnapshotError::InvalidState(
                    "snapshot reader version disagrees with the metadata activation barrier",
                ));
            }
        } else {
            if activated
                != matches!(
                    self.version,
                    26 | 27 | ACTIVATED_SNAPSHOT_FORMAT_VERSION | MIGRATION_SNAPSHOT_FORMAT_VERSION
                )
            {
                return Err(SnapshotError::InvalidState(
                    "snapshot reader version disagrees with the metadata activation barrier",
                ));
            }
            if migrated != matches!(self.version, 27 | MIGRATION_SNAPSHOT_FORMAT_VERSION) {
                return Err(SnapshotError::InvalidState(
                    "snapshot reader version disagrees with the migration state",
                ));
            }
        }
        if let Some(streams) = &self.streams {
            streams.validate_segments_folded()?;
        }
        validate_credentials(
            self.users.as_ref(),
            self.client_table.as_ref(),
            self.sequence_number,
        )?;
        if let Some(streams) = &self.streams {
            streams.validate_stream_keys()?;
            streams.validate_ownership_history(self.sequence_number)?;
            streams.validate_partition_members()?;
            streams.validate_partition_order()?;
            if !streams.cluster.migration.is_empty()
                && streams.cluster.migration.local_cluster != self.change_log.log_id
            {
                return Err(SnapshotError::InvalidState(
                    "migration belongs to another metadata log",
                ));
            }
            streams.cluster.validate()?;
            if streams
                .cluster
                .activation
                .latest()
                .is_some_and(|generation| generation.updated_op > self.sequence_number)
            {
                return Err(SnapshotError::InvalidState(
                    "release activation history extends past the checkpoint",
                ));
            }
            if streams
                .cluster
                .migration
                .operations()
                .any(|operation| operation.updated_op > self.sequence_number)
            {
                return Err(SnapshotError::InvalidState(
                    "migration history extends past the checkpoint",
                ));
            }
            streams.validate_partition_moves()?;
            streams.validate_activation_inventory()?;
        }
        self.change_log.validate(self.sequence_number)
    }

    pub(crate) fn stamp_activation_floor(&mut self) {
        if let Some(streams) = &self.streams {
            if !streams.cluster.released_disks.is_empty() {
                self.version = RELEASED_DISKS_SNAPSHOT_FORMAT_VERSION;
            } else if !streams.cluster.migration.is_empty() {
                self.version = MIGRATION_SNAPSHOT_FORMAT_VERSION;
            } else if streams.cluster.activation.requires_activated_snapshot() {
                self.version = ACTIVATED_SNAPSHOT_FORMAT_VERSION;
            } else if !streams.cluster.moves.is_empty()
                || !streams.cluster.metadata_transitions.is_empty()
            {
                self.version = MOVEMENT_SNAPSHOT_FORMAT_VERSION;
            }
        }
    }
}

/// The credential rules of [`MetadataSnapshot::validate`]. They read only the
/// sections that a [`MetadataCapture`] owns, so a capture checks them too.
fn validate_credentials(
    users: Option<&UsersSnapshot>,
    client_table: Option<&consensus::ClientTableSnapshot>,
    sequence_number: u64,
) -> Result<(), SnapshotError> {
    if let Some(users) = users {
        users.validate_credential_ids(sequence_number)?;
    }
    // A session's token was created before the session registered.
    if client_table.is_some_and(|table| {
        table
            .slots
            .iter()
            .any(|(_, entry)| entry.token_id >= entry.epoch)
    }) {
        return Err(SnapshotError::InvalidState(
            "client entry token outside its session history",
        ));
    }
    Ok(())
}

/// The state of one commit as a checkpoint writes it: the root in the shape of
/// [`MetadataSnapshot`], and the streams for the segment files of the
/// checkpoint, held by pointer.
///
/// Taking it copies no stream, so it can be encoded while the state machines
/// move on. `CaptureEncoder` writes the bytes [`MetadataSnapshot::encode`]
/// writes for the root: the fields keep the order and types of
/// [`MetadataSnapshot`], and the streams section encodes as a
/// [`StreamsSnapshot`] that holds no stream.
#[derive(Debug)]
pub struct MetadataCapture {
    pub(crate) version: u32,
    pub(crate) created_at: u64,
    pub(crate) sequence_number: u64,
    pub(crate) users: Option<UsersSnapshot>,
    /// The streams section of the root. It holds no stream: `changes` holds
    /// the streams.
    pub(crate) streams: Option<StreamsCapture>,
    pub(crate) client_table: Option<consensus::ClientTableSnapshot>,
    pub(crate) change_log: ChangeLogSnapshot,
    pub(crate) writer_release: u32,
    /// The op of the checkpoint whose segment files this capture builds on.
    /// `changes` holds the streams written after it. Without one, `changes`
    /// holds every stream.
    pub(crate) floor: Option<u64>,
    /// The streams that the segment files of this checkpoint hold, ascending
    /// by id, with `None` for a stream that is gone.
    pub(crate) changes: Vec<(usize, Option<Arc<Stream>>)>,
    /// The streams of the commit. The files of the floor and of `changes`
    /// fold to that many.
    pub(crate) stream_count: usize,
    /// The op and the root checksum of the checkpoint that the capture was
    /// taken against. Its writer refuses it once another checkpoint is the
    /// last one.
    pub(crate) reference: (u64, u128),
    /// Every stream of the same commit, for the check of the checkpoint
    /// after its write.
    #[cfg(any(test, feature = "simulator"))]
    pub(crate) every_stream: Option<StreamsCapture>,
}

impl MetadataCapture {
    /// Capture the state machines of `stm`. The client table and the change log
    /// are not state machines, so the caller folds them in.
    ///
    /// `floor` is the op of the checkpoint whose segment files the capture
    /// builds on. The capture then holds the streams written after it.
    /// Without a `floor` it holds every stream.
    ///
    /// # Errors
    /// Whatever a state machine's [`FillSnapshot`] returns.
    pub fn create<T>(
        stm: &T,
        sequence_number: u64,
        created_at: u64,
        floor: Option<u64>,
    ) -> Result<Self, SnapshotError>
    where
        T: FillSnapshot<Self>,
    {
        let mut capture = Self {
            version: SNAPSHOT_FORMAT_VERSION,
            created_at,
            sequence_number,
            users: None,
            streams: None,
            client_table: None,
            change_log: ChangeLogSnapshot::default(),
            writer_release: SNAPSHOT_WRITER_RELEASE,
            floor,
            changes: Vec::new(),
            stream_count: 0,
            reference: (0, 0),
            #[cfg(any(test, feature = "simulator"))]
            every_stream: None,
        };
        stm.fill_snapshot(&mut capture)?;
        Ok(capture)
    }

    /// Refuse credentials that recovery would refuse to restore, before a
    /// checkpoint replaces the last snapshot that boots.
    ///
    /// # Errors
    /// [`SnapshotError::InvalidState`] naming the rule that the capture breaks.
    pub(crate) fn validate_credentials(&self) -> Result<(), SnapshotError> {
        validate_credentials(
            self.users.as_ref(),
            self.client_table.as_ref(),
            self.sequence_number,
        )
    }

    /// Make the root list `segments` in place of its streams.
    ///
    /// # Errors
    /// [`SnapshotError::InvalidState`] for a list with no streams section to
    /// hold it.
    pub(crate) fn list_segments(
        &mut self,
        segments: Vec<StreamSegmentRef>,
    ) -> Result<(), SnapshotError> {
        match &mut self.streams {
            Some(streams) => streams.segments = segments,
            None if segments.is_empty() => {}
            None => {
                return Err(SnapshotError::InvalidState(
                    "a capture without a streams section lists no segment file",
                ));
            }
        }
        Ok(())
    }

    pub(crate) const fn into_encoder(self) -> CaptureEncoder {
        CaptureEncoder {
            capture: self,
            next: CaptureStep::Head,
        }
    }
}

/// The length of the msgpack array a [`MetadataSnapshot`] encodes as.
const METADATA_SNAPSHOT_FIELDS: usize = 8;

/// The length of the msgpack array a [`consensus::ClientTableSnapshot`]
/// encodes as.
const CLIENT_TABLE_SNAPSHOT_FIELDS: usize = 2;

/// Encodes a [`MetadataCapture`] one step at a time, so a writer can stop
/// between steps: the fields before the users, each step of [`UsersEncoder`]
/// and of [`StreamsEncoder`], the client table one slot a step, each step of
/// [`ChangeLogEncoder`], then the writer release.
#[derive(Debug)]
pub(crate) struct CaptureEncoder {
    capture: MetadataCapture,
    next: CaptureStep,
}

#[derive(Debug)]
enum CaptureStep {
    Head,
    Users(UsersEncoder),
    /// Boxed because the cluster state it carries outweighs every other step.
    Streams(Box<StreamsEncoder>),
    ClientTable,
    ClientSlots(ArraySteps<(u32, consensus::ClientEntrySnapshot)>),
    ChangeLog(ChangeLogEncoder),
    Done,
}

impl CaptureEncoder {
    /// Append the next step to `out` and return whether steps remain.
    pub(crate) fn encode_next(&mut self, out: &mut Vec<u8>) -> Result<bool, SnapshotError> {
        match &mut self.next {
            CaptureStep::Head => {
                encode_array_len(out, METADATA_SNAPSHOT_FIELDS)?;
                encode_value(out, &self.capture.version)?;
                encode_value(out, &self.capture.created_at)?;
                encode_value(out, &self.capture.sequence_number)?;
                self.next = if let Some(users) = self.capture.users.take() {
                    CaptureStep::Users(UsersEncoder::from(users))
                } else {
                    encode_value(out, &None::<UsersSnapshot>)?;
                    self.streams_step(out)?
                };
            }
            CaptureStep::Users(encoder) => {
                if !encoder.encode_next(out)? {
                    self.next = self.streams_step(out)?;
                }
            }
            CaptureStep::Streams(encoder) => {
                if !encoder.encode_next(out)? {
                    self.next = CaptureStep::ClientTable;
                }
            }
            CaptureStep::ClientTable => {
                self.next = if let Some(table) = self.capture.client_table.take() {
                    encode_array_len(out, CLIENT_TABLE_SNAPSHOT_FIELDS)?;
                    encode_value(out, &table.capacity)?;
                    CaptureStep::ClientSlots(ArraySteps::from(table.slots))
                } else {
                    encode_value(out, &None::<consensus::ClientTableSnapshot>)?;
                    self.change_log_step()
                };
            }
            CaptureStep::ClientSlots(slots) => {
                if !slots.encode_next(out)? {
                    self.next = self.change_log_step();
                }
            }
            CaptureStep::ChangeLog(encoder) => {
                if !encoder.encode_next(out)? {
                    encode_value(out, &self.capture.writer_release)?;
                    self.next = CaptureStep::Done;
                }
            }
            CaptureStep::Done => {}
        }
        Ok(!matches!(self.next, CaptureStep::Done))
    }

    fn streams_step(&mut self, out: &mut Vec<u8>) -> Result<CaptureStep, SnapshotError> {
        Ok(if let Some(streams) = self.capture.streams.take() {
            CaptureStep::Streams(Box::new(StreamsEncoder::from(streams)))
        } else {
            encode_value(out, &None::<StreamsSnapshot>)?;
            CaptureStep::ClientTable
        })
    }

    fn change_log_step(&mut self) -> CaptureStep {
        CaptureStep::ChangeLog(std::mem::take(&mut self.capture.change_log).into())
    }
}

/// Append `value` to `out` as `rmp_serde::to_vec` encodes it.
pub(crate) fn encode_value<T: Serialize + ?Sized>(
    out: &mut Vec<u8>,
    value: &T,
) -> Result<(), SnapshotError> {
    rmp_serde::encode::write(out, value).map_err(SnapshotError::Serialize)
}

/// Append the msgpack array header that serde writes ahead of `len` elements.
pub(crate) fn encode_array_len(out: &mut Vec<u8>, len: usize) -> Result<(), SnapshotError> {
    let len = u32::try_from(len)
        .map_err(|_| SnapshotError::InvalidState("a snapshot array outgrows msgpack"))?;
    let _: rmp::Marker = rmp::encode::write_array_len(out, len)
        .map_err(|error| SnapshotError::Serialize(error.into()))?;
    Ok(())
}

/// Append the msgpack map header that serde writes ahead of `len` entries.
pub(crate) fn encode_map_len(out: &mut Vec<u8>, len: usize) -> Result<(), SnapshotError> {
    let len = u32::try_from(len)
        .map_err(|_| SnapshotError::InvalidState("a snapshot map outgrows msgpack"))?;
    let _: rmp::Marker = rmp::encode::write_map_len(out, len)
        .map_err(|error| SnapshotError::Serialize(error.into()))?;
    Ok(())
}

/// Writes what the derived `Serialize` of a `Vec<T>` writes, one step at a
/// time: the array header, then one element per step. A list that grows with
/// the catalog is too much to encode between two yields of the snapshot
/// writer.
#[derive(Debug)]
pub(crate) struct ArraySteps<T> {
    items: std::vec::IntoIter<T>,
    header_written: bool,
}

impl<T> From<Vec<T>> for ArraySteps<T> {
    fn from(items: Vec<T>) -> Self {
        Self {
            items: items.into_iter(),
            header_written: false,
        }
    }
}

/// The steps of a list that is already written.
impl<T> Default for ArraySteps<T> {
    fn default() -> Self {
        Self {
            items: Vec::new().into_iter(),
            header_written: true,
        }
    }
}

impl<T: Serialize> ArraySteps<T> {
    /// Append the next step to `out` and return whether steps remain.
    pub(crate) fn encode_next(&mut self, out: &mut Vec<u8>) -> Result<bool, SnapshotError> {
        if !self.header_written {
            encode_array_len(out, self.items.len())?;
            self.header_written = true;
        } else if let Some(item) = self.items.next() {
            encode_value(out, &item)?;
        }
        Ok(!self.is_done())
    }

    pub(crate) fn is_done(&self) -> bool {
        self.header_written && self.items.len() == 0
    }
}

/// The format version stamped in encoded snapshot bytes, read without decoding the
/// rest of them.
///
/// `None` for anything that is not a msgpack array whose first element is an
/// unsigned integer, which covers every input that is not a snapshot.
///
/// Reading the version on its own is what keeps the check working across a layout
/// change: deserializing the whole struct first would let some later field fail and
/// report a msgpack error naming no version, which is the difference between "this
/// file came from a newer build" and "this file is corrupt". `journal::superblock`
/// reads its own version field the same way, ahead of the length and checksum it
/// cannot yet trust.
#[must_use]
pub fn peek_format_version(encoded: &[u8]) -> Option<u32> {
    let mut cursor = encoded;
    let _: u32 = rmp::decode::read_array_len(&mut cursor).ok()?;
    rmp::decode::read_int(&mut cursor).ok()
}

/// The sequence number stamped in encoded snapshot bytes, read from the leading
/// elements without decoding the state sections behind them.
///
/// Unlike [`MetadataSnapshot::decode`] this does not validate the state: it
/// answers which op a file covers, not whether its state restores.
///
/// # Errors
/// [`SnapshotError::UnsupportedFormatVersion`] for a version this build does not
/// read, since the position of the field depends on the layout, or
/// [`SnapshotError::Deserialize`] when the leading elements are missing or are not
/// unsigned integers.
pub fn peek_sequence_number(encoded: &[u8]) -> Result<u64, SnapshotError> {
    // `version`, `created_at`, `sequence_number`.
    const LEADING_FIELDS: u32 = 3;

    let deserialize =
        |error: rmp::decode::NumValueReadError| SnapshotError::Deserialize(error.into());
    let mut cursor = encoded;
    let fields = rmp::decode::read_array_len(&mut cursor)
        .map_err(|error| SnapshotError::Deserialize(error.into()))?;
    if fields < LEADING_FIELDS {
        return Err(SnapshotError::Deserialize(
            rmp_serde::decode::Error::LengthMismatch(LEADING_FIELDS),
        ));
    }
    let version: u32 = rmp::decode::read_int(&mut cursor).map_err(deserialize)?;
    ensure_readable_format_version(version)?;
    let _created_at: u64 = rmp::decode::read_int(&mut cursor).map_err(deserialize)?;
    rmp::decode::read_int(&mut cursor).map_err(deserialize)
}

fn ensure_readable_format_version(version: u32) -> Result<(), SnapshotError> {
    if (MIN_READABLE_SNAPSHOT_FORMAT_VERSION..=RELEASED_DISKS_SNAPSHOT_FORMAT_VERSION)
        .contains(&version)
    {
        Ok(())
    } else {
        Err(SnapshotError::UnsupportedFormatVersion {
            found: version,
            expected: RELEASED_DISKS_SNAPSHOT_FORMAT_VERSION,
        })
    }
}

/// Whether `version` is one of the current snapshot formats whose listed
/// segment files can serve as an incremental checkpoint floor.
#[must_use]
pub(crate) const fn is_current_segment_format(version: u32) -> bool {
    matches!(
        version,
        SNAPSHOT_FORMAT_VERSION
            | MOVEMENT_SNAPSHOT_FORMAT_VERSION
            | ACTIVATED_SNAPSHOT_FORMAT_VERSION
            | MIGRATION_SNAPSHOT_FORMAT_VERSION
            | RELEASED_DISKS_SNAPSHOT_FORMAT_VERSION
    )
}

/// Trait for metadata snapshot implementations.
///
/// This is the high-level interface that concrete snapshot types (e.g. `IggySnapshot`)
/// must satisfy. It provides methods for creating, encoding, and decoding snapshots.
pub trait Snapshot: Sized {
    /// The error type for snapshot operations.
    type Error: std::error::Error;

    /// The type used for snapshot sequence numbers.
    type SequenceNumber;

    /// The type used for snapshot timestamps.
    type Timestamp;

    /// The inner snapshot data structure that state machines fill and restore from.
    type Inner;

    /// Create a snapshot from the current state of a state machine.
    ///
    /// # Arguments
    /// * `stm` - The state machine to snapshot
    /// * `sequence_number` - Monotonically increasing snapshot sequence number
    /// * `created_at` - Creation time from the injected clock; must be
    ///   deterministic under simulation, never a wall-clock read
    ///
    /// # Errors
    ///
    /// Returns an error when `stm` cannot fill its sections.
    fn create<T>(
        stm: &T,
        sequence_number: Self::SequenceNumber,
        created_at: Self::Timestamp,
    ) -> Result<Self, Self::Error>
    where
        T: FillSnapshot<Self::Inner>;

    /// Encode the snapshot to msgpack bytes.
    ///
    /// # Errors
    ///
    /// Returns an error when the snapshot does not serialize.
    fn encode(&self) -> Result<Vec<u8>, Self::Error>;

    /// Decode a snapshot from msgpack bytes.
    ///
    /// # Errors
    ///
    /// Returns an error when `bytes` do not decode to a snapshot that this
    /// build reads.
    fn decode(bytes: &[u8]) -> Result<Self, Self::Error>;

    /// Get the snapshot sequence number.
    fn sequence_number(&self) -> Self::SequenceNumber;

    /// Get the timestamp when this snapshot was created.
    fn created_at(&self) -> Self::Timestamp;
}

/// Trait implemented by each `{Name}Inner` state machine to support snapshotting.
/// Each state machine defines its own snapshot
/// type for serialization and provides conversion methods.
pub trait Snapshotable {
    /// The serde-serializable snapshot representation of this state.
    /// This should be a plain struct with only serializable types and no wrappers
    /// like `Arc`, `AtomicUsize`, or other non-serializable wrappers.
    type Snapshot: Serialize + DeserializeOwned;

    /// Convert the current in-memory state into a serializable snapshot.
    fn to_snapshot(&self) -> Self::Snapshot;

    /// Restore in-memory state from a snapshot representation.
    ///
    /// # Errors
    ///
    /// Returns an error when `snapshot` breaks a rule of this state.
    fn from_snapshot(snapshot: Self::Snapshot) -> Result<Self, SnapshotError>
    where
        Self: Sized;
}

/// Trait for filling a typed snapshot with state machine data.
///
/// Each state machine implements this to write its serialized state.
pub trait FillSnapshot<S> {
    /// Fill the snapshot with this state machine's data.
    ///
    /// # Errors
    ///
    /// Returns an error when this state cannot be written into `snapshot`.
    fn fill_snapshot(&self, snapshot: &mut S) -> Result<(), SnapshotError>;
}

/// Trait for restoring state machine data from a typed snapshot.
///
/// Each state machine implements this to read its state.
pub trait RestoreSnapshot<S>: Sized {
    /// Restore this state machine from the snapshot.
    ///
    /// # Errors
    ///
    /// Returns an error when `snapshot` fails validation, lacks the section
    /// of this state, or holds a section that breaks a rule of this state.
    fn restore_snapshot(snapshot: &S) -> Result<Self, SnapshotError>;
}

/// Restore a LIVE state machine from a snapshot without reconstructing it.
///
/// [`RestoreSnapshot`] builds a fresh instance -- boot-time only, because a
/// running system shares read handles (left-right factories) across shards
/// that a swap would orphan. This variant replaces the state THROUGH the
/// existing write handle (an absorbed `RestoreSnapshot` command), so every
/// reader observes the restored state on its next read. State transfer
/// installs with this.
pub trait RestoreSnapshotInPlace<S> {
    /// Replace this state machine's contents from the snapshot.
    ///
    /// # Errors
    ///
    /// Returns an error when `snapshot` fails validation or lacks the section
    /// of this state, and when this instance only reads.
    fn restore_snapshot_in_place(&self, snapshot: &S) -> Result<(), SnapshotError>;

    /// Whether this state machine can restore from `snapshot`, WITHOUT
    /// mutating anything.
    ///
    /// A mux restores its halves one at a time, so a snapshot missing the
    /// second half would otherwise leave the first restored and the second on
    /// pre-transfer state -- a split the caller cannot undo, because the
    /// transferred snapshot was already persisted and its pairing seeded.
    /// Every half agrees here before any half mutates.
    ///
    /// # Errors
    ///
    /// Returns an error when `snapshot` fails validation or lacks the section
    /// of this state.
    fn check_restorable(&self, snapshot: &S) -> Result<(), SnapshotError>;
}

/// Base case for the recursive tuple pattern - unit type terminates the recursion.
impl<S> RestoreSnapshotInPlace<S> for () {
    fn restore_snapshot_in_place(&self, _snapshot: &S) -> Result<(), SnapshotError> {
        Ok(())
    }

    fn check_restorable(&self, _snapshot: &S) -> Result<(), SnapshotError> {
        Ok(())
    }
}

/// Base case for the recursive tuple pattern - unit type terminates the recursion.
impl<S> FillSnapshot<S> for () {
    fn fill_snapshot(&self, _snapshot: &mut S) -> Result<(), SnapshotError> {
        Ok(())
    }
}

impl<S> RestoreSnapshot<S> for () {
    fn restore_snapshot(_snapshot: &S) -> Result<Self, SnapshotError> {
        Ok(())
    }
}

/// Generates `FillSnapshot` and `RestoreSnapshot` implementations for a wrapper type.
///
/// The wrapper type (e.g. `Streams`) must implement `Snapshotable`.
///
/// # Example
///
/// ```ignore
/// impl_fill_restore!(Users, users);
/// ```
#[macro_export]
macro_rules! impl_fill_restore {
    ($wrapper:ident, $field:ident $(, $index:ident)?) => {
        impl $crate::stm::snapshot::FillSnapshot<$crate::stm::snapshot::MetadataSnapshot>
            for $wrapper
        {
            fn fill_snapshot(
                &self,
                snapshot: &mut $crate::stm::snapshot::MetadataSnapshot,
            ) -> Result<(), $crate::stm::snapshot::SnapshotError> {
                use $crate::stm::snapshot::Snapshotable;
                snapshot.$field = Some(self.to_snapshot());
                Ok(())
            }
        }

        impl $crate::stm::snapshot::RestoreSnapshot<$crate::stm::snapshot::MetadataSnapshot>
            for $wrapper
        {
            fn restore_snapshot(
                snapshot: &$crate::stm::snapshot::MetadataSnapshot,
            ) -> Result<Self, $crate::stm::snapshot::SnapshotError> {
                use serde::de::Error as _;
                use $crate::stm::snapshot::{SnapshotError, Snapshotable};
                snapshot.validate()?;
                let snap = snapshot.$field.clone().ok_or_else(|| {
                    SnapshotError::Deserialize(rmp_serde::decode::Error::custom(format_args!(
                        "Snapshot Restore Error: {}",
                        stringify!($field)
                    )))
                })?;
                $(let snap = snap.$index(snapshot);)?
                Self::from_snapshot(snap)
            }
        }

        impl $crate::stm::snapshot::RestoreSnapshotInPlace<$crate::stm::snapshot::MetadataSnapshot>
            for $wrapper
        {
            fn restore_snapshot_in_place(
                &self,
                snapshot: &$crate::stm::snapshot::MetadataSnapshot,
            ) -> Result<(), $crate::stm::snapshot::SnapshotError> {
                use serde::de::Error as _;
                use $crate::stm::snapshot::SnapshotError;
                paste::paste! {
                    snapshot.validate()?;
                    let snap = snapshot.$field.clone().ok_or_else(|| {
                        SnapshotError::Deserialize(rmp_serde::decode::Error::custom(
                            format_args!("Snapshot Restore Error: {}", stringify!($field)),
                        ))
                    })?;
                    $(let snap = snap.$index(snapshot);)?
                    self.inner
                        .try_apply([<$wrapper Command>]::RestoreSnapshot(Box::new(snap), snapshot.sequence_number))
                        .map_err(|err| {
                            SnapshotError::Io(std::io::Error::other(format!(
                                "in-place restore on a reader-only state machine: {err}"
                            )))
                        })
                }
            }

            fn check_restorable(
                &self,
                snapshot: &$crate::stm::snapshot::MetadataSnapshot,
            ) -> Result<(), $crate::stm::snapshot::SnapshotError> {
                use serde::de::Error as _;
                use $crate::stm::snapshot::SnapshotError;
                snapshot.validate()?;
                if snapshot.$field.is_none() {
                    return Err(SnapshotError::Deserialize(
                        rmp_serde::decode::Error::custom(format_args!(
                            "Snapshot Restore Error: {}",
                            stringify!($field)
                        )),
                    ));
                }
                Ok(())
            }
        }
    };
}

#[cfg(test)]
pub(crate) mod tests;
