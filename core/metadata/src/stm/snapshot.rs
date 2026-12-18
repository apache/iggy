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

use iggy_binary_protocol::IGGY_PROTOCOL_VERSION;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::fmt;
use std::sync::Arc;

use crate::change_log::{ChangeLogEncoder, ChangeLogSnapshot, RingSnapshot};
use crate::stm::segment::StreamSegmentRef;
use crate::stm::stream::{Stream, StreamsCapture, StreamsEncoder, StreamsSnapshot};
use crate::stm::user::{UsersEncoder, UsersSnapshot};

/// The snapshot format written before the metadata activation barrier.
///
/// Each version identifies a serialized shape and its invariants. Bump it when
/// fields change, including nested fields: `MessagePack` encodes structs
/// positionally, so a layout change can reinterpret bytes without an error.
///
/// [`MetadataSnapshot::decode`] accepts versions 21 through 26. It checks the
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
/// topics a recovery restored, as a trailing, defaulted field, so versions 21
/// through 24 stay readable.
pub const SNAPSHOT_FORMAT_VERSION: u32 = 25;
/// Snapshot with movement and cancellation records.
pub const MOVEMENT_SNAPSHOT_FORMAT_VERSION: u32 = 28;
/// Metadata format after the ordered activation barrier.
pub const ACTIVATED_SNAPSHOT_FORMAT_VERSION: u32 = 29;
/// Metadata format once the cluster holds migration state: `ClusterState`
/// gained `migration` as a trailing field after `activation`, which a
/// migration requires to be present.
pub const MIGRATION_SNAPSHOT_FORMAT_VERSION: u32 = 30;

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
    /// A state transfer moved the history certificate off the WAL suffix above
    /// `snapshot_seq` and could not make that binding durable. The suffix stays: a
    /// restart after removing it would find the recorded binding gone and certify
    /// no view.
    HistoryBindingNotDurable {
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
            Self::HistoryBindingNotDurable { snapshot_seq } => {
                write!(
                    f,
                    "state transfer to op {snapshot_seq} could not persist its history \
                     binding; the WAL suffix above it was kept"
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
            | Self::HistoryBindingNotDurable { .. }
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
    /// outside [`MIN_READABLE_SNAPSHOT_FORMAT_VERSION`]..=[`MIGRATION_SNAPSHOT_FORMAT_VERSION`],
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
        if activated
            != (matches!(
                self.version,
                26 | 27 | ACTIVATED_SNAPSHOT_FORMAT_VERSION | MIGRATION_SNAPSHOT_FORMAT_VERSION
            ))
        {
            return Err(SnapshotError::InvalidState(
                "snapshot reader version disagrees with the metadata activation barrier",
            ));
        }
        if migrated != (matches!(self.version, 27 | MIGRATION_SNAPSHOT_FORMAT_VERSION)) {
            return Err(SnapshotError::InvalidState(
                "snapshot reader version disagrees with the migration state",
            ));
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
            if !streams.cluster.migration.is_empty() {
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
    if (MIN_READABLE_SNAPSHOT_FORMAT_VERSION..=MIGRATION_SNAPSHOT_FORMAT_VERSION).contains(&version)
    {
        Ok(())
    } else {
        Err(SnapshotError::UnsupportedFormatVersion {
            found: version,
            expected: MIGRATION_SNAPSHOT_FORMAT_VERSION,
        })
    }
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
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for \
              each step"
)]
pub(crate) mod tests {
    use super::*;
    use crate::stm::ApplyContext;
    use crate::stm::cluster::ClusterState;
    use crate::stm::cluster::tests::{
        EXPIRES_US, admission_request, cancel, cut, endpoint, learner_fixture, movable,
        move_partition, promote, report,
    };
    use crate::stm::cluster::{BootstrapPhase, MovePhase};
    use crate::stm::consumer_group::ConsumerGroupSnapshot;
    use crate::stm::lifecycle::LifecycleIntent;
    use crate::stm::result::ApplyReply;
    use crate::stm::segment::StreamSegmentRef;
    use crate::stm::shadow::RetiredOrigin;
    use crate::stm::store_duties::{StoreClaim, StoreDuties, StoreRelease};
    use crate::stm::stream::{
        PartitionSnapshot, StatsSnapshot, StreamSnapshot, Streams, StreamsInner, StreamsSnapshot,
        TopicSnapshot,
    };
    use crate::stm::user::{PersonalAccessTokenSnapshot, UserSnapshot, Users};
    use iggy_binary_protocol::requests::cluster::{BindClusterNodeRequest, WireClusterAction};
    use iggy_common::{
        HeaderKey, HeaderValue, IggyTimestamp, OptionKey, OptionValue, ResourceOptions,
        StorageIncarnation,
    };
    use server_common::sharding::IggyNamespace;
    use std::collections::BTreeMap;
    use std::error::Error as _;

    const LISTED_SEGMENT: StreamSegmentRef = StreamSegmentRef {
        id: 4,
        run: 3,
        len: 64,
        checksum: 0x5eed,
    };

    #[test]
    fn test_metadata_snapshot_roundtrip() {
        let snapshot = MetadataSnapshot::new(42);

        let encoded = snapshot.encode().unwrap();
        let decoded = MetadataSnapshot::decode(&encoded).unwrap();

        assert_eq!(decoded.sequence_number, 42);
        assert_eq!(decoded.version, SNAPSHOT_FORMAT_VERSION);
        assert_eq!(decoded.writer_release, SNAPSHOT_WRITER_RELEASE);
        assert!(decoded.users.is_none());
        assert!(decoded.streams.is_none());
        assert!(decoded.client_table.is_none());
    }

    /// The checkpoint goldens always hold a streams section, so this pins the
    /// encoding of a capture without one.
    #[test]
    fn given_a_capture_without_state_machines_when_encoding_should_write_the_snapshot_bytes() {
        const CREATED_AT: u64 = 1_700_000_000_000_000;
        let mut expected = MetadataSnapshot::new(7);
        expected.created_at = CREATED_AT;
        let mut encoder = MetadataCapture::create(&(), 7, CREATED_AT, None)
            .unwrap()
            .into_encoder();

        let mut bytes = Vec::new();
        while encoder.encode_next(&mut bytes).unwrap() {}

        assert_eq!(bytes, expected.encode().unwrap());
    }

    /// A client table encodes one slot a step, with the bytes of the derived
    /// encoding, so a full table does not land in one chunk of the writer.
    #[test]
    fn given_a_capture_with_client_slots_when_encoding_should_write_the_snapshot_bytes_a_slot_a_step()
     {
        const CREATED_AT: u64 = 1_700_000_000_000_000;
        const SLOTS: u32 = 3;
        let slots: Vec<_> = (0..SLOTS)
            .map(|slot| {
                let entry = consensus::ClientEntrySnapshot {
                    bind_verifier: [u8::try_from(slot).unwrap(); 32],
                    ended_op: (slot == 1).then_some(9),
                    client_id: u128::from(slot) + 1,
                    epoch: 2,
                    user_id: slot,
                    token_id: 1,
                    watermark: 5,
                    reply: vec![0x80; 300],
                };
                (slot * 2, entry)
            })
            .collect();
        let slots_bytes = rmp_serde::to_vec(&slots).unwrap().len();
        let client_table = consensus::ClientTableSnapshot { capacity: 8, slots };
        let mut expected = MetadataSnapshot::new(7);
        expected.created_at = CREATED_AT;
        expected.client_table = Some(client_table.clone());
        let mut capture = MetadataCapture::create(&(), 7, CREATED_AT, None).unwrap();
        capture.client_table = Some(client_table);
        let mut encoder = capture.into_encoder();

        let mut bytes = Vec::new();
        let mut largest_step = 0;
        loop {
            let before = bytes.len();
            let more = encoder.encode_next(&mut bytes).unwrap();
            largest_step = largest_step.max(bytes.len() - before);
            if !more {
                break;
            }
        }

        assert_eq!(bytes, expected.encode().unwrap());
        assert!(
            largest_step < slots_bytes / 2,
            "a step of {largest_step} bytes holds more than one of the {SLOTS} slots"
        );
    }

    /// The users section encodes one entry a step, with the bytes of the
    /// derived encoding, so the user list does not land in one chunk of the
    /// writer.
    #[test]
    fn given_a_capture_with_users_when_encoding_should_write_the_snapshot_bytes_an_entry_a_step() {
        use crate::stm::user::{PermissionerSnapshot, PersonalAccessTokenSnapshot, UsersSnapshot};

        const CREATED_AT: u64 = 1_700_000_000_000_000;
        // Above 15 entries a msgpack array takes the long form of its header.
        const USERS: u32 = 20;
        let ids = || 0..USERS;
        let users = UsersSnapshot {
            items: ids()
                .map(|id| {
                    let user = user_snapshot_fixture(id, &format!("user-{id}"), "hash");
                    (id as usize, user)
                })
                .collect(),
            personal_access_tokens: ids()
                .map(|id| {
                    let token = PersonalAccessTokenSnapshot {
                        user_id: id,
                        name: format!("token-{id}"),
                        token: format!("secret-{id}"),
                        expiry_at: (id % 2 == 0).then(|| IggyTimestamp::from(u64::from(id))),
                        id: u64::from(id) + 1,
                    };
                    (id, vec![(token.name.clone(), token)])
                })
                .collect(),
            // As `Users::to_snapshot` writes it, apart from one list that pins
            // the place of the section.
            permissioner: PermissionerSnapshot {
                users_permissions: Vec::new(),
                users_streams_permissions: Vec::new(),
                users_that_can_poll_messages_from_all_streams: vec![7],
                users_that_can_send_messages_to_all_streams: Vec::new(),
                users_that_can_poll_messages_from_specific_streams: Vec::new(),
                users_that_can_send_messages_to_specific_streams: Vec::new(),
            },
            grants_by_creation: ahash::AHashMap::new(),
        };
        let users_bytes = rmp_serde::to_vec(&users.items).unwrap().len();
        let mut expected = MetadataSnapshot::new(7);
        expected.created_at = CREATED_AT;
        expected.users = Some(users.clone());
        let mut capture = MetadataCapture::create(&(), 7, CREATED_AT, None).unwrap();
        capture.users = Some(users);
        let mut encoder = capture.into_encoder();

        let mut bytes = Vec::new();
        let mut largest_step = 0;
        loop {
            let before = bytes.len();
            let more = encoder.encode_next(&mut bytes).unwrap();
            largest_step = largest_step.max(bytes.len() - before);
            if !more {
                break;
            }
        }

        assert_eq!(bytes, expected.encode().unwrap());
        assert!(
            largest_step < users_bytes / 4,
            "a step of {largest_step} bytes holds more than one of the {USERS} users"
        );
    }

    #[test]
    fn encoded_shape_is_pinned_to_the_format_version() {
        // The gate is only as good as the discipline that bumps it, and nothing else
        // fails when a field is appended and the bump is forgotten. msgpack encodes
        // positionally, so the element count is the shape's fingerprint: pinning it
        // turns "shape changed, version did not" into a failing test rather than an
        // operator's boot reading one field's bytes as another's. Changing either
        // number is the reminder to change the other.
        const FIELD_COUNT: u32 = 8;
        const PINNED_VERSION: u32 = 25;

        let encoded = MetadataSnapshot::new(0).encode().unwrap();
        let mut cursor = encoded.as_slice();
        assert_eq!(
            rmp::decode::read_array_len(&mut cursor).unwrap(),
            FIELD_COUNT,
            "MetadataSnapshot's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
        );
        assert_eq!(
            SNAPSHOT_FORMAT_VERSION, PINNED_VERSION,
            "SNAPSHOT_FORMAT_VERSION moved; confirm the shape or invariants changed with it"
        );
    }

    #[test]
    fn nested_snapshot_shapes_are_pinned_too() {
        // The top-level count above is blind to everything under it, which is how
        // `TopicSnapshot` once swapped a removed field for an added one and kept
        // the same element count: a version 2 file then decoded field-by-field
        // one position out of place instead of failing. The types the STM
        // actually grows need their own pins.
        assert_client_table_shapes();
        assert_stream_shapes();
        assert_cluster_shapes();
        assert_move_and_transition_shapes();
        assert_segment_and_user_shapes();
    }

    fn assert_client_table_shapes() {
        const CLIENT_ENTRY_FIELD_COUNT: u32 = 8;
        // Version 4 appended `fences`; it is defaulted on read, which is what
        // keeps version 3 readable, so a further append here needs the same
        // treatment or a bump.
        const CLIENT_TABLE_FIELD_COUNT: u32 = 2;

        let client_table = consensus::ClientTableSnapshot {
            slots: Vec::new(),
            capacity: 4,
        };
        let mut cursor = rmp_serde::to_vec(&client_table).unwrap();
        assert_eq!(
            rmp::decode::read_array_len(&mut cursor.as_slice()).unwrap(),
            CLIENT_TABLE_FIELD_COUNT,
            "ClientTableSnapshot's field count changed; default the new field or bump the version"
        );
        cursor.clear();

        let client_entry = consensus::ClientEntrySnapshot {
            bind_verifier: [0; 32],
            ended_op: None,
            client_id: 0,
            epoch: 0,
            user_id: 0,
            token_id: 0,
            watermark: 0,
            reply: Vec::new(),
        };
        let encoded = rmp_serde::to_vec(&client_entry).unwrap();
        assert_eq!(
            rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
            CLIENT_ENTRY_FIELD_COUNT,
            "ClientEntrySnapshot's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
        );
    }

    fn assert_stream_shapes() {
        const TOPIC_FIELD_COUNT: u32 = 12;
        const STREAM_FIELD_COUNT: u32 = 8;
        const STREAMS_FIELD_COUNT: u32 = 8;
        // Version 5 appended `created_view` the same way. Version 10 dropped
        // `purge_generation` from the middle, which no default can cover.
        // `members`, `retirement_debt_op` and `created_op` are appended with
        // defaults, and so are the four configuration fields of version 24.
        const PARTITION_FIELD_COUNT: u32 = 13;

        let topic = TopicSnapshot {
            id: 0,
            name: String::new(),
            created_at: IggyTimestamp::default(),
            stats: StatsSnapshot {
                size_bytes: 0,
                messages_count: 0,
                segments_count: 0,
            },
            partitions: Vec::new(),
            consumer_groups: Vec::new(),
            next_consumer_group_id: 0,
            options: ResourceOptions::new(),
            consumer_group_catalog_op: 0,
            created_op: 0,
            shadow: None,
            recovered_from: None,
        };
        let encoded = rmp_serde::to_vec(&topic).unwrap();
        assert_eq!(
            rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
            TOPIC_FIELD_COUNT,
            "TopicSnapshot's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
        );

        let partition = PartitionSnapshot {
            id: 0,
            consensus_group_id: 0,
            created_at: IggyTimestamp::default(),
            created_revision: 0,
            deleted_up_to_offset: 0,
            created_view: 0,
            members: Vec::new(),
            retirement_debt_op: 0,
            created_op: 0,
            configuration_epoch: 0,
            incarnations: Vec::new(),
            epoch_view: 0,
            transition: None,
        };
        let encoded = rmp_serde::to_vec(&partition).unwrap();
        assert_eq!(
            rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
            PARTITION_FIELD_COUNT,
            "PartitionSnapshot's field count changed; default the new field or bump the version"
        );

        let stream = StreamSnapshot {
            id: 0,
            name: String::new(),
            created_at: IggyTimestamp::default(),
            stats: StatsSnapshot {
                size_bytes: 0,
                messages_count: 0,
                segments_count: 0,
            },
            topics: Vec::new(),
            options: ResourceOptions::new(),
            created_op: 0,
            shadow: None,
        };
        let encoded = rmp_serde::to_vec(&stream).unwrap();
        assert_eq!(
            rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
            STREAM_FIELD_COUNT,
            "StreamSnapshot's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
        );

        let streams = StreamsSnapshot {
            items: vec![(0, stream)],
            revision: 1,
            namespace_revision: 1,
            lifecycle_intents: std::collections::BTreeMap::default(),
            retired_origins: std::collections::BTreeMap::default(),
            cluster: ClusterState::default(),
            segments: Vec::new(),
            predecessors: std::collections::BTreeSet::new(),
        };
        let encoded = rmp_serde::to_vec(&streams).unwrap();
        assert_eq!(
            rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
            STREAMS_FIELD_COUNT,
            "StreamsSnapshot's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
        );
    }

    fn assert_cluster_shapes() {
        const CLUSTER_FIELD_COUNT: u32 = 9;
        const STORE_DUTIES_FIELD_COUNT: u32 = 2;
        const STORE_CLAIM_FIELD_COUNT: u32 = 4;
        const STORE_RELEASE_FIELD_COUNT: u32 = 2;
        const ADMISSION_FIELD_COUNT: u32 = 12;
        const REQUEST_FIELD_COUNT: u32 = 2;

        let cluster = admitted_cluster();
        let encoded = rmp_serde::to_vec(&cluster).unwrap();
        assert_eq!(
            rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
            CLUSTER_FIELD_COUNT,
            "ClusterState's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
        );
        let store = stored_duties();
        for (encoded, count, name) in [
            (
                rmp_serde::to_vec(&store).unwrap(),
                STORE_DUTIES_FIELD_COUNT,
                "StoreDuties",
            ),
            (
                rmp_serde::to_vec(&store.claim).unwrap(),
                STORE_CLAIM_FIELD_COUNT,
                "StoreClaim",
            ),
            (
                rmp_serde::to_vec(&store.releases[&1]).unwrap(),
                STORE_RELEASE_FIELD_COUNT,
                "StoreRelease",
            ),
        ] {
            assert_eq!(
                rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
                count,
                "{name}'s field count changed, bump SNAPSHOT_FORMAT_VERSION with it"
            );
        }
        let mut admission = cluster.admissions[&40].clone();
        admission.endpoint.tcp = 1;
        admission.endpoint.quic = 2;
        admission.endpoint.http = 3;
        admission.endpoint.websocket = 4;
        admission.endpoint.replica = 5;
        let encoded = rmp_serde::to_vec(&admission).unwrap();
        assert_eq!(encoded, [
            b"\x9c(\xc4\x10\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x07\x03\x97\xa6joiner\xa810" as &[u8],
            b".0.0.9\x01\x02\x03\x04\x05\xc0\xd9@6b6b6b6b6b6b6b6b6b" as &[u8],
            b"6b6b6b6b6b6b6b6b6b6b6b6b6b6b6b6b" as &[u8],
            b"6b6b6b6b6b6b6b\xd9 ffffffffffffffff" as &[u8],
            b"fffffffffffffffd\xcd\x03\xe8\xce\x00\x1e\x84\x80)\xa5Bound" as &[u8],
            b"\xdc\x00\x20" as &[u8],
            &[11; 32],
        ].concat());
        assert_eq!(
            rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
            ADMISSION_FIELD_COUNT,
            "AdmissionRecord's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
        );
        let encoded = rmp_serde::to_vec(&cluster.requests[&7]).unwrap();
        assert_eq!(
            rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
            REQUEST_FIELD_COUNT,
            "RequestRecord's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
        );
        let states: Vec<Vec<u8>> = cluster
            .admissions
            .values()
            .map(|admission| rmp_serde::to_vec(&admission.state).unwrap())
            .collect();
        assert_eq!(
            states,
            [&b"\xa9Cancelled"[..], b"\xa5Bound", b"\xa7Pending"],
            "AdmissionState writes its variant names, so renaming one needs a SNAPSHOT_FORMAT_VERSION bump"
        );
    }

    fn assert_move_and_transition_shapes() {
        const METADATA_TRANSITION_FIELD_COUNT: u32 = 9;
        const MOVE_FIELD_COUNT: u32 = 16;
        const STORED_CONFIGURATION_FIELD_COUNT: u32 = 3;

        let mut moving = movable();
        reply_ok(&move_partition(&mut moving, 20, 0, &[0, 1, 3], 3));
        let record = &moving.cluster.moves[&20];
        let encoded = rmp_serde::to_vec(record).unwrap();
        assert_eq!(
            rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
            MOVE_FIELD_COUNT,
            "MoveRecord's field count changed, so bump SNAPSHOT_FORMAT_VERSION with it"
        );
        let encoded = rmp_serde::to_vec(&record.target).unwrap();
        assert_eq!(
            rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
            STORED_CONFIGURATION_FIELD_COUNT,
            "StoredConfiguration's field count changed, so bump SNAPSHOT_FORMAT_VERSION with it"
        );
        let phases: Vec<Vec<u8>> = [
            MovePhase::Staging,
            MovePhase::Cancelling,
            MovePhase::CutCommitted {
                cut_op: 1,
                cut_checksum: 2,
                cut_view: 3,
                target_view: 4,
            },
            MovePhase::Confirmed {
                cut_op: 1,
                cut_checksum: 2,
                target_view: 4,
                confirm_op: 2,
            },
            MovePhase::Completed,
            MovePhase::Abandoned,
        ]
        .iter()
        .map(|phase| rmp_serde::to_vec(phase).unwrap())
        .collect();
        assert_eq!(
            phases,
            [
                &b"\xa7Staging"[..],
                b"\xaaCancelling",
                b"\x81\xacCutCommitted\x94\x01\xc4\x10\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x02\x03\x04",
                b"\x81\xa9Confirmed\x94\x01\xc4\x10\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x02\x04\x02",
                b"\xa9Completed",
                b"\xa9Abandoned",
            ],
            "MovePhase writes its variant names, so renaming one needs a SNAPSHOT_FORMAT_VERSION bump"
        );
        let mut growing = learner_fixture();
        reply_ok(&promote(&mut growing, 20, &[3], 0));
        let encoded = rmp_serde::to_vec(&growing.cluster.metadata_transitions[&20]).unwrap();
        assert_eq!(
            rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
            METADATA_TRANSITION_FIELD_COUNT,
            "MetadataTransitionRecord's field count changed, so bump SNAPSHOT_FORMAT_VERSION with it"
        );
        let phases: Vec<Vec<u8>> = [
            BootstrapPhase::Authorized,
            BootstrapPhase::Cut {
                cut_op: 1,
                cut_view: 3,
                target_view: 4,
            },
            BootstrapPhase::Confirmed {
                cut_op: 1,
                target_view: 4,
                confirm_op: 2,
            },
            BootstrapPhase::Cancelled,
        ]
        .iter()
        .map(|phase| rmp_serde::to_vec(phase).unwrap())
        .collect();
        assert_eq!(
            phases,
            [
                &b"\xa7Staging"[..],
                b"\x81\xacCutCommitted\x93\x01\x03\x04",
                b"\x81\xa9Confirmed\x93\x01\x04\x02",
                b"\xa9Cancelled",
            ],
            "BootstrapPhase writes its variant names, so renaming one needs a SNAPSHOT_FORMAT_VERSION bump"
        );
    }

    fn assert_segment_and_user_shapes() {
        const SEGMENT_REF_FIELD_COUNT: u32 = 4;
        const USER_FIELD_COUNT: u32 = 8;
        const PERSONAL_ACCESS_TOKEN_FIELD_COUNT: u32 = 5;

        let encoded = rmp_serde::to_vec(&LISTED_SEGMENT).unwrap();
        assert_eq!(
            rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
            SEGMENT_REF_FIELD_COUNT,
            "StreamSegmentRef's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
        );

        let user = crate::stm::user::UserSnapshot {
            id: 0,
            username: String::new(),
            password_hash: String::new(),
            status: iggy_common::UserStatus::Active,
            created_at: IggyTimestamp::default(),
            access_revision: 0,
            permissions: None,
            options: ResourceOptions::new(),
        };
        let encoded = rmp_serde::to_vec(&user).unwrap();
        assert_eq!(
            rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
            USER_FIELD_COUNT,
            "UserSnapshot's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
        );

        let token = PersonalAccessTokenSnapshot {
            user_id: 0,
            name: String::new(),
            token: String::new(),
            expiry_at: None,
            id: 0,
        };
        let encoded = rmp_serde::to_vec(&token).unwrap();
        assert_eq!(
            rmp::decode::read_array_len(&mut encoded.as_slice()).unwrap(),
            PERSONAL_ACCESS_TOKEN_FIELD_COUNT,
            "PersonalAccessTokenSnapshot's field count changed; bump SNAPSHOT_FORMAT_VERSION with it"
        );
    }

    #[test]
    fn given_invalid_access_revision_when_decoding_a_checkpoint_should_refuse() {
        let users = Users::default();
        users.ensure_root_user("root", "hash");
        for revision in [0, 6] {
            let mut snapshot = MetadataSnapshot::new(5);
            let mut section = users.to_snapshot();
            section.items[0].1.access_revision = revision;
            snapshot.users = Some(section);
            assert!(matches!(
                MetadataSnapshot::decode(&snapshot.encode().unwrap()),
                Err(SnapshotError::InvalidState(_))
            ));
        }
    }

    #[test]
    fn given_conflicting_token_names_when_restoring_a_checkpoint_should_refuse() {
        let users = Users::default();
        users.ensure_root_user("root", "hash");
        let entry = |id| {
            let name = "build".to_owned();
            (
                name.clone(),
                PersonalAccessTokenSnapshot {
                    user_id: 0,
                    name,
                    token: format!("{id:064x}"),
                    expiry_at: None,
                    id,
                },
            )
        };
        for buckets in [
            vec![(0, vec![entry(2), entry(3)])],
            vec![(0, vec![entry(2)]), (0, vec![entry(3)])],
        ] {
            let mut section = users.to_snapshot();
            section.personal_access_tokens = buckets;
            let mut snapshot = MetadataSnapshot::new(5);
            snapshot.users = Some(section);
            assert!(matches!(
                MetadataSnapshot::decode(&snapshot.encode().unwrap()),
                Err(SnapshotError::InvalidState(_))
            ));
        }
    }

    #[test]
    fn a_build_decodes_what_it_writes() {
        // Exact-equality versioning makes this the one thing that could go wrong
        // silently: a stamp the writer picks and the reader rejects would refuse every
        // node its own snapshot on the next boot.
        let encoded = MetadataSnapshot::new(5).encode().unwrap();
        MetadataSnapshot::decode(&encoded).expect("a build must read its own snapshot");
    }

    #[test]
    fn release_stamp_is_a_build_constant() {
        // Two replicas holding identical state must serialize identically, which a
        // per-node or per-write release stamp would break.
        assert_eq!(
            MetadataSnapshot::new(1).encode().unwrap(),
            MetadataSnapshot::new(1).encode().unwrap()
        );
    }

    #[test]
    fn encoded_snapshot_leads_with_the_version_element() {
        // `peek_format_version` rests on this shape: a msgpack array (`rmp_serde`'s
        // compact struct encoding) whose first element is `version`. Switching to
        // `to_vec_named` would encode a map instead and silently blind the peek, so
        // pin it here.
        let encoded = MetadataSnapshot::new(3).encode().unwrap();
        assert_eq!(
            encoded[0] & 0xf0,
            0x90,
            "snapshot must encode as a msgpack fixarray"
        );
        assert_eq!(
            peek_format_version(&encoded),
            Some(SNAPSHOT_FORMAT_VERSION),
            "the first array element must be the format version"
        );
    }

    #[test]
    fn given_encoded_snapshot_when_peeking_sequence_number_should_read_only_the_leading_fields() {
        let mut snapshot = MetadataSnapshot::new(u64::from(u32::MAX) + 7);
        snapshot.created_at = 1_700_000_000_000_000;
        let encoded = snapshot.encode().unwrap();
        let decoded = MetadataSnapshot::decode(&encoded).unwrap().sequence_number;
        assert_eq!(peek_sequence_number(&encoded).unwrap(), decoded);

        let leading_len = (0..=encoded.len())
            .find(|&len| peek_sequence_number(&encoded[..len]).is_ok())
            .unwrap();
        assert!(leading_len < encoded.len(), "the sections must not be read");
        assert_eq!(
            peek_sequence_number(&encoded[..leading_len]).unwrap(),
            decoded
        );
        for len in 0..leading_len {
            assert!(
                matches!(
                    peek_sequence_number(&encoded[..len]),
                    Err(SnapshotError::Deserialize(_))
                ),
                "a payload truncated to {len} bytes must not yield a sequence number"
            );
        }
    }

    #[test]
    fn given_unreadable_layout_when_peeking_sequence_number_should_refuse_it() {
        let mut foreign = MetadataSnapshot::new(3);
        foreign.version = MIGRATION_SNAPSHOT_FORMAT_VERSION + 1;
        assert!(matches!(
            peek_sequence_number(&foreign.encode().unwrap()),
            Err(SnapshotError::UnsupportedFormatVersion { found, .. })
                if found == MIGRATION_SNAPSHOT_FORMAT_VERSION + 1
        ));

        // Two elements, then a value that a reader ignoring the length would take
        // for the sequence number.
        let mut short = rmp_serde::to_vec(&(SNAPSHOT_FORMAT_VERSION, 0u64)).unwrap();
        short.push(5);
        assert!(matches!(
            peek_sequence_number(&short),
            Err(SnapshotError::Deserialize(_))
        ));
    }

    #[test]
    fn given_a_header_of_only_the_leading_fields_when_peeking_sequence_number_should_read_it() {
        let header = rmp_serde::to_vec(&(SNAPSHOT_FORMAT_VERSION, 0u64, 5u64)).unwrap();
        assert_eq!(peek_sequence_number(&header).unwrap(), 5);
    }

    #[test]
    fn given_a_failure_with_a_cause_when_reading_its_source_should_return_the_cause() {
        let cause = || std::io::Error::other("disk gone");
        for error in [
            SnapshotError::Io(cause()),
            SnapshotError::Persist {
                stage: PersistStage::Rename,
                source: cause(),
            },
        ] {
            assert_eq!(
                error.source().map(ToString::to_string).as_deref(),
                Some("disk gone"),
                "{error}"
            );
        }
        assert!(SnapshotError::Truncated { size: 3 }.source().is_none());
    }

    #[test]
    fn peek_format_version_ignores_bytes_that_are_not_a_snapshot() {
        assert_eq!(peek_format_version(&[]), None);
        // A msgpack string, not an array.
        assert_eq!(peek_format_version(&[0xa1, b'x']), None);
        // An array whose first element is not an unsigned integer.
        assert_eq!(peek_format_version(&[0x91, 0xc0]), None);
    }

    #[test]
    fn given_change_log_above_the_snapshot_when_decoding_should_refuse_it() {
        let mut snapshot = MetadataSnapshot::new(9);
        snapshot.change_log.log_id = Some(1);
        snapshot.change_log.last_record_op = 10;
        let encoded = snapshot.encode().unwrap();

        assert!(matches!(
            MetadataSnapshot::decode(&encoded),
            Err(SnapshotError::InvalidState(_))
        ));
        snapshot.change_log.last_record_op = 9;
        let decoded = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
        assert_eq!(decoded.change_log, snapshot.change_log);
    }

    #[test]
    fn decode_refuses_snapshots_without_durable_session_protection() {
        for version in 0..MIN_READABLE_SNAPSHOT_FORMAT_VERSION {
            let mut snapshot = MetadataSnapshot::new(9);
            snapshot.version = version;
            let bytes = snapshot.encode().unwrap();
            assert!(matches!(MetadataSnapshot::decode(&bytes),
                Err(SnapshotError::UnsupportedFormatVersion { found, .. }) if found == version));
        }
    }

    #[test]
    fn given_independent_owner_generation_format_when_decoding_should_refuse_before_restore() {
        const INDEPENDENT_OWNER_GENERATION_FORMAT: u32 = 11;
        let mut snapshot = MetadataSnapshot::new(9);
        snapshot.version = INDEPENDENT_OWNER_GENERATION_FORMAT;
        let encoded = snapshot.encode().unwrap();
        assert!(matches!(
            MetadataSnapshot::decode(&encoded),
            Err(SnapshotError::UnsupportedFormatVersion { found, expected })
                if found == INDEPENDENT_OWNER_GENERATION_FORMAT && expected == MIGRATION_SNAPSHOT_FORMAT_VERSION
        ));
    }

    #[test]
    fn given_format_fourteen_partition_when_decoding_should_default_the_appended_fields() {
        #[derive(Serialize)]
        struct FormatFourteenPartition {
            id: usize,
            consensus_group_id: u64,
            created_at: IggyTimestamp,
            created_revision: u64,
            deleted_up_to_offset: u64,
            created_view: u32,
        }
        let mut snapshot = MetadataSnapshot::new(9);
        snapshot.version = MIN_READABLE_SNAPSHOT_FORMAT_VERSION;
        assert!(MetadataSnapshot::decode(&snapshot.encode().unwrap()).is_ok());

        let encoded = rmp_serde::to_vec(&FormatFourteenPartition {
            id: 2,
            consensus_group_id: 3,
            created_at: IggyTimestamp::from(4),
            created_revision: 5,
            deleted_up_to_offset: 6,
            created_view: 7,
        })
        .unwrap();
        let decoded: PartitionSnapshot = rmp_serde::from_slice(&encoded).unwrap();
        assert_eq!((decoded.id, decoded.created_view), (2, 7));
        assert!(decoded.members.is_empty(), "stored on every node");
        assert_eq!(decoded.retirement_debt_op, 0);
        assert_eq!(decoded.created_op, 0);
    }

    #[test]
    fn given_format_fifteen_stream_and_topic_when_decoding_should_read_them_as_this_clusters_own() {
        #[derive(Serialize)]
        struct FormatFifteenTopic {
            id: usize,
            name: String,
            created_at: IggyTimestamp,
            stats: StatsSnapshot,
            partitions: Vec<PartitionSnapshot>,
            consumer_groups: Vec<(u64, ConsumerGroupSnapshot)>,
            next_consumer_group_id: u64,
            options: ResourceOptions,
            consumer_group_catalog_op: u64,
            created_op: u64,
        }
        #[derive(Serialize)]
        struct FormatFifteenStream {
            id: usize,
            name: String,
            created_at: IggyTimestamp,
            stats: StatsSnapshot,
            topics: Vec<(usize, FormatFifteenTopic)>,
            options: ResourceOptions,
            created_op: u64,
        }
        let stats = || StatsSnapshot {
            size_bytes: 0,
            messages_count: 0,
            segments_count: 0,
        };
        let encoded = rmp_serde::to_vec(&FormatFifteenStream {
            id: 1,
            name: "orders".to_owned(),
            created_at: IggyTimestamp::from(2),
            stats: stats(),
            topics: vec![(
                0,
                FormatFifteenTopic {
                    id: 0,
                    name: "payments".to_owned(),
                    created_at: IggyTimestamp::from(3),
                    stats: stats(),
                    partitions: Vec::new(),
                    consumer_groups: Vec::new(),
                    next_consumer_group_id: 0,
                    options: ResourceOptions::new(),
                    consumer_group_catalog_op: 4,
                    created_op: 5,
                },
            )],
            options: ResourceOptions::new(),
            created_op: 6,
        })
        .unwrap();

        let decoded: StreamSnapshot = rmp_serde::from_slice(&encoded).unwrap();

        assert_eq!(decoded.created_op, 6);
        assert_eq!(decoded.shadow, None);
        assert_eq!(decoded.topics[0].1.created_op, 5);
        assert_eq!(decoded.topics[0].1.shadow, None);
    }

    #[test]
    fn given_format_fourteen_snapshot_when_restoring_should_preserve_options_and_created_op() {
        const PREVIOUS_FORMAT: u32 = 13;
        let mut options = ResourceOptions::new();
        options.insert(
            HeaderKey::from(OptionKey::MessageExpiry),
            OptionValue::explicit(HeaderValue::from(60_000_000u64)),
        );
        options.insert(
            HeaderKey::from(OptionKey::MaxTopicSize),
            OptionValue::derived(HeaderValue::from(u64::MAX)),
        );
        let mut stream = stream_snapshot_fixture(
            3,
            "orders",
            StatsSnapshot {
                size_bytes: 0,
                messages_count: 0,
                segments_count: 0,
            },
        );
        stream.created_op = 41;
        stream.options = options.clone();
        let mut snapshot = MetadataSnapshot::new(50);
        snapshot.streams = Some(StreamsSnapshot {
            lifecycle_intents: std::collections::BTreeMap::default(),
            retired_origins: std::collections::BTreeMap::default(),
            cluster: ClusterState::default(),
            segments: Vec::new(),
            predecessors: std::collections::BTreeSet::new(),
            revision: 0,
            namespace_revision: 0,
            items: vec![(3, stream)],
        });

        let decoded = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
        let (_, restored) = &decoded.streams.as_ref().unwrap().items[0];
        assert_eq!(restored.created_op, 41);
        assert_eq!(restored.options, options);

        snapshot.version = PREVIOUS_FORMAT;
        assert!(matches!(
            MetadataSnapshot::decode(&snapshot.encode().unwrap()),
            Err(SnapshotError::UnsupportedFormatVersion { found, .. }) if found == PREVIOUS_FORMAT
        ));
    }

    /// A streams section with `items` and `segments`.
    fn streams_section(
        items: Vec<(usize, StreamSnapshot)>,
        segments: Vec<StreamSegmentRef>,
    ) -> StreamsSnapshot {
        StreamsSnapshot {
            items,
            revision: 0,
            namespace_revision: 0,
            lifecycle_intents: BTreeMap::new(),
            retired_origins: BTreeMap::new(),
            cluster: ClusterState::default(),
            segments,
            predecessors: std::collections::BTreeSet::new(),
        }
    }

    fn inline_stream() -> (usize, StreamSnapshot) {
        let stats = StatsSnapshot {
            size_bytes: 0,
            messages_count: 0,
            segments_count: 0,
        };
        (3, stream_snapshot_fixture(3, "orders", stats))
    }

    #[test]
    fn given_cluster_records_when_round_tripping_a_snapshot_should_keep_them() {
        let mut cluster = admitted_cluster();
        cluster.store = stored_duties();
        let mut snapshot = MetadataSnapshot::new(50);
        snapshot.streams = Some(StreamsSnapshot {
            cluster: cluster.clone(),
            ..StreamsSnapshot::default()
        });

        let decoded = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
        assert_eq!(decoded.version, SNAPSHOT_FORMAT_VERSION);
        assert_eq!(decoded.streams.unwrap().cluster, cluster);
    }

    #[test]
    fn given_a_version_21_snapshot_when_decoding_should_read_an_empty_cluster_section() {
        // The version 21 shape: `StreamsSnapshot` without its trailing cluster field.
        #[derive(serde::Serialize)]
        struct StreamsVersion21 {
            items: Vec<(usize, StreamSnapshot)>,
            revision: u64,
            namespace_revision: u64,
            lifecycle_intents:
                std::collections::BTreeMap<u64, crate::stm::lifecycle::LifecycleIntent>,
            retired_origins: std::collections::BTreeMap<String, crate::stm::shadow::RetiredOrigin>,
        }
        #[derive(serde::Serialize)]
        struct SnapshotVersion21 {
            version: u32,
            created_at: u64,
            sequence_number: u64,
            users: Option<UsersSnapshot>,
            streams: Option<StreamsVersion21>,
            client_table: Option<consensus::ClientTableSnapshot>,
            change_log: ChangeLogSnapshot,
            writer_release: u32,
        }
        let written = SnapshotVersion21 {
            version: 21,
            created_at: 0,
            sequence_number: 3,
            users: None,
            streams: Some(StreamsVersion21 {
                items: Vec::new(),
                revision: 4,
                namespace_revision: 4,
                lifecycle_intents: std::collections::BTreeMap::new(),
                retired_origins: std::collections::BTreeMap::new(),
            }),
            client_table: None,
            change_log: MetadataSnapshot::new(3).change_log,
            writer_release: SNAPSHOT_WRITER_RELEASE,
        };

        let decoded = MetadataSnapshot::decode(&rmp_serde::to_vec(&written).unwrap()).unwrap();
        let streams = decoded.streams.unwrap();
        assert_eq!(decoded.version, 21);
        assert_eq!(streams.revision, 4);
        assert_eq!(streams.cluster, ClusterState::default());
    }

    #[test]
    fn given_a_version_22_snapshot_when_decoding_should_read_no_moves_and_static_partitions() {
        // The version 22 shapes: `ClusterState` without static disks and
        // moves, `PartitionSnapshot` without its configuration.
        #[derive(serde::Serialize)]
        struct ClusterVersion22 {
            revision: u64,
            admissions: std::collections::BTreeMap<u64, crate::stm::cluster::AdmissionRecord>,
            requests: std::collections::BTreeMap<u128, crate::stm::cluster::RequestRecord>,
        }
        #[derive(serde::Serialize)]
        struct PartitionVersion22 {
            id: usize,
            consensus_group_id: u64,
            created_at: IggyTimestamp,
            created_revision: u64,
            deleted_up_to_offset: u64,
            created_view: u32,
            members: Vec<u8>,
            retirement_debt_op: u64,
            created_op: u64,
        }
        #[derive(serde::Serialize)]
        struct StreamsVersion22 {
            items: Vec<(usize, StreamSnapshot)>,
            revision: u64,
            namespace_revision: u64,
            lifecycle_intents:
                std::collections::BTreeMap<u64, crate::stm::lifecycle::LifecycleIntent>,
            retired_origins: std::collections::BTreeMap<String, crate::stm::shadow::RetiredOrigin>,
            cluster: ClusterVersion22,
            #[serde(skip_serializing_if = "Option::is_none")]
            segments: Option<Vec<StreamSegmentRef>>,
        }
        #[derive(serde::Serialize)]
        struct SnapshotVersion22 {
            version: u32,
            created_at: u64,
            sequence_number: u64,
            users: Option<UsersSnapshot>,
            streams: Option<StreamsVersion22>,
            client_table: Option<consensus::ClientTableSnapshot>,
            change_log: ChangeLogSnapshot,
            writer_release: u32,
        }
        let admitted = admitted_cluster();
        let mut written = SnapshotVersion22 {
            version: 22,
            created_at: 0,
            sequence_number: 50,
            users: None,
            streams: Some(StreamsVersion22 {
                items: Vec::new(),
                revision: 4,
                namespace_revision: 4,
                lifecycle_intents: std::collections::BTreeMap::new(),
                retired_origins: std::collections::BTreeMap::new(),
                segments: None,
                cluster: ClusterVersion22 {
                    revision: admitted.revision,
                    admissions: admitted.admissions.clone(),
                    requests: admitted.requests.clone(),
                },
            }),
            client_table: None,
            change_log: MetadataSnapshot::new(50).change_log,
            writer_release: SNAPSHOT_WRITER_RELEASE,
        };

        let decoded = MetadataSnapshot::decode(&rmp_serde::to_vec(&written).unwrap()).unwrap();
        assert_eq!(decoded.version, 22);
        assert_eq!(decoded.streams.unwrap().cluster, admitted);

        written.version = 23;
        written.streams.as_mut().unwrap().segments = Some(vec![LISTED_SEGMENT]);
        let root = MetadataSnapshot::decode_root(&rmp_serde::to_vec(&written).unwrap()).unwrap();
        let streams = root.streams.unwrap();
        assert_eq!(streams.cluster, admitted);
        assert_eq!(streams.segments, [LISTED_SEGMENT]);

        let partition = PartitionVersion22 {
            id: 3,
            consensus_group_id: 7,
            created_at: IggyTimestamp::from(9),
            created_revision: 2,
            deleted_up_to_offset: 0,
            created_view: 5,
            members: vec![2, 0, 1],
            retirement_debt_op: 0,
            created_op: 4,
        };
        let decoded: PartitionSnapshot =
            rmp_serde::from_slice(&rmp_serde::to_vec(&partition).unwrap()).unwrap();
        assert_eq!(
            (
                decoded.members,
                decoded.configuration_epoch,
                decoded.incarnations,
                decoded.epoch_view,
                decoded.transition,
            ),
            (vec![2, 0, 1], 0, Vec::new(), 0, None)
        );
    }

    #[test]
    fn given_a_cluster_section_without_metadata_voters_when_decoding_should_read_the_static_roster_as_voters()
     {
        // A `ClusterState` written before the metadata group's own
        // voters joined it as trailing fields.
        #[derive(serde::Serialize)]
        struct ClusterWithoutMetadataVoters {
            revision: u64,
            admissions: std::collections::BTreeMap<u64, crate::stm::cluster::AdmissionRecord>,
            requests: std::collections::BTreeMap<u128, crate::stm::cluster::RequestRecord>,
            static_bindings: std::collections::BTreeMap<u8, iggy_common::StorageIncarnation>,
            moves: std::collections::BTreeMap<u64, crate::stm::cluster::MoveRecord>,
        }
        let mut moving = movable();
        reply_ok(&move_partition(&mut moving, 20, 0, &[0, 1, 3], 3));
        let mut expected = moving.cluster.clone();
        expected.metadata_configuration = None;
        let written = ClusterWithoutMetadataVoters {
            revision: expected.revision,
            admissions: expected.admissions.clone(),
            requests: expected.requests.clone(),
            static_bindings: expected.static_bindings.clone(),
            moves: expected.moves.clone(),
        };

        let decoded: ClusterState =
            rmp_serde::from_slice(&rmp_serde::to_vec(&written).unwrap()).unwrap();
        assert_eq!(decoded, expected);
        assert_eq!(decoded.metadata_configuration(), None);
        assert_eq!(decoded.metadata_transition(), None);
    }

    #[test]
    fn given_a_metadata_group_in_transition_when_round_tripping_should_keep_its_voters_and_record()
    {
        let mut growing = learner_fixture();
        reply_ok(&promote(&mut growing, 20, &[3], 0));
        let staged = iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest::MetadataStaged {
            operation_id: 20,
            node: 3,
            incarnation: 0x13,
        };
        reply_ok(&report(&mut growing, staged, 21));
        let cluster = growing.cluster.clone();
        let mut snapshot = MetadataSnapshot::new(21);
        Streams::from(growing).fill_snapshot(&mut snapshot).unwrap();

        let decoded = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
        let restored = &decoded.streams.as_ref().unwrap().cluster;
        assert_eq!(restored, &cluster);
        assert_eq!(
            restored.metadata_transition().map(|record| record.phase),
            Some(BootstrapPhase::Authorized)
        );
        let mut contradicting = decoded.clone();
        if let Some(streams) = contradicting.streams.as_mut() {
            streams
                .cluster
                .metadata_transitions
                .get_mut(&20)
                .unwrap()
                .staged_nodes = 0b1;
        }
        assert!(
            MetadataSnapshot::decode(&contradicting.encode().unwrap()).is_err(),
            "a staged node the target does not promote refuses the snapshot"
        );
    }

    #[test]
    fn given_a_partition_in_a_move_when_round_tripping_should_keep_both_and_refuse_either_without_the_other()
     {
        let mut inner = movable();
        reply_ok(&move_partition(&mut inner, 20, 0, &[0, 1, 3], 3));
        reply_ok(&report(&mut inner, cut(90, 5), 21));
        let cluster = inner.cluster.clone();
        let mut snapshot = MetadataSnapshot::new(21);
        Streams::from(inner).fill_snapshot(&mut snapshot).unwrap();

        let decoded = MetadataSnapshot::decode(&snapshot.encode().unwrap()).unwrap();
        let streams = decoded.streams.as_ref().unwrap();
        assert_eq!(streams.cluster, cluster);
        assert_eq!(
            streams.items[0].1.topics[0].1.partitions[0].transition,
            Some(20)
        );
        let restored: Streams = RestoreSnapshot::restore_snapshot(&decoded).unwrap();
        assert_eq!(
            restored.partition_move(IggyNamespace::new(0, 0, 0)),
            cluster.moves.get(&20).cloned()
        );

        let mut dangling = decoded.clone();
        dangling.streams.as_mut().unwrap().items[0].1.topics[0]
            .1
            .partitions[0]
            .transition = None;
        assert!(
            dangling.validate().is_err(),
            "a move in progress names no partition"
        );
        let mut unnamed = decoded;
        unnamed.streams.as_mut().unwrap().items[0].1.topics[0]
            .1
            .partitions[1]
            .transition = Some(20);
        assert!(
            unnamed.validate().is_err(),
            "a partition names another partition's move"
        );
    }

    #[track_caller]
    fn reply_ok(reply: &ApplyReply) {
        assert_eq!(reply.code, 0, "refused with {}", reply.code);
    }

    #[test]
    fn given_a_root_that_lists_segments_when_decoding_should_need_its_segment_files() {
        let mut root = MetadataSnapshot::new(9);
        root.streams = Some(streams_section(Vec::new(), vec![LISTED_SEGMENT]));
        let encoded = root.encode().unwrap();

        let refused = MetadataSnapshot::decode(&encoded);
        assert!(
            matches!(
                refused,
                Err(SnapshotError::InvalidState(
                    "the root needs its segment files"
                ))
            ),
            "{refused:?}"
        );
        let root = MetadataSnapshot::decode_root(&encoded).unwrap();
        let unfolded = root.validate();
        assert!(
            matches!(
                unfolded,
                Err(SnapshotError::InvalidState(
                    "the root needs its segment files"
                ))
            ),
            "a restore validates first, and must not see an empty catalog: {unfolded:?}"
        );
        let streams = root.streams.unwrap();
        assert!(streams.items.is_empty());
        assert_eq!(streams.segments, [LISTED_SEGMENT]);
    }

    #[test]
    fn given_streams_inline_and_in_segments_when_decoding_a_root_should_refuse() {
        let mut root = MetadataSnapshot::new(9);
        root.streams = Some(streams_section(vec![inline_stream()], vec![LISTED_SEGMENT]));
        let encoded = root.encode().unwrap();

        for refused in [
            MetadataSnapshot::decode(&encoded),
            MetadataSnapshot::decode_root(&encoded),
        ] {
            assert!(
                matches!(
                    refused,
                    Err(SnapshotError::InvalidState(
                        "a root holds streams inline and lists segment files"
                    ))
                ),
                "{refused:?}"
            );
        }
    }

    #[test]
    fn given_a_self_contained_snapshot_when_decoding_should_restore_its_bytes() {
        let mut snapshot = MetadataSnapshot::new(9);
        snapshot.streams = Some(streams_section(vec![inline_stream()], Vec::new()));
        let encoded = snapshot.encode().unwrap();

        for decoded in [
            MetadataSnapshot::decode(&encoded),
            MetadataSnapshot::decode_root(&encoded),
        ] {
            assert_eq!(decoded.unwrap().encode().unwrap(), encoded);
        }
    }

    /// The format whose streams section ends ahead of the cluster records.
    pub const FORMAT_TWENTY_ONE: u32 = 21;
    /// The format whose streams section ends ahead of the segment list.
    pub const FORMAT_TWENTY_TWO: u32 = 22;

    /// `snapshot` as a build of format `shape` encoded it, stamped `version`.
    /// The streams section holds the elements of that format only: it ends
    /// ahead of a field that a later format added, it does not hold that
    /// field empty.
    pub fn encode_as_earlier_format(
        snapshot: &MetadataSnapshot,
        shape: u32,
        version: u32,
    ) -> Vec<u8> {
        #[derive(Serialize)]
        struct EarlierStreams<'a> {
            items: &'a [(usize, StreamSnapshot)],
            revision: u64,
            namespace_revision: u64,
            lifecycle_intents: &'a BTreeMap<u64, LifecycleIntent>,
            retired_origins: &'a BTreeMap<String, RetiredOrigin>,
            /// `None` for format 21, whose section has five elements.
            #[serde(skip_serializing_if = "Option::is_none")]
            cluster: Option<&'a ClusterState>,
        }
        #[derive(Serialize)]
        struct EarlierSnapshot<'a> {
            version: u32,
            created_at: u64,
            sequence_number: u64,
            users: &'a Option<UsersSnapshot>,
            streams: Option<EarlierStreams<'a>>,
            client_table: &'a Option<consensus::ClientTableSnapshot>,
            change_log: &'a ChangeLogSnapshot,
            writer_release: u32,
        }
        let streams = snapshot.streams.as_ref().map(|streams| {
            assert!(
                streams.segments.is_empty(),
                "an earlier format holds every stream inline"
            );
            let cluster = match shape {
                FORMAT_TWENTY_ONE => {
                    assert_eq!(
                        streams.cluster,
                        ClusterState::default(),
                        "format 21 holds no cluster record"
                    );
                    None
                }
                FORMAT_TWENTY_TWO => Some(&streams.cluster),
                other => panic!("format {other} is not an earlier format"),
            };
            EarlierStreams {
                items: &streams.items,
                revision: streams.revision,
                namespace_revision: streams.namespace_revision,
                lifecycle_intents: &streams.lifecycle_intents,
                retired_origins: &streams.retired_origins,
                cluster,
            }
        });
        rmp_serde::to_vec(&EarlierSnapshot {
            version,
            created_at: snapshot.created_at,
            sequence_number: snapshot.sequence_number,
            users: &snapshot.users,
            streams,
            client_table: &snapshot.client_table,
            change_log: &snapshot.change_log,
            writer_release: snapshot.writer_release,
        })
        .unwrap()
    }

    #[test]
    fn given_a_snapshot_of_an_earlier_format_when_decoding_should_read_its_streams_inline() {
        /// An empty msgpack array, which is what this build writes for the
        /// segment list of an inline root and for no predecessor.
        const EMPTY_LIST_BYTES: usize = 1;
        let no_cluster_bytes = rmp_serde::to_vec(&ClusterState::default()).unwrap().len();
        for (shape, cluster, absent_bytes) in [
            (
                FORMAT_TWENTY_ONE,
                ClusterState::default(),
                no_cluster_bytes + 2 * EMPTY_LIST_BYTES,
            ),
            (FORMAT_TWENTY_TWO, admitted_cluster(), 2 * EMPTY_LIST_BYTES),
        ] {
            let mut inline = MetadataSnapshot::new(9);
            inline.streams = Some(StreamsSnapshot {
                cluster,
                ..streams_section(vec![inline_stream()], Vec::new())
            });

            // A root stamped with the format of this build and no list reads as
            // an inline root too. This build never writes one.
            for version in [shape, SNAPSHOT_FORMAT_VERSION] {
                inline.version = version;
                let as_this_build_writes_it = inline.encode().unwrap();
                let encoded = encode_as_earlier_format(&inline, shape, version);
                assert_eq!(
                    encoded.len() + absent_bytes,
                    as_this_build_writes_it.len(),
                    "format {shape}: the image must end its streams section ahead of the later fields"
                );

                for decode in [MetadataSnapshot::decode, MetadataSnapshot::decode_root] {
                    let decoded = decode(&encoded).unwrap_or_else(|refused| {
                        panic!("format {shape} stamped {version}: {refused:?}")
                    });
                    assert_eq!(decoded.version, version);
                    let streams = decoded.streams.as_ref().unwrap();
                    assert_eq!(streams.items.len(), 1);
                    assert_eq!(streams.segments, []);
                    assert_eq!(decoded.encode().unwrap(), as_this_build_writes_it);
                }
            }
        }
    }

    #[test]
    fn decode_refuses_any_format_version_outside_the_readable_window() {
        // The stamps that this build reads, as literals: a change of either
        // bound must be a decision, not a side effect.
        const READABLE: std::ops::RangeInclusive<u32> = 21..=30;
        // Version 0 is what a zeroed or absent stamp reads as.
        for stamp in [0, 20, 21, 22, 23, 24, 25, 28, 31] {
            let mut snapshot = MetadataSnapshot::new(9);
            snapshot.version = stamp;
            let encoded = snapshot.encode().unwrap();

            match MetadataSnapshot::decode(&encoded) {
                Ok(decoded) => {
                    assert!(READABLE.contains(&stamp), "read a snapshot stamped {stamp}");
                    assert_eq!(decoded.version, stamp);
                }
                Err(SnapshotError::UnsupportedFormatVersion { found, expected }) => {
                    assert!(
                        !READABLE.contains(&stamp),
                        "refused a snapshot stamped {stamp}"
                    );
                    assert_eq!(found, stamp);
                    assert_eq!(expected, MIGRATION_SNAPSHOT_FORMAT_VERSION);
                }
                other => panic!("stamped {stamp}: {other:?}"),
            }
        }
    }

    #[test]
    fn decode_refuses_a_shape_change_by_version_not_by_msgpack() {
        // The reason the version is peeked instead of read off the decoded struct: a
        // future build's layout need not decode at all under this one, and the refusal
        // must still name the version rather than whichever field happened to
        // misparse. Emulated by appending an element, which is what a field append
        // looks like on the wire.
        let mut snapshot = MetadataSnapshot::new(4);
        snapshot.version = MIGRATION_SNAPSHOT_FORMAT_VERSION + 1;
        let current = snapshot.encode().unwrap();
        assert_eq!(current[0] & 0xf0, 0x90, "expected a msgpack fixarray");
        let mut future = vec![0x90 | ((current[0] & 0x0f) + 1)];
        future.extend_from_slice(&current[1..]);
        future.push(0xc0);

        match MetadataSnapshot::decode(&future) {
            Err(SnapshotError::UnsupportedFormatVersion { found, .. }) => {
                assert_eq!(found, MIGRATION_SNAPSHOT_FORMAT_VERSION + 1);
            }
            other => panic!("expected an unsupported-version refusal, got {other:?}"),
        }
    }

    #[test]
    fn decode_reports_deserialization_when_no_version_is_readable() {
        // Bytes carrying no version field are corruption, not a version skew, and the
        // msgpack error names that far better than a fabricated version would.
        match MetadataSnapshot::decode(&[0xa3, b'n', b'o', b'!']) {
            Err(SnapshotError::Deserialize(_)) => {}
            other => panic!("expected a deserialization error, got {other:?}"),
        }
    }

    #[test]
    fn roundtrip_with_data() {
        let ts = IggyTimestamp::from(1_694_968_446_131_680_u64);

        let mut snapshot = MetadataSnapshot::new(100);
        snapshot.streams = Some(StreamsSnapshot {
            lifecycle_intents: std::collections::BTreeMap::default(),
            retired_origins: std::collections::BTreeMap::default(),
            cluster: ClusterState::default(),
            segments: Vec::new(),
            predecessors: std::collections::BTreeSet::new(),
            revision: 0,
            namespace_revision: 0,
            items: vec![(
                0,
                StreamSnapshot {
                    id: 0,
                    name: "events".to_string(),
                    created_at: ts,
                    stats: StatsSnapshot {
                        size_bytes: 1024,
                        messages_count: 50,
                        segments_count: 2,
                    },
                    topics: vec![(
                        0,
                        TopicSnapshot {
                            id: 0,
                            name: "topic".to_string(),
                            created_at: ts,
                            stats: StatsSnapshot {
                                size_bytes: 256,
                                messages_count: 12,
                                segments_count: 1,
                            },
                            partitions: vec![PartitionSnapshot {
                                id: 0,
                                consensus_group_id: 33,
                                created_at: ts,
                                created_revision: 0,
                                deleted_up_to_offset: 0,
                                created_view: 0,
                                members: vec![2, 0, 1],
                                retirement_debt_op: 9,
                                created_op: 11,
                                configuration_epoch: 0,
                                incarnations: Vec::new(),
                                epoch_view: 0,
                                transition: None,
                            }],
                            consumer_groups: Vec::new(),
                            // Nonzero and distinct from every id above so the
                            // roundtrip assert below proves the field survives
                            // instead of matching a default.
                            next_consumer_group_id: 5,
                            options: ResourceOptions::default(),
                            consumer_group_catalog_op: 7,
                            created_op: 8,
                            shadow: None,
                            // A restored geo topic's marker survives the
                            // roundtrip, as every replica that builds its
                            // partitions later reads it.
                            recovered_from: Some(0x0a0a_0a0a_0a0a_0a0a_0a0a_0a0a_0a0a_0a0a),
                        },
                    )],
                    options: ResourceOptions::default(),
                    created_op: 9,
                    shadow: None,
                },
            )],
        });

        let encoded = snapshot.encode().unwrap();
        let decoded = MetadataSnapshot::decode(&encoded).unwrap();

        assert_eq!(decoded.sequence_number, 100);
        assert!(decoded.users.is_none());

        let streams = decoded.streams.as_ref().unwrap();
        assert_eq!(streams.items.len(), 1);

        let (slab_id, stream) = &streams.items[0];
        assert_eq!(*slab_id, 0);
        assert_eq!(stream.name, "events");
        assert_eq!(stream.created_at.as_micros(), ts.as_micros());
        assert_eq!(stream.stats.size_bytes, 1024);
        assert_eq!(stream.stats.messages_count, 50);
        assert_eq!(stream.stats.segments_count, 2);
        assert_eq!(stream.topics.len(), 1);
        let (_, topic) = &stream.topics[0];
        assert_eq!(topic.partitions.len(), 1);
        assert_eq!(topic.partitions[0].consensus_group_id, 33);
        assert_eq!(topic.partitions[0].retirement_debt_op, 9);
        assert_eq!(topic.partitions[0].created_op, 11);
        // Never-reuse counter: `#[serde(default)]` would silently restore 0 if
        // the field were dropped from the wire format, so pin its survival.
        assert_eq!(topic.next_consumer_group_id, 5);
        assert_eq!(topic.consumer_group_catalog_op, 7);
        assert_eq!(topic.created_op, 8);
        assert_eq!(
            topic.recovered_from,
            Some(0x0a0a_0a0a_0a0a_0a0a_0a0a_0a0a_0a0a_0a0a)
        );
    }

    fn user_snapshot_fixture(id: u32, username: &str, password_hash: &str) -> UserSnapshot {
        use iggy_common::UserStatus;
        UserSnapshot {
            id,
            username: username.to_string(),
            password_hash: password_hash.to_string(),
            status: UserStatus::Active,
            created_at: IggyTimestamp::from(1_694_968_446_131_680_u64),
            access_revision: 1,
            permissions: None,
            options: ResourceOptions::default(),
        }
    }

    fn stream_snapshot_fixture(id: usize, name: &str, stats: StatsSnapshot) -> StreamSnapshot {
        StreamSnapshot {
            id,
            name: name.to_string(),
            created_at: IggyTimestamp::from(1_694_968_446_131_680_u64),
            stats,
            topics: vec![],
            options: ResourceOptions::default(),
            created_op: 0,
            shadow: None,
        }
    }

    #[test]
    fn roundtrip_with_slab_gaps() {
        use crate::stm::stream::StreamsSnapshot;
        use crate::stm::user::{PermissionerSnapshot, UsersSnapshot};

        let users_snap = UsersSnapshot {
            grants_by_creation: ahash::AHashMap::new(),
            items: vec![
                (0, user_snapshot_fixture(0, "alice", "hash_a")),
                (2, user_snapshot_fixture(2, "charlie", "hash_c")),
            ],
            personal_access_tokens: vec![],
            permissioner: PermissionerSnapshot {
                users_permissions: vec![],
                users_streams_permissions: vec![],
                users_that_can_poll_messages_from_all_streams: vec![],
                users_that_can_send_messages_to_all_streams: vec![],
                users_that_can_poll_messages_from_specific_streams: vec![],
                users_that_can_send_messages_to_specific_streams: vec![],
            },
        };

        let streams_snap = StreamsSnapshot {
            lifecycle_intents: std::collections::BTreeMap::default(),
            retired_origins: std::collections::BTreeMap::default(),
            cluster: ClusterState::default(),
            segments: Vec::new(),
            predecessors: std::collections::BTreeSet::new(),
            revision: 0,
            namespace_revision: 0,
            items: vec![
                (
                    0,
                    stream_snapshot_fixture(
                        0,
                        "stream-0",
                        StatsSnapshot {
                            size_bytes: 100,
                            messages_count: 10,
                            segments_count: 1,
                        },
                    ),
                ),
                (
                    3,
                    stream_snapshot_fixture(
                        3,
                        "stream-3",
                        StatsSnapshot {
                            size_bytes: 200,
                            messages_count: 20,
                            segments_count: 2,
                        },
                    ),
                ),
            ],
        };

        let mut snapshot = MetadataSnapshot::new(99);
        snapshot.users = Some(users_snap);
        snapshot.streams = Some(streams_snap);

        let encoded = snapshot.encode().unwrap();
        let decoded = MetadataSnapshot::decode(&encoded).unwrap();

        let restored_users: crate::stm::user::Users =
            RestoreSnapshot::restore_snapshot(&decoded).unwrap();

        let mut verify = MetadataSnapshot::new(0);
        restored_users.fill_snapshot(&mut verify).unwrap();
        let users_snap = verify.users.unwrap();
        assert_eq!(users_snap.items.len(), 2);
        assert_eq!(users_snap.items[0].0, 0);
        assert_eq!(users_snap.items[0].1.username, "alice");
        assert_eq!(users_snap.items[0].1.id, 0);
        assert_eq!(users_snap.items[1].0, 2);
        assert_eq!(users_snap.items[1].1.username, "charlie");
        assert_eq!(users_snap.items[1].1.id, 2);

        let restored_streams: crate::stm::stream::Streams =
            RestoreSnapshot::restore_snapshot(&decoded).unwrap();

        let mut verify = MetadataSnapshot::new(0);
        restored_streams.fill_snapshot(&mut verify).unwrap();
        let streams_snap = verify.streams.unwrap();
        assert_eq!(streams_snap.items.len(), 2);
        assert_eq!(streams_snap.items[0].0, 0);
        assert_eq!(streams_snap.items[0].1.name, "stream-0");
        assert_eq!(streams_snap.items[1].0, 3);
        assert_eq!(streams_snap.items[1].1.name, "stream-3");
    }

    fn stored_duties() -> StoreDuties {
        StoreDuties {
            claim: Some(StoreClaim {
                node: 0,
                incarnation: StorageIncarnation::from(0x10),
                successor: Some(1),
                revision: 9,
            }),
            releases: std::collections::BTreeMap::from([(
                1,
                StoreRelease {
                    incarnation: StorageIncarnation::from(0x11),
                    successor: Some(2),
                },
            )]),
        }
    }

    /// Request 5 admitted at op 38 and cancelled by request 6 at op 39, request
    /// 7 admitted at op 40 and bound to a disk at op 41, and request 8 admitted
    /// at op 42 and still pending.
    fn admitted_cluster() -> ClusterState {
        let mut cluster = ClusterState::default();
        let partitions = StreamsInner::new();
        let at = IggyTimestamp::from(1_000);
        let context = |metadata_op| ApplyContext {
            metadata_op,
            ..ApplyContext::default()
        };
        let mut pending = admission_request(8, 41, None, EXPIRES_US);
        if let WireClusterAction::AdmitNode(admission) = &mut pending.request.action {
            admission.endpoint = endpoint("10.0.0.10");
        }
        let bind = BindClusterNodeRequest {
            operation_id: 40,
            storage_incarnation: u128::MAX - 2,
            certificate: Some([11; 32]),
        };
        let applied = [
            cluster.manage(
                &admission_request(5, 0, None, EXPIRES_US),
                &partitions,
                &context(38),
                at,
            ),
            cluster.manage(&cancel(6, 38, 38), &partitions, &context(39), at),
            cluster.manage(
                &admission_request(7, 39, None, EXPIRES_US),
                &partitions,
                &context(40),
                at,
            ),
            cluster.bind(&bind, &context(41), at),
            cluster.manage(&pending, &partitions, &context(42), at),
        ];
        for reply in applied {
            assert_eq!(reply.code, 0);
        }
        cluster
    }
}
