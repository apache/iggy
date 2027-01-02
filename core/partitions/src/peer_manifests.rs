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

//! The peer manifests that a partition of a shadow topic committed: the one
//! record of its log that every replica agrees on.
//!
//! A partition that follows a peer's log, see [`crate::PeerLog`], learns of
//! the peer's segments from the manifests that the peer publishes. Its
//! primary reads a changed manifest and commits it through the partition's
//! consensus as one or more `PeerManifestDelta` commands. Every replica
//! applies them in op order. A restart replays them or restores the
//! manifest from a checkpoint.
//!
//! A command lists only the segments after the last one that stayed as the
//! applied manifest listed it. A replica rebuilds the whole manifest from
//! what it applied and checks it as the peer log does. A large catch-up
//! takes several commands: each lists the next run of new segments and ends
//! the manifest there, which is a manifest the peer published earlier.
//!
//! A command names the cluster that wrote the manifest it leads to, so the
//! machine knows the writer of the log it holds. Once an origin recovery
//! retired that writer, the log may hold segments that the writer stored
//! after its successor read the store, at offsets where the successor holds
//! other messages. The primary then commits a rewind first: one command that
//! drops the segments that end at or past the published end of the recovery
//! record, which the successor took over as they were. The retired writer
//! can also have merged segments below that end after the successor read
//! the store, so the rewind drops those too when the successor lists them
//! unmerged. The machine takes a rewind only from another writer than the
//! one of the log it holds, so a rewind committed twice drops nothing of the
//! successor's.
//!
//! The trim point that a partition committed never goes down, since its
//! consumers moved past the offsets it trims. The retired writer can also
//! have trimmed segments after its successor read the store, which the
//! successor still lists. Until the successor trims as far, the primary
//! commits the successor's manifest without the segments that end at or
//! below the committed trim point, so the committed manifest differs from
//! the fetched one for that while. A segment that the successor merged
//! across the committed trim point keeps the primary from committing the
//! successor's manifests until the successor trims it, so a rewind then
//! keeps only the segments that the successor lists as they are once it
//! does.
//!
//! The machine holds the last applied manifest whole. The partition's peer
//! log follows it after every change, and again whenever the partition
//! starts to follow its peer. A state transfer install keeps the segments
//! of the log and follows the installed manifest from them. A converge
//! after a failed install retires every segment of the log, so the peer log
//! then lists the committed manifest from its first segment on.
//!
//! A replica with a superblock waits for it to cover the manifest's floor
//! before making the range visible to polls. If several manifests commit
//! while a write is pending, the peer log can skip intermediate ranges. A
//! committed rewind instead first takes the durable frontier down to the
//! rewound floor, so a restart replays the rewind instead of refusing a
//! manifest below the frontier it recorded. A replica that installs a
//! transfer showing a rewind it missed takes the durable frontier down the
//! same way once the install is in place.
//!
//! The machine also keeps the end of the committed log before a rewind
//! lowered it, until a later manifest reaches that end, and its snapshot
//! carries it. The consumers committed offsets up to it, so boot and an
//! install keep those, and a restart that lost the peer log tells from it a
//! rewind whose collapse the superblock has yet to record.

use iggy_binary_protocol::{Operation, PrepareHeader, RoutedRequestHeader};
use iggy_common::{IggyExpiry, IggyTimestamp};
use iggy_object_store::{ManifestSegment, ManifestWriter, ObjectPrefix, PartitionManifest};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::Message;

use crate::IggyPartition;
use crate::iggy_partition::retention_end;
use crate::long_term::{SEGMENT_PAYLOAD_SIZE, decode_segment, encode_segment};
use crate::peer_log::{self, PeerLog, PeerManifestRefusal};
use crate::state_machine::{
    Applied, COMMAND_BYTES_MAX, CommandEncodeError, CommandKind, MachineCommand, MachineId,
    MachineRestoreError, PartitionStateMachine, StateMachineSnapshot, StateMachines,
};

/// The machine's id in snapshots, stable within a storage format.
pub const PEER_MANIFEST_MACHINE: MachineId = MachineId(3);

/// The command kind of a `PeerManifestDelta`.
pub const FOLLOW_PEER_MANIFEST: CommandKind = CommandKind(7);

/// `stream_id | topic_id | partition_id | created_revision | published_at |
/// flags | floor | trim_point`, all `u64`, then `kept u32 | count u32`,
/// little-endian.
const DELTA_HEADER_LEN: usize = size_of::<[u64; 8]>() + 2 * size_of::<u32>();

/// The writer's `cluster_uid`, a little-endian `u128` after the header when
/// the flags say so.
const DELTA_WRITER_LEN: usize = size_of::<u128>();

/// The most segments one command lists, so it stays within the size of a
/// command.
pub const DELTA_SEGMENTS_MAX: usize = (COMMAND_BYTES_MAX
    - crate::state_machine::MACHINE_COMMAND_HEADER_SIZE
    - DELTA_HEADER_LEN
    - DELTA_WRITER_LEN)
    / SEGMENT_PAYLOAD_SIZE;

/// The most segments a committed manifest lists, which bounds the machine's
/// snapshot well below what a partition's machines may write together.
pub const PEER_MANIFEST_SEGMENTS_MAX: usize = 65_536;

/// Leads the machine's snapshot while a rewind keeps offsets committed above
/// the end of the committed manifest: `magic | end before the rewind u64`,
/// little-endian, then the manifest. Any other snapshot is the manifest
/// alone, as a peer publishes it.
pub(crate) const REWOUND_SNAPSHOT_MAGIC: [u8; 8] = *b"IGGYPMR1";
const REWOUND_SNAPSHOT_HEADER_LEN: usize = REWOUND_SNAPSHOT_MAGIC.len() + size_of::<u64>();

const HAS_FLOOR: u64 = 1;
const HAS_TRIM_POINT: u64 = 1 << 1;
const KEYED_BY_BOTH_OFFSETS: u64 = 1 << 2;
const HAS_WRITER: u64 = 1 << 3;
const REWINDS: u64 = 1 << 4;

/// One step from the applied manifest to a newer one of the same partition
/// incarnation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PeerManifestDelta {
    pub prefix: ObjectPrefix,
    pub published_at: u64,
    pub floor: Option<u64>,
    pub trim_point: Option<u64>,
    pub segments_keyed_by_both_offsets: bool,
    /// How many of the applied segments above `trim_point` the manifest
    /// keeps as they were, from the first one on.
    pub kept: u32,
    /// The segments that the manifest lists after the kept ones.
    pub segments: Vec<ManifestSegment>,
    /// The `cluster_uid` of the writer of the manifest it leads to, 0 when
    /// unknown.
    pub writer_cluster_uid: u128,
    /// The delta drops the applied segments past the kept ones and lists
    /// none, see [`PeerLog::is_rewind`].
    pub rewinds: bool,
}

/// Why a fetched manifest cannot be committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PeerManifestCommitError {
    /// The peer log refuses the manifest.
    #[error(transparent)]
    Refused(#[from] PeerManifestRefusal),
    /// The segments that the manifest changes at or below the applied floor
    /// do not fit in one command.
    #[error(
        "the manifest changes {changed} segments at or below the applied floor, more than the {DELTA_SEGMENTS_MAX} one command lists"
    )]
    TooManyChanged {
        /// How many segments the manifest changes there.
        changed: usize,
    },
    /// The manifest lists more segments than the machine holds.
    #[error("the manifest lists {segments} segments, more than {PEER_MANIFEST_SEGMENTS_MAX}")]
    TooManySegments {
        /// How many segments the manifest lists.
        segments: usize,
    },
    /// A delta does not encode to a command.
    #[error(transparent)]
    Encode(#[from] CommandEncodeError),
}

impl PeerManifestDelta {
    /// The command payload.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let writer_len = if self.writer_cluster_uid == 0 {
            0
        } else {
            DELTA_WRITER_LEN
        };
        let mut payload =
            vec![0; DELTA_HEADER_LEN + writer_len + self.segments.len() * SEGMENT_PAYLOAD_SIZE];
        let flags = [
            (self.floor.is_some(), HAS_FLOOR),
            (self.trim_point.is_some(), HAS_TRIM_POINT),
            (self.segments_keyed_by_both_offsets, KEYED_BY_BOTH_OFFSETS),
            (writer_len > 0, HAS_WRITER),
            (self.rewinds, REWINDS),
        ]
        .into_iter()
        .filter(|(set, _)| *set)
        .fold(0, |flags, (_, flag)| flags | flag);
        let integers = [
            self.prefix.stream_id,
            self.prefix.topic_id,
            self.prefix.partition_id,
            self.prefix.created_revision,
            self.published_at,
            flags,
            self.floor.unwrap_or(0),
            self.trim_point.unwrap_or(0),
        ];
        let (header, rest) = payload.split_at_mut(DELTA_HEADER_LEN);
        let (writer, segments) = rest.split_at_mut(writer_len);
        let (words, counts) = header.split_at_mut(size_of::<[u64; 8]>());
        for (field, value) in words.chunks_mut(size_of::<u64>()).zip(integers) {
            field.copy_from_slice(&value.to_le_bytes());
        }
        let count = u32::try_from(self.segments.len()).unwrap_or(u32::MAX);
        counts[..size_of::<u32>()].copy_from_slice(&self.kept.to_le_bytes());
        counts[size_of::<u32>()..].copy_from_slice(&count.to_le_bytes());
        if writer_len > 0 {
            writer.copy_from_slice(&self.writer_cluster_uid.to_le_bytes());
        }
        for (segment, out) in self
            .segments
            .iter()
            .zip(segments.chunks_mut(SEGMENT_PAYLOAD_SIZE))
        {
            encode_segment(segment, out);
        }
        payload
    }

    /// The delta that `payload` holds. `None` for bytes no delta encodes to.
    #[must_use]
    pub fn decode(payload: &[u8]) -> Option<Self> {
        let (header, rest) = payload.split_at_checked(DELTA_HEADER_LEN)?;
        let (words, counts) = header.split_at(size_of::<[u64; 8]>());
        let mut values = words
            .chunks(size_of::<u64>())
            .map(|field| field.try_into().map(u64::from_le_bytes));
        let mut next = || values.next()?.ok();
        let prefix = ObjectPrefix {
            stream_id: next()?,
            topic_id: next()?,
            partition_id: next()?,
            created_revision: next()?,
        };
        let published_at = next()?;
        let flags = next()?;
        let floor = next()?;
        let trim_point = next()?;
        let kept = u32::from_le_bytes(counts[..size_of::<u32>()].try_into().ok()?);
        let count = u32::from_le_bytes(counts[size_of::<u32>()..].try_into().ok()?) as usize;
        if flags & !(HAS_FLOOR | HAS_TRIM_POINT | KEYED_BY_BOTH_OFFSETS | HAS_WRITER | REWINDS) != 0
        {
            return None;
        }
        let (writer_cluster_uid, segments) = if flags & HAS_WRITER == 0 {
            (0, rest)
        } else {
            let (writer, segments) = rest.split_at_checked(DELTA_WRITER_LEN)?;
            (u128::from_le_bytes(writer.try_into().ok()?), segments)
        };
        let rewinds = flags & REWINDS != 0;
        if count > DELTA_SEGMENTS_MAX
            || segments.len() != count * SEGMENT_PAYLOAD_SIZE
            || (rewinds && count > 0)
        {
            return None;
        }
        Some(Self {
            prefix,
            published_at,
            floor: (flags & HAS_FLOOR != 0).then_some(floor),
            trim_point: (flags & HAS_TRIM_POINT != 0).then_some(trim_point),
            segments_keyed_by_both_offsets: flags & KEYED_BY_BOTH_OFFSETS != 0,
            kept,
            segments: segments
                .chunks(SEGMENT_PAYLOAD_SIZE)
                .map(decode_segment)
                .collect::<Option<_>>()?,
            writer_cluster_uid,
            rewinds,
        })
    }

    /// The whole manifest this delta names over `applied`, `None` when it
    /// keeps more segments than `applied` holds above its trim point.
    #[must_use]
    pub fn rebuild(&self, applied: Option<&PartitionManifest>) -> Option<PartitionManifest> {
        let above_trim = applied.map_or(&[][..], |applied| {
            let trimmed = applied
                .segments
                .iter()
                .take_while(|segment| Some(segment.end_offset) <= self.trim_point)
                .count();
            &applied.segments[trimmed..]
        });
        let kept = above_trim.get(..self.kept as usize)?;
        Some(PartitionManifest {
            prefix: self.prefix,
            published_at: self.published_at,
            // A shadow fences nothing, so only the writer's cluster counts.
            writer: ManifestWriter {
                cluster_uid: self.writer_cluster_uid,
                ..ManifestWriter::default()
            },
            floor: self.floor,
            trim_point: self.trim_point,
            segments_keyed_by_both_offsets: self.segments_keyed_by_both_offsets,
            // What the origin's disks may hold past its segments never
            // reaches a peer, so a delta does not carry the mark.
            may_hold_unpublished_whole_batches: false,
            segments: kept.iter().chain(&self.segments).copied().collect(),
        })
    }
}

/// The deltas that take `applied_manifest` to `fetched`, which the caller checked
/// against the log. Each one ends the manifest after its last segment.
///
/// # Errors
/// [`PeerManifestCommitError::TooManyChanged`] when the segments that
/// `fetched` changes at or below the applied floor take more than one
/// command, and [`PeerManifestCommitError::TooManySegments`] for a manifest
/// longer than the machine holds.
pub(crate) fn deltas(
    applied_manifest: Option<&PartitionManifest>,
    fetched: &PartitionManifest,
) -> Result<Vec<PeerManifestDelta>, PeerManifestCommitError> {
    if fetched.segments.len() > PEER_MANIFEST_SEGMENTS_MAX {
        return Err(PeerManifestCommitError::TooManySegments {
            segments: fetched.segments.len(),
        });
    }
    let above_trim = applied_manifest.map_or(&[][..], |applied| {
        let trimmed = applied
            .segments
            .iter()
            .take_while(|segment| Some(segment.end_offset) <= fetched.trim_point)
            .count();
        &applied.segments[trimmed..]
    });
    let kept_len = above_trim
        .iter()
        .zip(&fetched.segments)
        .take_while(|(applied, listed)| applied == listed)
        .count();
    let rest = &fetched.segments[kept_len..];
    // The segments up to the applied floor change what the log holds, so the
    // first command carries all of them. A command that ended inside them
    // would name a manifest with a lower floor than the applied one.
    let applied_floor = applied_manifest.and_then(|applied| applied.floor);
    let changed = rest
        .iter()
        .take_while(|segment| applied_floor.is_some_and(|floor| segment.start_offset <= floor))
        .count();
    if changed > DELTA_SEGMENTS_MAX {
        return Err(PeerManifestCommitError::TooManyChanged { changed });
    }
    let delta = |kept: usize, listed: &[ManifestSegment], last: bool| PeerManifestDelta {
        prefix: fetched.prefix,
        published_at: fetched.published_at,
        floor: if last {
            fetched.floor
        } else {
            listed.last().map(|segment| segment.end_offset)
        },
        trim_point: fetched.trim_point,
        segments_keyed_by_both_offsets: fetched.segments_keyed_by_both_offsets,
        kept: u32::try_from(kept).unwrap_or(u32::MAX),
        segments: listed.to_vec(),
        writer_cluster_uid: fetched.writer.cluster_uid,
        rewinds: false,
    };
    let first_len = changed.max(rest.len().min(DELTA_SEGMENTS_MAX));
    let mut out = vec![delta(kept_len, &rest[..first_len], first_len == rest.len())];
    let mut done = kept_len + first_len;
    for chunk in rest[first_len..].chunks(DELTA_SEGMENTS_MAX) {
        let last = done + chunk.len() == fetched.segments.len();
        out.push(delta(done, chunk, last));
        done += chunk.len();
    }
    Ok(out)
}

/// The rewind of `applied` toward `fetched`, a manifest of the successor of
/// the writer that an origin recovery retired, and the manifest it leaves:
/// it keeps the segments that end below `keep_below`, when that log takes
/// `fetched`. The retired writer can have merged segments below
/// `keep_below` after the successor read the store, which the successor
/// lists as they were, so otherwise it keeps only the ones that `fetched`
/// trims or lists as they are.
///
/// No log takes a `fetched` whose first segment crosses its trim point,
/// see [`trimmed_as_committed`], until the successor trims that segment.
/// The rewind then keeps only the segments that the successor's manifest
/// after that trim trims or lists as they are. A kept segment that ends
/// past the crossing one and that the successor lists otherwise, as one
/// that the retired writer merged across its end, would refuse the
/// successor's manifests until the successor trims past it too.
///
/// `None` when it keeps every segment.
fn rewind_toward(
    applied: &PartitionManifest,
    fetched: &PartitionManifest,
    keep_below: u64,
) -> Option<(PeerManifestDelta, PartitionManifest)> {
    let below = applied
        .segments
        .iter()
        .take_while(|segment| segment.end_offset < keep_below)
        .count();
    let writer = fetched.writer.cluster_uid;
    let bounded = rewind_keeping(applied, below, writer)?;
    let (rewind, rewound) = if takes(&bounded.1, fetched) {
        bounded
    } else {
        let settled = past_crossing_segment(fetched);
        let shared = below.min(shared_prefix(applied, settled.as_ref().unwrap_or(fetched)));
        rewind_keeping(applied, shared, writer)?
    };
    (rewound.segments.len() < applied.segments.len()).then_some((rewind, rewound))
}

/// What `manifest` lists once its first segment, which crosses its trim
/// point, is trimmed: the trim point moves to the end of that segment.
/// `None` when no segment crosses the trim point, as in every manifest but
/// one that [`trimmed_as_committed`] trimmed.
fn past_crossing_segment(manifest: &PartitionManifest) -> Option<PartitionManifest> {
    let crossing = manifest
        .segments
        .first()
        .filter(|segment| Some(segment.start_offset) <= manifest.trim_point)?;
    let trim_point = Some(crossing.end_offset);
    Some(PartitionManifest {
        floor: manifest.floor.max(trim_point),
        trim_point,
        segments: manifest.segments[1..].to_vec(),
        ..manifest.clone()
    })
}

/// The rewind of `applied` that keeps its first `kept` segments and hands
/// the log to the writer `writer_cluster_uid`, and the manifest it leaves.
fn rewind_keeping(
    applied: &PartitionManifest,
    kept: usize,
    writer_cluster_uid: u128,
) -> Option<(PeerManifestDelta, PartitionManifest)> {
    let rewind = PeerManifestDelta {
        prefix: applied.prefix,
        published_at: applied.published_at,
        floor: applied.segments[..kept]
            .last()
            .map(|segment| segment.end_offset)
            .or(applied.trim_point),
        trim_point: applied.trim_point,
        segments_keyed_by_both_offsets: applied.segments_keyed_by_both_offsets,
        kept: u32::try_from(kept).unwrap_or(u32::MAX),
        segments: Vec::new(),
        writer_cluster_uid,
        rewinds: true,
    };
    let rewound = rewind.rebuild(Some(applied))?;
    Some((rewind, rewound))
}

/// How many of the first segments of `applied` a log can keep and still take
/// `fetched`: the ones that `fetched` trims, then the ones it lists as they
/// are. Zero while the two key their segments otherwise, since a kept
/// segment keeps its key.
fn shared_prefix(applied: &PartitionManifest, fetched: &PartitionManifest) -> usize {
    if applied.segments_keyed_by_both_offsets != fetched.segments_keyed_by_both_offsets {
        return 0;
    }
    let trimmed = applied
        .segments
        .iter()
        .take_while(|segment| Some(segment.end_offset) <= fetched.trim_point)
        .count();
    trimmed
        + applied.segments[trimmed..]
            .iter()
            .zip(&fetched.segments)
            .take_while(|(held, listed)| held == listed)
            .count()
}

/// `fetched` trimmed up to the trim point of `committed` when that one is
/// higher, `None` when `fetched` trims as far, and for a manifest of another
/// incarnation.
///
/// A committed trim point never goes down: consumers moved past the offsets
/// it trims, and committing a lower one would serve those segments again.
/// The successor of a writer that an origin recovery retired lists the
/// segments it took as they were when it read the store, and the retired
/// writer can have trimmed some of them since, a trim the shadow committed.
/// The successor's manifest is newer all the same, so the shadow commits it
/// without the segments that end at or below the committed trim point,
/// rather than refusing it and holding the retired writer's log until the
/// successor trims as far. The committed manifest then differs from the
/// fetched one, and agrees with it again once the successor's own trim
/// point reaches the committed one. A segment that the successor merged
/// across the committed trim point starts at or below it, so the peer log
/// refuses the result until the successor trims that segment as well.
///
/// An older manifest of the committed writer trims less too, and stays
/// older once trimmed: the peer log refuses it, or it lists what the
/// committed manifest lists.
fn trimmed_as_committed(
    committed: Option<&PartitionManifest>,
    fetched: &PartitionManifest,
) -> Option<PartitionManifest> {
    let trim_point = committed
        .filter(|committed| committed.prefix == fetched.prefix)?
        .trim_point
        .filter(|&trim_point| fetched.trim_point < Some(trim_point))?;
    let mut trimmed = fetched.clone();
    trimmed
        .segments
        .retain(|segment| segment.end_offset > trim_point);
    trimmed.trim_point = Some(trim_point);
    trimmed.floor = fetched.floor.max(Some(trim_point));
    Some(trimmed)
}

/// Whether the log of `rewound` takes `fetched`, or lists the same already.
fn takes(rewound: &PartitionManifest, fetched: &PartitionManifest) -> bool {
    lists_the_same(rewound, fetched)
        || PeerLog::of_manifest(rewound.prefix, Some(rewound))
            .check(fetched)
            .is_ok()
}

/// The requests that rewind a shadow partition's committed log, see
/// [`IggyPartition::peer_rewind_requests`].
#[derive(Debug)]
pub struct PeerRewind {
    /// The rewind, then the commands that take the rewound log to the
    /// fetched manifest when it takes it.
    pub requests: Vec<Message<RoutedRequestHeader>>,
    /// How many segments the rewind drops from the end of the log.
    pub dropped: usize,
    /// Why the rewound log does not take the fetched manifest. The requests
    /// then hold the rewind alone.
    pub refused: Option<PeerManifestCommitError>,
}

/// The last peer manifest that the partition committed.
#[derive(Debug, Default, Clone)]
pub struct PeerManifests {
    applied: Option<PartitionManifest>,
    /// The exclusive end of the committed log before the last rewind that
    /// lowered it, while it stays above the end of the applied manifest.
    rewound_end: Option<u64>,
}

impl PeerManifests {
    /// The last committed manifest, `None` before the first.
    #[must_use]
    pub const fn applied(&self) -> Option<&PartitionManifest> {
        self.applied.as_ref()
    }

    /// The exclusive end of the committed log before a rewind lowered it,
    /// while no manifest committed since reaches it. The consumers of the
    /// partition committed offsets up to it, which every replica keeps.
    #[must_use]
    pub const fn rewound_end(&self) -> Option<u64> {
        self.rewound_end
    }

    /// The end of the offsets that a shadow's consumers can have committed
    /// once the proven WAL prefix is applied: the end of the peer log, or
    /// the end before a rewind lowered it, see [`Self::rewound_end`]. Boot
    /// uses it to check stored consumer positions before the shard runs its
    /// commit walk.
    ///
    /// # Errors
    /// The committed machine holds a manifest on a local partition or for
    /// a different peer incarnation.
    pub fn recovered_end(
        checkpoint: Option<&Self>,
        prefix: Option<ObjectPrefix>,
        prepares: &[Message<PrepareHeader>],
        checkpoint_op: u64,
        commit: u64,
    ) -> std::io::Result<Option<u64>> {
        let mut replay = None;
        for prepare in prepares {
            let header = prepare.header();
            if header.op > checkpoint_op
                && header.op <= commit
                && header.operation == Operation::StateMachineCommand
                && let Ok(command) = MachineCommand::decode(prepare.body())
                && command.kind == FOLLOW_PEER_MANIFEST
            {
                let machine = replay.get_or_insert_with(|| checkpoint.cloned().unwrap_or_default());
                let _: Applied = machine.apply_prepared(header, command);
            }
        }
        let machine = replay.as_ref().or(checkpoint);
        if let Some(manifest) = machine.and_then(Self::applied)
            && Some(manifest.prefix) != prefix
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                if prefix.is_none() {
                    "local partition history contains a committed peer manifest"
                } else {
                    "committed WAL names a different peer incarnation"
                },
            ));
        }
        Ok(prefix.map(|_| machine.and_then(Self::offset_space_end).unwrap_or(0)))
    }

    /// The machine that `snapshot` holds, `None` without a committed
    /// manifest or with a state that the machine refuses.
    fn of_snapshot(snapshot: &StateMachineSnapshot) -> Option<Self> {
        let (_, state) = snapshot
            .machines()
            .find(|(id, _)| *id == PEER_MANIFEST_MACHINE)?;
        let mut machine = Self::default();
        machine.restore(state).ok()?;
        Some(machine)
    }

    /// [`StateMachines::peer_offset_space_end`] of the machine that
    /// `snapshot` holds.
    pub(crate) fn offset_space_end_of(snapshot: &StateMachineSnapshot) -> Option<u64> {
        Self::of_snapshot(snapshot)?.offset_space_end()
    }

    fn applied_end(&self) -> Option<u64> {
        self.applied
            .as_ref()?
            .floor
            .map(|floor| floor.saturating_add(1))
    }

    fn offset_space_end(&self) -> Option<u64> {
        self.applied_end().max(self.rewound_end)
    }

    /// The manifest of `delta` over the applied one, when the peer log takes
    /// it: of the incarnation the applied one names, not older, and in line
    /// with its segments.
    fn accepts(&self, delta: &PeerManifestDelta) -> Option<PartitionManifest> {
        if self
            .applied
            .as_ref()
            .is_some_and(|applied| applied.prefix != delta.prefix)
        {
            return None;
        }
        let manifest = delta.rebuild(self.applied.as_ref())?;
        if manifest.segments.len() > PEER_MANIFEST_SEGMENTS_MAX {
            return None;
        }
        let log = PeerLog::of_manifest(delta.prefix, self.applied.as_ref());
        if delta.rewinds {
            // A rewind hands the log to another writer. Once the log is that
            // writer's, the same rewind committed again would drop its
            // segments.
            let writer = self.applied.as_ref()?.writer.cluster_uid;
            if delta.writer_cluster_uid == 0 || delta.writer_cluster_uid == writer {
                return None;
            }
            if !log.is_rewind(&manifest) {
                return None;
            }
        } else {
            log.check(&manifest).ok()?;
        }
        Some(manifest)
    }
}

impl PartitionStateMachine for PeerManifests {
    fn id(&self) -> MachineId {
        PEER_MANIFEST_MACHINE
    }

    fn command_kinds(&self) -> &[CommandKind] {
        &[FOLLOW_PEER_MANIFEST]
    }

    /// A delta committed twice rebuilds the same manifest the second time,
    /// since it keeps the same segments of the manifest it made.
    fn apply(&mut self, _: u64, command: MachineCommand<'_>) -> Applied {
        let Some(delta) = PeerManifestDelta::decode(command.payload) else {
            return Applied::Refused;
        };
        let Some(manifest) = self.accepts(&delta) else {
            return Applied::Refused;
        };
        let previous_end = self.applied_end();
        let end = manifest_end(&manifest);
        self.applied = Some(manifest);
        let highest = if delta.rewinds {
            self.rewound_end.max(previous_end)
        } else {
            self.rewound_end
        };
        self.rewound_end = highest.filter(|&rewound| rewound > end);
        Applied::Changed
    }

    fn snapshot_size(&self) -> usize {
        self.applied.as_ref().map_or(0, |applied| {
            let header = if self.rewound_end.is_some() {
                REWOUND_SNAPSHOT_HEADER_LEN
            } else {
                0
            };
            header + applied.encoded_size()
        })
    }

    fn snapshot_into(&self, out: &mut Vec<u8>) {
        if let Some(applied) = &self.applied {
            if let Some(rewound_end) = self.rewound_end {
                out.extend_from_slice(&REWOUND_SNAPSHOT_MAGIC);
                out.extend_from_slice(&rewound_end.to_le_bytes());
            }
            out.extend_from_slice(&applied.encode());
        }
    }

    fn holds_state(&self) -> bool {
        self.applied.is_some()
    }

    fn restore(&mut self, snapshot: &[u8]) -> Result<(), MachineRestoreError> {
        let (rewound_end, snapshot) = match snapshot.split_first_chunk::<8>() {
            Some((magic, rest)) if *magic == REWOUND_SNAPSHOT_MAGIC => {
                let (end, manifest) = rest.split_first_chunk::<8>().ok_or(MachineRestoreError {
                    reason: "a rewound peer manifest snapshot names the end before the rewind",
                })?;
                (Some(u64::from_le_bytes(*end)), manifest)
            }
            _ => (None, snapshot),
        };
        let manifest = PartitionManifest::decode(snapshot).map_err(|_| MachineRestoreError {
            reason: "a peer manifest snapshot is one manifest as a peer publishes it",
        })?;
        if rewound_end.is_some_and(|rewound| rewound <= manifest_end(&manifest)) {
            return Err(MachineRestoreError {
                reason: "a peer manifest snapshot names an end before a rewind that is not above \
                         the manifest's end",
            });
        }
        if manifest.segments.len() > PEER_MANIFEST_SEGMENTS_MAX {
            return Err(MachineRestoreError {
                reason: "a peer manifest snapshot lists more segments than the machine holds",
            });
        }
        peer_log::check_shape(&manifest).map_err(|_| MachineRestoreError {
            reason: "a peer manifest snapshot must list a contiguous log ending at its floor",
        })?;
        self.applied = Some(manifest);
        self.rewound_end = rewound_end;
        Ok(())
    }

    fn reset(&mut self) {
        self.applied = None;
        self.rewound_end = None;
    }
}

/// One past the last offset that `manifest` lists, `0` while it lists none.
fn manifest_end(manifest: &PartitionManifest) -> u64 {
    manifest.floor.map_or(0, |floor| floor.saturating_add(1))
}

impl StateMachines {
    /// The exclusive end of the committed peer log, even when the shadow's
    /// superblock has yet to record the manifest's floor.
    #[must_use]
    pub fn peer_manifest_end(&self) -> Option<u64> {
        self.machine::<PeerManifests>(PEER_MANIFEST_MACHINE)?
            .applied_end()
    }

    /// See [`PeerManifests::rewound_end`].
    #[must_use]
    pub fn peer_rewound_end(&self) -> Option<u64> {
        self.machine::<PeerManifests>(PEER_MANIFEST_MACHINE)?
            .rewound_end()
    }

    /// The exclusive end of the offsets that the consumers of a shadow
    /// partition can have committed: [`Self::peer_manifest_end`], or the end
    /// before a rewind that lowered it, see [`PeerManifests::rewound_end`].
    #[must_use]
    pub fn peer_offset_space_end(&self) -> Option<u64> {
        self.machine::<PeerManifests>(PEER_MANIFEST_MACHINE)?
            .offset_space_end()
    }
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// The last peer manifest this partition committed, `None` before the
    /// first one and on a partition of this cluster's own topics.
    #[must_use]
    pub fn committed_peer_manifest(&self) -> Option<&PartitionManifest> {
        self.state_machine::<PeerManifests>(PEER_MANIFEST_MACHINE)
            .and_then(PeerManifests::applied)
    }

    /// What the commands of [`Self::peer_manifest_requests`] and
    /// [`Self::peer_rewind_requests`] for `fetched` commit, when that is not
    /// `fetched` itself: while the committed trim point is above the one of
    /// `fetched`, `fetched` without the segments that end at or below it.
    /// The trim point of a partition never goes down, so the segments that
    /// the retired writer of an origin recovery trimmed do not come back
    /// from its successor's manifest. `None` when the commands commit
    /// `fetched`.
    #[must_use]
    pub fn peer_manifest_trimmed_as_committed(
        &self,
        fetched: &PartitionManifest,
    ) -> Option<PartitionManifest> {
        trimmed_as_committed(self.committed_peer_manifest(), fetched)
    }

    /// A transfer or a fetched manifest must preserve both the visible log
    /// and any newer segments committed while the floor waits for a sync.
    pub(crate) fn check_peer_manifest_progress(
        &self,
        fetched: &PartitionManifest,
    ) -> Result<(), PeerManifestRefusal> {
        let peer = self.peer_log().ok_or(PeerManifestRefusal::NotFollowing)?;
        peer.check(fetched)?;
        if let Some(committed) = self.committed_peer_manifest()
            && !keeps_committed_prefix(committed, fetched)
        {
            PeerLog::of_manifest(committed.prefix, Some(committed)).check(fetched)?;
        }
        Ok(())
    }

    /// The requests that commit `fetched`, for the primary's `on_request`,
    /// numbered from `first_request`. Empty when the committed manifest
    /// lists the same as `fetched`, whatever it says of the time it was
    /// published. While the committed trim point is above the one of
    /// `fetched`, they commit `fetched` trimmed up to it instead, see
    /// [`Self::peer_manifest_trimmed_as_committed`].
    ///
    /// # Errors
    /// See [`PeerManifestCommitError`]. The peer log refuses `fetched`, or it
    /// cannot be split into commands.
    pub fn peer_manifest_requests(
        &self,
        fetched: &PartitionManifest,
        first_request: u64,
    ) -> Result<Vec<Message<RoutedRequestHeader>>, PeerManifestCommitError> {
        let committed = self.committed_peer_manifest();
        let trimmed = trimmed_as_committed(committed, fetched);
        let target = trimmed.as_ref().unwrap_or(fetched);
        if self.peer_log().is_some()
            && committed.is_some_and(|committed| lists_the_same(committed, target))
        {
            return Ok(Vec::new());
        }
        self.check_peer_manifest_progress(target)?;
        deltas(committed, target)?
            .iter()
            .zip(first_request..)
            .map(|(delta, request)| {
                self.command_request(FOLLOW_PEER_MANIFEST, &delta.encode(), request)
                    .map_err(PeerManifestCommitError::from)
            })
            .collect()
    }

    /// The requests that drop the segments of the committed manifest that
    /// end at or past `keep_below`, and then commit `fetched` when the
    /// rewound log takes it, numbered from `first_request`. When the kept
    /// segments do not take `fetched`, as after the retired writer merged
    /// some of them, the rewind drops every segment from the first one that
    /// `fetched` lists otherwise. The rewind keeps the committed trim point,
    /// and while it is above the one of `fetched`, the requests commit
    /// `fetched` trimmed up to it, see
    /// [`Self::peer_manifest_trimmed_as_committed`]. A segment that the
    /// successor merged across that trim point keeps the rewound log from
    /// taking it, and the rewind then drops every segment from the first one
    /// that the successor lists otherwise once it trims that segment, so the
    /// log takes the successor's manifests from that trim on. `None` when
    /// the rewind would drop no segment, and when `fetched` names no writer
    /// or the one of the committed manifest, whose rewind the machine
    /// refuses.
    ///
    /// The caller passes a `keep_below` only for a committed manifest of a
    /// writer that an origin recovery retired, and a `fetched` of its
    /// successor: the published end of the recovery record, up to which the
    /// successor took the retired writer's segments as they were. What the
    /// retired writer listed past it are segments the successor does not
    /// hold, at offsets where it can hold other messages.
    ///
    /// # Errors
    /// [`PeerManifestRefusal::NotFollowing`] on a partition that follows no
    /// peer, and a rewind that does not encode to a command.
    pub fn peer_rewind_requests(
        &self,
        fetched: &PartitionManifest,
        keep_below: u64,
        first_request: u64,
    ) -> Result<Option<PeerRewind>, PeerManifestCommitError> {
        let _: &PeerLog = self.peer_log().ok_or(PeerManifestRefusal::NotFollowing)?;
        let Some(committed) = self.committed_peer_manifest() else {
            return Ok(None);
        };
        let writer = fetched.writer.cluster_uid;
        if writer == 0 || writer == committed.writer.cluster_uid {
            return Ok(None);
        }
        let trimmed = trimmed_as_committed(Some(committed), fetched);
        let target = trimmed.as_ref().unwrap_or(fetched);
        let Some((rewind, rewound)) = rewind_toward(committed, target, keep_below) else {
            return Ok(None);
        };
        let mut requests =
            vec![self.command_request(FOLLOW_PEER_MANIFEST, &rewind.encode(), first_request)?];
        let follows = if lists_the_same(&rewound, target) {
            Ok(Vec::new())
        } else {
            PeerLog::of_manifest(rewound.prefix, Some(&rewound))
                .check(target)
                .map_err(PeerManifestCommitError::from)
                .and_then(|()| deltas(Some(&rewound), target))
        };
        let refused = match follows {
            Ok(steps) => {
                for (delta, request) in steps.iter().zip(first_request + 1..) {
                    requests.push(self.command_request(
                        FOLLOW_PEER_MANIFEST,
                        &delta.encode(),
                        request,
                    )?);
                }
                None
            }
            Err(error) => Some(error),
        };
        Ok(Some(PeerRewind {
            requests,
            dropped: committed.segments.len() - rewound.segments.len(),
            refused,
        }))
    }

    /// What the retention of its topic leaves of the manifest that this
    /// partition committed, once the origin it follows retired and no newer
    /// manifest comes: the committed manifest without its leading segments
    /// that expired, or that push the bytes of those before the last one
    /// past `max_bytes`, held at the consumer barrier. The last segment
    /// stays. The primary commits it as one more manifest, so every replica
    /// drops the same segments, and nothing reaches the origin's store.
    ///
    /// `None` when retention removes nothing, on a partition that follows no
    /// peer, and on every replica but a primary that applied the view it
    /// started.
    #[must_use]
    pub fn retired_peer_retention(
        &self,
        now: IggyTimestamp,
        message_expiry: IggyExpiry,
        max_bytes: Option<u64>,
    ) -> Option<PartitionManifest> {
        if self.peer_log().is_none() || !self.state_machines_current() {
            return None;
        }
        let committed = self.committed_peer_manifest()?;
        let trim_point = retention_end(
            &committed.segments,
            now,
            message_expiry,
            max_bytes,
            self.min_committed_offset().map(|(barrier, _, _)| barrier),
        )?;
        if committed
            .trim_point
            .is_some_and(|applied| applied >= trim_point)
        {
            return None;
        }
        let mut trimmed = committed.clone();
        trimmed
            .segments
            .retain(|segment| segment.end_offset > trim_point);
        trimmed.trim_point = Some(trim_point);
        Some(trimmed)
    }

    /// What the copy that this cluster keeps of the peer's segments holds:
    /// `source`, a peer manifest that this partition's primary read and
    /// proposes, or else the manifest this partition committed. The copy
    /// drops a segment only when a peer manifest trims it, never by the
    /// retention of its topic here: the shadow lists the segment until it
    /// commits that trim, and a poll of it must find it in the copy.
    ///
    /// `None` on a partition that follows no peer, before it committed a
    /// manifest, and on every replica but a primary that applied the view it
    /// started.
    #[must_use]
    pub fn peer_copy_wanted<'a>(
        &'a self,
        source: Option<&'a PartitionManifest>,
    ) -> Option<&'a PartitionManifest> {
        if self.peer_log().is_none() || !self.state_machines_current() {
            return None;
        }
        source.or_else(|| self.committed_peer_manifest())
    }

    /// Bring the peer log to the committed manifest. Every replica runs it
    /// after the manifest changes, and a partition that starts to follow its
    /// peer runs it once. The peer log checked the manifest as the machine
    /// did, so it takes it, but for a committed rewind, which drops segments
    /// from its end. The superblock records the manifest's floor first, see
    /// [`Self::peer_manifest_ready`], and a rewind lowers it first, see
    /// [`Self::peer_rewind_ready`], also once a restart lost the log that the
    /// rewind dropped segments of, see [`Self::frontier_awaits_peer_rewind`].
    pub(crate) fn follow_committed_peer_manifest(&mut self) {
        let Some(manifest) = self.committed_peer_manifest() else {
            return;
        };
        let Some(peer) = self.peer_log() else {
            return;
        };
        let ready =
            if peer.is_rewound_to(manifest) || self.frontier_awaits_peer_rewind(manifest.floor) {
                self.peer_rewind_ready(manifest.floor)
            } else {
                self.peer_manifest_ready(manifest.floor)
            };
        if !ready {
            return;
        }
        let manifest = manifest.clone();
        let applied = self.apply_peer_manifest(&manifest).or_else(|refusal| {
            let rebased = self.rebase_peer_log(&manifest);
            if let Ok(rebased) = &rebased {
                tracing::warn!(
                    namespace_raw = self.namespace().inner(),
                    %refusal,
                    dropped = rebased.dropped,
                    floor = ?manifest.floor,
                    "the committed peer manifest drops segments from the end of the shadow \
                     partition's log, as the rewind to the successor of an origin recovery does; \
                     polls of those offsets read what the successor lists from here on"
                );
            }
            rebased
        });
        match applied {
            Ok(applied) => self
                .retired_peer_indexes
                .extend_from_slice(applied.retired_indexes()),
            Err(refusal) => tracing::error!(
                namespace_raw = self.namespace().inner(),
                %refusal,
                "the peer log refused a committed peer manifest"
            ),
        }
    }

    /// [`Self::follow_committed_peer_manifest`] once the converge after a
    /// failed state transfer install retired every segment of the log, the
    /// remote ones of the peer log among them: the peer log lists the
    /// committed manifest from its first segment on, whatever it listed
    /// before the install.
    pub(crate) fn follow_installed_peer_manifest(&mut self) {
        self.forget_peer_segments();
        self.follow_committed_peer_manifest();
    }

    /// Whether a state transfer at `commit_op` that carries `machines` and
    /// ends at `next_offset`, below `local_next_offset`, this replica's own
    /// frontier, shows a rewind that this replica missed, so its install may
    /// take the lower frontier. It does when the partition follows a peer,
    /// the transfer is newer than what this replica's machines applied, its
    /// machine records an end before the rewind that reaches
    /// `local_next_offset`, and the peer manifest it carries is of the
    /// incarnation the partition follows, trims no less than the one this
    /// replica committed, and ends where `next_offset` says. A shadow
    /// partition's frontier is the floor of its committed peer manifest, and
    /// a committed peer manifest ends below an earlier one of its
    /// incarnation only after a rewind, see [`PeerManifests`]. A cold
    /// shadow that has not replayed its manifests yet applied nothing, so
    /// only the recorded end tells a rewind from a stale transfer.
    pub(crate) fn proves_peer_rewind(
        &self,
        machines: Option<&StateMachineSnapshot>,
        commit_op: u64,
        next_offset: u64,
        local_next_offset: u64,
    ) -> bool {
        let Some(peer) = self.peer_log() else {
            return false;
        };
        if commit_op <= self.state_machines.applied_op() {
            return false;
        }
        let Some(machine) = machines.and_then(PeerManifests::of_snapshot) else {
            return false;
        };
        if machine
            .rewound_end
            .is_none_or(|rewound| rewound < local_next_offset)
        {
            return false;
        }
        let Some(transferred) = machine.applied else {
            return false;
        };
        transferred.prefix == peer.prefix()
            && transferred.floor.map_or(0, |floor| floor.saturating_add(1)) == next_offset
            && self
                .committed_peer_manifest()
                .is_none_or(|committed| transferred.trim_point >= committed.trim_point)
    }
}

/// Appends keep every committed segment as it was. Only a trim, merge or
/// contradiction needs the full progression check against a second peer log.
fn keeps_committed_prefix(committed: &PartitionManifest, fetched: &PartitionManifest) -> bool {
    fetched.prefix == committed.prefix
        && fetched.trim_point == committed.trim_point
        && fetched.segments_keyed_by_both_offsets == committed.segments_keyed_by_both_offsets
        && fetched.segments.starts_with(&committed.segments)
}

/// Whether two manifests list the same, apart from when they were published
/// and whether the origin may hold whole batches past them.
fn lists_the_same(left: &PartitionManifest, right: &PartitionManifest) -> bool {
    left.floor == right.floor
        && left.segments.len() == right.segments.len()
        && keeps_committed_prefix(left, right)
}
