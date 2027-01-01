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

//! The positions of the consumers of a partition of a geo topic or a shadow
//! topic, as every datacenter that reads the partition's log sees them.
//!
//! A position belongs to a [`PositionHolder`]: a consumer group, the
//! external offsets of a consumer group, which the Kafka gateway keeps for a
//! Kafka group, or a plain consumer. It is a [`GeoPosition`]: a reset counter
//! and a value. Of two positions the higher one wins, the reset first. This
//! cluster folds what its consumers commit into the machine with
//! [`NOTE_GEO_POSITIONS`], and takes the positions that other datacenters
//! publish with [`ADOPT_GEO_POSITIONS`]. Both commit through the partition's
//! consensus, so every replica holds the same positions, and a restart or a
//! new primary keeps them.
//!
//! A group is known across datacenters by its name: group ids belong to one
//! cluster, and a deleted group's id is never reused. A plain consumer is
//! known by its id, which its client picks. An entry binds to the local
//! reader of its holder, and records the offset that reader had committed
//! when the machine last looked, its base. While the reader's offset is still
//! its base, the reader reads from the entry's position, see
//! [`IggyPartition::geo_group_offset`]. Once the reader stores another
//! offset, it reads from its own until the next fold:
//!
//! - an offset below the entry's value is a move backwards: the fold adds one
//!   to the reset, so the move wins over the higher offsets that other
//!   datacenters still hold;
//! - any other offset becomes the value at the same reset.
//!
//! An entry whose group was deleted becomes a tombstone, one reset higher, so
//! a position that another datacenter still holds does not come back. A
//! plain consumer is never deleted, only its offset.
//!
//! The machine holds [`GEO_POSITIONS_PER_KIND_MAX`] holders of each kind and
//! refuses a new one beyond that. Before it is full, the primary drops the
//! entries that only remember an ended position, see [`GeoNote::Forget`],
//! once no datacenter publishes an older position of their holders. When a
//! dropped holder returns while another datacenter still remembers the end,
//! the primary first takes that reset, see [`IggyPartition::geo_returns`].

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap};

use iggy_binary_protocol::{Operation, RoutedRequestHeader};
use iggy_common::{ConsumerGroupId, ConsumerKind};
use iggy_object_store::{
    FORGOTTEN_PER_KIND_MAX, GeoPosition, MAX_GROUP_NAME_LEN, POSITIONS_PER_KIND_MAX,
    POSITIONS_PER_PARTITION_MAX, PositionHolder, PositionValue,
};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::Message;
use std::sync::atomic::Ordering;

use crate::IggyPartition;
use crate::state_machine::{
    Applied, COMMAND_BYTES_MAX, CommandEncodeError, CommandKind, MACHINE_COMMAND_HEADER_SIZE,
    MachineCommand, MachineId, MachineRestoreError, PartitionStateMachine,
};

/// The machine's id in snapshots, stable within a storage format.
pub const GEO_POSITIONS_MACHINE: MachineId = MachineId(4);

/// Fold what local readers committed. See [`GeoNote`].
pub const NOTE_GEO_POSITIONS: CommandKind = CommandKind(8);

/// Take positions that other datacenters published.
pub const ADOPT_GEO_POSITIONS: CommandKind = CommandKind(9);

/// The most holders one partition holds positions for.
pub const GEO_POSITIONS_MAX: usize = POSITIONS_PER_PARTITION_MAX;

/// The most holders of one kind one partition holds positions for.
///
/// It is as many as `[partition] consumer_offsets_max` takes offsets of a
/// kind by default. So the plain consumers of a partition leave room for its
/// groups.
pub const GEO_POSITIONS_PER_KIND_MAX: usize = POSITIONS_PER_KIND_MAX;

/// The holders of one kind from which on the primary makes room for new
/// ones, see [`GeoNote::Forget`].
///
/// The gap to [`GEO_POSITIONS_PER_KIND_MAX`] takes the new holders of the
/// rounds until the drops commit.
pub const GEO_POSITIONS_CROWDED: usize = GEO_POSITIONS_PER_KIND_MAX - 64;

/// The most recently forgotten holders of one kind that one partition retains
/// and publishes so peers can still confirm drops after this side forgets first.
pub const GEO_POSITIONS_FORGOTTEN_PER_KIND_MAX: usize = FORGOTTEN_PER_KIND_MAX;

const SNAPSHOT_VERSION: u8 = 2;
const SNAPSHOT_VERSION_FORGOTTEN: u8 = 3;
const KIND_DELETED: u8 = 0;
const KIND_UNSET: u8 = 1;
const KIND_OFFSET: u8 = 2;
const HOLDER_GROUP: u8 = 0;
const HOLDER_EXTERNAL_GROUP: u8 = 1;
const HOLDER_CONSUMER: u8 = 2;
const HAS_GROUP: u8 = 1;
const HAS_OFFSET: u8 = 1 << 1;
const FORGET: u8 = 1 << 2;
/// Bit 15 of the leading row count marks revision 28 journal payloads so
/// unflagged legacy entries replay under their original eviction and merge
/// rules.
const VERSIONED_PAYLOAD: u16 = 1 << 15;
const RETURNING_HOLDERS: u16 = 1 << 14;
const ADOPTION_COUNT: u16 = RETURNING_HOLDERS - 1;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Adoption {
    Legacy,
    Peer,
    Returning,
}

/// A holder's byte, a name's length byte and its longest bytes, then the
/// widest fields of a note or an adoption.
const ROW_BYTES_MAX: usize = 1 + 1 + MAX_GROUP_NAME_LEN + 1 + 8 + 8 + 4;
const COUNT_BYTES: usize = size_of::<u16>();
const PAYLOAD_BYTES_MAX: usize = COMMAND_BYTES_MAX - MACHINE_COMMAND_HEADER_SIZE;

/// One holder's position, the local reader it is bound to, and the offset
/// that reader had committed when the machine last looked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GeoEntry {
    /// The holder's position, as the machine last folded or adopted it.
    pub position: GeoPosition,
    /// The id of the local reader of the entry's holder: the group of its
    /// name, or the plain consumer of its id.
    pub bound: Option<u32>,
    /// The offset the bound reader had committed at the last fold or bind.
    pub base: Option<u64>,
}

/// What the primary saw of one holder in this cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GeoNote {
    /// No local group has the holder's name.
    Gone,
    /// The local reader `id` is the holder's, and committed `committed`.
    Local {
        /// The id of the holder's local reader.
        id: u32,
        /// The offset the reader committed, `None` before its first commit.
        committed: Option<u64>,
    },
    /// The holder's entry only remembers that its position ended, and the
    /// machine needs the room.
    Forget {
        /// The position the primary saw. Another one keeps the entry.
        position: GeoPosition,
    },
}

/// What a partition takes of a peer's positions, see
/// [`IggyPartition::geo_adoptions`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GeoAdoptions {
    /// The positions to commit.
    pub rows: Vec<(PositionHolder, GeoPosition)>,
    /// Whether another higher position must wait: its reader's offset is not
    /// folded, or an adoption of it is in flight.
    pub held_back: bool,
}

/// What a peer's positions say about a crowded machine, see
/// [`IggyPartition::geo_peer_view`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GeoPeerView {
    /// The entries here whose holders have no older position at the peer,
    /// with the entry's position.
    pub confirmed: BTreeMap<PositionHolder, GeoPosition>,
    /// The ended positions that the peer remembers of holders without an
    /// entry here, or with one that may leave.
    pub ended: BTreeMap<PositionHolder, GeoPosition>,
}

/// A local consumer group of the partition's topic, as committed metadata
/// names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalGroup {
    /// The group's id, which only this cluster uses.
    pub group_id: u32,
    /// The group's name, which names it in every cluster.
    pub name: String,
    /// Whether the group has members in this cluster. Their reads and
    /// commits make its position here, so a peer's does not move it.
    pub consuming: bool,
}

/// One recently forgotten holder, kept in bounded FIFO order per kind so
/// peers still holding the dead entry can confirm and drop it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ForgottenEntry {
    position: GeoPosition,
    seq: u64,
}

/// The positions of the consumers of one partition.
#[derive(Debug, Default)]
pub struct GeoPositions {
    entries: BTreeMap<PositionHolder, GeoEntry>,
    /// The holder of the entry bound to each local reader, by the kind of
    /// its offsets and its id.
    bound: HashMap<(ConsumerKind, u32), PositionHolder>,
    bound_counts: [Cell<Option<(u64, usize)>>; ConsumerKind::COUNT],
    /// Entry counts per [`ConsumerKind`], kept in step with `entries` so
    /// capacity checks avoid scanning every key.
    counts: [usize; ConsumerKind::COUNT],
    /// Bounded records of recently forgotten dead entries, published alongside
    /// active entries so whichever datacenter forgets first still confirms the
    /// drop at the other.
    forgotten: BTreeMap<PositionHolder, ForgottenEntry>,
    forgotten_order: [BTreeMap<u64, PositionHolder>; ConsumerKind::COUNT],
    /// Monotonic sequence number for deterministic FIFO eviction per kind.
    next_forgotten_seq: u64,
    /// Monotonic epoch incremented only when a reset advances or an entry is
    /// forgotten, so backups skip cloning followed tables on forward advances.
    refresh_epoch: u64,
}

impl GeoEntry {
    /// Whether the entry of `holder` only remembers that its position ended:
    /// no group of the name is here, or its reader deleted its offset and
    /// stores a new one as any new reader does.
    fn is_dead(&self, holder: &PositionHolder) -> bool {
        self.base.is_none()
            && has_ended(holder, self.position)
            && (self.bound.is_none() || self.position.value == PositionValue::Unset)
    }
}

impl GeoPositions {
    /// Every holder's entry, by holder.
    #[must_use]
    pub const fn entries(&self) -> &BTreeMap<PositionHolder, GeoEntry> {
        &self.entries
    }

    /// Recently forgotten ended positions retained for cross-datacenter
    /// confirmation, by holder.
    #[must_use]
    pub fn forgotten_positions(&self) -> BTreeMap<PositionHolder, GeoPosition> {
        self.forgotten
            .iter()
            .map(|(holder, entry)| (holder.clone(), entry.position))
            .collect()
    }

    /// Whether the machine holds any recently forgotten confirmation records.
    #[must_use]
    pub const fn has_forgotten(&self) -> bool {
        !self.forgotten.is_empty()
    }

    /// Monotonic counter incremented when any holder's reset advances or an
    /// entry is forgotten.
    #[must_use]
    pub const fn refresh_epoch(&self) -> u64 {
        self.refresh_epoch
    }

    /// The entry of `holder`, `None` when the machine holds none.
    #[must_use]
    pub fn get(&self, holder: &PositionHolder) -> Option<&GeoEntry> {
        self.entries.get(holder)
    }

    /// The entry bound to the local reader `id` whose offsets are of `kind`.
    #[must_use]
    pub fn bound_to(&self, kind: ConsumerKind, id: u32) -> Option<(&PositionHolder, &GeoEntry)> {
        let holder = self.bound.get(&(kind, id))?;
        self.entries.get(holder).map(|entry| (holder, entry))
    }

    /// Fold what the primary saw of `holder`.
    pub fn note(&mut self, holder: &PositionHolder, note: GeoNote) -> bool {
        match note {
            GeoNote::Gone => {
                let Some(entry) = self.entries.get_mut(holder) else {
                    return false;
                };
                let Some(id) = entry.bound.take() else {
                    return false;
                };
                let before_reset = entry.position.reset;
                entry.position = tombstone_after(entry.position);
                if entry.position.reset > before_reset {
                    self.refresh_epoch = self.refresh_epoch.saturating_add(1);
                }
                entry.base = None;
                self.unbind(offset_kind(holder), id);
                true
            }
            GeoNote::Local { id, committed } => self.note_local(holder, id, committed),
            GeoNote::Forget { position } => self.forget(holder, position),
        }
    }

    fn forget(&mut self, holder: &PositionHolder, position: GeoPosition) -> bool {
        let Some(bound) = self
            .entries
            .get(holder)
            .filter(|entry| entry.position == position && entry.is_dead(holder))
            .map(|entry| entry.bound)
        else {
            return false;
        };
        let _: Option<GeoEntry> = self.entries.remove(holder);
        if let Some(id) = bound {
            self.unbind(offset_kind(holder), id);
        }
        let index = offset_kind(holder).index();
        self.counts[index] = self.counts[index].saturating_sub(1);
        self.record_forgotten(holder, position);
        self.refresh_epoch = self.refresh_epoch.saturating_add(1);
        true
    }

    fn record_forgotten(&mut self, holder: &PositionHolder, position: GeoPosition) {
        let order = &mut self.forgotten_order[offset_kind(holder).index()];
        if order.len() == GEO_POSITIONS_FORGOTTEN_PER_KIND_MAX
            && let Some((_, oldest)) = order.pop_first()
        {
            let _: Option<ForgottenEntry> = self.forgotten.remove(&oldest);
        }
        let seq = self.next_forgotten_seq;
        self.next_forgotten_seq = self.next_forgotten_seq.saturating_add(1);
        let _: Option<PositionHolder> = order.insert(seq, holder.clone());
        let _: Option<ForgottenEntry> = self
            .forgotten
            .insert(holder.clone(), ForgottenEntry { position, seq });
    }

    fn can_echo(&self, holder: &PositionHolder) -> bool {
        self.forgotten_order[offset_kind(holder).index()].len()
            < GEO_POSITIONS_FORGOTTEN_PER_KIND_MAX
            || self.forgotten.contains_key(holder)
    }

    fn take_forgotten(&mut self, holder: &PositionHolder) -> Option<GeoPosition> {
        let removed = self.forgotten.remove(holder)?;
        let _: Option<PositionHolder> =
            self.forgotten_order[offset_kind(holder).index()].remove(&removed.seq);
        if self.forgotten.is_empty() {
            self.next_forgotten_seq = 0;
        }
        Some(removed.position)
    }

    /// Clear `base` when a fresh local store commits the exact offset that
    /// `base` already records while `position` holds another value (such as
    /// `Unset` after a remote delete or a higher peer offset).
    pub fn invalidate_stale_base(&mut self, kind: ConsumerKind, id: u32, offset: u64) -> bool {
        let Some(holder) = self.bound.get(&(kind, id)) else {
            return false;
        };
        let Some(entry) = self.entries.get_mut(holder) else {
            return false;
        };
        if entry.base == Some(offset) && entry.position.value != PositionValue::Offset(offset) {
            entry.base = None;
            return true;
        }
        false
    }

    /// Reset the position of the local reader `id` of `kind` when a committed
    /// `DeleteConsumerOffset` clears its offset: either an offset taken from
    /// another datacenter without a local commit, or a local offset whose
    /// store and delete both landed before a fold.
    pub fn delete_offset(&mut self, kind: ConsumerKind, id: u32) -> bool {
        let holder = match self.bound.get(&(kind, id)).cloned() {
            Some(holder) => holder,
            None if kind == ConsumerKind::Consumer => PositionHolder::Consumer(id),
            None => return false,
        };
        let Some(entry) = self.entries.get_mut(&holder) else {
            return false;
        };
        if !matches!(entry.position.value, PositionValue::Offset(_)) && entry.base.is_none() {
            return false;
        }
        if matches!(entry.position.value, PositionValue::Offset(_)) {
            entry.position = GeoPosition {
                reset: entry.position.reset.saturating_add(1),
                value: PositionValue::Unset,
            };
            self.refresh_epoch = self.refresh_epoch.saturating_add(1);
        }
        entry.bound = Some(id);
        entry.base = None;
        self.bind(kind, id, holder);
        true
    }

    fn note_local(&mut self, holder: &PositionHolder, id: u32, committed: Option<u64>) -> bool {
        let local = PositionValue::of_offset(committed);
        let kind = offset_kind(holder);
        if self.refuses(holder) {
            return false;
        }
        if let Some(other) = self.bound.get(&(kind, id)).filter(|other| *other != holder) {
            // Group ids are never reused, so the id cannot name two groups.
            let other = other.clone();
            if let Some(entry) = self.entries.get_mut(&other) {
                entry.bound = None;
                entry.base = None;
            }
        }
        let forgotten = (!self.entries.contains_key(holder))
            .then(|| self.take_forgotten(holder))
            .flatten();
        let mut reset_advanced = false;
        let entry = self.entries.entry(holder.clone()).or_insert_with(|| {
            self.counts[kind.index()] += 1;
            let reset = forgotten.map_or(0, |prior| prior.reset);
            if reset > 0 {
                reset_advanced = true;
            }
            GeoEntry {
                position: GeoPosition {
                    reset,
                    value: local,
                },
                bound: None,
                base: committed,
            }
        });
        match entry.bound {
            Some(bound) if bound == id => {
                if entry.base == committed {
                    return false;
                }
                entry.position = if local < entry.position.value {
                    reset_advanced = true;
                    GeoPosition {
                        reset: entry.position.reset.saturating_add(1),
                        value: local,
                    }
                } else {
                    GeoPosition {
                        reset: entry.position.reset,
                        value: local,
                    }
                };
            }
            Some(old) => {
                // The group of the name was deleted and created again.
                self.bound_counts[kind.index()].set(None);
                let _: Option<PositionHolder> = self.bound.remove(&(kind, old));
                let before = entry.position.reset;
                entry.position = tombstone_after(entry.position);
                if entry.position.reset > before {
                    reset_advanced = true;
                }
                entry.position.value = entry.position.value.max(local);
            }
            None => {
                // The reader never saw the entry's position, so a lower
                // offset of its own is no move backwards. A higher one does
                // not undo a move backwards of another datacenter.
                if entry.position.reset == 0 || entry.position.value == PositionValue::Deleted {
                    entry.position.value = entry.position.value.max(local);
                }
            }
        }
        if reset_advanced {
            self.refresh_epoch = self.refresh_epoch.saturating_add(1);
        }
        entry.bound = Some(id);
        entry.base = committed;
        self.bind(kind, id, holder.clone());
        true
    }

    fn note_legacy(&mut self, holder: &PositionHolder, note: GeoNote) -> bool {
        match note {
            GeoNote::Gone => self.note(holder, GeoNote::Gone),
            GeoNote::Local { id, committed } => self.note_local_legacy(holder, id, committed),
            GeoNote::Forget { .. } => false,
        }
    }

    fn note_local_legacy(
        &mut self,
        holder: &PositionHolder,
        id: u32,
        committed: Option<u64>,
    ) -> bool {
        let local = PositionValue::of_offset(committed);
        let kind = offset_kind(holder);
        if !self.entries.contains_key(holder) && !self.make_room_legacy(kind) {
            return false;
        }
        if let Some(other) = self.bound.get(&(kind, id)).filter(|other| *other != holder) {
            let other = other.clone();
            if let Some(entry) = self.entries.get_mut(&other) {
                entry.bound = None;
                entry.base = None;
            }
        }
        let mut reset_advanced = false;
        let entry = self.entries.entry(holder.clone()).or_insert_with(|| {
            self.counts[kind.index()] += 1;
            GeoEntry {
                position: GeoPosition {
                    reset: 0,
                    value: local,
                },
                bound: None,
                base: committed,
            }
        });
        match entry.bound {
            Some(bound) if bound == id => {
                if entry.base == committed {
                    return false;
                }
                entry.position = if local < entry.position.value {
                    reset_advanced = true;
                    GeoPosition {
                        reset: entry.position.reset.saturating_add(1),
                        value: local,
                    }
                } else {
                    GeoPosition {
                        reset: entry.position.reset,
                        value: local,
                    }
                };
            }
            Some(old) => {
                self.bound_counts[kind.index()].set(None);
                let _: Option<PositionHolder> = self.bound.remove(&(kind, old));
                let before = entry.position.reset;
                entry.position = tombstone_after(entry.position);
                if entry.position.reset > before {
                    reset_advanced = true;
                }
                entry.position.value = entry.position.value.max(local);
            }
            None => {
                entry.position.value = entry.position.value.max(local);
            }
        }
        if reset_advanced {
            self.refresh_epoch = self.refresh_epoch.saturating_add(1);
        }
        entry.bound = Some(id);
        entry.base = committed;
        self.bind(kind, id, holder.clone());
        true
    }

    fn adopt_legacy(&mut self, holder: &PositionHolder, position: GeoPosition) -> bool {
        if let Some(entry) = self.entries.get_mut(holder) {
            if position <= entry.position {
                return false;
            }
            if position.reset > entry.position.reset {
                self.refresh_epoch = self.refresh_epoch.saturating_add(1);
            }
            entry.position = position;
            return true;
        }
        let kind = offset_kind(holder);
        if !self.make_room_legacy(kind) {
            return false;
        }
        if position.reset > 0 {
            self.refresh_epoch = self.refresh_epoch.saturating_add(1);
        }
        let _: Option<GeoEntry> = self.entries.insert(
            holder.clone(),
            GeoEntry {
                position,
                bound: None,
                base: None,
            },
        );
        self.counts[kind.index()] += 1;
        true
    }

    /// Original pre-revision-28 capacity rule for replaying unversioned
    /// journal entries: drop the first unbound `Deleted` tombstone of `kind`
    /// when full.
    fn make_room_legacy(&mut self, kind: ConsumerKind) -> bool {
        if self.count(kind) < GEO_POSITIONS_PER_KIND_MAX {
            return true;
        }
        let Some(dropped) = self
            .entries
            .iter()
            .find(|(holder, entry)| {
                offset_kind(holder) == kind
                    && entry.bound.is_none()
                    && entry.position.value == PositionValue::Deleted
            })
            .map(|(holder, _)| holder.clone())
        else {
            return false;
        };
        let _: Option<GeoEntry> = self.entries.remove(&dropped);
        self.counts[kind.index()] = self.counts[kind.index()].saturating_sub(1);
        self.refresh_epoch = self.refresh_epoch.saturating_add(1);
        true
    }

    /// A machine that holds `positions`, none of them bound to a local reader.
    #[must_use]
    pub(crate) fn unbound(positions: &BTreeMap<PositionHolder, GeoPosition>) -> Self {
        let mut machine = Self::default();
        for (holder, &position) in positions {
            machine.counts[offset_kind(holder).index()] += 1;
            let _: Option<GeoEntry> = machine.entries.insert(
                holder.clone(),
                GeoEntry {
                    position,
                    bound: None,
                    base: None,
                },
            );
        }
        machine
    }

    /// Take `position` for `holder` when it is higher than the entry's.
    pub fn adopt(&mut self, holder: &PositionHolder, position: GeoPosition) -> bool {
        self.apply_adoption(holder, position, Adoption::Peer)
    }

    fn apply_adoption(
        &mut self,
        holder: &PositionHolder,
        position: GeoPosition,
        source: Adoption,
    ) -> bool {
        if source == Adoption::Legacy {
            return self.adopt_legacy(holder, position);
        }
        if let Some(entry) = self.entries.get_mut(holder) {
            if position <= entry.position {
                return false;
            }
            if position.reset > entry.position.reset {
                self.refresh_epoch = self.refresh_epoch.saturating_add(1);
            }
            entry.position = position;
            return true;
        }
        if self
            .forgotten
            .get(holder)
            .is_some_and(|forgotten| position <= forgotten.position)
        {
            return false;
        }
        let kind = offset_kind(holder);
        if source == Adoption::Peer
            && self.count(kind) >= GEO_POSITIONS_CROWDED
            && has_ended(holder, position)
        {
            if !self.can_echo(holder) {
                return false;
            }
            let _: Option<GeoPosition> = self.take_forgotten(holder);
            self.record_forgotten(holder, position);
            self.refresh_epoch = self.refresh_epoch.saturating_add(1);
            return true;
        }
        if self.refuses(holder) {
            return false;
        }
        let _: Option<GeoPosition> = self.take_forgotten(holder);
        if position.reset > 0 {
            self.refresh_epoch = self.refresh_epoch.saturating_add(1);
        }
        let _: Option<GeoEntry> = self.entries.insert(
            holder.clone(),
            GeoEntry {
                position,
                bound: None,
                base: None,
            },
        );
        self.counts[kind.index()] += 1;
        true
    }

    /// Whether `holder` gets no entry: it has none, and the machine holds the
    /// most of its kind.
    ///
    /// No other entry leaves for it here. A peer may still publish the old
    /// position that a dropped entry keeps out, and only the primary knows
    /// what the peers publish.
    #[must_use]
    pub fn refuses(&self, holder: &PositionHolder) -> bool {
        self.count(offset_kind(holder)) >= GEO_POSITIONS_PER_KIND_MAX
            && !self.entries.contains_key(holder)
    }

    /// The kinds with [`GEO_POSITIONS_PER_KIND_MAX`] holders.
    #[must_use]
    pub fn full_kinds(&self) -> Vec<ConsumerKind> {
        self.kinds_from(GEO_POSITIONS_PER_KIND_MAX)
    }

    /// The kinds with [`GEO_POSITIONS_CROWDED`] holders or more.
    #[must_use]
    pub fn crowded_kinds(&self) -> Vec<ConsumerKind> {
        self.kinds_from(GEO_POSITIONS_CROWDED)
    }

    fn kinds_from(&self, count: usize) -> Vec<ConsumerKind> {
        ConsumerKind::ALL
            .into_iter()
            .filter(|kind| self.count(*kind) >= count)
            .collect()
    }

    /// Number of holders of `kind` currently in the machine.
    #[must_use]
    pub const fn count(&self, kind: ConsumerKind) -> usize {
        self.counts[kind.index()]
    }

    /// The offset that the local reader `id` of `kind`, whose stored offset
    /// is `stored`, reads from. `None` when its own offset applies.
    #[must_use]
    pub fn read_offset(
        &self,
        kind: ConsumerKind,
        id: u32,
        stored: Option<u64>,
    ) -> Option<Option<u64>> {
        let (_, entry) = self.bound_to(kind, id)?;
        if entry.base != stored {
            return None;
        }
        match entry.position.value {
            PositionValue::Offset(offset) => Some(Some(offset)),
            PositionValue::Unset => Some(None),
            PositionValue::Deleted => None,
        }
    }

    fn bind(&mut self, kind: ConsumerKind, id: u32, holder: PositionHolder) {
        if self.bound.insert((kind, id), holder).is_none() {
            self.bound_counts[kind.index()].set(None);
        }
    }

    fn unbind(&mut self, kind: ConsumerKind, id: u32) {
        let _: Option<PositionHolder> = self.bound.remove(&(kind, id));
        self.bound_counts[kind.index()].set(None);
    }

    fn rebuild_indexes(&mut self) {
        self.counts = [0; ConsumerKind::COUNT];
        self.forgotten_order = Default::default();
        self.bound.clear();
        self.bound_counts = Default::default();
        for (holder, entry) in &self.entries {
            let kind = offset_kind(holder);
            self.counts[kind.index()] += 1;
            if let Some(id) = entry.bound {
                let _: Option<PositionHolder> = self.bound.insert((kind, id), holder.clone());
            }
        }
        for (holder, entry) in &self.forgotten {
            let _: Option<PositionHolder> =
                self.forgotten_order[offset_kind(holder).index()].insert(entry.seq, holder.clone());
        }
    }
}

/// The kind of the local offsets that the entry of `holder` binds to.
#[must_use]
pub const fn offset_kind(holder: &PositionHolder) -> ConsumerKind {
    match holder {
        PositionHolder::Group(_) => ConsumerKind::ConsumerGroup,
        PositionHolder::ExternalGroup(_) => ConsumerKind::ExternalGroup,
        PositionHolder::Consumer(_) => ConsumerKind::Consumer,
    }
}

/// Whether `position` of `holder` ended: its group was deleted, or its
/// offset. A group that never committed has not ended.
pub(crate) const fn has_ended(holder: &PositionHolder, position: GeoPosition) -> bool {
    match position.value {
        PositionValue::Deleted => true,
        PositionValue::Unset => !matches!(holder, PositionHolder::Group(_)),
        PositionValue::Offset(_) => false,
    }
}

/// The tombstone that replaces `position`, one reset higher.
const fn tombstone_after(position: GeoPosition) -> GeoPosition {
    GeoPosition {
        reset: position.reset.saturating_add(1),
        value: PositionValue::Deleted,
    }
}

impl PartitionStateMachine for GeoPositions {
    fn id(&self) -> MachineId {
        GEO_POSITIONS_MACHINE
    }

    fn command_kinds(&self) -> &[CommandKind] {
        &[NOTE_GEO_POSITIONS, ADOPT_GEO_POSITIONS]
    }

    /// Each note and adoption is idempotent: a second apply finds the base
    /// it set, or a position that is no longer higher.
    fn apply(&mut self, _: u64, command: MachineCommand<'_>) -> Applied {
        let changed = match command.kind {
            NOTE_GEO_POSITIONS => decode_notes(command.payload).map(|(versioned, notes)| {
                notes.into_iter().fold(false, |changed, (holder, note)| {
                    let applied = if versioned {
                        self.note(&holder, note)
                    } else {
                        self.note_legacy(&holder, note)
                    };
                    applied | changed
                })
            }),
            ADOPT_GEO_POSITIONS => decode_adoptions(command.payload).map(|(source, adoptions)| {
                adoptions
                    .into_iter()
                    .fold(false, |changed, (holder, position)| {
                        let applied = self.apply_adoption(&holder, position, source);
                        applied | changed
                    })
            }),
            _ => None,
        };
        match changed {
            Some(true) => Applied::Changed,
            Some(false) | None => Applied::Refused,
        }
    }

    fn snapshot_size(&self) -> usize {
        let holder_len = |holder: &PositionHolder| match holder {
            PositionHolder::Group(name) | PositionHolder::ExternalGroup(name) => 1 + 1 + name.len(),
            PositionHolder::Consumer(_) => 1 + size_of::<u32>(),
        };
        let fixed_entry = 3 * size_of::<u64>() + size_of::<u32>() + 2;
        let base = 1
            + size_of::<u32>()
            + self
                .entries
                .keys()
                .map(|holder| fixed_entry + holder_len(holder))
                .sum::<usize>();
        if self.forgotten.is_empty() {
            return base;
        }
        let fixed_forgotten = 3 * size_of::<u64>() + 1;
        base + size_of::<u64>()
            + size_of::<u32>()
            + self
                .forgotten
                .keys()
                .map(|holder| fixed_forgotten + holder_len(holder))
                .sum::<usize>()
    }

    fn snapshot_into(&self, out: &mut Vec<u8>) {
        let version = if self.forgotten.is_empty() {
            SNAPSHOT_VERSION
        } else {
            SNAPSHOT_VERSION_FORGOTTEN
        };
        out.push(version);
        let count = u32::try_from(self.entries.len()).unwrap_or(u32::MAX);
        out.extend_from_slice(&count.to_le_bytes());
        for (holder, entry) in &self.entries {
            put_holder(out, holder);
            put_position(out, entry.position);
            let flags = (if entry.bound.is_some() { HAS_GROUP } else { 0 })
                | (if entry.base.is_some() { HAS_OFFSET } else { 0 });
            out.push(flags);
            out.extend_from_slice(&entry.bound.unwrap_or(0).to_le_bytes());
            out.extend_from_slice(&entry.base.unwrap_or(0).to_le_bytes());
        }
        if !self.forgotten.is_empty() {
            out.extend_from_slice(&self.next_forgotten_seq.to_le_bytes());
            let forgotten_count = u32::try_from(self.forgotten.len()).unwrap_or(u32::MAX);
            out.extend_from_slice(&forgotten_count.to_le_bytes());
            for (holder, entry) in &self.forgotten {
                put_holder(out, holder);
                put_position(out, entry.position);
                out.extend_from_slice(&entry.seq.to_le_bytes());
            }
        }
    }

    fn holds_state(&self) -> bool {
        !self.entries.is_empty() || !self.forgotten.is_empty()
    }

    fn restore(&mut self, snapshot: &[u8]) -> Result<(), MachineRestoreError> {
        let refused = MachineRestoreError {
            reason: "a geo positions snapshot is a version byte and the entries in holder order",
        };
        let mut reader = Reader(snapshot);
        let version = reader.u8().ok_or(refused)?;
        if version != SNAPSHOT_VERSION && version != SNAPSHOT_VERSION_FORGOTTEN {
            return Err(refused);
        }
        let count = reader.u32().ok_or(refused)? as usize;
        if count > GEO_POSITIONS_MAX {
            return Err(refused);
        }
        let mut entries = BTreeMap::new();
        for _ in 0..count {
            let holder = reader.holder().ok_or(refused)?;
            let position = reader.position().ok_or(refused)?;
            let flags = reader.u8().ok_or(refused)?;
            let id = reader.u32().ok_or(refused)?;
            let base = reader.u64().ok_or(refused)?;
            if flags & !(HAS_GROUP | HAS_OFFSET) != 0
                || entries
                    .last_key_value()
                    .is_some_and(|(last, _)| *last >= holder)
            {
                return Err(refused);
            }
            let _: Option<GeoEntry> = entries.insert(
                holder,
                GeoEntry {
                    position,
                    bound: (flags & HAS_GROUP != 0).then_some(id),
                    base: (flags & HAS_OFFSET != 0).then_some(base),
                },
            );
        }
        let mut forgotten = BTreeMap::new();
        let mut next_forgotten_seq = 0;
        if version == SNAPSHOT_VERSION_FORGOTTEN {
            next_forgotten_seq = reader.u64().ok_or(refused)?;
            let forgotten_count = reader.u32().ok_or(refused)? as usize;
            let max_forgotten = ConsumerKind::COUNT * GEO_POSITIONS_FORGOTTEN_PER_KIND_MAX;
            if forgotten_count > max_forgotten {
                return Err(refused);
            }
            let mut kind_counts = [0_usize; ConsumerKind::COUNT];
            let mut sequences = BTreeSet::new();
            for _ in 0..forgotten_count {
                let holder = reader.holder().ok_or(refused)?;
                let position = reader.position().ok_or(refused)?;
                let seq = reader.u64().ok_or(refused)?;
                if seq >= next_forgotten_seq
                    || !sequences.insert(seq)
                    || matches!(position.value, PositionValue::Offset(_))
                    || entries.contains_key(&holder)
                    || forgotten
                        .last_key_value()
                        .is_some_and(|(last, _)| *last >= holder)
                {
                    return Err(refused);
                }
                let index = offset_kind(&holder).index();
                kind_counts[index] += 1;
                if kind_counts[index] > GEO_POSITIONS_FORGOTTEN_PER_KIND_MAX {
                    return Err(refused);
                }
                let _: Option<ForgottenEntry> =
                    forgotten.insert(holder, ForgottenEntry { position, seq });
            }
        }
        if !reader.0.is_empty() {
            return Err(refused);
        }
        self.entries = entries;
        self.forgotten = forgotten;
        self.next_forgotten_seq = next_forgotten_seq;
        self.refresh_epoch = self.refresh_epoch.saturating_add(1);
        self.rebuild_indexes();
        Ok(())
    }

    fn reset(&mut self) {
        self.entries.clear();
        self.bound.clear();
        self.bound_counts = Default::default();
        self.counts = [0; ConsumerKind::COUNT];
        self.forgotten.clear();
        self.forgotten_order = Default::default();
        self.next_forgotten_seq = 0;
        self.refresh_epoch = self.refresh_epoch.saturating_add(1);
    }
}

/// The payloads of the commands that carry `notes`, each within the size of
/// one command.
#[must_use]
pub fn encode_notes(notes: &[(PositionHolder, GeoNote)]) -> Vec<Vec<u8>> {
    pack(notes, VERSIONED_PAYLOAD, |out, (holder, note)| {
        put_holder(out, holder);
        let (flags, id, number) = match *note {
            GeoNote::Gone => (0, 0, 0),
            GeoNote::Local { id, committed } => (
                HAS_GROUP | if committed.is_some() { HAS_OFFSET } else { 0 },
                id,
                committed.unwrap_or(0),
            ),
            GeoNote::Forget { position } => {
                let kind = match position.value {
                    PositionValue::Unset => KIND_UNSET,
                    PositionValue::Deleted | PositionValue::Offset(_) => KIND_DELETED,
                };
                (FORGET, u32::from(kind), position.reset)
            }
        };
        out.push(flags);
        out.extend_from_slice(&id.to_le_bytes());
        out.extend_from_slice(&number.to_le_bytes());
    })
}

/// The payloads of the commands that carry `adoptions`, each within the
/// size of one command.
#[must_use]
pub fn encode_adoptions(adoptions: &[(PositionHolder, GeoPosition)]) -> Vec<Vec<u8>> {
    pack_adoptions(adoptions, Adoption::Peer)
}

/// Encode resets for returning local holders, which need active slots even when the forgotten list is full.
#[must_use]
pub fn encode_returns(returns: &[(PositionHolder, GeoPosition)]) -> Vec<Vec<u8>> {
    pack_adoptions(returns, Adoption::Returning)
}

fn pack_adoptions(adoptions: &[(PositionHolder, GeoPosition)], source: Adoption) -> Vec<Vec<u8>> {
    let flags = match source {
        Adoption::Legacy => 0,
        Adoption::Peer => VERSIONED_PAYLOAD,
        Adoption::Returning => VERSIONED_PAYLOAD | RETURNING_HOLDERS,
    };
    pack(adoptions, flags, |out, (holder, position)| {
        put_holder(out, holder);
        put_position(out, *position);
    })
}

fn pack<T>(rows: &[T], flags: u16, mut put: impl FnMut(&mut Vec<u8>, &T)) -> Vec<Vec<u8>> {
    let mut payloads = Vec::new();
    let mut rows = rows.iter().peekable();
    while rows.peek().is_some() {
        let mut payload = vec![0; COUNT_BYTES];
        let mut count: u16 = 0;
        while payload.len() + ROW_BYTES_MAX <= PAYLOAD_BYTES_MAX && count < ADOPTION_COUNT {
            let Some(row) = rows.next() else {
                break;
            };
            put(&mut payload, row);
            count += 1;
        }
        payload[..COUNT_BYTES].copy_from_slice(&(count | flags).to_le_bytes());
        payloads.push(payload);
    }
    payloads
}

fn decode_notes(payload: &[u8]) -> Option<(bool, Vec<(PositionHolder, GeoNote)>)> {
    let mut reader = Reader(payload);
    let raw_count = reader.u16()?;
    let versioned = raw_count & VERSIONED_PAYLOAD != 0;
    let count = raw_count & !VERSIONED_PAYLOAD;
    let mut notes = Vec::with_capacity(usize::from(count));
    for _ in 0..count {
        let holder = reader.holder()?;
        let flags = reader.u8()?;
        let id = reader.u32()?;
        let number = reader.u64()?;
        let note = match flags {
            0 if id == 0 && number == 0 => GeoNote::Gone,
            HAS_GROUP if number == 0 => GeoNote::Local {
                id,
                committed: None,
            },
            flags if flags == HAS_GROUP | HAS_OFFSET => GeoNote::Local {
                id,
                committed: Some(number),
            },
            FORGET if versioned => GeoNote::Forget {
                position: GeoPosition {
                    reset: number,
                    value: match u8::try_from(id).ok()? {
                        KIND_DELETED => PositionValue::Deleted,
                        KIND_UNSET => PositionValue::Unset,
                        _ => return None,
                    },
                },
            },
            _ => return None,
        };
        // A plain consumer is its own reader, and is never gone.
        if let PositionHolder::Consumer(consumer_id) = &holder {
            match note {
                GeoNote::Gone => return None,
                GeoNote::Local { id: local, .. } if local != *consumer_id => return None,
                GeoNote::Local { .. } | GeoNote::Forget { .. } => {}
            }
        }
        notes.push((holder, note));
    }
    reader.0.is_empty().then_some((versioned, notes))
}

fn decode_adoptions(payload: &[u8]) -> Option<(Adoption, Vec<(PositionHolder, GeoPosition)>)> {
    let mut reader = Reader(payload);
    let raw_count = reader.u16()?;
    let source = match raw_count & !ADOPTION_COUNT {
        0 => Adoption::Legacy,
        VERSIONED_PAYLOAD => Adoption::Peer,
        RETURNING_HOLDERS => return None,
        _ => Adoption::Returning,
    };
    let count = raw_count & ADOPTION_COUNT;
    let mut adoptions = Vec::with_capacity(usize::from(count));
    for _ in 0..count {
        let holder = reader.holder()?;
        let position = reader.position()?;
        if source == Adoption::Returning && position.value != PositionValue::Deleted {
            return None;
        }
        adoptions.push((holder, position));
    }
    reader.0.is_empty().then_some((source, adoptions))
}

#[derive(PartialEq, Eq)]
enum BorrowedHolder<'a> {
    Named(u8, &'a [u8]),
    Consumer(u32),
}

fn payload_adopts(payload: &[u8], target: &BorrowedHolder<'_>) -> Option<bool> {
    let mut reader = Reader(payload);
    let count = reader.u16()? & ADOPTION_COUNT;
    for _ in 0..count {
        let holder = match reader.u8()? {
            tag @ (HOLDER_GROUP | HOLDER_EXTERNAL_GROUP) => {
                BorrowedHolder::Named(tag, reader.name_bytes()?)
            }
            HOLDER_CONSUMER => BorrowedHolder::Consumer(reader.u32()?),
            _ => return None,
        };
        let matched = &holder == target;
        let _: GeoPosition = reader.position()?;
        if matched {
            return Some(true);
        }
    }
    Some(false)
}

/// Callers keep group names within [`MAX_GROUP_NAME_LEN`] bytes.
fn put_holder(out: &mut Vec<u8>, holder: &PositionHolder) {
    match holder {
        PositionHolder::Group(name) => {
            out.push(HOLDER_GROUP);
            put_name(out, name);
        }
        PositionHolder::ExternalGroup(name) => {
            out.push(HOLDER_EXTERNAL_GROUP);
            put_name(out, name);
        }
        PositionHolder::Consumer(consumer_id) => {
            out.push(HOLDER_CONSUMER);
            out.extend_from_slice(&consumer_id.to_le_bytes());
        }
    }
}

/// Callers keep names within [`MAX_GROUP_NAME_LEN`] bytes, which one length
/// byte holds.
fn put_name(out: &mut Vec<u8>, name: &str) {
    let len = u8::try_from(name.len()).unwrap_or(u8::MAX);
    out.push(len);
    out.extend_from_slice(&name.as_bytes()[..usize::from(len)]);
}

fn put_position(out: &mut Vec<u8>, position: GeoPosition) {
    let (kind, offset) = match position.value {
        PositionValue::Deleted => (KIND_DELETED, 0),
        PositionValue::Unset => (KIND_UNSET, 0),
        PositionValue::Offset(offset) => (KIND_OFFSET, offset),
    };
    out.extend_from_slice(&position.reset.to_le_bytes());
    out.push(kind);
    out.extend_from_slice(&offset.to_le_bytes());
}

struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (taken, left) = self.0.split_first_chunk::<N>()?;
        self.0 = left;
        Some(*taken)
    }

    fn u8(&mut self) -> Option<u8> {
        self.take::<1>().map(|[byte]| byte)
    }

    fn u16(&mut self) -> Option<u16> {
        self.take().map(u16::from_le_bytes)
    }

    fn u32(&mut self) -> Option<u32> {
        self.take().map(u32::from_le_bytes)
    }

    fn u64(&mut self) -> Option<u64> {
        self.take().map(u64::from_le_bytes)
    }

    fn name_bytes(&mut self) -> Option<&[u8]> {
        let len = usize::from(self.u8()?);
        if len == 0 {
            return None;
        }
        let (name, left) = self.0.split_at_checked(len)?;
        self.0 = left;
        Some(name)
    }

    fn name(&mut self) -> Option<String> {
        let name = self.name_bytes()?;
        std::str::from_utf8(name).ok().map(str::to_owned)
    }

    fn holder(&mut self) -> Option<PositionHolder> {
        match self.u8()? {
            HOLDER_GROUP => self.name().map(PositionHolder::Group),
            HOLDER_EXTERNAL_GROUP => self.name().map(PositionHolder::ExternalGroup),
            HOLDER_CONSUMER => self.u32().map(PositionHolder::Consumer),
            _ => None,
        }
    }

    fn position(&mut self) -> Option<GeoPosition> {
        let reset = self.u64()?;
        let kind = self.u8()?;
        let offset = self.u64()?;
        let value = match (kind, offset) {
            (KIND_DELETED, 0) => PositionValue::Deleted,
            (KIND_UNSET, 0) => PositionValue::Unset,
            (KIND_OFFSET, offset) => PositionValue::Offset(offset),
            _ => return None,
        };
        Some(GeoPosition { reset, value })
    }
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// The consumer group positions this partition committed. `None` on a
    /// partition built without the machine.
    #[must_use]
    pub fn geo_positions(&self) -> Option<&GeoPositions> {
        self.state_machine::<GeoPositions>(GEO_POSITIONS_MACHINE)
    }

    /// Count durable keys that have no matching binding in the position table.
    #[must_use]
    pub fn unbound_durable_count(&self, kind: ConsumerKind) -> usize {
        let durable = &self.durable_consumer_offsets;
        let Some(positions) = self.geo_positions() else {
            return durable.count(kind);
        };
        let epoch = durable.membership_epoch();
        let cache = &positions.bound_counts[kind.index()];
        let bound = match cache.get() {
            Some((cached, count)) if cached == epoch => count,
            _ => {
                let count = durable.with_entries(kind, |entries| {
                    entries
                        .keys()
                        .filter(|&&id| positions.bound.contains_key(&(kind, id)))
                        .count()
                });
                cache.set(Some((epoch, count)));
                count
            }
        };
        durable.count(kind).saturating_sub(bound)
    }

    /// The offset of the local reader `id` of `kind` as the replicas
    /// committed it.
    #[must_use]
    pub fn committed_offset(&self, kind: ConsumerKind, id: u32) -> Option<u64> {
        self.durable_consumer_offsets
            .get(kind, id)
            .map(|state| state.committed_offset)
    }

    /// The offset that the local group `group_id` reads from: the position
    /// of the entry bound to it while the group's stored offset is still the
    /// entry's base, and the stored offset otherwise.
    #[must_use]
    pub fn geo_group_offset(&self, group_id: usize) -> Option<u64> {
        let stored = self
            .consumer_group_offsets
            .borrow()
            .get(&ConsumerGroupId(group_id))
            .map(|offset| offset.offset.load(Ordering::Relaxed));
        self.geo_read(ConsumerKind::ConsumerGroup, group_id, stored)
    }

    /// [`Self::geo_group_offset`] for the plain consumer `consumer_id`.
    #[must_use]
    pub fn geo_consumer_offset(&self, consumer_id: usize) -> Option<u64> {
        let stored = self
            .consumer_offsets
            .borrow()
            .get(&consumer_id)
            .map(|offset| offset.offset.load(Ordering::Relaxed));
        self.geo_read(ConsumerKind::Consumer, consumer_id, stored)
    }

    /// [`Self::geo_group_offset`] for the external offsets of the group
    /// `group_id`.
    #[must_use]
    pub fn geo_external_group_offset(&self, group_id: u32) -> Option<u64> {
        let stored = self.external_group_offset(group_id);
        self.geo_read(ConsumerKind::ExternalGroup, group_id as usize, stored)
    }

    /// The offset that the position of `holder` names, for a holder with no
    /// local reader: a group that this cluster does not have.
    #[must_use]
    pub fn geo_position_offset(&self, holder: &PositionHolder) -> Option<u64> {
        match self.geo_positions()?.get(holder)?.position.value {
            PositionValue::Offset(offset) => Some(offset),
            PositionValue::Unset | PositionValue::Deleted => None,
        }
    }

    fn geo_read(&self, kind: ConsumerKind, id: usize, stored: Option<u64>) -> Option<u64> {
        let Ok(id) = u32::try_from(id) else {
            return stored;
        };
        let stored = stored.and_then(|offset| self.settled_offset(kind, id, offset));
        self.geo_positions()
            .and_then(|positions| positions.read_offset(kind, id, stored))
            .unwrap_or(stored)
    }

    /// What the primary must fold of the partition's readers: `groups`, the
    /// local groups of its topic, and its plain consumers. It folds every
    /// reader whose committed offset is not its entry's base, every reader
    /// that has an entry not bound to it, and every bound entry whose group
    /// is gone. A group's external offsets get an entry once it stores one
    /// or a peer publishes one, so a group that never stores them takes no
    /// room for them.
    ///
    /// `next_group_id` is the topic's next consumer group id, read with
    /// `groups` from the same metadata. The partition replicates its
    /// bindings apart from the metadata, so a new primary can hold an entry
    /// bound to a group that its metadata has not created yet, or still list
    /// a group that the partition already retired or superseded with a newer
    /// id of the same name. Only a group whose id is below `next_group_id`
    /// and that `groups` lacks is gone, as the partition reconciler proves a
    /// group deleted before it deletes its offsets.
    #[must_use]
    pub fn geo_notes(
        &self,
        groups: &[LocalGroup],
        next_group_id: u64,
    ) -> Vec<(PositionHolder, GeoNote)> {
        let Some(positions) = self.geo_positions() else {
            return Vec::new();
        };
        let mut notes = Vec::new();
        let mut note = |holder: PositionHolder, id: u32, committed: Option<u64>| {
            let current = positions
                .get(&holder)
                .is_some_and(|entry| entry.bound == Some(id) && entry.base == committed);
            if !current
                && !positions.refuses(&holder)
                && !self.consumer_offset_is_blocked(offset_kind(&holder), id, None, true)
            {
                notes.push((holder, GeoNote::Local { id, committed }));
            }
        };
        for group in groups {
            if group.name.is_empty()
                || group.name.len() > MAX_GROUP_NAME_LEN
                || self.consumer_group_retired(u64::from(group.group_id))
            {
                continue;
            }
            let own = PositionHolder::Group(group.name.clone());
            let external = PositionHolder::ExternalGroup(group.name.clone());
            // Group ids strictly grow per topic, so a higher bound id on either
            // holder proves this metadata predates a delete and recreate.
            if [&own, &external].into_iter().any(|holder| {
                positions
                    .get(holder)
                    .and_then(|entry| entry.bound)
                    .is_some_and(|bound| bound > group.group_id)
            }) {
                continue;
            }
            note(
                own,
                group.group_id,
                self.committed_offset(ConsumerKind::ConsumerGroup, group.group_id),
            );
            let committed = self.committed_offset(ConsumerKind::ExternalGroup, group.group_id);
            if committed.is_some() || positions.get(&external).is_some() {
                note(external, group.group_id, committed);
            }
        }
        let mut consumers =
            self.durable_consumer_offsets
                .with_entries(ConsumerKind::Consumer, |consumers| {
                    consumers
                        .iter()
                        .map(|(id, state)| (*id, state.committed_offset))
                        .collect::<Vec<_>>()
                });
        consumers.sort_unstable();
        for (consumer_id, committed) in consumers {
            note(
                PositionHolder::Consumer(consumer_id),
                consumer_id,
                Some(committed),
            );
        }
        for holder in positions.entries().keys() {
            if let PositionHolder::Consumer(consumer_id) = holder
                && self
                    .committed_offset(ConsumerKind::Consumer, *consumer_id)
                    .is_none()
            {
                note(holder.clone(), *consumer_id, None);
            }
        }
        for (holder, entry) in positions.entries() {
            let (Some(bound), Some(name)) = (entry.bound, holder.group_name()) else {
                continue;
            };
            if u64::from(bound) < next_group_id
                && !groups
                    .iter()
                    .any(|group| group.group_id == bound || group.name == name)
            {
                notes.push((holder.clone(), GeoNote::Gone));
            }
        }
        notes
    }

    /// Whether the entry bound to the local reader `id` of `kind` folded
    /// what the reader committed: the position this partition publishes for
    /// it is what it committed.
    #[must_use]
    pub fn geo_folded(&self, kind: ConsumerKind, id: u32) -> bool {
        self.geo_positions()
            .and_then(|positions| positions.bound_to(kind, id))
            .is_some_and(|(_, entry)| entry.base == self.committed_offset(kind, id))
    }

    /// The positions of `peer` that this partition takes: those higher than
    /// its own, of a name whose local group has no members here, or of any
    /// name while `consuming_groups_too` (no group reads anything while it is
    /// set). A reader with a stored offset that no entry has folded yet, or
    /// with an offset change in flight, waits for the fold.
    ///
    /// The metadata of a new primary can lag a join, so a group whose owner
    /// this partition installed has members too.
    ///
    /// Only a group's own offsets have members to check. A group's external
    /// offsets and a plain consumer take a higher position at any time, so a
    /// log is read by one of them in one datacenter at a time.
    ///
    /// A holder that a full machine refuses is left out, and nothing waits
    /// for it. A crowded machine takes no ended position of a holder it does
    /// not know: the entry would only take room.
    #[must_use]
    pub fn geo_adoptions(
        &self,
        groups: &[LocalGroup],
        peer: &BTreeMap<PositionHolder, GeoPosition>,
        consuming_groups_too: bool,
    ) -> GeoAdoptions {
        self.geo_adoptions_with_reserved(groups, peer, consuming_groups_too, &BTreeSet::new())
    }

    /// [`Self::geo_adoptions`] while accounting for shard-level slot
    /// reservations held for new local holders not yet in the table.
    #[must_use]
    pub fn geo_adoptions_with_reserved(
        &self,
        groups: &[LocalGroup],
        peer: &BTreeMap<PositionHolder, GeoPosition>,
        consuming_groups_too: bool,
        reserved: &BTreeSet<PositionHolder>,
    ) -> GeoAdoptions {
        let mut adoptions = GeoAdoptions::default();
        let Some(positions) = self.geo_positions() else {
            return adoptions;
        };
        let crowded = positions.kinds_from(GEO_POSITIONS_CROWDED);
        let in_flight = self.geo_adoptions_in_flight();
        let mut reserved_new = [0_usize; ConsumerKind::COUNT];
        for holder in reserved {
            if positions.get(holder).is_none() {
                reserved_new[offset_kind(holder).index()] += 1;
            }
        }
        let mut planned_new = [0_usize; ConsumerKind::COUNT];
        for (holder, position) in peer {
            if holder
                .group_name()
                .is_some_and(|name| name.is_empty() || name.len() > MAX_GROUP_NAME_LEN)
            {
                continue;
            }
            let kind = offset_kind(holder);
            let entry = positions.get(holder);
            let crowded_forgotten =
                entry.is_none() && crowded.contains(&kind) && has_ended(holder, *position);
            if entry.is_some_and(|entry| *position <= entry.position)
                || (entry.is_none()
                    && positions
                        .forgotten
                        .get(holder)
                        .is_some_and(|forgotten| *position <= forgotten.position))
                || (crowded_forgotten && !positions.can_echo(holder))
                || (!crowded_forgotten && positions.refuses(holder))
            {
                continue;
            }
            let needs_new_slot =
                entry.is_none() && !crowded_forgotten && !reserved.contains(holder);
            if needs_new_slot {
                let committed = positions.count(kind);
                let planned = planned_new[kind.index()];
                let reserved_count = reserved_new[kind.index()];
                if committed
                    .saturating_add(reserved_count)
                    .saturating_add(planned)
                    >= GEO_POSITIONS_PER_KIND_MAX
                {
                    if committed.saturating_add(planned) < GEO_POSITIONS_PER_KIND_MAX {
                        adoptions.held_back = true;
                    }
                    continue;
                }
            }
            let local_group = |name: &str| groups.iter().find(|group| group.name == name);
            let bound_id = entry.and_then(|entry| entry.bound);
            let reader = match holder {
                PositionHolder::Group(name) => {
                    let found = local_group(name);
                    let id = found.map(|group| group.group_id).or(bound_id);
                    if !consuming_groups_too
                        && (found.is_some_and(|group| group.consuming)
                            || id.is_some_and(|id| self.group_has_owner(id)))
                    {
                        continue;
                    }
                    id
                }
                PositionHolder::ExternalGroup(name) => {
                    local_group(name).map(|group| group.group_id).or(bound_id)
                }
                PositionHolder::Consumer(consumer_id) => Some(*consumer_id),
            };
            if in_flight.contains(holder)
                || reader.is_some_and(|id| !self.adoption_follows_fold(entry, *position, kind, id))
            {
                adoptions.held_back = true;
                continue;
            }
            if needs_new_slot {
                planned_new[kind.index()] += 1;
            }
            adoptions.rows.push((holder.clone(), *position));
        }
        adoptions
    }

    /// What the positions that a peer publishes say about this partition's
    /// machine, `None` while no kind is crowded. `highest` is the highest
    /// active position of each holder at the peer's nodes, `forgotten` is the
    /// highest recently forgotten position of each holder at the peer's nodes,
    /// and `outdated` the lowest of each holder that its nodes publish at
    /// several: the object of a former leader keeps what it held.
    ///
    /// A peer confirms a dead entry only when it explicitly publishes the
    /// holder (either active or as a bounded forgotten record) at or above the
    /// entry's position and no node of the peer still publishes an older
    /// position. An empty listing or absent holder proves neither, because an
    /// older upload may still be in flight.
    #[must_use]
    pub fn geo_peer_view(
        &self,
        highest: &BTreeMap<PositionHolder, GeoPosition>,
        forgotten: &BTreeMap<PositionHolder, GeoPosition>,
        outdated: &BTreeMap<PositionHolder, GeoPosition>,
    ) -> Option<GeoPeerView> {
        let positions = self.geo_positions()?;
        let crowded = positions.kinds_from(GEO_POSITIONS_CROWDED);
        if crowded.is_empty() {
            return None;
        }
        let confirmed = positions
            .entries()
            .iter()
            .filter(|(holder, entry)| {
                let peer_high = highest
                    .get(*holder)
                    .into_iter()
                    .chain(forgotten.get(*holder))
                    .copied()
                    .max();
                crowded.contains(&offset_kind(holder))
                    && entry.is_dead(holder)
                    && peer_high.is_some_and(|published| published >= entry.position)
                    && outdated
                        .get(*holder)
                        .is_none_or(|older| *older >= entry.position)
            })
            .map(|(holder, entry)| (holder.clone(), entry.position))
            .collect();
        let mut ended = BTreeMap::new();
        for (holder, position) in highest.iter().chain(forgotten.iter()) {
            if crowded.contains(&offset_kind(holder))
                && has_ended(holder, *position)
                && positions
                    .get(holder)
                    .is_none_or(|entry| entry.is_dead(holder))
            {
                let _: &mut GeoPosition = ended
                    .entry(holder.clone())
                    .and_modify(|held: &mut GeoPosition| *held = (*held).max(*position))
                    .or_insert(*position);
            }
        }
        Some(GeoPeerView { confirmed, ended })
    }

    /// What this cluster's own positions objects in its bucket say about this
    /// partition's crowded machine, `None` while no kind is crowded.
    ///
    /// A dead entry is confirmed locally only when no node's object in this
    /// cluster's bucket still holds the holder below the entry's position, so
    /// a former primary's stale object cannot resurrect a deleted offset on
    /// origin recovery or at a peer.
    #[must_use]
    pub fn geo_own_view(
        &self,
        highest: &BTreeMap<PositionHolder, GeoPosition>,
        forgotten: &BTreeMap<PositionHolder, GeoPosition>,
        outdated: &BTreeMap<PositionHolder, GeoPosition>,
    ) -> Option<GeoPeerView> {
        let positions = self.geo_positions()?;
        let crowded = positions.kinds_from(GEO_POSITIONS_CROWDED);
        if crowded.is_empty() {
            return None;
        }
        let confirmed = positions
            .entries()
            .iter()
            .filter(|(holder, entry)| {
                let lowest = outdated.get(*holder).copied().or_else(|| {
                    highest
                        .get(*holder)
                        .into_iter()
                        .chain(forgotten.get(*holder))
                        .copied()
                        .min()
                });
                crowded.contains(&offset_kind(holder))
                    && entry.is_dead(holder)
                    && lowest.is_none_or(|published| published >= entry.position)
            })
            .map(|(holder, entry)| (holder.clone(), entry.position))
            .collect();
        Some(GeoPeerView {
            confirmed,
            ended: BTreeMap::new(),
        })
    }

    /// The entries to drop from the crowded kinds, down to
    /// [`GEO_POSITIONS_CROWDED`]: those that only remember an ended position
    /// and that every peer confirmed. `peers` holds the view of each peer
    /// that can still publish positions.
    #[must_use]
    pub fn geo_forgets(&self, peers: &[&GeoPeerView]) -> Vec<(PositionHolder, GeoNote)> {
        ConsumerKind::ALL
            .into_iter()
            .flat_map(|kind| self.forgettable(kind, peers))
            .map(|(holder, entry)| {
                (
                    holder.clone(),
                    GeoNote::Forget {
                        position: entry.position,
                    },
                )
            })
            .collect()
    }

    /// Count confirmed ended entries that a crowded kind can release.
    #[must_use]
    pub fn geo_forgettable_count(&self, kind: ConsumerKind, peers: &[&GeoPeerView]) -> usize {
        self.forgettable(kind, peers).count()
    }

    fn forgettable<'a>(
        &'a self,
        kind: ConsumerKind,
        peers: &'a [&GeoPeerView],
    ) -> impl Iterator<Item = (&'a PositionHolder, &'a GeoEntry)> {
        let positions = self.geo_positions();
        let surplus = positions.map_or(0, |table| {
            table.count(kind).saturating_sub(GEO_POSITIONS_CROWDED)
        });
        positions.into_iter().flat_map(GeoPositions::entries).filter(move |(holder, entry)| {
            offset_kind(holder) == kind && entry.is_dead(holder)
                && entry.bound.is_none_or(|id| self.committed_offset(kind, id).is_none())
                && !matches!(holder, PositionHolder::Consumer(id) if self.committed_offset(kind, *id).is_some())
                && peers.iter().all(|peer| peer.confirmed.get(*holder) == Some(&entry.position))
        }).take(surplus)
    }

    /// Take from `notes` the holders without an entry here whose ended
    /// position a peer still remembers, with the positions to commit ahead of
    /// their folds. A new entry starts at reset 0, so the remembered end
    /// would win over what the holder's reader stores now.
    #[must_use]
    pub fn geo_returns(
        &self,
        notes: &mut Vec<(PositionHolder, GeoNote)>,
        peers: &[&GeoPeerView],
    ) -> Vec<(PositionHolder, GeoPosition)> {
        let Some(positions) = self.geo_positions() else {
            return Vec::new();
        };
        let mut returns = Vec::new();
        notes.retain(|(holder, _)| {
            let ended = peers
                .iter()
                .filter_map(|peer| peer.ended.get(holder))
                .max()
                .filter(|ended| {
                    positions.get(holder).is_none()
                        && positions
                            .forgotten
                            .get(holder)
                            .is_none_or(|local| ended.reset > local.position.reset)
                });
            if let Some(ended) = ended {
                // The tombstone gives way to what the reader stored.
                let position = GeoPosition {
                    reset: ended.reset,
                    value: PositionValue::Deleted,
                };
                returns.push((holder.clone(), position));
            }
            ended.is_none()
        });
        returns
    }

    /// Whether a kind has [`GEO_POSITIONS_CROWDED`] holders or more.
    #[must_use]
    pub fn geo_positions_crowded(&self) -> bool {
        self.geo_positions()
            .is_some_and(|positions| !positions.kinds_from(GEO_POSITIONS_CROWDED).is_empty())
    }

    /// Whether the entry of the local reader `id` of `kind` holds every
    /// offset change of the reader, committed or in flight. An adoption that
    /// commits behind a change the entry does not hold would make the next
    /// fold count that change as a move backwards.
    ///
    /// A tombstone of a holder without an entry follows none: the fold after
    /// it keeps the reader's offset at the tombstone's reset.
    fn adoption_follows_fold(
        &self,
        entry: Option<&GeoEntry>,
        position: GeoPosition,
        kind: ConsumerKind,
        id: u32,
    ) -> bool {
        if entry.is_none() && position.value == PositionValue::Deleted {
            return true;
        }
        let committed = self.committed_offset(kind, id);
        let folded = entry.map_or_else(
            || committed.is_none(),
            |entry| {
                (entry.bound == Some(id) && entry.base == committed)
                    || (entry.bound.is_none() && committed.is_none())
            },
        );
        folded && !self.consumer_offset_is_blocked(kind, id, None, true)
    }

    /// Whether the group `group_id` has an owner on this partition, or one
    /// whose install is in flight.
    fn group_has_owner(&self, group_id: u32) -> bool {
        let group_id = u64::from(group_id);
        self.pending_owner_install
            .get()
            .is_some_and(|pending| pending.group_id == group_id && !pending.owner.is_unassigned())
            || self
                .consumer_group_owner(group_id)
                .is_some_and(|owner| !owner.is_unassigned())
    }

    pub(crate) fn retain_geo_notes(&self, request: &mut Message<RoutedRequestHeader>) -> bool {
        let Ok(command) = MachineCommand::decode(request.body()) else {
            return false;
        };
        let Some((true, mut notes)) = decode_notes(command.payload) else {
            return false;
        };
        let original = notes.len();
        notes.retain(|(holder, note)| {
            let kind = offset_kind(holder);
            match *note {
                GeoNote::Local { id, committed } => {
                    !self.consumer_offset_is_blocked(kind, id, None, true)
                        && self.committed_offset(kind, id) == committed
                }
                GeoNote::Forget { .. } => {
                    let id = match holder {
                        PositionHolder::Consumer(id) => Some(*id),
                        PositionHolder::Group(_) | PositionHolder::ExternalGroup(_) => self
                            .geo_positions()
                            .and_then(|positions| positions.get(holder))
                            .and_then(|entry| entry.bound),
                    };
                    id.is_none_or(|id| {
                        !self.consumer_offset_is_blocked(kind, id, None, true)
                            && self.committed_offset(kind, id).is_none()
                    })
                }
                GeoNote::Gone => true,
            }
        });
        !notes.is_empty()
            && (notes.len() == original
                || self.replace_geo_rows(request, NOTE_GEO_POSITIONS, &encode_notes(&notes)))
    }

    /// Keep only adoptions whose readers and available slots still match at admission.
    pub fn retain_geo_adoptions(
        &self,
        request: &mut Message<RoutedRequestHeader>,
        mut group_id: impl FnMut(&str) -> Option<u32>,
        reserved: &BTreeSet<PositionHolder>,
    ) -> bool {
        let Some(positions) = self.geo_positions() else {
            return false;
        };
        let Ok(command) = MachineCommand::decode(request.body()) else {
            return false;
        };
        let Some((source @ (Adoption::Returning | Adoption::Peer), mut rows)) =
            decode_adoptions(command.payload)
        else {
            return false;
        };
        let original = rows.len();
        let mut occupied = positions.counts;
        for holder in reserved {
            if positions.get(holder).is_none() {
                occupied[offset_kind(holder).index()] += 1;
            }
        }
        rows.retain(|(holder, position)| {
            let entry = positions.get(holder);
            let kind = offset_kind(holder);
            let reader = match holder {
                PositionHolder::Consumer(consumer_id) => Some(*consumer_id),
                PositionHolder::Group(name) | PositionHolder::ExternalGroup(name) => {
                    group_id(name).or_else(|| entry.and_then(|entry| entry.bound))
                }
            };
            if reader.is_some_and(|id| !self.adoption_follows_fold(entry, *position, kind, id)) {
                return false;
            }
            if entry.is_some() || reserved.contains(holder) {
                return true;
            }
            if source == Adoption::Peer
                && positions.count(kind) >= GEO_POSITIONS_CROWDED
                && has_ended(holder, *position)
            {
                return positions.can_echo(holder);
            }
            let count = &mut occupied[kind.index()];
            if *count >= GEO_POSITIONS_PER_KIND_MAX {
                return false;
            }
            *count += 1;
            true
        });
        !rows.is_empty()
            && (rows.len() == original
                || self.replace_geo_rows(
                    request,
                    ADOPT_GEO_POSITIONS,
                    &pack_adoptions(&rows, source),
                ))
    }

    fn replace_geo_rows(
        &self,
        request: &mut Message<RoutedRequestHeader>,
        kind: CommandKind,
        payloads: &[Vec<u8>],
    ) -> bool {
        let [payload] = payloads else {
            return false;
        };
        let header = *request.header();
        let Ok(filtered) = self.command_request(kind, payload, header.request) else {
            return false;
        };
        *request = filtered.transmute_header(|filtered, next: &mut RoutedRequestHeader| {
            *next = RoutedRequestHeader {
                size: filtered.size,
                ..header
            };
        });
        true
    }

    pub(crate) fn is_geo_command(message: &Message<RoutedRequestHeader>) -> bool {
        message.header().operation == Operation::StateMachineCommand
            && MachineCommand::decode(message.body()).is_ok_and(|command| {
                matches!(command.kind, NOTE_GEO_POSITIONS | ADOPT_GEO_POSITIONS)
            })
    }

    /// Upper bound on the number of slots pending adoptions can consume.
    #[must_use]
    pub fn pending_geo_adoption_count(&self) -> usize {
        let mut count = 0_usize;
        let _: bool = self.any_in_flight_adoption(|payload| {
            if let Some(rows) = Reader(payload).u16() {
                count += usize::from(rows & ADOPTION_COUNT);
            }
            false
        });
        count
    }

    /// The holders that adoptions in flight on this partition name. A new
    /// primary reads them from the log it took over. A reader of one of them
    /// waits, or the adoption moves its position between two of its reads.
    #[must_use]
    pub fn geo_adoptions_in_flight(&self) -> BTreeSet<PositionHolder> {
        let mut holders = BTreeSet::new();
        let _: bool = self.any_in_flight_adoption(|payload| {
            if let Some((_, rows)) = decode_adoptions(payload) {
                holders.extend(rows.into_iter().map(|(holder, _)| holder));
            }
            false
        });
        holders
    }

    /// Whether an uncommitted `ADOPT_GEO_POSITIONS` in the journal names
    /// `holder`, stopping at the first match without collecting every row.
    #[must_use]
    pub fn geo_adoption_in_flight_for(&self, holder: &PositionHolder) -> bool {
        let target = match holder {
            PositionHolder::Group(name) => BorrowedHolder::Named(HOLDER_GROUP, name.as_bytes()),
            PositionHolder::ExternalGroup(name) => {
                BorrowedHolder::Named(HOLDER_EXTERNAL_GROUP, name.as_bytes())
            }
            PositionHolder::Consumer(id) => BorrowedHolder::Consumer(*id),
        };
        self.any_in_flight_adoption(|payload| payload_adopts(payload, &target) == Some(true))
    }

    /// Whether an uncommitted `ADOPT_GEO_POSITIONS` in the journal names the
    /// external group `name`, without allocating a `PositionHolder`.
    #[must_use]
    pub fn geo_adoption_in_flight_for_external_group(&self, name: &str) -> bool {
        let target = BorrowedHolder::Named(HOLDER_EXTERNAL_GROUP, name.as_bytes());
        self.any_in_flight_adoption(|payload| payload_adopts(payload, &target) == Some(true))
    }

    fn any_in_flight_adoption(&self, mut matches: impl FnMut(&[u8]) -> bool) -> bool {
        self.log.journal().inner.any_command(
            self.consensus().commit_min().saturating_add(1),
            |body| {
                MachineCommand::decode(body).is_ok_and(|command| {
                    command.kind == ADOPT_GEO_POSITIONS && matches(command.payload)
                })
            },
        )
    }

    /// Whether the local reader `id` of `kind` has an adopted offset in
    /// `GeoPositions` that a `DeleteConsumerOffset` can reset even without a
    /// local durable offset key.
    pub(crate) fn has_adopted_position_offset(&self, kind: ConsumerKind, id: u32) -> bool {
        let Some(positions) = self.geo_positions() else {
            return false;
        };
        let entry = match positions.bound_to(kind, id) {
            Some((_, entry)) => Some(entry),
            None if kind == ConsumerKind::Consumer => positions.get(&PositionHolder::Consumer(id)),
            None => None,
        };
        entry.is_some_and(|entry| matches!(entry.position.value, PositionValue::Offset(_)))
    }

    /// Whether a `DeleteConsumerOffset` for `(kind, id)` will mutate
    /// `GeoPositions` at commit, so even a single-replica `NoAck` delete must
    /// go through VSR to keep `GeoPositions` deterministic across replay.
    pub(crate) fn has_geo_delete_effect(&self, kind: ConsumerKind, id: u32) -> bool {
        let Some(positions) = self.geo_positions() else {
            return false;
        };
        let entry = match positions.bound_to(kind, id) {
            Some((_, entry)) => Some(entry),
            None if kind == ConsumerKind::Consumer => positions.get(&PositionHolder::Consumer(id)),
            None => None,
        };
        entry.is_some_and(|entry| {
            matches!(entry.position.value, PositionValue::Offset(_)) || entry.base.is_some()
        })
    }

    /// Whether an uncommitted `ADOPT_GEO_POSITIONS` for the reader `(kind, id)`
    /// is in flight, so a `DeleteConsumerOffset` must wait instead of running
    /// ahead of the peer adoption's reset.
    pub(crate) fn geo_delete_blocked_by_adoption(&self, kind: ConsumerKind, id: u32) -> bool {
        let Some(positions) = self.geo_positions() else {
            return false;
        };
        match positions.bound_to(kind, id) {
            Some((holder, _)) => self.geo_adoption_in_flight_for(holder),
            None if kind == ConsumerKind::Consumer => {
                self.geo_adoption_in_flight_for(&PositionHolder::Consumer(id))
            }
            None => false,
        }
    }

    /// Whether a `StoreConsumerOffset` for a plain consumer `id` must wait
    /// because an adopted position for `Consumer(id)` is unbound or in flight.
    pub(crate) fn geo_plain_consumer_store_blocked(&self, id: u32) -> bool {
        let Some(positions) = self.geo_positions() else {
            return false;
        };
        let holder = PositionHolder::Consumer(id);
        (positions.bound_to(ConsumerKind::Consumer, id).is_none()
            && positions.get(&holder).is_some())
            || self.geo_adoption_in_flight_for(&holder)
    }

    /// Whether a `StoreConsumerOffset` of `offset` for `(kind, id)` will
    /// invalidate a stale `base` in `GeoPositions`, so even a single-replica
    /// `NoAck` store goes through VSR to keep `GeoPositions` deterministic.
    pub(crate) fn has_geo_store_effect(&self, kind: ConsumerKind, id: u32, offset: u64) -> bool {
        let Some(positions) = self.geo_positions() else {
            return false;
        };
        positions.bound_to(kind, id).is_some_and(|(_, entry)| {
            entry.base == Some(offset) && entry.position.value != PositionValue::Offset(offset)
        })
    }

    /// Clear a stale `base` in `GeoPositions` when a replicated
    /// `StoreConsumerOffset` commits at `op` with the same offset as `base`
    /// while `position` holds another value (such as `Unset` after a remote
    /// delete).
    pub(crate) fn apply_geo_store(
        &mut self,
        op: u64,
        kind: ConsumerKind,
        consumer_id: u32,
        offset: u64,
    ) {
        if op <= self.state_machines.applied_op() {
            return;
        }
        let changed = self
            .state_machines
            .machine_mut::<GeoPositions>(GEO_POSITIONS_MACHINE)
            .is_some_and(|positions| positions.invalidate_stale_base(kind, consumer_id, offset));
        if changed {
            self.state_machines.advance_applied(op);
            self.publish_poll_visibility();
        }
    }

    /// Reset `GeoPositions` for `(kind, consumer_id)` when a replicated
    /// `DeleteConsumerOffset` commits at `op`, atomically with the local
    /// delete and client receipt.
    pub(crate) fn apply_geo_delete(&mut self, op: u64, kind: ConsumerKind, consumer_id: u32) {
        if op <= self.state_machines.applied_op() {
            return;
        }
        let changed = self
            .state_machines
            .machine_mut::<GeoPositions>(GEO_POSITIONS_MACHINE)
            .is_some_and(|positions| positions.delete_offset(kind, consumer_id));
        if changed {
            self.state_machines.advance_applied(op);
            self.publish_poll_visibility();
        }
    }

    /// The requests that commit `payloads` of `kind`, numbered from
    /// `first_request`.
    ///
    /// # Errors
    /// Returns an error when a payload is too large for a command.
    pub fn geo_position_requests(
        &self,
        kind: CommandKind,
        payloads: &[Vec<u8>],
        first_request: u64,
    ) -> Result<Vec<Message<RoutedRequestHeader>>, CommandEncodeError> {
        payloads
            .iter()
            .zip(first_request..)
            .map(|(payload, request)| self.command_request(kind, payload, request))
            .collect()
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code stops at the first broken assumption"
)]
mod tests {
    use super::*;

    fn offset(reset: u64, offset: u64) -> GeoPosition {
        GeoPosition {
            reset,
            value: PositionValue::Offset(offset),
        }
    }

    fn group(id: u32, committed: Option<u64>) -> GeoNote {
        GeoNote::Local { id, committed }
    }

    fn g(name: &str) -> PositionHolder {
        PositionHolder::Group(name.to_owned())
    }

    const GROUP: ConsumerKind = ConsumerKind::ConsumerGroup;
    const TOMBSTONE: GeoPosition = GeoPosition {
        reset: 1,
        value: PositionValue::Deleted,
    };

    #[test]
    fn given_a_higher_offset_from_a_peer_when_adopting_should_take_it_and_never_a_lower_one() {
        let mut positions = GeoPositions::default();
        positions.note(&g("billing"), group(3, Some(100)));

        assert!(positions.adopt(&g("billing"), offset(0, 250)));
        assert_eq!(
            positions.get(&g("billing")).unwrap().position,
            offset(0, 250)
        );
        assert!(!positions.adopt(&g("billing"), offset(0, 120)));
        assert!(!positions.adopt(&g("billing"), offset(0, 250)));
        assert_eq!(
            positions.get(&g("billing")).unwrap().position,
            offset(0, 250)
        );
    }

    #[test]
    fn given_a_seek_backwards_when_folding_should_bump_the_reset_so_it_wins_over_higher_offsets() {
        let mut positions = GeoPositions::default();
        positions.note(&g("billing"), group(3, Some(100)));
        positions.adopt(&g("billing"), offset(0, 250));
        positions.note(&g("billing"), group(3, Some(260)));
        assert_eq!(
            positions.get(&g("billing")).unwrap().position,
            offset(0, 260)
        );

        positions.note(&g("billing"), group(3, Some(40)));

        let entry = positions.get(&g("billing")).unwrap();
        assert_eq!(entry.position, offset(1, 40));
        assert!(
            !positions.clone_adopt(&g("billing"), offset(0, 900)),
            "a higher offset of an older reset loses"
        );
        assert!(positions.clone_adopt(&g("billing"), offset(1, 41)));
    }

    #[test]
    fn given_a_peer_that_moved_back_when_adopting_should_take_the_lower_offset_of_the_higher_reset()
    {
        let mut positions = GeoPositions::default();
        positions.note(&g("billing"), group(3, Some(500)));

        assert!(positions.adopt(&g("billing"), offset(1, 20)));

        assert_eq!(
            positions.get(&g("billing")).unwrap().position,
            offset(1, 20)
        );
        assert_eq!(
            positions.read_offset(GROUP, 3, Some(500)),
            Some(Some(20)),
            "the group reads from the peer's earlier offset"
        );
    }

    #[test]
    fn given_a_position_ahead_of_the_data_when_reading_should_keep_it_unclamped() {
        let mut positions = GeoPositions::default();
        positions.note(&g("billing"), group(3, None));
        positions.adopt(&g("billing"), offset(0, u64::MAX - 1));

        assert_eq!(
            positions.read_offset(GROUP, 3, None),
            Some(Some(u64::MAX - 1))
        );
    }

    #[test]
    fn given_a_local_store_after_an_adoption_when_reading_should_use_the_local_offset_until_folded()
    {
        let mut positions = GeoPositions::default();
        positions.note(&g("billing"), group(3, Some(100)));
        positions.adopt(&g("billing"), offset(0, 250));

        assert_eq!(positions.read_offset(GROUP, 3, Some(100)), Some(Some(250)));
        assert_eq!(positions.read_offset(GROUP, 3, Some(255)), None, "progress");
        assert_eq!(positions.read_offset(GROUP, 3, Some(10)), None, "a seek");
        assert_eq!(
            positions.read_offset(GROUP, 4, Some(100)),
            None,
            "another group"
        );
    }

    #[test]
    fn given_a_deleted_group_when_folding_should_leave_a_tombstone_that_stale_positions_do_not_beat()
     {
        let mut positions = GeoPositions::default();
        positions.note(&g("billing"), group(3, Some(100)));

        assert!(positions.note(&g("billing"), GeoNote::Gone));

        let entry = *positions.get(&g("billing")).unwrap();
        assert_eq!(
            entry.position,
            GeoPosition {
                reset: 1,
                value: PositionValue::Deleted
            }
        );
        assert_eq!(entry.bound, None);
        assert!(!positions.adopt(&g("billing"), offset(0, 900)));
        assert!(!positions.note(&g("billing"), GeoNote::Gone), "idempotent");
    }

    #[test]
    fn given_a_tombstone_from_a_peer_when_reading_should_fall_back_to_the_local_offset() {
        let mut positions = GeoPositions::default();
        positions.note(&g("billing"), group(3, Some(100)));
        positions.adopt(&g("billing"), offset(0, 250));

        assert!(positions.adopt(
            &g("billing"),
            GeoPosition {
                reset: 1,
                value: PositionValue::Deleted
            }
        ));

        assert_eq!(positions.read_offset(GROUP, 3, Some(100)), None);
    }

    #[test]
    fn given_a_recreated_group_when_binding_should_keep_the_reset_above_the_tombstone() {
        let mut positions = GeoPositions::default();
        positions.note(&g("billing"), group(3, Some(100)));

        positions.note(&g("billing"), group(7, Some(5)));

        let entry = *positions.get(&g("billing")).unwrap();
        assert_eq!(entry.position, offset(1, 5));
        assert_eq!(entry.bound, Some(7));
        assert!(positions.bound_to(GROUP, 3).is_none());
        assert!(!positions.adopt(&g("billing"), offset(0, 100)));
    }

    #[test]
    fn given_an_adopted_name_when_a_local_group_binds_should_keep_the_higher_value_without_a_reset()
    {
        let mut positions = GeoPositions::default();
        positions.adopt(&g("billing"), offset(2, 300));

        positions.note(&g("billing"), group(9, Some(120)));

        let entry = *positions.get(&g("billing")).unwrap();
        assert_eq!(entry.position, offset(2, 300));
        assert_eq!(entry.base, Some(120));
        assert_eq!(positions.read_offset(GROUP, 9, Some(120)), Some(Some(300)));
    }

    #[test]
    fn given_a_deleted_offset_when_folding_should_count_it_as_a_move_backwards() {
        let mut positions = GeoPositions::default();
        positions.note(&g("billing"), group(3, Some(100)));

        positions.note(&g("billing"), group(3, None));

        assert_eq!(
            positions.get(&g("billing")).unwrap().position,
            GeoPosition {
                reset: 1,
                value: PositionValue::Unset
            }
        );
    }

    #[test]
    fn given_notes_and_adoptions_when_applied_twice_should_change_nothing_the_second_time() {
        let mut positions = GeoPositions::default();
        let notes = encode_notes(&[
            (g("billing"), group(3, Some(100))),
            (g("gone"), GeoNote::Gone),
        ]);
        let adoptions = encode_adoptions(&[(g("billing"), offset(0, 300))]);
        let apply = |positions: &mut GeoPositions, kind, payload: &[u8]| {
            positions.apply(1, MachineCommand { kind, payload })
        };

        assert_eq!(
            apply(&mut positions, NOTE_GEO_POSITIONS, &notes[0]),
            Applied::Changed
        );
        assert_eq!(
            apply(&mut positions, NOTE_GEO_POSITIONS, &notes[0]),
            Applied::Refused
        );
        assert_eq!(
            apply(&mut positions, ADOPT_GEO_POSITIONS, &adoptions[0]),
            Applied::Changed
        );
        assert_eq!(
            apply(&mut positions, ADOPT_GEO_POSITIONS, &adoptions[0]),
            Applied::Refused
        );
        assert_eq!(
            apply(&mut positions, ADOPT_GEO_POSITIONS, b"\x01\x00"),
            Applied::Refused,
            "a malformed payload"
        );
    }

    #[test]
    fn given_many_rows_when_packing_should_split_them_into_commands_that_fit() {
        let long_name = "n".repeat(MAX_GROUP_NAME_LEN);
        let adoptions: Vec<_> = (0..1_000)
            .map(|index| (g(&format!("{long_name:.250}{index:05}")), offset(1, index)))
            .collect();

        let payloads = encode_adoptions(&adoptions);

        assert!(payloads.len() > 1);
        let mut decoded = Vec::new();
        for payload in &payloads {
            assert!(payload.len() <= PAYLOAD_BYTES_MAX);
            decoded.extend(decode_adoptions(payload).unwrap().1);
        }
        assert_eq!(decoded, adoptions);
    }

    #[test]
    fn given_a_snapshot_when_restoring_should_get_back_every_entry_and_binding() {
        let mut positions = GeoPositions::default();
        positions.note(&g("billing"), group(3, Some(100)));
        positions.adopt(&g("audit"), offset(4, 9));
        positions.note(&g("gone"), group(5, None));
        positions.note(&g("gone"), GeoNote::Gone);
        let mut snapshot = Vec::new();
        positions.snapshot_into(&mut snapshot);

        let mut restored = GeoPositions::default();
        restored.restore(&snapshot).unwrap();

        assert_eq!(restored.entries(), positions.entries());
        assert_eq!(
            restored
                .bound_to(GROUP, 3)
                .map(|(holder, _)| holder.clone()),
            Some(g("billing"))
        );
        assert!(restored.restore(&snapshot[..snapshot.len() - 1]).is_err());
        let mut versioned = snapshot.clone();
        versioned[0] = 9;
        assert!(GeoPositions::default().restore(&versioned).is_err());
    }

    #[test]
    fn given_a_full_machine_when_a_new_name_arrives_should_refuse_it_and_keep_every_tombstone() {
        let mut positions = GeoPositions::default();
        positions.adopt(&g("a-tombstone"), TOMBSTONE);
        for index in 1..GEO_POSITIONS_PER_KIND_MAX {
            positions.adopt(&g(&format!("group-{index:05}")), offset(0, 1));
        }
        assert_eq!(positions.entries().len(), GEO_POSITIONS_PER_KIND_MAX);

        assert!(!positions.adopt(&g("new"), offset(0, 1)));
        assert!(!positions.note(&g("new"), group(3, Some(1))));

        assert_eq!(
            positions.get(&g("a-tombstone")).unwrap().position,
            TOMBSTONE
        );
        assert_eq!(positions.full_kinds(), [GROUP]);
        assert!(
            positions.adopt(&PositionHolder::Consumer(7), offset(0, 1)),
            "the groups leave the room of plain consumers"
        );
    }

    #[test]
    fn given_an_ended_position_when_forgetting_it_should_drop_it_only_as_the_primary_saw_it() {
        let consumer = PositionHolder::Consumer(7);
        let deleted_offset = GeoPosition {
            reset: 1,
            value: PositionValue::Unset,
        };
        let mut positions = GeoPositions::default();
        positions.note(&g("billing"), group(3, Some(100)));
        positions.note(&g("billing"), GeoNote::Gone);
        positions.note(&g("idle"), group(4, None));
        positions.note(&consumer, group(7, Some(5)));
        positions.note(&consumer, group(7, None));
        let forget = |position| GeoNote::Forget { position };

        assert!(!positions.note(&g("billing"), forget(deleted_offset)));
        assert!(
            !positions.note(
                &g("idle"),
                forget(GeoPosition {
                    reset: 0,
                    value: PositionValue::Unset
                })
            ),
            "a group that never committed has not ended"
        );
        assert!(positions.note(&g("billing"), forget(TOMBSTONE)));
        assert!(positions.note(&consumer, forget(deleted_offset)));

        assert_eq!(positions.entries().keys().collect::<Vec<_>>(), [&g("idle")]);
        assert_eq!(positions.bound_to(ConsumerKind::Consumer, 7), None);
    }

    #[test]
    fn given_every_kind_of_note_when_encoding_should_decode_to_the_same_notes() {
        let notes = [
            (g("billing"), GeoNote::Gone),
            (g("billing"), group(3, None)),
            (PositionHolder::Consumer(7), group(7, Some(0))),
            (
                g("billing"),
                GeoNote::Forget {
                    position: TOMBSTONE,
                },
            ),
            (
                PositionHolder::Consumer(7),
                GeoNote::Forget {
                    position: GeoPosition {
                        reset: 4,
                        value: PositionValue::Unset,
                    },
                },
            ),
        ];

        assert_eq!(
            decode_notes(&encode_notes(&notes)[0]).unwrap(),
            (true, notes.to_vec())
        );
        for malformed in [
            (PositionHolder::Consumer(7), GeoNote::Gone),
            (PositionHolder::Consumer(7), group(8, None)),
        ] {
            assert_eq!(decode_notes(&encode_notes(&[malformed])[0]), None);
        }
    }

    #[test]
    fn given_a_group_with_external_offsets_when_folding_should_keep_two_entries_bound_to_its_id() {
        let mut positions = GeoPositions::default();
        let external = PositionHolder::ExternalGroup("billing".to_owned());
        positions.note(&g("billing"), group(3, Some(100)));
        positions.note(&external, group(3, Some(7)));

        assert_eq!(
            positions.get(&g("billing")).unwrap().position,
            offset(0, 100)
        );
        assert_eq!(positions.get(&external).unwrap().position, offset(0, 7));
        assert_eq!(
            positions
                .bound_to(ConsumerKind::ExternalGroup, 3)
                .map(|(holder, _)| holder),
            Some(&external)
        );
        assert!(positions.adopt(&external, offset(0, 50)));
        assert_eq!(
            positions.read_offset(ConsumerKind::ExternalGroup, 3, Some(7)),
            Some(Some(50))
        );
        assert_eq!(
            positions.read_offset(GROUP, 3, Some(100)),
            Some(Some(100)),
            "the group's own offsets keep their entry"
        );

        assert!(positions.note(&external, GeoNote::Gone));
        assert_eq!(positions.bound_to(ConsumerKind::ExternalGroup, 3), None);
        assert!(positions.bound_to(GROUP, 3).is_some());
    }

    #[test]
    fn given_a_plain_consumer_when_a_peer_moves_it_should_read_there_and_count_a_seek_back() {
        let mut positions = GeoPositions::default();
        let consumer = PositionHolder::Consumer(7);
        positions.note(&consumer, group(7, Some(10)));
        assert!(positions.adopt(&consumer, offset(0, 90)));

        assert_eq!(
            positions.read_offset(ConsumerKind::Consumer, 7, Some(10)),
            Some(Some(90))
        );
        assert_eq!(
            positions.read_offset(GROUP, 7, Some(10)),
            None,
            "a group with the consumer's id is another reader"
        );
        positions.note(&consumer, group(7, Some(40)));
        assert_eq!(positions.get(&consumer).unwrap().position, offset(1, 40));
    }

    #[test]
    fn given_a_note_of_a_plain_consumer_that_names_another_reader_when_applying_should_refuse_it() {
        let mut positions = GeoPositions::default();
        let apply = |positions: &mut GeoPositions, note| {
            let payload = encode_notes(&[(PositionHolder::Consumer(7), note)]);
            positions.apply(
                1,
                MachineCommand {
                    kind: NOTE_GEO_POSITIONS,
                    payload: &payload[0],
                },
            )
        };

        assert_eq!(apply(&mut positions, group(8, Some(1))), Applied::Refused);
        assert_eq!(apply(&mut positions, GeoNote::Gone), Applied::Refused);
        assert_eq!(apply(&mut positions, group(7, Some(1))), Applied::Changed);
    }

    #[test]
    fn given_every_kind_of_holder_when_restoring_a_snapshot_should_get_back_each_binding() {
        let mut positions = GeoPositions::default();
        let external = PositionHolder::ExternalGroup("billing".to_owned());
        positions.note(&g("billing"), group(3, Some(100)));
        positions.note(&external, group(3, Some(7)));
        positions.note(&PositionHolder::Consumer(3), group(3, None));
        positions.adopt(&PositionHolder::Consumer(9), offset(2, 4));
        let mut snapshot = Vec::new();
        positions.snapshot_into(&mut snapshot);

        let mut restored = GeoPositions::default();
        restored.restore(&snapshot).unwrap();

        assert_eq!(restored.entries(), positions.entries());
        for (kind, holder) in [
            (GROUP, g("billing")),
            (ConsumerKind::ExternalGroup, external),
            (ConsumerKind::Consumer, PositionHolder::Consumer(3)),
        ] {
            assert_eq!(
                restored.bound_to(kind, 3).map(|(bound, _)| bound.clone()),
                Some(holder)
            );
        }
        assert_eq!(restored.bound_to(ConsumerKind::Consumer, 9), None);
    }

    #[test]
    fn given_legacy_vs_versioned_adoption_at_capacity_when_replaying_should_follow_original_and_new_rules()
     {
        let mut legacy = GeoPositions::default();
        legacy.adopt(&g("a-tombstone"), TOMBSTONE);
        for index in 1..GEO_POSITIONS_PER_KIND_MAX {
            legacy.adopt(&g(&format!("group-{index:05}")), offset(0, 1));
        }
        let mut versioned = GeoPositions::default();
        let mut snap = Vec::new();
        legacy.snapshot_into(&mut snap);
        versioned.restore(&snap).unwrap();

        let new_payload = encode_adoptions(&[(g("incoming"), offset(0, 5))])
            .pop()
            .unwrap();
        let mut legacy_payload = new_payload.clone();
        let raw_count = u16::from_le_bytes([legacy_payload[0], legacy_payload[1]]);
        legacy_payload[..2].copy_from_slice(&(raw_count & !VERSIONED_PAYLOAD).to_le_bytes());

        assert_eq!(
            versioned.apply(
                1,
                MachineCommand {
                    kind: ADOPT_GEO_POSITIONS,
                    payload: &new_payload,
                },
            ),
            Applied::Refused
        );
        assert!(versioned.get(&g("a-tombstone")).is_some());
        assert!(versioned.get(&g("incoming")).is_none());

        assert_eq!(
            legacy.apply(
                1,
                MachineCommand {
                    kind: ADOPT_GEO_POSITIONS,
                    payload: &legacy_payload,
                },
            ),
            Applied::Changed
        );
        assert!(legacy.get(&g("a-tombstone")).is_none());
        assert_eq!(legacy.get(&g("incoming")).unwrap().position, offset(0, 5));
    }

    #[test]
    fn given_more_peer_tombstones_than_room_when_repeated_should_preserve_local_forgets_and_converge()
     {
        let mut machine = GeoPositions::default();
        let local = g("local");
        machine.adopt(&local, TOMBSTONE);
        machine.note(
            &local,
            GeoNote::Forget {
                position: TOMBSTONE,
            },
        );
        for id in 0..GEO_POSITIONS_CROWDED {
            machine.adopt(&g(&format!("live-{id}")), offset(0, 5));
        }
        let peer: Vec<_> = (0..=GEO_POSITIONS_FORGOTTEN_PER_KIND_MAX)
            .map(|id| g(&format!("peer-{id}")))
            .collect();
        for holder in &peer {
            machine.adopt(holder, TOMBSTONE);
        }
        let epoch = machine.refresh_epoch();
        for holder in &peer {
            assert!(!machine.adopt(holder, TOMBSTONE));
        }
        assert_eq!(machine.refresh_epoch(), epoch);
        assert!(machine.forgotten.contains_key(&local));
        assert_eq!(
            machine.forgotten.len(),
            GEO_POSITIONS_FORGOTTEN_PER_KIND_MAX
        );
        let mut snapshot = Vec::new();
        machine.snapshot_into(&mut snapshot);
        let mut restored = GeoPositions::default();
        restored.restore(&snapshot).unwrap();
        for state in [&mut machine, &mut restored] {
            let another = g("another");
            state.adopt(&another, offset(0, 5));
            state.adopt(&another, TOMBSTONE);
            assert!(state.note(
                &another,
                GeoNote::Forget {
                    position: TOMBSTONE
                }
            ));
            assert!(!state.forgotten.contains_key(&local));
            assert!(state.forgotten.contains_key(&another));
        }
    }

    #[test]
    fn given_restore_reset_and_emptied_forgotten_when_advancing_should_bump_epoch_and_reset_seq() {
        let mut machine = GeoPositions::default();
        machine.note(&g("billing"), group(1, Some(5)));
        machine.note(&g("billing"), GeoNote::Gone);
        assert!(machine.note(
            &g("billing"),
            GeoNote::Forget {
                position: TOMBSTONE,
            }
        ));
        assert_eq!(machine.next_forgotten_seq, 1);

        // Returning the last forgotten holder empties the forgotten map and
        // resets `next_forgotten_seq` so replicas match a restarted snapshot.
        assert!(machine.note(&g("billing"), group(2, Some(7))));
        assert!(!machine.has_forgotten());
        assert_eq!(machine.next_forgotten_seq, 0);

        let mut snap = Vec::new();
        machine.snapshot_into(&mut snap);
        let mut backup = GeoPositions::default();
        backup.restore(&snap).unwrap();
        let first_epoch = backup.refresh_epoch();
        backup.restore(&snap).unwrap();
        assert!(backup.refresh_epoch() > first_epoch);
        let second_epoch = backup.refresh_epoch();
        backup.reset();
        assert!(backup.refresh_epoch() > second_epoch);
    }

    impl GeoPositions {
        fn clone_adopt(&self, holder: &PositionHolder, position: GeoPosition) -> bool {
            let mut copy = Self {
                entries: self.entries.clone(),
                bound: self.bound.clone(),
                bound_counts: self.bound_counts.clone(),
                counts: self.counts,
                forgotten: self.forgotten.clone(),
                forgotten_order: self.forgotten_order.clone(),
                next_forgotten_seq: self.next_forgotten_seq,
                refresh_epoch: self.refresh_epoch,
            };
            copy.adopt(holder, position)
        }
    }
}
