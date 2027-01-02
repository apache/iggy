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

//! The handover machine, which moves a partition group from one
//! configuration of replicas to another.
//!
//! The source primary drains the writes it accepted and commits a
//! [`GroupCut`], the last command of the source configuration. The target
//! replicas enter the target configuration from the cut, and the first
//! target primary commits a [`GroupConfirm`], the first command of the
//! target configuration.

pub use crate::remote_segments::HandoverVersions;
use crate::segment_chain::SegmentRecord;
use crate::state_machine::{
    Applied, CommandEncodeError, CommandKind, MachineCommand, MachineId, MachineRestoreError,
    PartitionStateMachine,
};
use crate::{IggyPartition, RemoteSegments, SegmentLocation};
use consensus::le_cursor::LeCursor;
use consensus::{
    ConfigurationEpoch, Consensus, EntryError, GroupConfiguration, LocalPipeline, REPLICAS_MAX,
    ReplicaSet, Sequencer,
};
use iggy_binary_protocol::primitives::cluster::PartitionStoreBlocker;
use iggy_binary_protocol::{
    CHECKSUM_UNSEALED, HEADER_SIZE, Operation, PrepareHeader, RoutedRequestHeader,
};
use iggy_common::StorageIncarnation;
use iggy_object_store::ObjectPrefix;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::Message;
use std::fmt;
use std::rc::Rc;
use std::time::{Duration, Instant};

#[cfg(test)]
mod tests;

/// The handover machine's id in snapshots, stable within a storage format.
pub const HANDOVER_MACHINE: MachineId = MachineId(5);

/// The command kind of a [`GroupCut`], stable within a storage format.
pub const CUT_GROUP: CommandKind = CommandKind(10);

/// The command kind of a [`GroupConfirm`], stable within a storage format.
pub const CONFIRM_GROUP: CommandKind = CommandKind(11);

/// The command kind of a [`GroupAbandon`], stable within a storage format.
pub const ABANDON_MOVE: CommandKind = CommandKind(16);

/// How long the source primary waits for accepted work to settle before it
/// gives up a drain and admits writes again.
pub const HANDOVER_DRAIN_DEADLINE: Duration = Duration::from_secs(1);

/// Freshness window for checking target voters and staged learners before a cut.
pub const TARGET_READY_LAG_MAX: Duration = Duration::from_secs(5);

/// The latest applied prefix a staging learner confirmed on a live link.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StagedLearner {
    /// Highest applied op confirmed on this link incarnation.
    pub(crate) through: u64,
    /// Replica link epoch on which the confirmation arrived.
    pub(crate) link_epoch: u32,
    /// Monotonic time when the latest confirmation arrived.
    pub(crate) observed_at: Instant,
}

/// Why a fresh store check cannot authorize the cut yet.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HandoverCutError {
    /// No stable proof yet. Keep the checked bodies and retry the version pass.
    Retry,
    /// The store no longer holds readable history.
    Blocked(PartitionStoreBlocker),
}

/// The exact evicted history to check, captured without holding a partition
/// borrow across object-store I/O.
#[derive(Clone)]
pub struct HandoverStoreProbe {
    remote: Option<Rc<RemoteSegments>>,
    prefix: Option<ObjectPrefix>,
    records: Result<Vec<SegmentRecord>, PartitionStoreBlocker>,
}

impl fmt::Debug for HandoverStoreProbe {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HandoverStoreProbe")
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

impl HandoverStoreProbe {
    /// A cut relying on evicted history needs fresh versions of every log/index pair.
    #[must_use]
    pub fn requires_fresh_check(&self) -> bool {
        !self.records.as_ref().is_ok_and(Vec::is_empty)
    }

    /// A check for a different source or record set cannot authorize the cut.
    #[must_use]
    pub fn same_history(&self, current: &Self) -> bool {
        self.prefix == current.prefix
            && self.records == current.records
            && match (&self.remote, &current.remote) {
                (Some(checked), Some(current)) => Rc::ptr_eq(checked, current),
                (None, None) => true,
                _ => false,
            }
    }

    /// Return the first missing or unreadable remote segment. Pass an empty
    /// cache to verify bodies even when their versions have not changed.
    ///
    /// # Errors
    /// The first unreadable segment or an unverified root.
    pub async fn check(
        &self,
        versions: &mut HandoverVersions,
    ) -> Result<(), PartitionStoreBlocker> {
        self.check_bodies(versions, false).await
    }

    async fn check_bodies(
        &self,
        versions: &mut HandoverVersions,
        for_cut: bool,
    ) -> Result<(), PartitionStoreBlocker> {
        let records = self.records.as_deref().map_err(|error| *error)?;
        if records.is_empty() {
            *versions = HandoverVersions::default();
            return Ok(());
        }
        let (Some(remote), Some(prefix)) = (&self.remote, self.prefix) else {
            return Err(PartitionStoreBlocker::UnverifiedRoot);
        };
        if let Some(start_offset) = remote
            .check_handover(prefix, records, versions, for_cut)
            .await
        {
            return Err(PartitionStoreBlocker::UnreadableSegment { start_offset });
        }
        Ok(())
    }

    /// Verify the current records, reusing only scans from this cut attempt,
    /// then return when its proof expires. The final pass and the handoff
    /// after it each have their own deadline.
    ///
    /// # Errors
    /// The first unreadable or changed segment, or an unverified root.
    pub async fn check_for_cut(
        &self,
        versions: &mut HandoverVersions,
        now: impl FnOnce() -> Instant,
    ) -> Result<Instant, HandoverCutError> {
        self.check_bodies(versions, true)
            .await
            .map_err(HandoverCutError::Blocked)?;
        let (Some(remote), Some(prefix), Ok(records)) = (&self.remote, self.prefix, &self.records)
        else {
            return Ok(now() + HANDOVER_DRAIN_DEADLINE);
        };
        if records.is_empty() {
            return Ok(now() + HANDOVER_DRAIN_DEADLINE);
        }
        // A large history needs more metadata I/O. The write drain still
        // gets at most its own one second, after this pass finishes.
        let budget = versions.recheck_budget(records);
        remote
            .recheck_handover(prefix, records, versions, budget)
            .await?;
        Ok(now() + HANDOVER_DRAIN_DEADLINE)
    }
}

/// `authorized_op u64 | source_epoch u64 | target_epoch u64 | designated u8 | count u8`.
const CUT_FIXED_SIZE: usize = 3 * size_of::<u64>() + 2;
/// Node id and storage incarnation of one target member.
const CUT_MEMBER_SIZE: usize = 1 + size_of::<u128>();
/// `authorized_op u64 | target_epoch u64`, little-endian.
pub const CONFIRM_PAYLOAD_SIZE: usize = 2 * size_of::<u64>();
/// Authorization, source epoch, namespace, incarnation and target digest.
pub const ABANDON_PAYLOAD_SIZE: usize = 4 * size_of::<u64>() + size_of::<u128>();
const APPLIED_ABANDON_SIZE: usize = ABANDON_PAYLOAD_SIZE + size_of::<u64>() + size_of::<u128>();
const CUT_PROOF_SIZE: usize = size_of::<u32>() + size_of::<u128>();
const SNAPSHOT_FLAG_CUT_PROOF: u8 = 0x08;
/// Snapshot flag bit indicating an extended handover snapshot with abandonment records.
const SNAPSHOT_FLAG_EXTENDED: u8 = 0x04;
/// Snapshot flag bit indicating the recorded cut is confirmed.
const SNAPSHOT_FLAG_CONFIRMED: u8 = 0x01;

/// The last command of a source configuration. No op of the source group
/// follows it, and the target configuration starts from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupCut {
    /// The metadata op that authorized the transition, its identity.
    pub authorized_op: u64,
    /// The epoch of the source configuration, which the cut ends. The group
    /// refuses a cut whose source epoch is not the epoch it runs.
    pub source_epoch: ConfigurationEpoch,
    /// The target voters in member order, each bound to its disk.
    pub target: GroupConfiguration,
    /// Member index of the target's first primary.
    pub designated: u8,
}

impl GroupCut {
    fn encoded_size(&self) -> usize {
        CUT_FIXED_SIZE + usize::from(self.target.members().len()) * CUT_MEMBER_SIZE
    }

    /// The command payload: `authorized_op`, the source and target epochs,
    /// `designated` and the member count, then the node id and the storage
    /// incarnation of each target member, little-endian.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let members = self.target.members();
        let mut payload = Vec::with_capacity(self.encoded_size());
        payload.extend_from_slice(&self.authorized_op.to_le_bytes());
        payload.extend_from_slice(&u64::from(self.source_epoch).to_le_bytes());
        payload.extend_from_slice(&u64::from(self.target.epoch()).to_le_bytes());
        payload.push(self.designated);
        payload.push(members.len());
        for (node, incarnation) in members.nodes().iter().zip(self.target.incarnations()) {
            payload.push(*node);
            payload.extend_from_slice(&u128::from(*incarnation).to_le_bytes());
        }
        payload
    }

    /// The confirmation that the first primary of the target commits for
    /// this cut.
    #[must_use]
    pub const fn confirm(&self) -> GroupConfirm {
        GroupConfirm {
            authorized_op: self.authorized_op,
            target_epoch: self.target.epoch(),
        }
    }

    /// The node id of the target's first primary.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn designated_node(&self) -> u8 {
        self.target.members().nodes()[usize::from(self.designated)]
    }
}

impl TryFrom<&[u8]> for GroupCut {
    type Error = HandoverDecodeError;

    fn try_from(payload: &[u8]) -> Result<Self, Self::Error> {
        let malformed = HandoverDecodeError {
            kind: CUT_GROUP,
            length: payload.len(),
        };
        let (fixed, member_bytes) = payload.split_at_checked(CUT_FIXED_SIZE).ok_or(malformed)?;
        let read = |at: usize| u64::from_le_bytes(fixed[at..at + 8].try_into().unwrap_or([0; 8]));
        let authorized_op = read(0);
        let source_epoch = ConfigurationEpoch::from(read(8));
        let target_epoch = ConfigurationEpoch::from(read(16));
        let designated = fixed[24];
        let count = usize::from(fixed[25]);
        if count == 0
            || count > REPLICAS_MAX
            || usize::from(designated) >= count
            || member_bytes.len() != count * CUT_MEMBER_SIZE
            || target_epoch <= source_epoch
        {
            return Err(malformed);
        }
        let (nodes, incarnations): (Vec<u8>, Vec<StorageIncarnation>) = member_bytes
            .as_chunks::<CUT_MEMBER_SIZE>()
            .0
            .iter()
            .map(|member| {
                let mut incarnation = [0; size_of::<u128>()];
                incarnation.copy_from_slice(&member[1..]);
                (
                    member[0],
                    StorageIncarnation::from(u128::from_le_bytes(incarnation)),
                )
            })
            .unzip();
        let members = ReplicaSet::new(&nodes).map_err(|_| malformed)?;
        let target =
            GroupConfiguration::new(target_epoch, members, &incarnations).map_err(|_| malformed)?;
        Ok(Self {
            authorized_op,
            source_epoch,
            target,
            designated,
        })
    }
}

/// The first command of a target configuration. Its commit under the target's
/// quorum proves enough targets entered with the source history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupConfirm {
    /// The metadata op that authorized the transition, the same as in the
    /// cut it confirms.
    pub authorized_op: u64,
    /// The epoch of the target configuration, which the group runs once the
    /// confirmation applies.
    pub target_epoch: ConfigurationEpoch,
}

impl GroupConfirm {
    /// The command payload: `authorized_op` and `target_epoch`,
    /// little-endian.
    #[must_use]
    pub fn encode(&self) -> [u8; CONFIRM_PAYLOAD_SIZE] {
        let mut payload = [0; CONFIRM_PAYLOAD_SIZE];
        payload[..8].copy_from_slice(&self.authorized_op.to_le_bytes());
        payload[8..].copy_from_slice(&u64::from(self.target_epoch).to_le_bytes());
        payload
    }
}

impl TryFrom<&[u8]> for GroupConfirm {
    type Error = HandoverDecodeError;

    fn try_from(payload: &[u8]) -> Result<Self, Self::Error> {
        let malformed = HandoverDecodeError {
            kind: CONFIRM_GROUP,
            length: payload.len(),
        };
        let payload: &[u8; CONFIRM_PAYLOAD_SIZE] = payload.try_into().map_err(|_| malformed)?;
        let (authorized_op, target_epoch) = payload.split_at(8);
        Ok(Self {
            authorized_op: u64::from_le_bytes(authorized_op.try_into().map_err(|_| malformed)?),
            target_epoch: ConfigurationEpoch::from(u64::from_le_bytes(
                target_epoch.try_into().map_err(|_| malformed)?,
            )),
        })
    }
}

/// An explicit abandonment of an authorized move in the source group's log.
/// Mutually exclusive with [`GroupCut`] for the same `authorized_op`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupAbandon {
    /// Metadata authorization of the move.
    pub authorized_op: u64,
    /// Epoch of the source voters deciding this request.
    pub source_epoch: ConfigurationEpoch,
    /// Partition to which this decision applies.
    pub namespace: u64,
    /// Partition creation revision.
    pub incarnation: u64,
    /// Digest of the ordered target disks, epoch and first primary.
    pub target_digest: u128,
}

impl GroupAbandon {
    /// Encode the decision for the source log.
    #[must_use]
    pub fn encode(&self) -> [u8; ABANDON_PAYLOAD_SIZE] {
        let mut payload = [0; ABANDON_PAYLOAD_SIZE];
        for (slot, value) in payload[..32].as_chunks_mut::<8>().0.iter_mut().zip([
            self.authorized_op,
            u64::from(self.source_epoch),
            self.namespace,
            self.incarnation,
        ]) {
            slot.copy_from_slice(&value.to_le_bytes());
        }
        payload[32..].copy_from_slice(&self.target_digest.to_le_bytes());
        payload
    }
}

impl TryFrom<&[u8]> for GroupAbandon {
    type Error = HandoverDecodeError;

    fn try_from(payload: &[u8]) -> Result<Self, Self::Error> {
        let malformed = HandoverDecodeError {
            kind: ABANDON_MOVE,
            length: payload.len(),
        };
        let payload: &[u8; ABANDON_PAYLOAD_SIZE] = payload.try_into().map_err(|_| malformed)?;
        let read =
            |at: usize| u64::from_le_bytes(payload[at..at + 8].try_into().unwrap_or_default());
        let target_digest = u128::from_le_bytes(payload[32..].try_into().map_err(|_| malformed)?);
        if read(0) == 0 || target_digest == 0 {
            return Err(malformed);
        }
        Ok(Self {
            authorized_op: read(0),
            source_epoch: ConfigurationEpoch::from(read(8)),
            namespace: read(16),
            incarnation: read(24),
            target_digest,
        })
    }
}

/// A handover command payload that does not decode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HandoverDecodeError {
    kind: CommandKind,
    length: usize,
}

impl fmt::Display for HandoverDecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "malformed handover command of kind {} and {} bytes",
            self.kind, self.length
        )
    }
}

impl std::error::Error for HandoverDecodeError {}

/// Why a replica cannot enter the target of its group's cut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandoverEntryError {
    /// The group committed no cut that a target still has to confirm.
    NoOpenCut,
    /// This replica already left the source configuration.
    NotInSource {
        /// The configuration epoch this replica runs.
        installed: ConfigurationEpoch,
        /// The epoch of the source configuration, which the cut ends.
        source: ConfigurationEpoch,
    },
    /// Consensus refused to enter the target configuration.
    Consensus(EntryError),
}

impl From<EntryError> for HandoverEntryError {
    fn from(error: EntryError) -> Self {
        Self::Consensus(error)
    }
}

impl fmt::Display for HandoverEntryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoOpenCut => f.write_str("the group committed no open cut"),
            Self::NotInSource { installed, source } => write!(
                f,
                "replica runs configuration epoch {installed}, the cut ends epoch {source}"
            ),
            Self::Consensus(error) => write!(f, "{error:?}"),
        }
    }
}

impl std::error::Error for HandoverEntryError {}

/// A cut the group committed, with the op it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppliedCut {
    /// The op of the group's log that holds the cut.
    pub op: u64,
    /// The cut as its command carried it.
    pub cut: GroupCut,
}

/// An abandonment the source group committed, with the op it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppliedAbandon {
    /// The op of the source group's log that holds the abandonment.
    pub op: u64,
    /// The abandonment as its command carried it.
    pub abandon: GroupAbandon,
    /// Checksum of the committed prepare, retained after log compaction.
    pub checksum: u128,
}

/// Which configuration the group's committed history runs in, the cut
/// that ends it while a move is open, and durable move-abandonment fences.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Handover {
    epoch: ConfigurationEpoch,
    cut: Option<AppliedCut>,
    confirmed: bool,
    abandoned: Option<AppliedAbandon>,
    cut_proof: Option<(u128, u32)>,
}

impl Handover {
    /// The epoch of the configuration that committed the latest history.
    #[must_use]
    pub const fn epoch(&self) -> ConfigurationEpoch {
        self.epoch
    }

    /// The committed cut no target confirmed yet.
    #[must_use]
    pub fn open_cut(&self) -> Option<AppliedCut> {
        self.cut.filter(|_| !self.confirmed)
    }

    /// The latest committed cut, confirmed or not. `None` before the first
    /// cut of the group.
    #[must_use]
    pub const fn last_cut(&self) -> Option<AppliedCut> {
        self.cut
    }

    /// The latest committed cut, once a target confirmed it.
    #[must_use]
    pub fn confirmed_cut(&self) -> Option<AppliedCut> {
        self.cut.filter(|_| self.confirmed)
    }

    /// The committed abandonment for `authorized_op`, if this group abandoned it.
    #[must_use]
    pub fn abandoned_move(&self, authorized_op: u64) -> Option<AppliedAbandon> {
        self.abandoned
            .filter(|applied| applied.abandon.authorized_op == authorized_op)
    }

    fn accepts(&self, authorized_op: u64) -> bool {
        authorized_op != 0
            && self.open_cut().is_none()
            && self
                .cut
                .is_none_or(|record| record.cut.authorized_op < authorized_op)
            && self
                .abandoned
                .is_none_or(|record| record.abandon.authorized_op < authorized_op)
    }
}

impl PartitionStateMachine for Handover {
    fn id(&self) -> MachineId {
        HANDOVER_MACHINE
    }

    fn command_kinds(&self) -> &[CommandKind] {
        &[CUT_GROUP, CONFIRM_GROUP, ABANDON_MOVE]
    }

    fn apply(&mut self, op: u64, command: MachineCommand<'_>) -> Applied {
        if command.kind == CUT_GROUP {
            let Ok(cut) = GroupCut::try_from(command.payload) else {
                return Applied::Refused;
            };
            if cut.source_epoch != self.epoch || !self.accepts(cut.authorized_op) {
                return Applied::Refused;
            }
            self.cut = Some(AppliedCut { op, cut });
            self.confirmed = false;
            self.cut_proof = None;
            self.abandoned = None;
            return Applied::Changed;
        }
        if command.kind != CONFIRM_GROUP {
            return Applied::Refused;
        }
        let Ok(confirm) = GroupConfirm::try_from(command.payload) else {
            return Applied::Refused;
        };
        match self.open_cut() {
            Some(open) if open.cut.confirm() == confirm => {
                self.confirmed = true;
                self.epoch = confirm.target_epoch;
                Applied::Changed
            }
            _ => Applied::Refused,
        }
    }

    fn apply_prepared(&mut self, header: &PrepareHeader, command: MachineCommand<'_>) -> Applied {
        if header.op == 0
            || header.checksum == 0
            || header.operation != Operation::StateMachineCommand
        {
            return Applied::Refused;
        }
        if command.kind == ABANDON_MOVE {
            let Ok(abandon) = GroupAbandon::try_from(command.payload) else {
                return Applied::Refused;
            };
            if abandon.namespace != header.group
                || abandon.incarnation != header.partition_incarnation
                || u64::from(abandon.source_epoch) != header.configuration_epoch
                || abandon.source_epoch != self.epoch
                || !self.accepts(abandon.authorized_op)
            {
                return Applied::Refused;
            }
            self.abandoned = Some(AppliedAbandon {
                op: header.op,
                abandon,
                checksum: header.checksum,
            });
            return Applied::Changed;
        }
        let outcome = self.apply(header.op, command);
        if outcome == Applied::Changed && command.kind == CUT_GROUP {
            self.cut_proof = Some((header.checksum, header.view));
        }
        outcome
    }

    fn snapshot_size(&self) -> usize {
        if !self.holds_state() {
            return 0;
        }
        let cut_size = self
            .cut
            .map_or(0, |record| size_of::<u64>() + record.cut.encoded_size());
        size_of::<u64>()
            + 1
            + cut_size
            + usize::from(self.abandoned.is_some()) * APPLIED_ABANDON_SIZE
            + usize::from(self.cut_proof.is_some()) * CUT_PROOF_SIZE
    }

    fn snapshot_into(&self, out: &mut Vec<u8>) {
        if !self.holds_state() {
            return;
        }
        out.extend_from_slice(&u64::from(self.epoch).to_le_bytes());
        let flags = u8::from(self.confirmed)
            | if self.abandoned.is_some() {
                SNAPSHOT_FLAG_EXTENDED
            } else {
                0
            }
            | if self.cut_proof.is_some() {
                SNAPSHOT_FLAG_CUT_PROOF
            } else {
                0
            };
        out.push(flags);
        if let Some(record) = self.abandoned {
            out.extend_from_slice(&record.op.to_le_bytes());
            out.extend_from_slice(&record.checksum.to_le_bytes());
            out.extend_from_slice(&record.abandon.encode());
        }
        if let Some((checksum, view)) = self.cut_proof {
            out.extend_from_slice(&checksum.to_le_bytes());
            out.extend_from_slice(&view.to_le_bytes());
        }
        if let Some(record) = self.cut {
            out.extend_from_slice(&record.op.to_le_bytes());
            out.extend_from_slice(&record.cut.encode());
        }
    }

    fn holds_state(&self) -> bool {
        self.epoch != ConfigurationEpoch::STATIC || self.cut.is_some() || self.abandoned.is_some()
    }

    fn restore(&mut self, snapshot: &[u8]) -> Result<(), MachineRestoreError> {
        if snapshot.is_empty() {
            self.reset();
            return Ok(());
        }
        let malformed = MachineRestoreError {
            reason: "invalid handover decision or epoch",
        };
        let mut reader = LeCursor::new(snapshot);
        let epoch = ConfigurationEpoch::from(reader.u64().map_err(|_| malformed)?);
        let flags = reader.u8().map_err(|_| malformed)?;
        if flags & !(SNAPSHOT_FLAG_CONFIRMED | SNAPSHOT_FLAG_EXTENDED | SNAPSHOT_FLAG_CUT_PROOF)
            != 0
        {
            return Err(malformed);
        }
        let confirmed = flags & SNAPSHOT_FLAG_CONFIRMED != 0;
        let abandoned = if flags & SNAPSHOT_FLAG_EXTENDED != 0 {
            let op = reader.u64().map_err(|_| malformed)?;
            let checksum = reader.u128().map_err(|_| malformed)?;
            let abandon =
                GroupAbandon::try_from(reader.take(ABANDON_PAYLOAD_SIZE).map_err(|_| malformed)?)
                    .map_err(|_| malformed)?;
            if op == 0 || checksum == 0 || abandon.source_epoch != epoch {
                return Err(malformed);
            }
            Some(AppliedAbandon {
                op,
                abandon,
                checksum,
            })
        } else {
            None
        };
        let cut_proof = if flags & SNAPSHOT_FLAG_CUT_PROOF != 0 {
            let checksum = reader.u128().map_err(|_| malformed)?;
            if checksum == 0 {
                return Err(malformed);
            }
            Some((checksum, reader.u32().map_err(|_| malformed)?))
        } else {
            None
        };
        let cut = if reader.remaining().is_empty() {
            if confirmed || cut_proof.is_some() {
                return Err(malformed);
            }
            None
        } else {
            let op = reader.u64().map_err(|_| malformed)?;
            let cut = GroupCut::try_from(reader.remaining()).map_err(|_| malformed)?;
            let installed = if confirmed {
                cut.target.epoch()
            } else {
                cut.source_epoch
            };
            if op == 0
                || cut.authorized_op == 0
                || epoch != installed
                || abandoned.is_some_and(|record| {
                    !confirmed
                        || record.op <= op
                        || record.abandon.authorized_op <= cut.authorized_op
                })
            {
                return Err(malformed);
            }
            Some(AppliedCut { op, cut })
        };
        *self = Self {
            epoch,
            cut,
            confirmed,
            abandoned,
            cut_proof,
        };
        Ok(())
    }

    fn reset(&mut self) {
        *self = Self::default();
    }
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// The handover machine, `None` on a partition that does not register it.
    #[must_use]
    pub fn handover(&self) -> Option<&Handover> {
        self.state_machine::<Handover>(HANDOVER_MACHINE)
    }

    /// The cut that seals the source configuration: the committed one no
    /// target confirmed, else one the journal holds above the commit point.
    #[must_use]
    pub fn open_cut(&self) -> Option<GroupCut> {
        if let Some(open) = self.handover()?.open_cut() {
            return Some(open.cut);
        }
        let journal = &self.log.journal().inner;
        let uncommitted = self.consensus().commit_min().saturating_add(1)..;
        journal
            .command_ops_in(uncommitted)
            .into_iter()
            .find_map(|op| {
                let prepare = journal.repair_entry(op)?;
                let command =
                    MachineCommand::decode(prepare.as_slice().get(HEADER_SIZE..)?).ok()?;
                (command.kind == CUT_GROUP)
                    .then(|| GroupCut::try_from(command.payload).ok())
                    .flatten()
            })
    }

    /// Whether [`Self::open_cut`] would find a cut, without decoding the one
    /// it finds or collecting the uncommitted ops it scans. A send asks it on
    /// every pass, where the allocation of the full scan would show.
    #[must_use]
    pub(crate) fn has_open_cut(&self) -> bool {
        if self
            .handover()
            .is_some_and(|handover| handover.open_cut().is_some())
        {
            return true;
        }
        let matches = |body: &[u8]| {
            MachineCommand::decode(body).is_ok_and(|command| {
                command.kind == CUT_GROUP && GroupCut::try_from(command.payload).is_ok()
            })
        };
        self.log
            .journal()
            .inner
            .any_command(self.consensus().commit_min().saturating_add(1), matches)
    }

    /// Return the operation and its authenticated checksum and view across checkpoint installation.
    #[must_use]
    pub fn committed_cut(&self) -> Option<(AppliedCut, u128, u32)> {
        let handover = self.handover()?;
        let applied = handover.last_cut()?;
        let (checksum, view) = handover.cut_proof.or_else(|| {
            let header = self.log.journal().inner.header_by_op(applied.op)?;
            Some((header.checksum, header.view))
        })?;
        Some((applied, checksum, view))
    }

    /// Whether a restarted copy would still prove the committed cut. This is
    /// what an ack of the cut promises, but a copy can apply the cut before
    /// it acks it.
    #[must_use]
    pub fn cut_survives_restart(&self) -> bool {
        self.wal_keeps_log_view()
            && self
                .handover()
                .and_then(Handover::open_cut)
                .is_some_and(|cut| {
                    self.persistence
                        .as_ref()
                        .is_none_or(|wal| wal.is_durable_through(cut.op))
                })
    }

    /// Advance to the cut directly when every entry in `(fence_floor, cut_op]`
    /// is resident and chains cleanly from `cut_checksum`. Otherwise, on a
    /// replica that is not acting as a normal primary, install a cut-anchored
    /// proof fence over `(fence_floor, cut_op]` and advance `commit_max` only
    /// when no resident entry contradicts `cut_checksum`, so repair fetches
    /// missing ops without applying unproven entries or letting a former
    /// primary stamp `cut_op` onto divergent writes.
    pub fn commit_through_cut(&mut self, cut_op: u64, cut_checksum: u128) -> bool {
        if cut_checksum == CHECKSUM_UNSEALED || cut_op <= self.consensus().commit_min() {
            return false;
        }
        let acting_primary = self.consensus().is_primary() && self.consensus().is_normal();
        if !acting_primary
            && self.has_cut_fence(cut_op, cut_checksum)
            && self.consensus().commit_max() >= cut_op
        {
            return true;
        }
        let first = self.fence_floor().saturating_add(1);
        let mut needs_fence = self.view_fenced() && !self.has_cut_fence(cut_op, cut_checksum);
        let mut contradicted = false;
        if first <= cut_op {
            let journal = &self.log.journal().inner;
            let mut expected = cut_checksum;
            for op in (first..=cut_op).rev() {
                let Some(header) = journal.header_by_op(op) else {
                    needs_fence = true;
                    break;
                };
                if header.checksum != expected {
                    needs_fence = true;
                    contradicted = true;
                    break;
                }
                expected = header.parent;
            }
        }
        if acting_primary && needs_fence {
            return false;
        }
        self.remember_cut_fence(cut_op, cut_checksum);
        if needs_fence {
            self.fence_cut_window(cut_op, cut_checksum);
            if contradicted {
                return false;
            }
        }
        self.consensus().advance_commit_max(cut_op);
        true
    }

    /// Whether this copy runs in a configuration epoch its handover state has
    /// not confirmed yet, even without an open cut in local history.
    #[must_use]
    pub fn awaiting_epoch_confirmation(&self) -> bool {
        self.handover().is_some_and(|handover| {
            handover.epoch() != ConfigurationEpoch::from(self.consensus().configuration_epoch())
        })
    }

    /// Whether handover state blocks reads and authority lookups on this copy:
    /// either a cut sealed this source or its configuration epoch has not been
    /// confirmed yet.
    #[must_use]
    pub fn handover_blocks_reads(&self) -> bool {
        self.handover().is_some_and(|handover| {
            let epoch = ConfigurationEpoch::from(self.consensus().configuration_epoch());
            handover
                .open_cut()
                .is_some_and(|open| open.cut.source_epoch == epoch)
                || handover.epoch() != epoch
        })
    }

    /// Why the primary refuses `message` while its group moves, if it does.
    /// The source takes nothing after its cut, the target nothing but the
    /// cut's confirmation, and a draining source nothing but the cut.
    pub(crate) fn handover_refusal(
        &self,
        message: &Message<RoutedRequestHeader>,
    ) -> Option<&'static str> {
        let handover = self.handover()?;
        let command = (message.header().operation == Operation::StateMachineCommand)
            .then(|| MachineCommand::decode(message.body()).ok())
            .flatten();
        let epoch = ConfigurationEpoch::from(self.consensus().configuration_epoch());
        if let Some(cut) = self.open_cut() {
            if epoch == cut.target.epoch() {
                let confirms = command.is_some_and(|command| {
                    command.kind == CONFIRM_GROUP
                        && GroupConfirm::try_from(command.payload) == Ok(cut.confirm())
                });
                return (!confirms).then_some("partition group waits for its move's confirmation");
            }
            return Some("partition group sealed its configuration for a move");
        }
        if handover.epoch() != epoch {
            return Some("partition group has not confirmed its configuration epoch");
        }
        if let Some(command) = command
            && command.kind == ABANDON_MOVE
        {
            let accepted = GroupAbandon::try_from(command.payload).is_ok_and(|abandon| {
                abandon.namespace == self.consensus().group()
                    && abandon.incarnation == self.created_revision()
                    && abandon.source_epoch == epoch
                    && handover.accepts(abandon.authorized_op)
            });
            return (!accepted).then_some("invalid or obsolete move cancellation");
        }
        let cuts = command.is_some_and(|command| command.kind == CUT_GROUP);
        if let Some(command) = command
            && cuts
            && GroupCut::try_from(command.payload)
                .ok()
                .is_none_or(|cut| cut.source_epoch != epoch || !handover.accepts(cut.authorized_op))
        {
            return Some("invalid or obsolete partition cut");
        }
        match (self.handover_drain, cuts) {
            (Some(_), false) => Some("partition group drains for a move"),
            (Some(deadline), true)
                if self.consensus().message_bus().monotonic_now() >= deadline =>
            {
                Some("the partition drain deadline has passed")
            }
            (None, true) => Some("a cut needs a drained partition group"),
            _ => None,
        }
    }

    /// Close admission to writes so the accepted ones settle before the cut.
    /// `deadline` is on the bus's monotonic clock.
    pub const fn begin_handover_drain(&mut self, deadline: Instant) {
        self.handover_drain = Some(deadline);
    }

    /// Admit writes again, after a drain gave up, its cut committed or the replica left the source.
    pub const fn end_handover_drain(&mut self) {
        self.handover_drain = None;
    }

    /// When the drain that [`Self::begin_handover_drain`] began gives up, on
    /// the bus's monotonic clock: the cut is refused from then on. `None`
    /// while no drain runs.
    #[must_use]
    pub const fn handover_drain_deadline(&self) -> Option<Instant> {
        self.handover_drain
    }

    /// Whether this primary refuses a transfer of its primary only until its
    /// move goes on: the drain runs, a cut is open, or the target epoch awaits
    /// confirmation without an open cut.
    #[must_use]
    pub fn move_refuses_transfer(&self) -> bool {
        let consensus = self.consensus();
        consensus.is_primary()
            && consensus.is_normal()
            && !consensus.has_ceded_primaryship()
            && (self.handover_drain.is_some()
                || self.open_cut().is_some()
                || self.awaiting_epoch_confirmation())
    }

    /// # Errors
    /// Returns the first evicted segment this copy cannot verify, or an unverified root.
    pub fn handover_store_check(
        &self,
    ) -> impl Future<Output = Result<(), PartitionStoreBlocker>> + 'static + use<B, SB> {
        let probe = self.handover_store_probe();
        async move { probe.check(&mut HandoverVersions::default()).await }
    }

    /// A cut must wait for the readiness scan of its evicted prefix.
    #[must_use]
    pub fn handover_scans_evicted_files(&self) -> bool {
        self.log
            .segments()
            .first()
            .is_some_and(|segment| segment.location == SegmentLocation::Remote)
            && self.remote_segments().is_some()
    }

    /// Capture the evicted history for a background store probe.
    #[must_use]
    pub fn handover_store_probe(&self) -> HandoverStoreProbe {
        let remote = self.remote_segments().cloned();
        let prefix = self.object_prefix();
        let records = self
            .log
            .segments()
            .iter()
            .filter(|segment| segment.location == SegmentLocation::Remote)
            .map(|segment| {
                self.sealed_segment_record(segment.start_offset).ok_or(
                    PartitionStoreBlocker::UnreadableSegment {
                        start_offset: segment.start_offset,
                    },
                )
            })
            .collect::<Result<Vec<_>, _>>();
        HandoverStoreProbe {
            remote,
            prefix,
            records,
        }
    }

    /// The confirmed cut, for this copy to report to metadata as its witness.
    /// `None` until the confirmation and this copy's current view and
    /// configuration are durable on disk, and while history is busy, changing,
    /// or awaits a state transfer.
    #[must_use]
    pub fn witnessed_cut(&self) -> Option<AppliedCut> {
        if self.history_is_busy()
            || self.read_history_is_changing()
            || self.requires_state_transfer()
            || self.consensus().needs_superblock_persist()
            || !self.wal_keeps_log_view()
        {
            return None;
        }
        let confirmed = self.handover()?.confirmed_cut()?;
        let confirm_op = confirmed.op.checked_add(1)?;
        self.persistence
            .as_ref()
            .is_none_or(|wal| wal.is_durable_through(confirm_op))
            .then_some(confirmed)
    }

    /// Whether this copy is the source of a committed cut that it has not
    /// left. The target serves the partition from the cut on, so this copy
    /// serves no read either.
    #[must_use]
    pub fn sealed_source(&self) -> bool {
        self.handover()
            .and_then(Handover::open_cut)
            .is_some_and(|open| {
                ConfigurationEpoch::from(self.consensus().configuration_epoch())
                    == open.cut.source_epoch
            })
    }

    /// Whether this copy is a sealed source, see [`Self::sealed_source`], that
    /// the target of its cut leaves out, so it never leads the partition again.
    #[must_use]
    pub fn sealed_source_left_out(&self) -> bool {
        let own = self.consensus().node_id();
        self.sealed_source()
            && self
                .handover()
                .and_then(Handover::open_cut)
                .is_some_and(|open| open.cut.target.members().member(own).is_none())
    }

    /// Records the applied prefix that learner `node` confirmed on `link_epoch`,
    /// ignoring stale epochs that no longer match the current link.
    pub fn note_staged(&self, node: u8, op: u64, link_epoch: u32) {
        let bus = self.consensus().message_bus();
        if bus.replica_link_epoch(node) != Some(link_epoch) {
            return;
        }
        let now = bus.monotonic_now();
        let mut staged = self.staged_learners.borrow_mut();
        let map = staged.get_or_insert_default();
        match map.get_mut(&node) {
            Some(entry) if entry.link_epoch == link_epoch => {
                entry.through = entry.through.max(op);
                entry.observed_at = now;
            }
            _ => {
                let _: Option<StagedLearner> = map.insert(
                    node,
                    StagedLearner {
                        through: op,
                        link_epoch,
                        observed_at: now,
                    },
                );
            }
        }
    }

    /// Forgets any staging progress recorded for learner `node`.
    pub fn clear_staged(&self, node: u8) {
        self.retain_staged(|staged| staged != node);
    }

    /// An empty prefix only confirms an empty group, even within the lag.
    /// A report from an earlier link incarnation or older than `max_age` does not count.
    #[must_use]
    pub fn learner_staged(&self, node: u8, lag: u64, max_age: Duration) -> bool {
        let bus = self.consensus().message_bus();
        let Some(link_epoch) = bus.replica_link_epoch(node) else {
            return false;
        };
        let now = bus.monotonic_now();
        let commit = self.consensus().commit_min();
        self.staged_learners
            .borrow()
            .as_ref()
            .and_then(|staged| staged.get(&node))
            .is_some_and(|entry| {
                entry.link_epoch == link_epoch
                    && now.saturating_duration_since(entry.observed_at) <= max_age
                    && (commit == 0
                        || (entry.through > 0 && entry.through.saturating_add(lag) >= commit))
            })
    }

    /// Forgets the progress of every node `stages` no longer names.
    pub fn retain_staged(&self, stages: impl Fn(u8) -> bool) {
        let mut progress = self.staged_learners.borrow_mut();
        if let Some(learners) = progress.as_mut() {
            learners.retain(|node, _| stages(*node));
            if learners.is_empty() {
                *progress = None;
            }
        }
    }

    /// Whether every write the source accepted settled, so its cut can follow.
    #[must_use]
    pub fn handover_drained(&self) -> bool {
        let consensus = self.consensus();
        consensus.commit_min() == consensus.sequencer().current_sequence()
            && consensus.with_pipeline(LocalPipeline::is_empty)
            && !self.history_is_busy()
            && !self.local_expiry_pending()
    }

    /// A request committing `cut`, for the drained primary's `on_request`.
    ///
    /// # Errors
    /// Returns an error when the command exceeds the command size limit,
    /// which a cut of at most [`REPLICAS_MAX`] members never does.
    pub fn cut_request(
        &self,
        cut: &GroupCut,
        request: u64,
    ) -> Result<Message<RoutedRequestHeader>, CommandEncodeError> {
        self.command_request(CUT_GROUP, &cut.encode(), request)
    }

    /// A request committing the confirmation of `cut`, for the target's
    /// first primary.
    ///
    /// # Errors
    /// As [`Self::cut_request`].
    pub fn confirm_request(
        &self,
        cut: &GroupCut,
        request: u64,
    ) -> Result<Message<RoutedRequestHeader>, CommandEncodeError> {
        self.command_request(CONFIRM_GROUP, &cut.confirm().encode(), request)
    }

    /// A request committing the explicit abandonment of a move in the source
    /// partition log.
    ///
    /// # Errors
    /// As [`Self::cut_request`].
    pub fn abandon_request(
        &self,
        abandon: &GroupAbandon,
        request: u64,
    ) -> Result<Message<RoutedRequestHeader>, CommandEncodeError> {
        self.command_request(ABANDON_MOVE, &abandon.encode(), request)
    }
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus + Clone,
    SB: SuperblockStore,
{
    /// Enter the target of the cut this replica committed, at `target_view`,
    /// the first view of the target that metadata recorded with the cut.
    /// The caller persists the superblock before the replica votes, as for
    /// any view change. Entry drops what the replica holds for the source:
    /// the view-change frames that wait for history writes, which count the
    /// source's views and members, the object store work it began as a
    /// source primary, whose view can have the number of the target view,
    /// and the transfers it serves, which name their peers as the source does.
    ///
    /// # Errors
    /// If no cut is open, this replica already left the source, or consensus
    /// refuses the entry.
    pub fn enter_cut_target(&mut self, target_view: u32) -> Result<GroupCut, HandoverEntryError> {
        let open = self
            .handover()
            .and_then(Handover::open_cut)
            .ok_or(HandoverEntryError::NoOpenCut)?;
        let installed = ConfigurationEpoch::from(self.consensus().configuration_epoch());
        if installed != open.cut.source_epoch {
            return Err(HandoverEntryError::NotInSource {
                installed,
                source: open.cut.source_epoch,
            });
        }
        self.consensus_mut()
            .enter_configuration(open.cut.target, target_view)?;
        self.clear_cut_fence();
        self.drop_old_epoch_views();
        self.drop_tier_work_of_view();
        self.drop_served_transfers();
        // The open cut seals the group until its confirmation, so the drain is over.
        self.end_handover_drain();
        self.publish_poll_visibility();
        Ok(open.cut)
    }
}
