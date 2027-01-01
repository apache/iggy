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

use crate::{
    AuthorizedTransition, ConfigurationEpoch, ConfigurationMismatch, GroupAuthority,
    GroupConfiguration, HistoryCertificate, Learner, REPLICAS_MAX, RecordedConfiguration,
    ReplicaSet, RestoredRole, VsrState,
};
use iggy_binary_protocol::PrepareHeader;
use iggy_common::{ReplicaEndpoint, StorageIncarnation, calculate_checksum};
use serde::{Deserialize, Serialize};
use server_common::replica_endpoint::{MAX_ENDPOINT_LEN, decode_endpoint, encode_endpoint};
use server_common::sharding::METADATA_GROUP;
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::{error::Error, fmt};
use strum::IntoStaticStr;

/// "MBST".
const MAGIC: u32 = 0x4D42_5354;
const IP_VERSION: u16 = 1;
const VERSION: u16 = 2;
/// Layout 2 with the cancelled phase, which readers of layouts 1 and 2 refuse
/// as unsupported instead of reading phase 3 as damage.
const CANCELLED_VERSION: u16 = 3;
const METADATA_TARGET_CONTEXT: &str = "apache.iggy metadata target v1";
/// Magic, version, cluster, node, operation, primary, phase, cut op, cut
/// view, target view, confirm op and directory revision.
const FIXED_LEN: usize = 4 + 2 + 16 + 1 + 8 + 1 + 1 + 8 + 4 + 4 + 8 + 8;
/// Epoch and member count.
const CONFIGURATION_HEADER_LEN: usize = 8 + 1;
/// Node and storage incarnation.
const MEMBER_LEN: usize = 1 + 16;
/// Slot, largest encoded endpoint, storage incarnation, certificate flag and digest.
const MAX_VOTER_LEN: usize = 1 + MAX_ENDPOINT_LEN + 16 + 1 + 32;
const CHECKSUM_LEN: usize = 8;
const PHASE_AUTHORIZED: u8 = 0;
const PHASE_CUT: u8 = 1;
const PHASE_CONFIRMED: u8 = 2;
const PHASE_CANCELLED: u8 = 3;
const FAMILY_IPV4: u8 = 4;
const FAMILY_IPV6: u8 = 6;

/// What one node stores on its own disk about a transition of the metadata
/// group's voters, so it rebuilds its role and the target's entry without
/// reading metadata after the source group closes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataBootstrap {
    /// Cluster identity to which the bootstrap record belongs.
    pub cluster: u128,
    /// The node whose disk holds this record.
    pub node: u8,
    /// The metadata op that authorized the transition.
    pub operation_id: u64,
    /// The last configuration the source group knew.
    pub source: GroupConfiguration,
    /// Configuration the authorized transition installs.
    pub target: GroupConfiguration,
    /// The target voter that leads the target first.
    pub primary: u8,
    /// Durable progress of the metadata transition.
    pub phase: BootstrapPhase,
    /// The metadata op that committed `endpoints`.
    pub directory_revision: u64,
    /// How to reach each target voter, sorted by slot.
    pub endpoints: Vec<BootstrapEndpoint>,
}

/// How far the transition had gone when this node last wrote its record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum BootstrapPhase {
    /// Metadata authorized the target. The source group still serves.
    #[serde(rename = "Staging")]
    Authorized,
    /// The source committed its terminal record at `cut_op`.
    #[serde(rename = "CutCommitted")]
    Cut {
        /// Op at which the source committed its terminal record.
        cut_op: u64,
        /// Source view in which the cut was committed.
        cut_view: u32,
        /// First view of the target configuration.
        target_view: u32,
    },
    /// The target confirmed itself at `confirm_op`.
    Confirmed {
        /// Op at which the source committed its terminal record.
        cut_op: u64,
        /// First view of the target configuration.
        target_view: u32,
        /// Op at which the target confirmed the transition.
        confirm_op: u64,
    },
    /// The authorized transition was cancelled before committing a cut.
    Cancelled,
}

/// The replica endpoint of one target voter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootstrapEndpoint {
    /// Node slot of the target voter.
    pub slot: u8,
    /// Replica address to dial for this slot.
    pub endpoint: ReplicaEndpoint,
    /// Storage identity bound to the target voter.
    pub storage_incarnation: StorageIncarnation,
    /// SHA-256 of the replica certificate pinned to the slot, when replica
    /// TLS pins one.
    pub certificate: Option<[u8; 32]>,
}

/// The role this node takes in the metadata group at boot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetadataRestore {
    /// No transition ever reached this disk, so the static roster's epoch 0 holds.
    Static,
    /// Votes in `configuration`. `entry_view` is the view it enters the
    /// target at when its superblock still records the source.
    Voter {
        /// Configuration in which the restored node votes.
        configuration: GroupConfiguration,
        /// View to enter when the superblock still records the source.
        entry_view: Option<u32>,
    },
    /// Copies the source without a vote until the cut lets it enter the
    /// target of `target_epoch`.
    Learner {
        /// Configuration whose history the learner follows.
        source: GroupConfiguration,
        /// Node and disk identity of the learner.
        learner: Learner,
        /// Target epoch the learner is preparing to enter.
        target_epoch: ConfigurationEpoch,
    },
    /// Left the metadata group and never votes in it again.
    Retiring,
    /// The superblock records a dynamic epoch whose bootstrap record is gone.
    /// The node stays discoverable for repair and opens no group.
    Repair {
        /// Epoch in the surviving superblock.
        recorded: ConfigurationEpoch,
    },
}

/// One way the configured roster disagrees with the durable metadata voters.
/// None of them adds a vote or blocks boot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RosterDivergence {
    /// No roster is configured.
    Missing,
    /// The configured roster lists no node.
    Empty,
    /// The roster lists the voters in another order.
    Reordered {
        /// Configured node slots in roster order.
        roster: Vec<u8>,
        /// Committed voter slots in member order.
        voters: Vec<u8>,
    },
    /// The roster lists nodes that are not voters.
    NotVoters {
        /// Node slots that differ between the roster and the voter set.
        nodes: Vec<u8>,
    },
    /// The roster omits voters.
    Omitted {
        /// Node slots that differ between the roster and the voter set.
        nodes: Vec<u8>,
    },
}

/// Why a bootstrap record cannot be read or trusted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetadataBootstrapError {
    /// The bytes do not verify as any record this release writes.
    Corrupt,
    /// The on-disk format version is unsupported.
    UnsupportedVersion {
        /// Version recorded on disk.
        version: u16,
    },
    /// The bootstrap record belongs to a different cluster.
    Cluster {
        /// Configured cluster identity.
        expected: u128,
        /// Cluster identity recorded on disk.
        found: u128,
    },
    /// The bootstrap record belongs to a different node.
    Node {
        /// Local node slot.
        expected: u8,
        /// Node slot recorded on disk.
        found: u8,
    },
    /// The source's op at the cut is not the terminal record this node stored.
    TerminalRecord {
        /// Op at which the source committed its terminal record.
        cut_op: u64,
    },
    /// The stored configuration does not match the authorized one.
    Configuration(ConfigurationMismatch),
}

impl MetadataBootstrap {
    /// The longest record: two configurations and a directory of every slot.
    pub const MAX_ENCODED_LEN: usize = FIXED_LEN
        + 2 * (CONFIGURATION_HEADER_LEN + REPLICAS_MAX * MEMBER_LEN)
        + 1
        + REPLICAS_MAX * MAX_VOTER_LEN
        + CHECKSUM_LEN;

    /// The configuration whose voters vote now: the source until the cut,
    /// the target from it on.
    #[must_use]
    pub const fn in_force(&self) -> GroupConfiguration {
        match self.phase {
            BootstrapPhase::Authorized | BootstrapPhase::Cancelled => self.source,
            BootstrapPhase::Cut { .. } | BootstrapPhase::Confirmed { .. } => self.target,
        }
    }

    /// The op past which a source copy never replays. `None` before the cut.
    #[must_use]
    pub const fn replay_limit(&self) -> Option<u64> {
        match self.phase {
            BootstrapPhase::Authorized | BootstrapPhase::Cancelled => None,
            BootstrapPhase::Cut { cut_op, .. } | BootstrapPhase::Confirmed { cut_op, .. } => {
                Some(cut_op)
            }
        }
    }

    /// Where the boot truncates the WAL when [`Self::interrupted_entry`] proves
    /// the entry by a checkpoint past the cut: the lowest entry past the cut
    /// from an epoch older than the target. `None` when the WAL stays whole.
    ///
    /// Only the target prepares past the cut, so an entry there of an older
    /// epoch is a source prepare that never committed. A state transfer
    /// installs a checkpoint past the cut without removing such entries, and a
    /// log of the target view that holds them disagrees with the logs of the
    /// target at the same view, the entry at the checkpoint op included.
    #[must_use]
    pub fn dead_source_entries(
        &self,
        checkpoint_op: u64,
        headers: &[PrepareHeader],
    ) -> Option<u64> {
        let cut_op = self.replay_limit()?;
        if checkpoint_op <= cut_op {
            return None;
        }
        let target_epoch = u64::from(self.target.epoch());
        headers
            .iter()
            .filter(|header| header.op > cut_op && header.configuration_epoch < target_epoch)
            .map(|header| header.op)
            .min()
    }

    /// The superblock record that this node left unwritten when it stopped right
    /// after it entered the target, `None` when its disk does not prove the entry.
    /// `recorded` is the record on disk, `checkpoint` the op and the checksum of
    /// its snapshot, and `headers` its WAL.
    ///
    /// Only the target prepares past the cut, so a snapshot or an entry there
    /// proves the entry. The views of `recorded` belong to the source. They can be
    /// above every view of the target, where a log that claims one would outrank
    /// the logs that hold what the target committed.
    #[must_use]
    pub fn interrupted_entry(
        &self,
        recorded: Option<&VsrState>,
        checkpoint: (u64, u128),
        headers: &[PrepareHeader],
    ) -> Option<VsrState> {
        let (cut_op, target_view) = match self.phase {
            BootstrapPhase::Authorized | BootstrapPhase::Cancelled => return None,
            BootstrapPhase::Cut {
                cut_op,
                target_view,
                ..
            }
            | BootstrapPhase::Confirmed {
                cut_op,
                target_view,
                ..
            } => (cut_op, target_view),
        };
        let (checkpoint_op, checkpoint_checksum) = checkpoint;
        let target_epoch = u64::from(self.target.epoch());
        let entered = checkpoint_op > cut_op
            || headers
                .iter()
                .any(|header| header.op > cut_op && header.configuration_epoch == target_epoch);
        if !entered {
            return None;
        }
        // A WAL that lost the cut proves no log, so it stays without a certificate.
        let certificate = if checkpoint_op >= cut_op {
            Some(HistoryCertificate::new(target_view, checkpoint_op, 0))
        } else {
            headers
                .iter()
                .find(|header| header.op == cut_op)
                .map(|cut| HistoryCertificate::new(target_view, cut_op, cut.checksum))
        };
        Some(
            VsrState {
                // The dropped entries can include prepares this node acknowledged.
                storage_recovering: recorded.is_some_and(|state| state.storage_recovering)
                    || self.dead_source_entries(checkpoint_op, headers).is_some(),
                cluster: self.cluster,
                replica_id: self.node,
                replica_count: self.target.members().len(),
                view: target_view,
                log_view: target_view,
                commit_max: recorded
                    .map_or(0, |state| state.commit_max)
                    .max(cut_op)
                    .max(checkpoint_op),
                checkpoint_op,
                checkpoint_checksum,
                offset_frontier: 0,
                offset_reserved: 0,
                adopted_view: None,
                configuration: Some(Box::new(RecordedConfiguration {
                    group: METADATA_GROUP,
                    partition_incarnation: 0,
                    configuration: self.target,
                })),
            }
            .with_history_certificate(certificate),
        )
    }

    /// The digest the source's terminal record carries for this target.
    #[must_use]
    pub fn target_digest(&self) -> u128 {
        metadata_target_digest(
            u64::from(self.target.epoch()),
            self.target.members().nodes(),
            self.target.incarnations(),
            self.primary,
        )
    }

    /// Check the terminal record a source copy replayed at `cut_op`.
    ///
    /// # Errors
    /// If the record is not cut yet, or the replayed record is at another
    /// op, names another source epoch, another target or another view.
    pub fn verify_terminal(
        &self,
        cut_op: u64,
        source_epoch: u64,
        target_digest: u128,
        cut_view: u32,
    ) -> Result<(), MetadataBootstrapError> {
        let (expected_op, expected_view) = match self.phase {
            BootstrapPhase::Cut {
                cut_op: recorded_op,
                cut_view: recorded_view,
                ..
            } => (recorded_op, Some(recorded_view)),
            BootstrapPhase::Confirmed {
                cut_op: recorded_op,
                ..
            } => (recorded_op, None),
            BootstrapPhase::Authorized | BootstrapPhase::Cancelled => {
                return Err(MetadataBootstrapError::TerminalRecord { cut_op });
            }
        };
        if expected_op != cut_op
            || u64::from(self.source.epoch()) != source_epoch
            || self.target_digest() != target_digest
            || expected_view.is_some_and(|view| view != cut_view)
        {
            return Err(MetadataBootstrapError::TerminalRecord { cut_op });
        }
        Ok(())
    }

    fn restore_cancelled(
        &self,
        node: u8,
        storage: StorageIncarnation,
        recorded: Option<&RecordedConfiguration>,
    ) -> Result<MetadataRestore, ConfigurationMismatch> {
        if self.source.members().member(node).is_some() {
            let authority = GroupAuthority {
                group: METADATA_GROUP,
                partition_incarnation: 0,
                committed: self.source,
                transition: None,
            };
            return Ok(match authority.restore(node, storage, recorded)? {
                RestoredRole::Voter(configuration) => MetadataRestore::Voter {
                    configuration,
                    entry_view: None,
                },
                RestoredRole::Learner(source) => MetadataRestore::Learner {
                    source,
                    learner: Learner {
                        node,
                        incarnation: storage,
                    },
                    target_epoch: self.source.epoch(),
                },
                RestoredRole::Retiring => MetadataRestore::Retiring,
            });
        }
        if self.target.members().member(node).is_some() {
            self.target.binds(node, storage)?;
            return Ok(MetadataRestore::Learner {
                source: self.source,
                learner: Learner {
                    node,
                    incarnation: storage,
                },
                target_epoch: self.source.epoch(),
            });
        }
        Ok(MetadataRestore::Retiring)
    }

    /// The role this node takes in the metadata group, given the record of
    /// its superblock. `bootstrap` is `None` when no record is on disk and
    /// `recorded` is `None` for a superblock of the static epoch.
    ///
    /// # Errors
    /// If the superblock belongs to another group, names an epoch neither
    /// configuration holds or differs from the one of its epoch, or if the
    /// configuration this node takes a role in binds another disk to it.
    pub fn restore(
        bootstrap: Option<&Self>,
        node: u8,
        storage: StorageIncarnation,
        recorded: Option<&RecordedConfiguration>,
    ) -> Result<MetadataRestore, ConfigurationMismatch> {
        if let Some(recorded) = recorded {
            if recorded.group != METADATA_GROUP {
                return Err(ConfigurationMismatch::Group {
                    expected: METADATA_GROUP,
                    recorded: recorded.group,
                });
            }
            if recorded.partition_incarnation != 0 {
                return Err(ConfigurationMismatch::PartitionIncarnation {
                    expected: 0,
                    recorded: recorded.partition_incarnation,
                });
            }
        }
        let recorded_epoch = recorded.map_or(ConfigurationEpoch::STATIC, |recorded| {
            recorded.configuration.epoch()
        });
        let Some(bootstrap) = bootstrap else {
            if recorded_epoch == ConfigurationEpoch::STATIC {
                return Ok(MetadataRestore::Static);
            }
            return Ok(MetadataRestore::Repair {
                recorded: recorded_epoch,
            });
        };
        let target = bootstrap.target;
        if bootstrap.phase == BootstrapPhase::Cancelled {
            return bootstrap.restore_cancelled(node, storage, recorded);
        }
        let target_view = match bootstrap.phase {
            BootstrapPhase::Authorized | BootstrapPhase::Cancelled => None,
            BootstrapPhase::Cut { target_view, .. }
            | BootstrapPhase::Confirmed { target_view, .. } => Some(target_view),
        };
        let authority = GroupAuthority {
            group: METADATA_GROUP,
            partition_incarnation: 0,
            committed: bootstrap.source,
            transition: Some(AuthorizedTransition {
                target,
                cut_committed: target_view.is_some(),
            }),
        };
        let Some(target_view) = target_view else {
            return Ok(match authority.restore(node, storage, recorded)? {
                RestoredRole::Voter(configuration) => MetadataRestore::Voter {
                    configuration,
                    entry_view: None,
                },
                RestoredRole::Learner(source) => MetadataRestore::Learner {
                    source,
                    learner: Learner {
                        node,
                        incarnation: storage,
                    },
                    target_epoch: target.epoch(),
                },
                RestoredRole::Retiring => MetadataRestore::Retiring,
            });
        };
        if recorded_epoch > target.epoch() {
            return Err(ConfigurationMismatch::Epoch {
                expected: target.epoch(),
                recorded: recorded_epoch,
            });
        }
        let named =
            |configuration: &GroupConfiguration| configuration.members().member(node).is_some();
        if !named(&bootstrap.source) && !named(&target) {
            // A learner that only follows the voters.
            let followed = if recorded_epoch == target.epoch() {
                target
            } else {
                bootstrap.source
            };
            if recorded_epoch == followed.epoch() {
                followed.matches(recorded.map(|recorded| &recorded.configuration))?;
            }
            return Ok(MetadataRestore::Learner {
                source: followed,
                learner: Learner {
                    node,
                    incarnation: storage,
                },
                target_epoch: target.epoch(),
            });
        }
        let _: RestoredRole = authority.restore(node, storage, recorded)?;
        if !named(&target) {
            return Ok(MetadataRestore::Retiring);
        }
        target.binds(node, storage)?;
        let entry_view = (recorded_epoch < target.epoch()).then_some(target_view);
        Ok(MetadataRestore::Voter {
            configuration: target,
            entry_view,
        })
    }

    /// Every way `roster` disagrees with the voters of the configuration this
    /// record leaves in force. `None` is a roster no source configured.
    #[must_use]
    pub fn roster_divergences(&self, roster: Option<&[u8]>) -> Vec<RosterDivergence> {
        let members = self.in_force().members();
        let voters = members.nodes();
        let Some(roster) = roster else {
            return vec![RosterDivergence::Missing];
        };
        if roster.is_empty() {
            return vec![RosterDivergence::Empty];
        }
        let not_voters: Vec<u8> = roster
            .iter()
            .filter(|node| !voters.contains(node))
            .copied()
            .collect();
        let omitted: Vec<u8> = voters
            .iter()
            .filter(|node| !roster.contains(node))
            .copied()
            .collect();
        let mut divergences = Vec::new();
        if not_voters.is_empty() && omitted.is_empty() && roster != voters {
            divergences.push(RosterDivergence::Reordered {
                roster: roster.to_vec(),
                voters: voters.to_vec(),
            });
        }
        if !not_voters.is_empty() {
            divergences.push(RosterDivergence::NotVoters { nodes: not_voters });
        }
        if !omitted.is_empty() {
            divergences.push(RosterDivergence::Omitted { nodes: omitted });
        }
        divergences
    }

    /// Encode the bootstrap record with its integrity checksum.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let (phase, cut_op, cut_view, target_view, confirm_op) = match self.phase {
            BootstrapPhase::Authorized => (PHASE_AUTHORIZED, 0, 0, 0, 0),
            BootstrapPhase::Cancelled => (PHASE_CANCELLED, 0, 0, 0, 0),
            BootstrapPhase::Cut {
                cut_op,
                cut_view,
                target_view,
            } => (PHASE_CUT, cut_op, cut_view, target_view, 0),
            BootstrapPhase::Confirmed {
                cut_op,
                target_view,
                confirm_op,
            } => (PHASE_CONFIRMED, cut_op, 0, target_view, confirm_op),
        };
        let mut bytes = Vec::with_capacity(
            FIXED_LEN
                + 2 * (CONFIGURATION_HEADER_LEN + REPLICAS_MAX * MEMBER_LEN)
                + 1
                + self.endpoints.len() * MAX_VOTER_LEN
                + CHECKSUM_LEN,
        );
        let version = if self.phase == BootstrapPhase::Cancelled {
            CANCELLED_VERSION
        } else {
            VERSION
        };
        bytes.extend_from_slice(&MAGIC.to_le_bytes());
        bytes.extend_from_slice(&version.to_le_bytes());
        bytes.extend_from_slice(&self.cluster.to_le_bytes());
        bytes.push(self.node);
        bytes.extend_from_slice(&self.operation_id.to_le_bytes());
        bytes.push(self.primary);
        bytes.push(phase);
        bytes.extend_from_slice(&cut_op.to_le_bytes());
        bytes.extend_from_slice(&cut_view.to_le_bytes());
        bytes.extend_from_slice(&target_view.to_le_bytes());
        bytes.extend_from_slice(&confirm_op.to_le_bytes());
        bytes.extend_from_slice(&self.directory_revision.to_le_bytes());
        for configuration in [&self.source, &self.target] {
            let members = configuration.members();
            bytes.extend_from_slice(&u64::from(configuration.epoch()).to_le_bytes());
            bytes.push(members.len());
            for (node, incarnation) in members.nodes().iter().zip(configuration.incarnations()) {
                bytes.push(*node);
                bytes.extend_from_slice(&u128::from(*incarnation).to_le_bytes());
            }
        }
        bytes.push(u8::try_from(self.endpoints.len()).unwrap_or(u8::MAX));
        for endpoint in &self.endpoints {
            bytes.push(endpoint.slot);
            encode_endpoint(&mut bytes, &endpoint.endpoint);
            bytes.extend_from_slice(&u128::from(endpoint.storage_incarnation).to_le_bytes());
            bytes.push(u8::from(endpoint.certificate.is_some()));
            bytes.extend_from_slice(&endpoint.certificate.unwrap_or_default());
        }
        let checksum = calculate_checksum(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        bytes
    }

    /// # Errors
    /// [`MetadataBootstrapError::Corrupt`] for bytes that do not verify,
    /// [`MetadataBootstrapError::UnsupportedVersion`] for a later layout.
    pub fn decode(bytes: &[u8]) -> Result<Self, MetadataBootstrapError> {
        let Some(checksum_offset) = bytes
            .len()
            .checked_sub(CHECKSUM_LEN)
            .filter(|offset| *offset >= FIXED_LEN)
        else {
            return Err(MetadataBootstrapError::Corrupt);
        };
        let (body, checksum) = bytes.split_at(checksum_offset);
        if checksum != calculate_checksum(body).to_le_bytes() {
            return Err(MetadataBootstrapError::Corrupt);
        }
        let mut reader = Reader { bytes: body };
        if reader.u32() != Some(MAGIC) {
            return Err(MetadataBootstrapError::Corrupt);
        }
        let version = reader.u16().ok_or(MetadataBootstrapError::Corrupt)?;
        if !matches!(version, IP_VERSION | VERSION | CANCELLED_VERSION) {
            return Err(MetadataBootstrapError::UnsupportedVersion { version });
        }
        Self::decode_fields(&mut reader, version)
            .filter(|_| reader.bytes.is_empty())
            .ok_or(MetadataBootstrapError::Corrupt)
    }

    fn decode_fields(reader: &mut Reader<'_>, version: u16) -> Option<Self> {
        let cluster = reader.u128()?;
        let node = reader.u8()?;
        let operation_id = reader.u64()?;
        let primary = reader.u8()?;
        let phase = reader.u8()?;
        let cut_op = reader.u64()?;
        let cut_view = reader.u32()?;
        let target_view = reader.u32()?;
        let confirm_op = reader.u64()?;
        let directory_revision = reader.u64()?;
        let phase = match (phase, cut_op, cut_view, target_view, confirm_op) {
            (PHASE_CANCELLED, 0, 0, 0, 0) if version == CANCELLED_VERSION => {
                BootstrapPhase::Cancelled
            }
            _ if version == CANCELLED_VERSION => return None,
            (PHASE_AUTHORIZED, 0, 0, 0, 0) => BootstrapPhase::Authorized,
            (PHASE_CUT, _, _, _, 0) => BootstrapPhase::Cut {
                cut_op,
                cut_view,
                target_view,
            },
            (PHASE_CONFIRMED, _, 0, _, _) if Some(confirm_op) == cut_op.checked_add(1) => {
                BootstrapPhase::Confirmed {
                    cut_op,
                    target_view,
                    confirm_op,
                }
            }
            _ => return None,
        };
        let source = reader.configuration()?;
        let target = reader.configuration()?;
        if Some(u64::from(target.epoch())) != u64::from(source.epoch()).checked_add(1)
            || target.members().member(primary).is_none()
        {
            return None;
        }
        let count = reader.u8()?;
        if usize::from(count) > REPLICAS_MAX {
            return None;
        }
        let mut endpoints: Vec<BootstrapEndpoint> = Vec::with_capacity(usize::from(count));
        for _ in 0..count {
            let endpoint = reader.endpoint(version)?;
            if endpoints
                .last()
                .is_some_and(|previous| previous.slot >= endpoint.slot)
            {
                return None;
            }
            endpoints.push(endpoint);
        }
        Some(Self {
            cluster,
            node,
            operation_id,
            source,
            target,
            primary,
            phase,
            directory_revision,
            endpoints,
        })
    }
}

/// Reads the fixed-width little-endian fields of a checksum-verified record.
struct Reader<'a> {
    bytes: &'a [u8],
}

impl Reader<'_> {
    fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (field, rest) = self.bytes.split_first_chunk::<N>()?;
        self.bytes = rest;
        Some(*field)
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

    fn u128(&mut self) -> Option<u128> {
        self.take().map(u128::from_le_bytes)
    }

    fn configuration(&mut self) -> Option<GroupConfiguration> {
        let epoch = ConfigurationEpoch::from(self.u64()?);
        let count = usize::from(self.u8()?);
        if count > REPLICAS_MAX {
            return None;
        }
        let mut nodes = Vec::with_capacity(count);
        let mut incarnations = Vec::with_capacity(count);
        for _ in 0..count {
            nodes.push(self.u8()?);
            incarnations.push(StorageIncarnation::from(self.u128()?));
        }
        let members = ReplicaSet::new(&nodes).ok()?;
        GroupConfiguration::new(epoch, members, &incarnations).ok()
    }

    fn endpoint(&mut self, version: u16) -> Option<BootstrapEndpoint> {
        let slot = self.u8()?;
        let endpoint = if version == IP_VERSION {
            // Bootstrap v1 right-aligned IPv4, unlike the join wire encoding.
            let family = self.u8()?;
            let address = Ipv6Addr::from(self.take::<16>()?);
            let ip = match family {
                FAMILY_IPV4 => IpAddr::V4(address.to_ipv4()?),
                FAMILY_IPV6 => IpAddr::V6(address),
                _ => return None,
            };
            SocketAddr::new(ip, self.u16()?).try_into().ok()?
        } else {
            decode_endpoint(&mut self.bytes).ok()?
        };
        let storage_incarnation = StorageIncarnation::from(self.u128()?);
        let pinned = self.u8()?;
        let digest = self.take::<32>()?;
        let certificate = match pinned {
            0 if digest == [0; 32] => None,
            1 => Some(digest),
            _ => return None,
        };
        if !storage_incarnation.is_bound() || usize::from(slot) >= REPLICAS_MAX {
            return None;
        }
        Some(BootstrapEndpoint {
            slot,
            endpoint,
            storage_incarnation,
            certificate,
        })
    }
}

/// blake3 of the target epoch, its ordered members with their disks and the
/// first primary, as the terminal record of the source carries it.
#[must_use]
pub fn metadata_target_digest(
    epoch: u64,
    members: &[u8],
    incarnations: &[StorageIncarnation],
    primary: u8,
) -> u128 {
    let mut bytes = Vec::with_capacity(8 + 1 + members.len() * MEMBER_LEN + 1);
    bytes.extend_from_slice(&epoch.to_le_bytes());
    bytes.push(u8::try_from(members.len()).unwrap_or(u8::MAX));
    for (node, incarnation) in members.iter().zip(incarnations) {
        bytes.push(*node);
        bytes.extend_from_slice(&u128::from(*incarnation).to_le_bytes());
    }
    bytes.push(primary);
    let hash = blake3::derive_key(METADATA_TARGET_CONTEXT, &bytes);
    let mut digest = [0u8; 16];
    digest.copy_from_slice(&hash[..16]);
    u128::from_le_bytes(digest)
}

impl From<ConfigurationMismatch> for MetadataBootstrapError {
    fn from(mismatch: ConfigurationMismatch) -> Self {
        Self::Configuration(mismatch)
    }
}

impl fmt::Display for RosterDivergence {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing => formatter
                .write_str("no cluster roster is configured, the durable metadata voters stand"),
            Self::Empty => formatter.write_str(
                "the configured cluster roster lists no node, the durable metadata voters stand",
            ),
            Self::Reordered { roster, voters } => write!(
                formatter,
                "the configured cluster roster lists {roster:?}, the durable metadata voters are {voters:?} in that order"
            ),
            Self::NotVoters { nodes } => write!(
                formatter,
                "the configured cluster roster lists {nodes:?}, which are not metadata voters and get no vote"
            ),
            Self::Omitted { nodes } => write!(
                formatter,
                "the configured cluster roster omits metadata voters {nodes:?}, which keep their vote"
            ),
        }
    }
}

impl fmt::Display for MetadataBootstrapError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Corrupt => formatter.write_str("the metadata bootstrap record does not verify"),
            Self::UnsupportedVersion { version } => write!(
                formatter,
                "the metadata bootstrap record has version {version}, this release reads versions {IP_VERSION}, {VERSION} and {CANCELLED_VERSION}"
            ),
            Self::Cluster { expected, found } => write!(
                formatter,
                "the metadata bootstrap record belongs to cluster {found:032x}, this node is configured for cluster {expected:032x}"
            ),
            Self::Node { expected, found } => write!(
                formatter,
                "the metadata bootstrap record belongs to node {found}, this node is configured as node {expected}"
            ),
            Self::TerminalRecord { cut_op } => write!(
                formatter,
                "op {cut_op} of the metadata log is not the terminal record the bootstrap record binds"
            ),
            Self::Configuration(mismatch) => write!(formatter, "{mismatch}"),
        }
    }
}

impl Error for MetadataBootstrapError {}

#[cfg(test)]
mod tests {
    use super::*;

    const CLUSTER: u128 = 0x00C0_FFEE;

    #[test]
    fn given_a_v1_bootstrap_when_reopened_should_retain_right_aligned_ipv4_addresses() {
        let mut bytes = b"TSBM\x01\x00".to_vec();
        bytes.extend_from_slice(&1u128.to_le_bytes());
        bytes.push(0);
        bytes.extend_from_slice(&30u64.to_le_bytes());
        bytes.extend_from_slice(&[0; 26]);
        bytes.extend_from_slice(&35u64.to_le_bytes());
        for epoch in [2u64, 3] {
            bytes.extend_from_slice(&epoch.to_le_bytes());
            bytes.extend_from_slice(&[1, 0]);
            bytes.extend_from_slice(&0x10u128.to_le_bytes());
        }
        bytes.extend_from_slice(&[1, 0, 4]);
        bytes.extend_from_slice(&[0; 12]);
        bytes.extend_from_slice(&[10, 0, 0, 1]);
        bytes.extend_from_slice(&8100u16.to_le_bytes());
        bytes.extend_from_slice(&0x10u128.to_le_bytes());
        bytes.extend_from_slice(&[0; 33]);
        bytes.extend_from_slice(&calculate_checksum(&bytes).to_le_bytes());

        let restored = MetadataBootstrap::decode(&bytes).unwrap();
        assert_eq!(restored.endpoints[0].endpoint.to_string(), "10.0.0.1:8100");
        assert_eq!(
            MetadataBootstrap::decode(&restored.to_bytes()),
            Ok(restored)
        );
    }

    #[test]
    fn given_a_disk_past_the_cut_when_reading_an_interrupted_entry_should_need_proof_of_the_target()
    {
        let record = grow_to_7_and_31(cut());
        let BootstrapPhase::Cut {
            cut_op,
            target_view,
            ..
        } = record.phase
        else {
            unreachable!("cut() is the cut phase");
        };
        let entry = |op: u64, epoch: ConfigurationEpoch| PrepareHeader {
            op,
            checksum: u128::from(op),
            configuration_epoch: u64::from(epoch),
            ..PrepareHeader::default()
        };
        let (source, target) = (record.source.epoch(), record.target.epoch());
        let through_the_cut = [entry(cut_op - 1, source), entry(cut_op, source)];
        let certificate = |state: Option<VsrState>| {
            let state = state.expect("the disk proves the entry");
            assert_eq!((state.view, state.log_view), (target_view, target_view));
            state.history_certificate()
        };

        for headers in [
            through_the_cut.to_vec(),
            [through_the_cut.as_slice(), &[entry(cut_op + 1, source)]].concat(),
        ] {
            assert_eq!(record.interrupted_entry(None, (0, 0), &headers), None);
        }
        let past_the_cut = [through_the_cut.as_slice(), &[entry(cut_op + 1, target)]].concat();
        assert_eq!(
            certificate(record.interrupted_entry(None, (0, 0), &past_the_cut)),
            Some(HistoryCertificate::new(
                target_view,
                cut_op,
                u128::from(cut_op)
            ))
        );
        assert_eq!(
            certificate(record.interrupted_entry(None, (0, 0), &past_the_cut[2..])),
            None,
            "a WAL that lost the cut proves no log"
        );
        assert_eq!(
            certificate(record.interrupted_entry(None, (cut_op + 1, 9), &[])),
            Some(HistoryCertificate::new(target_view, cut_op + 1, 0))
        );
        assert_eq!(
            grow_to_7_and_31(BootstrapPhase::Authorized).interrupted_entry(
                None,
                (0, 0),
                &past_the_cut
            ),
            None
        );
    }

    #[test]
    fn given_a_record_in_each_phase_when_round_tripping_should_decode_it_whole() {
        for phase in phases() {
            let mut record = grow_to_7_and_31(phase);
            record.endpoints[0].endpoint = "voter.example:8100".parse().unwrap();
            assert_eq!(
                MetadataBootstrap::decode(&record.to_bytes()),
                Ok(record),
                "{phase:?}"
            );
        }
        let static_source = MetadataBootstrap {
            source: GroupConfiguration::derived(set(&[0, 1, 2])),
            target: configuration(1, &[0, 1, 2, 7, 31]),
            ..grow_to_7_and_31(BootstrapPhase::Authorized)
        };
        assert_eq!(
            MetadataBootstrap::decode(&static_source.to_bytes()),
            Ok(static_source)
        );
    }

    #[test]
    fn given_torn_or_altered_bytes_when_decoding_should_refuse_each() {
        let intact = grow_to_7_and_31(cut()).to_bytes();
        for offset in 0..intact.len() {
            let mut altered = intact.clone();
            altered[offset] ^= 0x20;
            assert!(
                MetadataBootstrap::decode(&altered).is_err(),
                "a flip at byte {offset} must not verify"
            );
        }
        for length in [0, 1, FIXED_LEN, intact.len() - 1] {
            assert_eq!(
                MetadataBootstrap::decode(&intact[..length]),
                Err(MetadataBootstrapError::Corrupt),
                "torn at {length}"
            );
        }
        assert_eq!(
            MetadataBootstrap::decode(&[intact.as_slice(), &[0]].concat()),
            Err(MetadataBootstrapError::Corrupt),
            "a trailing byte"
        );
        assert_eq!(
            MetadataBootstrap::decode(&restamped(&intact, CANCELLED_VERSION + 1)),
            Err(MetadataBootstrapError::UnsupportedVersion {
                version: CANCELLED_VERSION + 1
            })
        );
    }

    #[test]
    fn given_a_cancelled_record_when_encoding_should_stamp_a_layout_that_released_readers_refuse() {
        // Layouts that every released reader accepts. Each refuses any other stamp as
        // unsupported before it reads the phase byte.
        const RELEASED_LAYOUTS: [u16; 2] = [IP_VERSION, VERSION];
        let cancelled = grow_to_7_and_31(BootstrapPhase::Cancelled);
        let bytes = cancelled.to_bytes();

        assert_eq!(bytes[4..6], CANCELLED_VERSION.to_le_bytes());
        assert!(!RELEASED_LAYOUTS.contains(&CANCELLED_VERSION));
        assert_eq!(MetadataBootstrap::decode(&bytes), Ok(cancelled));
        for phase in phases() {
            assert_eq!(
                grow_to_7_and_31(phase).to_bytes()[4..6],
                VERSION.to_le_bytes(),
                "{phase:?} keeps the layout released readers accept"
            );
        }
        assert_eq!(
            MetadataBootstrap::decode(&restamped(&bytes, VERSION)),
            Err(MetadataBootstrapError::Corrupt),
            "layout 2 never carries the cancelled phase"
        );
        let authorized = grow_to_7_and_31(BootstrapPhase::Authorized).to_bytes();
        assert_eq!(
            MetadataBootstrap::decode(&restamped(&authorized, CANCELLED_VERSION)),
            Err(MetadataBootstrapError::Corrupt),
            "layout 3 carries only the cancelled phase"
        );
        for offset in 0..bytes.len() {
            let mut altered = bytes.clone();
            altered[offset] ^= 0x20;
            assert!(
                MetadataBootstrap::decode(&altered).is_err(),
                "a flip at byte {offset} must not verify"
            );
        }
    }

    #[test]
    fn given_a_cancelled_record_when_restoring_should_keep_the_source_and_retire_no_voter() {
        let record = grow_to_7_and_31(BootstrapPhase::Cancelled);
        let restore = |node, storage, superblock: Option<RecordedConfiguration>| {
            MetadataBootstrap::restore(Some(&record), node, storage, superblock.as_ref())
        };
        assert_eq!(record.in_force(), record.source);
        assert_eq!(record.replay_limit(), None);
        assert_eq!(
            restore(0, disk(0x10), Some(recorded(&record.source))),
            Ok(MetadataRestore::Voter {
                configuration: record.source,
                entry_view: None
            })
        );
        assert_eq!(
            restore(31, disk(0x2F), None),
            Ok(MetadataRestore::Learner {
                source: record.source,
                learner: Learner {
                    node: 31,
                    incarnation: disk(0x2F)
                },
                target_epoch: record.source.epoch()
            }),
            "a cancelled learner waits for a later transition at the source epoch"
        );
        assert_eq!(
            restore(31, disk(0x99), None),
            Err(ConfigurationMismatch::ForeignDisk {
                node: 31,
                expected: disk(0x2F),
                found: disk(0x99)
            })
        );
        assert_eq!(
            record.verify_terminal(40, 2, record.target_digest(), 6),
            Err(MetadataBootstrapError::TerminalRecord { cut_op: 40 }),
            "a cancelled record binds no terminal record"
        );
    }

    #[test]
    fn given_no_record_when_restoring_should_hold_the_static_roster_or_wait_for_repair() {
        assert_eq!(
            MetadataBootstrap::restore(None, 1, disk(0x11), None),
            Ok(MetadataRestore::Static)
        );
        let dynamic = recorded(&grow_to_7_and_31(cut()).target);
        assert_eq!(
            MetadataBootstrap::restore(None, 7, disk(0x17), Some(&dynamic)),
            Ok(MetadataRestore::Repair {
                recorded: ConfigurationEpoch::from(3)
            }),
            "a dynamic superblock without its record opens no group"
        );
    }

    #[test]
    fn given_an_authorized_record_when_restoring_should_keep_the_source_and_learn_the_target() {
        let record = grow_to_7_and_31(BootstrapPhase::Authorized);
        let source = recorded(&record.source);
        let restore = |node, storage, superblock: Option<RecordedConfiguration>| {
            MetadataBootstrap::restore(Some(&record), node, storage, superblock.as_ref())
        };
        assert_eq!(
            restore(0, disk(0x10), Some(source)),
            Ok(MetadataRestore::Voter {
                configuration: record.source,
                entry_view: None
            })
        );
        assert_eq!(
            restore(31, disk(0x2F), None),
            Ok(MetadataRestore::Learner {
                source: record.source,
                learner: Learner {
                    node: 31,
                    incarnation: disk(0x2F)
                },
                target_epoch: record.target.epoch()
            })
        );
        assert_eq!(
            restore(31, disk(0x99), None),
            Err(ConfigurationMismatch::ForeignDisk {
                node: 31,
                expected: disk(0x2F),
                found: disk(0x99)
            }),
            "a stale disk never learns as the slot's successor"
        );
        assert_eq!(
            restore(4, disk(0x14), None),
            Ok(MetadataRestore::Retiring),
            "a node neither configuration lists"
        );
        assert!(
            matches!(
                restore(7, disk(0x17), Some(recorded(&record.target))),
                Err(ConfigurationMismatch::Epoch { .. })
            ),
            "no copy enters the target before the cut"
        );
    }

    #[test]
    fn given_a_cut_record_when_restoring_should_enter_the_target_at_its_view_once() {
        for phase in [cut(), confirmed()] {
            let record = grow_to_7_and_31(phase);
            let restore = |node, storage, superblock: Option<RecordedConfiguration>| {
                MetadataBootstrap::restore(Some(&record), node, storage, superblock.as_ref())
            };
            let entering = MetadataRestore::Voter {
                configuration: record.target,
                entry_view: Some(9),
            };
            assert_eq!(
                restore(0, disk(0x10), Some(recorded(&record.source))),
                Ok(entering)
            );
            assert_eq!(
                restore(31, disk(0x2F), None),
                Ok(entering),
                "a promoted learner"
            );
            assert_eq!(
                restore(31, disk(0x2F), Some(recorded(&record.target))),
                Ok(MetadataRestore::Voter {
                    configuration: record.target,
                    entry_view: None
                }),
                "a voter that already entered keeps its own view"
            );
            for (superblock, followed) in [
                (None, record.source),
                (Some(recorded(&record.source)), record.source),
                (Some(recorded(&record.target)), record.target),
            ] {
                assert_eq!(
                    restore(4, disk(0x14), superblock),
                    Ok(MetadataRestore::Learner {
                        source: followed,
                        learner: Learner {
                            node: 4,
                            incarnation: disk(0x14)
                        },
                        target_epoch: record.target.epoch()
                    }),
                    "a learner that neither configuration names follows the voters"
                );
            }
        }
    }

    #[test]
    fn given_a_removal_when_restoring_the_removed_voter_should_retire_it() {
        let source = configuration(1, &[0, 7, 31]);
        let target = configuration(2, &[0, 31]);
        let record = MetadataBootstrap {
            source,
            target,
            primary: 31,
            endpoints: vec![endpoint(0, 0x10), endpoint(31, 0x2F)],
            ..grow_to_7_and_31(cut())
        };
        assert_eq!(
            MetadataBootstrap::restore(Some(&record), 7, disk(0x17), Some(&recorded(&source))),
            Ok(MetadataRestore::Retiring)
        );
        assert_eq!(
            MetadataBootstrap::restore(Some(&record), 31, disk(0x2F), Some(&recorded(&source))),
            Ok(MetadataRestore::Voter {
                configuration: target,
                entry_view: Some(9)
            })
        );
    }

    #[test]
    fn given_a_superblock_of_another_group_or_a_later_epoch_when_restoring_should_refuse() {
        let record = grow_to_7_and_31(cut());
        let mut foreign = recorded(&record.target);
        foreign.group = 5;
        assert_eq!(
            MetadataBootstrap::restore(Some(&record), 0, disk(0x10), Some(&foreign)),
            Err(ConfigurationMismatch::Group {
                expected: METADATA_GROUP,
                recorded: 5
            })
        );
        let later = recorded(&configuration(4, &[0, 1, 2, 7, 31]));
        assert_eq!(
            MetadataBootstrap::restore(Some(&record), 0, disk(0x10), Some(&later)),
            Err(ConfigurationMismatch::Epoch {
                expected: ConfigurationEpoch::from(3),
                recorded: ConfigurationEpoch::from(4)
            })
        );
        let reordered = recorded(&configuration(3, &[0, 1, 2, 31, 7]));
        assert!(matches!(
            MetadataBootstrap::restore(Some(&record), 0, disk(0x10), Some(&reordered)),
            Err(ConfigurationMismatch::Members { .. })
        ));
    }

    #[test]
    fn given_a_cut_record_when_verifying_the_replayed_terminal_record_should_accept_only_its_own() {
        let record = grow_to_7_and_31(cut());
        let digest = record.target_digest();
        assert_eq!(record.replay_limit(), Some(40));
        assert_eq!(record.verify_terminal(40, 2, digest, 6), Ok(()));
        for (op, epoch, target, view) in [
            (41, 2, digest, 6),
            (40, 1, digest, 6),
            (40, 2, digest ^ 1, 6),
            (40, 2, digest, 7),
        ] {
            assert_eq!(
                record.verify_terminal(op, epoch, target, view),
                Err(MetadataBootstrapError::TerminalRecord { cut_op: op })
            );
        }
        let authorized = grow_to_7_and_31(BootstrapPhase::Authorized);
        assert_eq!(authorized.replay_limit(), None);
        assert!(authorized.verify_terminal(40, 2, digest, 6).is_err());
    }

    #[test]
    fn given_a_roster_that_disagrees_when_comparing_should_name_each_divergence() {
        let record = grow_to_7_and_31(confirmed());
        assert_eq!(
            record.roster_divergences(Some(&[0, 1, 2, 7, 31])),
            Vec::new()
        );
        assert_eq!(
            record.roster_divergences(None),
            vec![RosterDivergence::Missing]
        );
        assert_eq!(
            record.roster_divergences(Some(&[])),
            vec![RosterDivergence::Empty]
        );
        assert_eq!(
            record.roster_divergences(Some(&[31, 0, 1, 2, 7])),
            vec![RosterDivergence::Reordered {
                roster: vec![31, 0, 1, 2, 7],
                voters: vec![0, 1, 2, 7, 31]
            }]
        );
        assert_eq!(
            record.roster_divergences(Some(&[0, 1, 2, 3])),
            vec![
                RosterDivergence::NotVoters { nodes: vec![3] },
                RosterDivergence::Omitted { nodes: vec![7, 31] }
            ],
            "a stale static roster"
        );
        let authorized = grow_to_7_and_31(BootstrapPhase::Authorized);
        assert_eq!(
            authorized.roster_divergences(Some(&[0, 1, 2])),
            Vec::new(),
            "before the cut the source voters stand"
        );
    }

    fn grow_to_7_and_31(phase: BootstrapPhase) -> MetadataBootstrap {
        MetadataBootstrap {
            cluster: CLUSTER,
            node: 31,
            operation_id: 30,
            source: configuration(2, &[0, 1, 2]),
            target: configuration(3, &[0, 1, 2, 7, 31]),
            primary: 7,
            phase,
            directory_revision: 35,
            endpoints: vec![
                endpoint(0, 0x10),
                endpoint(1, 0x11),
                endpoint(2, 0x12),
                BootstrapEndpoint {
                    endpoint: SocketAddr::from((Ipv6Addr::LOCALHOST, 8107))
                        .try_into()
                        .unwrap(),
                    certificate: Some([7; 32]),
                    ..endpoint(7, 0x17)
                },
                endpoint(31, 0x2F),
            ],
        }
    }

    fn restamped(bytes: &[u8], version: u16) -> Vec<u8> {
        let mut restamped = bytes.to_vec();
        restamped[4..6].copy_from_slice(&version.to_le_bytes());
        let checksum_offset = restamped.len() - CHECKSUM_LEN;
        let checksum = calculate_checksum(&restamped[..checksum_offset]);
        restamped[checksum_offset..].copy_from_slice(&checksum.to_le_bytes());
        restamped
    }

    fn phases() -> [BootstrapPhase; 3] {
        [BootstrapPhase::Authorized, cut(), confirmed()]
    }

    const fn cut() -> BootstrapPhase {
        BootstrapPhase::Cut {
            cut_op: 40,
            cut_view: 6,
            target_view: 9,
        }
    }

    const fn confirmed() -> BootstrapPhase {
        BootstrapPhase::Confirmed {
            cut_op: 40,
            target_view: 9,
            confirm_op: 41,
        }
    }

    fn endpoint(slot: u8, incarnation: u128) -> BootstrapEndpoint {
        BootstrapEndpoint {
            slot,
            endpoint: SocketAddr::from(([10, 0, 0, slot], 8100 + u16::from(slot)))
                .try_into()
                .unwrap(),
            storage_incarnation: disk(incarnation),
            certificate: None,
        }
    }

    fn configuration(epoch: u64, nodes: &[u8]) -> GroupConfiguration {
        let incarnations: Vec<StorageIncarnation> = nodes
            .iter()
            .map(|node| disk(0x10 + u128::from(*node)))
            .collect();
        GroupConfiguration::new(ConfigurationEpoch::from(epoch), set(nodes), &incarnations)
            .expect("valid configuration")
    }

    const fn recorded(configuration: &GroupConfiguration) -> RecordedConfiguration {
        RecordedConfiguration {
            group: METADATA_GROUP,
            partition_incarnation: 0,
            configuration: *configuration,
        }
    }

    fn set(nodes: &[u8]) -> ReplicaSet {
        ReplicaSet::new(nodes).expect("valid replica set")
    }

    fn disk(incarnation: u128) -> StorageIncarnation {
        StorageIncarnation::from(incarnation)
    }
}
