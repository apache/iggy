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

use crate::{REPLICAS_MAX, ReplicaSet, ReplicaSetError};
use iggy_common::StorageIncarnation;
use std::{error::Error, fmt};

/// A revision of one group's ordered voter set.
///
/// Epoch 0 is the configuration a static roster derives. Views count within
/// one epoch, so a view number means nothing without its epoch.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ConfigurationEpoch(u64);

impl ConfigurationEpoch {
    /// Epoch 0, the configuration a static roster derives.
    pub const STATIC: Self = Self(0);
}

impl From<u64> for ConfigurationEpoch {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

impl From<ConfigurationEpoch> for u64 {
    fn from(epoch: ConfigurationEpoch) -> Self {
        epoch.0
    }
}

impl fmt::Display for ConfigurationEpoch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// One group's voters in member order, each with the storage incarnation of
/// the disk it was admitted with.
///
/// Reordering the same nodes is a different configuration, because the
/// member index of each node changes and frames address members by index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupConfiguration {
    epoch: ConfigurationEpoch,
    members: ReplicaSet,
    incarnations: [StorageIncarnation; REPLICAS_MAX],
}

impl GroupConfiguration {
    /// # Errors
    /// If the incarnations do not pair one to one with `members`, if a static
    /// epoch names a bound disk or a later epoch an unbound one, or if
    /// `epoch` is the last value, which no transition can reach.
    pub fn new(
        epoch: ConfigurationEpoch,
        members: ReplicaSet,
        incarnations: &[StorageIncarnation],
    ) -> Result<Self, ConfigurationError> {
        if incarnations.len() != usize::from(members.len()) {
            return Err(ConfigurationError::IncarnationCount {
                members: members.len(),
                incarnations: incarnations.len(),
            });
        }
        if epoch.0 == u64::MAX {
            return Err(ConfigurationError::EpochExhausted);
        }
        if epoch == ConfigurationEpoch::STATIC && !members.nodes().is_sorted() {
            return Err(ConfigurationError::NotStaticDerivation);
        }
        for (node, incarnation) in members.nodes().iter().zip(incarnations) {
            if incarnation.is_bound() == (epoch == ConfigurationEpoch::STATIC) {
                return Err(ConfigurationError::Incarnation { node: *node, epoch });
            }
        }
        let mut bound = [StorageIncarnation::UNBOUND; REPLICAS_MAX];
        bound[..incarnations.len()].copy_from_slice(incarnations);
        Ok(Self {
            epoch,
            members,
            incarnations: bound,
        })
    }

    /// The configuration a static roster derives for `members`: epoch 0 and
    /// no disk bound to any slot.
    #[must_use]
    pub const fn derived(members: ReplicaSet) -> Self {
        Self {
            epoch: ConfigurationEpoch::STATIC,
            members,
            incarnations: [StorageIncarnation::UNBOUND; REPLICAS_MAX],
        }
    }

    /// Revision of this voter set.
    #[must_use]
    pub const fn epoch(&self) -> ConfigurationEpoch {
        self.epoch
    }

    /// The voters, in member order.
    #[must_use]
    pub const fn members(&self) -> ReplicaSet {
        self.members
    }

    /// Storage incarnations in member order.
    #[must_use]
    pub fn incarnations(&self) -> &[StorageIncarnation] {
        &self.incarnations[..usize::from(self.members.len())]
    }

    /// Whether a static roster derives this configuration: epoch 0 with its
    /// nodes in ascending order.
    #[must_use]
    pub fn is_static_derivation(&self) -> bool {
        self.epoch == ConfigurationEpoch::STATIC && self.members.nodes().is_sorted()
    }

    /// The role `node` holds in this group, `None` when it holds none.
    #[must_use]
    pub fn role_of(&self, node: u8, learners: &LearnerSet) -> Option<GroupRole> {
        if let Some(member) = self.members.member(node) {
            return Some(GroupRole::Voter { member });
        }
        learners.learner(node).map(|learner| GroupRole::Learner {
            incarnation: learner.incarnation,
        })
    }
}

/// The part a node plays in one consensus group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupRole {
    /// A voter, addressed by its member index.
    Voter {
        /// Index of the node in the member order.
        member: u8,
    },
    /// Holds no member index, so nothing of it enters a member-indexed collection.
    Learner {
        /// Storage incarnation of the disk the learner was admitted with.
        incarnation: StorageIncarnation,
    },
}

/// One node that copies a group's state without voting in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Learner {
    /// Node id of the learner.
    pub node: u8,
    /// Storage incarnation of the disk it was admitted with. Always bound.
    pub incarnation: StorageIncarnation,
}

/// The learners of one group, kept beside its voters and disjoint from them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LearnerSet {
    learners: Vec<Learner>,
}

impl LearnerSet {
    /// An installed configuration without any learners.
    pub const EMPTY: Self = Self {
        learners: Vec::new(),
    };

    /// # Errors
    /// If a learner is a voter of `voters`, repeats, names a node id of
    /// [`REPLICAS_MAX`] or more, carries no bound disk, or voters and
    /// learners together exceed [`REPLICAS_MAX`].
    pub fn new(voters: &ReplicaSet, learners: &[Learner]) -> Result<Self, ConfigurationError> {
        if usize::from(voters.len()) + learners.len() > REPLICAS_MAX {
            return Err(ConfigurationError::TooManyNodes {
                voters: voters.len(),
                learners: learners.len(),
            });
        }
        for (index, learner) in learners.iter().enumerate() {
            if usize::from(learner.node) >= REPLICAS_MAX {
                return Err(ConfigurationError::Members(
                    ReplicaSetError::NodeOutOfRange { node: learner.node },
                ));
            }
            if voters.member(learner.node).is_some()
                || learners[..index]
                    .iter()
                    .any(|earlier| earlier.node == learner.node)
            {
                return Err(ConfigurationError::LearnerConflict { node: learner.node });
            }
            if !learner.incarnation.is_bound() {
                return Err(ConfigurationError::UnboundLearner { node: learner.node });
            }
        }
        Ok(Self {
            learners: learners.to_vec(),
        })
    }

    /// The nodes `target` adds to the group of `voters`, each staged as a
    /// learner on the disk `target` binds to it.
    ///
    /// # Errors
    /// If `target` binds no disk to an incoming node, or the group would
    /// exceed [`REPLICAS_MAX`].
    pub fn incoming(
        voters: &ReplicaSet,
        target: &GroupConfiguration,
    ) -> Result<Self, ConfigurationError> {
        let learners: Vec<Learner> = target
            .members()
            .nodes()
            .iter()
            .zip(target.incarnations())
            .filter(|(node, _)| voters.member(**node).is_none())
            .map(|(node, incarnation)| Learner {
                node: *node,
                incarnation: *incarnation,
            })
            .collect();
        Self::new(voters, &learners)
    }

    /// The learners, in the order they were given.
    #[must_use]
    pub fn learners(&self) -> &[Learner] {
        &self.learners
    }

    /// The learner bound to this node, when present.
    #[must_use]
    pub fn learner(&self, node: u8) -> Option<&Learner> {
        self.learners.iter().find(|learner| learner.node == node)
    }

    /// Whether the group has no learner.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.learners.is_empty()
    }
}

/// A group's configuration with the group it belongs to, as the group's own
/// superblock records it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordedConfiguration {
    /// Id of the consensus group.
    pub group: u64,
    /// Partition incarnation of the group, zero for metadata.
    pub partition_incarnation: u64,
    /// The voter set of the group.
    pub configuration: GroupConfiguration,
}

impl RecordedConfiguration {
    /// Check what a restored superblock records against this configuration,
    /// which must come from a source independent of that record. `None` is a
    /// record of the static epoch 0 configuration.
    ///
    /// # Errors
    /// If an epoch 0 configuration lists its nodes out of order, this one
    /// omits `local_voter`, or the record belongs to another group or
    /// partition incarnation, names another epoch or one past the static
    /// one, which no release writes yet, or lists other voters.
    pub fn check_restored(
        &self,
        local_voter: impl Into<Option<u8>>,
        recorded: Option<&Self>,
    ) -> Result<(), ConfigurationMismatch> {
        let expected = &self.configuration;
        if expected.epoch == ConfigurationEpoch::STATIC && !expected.is_static_derivation() {
            return Err(ConfigurationMismatch::NotStaticDerivation);
        }
        if let Some(node) = local_voter.into()
            && expected.members.member(node).is_none()
        {
            return Err(ConfigurationMismatch::LocalNodeMissing { node });
        }
        let Some(recorded) = recorded else {
            if expected.epoch != ConfigurationEpoch::STATIC {
                return Err(ConfigurationMismatch::Epoch {
                    expected: expected.epoch,
                    recorded: ConfigurationEpoch::STATIC,
                });
            }
            return Ok(());
        };
        if recorded.group != self.group {
            return Err(ConfigurationMismatch::Group {
                expected: self.group,
                recorded: recorded.group,
            });
        }
        if recorded.partition_incarnation != self.partition_incarnation {
            return Err(ConfigurationMismatch::PartitionIncarnation {
                expected: self.partition_incarnation,
                recorded: recorded.partition_incarnation,
            });
        }
        let found = &recorded.configuration;
        if found.epoch != expected.epoch {
            return Err(ConfigurationMismatch::Epoch {
                expected: expected.epoch,
                recorded: found.epoch,
            });
        }
        if found.epoch != ConfigurationEpoch::STATIC {
            return Err(ConfigurationMismatch::Epoch {
                expected: ConfigurationEpoch::STATIC,
                recorded: found.epoch,
            });
        }
        if !found.is_static_derivation() {
            return Err(ConfigurationMismatch::NotStaticDerivation);
        }
        if found.members != expected.members {
            return Err(ConfigurationMismatch::Members {
                expected: expected.members,
                recorded: found.members,
            });
        }
        Ok(())
    }
}

/// What committed metadata, proven before any copy of the group loads, says
/// about one group. A restored record is judged against it, never against
/// another copy of itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupAuthority {
    /// Namespace of the group this authority describes.
    pub group: u64,
    /// Partition incarnation of the group, zero for metadata.
    pub partition_incarnation: u64,
    /// The configuration of the committed assignment.
    pub committed: GroupConfiguration,
    /// The transition metadata authorized for the group, if one is open.
    pub transition: Option<AuthorizedTransition>,
}

/// A transition of one group that metadata authorized.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthorizedTransition {
    /// Configuration the group is authorized to enter.
    pub target: GroupConfiguration,
    /// Whether metadata holds the proof that the source committed its cut.
    pub cut_committed: bool,
}

/// The role a restored copy takes in its group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoredRole {
    /// Votes in this configuration.
    Voter(GroupConfiguration),
    /// Copies this configuration without a vote, as a target of its transition.
    Learner(GroupConfiguration),
    /// Holds a copy no configuration lists. It never votes and waits for its release.
    Retiring,
}

impl GroupAuthority {
    /// The role the copy on this node's disk takes, given the record its
    /// superblock holds. `None` is a record of the static epoch 0.
    ///
    /// A record of the target epoch restores only once metadata holds the
    /// cut, because no target enters before it. A record older than the
    /// committed configuration restores as a voter of the committed one when
    /// that lists this node, which then rejoins as a backup and catches up.
    ///
    /// # Errors
    /// If the record belongs to another group or partition incarnation,
    /// names an epoch metadata never authorized, differs from the
    /// configuration metadata holds for its epoch, or if the configuration
    /// this node takes a role in binds another disk to it.
    pub fn restore(
        &self,
        node: u8,
        storage: StorageIncarnation,
        recorded: Option<&RecordedConfiguration>,
    ) -> Result<RestoredRole, ConfigurationMismatch> {
        if let Some(recorded) = recorded {
            if recorded.group != self.group {
                return Err(ConfigurationMismatch::Group {
                    expected: self.group,
                    recorded: recorded.group,
                });
            }
            if recorded.partition_incarnation != self.partition_incarnation {
                return Err(ConfigurationMismatch::PartitionIncarnation {
                    expected: self.partition_incarnation,
                    recorded: recorded.partition_incarnation,
                });
            }
        }
        let committed = &self.committed;
        if committed.epoch == ConfigurationEpoch::STATIC && !committed.is_static_derivation() {
            return Err(ConfigurationMismatch::NotStaticDerivation);
        }
        let recorded_configuration = recorded.map(|recorded| &recorded.configuration);
        let recorded_epoch =
            recorded_configuration.map_or(ConfigurationEpoch::STATIC, GroupConfiguration::epoch);
        let role = if recorded_epoch > committed.epoch {
            let Some(target) = self
                .transition
                .filter(|transition| {
                    transition.cut_committed && transition.target.epoch == recorded_epoch
                })
                .map(|transition| transition.target)
            else {
                return Err(ConfigurationMismatch::Epoch {
                    expected: committed.epoch,
                    recorded: recorded_epoch,
                });
            };
            target.matches(recorded_configuration)?;
            if target.members.member(node).is_none() {
                return Err(ConfigurationMismatch::LocalNodeMissing { node });
            }
            RestoredRole::Voter(target)
        } else {
            if recorded_epoch == committed.epoch {
                committed.matches(recorded_configuration)?;
            }
            // After the cut the sealed source appends nothing, and a restart
            // lost the in-memory journal anyway, so a target member rejoins
            // the target and fills its history from target peers.
            if let Some(transition) = self.transition.filter(|transition| {
                transition.cut_committed && transition.target.members.member(node).is_some()
            }) {
                RestoredRole::Voter(transition.target)
            } else if committed.members.member(node).is_some() {
                RestoredRole::Voter(*committed)
            } else if let Some(transition) = self
                .transition
                .filter(|transition| transition.target.members.member(node).is_some())
            {
                transition.target.binds(node, storage)?;
                RestoredRole::Learner(*committed)
            } else {
                RestoredRole::Retiring
            }
        };
        if let RestoredRole::Voter(configuration) = role {
            configuration.binds(node, storage)?;
        }
        Ok(role)
    }
}

impl GroupConfiguration {
    /// Whether a record of this configuration's epoch holds exactly it.
    /// `None` is a record of the static epoch.
    pub(crate) fn matches(&self, recorded: Option<&Self>) -> Result<(), ConfigurationMismatch> {
        let Some(recorded) = recorded else {
            return Ok(());
        };
        if recorded.epoch == ConfigurationEpoch::STATIC && !recorded.is_static_derivation() {
            return Err(ConfigurationMismatch::NotStaticDerivation);
        }
        if recorded.members != self.members {
            return Err(ConfigurationMismatch::Members {
                expected: self.members,
                recorded: recorded.members,
            });
        }
        if let Some((member, (expected, found))) = self
            .incarnations()
            .iter()
            .zip(recorded.incarnations())
            .enumerate()
            .find(|(_, (expected, found))| expected != found)
        {
            return Err(ConfigurationMismatch::Incarnation {
                node: self.members.nodes()[member],
                expected: *expected,
                recorded: *found,
            });
        }
        Ok(())
    }

    /// Whether this configuration binds `node` to the disk `storage`. A
    /// static configuration binds no disk.
    ///
    /// # Errors
    /// Returns [`ConfigurationMismatch::ForeignDisk`] when the configuration
    /// binds `node` to a different disk incarnation.
    pub fn binds(
        &self,
        node: u8,
        storage: StorageIncarnation,
    ) -> Result<(), ConfigurationMismatch> {
        let Some(member) = self.members.member(node) else {
            return Ok(());
        };
        let expected = self.incarnations[usize::from(member)];
        if !expected.is_bound() || expected == storage {
            return Ok(());
        }
        Err(ConfigurationMismatch::ForeignDisk {
            node,
            expected,
            found: storage,
        })
    }
}

/// Why a [`GroupConfiguration`] or [`LearnerSet`] cannot be built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigurationError {
    /// An epoch 0 configuration whose nodes are not in ascending order.
    NotStaticDerivation,
    /// A learner names a node id that no member set can hold.
    Members(ReplicaSetError),
    /// The incarnations do not pair one to one with the members.
    IncarnationCount {
        /// Number of members.
        members: u8,
        /// Number of incarnations given.
        incarnations: usize,
    },
    /// A static epoch names a bound disk, or a later epoch an unbound slot.
    Incarnation {
        /// Node whose incarnation does not fit the epoch.
        node: u8,
        /// The epoch of the configuration.
        epoch: ConfigurationEpoch,
    },
    /// A learner without a bound disk.
    UnboundLearner {
        /// The learner.
        node: u8,
    },
    /// The epoch is `u64::MAX`, which no transition can reach.
    EpochExhausted,
    /// A node is a learner and a voter, or a learner twice.
    LearnerConflict {
        /// The node listed twice.
        node: u8,
    },
    /// Voters and learners together exceed [`REPLICAS_MAX`].
    TooManyNodes {
        /// Number of voters.
        voters: u8,
        /// Number of learners.
        learners: usize,
    },
}

impl fmt::Display for ConfigurationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotStaticDerivation => ConfigurationMismatch::NotStaticDerivation.fmt(formatter),
            Self::Members(source) => write!(formatter, "{source}"),
            Self::IncarnationCount {
                members,
                incarnations,
            } => write!(
                formatter,
                "configuration pairs {incarnations} storage incarnations with {members} members"
            ),
            Self::Incarnation { node, epoch } => write!(
                formatter,
                "node {node} carries a storage incarnation that configuration epoch {epoch} cannot hold"
            ),
            Self::UnboundLearner { node } => write!(
                formatter,
                "learner {node} needs a bound storage incarnation"
            ),
            Self::EpochExhausted => formatter
                .write_str("configuration epoch is the last value, which no transition reaches"),
            Self::LearnerConflict { node } => write!(
                formatter,
                "node {node} is listed twice among the voters and learners of one group"
            ),
            Self::TooManyNodes { voters, learners } => write!(
                formatter,
                "group holds {voters} voters and {learners} learners, above the {REPLICAS_MAX} limit"
            ),
        }
    }
}

impl Error for ConfigurationError {}

/// The first way a restored record disagrees with the expected configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigurationMismatch {
    /// An epoch-0 configuration that no static roster derives.
    NotStaticDerivation,
    /// The expected configuration does not list the local node as a voter.
    LocalNodeMissing {
        /// The local node.
        node: u8,
    },
    /// The record belongs to another group.
    Group {
        /// Id of the expected group.
        expected: u64,
        /// Id of the group in the record.
        recorded: u64,
    },
    /// The record belongs to another incarnation of the partition.
    PartitionIncarnation {
        /// The expected partition incarnation.
        expected: u64,
        /// The partition incarnation in the record.
        recorded: u64,
    },
    /// The record names another epoch, or an epoch past the static one.
    Epoch {
        /// The epoch the record must name.
        expected: ConfigurationEpoch,
        /// The epoch the record names.
        recorded: ConfigurationEpoch,
    },
    /// Two configurations of one epoch with different voters.
    Members {
        /// The expected voters.
        expected: ReplicaSet,
        /// The voters in the record.
        recorded: ReplicaSet,
    },
    /// Two configurations of one epoch bind different disks to `node`.
    Incarnation {
        /// Slot whose storage binding differs.
        node: u8,
        /// Disk bound by the expected configuration.
        expected: StorageIncarnation,
        /// Disk named by the recorded configuration.
        recorded: StorageIncarnation,
    },
    /// The configuration binds another disk to this node than the one it runs on.
    ForeignDisk {
        /// Slot whose storage binding differs.
        node: u8,
        /// Disk bound by the expected configuration.
        expected: StorageIncarnation,
        /// Disk on which the node is running.
        found: StorageIncarnation,
    },
}

impl fmt::Display for ConfigurationMismatch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotStaticDerivation => formatter
                .write_str("an epoch 0 configuration must list its nodes in ascending order"),
            Self::LocalNodeMissing { node } => {
                write!(
                    formatter,
                    "node {node} is not a voter of the expected configuration"
                )
            }
            Self::Group { expected, recorded } => write!(
                formatter,
                "record belongs to group {recorded:#x}, expected {expected:#x}"
            ),
            Self::PartitionIncarnation { expected, recorded } => write!(
                formatter,
                "record belongs to partition incarnation {recorded}, expected {expected}"
            ),
            Self::Epoch { expected, recorded } => write!(
                formatter,
                "record names configuration epoch {recorded}, expected {expected}"
            ),
            Self::Members { expected, recorded } => write!(
                formatter,
                "record lists voters {:?}, expected {:?}",
                recorded.nodes(),
                expected.nodes()
            ),
            Self::Incarnation {
                node,
                expected,
                recorded,
            } => write!(
                formatter,
                "record binds disk {recorded} to node {node}, expected {expected}"
            ),
            Self::ForeignDisk {
                node,
                expected,
                found,
            } => write!(
                formatter,
                "node {node} runs on disk {found}, its configuration binds {expected}"
            ),
        }
    }
}

impl Error for ConfigurationMismatch {}

#[cfg(test)]
mod tests {
    use super::*;

    const GROUP: u64 = 0x0001_0002_0003;
    const PARTITION_INCARNATION: u64 = 9;

    #[test]
    fn given_incarnations_when_building_a_configuration_should_bind_them_by_epoch() {
        let members = ReplicaSet::new(&[0, 1, 2]).expect("members");
        let unbound = [StorageIncarnation::UNBOUND; 3];
        let bound = incarnations(&[0, 1, 2]);

        let reordered = ReplicaSet::new(&[2, 0, 1]).expect("distinct voters");
        assert!(GroupConfiguration::new(ConfigurationEpoch::STATIC, reordered, &unbound).is_err());

        assert_eq!(
            GroupConfiguration::new(ConfigurationEpoch::STATIC, members, &unbound),
            Ok(GroupConfiguration::derived(members))
        );
        assert_eq!(
            GroupConfiguration::new(ConfigurationEpoch::STATIC, members, &bound),
            Err(ConfigurationError::Incarnation {
                node: 0,
                epoch: ConfigurationEpoch::STATIC
            })
        );
        assert_eq!(
            GroupConfiguration::new(ConfigurationEpoch::from(1), members, &unbound),
            Err(ConfigurationError::Incarnation {
                node: 0,
                epoch: ConfigurationEpoch::from(1)
            })
        );
        assert_eq!(
            GroupConfiguration::new(ConfigurationEpoch::from(1), members, &bound[..2]),
            Err(ConfigurationError::IncarnationCount {
                members: 3,
                incarnations: 2
            })
        );
        assert_eq!(
            GroupConfiguration::new(ConfigurationEpoch::from(u64::MAX), members, &bound),
            Err(ConfigurationError::EpochExhausted)
        );
        assert!(
            GroupConfiguration::new(ConfigurationEpoch::from(u64::MAX - 1), members, &bound)
                .is_ok()
        );
        let configuration =
            GroupConfiguration::new(ConfigurationEpoch::from(1), members, &bound).expect("valid");
        assert_eq!(configuration.incarnations(), &bound);
        assert!(!configuration.is_static_derivation());
    }

    #[test]
    fn given_a_disjoint_target_when_staging_should_make_every_incoming_node_a_bound_learner() {
        let source = ReplicaSet::new(&[0, 1, 2]).expect("source");
        let target = GroupConfiguration::new(
            ConfigurationEpoch::from(1),
            ReplicaSet::new(&[3, 1, 4]).expect("target"),
            &[
                StorageIncarnation::from(30),
                StorageIncarnation::from(10),
                StorageIncarnation::from(40),
            ],
        )
        .expect("target configuration");

        let learners = LearnerSet::incoming(&source, &target).expect("learners");

        assert_eq!(
            learners.learners(),
            &[
                Learner {
                    node: 3,
                    incarnation: StorageIncarnation::from(30),
                },
                Learner {
                    node: 4,
                    incarnation: StorageIncarnation::from(40),
                },
            ]
        );
        assert!(
            LearnerSet::incoming(&target.members(), &target)
                .expect("no incoming node")
                .is_empty()
        );
    }

    #[test]
    fn given_voters_and_learners_when_resolving_roles_should_give_learners_no_member_index() {
        let members = ReplicaSet::new(&[0, 1, 2]).expect("members");
        let configuration = GroupConfiguration::derived(members);
        let learner = Learner {
            node: 3,
            incarnation: StorageIncarnation::from(33),
        };
        let learners = LearnerSet::new(&members, &[learner]).expect("learners");
        assert!(!learners.is_empty());
        assert!(LearnerSet::EMPTY.is_empty());

        assert_eq!(
            configuration.role_of(1, &learners),
            Some(GroupRole::Voter { member: 1 })
        );
        assert_eq!(
            configuration.role_of(3, &learners),
            Some(GroupRole::Learner {
                incarnation: StorageIncarnation::from(33)
            })
        );
        assert_eq!(configuration.role_of(4, &learners), None);

        let voter_as_learner = Learner { node: 2, ..learner };
        assert_eq!(
            LearnerSet::new(&members, &[voter_as_learner]),
            Err(ConfigurationError::LearnerConflict { node: 2 })
        );
        assert_eq!(
            LearnerSet::new(&members, &[learner, learner]),
            Err(ConfigurationError::LearnerConflict { node: 3 })
        );
        let unbound = Learner {
            incarnation: StorageIncarnation::UNBOUND,
            ..learner
        };
        assert!(LearnerSet::new(&members, &[unbound]).is_err());
        let out_of_range = Learner {
            node: 32,
            ..learner
        };
        assert!(LearnerSet::new(&members, &[out_of_range]).is_err());
        let full = ReplicaSet::new(&(0..32).collect::<Vec<u8>>()).expect("full");
        assert!(matches!(
            LearnerSet::new(&full, &[learner]),
            Err(ConfigurationError::TooManyNodes { .. })
        ));
    }

    #[test]
    fn given_a_refused_or_mismatched_configuration_when_reported_should_name_the_node_and_epochs() {
        let refused = ConfigurationError::Incarnation {
            node: 3,
            epoch: ConfigurationEpoch::from(7),
        }
        .to_string();
        assert!(
            refused.contains("node 3") && refused.contains("epoch 7"),
            "{refused}"
        );
        let mismatch = ConfigurationMismatch::Epoch {
            expected: ConfigurationEpoch::from(4),
            recorded: ConfigurationEpoch::from(5),
        }
        .to_string();
        assert!(
            mismatch.contains("epoch 5") && mismatch.contains("expected 4"),
            "{mismatch}"
        );
    }

    #[test]
    fn given_a_reordered_identical_member_set_when_restoring_should_refuse() {
        let written = static_recorded(&[0, 1, 2]);
        let reordered = static_recorded(&[2, 0, 1]);

        // No static roster derives the reordered list, on either side.
        assert_eq!(
            reordered.check_restored(1, Some(&written)),
            Err(ConfigurationMismatch::NotStaticDerivation)
        );
        assert_eq!(
            reordered.check_restored(1, None),
            Err(ConfigurationMismatch::NotStaticDerivation)
        );
        assert_eq!(
            written.check_restored(1, Some(&reordered)),
            Err(ConfigurationMismatch::NotStaticDerivation)
        );
    }

    #[test]
    fn given_a_same_size_middle_removal_when_restoring_should_refuse() {
        let written = static_recorded(&[0, 1, 2]);
        let removed = static_recorded(&[0, 2, 3]);

        assert_eq!(
            removed.check_restored(2, Some(&written)),
            Err(ConfigurationMismatch::Members {
                expected: ReplicaSet::new(&[0, 2, 3]).expect("members"),
                recorded: ReplicaSet::new(&[0, 1, 2]).expect("members")
            })
        );
    }

    #[test]
    fn given_a_foreign_or_stale_record_when_restoring_should_refuse_before_any_vote() {
        let expected = recorded(1, &[0, 1, 2]);
        let foreign_group = RecordedConfiguration {
            group: GROUP + 1,
            ..expected
        };
        assert_eq!(
            expected.check_restored(0, Some(&foreign_group)),
            Err(ConfigurationMismatch::Group {
                expected: GROUP,
                recorded: GROUP + 1
            })
        );
        let foreign_incarnation = RecordedConfiguration {
            partition_incarnation: PARTITION_INCARNATION + 1,
            ..expected
        };
        assert!(matches!(
            expected.check_restored(0, Some(&foreign_incarnation)),
            Err(ConfigurationMismatch::PartitionIncarnation { .. })
        ));
        // A record ahead of a stale bootstrap source.
        let ahead = recorded(2, &[0, 1, 2]);
        assert!(matches!(
            expected.check_restored(0, Some(&ahead)),
            Err(ConfigurationMismatch::Epoch { .. })
        ));
        let mut other_disk = expected;
        other_disk.configuration = GroupConfiguration::new(
            ConfigurationEpoch::from(1),
            expected.configuration.members(),
            &incarnations(&[0, 7, 2]),
        )
        .expect("valid");
        assert!(matches!(
            expected.check_restored(0, Some(&other_disk)),
            Err(ConfigurationMismatch::Epoch { .. })
        ));
        assert_eq!(
            expected.check_restored(5, Some(&expected)),
            Err(ConfigurationMismatch::LocalNodeMissing { node: 5 })
        );
        assert!(matches!(
            expected.check_restored(0, Some(&expected)),
            Err(ConfigurationMismatch::Epoch { .. })
        ));
        // A missing record was written under the static epoch.
        assert_eq!(
            expected.check_restored(0, None),
            Err(ConfigurationMismatch::Epoch {
                expected: ConfigurationEpoch::from(1),
                recorded: ConfigurationEpoch::STATIC
            })
        );
        let static_expected = static_recorded(&[0, 1, 2]);
        assert_eq!(static_expected.check_restored(0, None), Ok(()));
        assert_eq!(
            static_expected.check_restored(0, Some(&static_expected)),
            Ok(())
        );
    }

    #[test]
    fn given_an_entered_target_record_when_metadata_holds_the_cut_should_vote_in_the_target() {
        let target = configuration(1, &[0, 1, 3]);
        let authority = moving(&[0, 1, 2], &target, true);
        let record = recorded(1, &[0, 1, 3]);

        for node in [0, 3] {
            assert_eq!(
                authority.restore(node, disk(node), Some(&record)),
                Ok(RestoredRole::Voter(target))
            );
        }
        // Publication committed the target before this copy restarted.
        let published = GroupAuthority {
            committed: target,
            transition: None,
            ..authority
        };
        assert_eq!(
            published.restore(3, disk(3), Some(&record)),
            Ok(RestoredRole::Voter(target))
        );
    }

    #[test]
    fn given_a_target_record_without_a_committed_cut_when_restoring_should_refuse() {
        let target = configuration(1, &[0, 1, 3]);
        let record = recorded(1, &[0, 1, 3]);
        let expected = Err(ConfigurationMismatch::Epoch {
            expected: ConfigurationEpoch::STATIC,
            recorded: ConfigurationEpoch::from(1),
        });

        assert_eq!(
            moving(&[0, 1, 2], &target, false).restore(3, disk(3), Some(&record)),
            expected
        );
        assert_eq!(
            static_authority(&[0, 1, 2]).restore(0, disk(0), Some(&record)),
            expected
        );
        let skipped = recorded(2, &[0, 1, 3]);
        assert!(matches!(
            moving(&[0, 1, 2], &target, true).restore(3, disk(3), Some(&skipped)),
            Err(ConfigurationMismatch::Epoch { .. })
        ));
    }

    #[test]
    fn given_a_same_size_reorder_when_restoring_should_accept_only_the_authorized_order() {
        let target = configuration(1, &[2, 0, 1]);
        let authority = moving(&[0, 1, 2], &target, true);

        assert_eq!(
            authority.restore(1, disk(1), Some(&recorded(1, &[2, 0, 1]))),
            Ok(RestoredRole::Voter(target))
        );
        assert_eq!(
            authority.restore(1, disk(1), Some(&recorded(1, &[1, 2, 0]))),
            Err(ConfigurationMismatch::Members {
                expected: ReplicaSet::new(&[2, 0, 1]).expect("members"),
                recorded: ReplicaSet::new(&[1, 2, 0]).expect("members")
            })
        );
    }

    #[test]
    fn given_a_foreign_disk_group_or_incarnation_when_restoring_should_refuse_before_any_vote() {
        let target = configuration(1, &[0, 1, 3]);
        let authority = moving(&[0, 1, 2], &target, true);
        let record = recorded(1, &[0, 1, 3]);

        assert_eq!(
            authority.restore(3, disk(7), Some(&record)),
            Err(ConfigurationMismatch::ForeignDisk {
                node: 3,
                expected: disk(3),
                found: disk(7)
            })
        );
        let mut other_disks = record;
        other_disks.configuration = GroupConfiguration::new(
            ConfigurationEpoch::from(1),
            target.members(),
            &[disk(0), disk(1), disk(9)],
        )
        .expect("configuration");
        assert_eq!(
            authority.restore(0, disk(0), Some(&other_disks)),
            Err(ConfigurationMismatch::Incarnation {
                node: 3,
                expected: disk(3),
                recorded: disk(9)
            })
        );
        let foreign_group = RecordedConfiguration {
            group: GROUP + 1,
            ..record
        };
        assert!(matches!(
            authority.restore(0, disk(0), Some(&foreign_group)),
            Err(ConfigurationMismatch::Group { .. })
        ));
        let stale_incarnation = RecordedConfiguration {
            partition_incarnation: PARTITION_INCARNATION - 1,
            ..record
        };
        assert!(matches!(
            authority.restore(0, disk(0), Some(&stale_incarnation)),
            Err(ConfigurationMismatch::PartitionIncarnation { .. })
        ));
        // A staging target is bound to its disk before it copies.
        let staging = moving(&[0, 1, 2], &target, false);
        assert!(matches!(
            staging.restore(3, disk(7), None),
            Err(ConfigurationMismatch::ForeignDisk { .. })
        ));
    }

    #[test]
    fn given_source_copies_when_restoring_should_stage_targets_and_retire_removed_nodes() {
        let source = GroupConfiguration::derived(ReplicaSet::new(&[0, 1, 2]).expect("members"));
        let target = configuration(1, &[0, 1, 3]);

        assert_eq!(
            moving(&[0, 1, 2], &target, false).restore(3, disk(3), None),
            Ok(RestoredRole::Learner(source))
        );
        // A source voter the target drops keeps its vote in the sealed source.
        assert_eq!(
            moving(&[0, 1, 2], &target, true).restore(2, disk(2), None),
            Ok(RestoredRole::Voter(source))
        );
        // Once the cut committed, a target member rejoins the target whatever
        // configuration it recorded last.
        for node in [0, 3] {
            assert_eq!(
                moving(&[0, 1, 2], &target, true).restore(node, disk(node), None),
                Ok(RestoredRole::Voter(target))
            );
        }
        assert_eq!(
            moving(&[0, 1, 2], &target, true).restore(0, disk(1), None),
            Err(ConfigurationMismatch::ForeignDisk {
                node: 0,
                expected: disk(0),
                found: disk(1),
            })
        );
        let published = GroupAuthority {
            committed: target,
            transition: None,
            ..static_authority(&[0, 1, 2])
        };
        assert_eq!(
            published.restore(2, disk(2), None),
            Ok(RestoredRole::Retiring)
        );
        // An overlap voter that never entered rejoins the published target.
        assert_eq!(
            published.restore(0, disk(0), None),
            Ok(RestoredRole::Voter(target))
        );
    }

    #[test]
    fn given_a_static_group_when_restoring_should_keep_the_epoch_zero_rules() {
        let authority = static_authority(&[0, 1, 2]);
        let derived = GroupConfiguration::derived(ReplicaSet::new(&[0, 1, 2]).expect("members"));

        assert_eq!(
            authority.restore(1, StorageIncarnation::UNBOUND, None),
            Ok(RestoredRole::Voter(derived))
        );
        assert_eq!(
            authority.restore(1, disk(1), Some(&static_recorded(&[0, 1, 2]))),
            Ok(RestoredRole::Voter(derived))
        );
        assert!(matches!(
            authority.restore(1, disk(1), Some(&static_recorded(&[0, 1, 3]))),
            Err(ConfigurationMismatch::Members { .. })
        ));
        let unordered = GroupAuthority {
            committed: GroupConfiguration {
                members: ReplicaSet::new(&[2, 0, 1]).expect("members"),
                ..derived
            },
            ..authority
        };
        assert_eq!(
            unordered.restore(1, disk(1), None),
            Err(ConfigurationMismatch::NotStaticDerivation)
        );
    }

    fn disk(node: u8) -> StorageIncarnation {
        StorageIncarnation::from(u128::from(node) + 100)
    }

    fn configuration(epoch: u64, nodes: &[u8]) -> GroupConfiguration {
        recorded(epoch, nodes).configuration
    }

    fn static_authority(nodes: &[u8]) -> GroupAuthority {
        GroupAuthority {
            group: GROUP,
            partition_incarnation: PARTITION_INCARNATION,
            committed: GroupConfiguration::derived(ReplicaSet::new(nodes).expect("members")),
            transition: None,
        }
    }

    fn moving(source: &[u8], target: &GroupConfiguration, cut_committed: bool) -> GroupAuthority {
        GroupAuthority {
            transition: Some(AuthorizedTransition {
                target: *target,
                cut_committed,
            }),
            ..static_authority(source)
        }
    }

    fn incarnations(nodes: &[u8]) -> Vec<StorageIncarnation> {
        nodes
            .iter()
            .map(|node| StorageIncarnation::from(u128::from(*node) + 100))
            .collect()
    }

    fn static_recorded(nodes: &[u8]) -> RecordedConfiguration {
        RecordedConfiguration {
            group: GROUP,
            partition_incarnation: PARTITION_INCARNATION,
            configuration: GroupConfiguration::derived(ReplicaSet::new(nodes).expect("members")),
        }
    }

    fn recorded(epoch: u64, nodes: &[u8]) -> RecordedConfiguration {
        RecordedConfiguration {
            group: GROUP,
            partition_incarnation: PARTITION_INCARNATION,
            configuration: GroupConfiguration::new(
                ConfigurationEpoch::from(epoch),
                ReplicaSet::new(nodes).expect("members"),
                &incarnations(nodes),
            )
            .expect("configuration"),
        }
    }
}
