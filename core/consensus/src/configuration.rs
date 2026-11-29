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
    pub const STATIC: Self = Self(0);

    /// The epoch after this one, `None` once no later epoch is left.
    #[must_use]
    pub const fn next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(next) if next < u64::MAX => Some(Self(next)),
            _ => None,
        }
    }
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

    #[must_use]
    pub const fn epoch(&self) -> ConfigurationEpoch {
        self.epoch
    }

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
    Voter { member: u8 },
    /// Holds no member index, so nothing of it enters a member-indexed collection.
    Learner { incarnation: StorageIncarnation },
}

/// One node that copies a group's state without voting in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Learner {
    pub node: u8,
    pub incarnation: StorageIncarnation,
    /// The configuration epoch the learner was admitted under.
    pub admitted_at: ConfigurationEpoch,
}

/// The learners of one group, kept beside its voters and disjoint from them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LearnerSet {
    learners: Vec<Learner>,
}

impl LearnerSet {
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
                return Err(ConfigurationError::Incarnation {
                    node: learner.node,
                    epoch: learner.admitted_at,
                });
            }
        }
        Ok(Self {
            learners: learners.to_vec(),
        })
    }

    #[must_use]
    pub fn learners(&self) -> &[Learner] {
        &self.learners
    }

    #[must_use]
    pub fn learner(&self, node: u8) -> Option<&Learner> {
        self.learners.iter().find(|learner| learner.node == node)
    }

    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.learners.is_empty()
    }
}

/// A group's configuration with the group it belongs to, as the group's own
/// superblock records it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordedConfiguration {
    pub group: u64,
    /// Partition incarnation of the group, zero for metadata.
    pub partition_incarnation: u64,
    pub configuration: GroupConfiguration,
}

impl RecordedConfiguration {
    /// Check what a restored superblock records against this configuration,
    /// which must come from a source independent of that record. `None` is a
    /// record of the static epoch 0 configuration.
    ///
    /// # Errors
    /// The first difference, so the record cannot authorize a vote under
    /// another configuration.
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
        let positions = usize::from(expected.members.len().max(found.members.len()));
        for index in 0..positions {
            let member = u8::try_from(index).unwrap_or(u8::MAX);
            let (expected_node, recorded_node) =
                (expected.members.node(member), found.members.node(member));
            if expected_node != recorded_node {
                return Err(ConfigurationMismatch::Member {
                    member,
                    expected: expected_node,
                    recorded: recorded_node,
                });
            }
        }
        for ((node, expected_incarnation), recorded_incarnation) in expected
            .members
            .nodes()
            .iter()
            .zip(expected.incarnations())
            .zip(found.incarnations())
        {
            if expected_incarnation != recorded_incarnation {
                return Err(ConfigurationMismatch::Incarnation {
                    node: *node,
                    expected: *expected_incarnation,
                    recorded: *recorded_incarnation,
                });
            }
        }
        Ok(())
    }
}

/// Why a [`GroupConfiguration`] or [`LearnerSet`] cannot be built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigurationError {
    NotStaticDerivation,
    Members(ReplicaSetError),
    IncarnationCount {
        members: u8,
        incarnations: usize,
    },
    /// A static epoch names a bound disk, or a later epoch an unbound slot.
    Incarnation {
        node: u8,
        epoch: ConfigurationEpoch,
    },
    EpochExhausted,
    LearnerConflict {
        node: u8,
    },
    TooManyNodes {
        voters: u8,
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
    LocalNodeMissing {
        node: u8,
    },
    Group {
        expected: u64,
        recorded: u64,
    },
    PartitionIncarnation {
        expected: u64,
        recorded: u64,
    },
    Epoch {
        expected: ConfigurationEpoch,
        recorded: ConfigurationEpoch,
    },
    /// The node at member index `member`, `None` past the end of the list.
    Member {
        member: u8,
        expected: Option<u8>,
        recorded: Option<u8>,
    },
    Incarnation {
        node: u8,
        expected: StorageIncarnation,
        recorded: StorageIncarnation,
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
            Self::Member {
                member,
                expected,
                recorded,
            } => write!(
                formatter,
                "member {member} is node {recorded:?} in the record, expected node {expected:?}"
            ),
            Self::Incarnation {
                node,
                expected,
                recorded,
            } => write!(
                formatter,
                "node {node} has storage incarnation {recorded} in the record, expected {expected}"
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
    fn given_epochs_when_advancing_should_refuse_to_reach_the_last_value() {
        assert_eq!(
            ConfigurationEpoch::STATIC.next(),
            Some(ConfigurationEpoch::from(1))
        );
        assert_eq!(ConfigurationEpoch::from(u64::MAX - 1).next(), None);
        assert_eq!(ConfigurationEpoch::from(u64::MAX).next(), None);
    }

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
    fn given_voters_and_learners_when_resolving_roles_should_give_learners_no_member_index() {
        let members = ReplicaSet::new(&[0, 1, 2]).expect("members");
        let configuration = GroupConfiguration::derived(members);
        let learner = Learner {
            node: 3,
            incarnation: StorageIncarnation::from(33),
            admitted_at: ConfigurationEpoch::STATIC,
        };
        let learners = LearnerSet::new(&members, &[learner]).expect("learners");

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
    fn given_a_reordered_identical_member_set_when_restoring_should_refuse() {
        let written = recorded(1, &[0, 1, 2]);
        let reordered = recorded(1, &[2, 0, 1]);

        assert_eq!(
            reordered.check_restored(1, Some(&written)),
            Err(ConfigurationMismatch::Member {
                member: 0,
                expected: Some(2),
                recorded: Some(0)
            })
        );
        // A record from before configurations were recorded derived epoch 0,
        // and no static roster derives the reordered list.
        let static_reordered = RecordedConfiguration {
            configuration: GroupConfiguration::derived(ReplicaSet::new(&[2, 0, 1]).expect("set")),
            ..reordered
        };
        assert_eq!(
            static_reordered.check_restored(1, None),
            Err(ConfigurationMismatch::NotStaticDerivation)
        );
    }

    #[test]
    fn given_a_same_size_middle_removal_when_restoring_should_refuse() {
        let written = recorded(1, &[0, 1, 2]);
        let removed = recorded(1, &[0, 2, 3]);

        assert_eq!(
            removed.check_restored(2, Some(&written)),
            Err(ConfigurationMismatch::Member {
                member: 1,
                expected: Some(2),
                recorded: Some(1)
            })
        );
        // The removal is a later configuration than the static one a record
        // without a configuration was written under.
        let later = recorded(2, &[0, 2, 3]);
        assert_eq!(
            later.check_restored(2, None),
            Err(ConfigurationMismatch::Epoch {
                expected: ConfigurationEpoch::from(2),
                recorded: ConfigurationEpoch::STATIC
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
            Err(ConfigurationMismatch::Incarnation { node: 1, .. })
        ));
        assert_eq!(
            expected.check_restored(5, Some(&expected)),
            Err(ConfigurationMismatch::LocalNodeMissing { node: 5 })
        );
        assert_eq!(expected.check_restored(0, Some(&expected)), Ok(()));
        let static_expected = RecordedConfiguration {
            configuration: GroupConfiguration::derived(expected.configuration.members()),
            ..expected
        };
        assert_eq!(static_expected.check_restored(0, None), Ok(()));
    }

    fn incarnations(nodes: &[u8]) -> Vec<StorageIncarnation> {
        nodes
            .iter()
            .map(|node| StorageIncarnation::from(u128::from(*node) + 100))
            .collect()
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
