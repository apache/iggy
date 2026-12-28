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

use crate::shell::ServerShard;
use consensus::{Learner, LearnerSet, MetadataHandle};
use message_bus::replica::join::{JoinAcceptance, JoinVoters};
use message_bus::{DirectoryPeer, IggyMessageBus};
use metadata::impls::metadata::StreamsFrontend;
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tracing::{info, warn};

/// How often shard 0 looks for a membership change it has not applied yet.
const SYNC_INTERVAL: Duration = Duration::from_millis(100);

/// The voters that a seed named. This node links with them until its own
/// metadata reaches the revision of the answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::boot) struct SeedDirectory {
    pub(in crate::boot) revision: u64,
    released_slots: u32,
    /// The voters outside the static roster.
    pub(in crate::boot) voters: Vec<DirectoryPeer>,
}

impl SeedDirectory {
    /// The voters of `group` that the static roster does not list.
    pub(in crate::boot) fn new(
        revision: u64,
        group: &JoinVoters,
        in_roster: impl Fn(u8) -> bool,
    ) -> Self {
        Self {
            revision,
            released_slots: group.released_slots,
            voters: group
                .members
                .iter()
                .filter(|peer| !in_roster(peer.slot))
                .cloned()
                .collect(),
        }
    }

    /// `None` while the static roster still votes, which every node knows.
    pub(in crate::boot) fn from_answer(answer: &JoinAcceptance) -> Option<Self> {
        let group = answer.configuration.as_ref()?;
        Some(Self::new(answer.directory_revision, group, |slot| {
            answer
                .members
                .iter()
                .any(|member| member.slot == slot && !member.storage_incarnation.is_bound())
        }))
    }
}

/// The newest [`SeedDirectory`], shared with the driver that asks the seeds.
pub(in crate::boot) type SharedSeedDirectory = Rc<RefCell<Option<SeedDirectory>>>;

/// Keeps the metadata learners and the links to nodes outside the roster in
/// step with committed admissions, whether a commit, a replay or a state
/// transfer brought them.
pub(in crate::boot) struct LearnerSync {
    /// This node's own learner entry when it runs outside the roster. Its own
    /// admission may not have reached its metadata yet.
    own: Option<Learner>,
    seed_directory: SharedSeedDirectory,
    attempted: Cell<Option<SyncInputs>>,
}

/// What a sync depends on. It runs again only once one of them changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SyncInputs {
    revision: u64,
    installed_at: u64,
    seed_revision: Option<u64>,
}

impl LearnerSync {
    pub(in crate::boot) const fn new(
        own: Option<Learner>,
        seed_directory: SharedSeedDirectory,
    ) -> Self {
        Self {
            own,
            seed_directory,
            attempted: Cell::new(None),
        }
    }

    fn begin_sync(&self, inputs: SyncInputs) -> bool {
        self.attempted.replace(Some(inputs)) != Some(inputs)
    }

    /// Apply the bound admissions when membership or the local configuration changes.
    pub(in crate::boot) fn sync(&self, shard: &ServerShard, bus: &IggyMessageBus) {
        let metadata = shard.plane.metadata();
        let Some(consensus) = metadata.consensus.as_ref() else {
            return;
        };
        let streams = metadata.mux_stm.streams();
        let revision = streams.cluster_revision();
        let seed_directory = self.seed_directory.borrow();
        if !self.begin_sync(SyncInputs {
            revision,
            installed_at: consensus.installed_at(),
            seed_revision: seed_directory.as_ref().map(|directory| directory.revision),
        }) {
            return;
        }
        let self_node = consensus.node_id();
        let members = consensus.members();
        // An admitted node that entered the voters keeps its directory entry.
        let (directory_peers, mut learners, released) = streams.read(|inner| {
            let mut peers = Vec::new();
            let mut learners = Vec::new();
            for admission in inner.cluster.bound_nodes() {
                let slot = admission.slot.get();
                if slot != self_node
                    && let Some(endpoint) = admission
                        .endpoint
                        .replica_target()
                        .and_then(|endpoint| super::rehearsal::replica(slot, endpoint))
                {
                    peers.push(DirectoryPeer {
                        slot,
                        endpoint,
                        certificate: admission.certificate,
                        storage_incarnation: admission.bound_incarnation,
                    });
                    if members.member(slot).is_none()
                        && inner.cluster.removed_metadata_voter(slot).is_none()
                    {
                        learners.push(Learner {
                            node: slot,
                            incarnation: admission.bound_incarnation,
                        });
                    }
                }
            }
            learners.extend(self.own.filter(|own| {
                members.member(own.node).is_none()
                    && inner.cluster.removed_metadata_voter(own.node).is_none()
            }));
            (peers, learners, inner.cluster.released_slots())
        });
        learners.sort_by_key(|learner| learner.node);
        match LearnerSet::new(&members, &learners).map(|set| consensus.register_learners(set)) {
            Ok(Ok(())) => info!(
                revision,
                learners = learners.len(),
                "The metadata group has {} learners at membership revision {revision}.",
                learners.len()
            ),
            Ok(Err(error)) => {
                warn!(
                    revision,
                    "The metadata group refuses the learners of membership revision {revision}: {error}"
                );
                return;
            }
            Err(error) => {
                warn!(
                    revision,
                    "Membership revision {revision} names an invalid learner set: {error}"
                );
                return;
            }
        }
        if let Some(directory) = seed_directory.as_ref()
            && revision < directory.revision
        {
            bus.set_placement_directory(directory.voters.clone(), directory.released_slots);
            return;
        }
        bus.set_placement_directory(directory_peers, released);
    }
}

/// Sync `shard` now, then every [`SYNC_INTERVAL`] until `shutdown` is set.
/// The bus awaits the task on its own shutdown.
pub(in crate::boot) fn spawn_learner_sync(
    shard: &Rc<ServerShard>,
    bus: &Rc<IggyMessageBus>,
    sync: LearnerSync,
    shutdown: Arc<AtomicBool>,
) {
    sync.sync(shard, bus);
    let shard = Rc::clone(shard);
    let task_bus = Rc::clone(bus);
    let task = compio::runtime::spawn(async move {
        loop {
            compio::time::sleep(SYNC_INTERVAL).await;
            if shutdown.load(Ordering::Relaxed) {
                break;
            }
            sync.sync(&shard, &task_bus);
        }
    });
    bus.track_background(task);
}

#[cfg(test)]
mod tests {
    use super::{LearnerSync, SyncInputs};
    use std::rc::Rc;

    #[test]
    fn given_a_refused_learner_sync_when_polling_should_retry_only_after_its_inputs_change() {
        let sync = LearnerSync::new(None, Rc::default());
        let first = SyncInputs {
            revision: 3,
            installed_at: 1,
            seed_revision: None,
        };
        assert!(sync.begin_sync(first));
        assert!(!sync.begin_sync(first));
        for changed in [
            SyncInputs {
                installed_at: 2,
                ..first
            },
            SyncInputs {
                revision: 4,
                ..first
            },
            SyncInputs {
                seed_revision: Some(9),
                ..first
            },
        ] {
            assert!(sync.begin_sync(changed));
        }
    }
}
