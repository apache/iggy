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
use message_bus::{DirectoryPeer, IggyMessageBus};
use metadata::impls::metadata::StreamsFrontend;
use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tracing::{info, warn};

/// How often shard 0 looks for a membership change it has not applied yet.
const SYNC_INTERVAL: Duration = Duration::from_millis(100);

/// Keeps the metadata learners and the links to nodes outside the roster in
/// step with committed admissions, whether a commit, a replay or a state
/// transfer brought them.
pub(in crate::boot) struct LearnerSync {
    /// This node's own learner entry when it runs outside the roster. Its own
    /// admission may not have reached its metadata yet.
    own: Option<Learner>,
    join_peers: Option<(u64, u32, Vec<DirectoryPeer>)>,
    attempted: Cell<Option<(u64, u64)>>,
}

impl LearnerSync {
    pub(in crate::boot) const fn new(
        own: Option<Learner>,
        join_peers: Option<(u64, u32, Vec<DirectoryPeer>)>,
    ) -> Self {
        Self {
            own,
            join_peers,
            attempted: Cell::new(None),
        }
    }

    fn begin_sync(&self, revision: u64, installed_at: u64) -> bool {
        let state = Some((revision, installed_at));
        self.attempted.replace(state) != state
    }

    /// Apply the bound admissions when membership or the local configuration changes.
    pub(in crate::boot) fn sync(&self, shard: &ServerShard, bus: &IggyMessageBus) {
        let metadata = shard.plane.metadata();
        let Some(consensus) = metadata.consensus.as_ref() else {
            return;
        };
        let streams = metadata.mux_stm.streams();
        let revision = streams.cluster_revision();
        if !self.begin_sync(revision, consensus.installed_at()) {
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
        if let Some((admission, join_released, peers)) = &self.join_peers
            && revision < *admission
        {
            bus.set_placement_directory(peers.clone(), *join_released);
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
    use super::LearnerSync;

    #[test]
    fn given_a_refused_learner_sync_when_polling_should_retry_only_after_its_inputs_change() {
        let sync = LearnerSync::new(None, None);
        assert!(sync.begin_sync(3, 1));
        assert!(!sync.begin_sync(3, 1));
        assert!(sync.begin_sync(3, 2));
        assert!(sync.begin_sync(4, 2));
    }
}
