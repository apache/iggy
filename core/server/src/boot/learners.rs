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
use consensus::{ConfigurationEpoch, Learner, LearnerSet, MetadataHandle};
use message_bus::{DirectoryPeer, IggyMessageBus};
use metadata::impls::metadata::StreamsFrontend;
use std::cell::Cell;
use std::rc::Rc;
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
    synced_revision: Cell<Option<u64>>,
}

impl LearnerSync {
    pub(in crate::boot) const fn new(own: Option<Learner>) -> Self {
        Self {
            own,
            synced_revision: Cell::new(None),
        }
    }

    /// Apply the bound admissions once per membership revision.
    pub(in crate::boot) fn sync(&self, shard: &ServerShard, bus: &IggyMessageBus) {
        let metadata = shard.plane.metadata();
        let Some(consensus) = metadata.consensus.as_ref() else {
            return;
        };
        let streams = metadata.mux_stm.streams();
        let revision = streams.cluster_revision();
        if self.synced_revision.get() == Some(revision) {
            return;
        }
        let self_node = consensus.node_id();
        let members = *consensus.members();
        let bound: Vec<_> = streams
            .bound_nodes()
            .into_iter()
            .filter(|admission| {
                admission.slot.get() != self_node && members.member(admission.slot.get()).is_none()
            })
            .collect();
        let mut learners: Vec<Learner> = bound
            .iter()
            .map(|admission| Learner {
                node: admission.slot.get(),
                incarnation: admission.bound_incarnation,
                admitted_at: ConfigurationEpoch::STATIC,
            })
            .chain(self.own)
            .collect();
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
        bus.set_directory_peers(
            bound
                .iter()
                .filter_map(|admission| {
                    Some(DirectoryPeer {
                        slot: admission.slot.get(),
                        endpoint: admission.endpoint.replica_endpoint()?,
                        storage_incarnation: admission.bound_incarnation,
                    })
                })
                .collect(),
        );
        self.synced_revision.set(Some(revision));
    }
}

/// Sync `shard` now, then every [`SYNC_INTERVAL`] for the life of its runtime.
pub(in crate::boot) fn spawn_learner_sync(
    shard: &Rc<ServerShard>,
    bus: &Rc<IggyMessageBus>,
    sync: LearnerSync,
) {
    sync.sync(shard, bus);
    let shard = Rc::clone(shard);
    let bus = Rc::clone(bus);
    compio::runtime::spawn(async move {
        loop {
            compio::time::sleep(SYNC_INTERVAL).await;
            sync.sync(&shard, &bus);
        }
    })
    .detach();
}
