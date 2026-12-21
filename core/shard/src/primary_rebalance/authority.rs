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

//! When metadata frames take the partition primary rebalance authority away.
//! A frame that proves a newer view fences it on arrival. A vote or a probe
//! fences it once consensus handled it, since consensus can refuse it.

use super::consensus_ready;
use crate::commit_batch;
use crate::{IggyShard, MetadataStm};
use consensus::{MetadataHandle, VsrConsensus};
use iggy_binary_protocol::{Command, CommitEntry, PrepareHeader};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use server_common::sharding::METADATA_GROUP;
use server_common::{Message, MessageBag};

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
    MJ: JournalHandle,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: MetadataStm,
{
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "`MessageBag` has 25 variants, and only the four named here fence the \
                  rebalance authority before their handler runs"
    )]
    pub(crate) fn fence_rebalance_authority(&self, message: &MessageBag) {
        if message.routing().1 != METADATA_GROUP {
            return;
        }
        let Some(consensus) = self.plane.metadata().consensus.as_ref() else {
            return;
        };
        // Each of these proves a newer view that a quorum installed, and its
        // handler can suspend before consensus sees it.
        let newer = match message {
            MessageBag::StartView(message) => Some((Command::StartView, message.header().view))
                .filter(|&(_, view)| view >= consensus.view()),
            MessageBag::Commit(message) => commit_batch::verified_entries::<_, CommitEntry>(
                message,
                message.header().checksum_body,
            )
            .and_then(|entries| {
                entries
                    .iter()
                    .filter(|entry| entry.group == METADATA_GROUP)
                    .map(|entry| entry.view)
                    .max()
            })
            .filter(|&view| view > consensus.view())
            .map(|view| (Command::Commit, view)),
            MessageBag::Prepare(message) => Some((Command::Prepare, message.header().view))
                .filter(|&(_, view)| view > consensus.view()),
            MessageBag::RepairPrepare(message) => {
                Some((Command::RepairPrepare, message.header().0.view))
                    .filter(|&(_, view)| view > consensus.view())
            }
            _ => None,
        };
        // Drop authority before a metadata handler can suspend on persistence,
        // so no reply handled meanwhile grants a move or credits admission.
        if let Some((frame, view)) = newer {
            self.revoke_rebalance_authority(frame, view);
        }
    }

    /// Drops the rebalance authority once consensus handled a metadata `frame`
    /// of `view` and this replica no longer leads its view for sure. Runs
    /// before the handler first suspends, for the reason the fence on arrival
    /// gives. A frame consensus refused leaves it.
    pub(crate) fn fence_rebalance_authority_after_consensus(
        &self,
        consensus: &VsrConsensus<B>,
        frame: Command,
        view: u32,
    ) {
        if !consensus.is_primary() || !consensus_ready(consensus) || consensus.votes_to_leave_view()
        {
            self.revoke_rebalance_authority(frame, view);
        }
    }

    /// Drops the authority and the tiered storage verdict that holds only
    /// with it.
    fn revoke_rebalance_authority(&self, frame: Command, view: u32) {
        let mut state = self.primary_rebalance.borrow_mut();
        if state.view.is_some() {
            tracing::debug!(
                target: "shard",
                shard = self.id,
                ?frame,
                view,
                "metadata frame revoked the partition primary rebalance authority"
            );
        }
        state.reset_authority();
        drop(state);
        self.plane
            .metadata()
            .observe_tiered_storage_readiness(false);
    }
}
