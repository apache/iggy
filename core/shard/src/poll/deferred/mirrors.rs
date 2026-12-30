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

//! The mirrors that the shard of a connection keeps of the partitions of
//! other shards that its readiness waits name.

use super::{Mirror, MirrorSince, MirrorUse, ReadinessTarget, ReadinessWatch, ReadyTarget};
use crate::IggyShard;
use crate::shards_table::ShardsTable;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use server_common::sharding::IggyNamespace;

/// The routing of a readiness wait on the shard of its connection.
impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    T: ShardsTable,
    SB: SuperblockStore,
{
    /// The watch that the next frame to an owner asks for.
    pub(crate) fn next_readiness_watch(&self) -> ReadinessWatch {
        let mut mirrors = self.deferred_polls.mirrors.borrow_mut();
        mirrors.next_seq = mirrors.next_seq.wrapping_add(1);
        ReadinessWatch {
            shard: self.id,
            seq: mirrors.next_seq,
        }
    }

    /// How this shard evaluates `target` of `owner`. A mirror that finds an
    /// error in the partition, or that lags the install of a group owner,
    /// sends the target to the owner, so that no wait gets a stale error from
    /// a mirror.
    pub(crate) fn mirror_use(
        &self,
        owner: u16,
        target: &ReadinessTarget,
        primary: bool,
        now: u64,
    ) -> MirrorUse {
        let mut mirrors = self.deferred_polls.mirrors.borrow_mut();
        let Some(mirror) = mirrors.entries.get_mut(&target.namespace) else {
            return MirrorUse::Owner;
        };
        mirror.used = now;
        let serves = mirror.owner == owner
            && mirror
                .state
                .as_ref()
                .is_some_and(|state| matches!(state.check(primary, target), Ok(true)));
        if !serves {
            MirrorUse::Owner
        } else if mirror.interest {
            MirrorUse::Current
        } else {
            MirrorUse::Snapshot {
                pushes: mirror.pushes,
            }
        }
    }

    /// How the mirror of `namespace` changed since a wait read it after its
    /// `pushes`-th push.
    pub(crate) fn mirror_since(&self, namespace: IggyNamespace, pushes: u64) -> MirrorSince {
        match self.deferred_polls.mirrors.borrow().entries.get(&namespace) {
            Some(mirror) if mirror.pushes == pushes => MirrorSince::Unchanged,
            Some(mirror) if mirror.interest => MirrorSince::Current,
            Some(_) => MirrorSince::Pushed,
            None => MirrorSince::Unchanged,
        }
    }

    /// `target` as its mirror finds it now, if it holds messages. A wait reads
    /// a mirror this way after the pushes that came while it waited, which no
    /// evaluation of the wait saw.
    pub(crate) fn mirror_ready(
        &self,
        primary: bool,
        target: &ReadinessTarget,
    ) -> Option<ReadyTarget>
    where
        M: StreamsFrontend,
    {
        let readiness = self.evaluate_readiness(primary, target).ok()?;
        (readiness.available > 0).then_some(ReadyTarget {
            partition_id: target.partition_id,
            available: readiness.available,
            known_bytes: None,
        })
    }

    /// Asks the owners of the mirrors of `namespaces` to push each commit
    /// here until no wait names the mirror, so the next waits on them need
    /// no second evaluation.
    pub(crate) fn hold_mirrors(&self, namespaces: Vec<IggyNamespace>)
    where
        M: StreamsFrontend,
    {
        {
            let mut mirrors = self.deferred_polls.mirrors.borrow_mut();
            for namespace in &namespaces {
                if let Some(mirror) = mirrors.entries.get_mut(namespace) {
                    mirror.held = true;
                }
            }
        }
        self.tell_mirror_owners(namespaces, true);
    }

    /// Mirrors `namespaces` under `seq`, after `owner` took the frame that
    /// watches them. A mirror keeps its state until the owner pushes for the
    /// new sequence.
    pub(crate) fn mirror_partitions(
        &self,
        owner: u16,
        seq: u64,
        namespaces: &[IggyNamespace],
        now: u64,
    ) {
        let mut mirrors = self.deferred_polls.mirrors.borrow_mut();
        for namespace in namespaces {
            let mirror = mirrors.entries.entry(*namespace).or_insert(Mirror {
                owner,
                seq,
                state: None,
                used: now,
                pushed: now,
                pushes: 0,
                interest: false,
                held: false,
            });
            // A new owner holds no news of this shard's parked waits.
            if mirror.owner != owner {
                mirror.interest = false;
                mirror.held = false;
            }
            mirror.owner = owner;
            mirror.seq = seq;
            mirror.used = now;
        }
    }
}
