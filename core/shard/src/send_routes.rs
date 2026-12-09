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

//! Which way a send to a partition that keeps the long-term log goes.
//!
//! While the partition places its batches, a send goes to the object store
//! first, see [`crate::fresh_writes`]. Otherwise it goes to the partition
//! with its messages. A switch of the topic's mode changes the way, and the
//! sends still on the old way must commit before any later send does:
//!
//! - After a switch to `geo_tiered`, a send waits behind the sends of its
//!   partition that wait for the store, so none of them is overtaken.
//! - After a switch to `geo`, a send waits behind the sends that went to the
//!   partition with their messages and are not answered yet. The partition
//!   itself takes no placed send until its long-term log holds every whole
//!   batch.
//!
//! A send that waits here leaves in the order the sends came. No send joins
//! the way it waits for, so the set it waits behind only shrinks and the
//! wait ends.

use crate::shards_table::ShardsTable;
use crate::{IggyShard, RestorableMetadataStm, Sender};
use consensus::PartitionsHandle;
use iggy_binary_protocol::{GenericHeader, Operation, PrepareHeader, RoutedRequestHeader};
use iggy_common::IggyError;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use partitions::IggyPartition;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::rc::Rc;

/// The submit channel a send arrived with.
type SubmitReply = Sender<Option<Message<GenericHeader>>>;

/// Where a send goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendRoute {
    /// To the object store, and then to its partition as a placed batch.
    Place,
    /// It waits here, behind the sends of its partition on the other way.
    Hold,
    /// To its partition, with its messages.
    Direct,
}

/// The sends of one partition that wait here.
#[derive(Default)]
struct HeldSends {
    sends: VecDeque<(Message<RoutedRequestHeader>, SubmitReply)>,
    /// Bytes of their requests.
    bytes: u64,
}

/// What a shard keeps of the ways its sends took.
#[derive(Default)]
pub struct SendRoutes {
    held: RefCell<BTreeMap<IggyNamespace, HeldSends>>,
    /// The sends of each partition that keeps the long-term log that went
    /// to the partition and are not answered yet.
    direct: Rc<RefCell<BTreeMap<IggyNamespace, usize>>>,
}

impl SendRoutes {
    fn direct_sends_of(&self, namespace: IggyNamespace) -> usize {
        self.direct.borrow().get(&namespace).copied().unwrap_or(0)
    }
}

/// A send that went to a partition that keeps the long-term log, counted
/// until it is dropped with the answer.
pub struct DirectSend {
    counts: Rc<RefCell<BTreeMap<IggyNamespace, usize>>>,
    namespace: IggyNamespace,
}

impl Drop for DirectSend {
    fn drop(&mut self) {
        let mut counts = self.counts.borrow_mut();
        if let Some(count) = counts.get_mut(&self.namespace) {
            *count -= 1;
            if *count == 0 {
                counts.remove(&self.namespace);
            }
        }
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    MJ: JournalHandle,
    <MJ as JournalHandle>::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: RestorableMetadataStm,
    T: ShardsTable,
    SB: SuperblockStore,
{
    /// Where `request` goes. Only a `SendMessages` to a partition here that
    /// keeps the long-term log and that this replica leads can take the
    /// object store or wait. Any other request goes to its partition, which
    /// answers a backup's with where the primary is.
    pub(crate) fn route_send(&self, request: &RoutedRequestHeader) -> SendRoute {
        let namespace = IggyNamespace::from_raw(request.group);
        if request.operation != Operation::SendMessages {
            return SendRoute::Direct;
        }
        if self
            .fresh_writes
            .routes
            .held
            .borrow()
            .contains_key(&namespace)
        {
            return SendRoute::Hold;
        }
        self.route_of(namespace)
    }

    /// Where the next send of `namespace` goes, with none of its sends
    /// waiting here before it.
    fn route_of(&self, namespace: IggyNamespace) -> SendRoute {
        let places = self
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .filter(|partition| {
                partition.consensus().is_primary() && partition.keeps_long_term_log()
            })
            .map(IggyPartition::places_batches);
        match places {
            Some(true) if self.fresh_writes.routes.direct_sends_of(namespace) > 0 => {
                SendRoute::Hold
            }
            Some(true) => SendRoute::Place,
            Some(false) if self.holds_fresh_sends_of(namespace) => SendRoute::Hold,
            Some(false) | None => SendRoute::Direct,
        }
    }

    /// Keep `request` until the sends of its partition on the other way
    /// are done. One past the partition's share of the shard's pending
    /// bytes is answered as not accepted, unless none of its partition's
    /// waits.
    pub(crate) fn hold_send(&self, request: Message<RoutedRequestHeader>, reply: SubmitReply) {
        let namespace = IggyNamespace::from_raw(request.header().group);
        let bytes = u64::from(request.header().size);
        let share = self.fresh_partition_pending_bytes_max();
        let mut held = self.fresh_writes.routes.held.borrow_mut();
        let sends = held.entry(namespace).or_default();
        if !sends.sends.is_empty() && sends.bytes.saturating_add(bytes) > share {
            drop(held);
            self.metrics.record_fresh_send_over_partition_share();
            Self::answer_partition_submit_deny(
                request.header(),
                Some(reply),
                &IggyError::TransientNotAccepted,
            );
            return;
        }
        sends.bytes = sends.bytes.saturating_add(bytes);
        sends.sends.push_back((request, reply));
    }

    /// Count a send that goes to its partition, if the partition keeps the
    /// long-term log, until the returned guard drops. The offsets the
    /// object store's sends of the partition were expected to commit at no
    /// longer hold once this one takes the next.
    pub(crate) fn count_direct_send(&self, namespace: IggyNamespace) -> Option<DirectSend> {
        let keeps_long_term_log = self
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .is_some_and(IggyPartition::keeps_long_term_log);
        if !keeps_long_term_log {
            return None;
        }
        self.forget_fresh_claim(namespace);
        let routes = &self.fresh_writes.routes;
        *routes.direct.borrow_mut().entry(namespace).or_default() += 1;
        Some(DirectSend {
            counts: Rc::clone(&routes.direct),
            namespace,
        })
    }

    /// Whether a send waits here.
    #[cfg(test)]
    pub(crate) fn holds_routed_sends(&self) -> bool {
        !self.fresh_writes.routes.held.borrow().is_empty()
    }

    /// Send on the sends that wait here and whose way is clear, in the order
    /// they came to each partition. The pump calls it after every event.
    #[allow(clippy::future_not_send)]
    pub(crate) async fn release_held_sends(&self) {
        let waiting: Vec<IggyNamespace> = self
            .fresh_writes
            .routes
            .held
            .borrow()
            .keys()
            .copied()
            .collect();
        for namespace in waiting {
            loop {
                let route = self.route_of(namespace);
                if route == SendRoute::Hold {
                    break;
                }
                let next = {
                    let mut held = self.fresh_writes.routes.held.borrow_mut();
                    let Some(sends) = held.get_mut(&namespace) else {
                        break;
                    };
                    let next = sends.sends.pop_front();
                    if let Some((request, _)) = &next {
                        sends.bytes = sends.bytes.saturating_sub(u64::from(request.header().size));
                    }
                    if sends.sends.is_empty() {
                        held.remove(&namespace);
                    }
                    next
                };
                let Some((request, reply)) = next else {
                    break;
                };
                if route == SendRoute::Place {
                    self.offer_routed_fresh_send(request, reply);
                } else {
                    self.submit_direct_send(request, reply).await;
                }
            }
        }
    }
}
