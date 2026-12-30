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
//! wait ends. When the store gives up a send of the partition, every send
//! that waits here behind it is answered as not accepted too, so none
//! commits ahead of the one its producer sends again.
//!
//! A send that goes to the partition with its messages also waits here when
//! the partition's long-term backlog passed its limit, as long as
//! [`backlog_delay`] says, and is answered as not accepted once the backlog
//! passes twice the limit: nothing but the rewrite takes those messages off
//! the local disk, and it stops while the store does not answer.

use crate::fresh_writes::SendTenure;
use crate::fresh_writes::micros;
use crate::poll::ConsumerAttachment;
use crate::rewrite_pacing::{backlog_delay, backlog_refuses};
use crate::shards_table::ShardsTable;
use crate::{IggyShard, RestorableMetadataStm, Sender};
use consensus::{Consensus, PartitionsHandle};
use iggy_binary_protocol::{GenericHeader, Operation, PrepareHeader, RoutedRequestHeader};
use iggy_common::IggyError;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use partitions::IggyPartition;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use std::cell::{Cell, RefCell};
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

/// How the long-term backlog of its partition lets a send go on.
enum BacklogPace {
    Now,
    /// Not before this time on the bus's monotonic clock.
    Until(u64),
    Refused,
}

/// A send that waits here.
struct HeldSend {
    request: Message<RoutedRequestHeader>,
    reply: SubmitReply,
    attachment: Option<ConsumerAttachment>,
    /// The bus's monotonic clock before which it does not leave, for the
    /// backlog of its partition.
    due_at: Option<u64>,
    tenure: Option<SendTenure>,
}

/// The sends of one partition that wait here.
#[derive(Default)]
struct HeldSends {
    sends: VecDeque<HeldSend>,
    /// Bytes of their requests.
    bytes: u64,
}

/// What a shard keeps of the ways its sends took.
#[derive(Default)]
pub struct SendRoutes {
    held: RefCell<BTreeMap<IggyNamespace, HeldSends>>,
    /// Bytes of the requests of every send that waits here, which count
    /// against the shard's cap of pending bytes with the sends that wait
    /// for the store.
    held_bytes: Cell<u64>,
    /// The sends of each partition that keeps the long-term log that went
    /// to the partition and are not answered yet.
    direct: Rc<RefCell<BTreeMap<IggyNamespace, usize>>>,
}

impl SendRoutes {
    fn direct_sends_of(&self, namespace: IggyNamespace) -> usize {
        self.direct.borrow().get(&namespace).copied().unwrap_or(0)
    }

    /// Bytes of the requests of every send that waits here.
    pub(crate) const fn held_bytes(&self) -> u64 {
        self.held_bytes.get()
    }

    /// Whether a send of `namespace` waits here, the first of which arrived
    /// in a tenure that `matches`.
    pub(crate) fn holds_from(
        &self,
        namespace: IggyNamespace,
        matches: impl FnOnce(Option<SendTenure>) -> bool,
    ) -> bool {
        self.held
            .borrow()
            .get(&namespace)
            .and_then(|held| held.sends.front())
            .is_some_and(|send| matches(send.tenure))
    }

    /// When the first send of a partition that waits here for its backlog
    /// may leave, on the bus's monotonic clock.
    pub(crate) fn next_due(&self) -> Option<u64> {
        self.held
            .borrow()
            .values()
            .filter_map(|held| held.sends.front().and_then(|send| send.due_at))
            .min()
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
                let _: Option<usize> = counts.remove(&self.namespace);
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
    /// keeps the long-term log and that this replica leads in normal status
    /// can take the object store or wait. Any other request goes to its
    /// partition, which answers a backup's with where the primary is.
    ///
    /// The sends of the partition that arrived in an earlier tenure are
    /// answered first, so `request` waits behind none of them.
    pub(crate) fn route_send(&self, request: &RoutedRequestHeader) -> SendRoute {
        let namespace = IggyNamespace::from_raw(request.group);
        if request.operation != Operation::SendMessages {
            return SendRoute::Direct;
        }
        self.end_sends_of_other_tenures(namespace);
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
                let consensus = partition.consensus();
                consensus.is_primary() && consensus.is_normal() && partition.keeps_long_term_log()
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

    /// Hand `request` to its partition with its messages, once the backlog
    /// of its partition lets it go on.
    pub(crate) async fn submit_paced_direct_send(
        &self,
        request: Message<RoutedRequestHeader>,
        reply: SubmitReply,
        attachment: Option<ConsumerAttachment>,
    ) {
        match self.backlog_pace(request.header()) {
            BacklogPace::Now => self.submit_direct_send(request, reply).await,
            BacklogPace::Until(due_at) => {
                self.hold_send_until(request, reply, attachment, Some(due_at));
            }
            BacklogPace::Refused => {
                let _: bool = Self::answer_partition_submit_deny(
                    request.header(),
                    Some(reply),
                    &IggyError::TransientNotAccepted,
                );
            }
        }
    }

    /// Count a send that goes to its partition, if the partition keeps the
    /// long-term log, until the returned guard drops.
    pub(crate) fn count_direct_send(&self, namespace: IggyNamespace) -> Option<DirectSend> {
        let keeps_long_term_log = self
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .is_some_and(IggyPartition::keeps_long_term_log);
        if !keeps_long_term_log {
            return None;
        }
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
    pub(crate) async fn release_held_sends(&self) {
        self.deny_held_sends_of_other_tenures();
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
                let now = self.bus.monotonic_micros();
                let waits_for_backlog = {
                    let mut held = self.fresh_writes.routes.held.borrow_mut();
                    let front = held
                        .get_mut(&namespace)
                        .and_then(|held| held.sends.front_mut());
                    match front {
                        Some(send) if send.due_at.is_some_and(|due_at| due_at > now) => true,
                        Some(send) => {
                            // A send past its delay can still wait for an
                            // upload. Kept, its deadline would wake the pump
                            // at once on every turn until the upload ends.
                            send.due_at = None;
                            false
                        }
                        None => false,
                    }
                };
                if waits_for_backlog {
                    break;
                }
                let route = self.route_of(namespace);
                if route == SendRoute::Hold {
                    break;
                }
                if route == SendRoute::Direct {
                    // The backlog can cross the refusal limit while a send waits
                    // here for its delay. A send let through now would commit
                    // past that limit, so refuse it and the sends behind it,
                    // which must not overtake its resend. The recheck records no
                    // delayed send: the pacing on arrival already counted a send
                    // that still sits between one and two limits.
                    let refused = {
                        let held = self.fresh_writes.routes.held.borrow();
                        held.get(&namespace)
                            .and_then(|sends| sends.sends.front())
                            .is_some_and(|send| self.backlog_refuses_send(send.request.header()))
                    };
                    if refused {
                        self.deny_held_sends(namespace);
                        break;
                    }
                }
                let next = {
                    let routes = &self.fresh_writes.routes;
                    let mut held = routes.held.borrow_mut();
                    let Some(sends) = held.get_mut(&namespace) else {
                        break;
                    };
                    let next = sends.sends.pop_front();
                    if let Some(send) = &next {
                        let bytes = u64::from(send.request.header().size);
                        sends.bytes = sends.bytes.saturating_sub(bytes);
                        routes
                            .held_bytes
                            .set(routes.held_bytes.get().saturating_sub(bytes));
                    }
                    if sends.sends.is_empty() {
                        let _: Option<HeldSends> = held.remove(&namespace);
                    }
                    next
                };
                let Some(HeldSend {
                    request,
                    reply,
                    attachment,
                    ..
                }) = next
                else {
                    break;
                };
                if let Err(error) = self.authorize_partition_write(&request, attachment.as_ref()) {
                    self.metrics.record_fresh_send_denied();
                    let _: bool =
                        Self::answer_partition_submit_deny(request.header(), Some(reply), &error);
                    if matches!(error, IggyError::TransientNotAccepted) {
                        self.deny_held_sends(namespace);
                        break;
                    }
                    continue;
                }
                if route == SendRoute::Place {
                    // The sends behind a refused one would commit ahead of
                    // its resend.
                    if self.offer_routed_fresh_send(request, reply, attachment) {
                        self.deny_held_sends(namespace);
                        break;
                    }
                } else {
                    self.submit_direct_send(request, reply).await;
                }
            }
        }
    }

    /// Answer as not accepted the sends that wait here for each partition
    /// whose tenure is no longer the one they arrived in, or that arrived in
    /// none. They arrived in the tenures of the partition in order, so the
    /// first one tells for all.
    fn deny_held_sends_of_other_tenures(&self) {
        let stale: Vec<IggyNamespace> = self
            .fresh_writes
            .routes
            .held
            .borrow()
            .iter()
            .filter(|(namespace, held)| {
                held.sends
                    .front()
                    .is_some_and(|send| !self.in_send_tenure(**namespace, send.tenure))
            })
            .map(|(namespace, _)| *namespace)
            .collect();
        for namespace in stale {
            self.deny_held_sends(namespace);
        }
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    T: ShardsTable,
    SB: SuperblockStore,
{
    /// Keep `request` until the sends of its partition on the other way
    /// are done, and the backlog of its partition lets it go on.
    pub(crate) fn hold_send(
        &self,
        request: Message<RoutedRequestHeader>,
        reply: SubmitReply,
        attachment: Option<ConsumerAttachment>,
    ) {
        let due_at = match self.backlog_pace(request.header()) {
            BacklogPace::Refused => {
                let _: bool = Self::answer_partition_submit_deny(
                    request.header(),
                    Some(reply),
                    &IggyError::TransientNotAccepted,
                );
                return;
            }
            BacklogPace::Until(due_at) => Some(due_at),
            BacklogPace::Now => None,
        };
        self.hold_send_until(request, reply, attachment, due_at);
    }

    /// How the long-term backlog of the partition of `request` lets it go
    /// on. Only a send that goes to a partition this replica leads in normal
    /// status with its messages waits for the backlog here: a placed send
    /// waits in the fresh writes, and any other replica answers with where
    /// the primary is.
    fn backlog_pace(&self, request: &RoutedRequestHeader) -> BacklogPace {
        let Some((backlog, limit)) = self.backlog_against_limit(request) else {
            return BacklogPace::Now;
        };
        if backlog_refuses(backlog, limit) {
            return BacklogPace::Refused;
        }
        backlog_delay(backlog, limit).map_or(BacklogPace::Now, |delay| {
            self.metrics.record_long_term_delayed_send();
            BacklogPace::Until(self.bus.monotonic_micros().saturating_add(micros(delay)))
        })
    }

    /// Whether the long-term backlog of the partition of `request` sits past
    /// the refusal bound. Reads the same backlog as [`Self::backlog_pace`]
    /// without recording a delayed send, so a held send rechecked on release
    /// is counted once, not again.
    fn backlog_refuses_send(&self, request: &RoutedRequestHeader) -> bool {
        self.backlog_against_limit(request)
            .is_some_and(|(backlog, limit)| backlog_refuses(backlog, limit))
    }

    /// The long-term backlog of the partition of `request` and the limit it is
    /// paced against, or `None` for a request this replica does not pace here:
    /// only a send to a partition it leads in normal status with its messages
    /// waits.
    fn backlog_against_limit(&self, request: &RoutedRequestHeader) -> Option<(u64, u64)> {
        if request.operation != Operation::SendMessages {
            return None;
        }
        let namespace = IggyNamespace::from_raw(request.group);
        let backlog = self
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .filter(|partition| {
                let consensus = partition.consensus();
                consensus.is_primary()
                    && consensus.is_normal()
                    && partition.keeps_long_term_log()
                    && !partition.places_batches()
            })
            .and_then(IggyPartition::long_term_backlog)
            .unwrap_or(0);
        let limit = self.rewrite_pacing.borrow().backlog_limit();
        Some((backlog, limit))
    }

    /// Keep `request` here, not before `due_at`. One past the partition's
    /// share of the shard's pending bytes, or past the shard's cap with the
    /// sends that wait for the store, is answered as not accepted, unless
    /// nothing that counts against that bound waits.
    fn hold_send_until(
        &self,
        request: Message<RoutedRequestHeader>,
        reply: SubmitReply,
        attachment: Option<ConsumerAttachment>,
        due_at: Option<u64>,
    ) {
        let namespace = IggyNamespace::from_raw(request.header().group);
        let bytes = u64::from(request.header().size);
        let routes = &self.fresh_writes.routes;
        let (share, cap) = self.fresh_pending_bytes_max();
        let pending = self.fresh_pending_bytes_total();
        let mut held = routes.held.borrow_mut();
        let sends = held.entry(namespace).or_default();
        let over_share = !sends.sends.is_empty() && sends.bytes.saturating_add(bytes) > share;
        let over_cap = pending > 0 && pending.saturating_add(bytes) > cap;
        if over_share || over_cap {
            if sends.sends.is_empty() {
                let _: Option<HeldSends> = held.remove(&namespace);
            }
            drop(held);
            if over_share {
                self.metrics.record_fresh_send_over_partition_share();
            } else {
                self.metrics.record_fresh_send_over_shard_cap();
            }
            let _: bool = Self::answer_partition_submit_deny(
                request.header(),
                Some(reply),
                &IggyError::TransientNotAccepted,
            );
            return;
        }
        sends.bytes = sends.bytes.saturating_add(bytes);
        sends.sends.push_back(HeldSend {
            request,
            reply,
            attachment,
            due_at,
            tenure: self.send_tenure(namespace),
        });
        routes
            .held_bytes
            .set(routes.held_bytes.get().saturating_add(bytes));
    }

    /// Answer every send of `namespace` that waits here as not accepted: an
    /// earlier send of the partition was, and its producer sends it again,
    /// or the partition was dropped.
    pub(crate) fn deny_held_sends(&self, namespace: IggyNamespace) {
        let routes = &self.fresh_writes.routes;
        let Some(denied) = routes.held.borrow_mut().remove(&namespace) else {
            return;
        };
        routes
            .held_bytes
            .set(routes.held_bytes.get().saturating_sub(denied.bytes));
        for HeldSend { request, reply, .. } in denied.sends {
            self.metrics.record_fresh_send_denied();
            let _: bool = Self::answer_partition_submit_deny(
                request.header(),
                Some(reply),
                &IggyError::TransientNotAccepted,
            );
        }
    }
}
