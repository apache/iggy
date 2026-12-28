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

//! One order for the background writes of a topic, however its callers name it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use iggy_common::locking::IggyRwLockFn;
use iggy_common::{IdKind, Identifier, IggyError, binary_operation_deadline, with_binary_deadline};
use tokio::sync::watch;
use tokio::time::{Instant, sleep, timeout_at};

use super::{ProducerCore, write_retry_pause};
use crate::client_wrappers::client_wrapper::TopicIdentity;
use crate::clients::producer_sharding::{BatchOrder, Destination};
use crate::driver::ROUTE_IDLE_MAX;

/// How many names [`LiveTopics`] holds before it drops the ones without a batch.
const PRUNE_FROM: usize = 64;

/// The topics with a background batch that is not written yet, by the names that their callers
/// gave them.
#[derive(Default)]
pub(super) struct TopicOrders(Mutex<LiveTopics>);

struct LiveOrder {
    order: Weak<Destination>,
    batches: Weak<BatchOrder>,
    /// Shared group id when two or more spellings (name and number) share this order.
    /// `None` while only one spelling uses this order, keeping single-spelling claims O(1).
    shared_group: Option<u64>,
    /// Live batch handles from separate queues that must finish draining before this spelling
    /// can enqueue another write after a rename unified two live queues.
    draining: Vec<Weak<BatchOrder>>,
}

struct SharedOrder {
    order: Weak<Destination>,
    members: Vec<Destination>,
    /// When the shared aliases were last verified against the server; `None` once invalidated.
    verified_at: Option<Instant>,
    /// Route cache incarnation-change epoch at the time of verification.
    incarnation_epoch: u64,
}

#[derive(Default)]
struct LiveTopics {
    /// Two names of one topic differ in the kind of the stream or of the topic, so a name is
    /// compared only with the names of other kinds.
    by_kinds: HashMap<(IdKind, IdKind), HashMap<Destination, LiveOrder>>,
    shared: HashMap<u64, SharedOrder>,
    /// Pairs of live spellings from different `(IdKind, IdKind)` buckets recently verified to
    /// refer to distinct topics, avoiding repeated lookups until expired or invalidated.
    distinct: HashMap<(Destination, Destination), (Instant, u64)>,
    /// The sender drops after publishing the order or when the lookup is cancelled.
    verifying: HashMap<Destination, watch::Receiver<()>>,
    len: usize,
    prune_at: usize,
    next_generation: u64,
    next_group: u64,
}

/// What the server told about the topics of some names, `None` for a name without a topic.
type Identities = HashMap<Destination, Option<TopicIdentity>>;

enum Claim {
    Order(Arc<BatchOrder>),
    /// The names whose topics must be known first.
    Ask(Vec<Destination>, watch::Sender<()>),
    Wait(watch::Receiver<()>),
}

impl ProducerCore {
    /// The topic that a background batch for `stream` and `topic` keeps its order with: the one
    /// of the batches that still wait under another name of it, else itself. The server is asked
    /// only while batches wait under a name that can mean the same topic.
    ///
    /// An expired verification can use the live order at the deadline unless a lookup invalidated it. A new spelling needs an answer or must wait for the other batches to finish.
    pub(super) async fn topic_order(
        &self,
        stream: &Arc<Identifier>,
        topic: &Arc<Identifier>,
    ) -> Result<Arc<BatchOrder>, IggyError> {
        let name = self.requested_topic(stream, topic).await?;
        if let Some(order) = self.topic_orders.claim_unshared(&name) {
            return Ok(order);
        }
        let incarnation_epoch = self.route_incarnation_changes().await?;
        let mut claim = self
            .topic_orders
            .claim(&name, &Identities::new(), incarnation_epoch);
        if let Claim::Order(order) = claim {
            return Ok(order);
        }
        let deadline = binary_operation_deadline();
        with_binary_deadline(deadline, async {
            let mut identities = Identities::new();
            let mut retry = 0_u32;
            loop {
                let (ask, verification) = match claim {
                    Claim::Order(order) => return Ok(order),
                    Claim::Ask(names, verification) => (names, verification),
                    Claim::Wait(mut pending) => {
                        let timed_out = timeout_at(deadline, pending.changed()).await.is_err();
                        let epoch = self.route_incarnation_changes().await?;
                        if timed_out {
                            return self
                                .topic_orders
                                .expired_order(&name, epoch)
                                .ok_or(IggyError::TransientNotAccepted);
                        }
                        // Another sender may have verified, drained, or split the order while we waited.
                        claim = self.topic_orders.claim(&name, &identities, epoch);
                        continue;
                    }
                };
                // A lookup over HTTP can outlast the deadline.
                let failure = timeout_at(deadline, self.identify(ask, &mut identities))
                    .await
                    .unwrap_or(Err(IggyError::TransientNotAccepted))
                    .err();
                let gives_up = match &failure {
                    None => false,
                    Some(IggyError::Unauthenticated) => true,
                    Some(_) => timeout_at(deadline, sleep(write_retry_pause(retry)))
                        .await
                        .is_err(),
                };
                let current_epoch = self.route_incarnation_changes().await?;
                claim = self.topic_orders.claim(&name, &identities, current_epoch);
                // Publish the order before waking the other senders. Cancellation also closes the channel.
                drop(verification);
                if let Claim::Order(order) = claim {
                    return Ok(order);
                }
                if let Some(error) = failure
                    && gives_up
                {
                    if error != IggyError::Unauthenticated
                        && identities.is_empty()
                        && let Some(order) = self.topic_orders.expired_order(&name, current_epoch)
                    {
                        return Ok(order);
                    }
                    return Err(error);
                }
                retry = retry.saturating_add(1);
            }
        })
        .await
    }

    async fn route_incarnation_changes(&self) -> Result<u64, IggyError> {
        crate::clients::with_client!(self, client => {
            Ok::<_, IggyError>(client.route_incarnation_changes().await)
        })
    }

    /// `stream` and `topic` as the server reads them from a request. It takes a number in an HTTP
    /// path for an id, also when the caller gave it as a name.
    pub(super) async fn requested_topic(
        &self,
        stream: &Arc<Identifier>,
        topic: &Arc<Identifier>,
    ) -> Result<Destination, IggyError> {
        let numbers = [number_in_name(stream), number_in_name(topic)];
        let [stream_number, topic_number] =
            if numbers.iter().any(Option::is_some) && self.over_http().await? {
                numbers
            } else {
                [None, None]
            };
        Ok(Destination::new(
            numbered(stream, stream_number)?,
            numbered(topic, topic_number)?,
        ))
    }

    /// Adds the topics of `names` to `identities`. After a failed lookup, the others still count.
    async fn identify(
        &self,
        names: Vec<Destination>,
        identities: &mut Identities,
    ) -> Result<(), IggyError> {
        let answers = crate::clients::with_client!(self, client => {
            Ok::<_, IggyError>(client.topic_identities(names).await)
        })?;
        let mut failure = None;
        for (name, identity) in answers {
            match identity {
                Ok(identity) => {
                    if identity.is_none() {
                        self.topic_orders.invalidate(&name.stream, &name.topic);
                    }
                    let _: Option<Option<TopicIdentity>> = identities.insert(name, identity);
                }
                Err(error) => failure = Some(error),
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

impl TopicOrders {
    /// The order of the batches that wait under `name`, `None` when none does.
    pub(super) fn live_order(&self, name: &Destination) -> Option<Arc<Destination>> {
        self.live().order(name)
    }

    fn expired_order(&self, name: &Destination, incarnation_epoch: u64) -> Option<Arc<BatchOrder>> {
        let mut live = self.live();
        let group = live.entry(name)?.shared_group?;
        let shared = live.shared.get(&group)?;
        if shared.incarnation_epoch != incarnation_epoch || shared.verified_at.is_none() {
            return None;
        }
        let order = shared.order.upgrade()?;
        let batches = live.hold(name, order);
        drop(live);
        Some(batches)
    }

    /// Drops the cached verification of any shared order or distinct-alias pair referencing
    /// `(stream, topic)` so the next claim re-verifies its aliases against the server.
    pub(super) fn invalidate(&self, stream: &Identifier, topic: &Identifier) {
        let mut live = self.live();
        live.shared.retain(|_, shared| {
            if shared.order.strong_count() == 0 {
                return false;
            }
            if shared
                .members
                .iter()
                .any(|member| member.stream.as_ref() == stream && member.topic.as_ref() == topic)
            {
                shared.verified_at = None;
            }
            true
        });
        live.distinct.retain(|(left, right), _| {
            let matches =
                |dest: &Destination| dest.stream.as_ref() == stream && dest.topic.as_ref() == topic;
            !(matches(left) || matches(right))
        });
    }

    /// O(1) fast path for a live order that is not shared with another spelling and has no live
    /// candidate alias in another `(IdKind, IdKind)` bucket.
    fn claim_unshared(&self, name: &Destination) -> Option<Arc<BatchOrder>> {
        let mut live = self.live();
        if live.has_live_other_kind_candidate(name) {
            return None;
        }
        let entry = live
            .entry(name)
            .filter(|entry| entry.shared_group.is_none() && entry.draining.is_empty())?;
        if let Some(batches) = entry.batches.upgrade() {
            return Some(batches);
        }
        let order = entry.order.upgrade()?;
        let batches = live.hold(name, order);
        drop(live);
        Some(batches)
    }

    /// The order of `name`, once `identities` tells every name apart that could mean its topic.
    fn claim(&self, name: &Destination, identities: &Identities, incarnation_epoch: u64) -> Claim {
        let mut live = self.live();
        let own = identities.get(name).copied();
        let existing = match live.check_existing(name, identities, incarnation_epoch) {
            ExistingCheck::Resolved(claim) => return claim,
            ExistingCheck::Proceed(existing) => existing,
        };
        let mut ask = Vec::new();
        let mut undecided = false;
        let mut same_topic: Option<(Arc<Destination>, Destination, TopicIdentity)> = None;
        let mut confirmed_distinct = Vec::new();
        for (other, entry) in live.other_kinds(name) {
            if !may_mean_one_topic(name, other) {
                continue;
            }
            let Some(order) = entry.order.upgrade() else {
                continue;
            };
            match (own, identities.get(other).copied()) {
                (Some(Some(own_id)), Some(Some(identity))) if own_id == identity => {
                    same_topic = Some((order, other.clone(), own_id));
                    break;
                }
                (Some(_), Some(_)) => {
                    confirmed_distinct.push(other.clone());
                }
                (Some(None), None) | (None, Some(None)) => {}
                (_, identity) => {
                    undecided = true;
                    if identity.is_none() {
                        ask.push(other.clone());
                    }
                }
            }
        }
        if same_topic.is_none() && undecided {
            if own.is_none() {
                ask.push(name.clone());
            }
            return live.ask(ask);
        }
        if let Some((_, ref other, _)) = same_topic
            && let Some(wait) = live.next_draining_waiter(other)
        {
            return Claim::Wait(wait);
        }
        let (order, shared_group) = if let Some((order, other, own_id)) = same_topic {
            let group_id =
                live.share_order(&order, &other, name, identities, own_id, incarnation_epoch);
            (order, Some(group_id))
        } else {
            let mut fresh = name.clone();
            if existing.is_some() {
                live.next_generation = live.next_generation.saturating_add(1);
                fresh.generation = live.next_generation;
            }
            (Arc::new(fresh), None)
        };
        let now = Instant::now();
        for other in confirmed_distinct {
            let _: Option<(Instant, u64)> = live
                .distinct
                .insert(canonical_pair(name, &other), (now, incarnation_epoch));
        }
        live.insert(name.clone(), &order, shared_group);
        let batches = live.hold(name, order);
        drop(live);
        Claim::Order(batches)
    }

    fn live(&self) -> MutexGuard<'_, LiveTopics> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

enum ExistingCheck {
    Resolved(Claim),
    Proceed(Option<Arc<Destination>>),
}

impl LiveTopics {
    fn hold(&mut self, name: &Destination, order: Arc<Destination>) -> Arc<BatchOrder> {
        let entry = self.entry_mut(name);
        if let Some(batches) = entry.as_ref().and_then(|entry| entry.batches.upgrade()) {
            return batches;
        }
        let batches = Arc::new(BatchOrder::new(order));
        if let Some(entry) = entry {
            entry.batches = Arc::downgrade(&batches);
        }
        batches
    }

    fn ask(&mut self, names: Vec<Destination>) -> Claim {
        // Wait for an overlapping claim to publish its order. Its raw answers may predate this claim, so only a new lookup can settle names that remain undecided.
        self.verifying.retain(|_, pending| !pending.is_closed());
        if let Some(pending) = names.iter().find_map(|name| self.verifying.get(name)) {
            return Claim::Wait(pending.clone());
        }
        let (verifier, pending) = watch::channel(());
        self.verifying
            .extend(names.iter().cloned().map(|name| (name, pending.clone())));
        Claim::Ask(names, verifier)
    }

    fn has_live_other_kind_candidate(&self, name: &Destination) -> bool {
        if self.by_kinds.len() <= 1 {
            return false;
        }
        self.other_kinds(name)
            .any(|(other, entry)| may_mean_one_topic(name, other) && entry.order.strong_count() > 0)
    }

    fn next_draining_waiter(&mut self, name: &Destination) -> Option<watch::Receiver<()>> {
        let entry = self.entry_mut(name)?;
        entry.draining.retain(|weak| weak.strong_count() > 0);
        entry
            .draining
            .iter()
            .find_map(Weak::upgrade)
            .map(|batches| batches.drained())
    }

    fn live_group_members(
        &self,
        group_id: u64,
        order: &Arc<Destination>,
        exclude: &Destination,
    ) -> Vec<Destination> {
        let Some(shared) = self.shared.get(&group_id) else {
            return Vec::new();
        };
        shared
            .members
            .iter()
            .filter(|other| {
                *other != exclude
                    && self
                        .entry(other)
                        .is_some_and(|entry| entry.order.as_ptr() == Arc::as_ptr(order))
            })
            .cloned()
            .collect()
    }

    /// Marks every live spelling on `first` and `second` as draining so neither queue accepts new
    /// writes until all in-flight batches on both queues finish.
    fn drain_collision(
        &mut self,
        first: &Arc<Destination>,
        second: &Arc<Destination>,
    ) -> Option<Claim> {
        let first_ptr = Arc::as_ptr(first);
        let second_ptr = Arc::as_ptr(second);
        let mut affected = Vec::new();
        let mut active_batches = Vec::new();
        let mut affected_groups = Vec::new();
        for orders in self.by_kinds.values() {
            for (dest, entry) in orders {
                let ptr = entry.order.as_ptr();
                if ptr == first_ptr || ptr == second_ptr {
                    affected.push(dest.clone());
                    if let Some(batches) = entry.batches.upgrade() {
                        active_batches.push(batches);
                    }
                    if let Some(group_id) = entry.shared_group {
                        affected_groups.push(group_id);
                    }
                }
            }
        }
        for group_id in affected_groups {
            if let Some(shared) = self.shared.get_mut(&group_id) {
                shared.verified_at = None;
            }
        }
        self.distinct
            .retain(|(left, right), _| !affected.contains(left) && !affected.contains(right));
        let first_waiter = active_batches.first().map(|batches| batches.drained())?;
        let weak_batches: Vec<Weak<BatchOrder>> =
            active_batches.iter().map(Arc::downgrade).collect();
        for dest in affected {
            if let Some(entry) = self.entry_mut(&dest) {
                entry.draining.clone_from(&weak_batches);
            }
        }
        Some(Claim::Wait(first_waiter))
    }

    fn check_existing(
        &mut self,
        name: &Destination,
        identities: &Identities,
        incarnation_epoch: u64,
    ) -> ExistingCheck {
        if let Some(wait) = self.next_draining_waiter(name) {
            return ExistingCheck::Resolved(Claim::Wait(wait));
        }
        let own = identities.get(name).copied();
        let Some((order, shared_group)) = self
            .entry(name)
            .and_then(|entry| Some((entry.order.upgrade()?, entry.shared_group)))
        else {
            return ExistingCheck::Proceed(None);
        };
        let mut group_members = vec![name.clone()];
        if let Some(group_id) = shared_group {
            let other_live = self.live_group_members(group_id, &order, name);
            if other_live.is_empty() {
                if let Some(entry) = self.entry_mut(name) {
                    entry.shared_group = None;
                }
                let _: Option<SharedOrder> = self.shared.remove(&group_id);
            } else {
                let cached_valid = self.shared.get(&group_id).is_some_and(|shared| {
                    shared.incarnation_epoch == incarnation_epoch
                        && shared
                            .verified_at
                            .is_some_and(|verified_at| verified_at.elapsed() < ROUTE_IDLE_MAX)
                });
                if cached_valid {
                    group_members.extend(other_live);
                } else {
                    let missing: Vec<Destination> = other_live
                        .iter()
                        .chain(std::iter::once(name))
                        .filter(|member| !identities.contains_key(*member))
                        .cloned()
                        .collect();
                    if !missing.is_empty() {
                        return ExistingCheck::Resolved(self.ask(missing));
                    }
                    let matching: Vec<Destination> = own
                        .flatten()
                        .map(|own_id| {
                            other_live
                                .iter()
                                .filter(|member| identities.get(*member) == Some(&Some(own_id)))
                                .cloned()
                                .collect()
                        })
                        .unwrap_or_default();
                    if matching.len() == other_live.len() {
                        group_members.extend(other_live.iter().cloned());
                        if let Some(shared) = self.shared.get_mut(&group_id) {
                            shared.members = other_live;
                            shared.members.push(name.clone());
                            shared.verified_at = Some(Instant::now());
                            shared.incarnation_epoch = incarnation_epoch;
                        }
                    } else if !matching.is_empty() {
                        // At least one live alias still matches `name`, while another diverged;
                        // keep the group unverified so the diverged alias detaches on its next claim.
                        group_members.extend(matching);
                        if let Some(shared) = self.shared.get_mut(&group_id) {
                            shared.verified_at = None;
                        }
                    } else {
                        // A queued request still uses the original spelling, which can resolve
                        // to the new topic by the time the worker sends it.
                        let active = self.entry(name).and_then(|entry| entry.batches.upgrade());
                        if let Some(shared) = self.shared.get_mut(&group_id) {
                            shared.verified_at = None;
                            if let Some(batches) = active {
                                return ExistingCheck::Resolved(Claim::Wait(batches.drained()));
                            }
                            shared.members.retain(|member| member != name);
                        }
                        return ExistingCheck::Proceed(Some(order));
                    }
                }
            }
        }
        ExistingCheck::Resolved(self.check_distinct_collisions(
            name,
            order,
            &group_members,
            identities,
            incarnation_epoch,
        ))
    }

    /// Checks whether a rename made `name` and another live queue refer to the same topic,
    /// draining both queues before the next write if so.
    fn check_distinct_collisions(
        &mut self,
        name: &Destination,
        order: Arc<Destination>,
        group_members: &[Destination],
        identities: &Identities,
        incarnation_epoch: u64,
    ) -> Claim {
        let own = identities.get(name).copied();
        let candidates: Vec<(Destination, Arc<Destination>)> = self
            .other_kinds(name)
            .filter(|(other, _)| {
                group_members
                    .iter()
                    .all(|member| may_mean_one_topic(member, other))
            })
            .filter_map(|(other, entry)| {
                let other_order = entry.order.upgrade()?;
                (!Arc::ptr_eq(&other_order, &order)).then(|| (other.clone(), other_order))
            })
            .collect();
        let mut ask = Vec::new();
        let mut undecided = false;
        let mut confirmed_distinct = Vec::new();
        for (other, other_order) in candidates {
            let pair = canonical_pair(name, &other);
            if self
                .distinct
                .get(&pair)
                .is_some_and(|&(verified_at, epoch)| {
                    epoch == incarnation_epoch && verified_at.elapsed() < ROUTE_IDLE_MAX
                })
            {
                continue;
            }
            match (own, identities.get(&other).copied()) {
                (Some(Some(own_id)), Some(Some(other_id))) if own_id == other_id => {
                    if let Some(wait) = self.drain_collision(&order, &other_order) {
                        return wait;
                    }
                }
                (Some(_), Some(_)) => confirmed_distinct.push(pair),
                (Some(None), None) | (None, Some(None)) => {}
                (_, other_id) => {
                    undecided = true;
                    if other_id.is_none() {
                        ask.push(other);
                    }
                }
            }
        }
        if undecided {
            if own.is_none() {
                ask.push(name.clone());
            }
            return self.ask(ask);
        }
        let now = Instant::now();
        for pair in confirmed_distinct {
            let _: Option<(Instant, u64)> = self.distinct.insert(pair, (now, incarnation_epoch));
        }
        Claim::Order(self.hold(name, order))
    }

    fn entry(&self, name: &Destination) -> Option<&LiveOrder> {
        self.by_kinds.get(&kinds(name))?.get(name)
    }

    fn entry_mut(&mut self, name: &Destination) -> Option<&mut LiveOrder> {
        self.by_kinds.get_mut(&kinds(name))?.get_mut(name)
    }

    fn order(&self, name: &Destination) -> Option<Arc<Destination>> {
        self.entry(name)?.order.upgrade()
    }

    fn other_kinds(&self, name: &Destination) -> impl Iterator<Item = (&Destination, &LiveOrder)> {
        let own = kinds(name);
        self.by_kinds
            .iter()
            .filter(move |(kinds, _)| **kinds != own)
            .flat_map(|(_, orders)| orders)
    }

    fn share_order(
        &mut self,
        order: &Arc<Destination>,
        other: &Destination,
        name: &Destination,
        identities: &Identities,
        own_id: TopicIdentity,
        incarnation_epoch: u64,
    ) -> u64 {
        let existing_group = self.entry(other).and_then(|entry| entry.shared_group);
        if let Some(group_id) = existing_group
            && self.shared.contains_key(&group_id)
        {
            let other_live = self.live_group_members(group_id, order, name);
            let all_verified = other_live
                .iter()
                .all(|member| identities.get(member) == Some(&Some(own_id)));
            if let Some(shared) = self.shared.get_mut(&group_id) {
                if !shared.members.iter().any(|member| member == name) {
                    shared.members.push(name.clone());
                }
                if all_verified {
                    shared.members = other_live;
                    shared.members.push(name.clone());
                    shared.verified_at = Some(Instant::now());
                    shared.incarnation_epoch = incarnation_epoch;
                } else if shared.incarnation_epoch != incarnation_epoch {
                    shared.verified_at = None;
                }
            }
            group_id
        } else {
            self.next_group = self.next_group.saturating_add(1);
            let group_id = self.next_group;
            let _: Option<SharedOrder> = self.shared.insert(
                group_id,
                SharedOrder {
                    order: Arc::downgrade(order),
                    members: vec![other.clone(), name.clone()],
                    verified_at: Some(Instant::now()),
                    incarnation_epoch,
                },
            );
            if let Some(other_entry) = self.entry_mut(other) {
                other_entry.shared_group = Some(group_id);
            }
            group_id
        }
    }

    fn insert(&mut self, name: Destination, order: &Arc<Destination>, shared_group: Option<u64>) {
        if self.len >= self.prune_at.max(PRUNE_FROM) {
            for orders in self.by_kinds.values_mut() {
                orders.retain(|_, held| {
                    held.order.strong_count() > 0
                        || held.draining.iter().any(|weak| weak.strong_count() > 0)
                });
            }
            self.shared
                .retain(|_, shared| shared.order.strong_count() > 0);
            self.distinct.retain(|(left, right), _| {
                self.by_kinds
                    .get(&kinds(left))
                    .and_then(|orders| orders.get(left))
                    .is_some_and(|held| held.order.strong_count() > 0)
                    && self
                        .by_kinds
                        .get(&kinds(right))
                        .and_then(|orders| orders.get(right))
                        .is_some_and(|held| held.order.strong_count() > 0)
            });
            self.len = self.by_kinds.values().map(HashMap::len).sum();
            self.prune_at = self.len.saturating_mul(2);
        }
        let replaced = self.by_kinds.entry(kinds(&name)).or_default().insert(
            name,
            LiveOrder {
                order: Arc::downgrade(order),
                batches: Weak::new(),
                shared_group,
                draining: Vec::new(),
            },
        );
        if let Some(previous) = replaced {
            if let Some(group) = previous.shared_group
                && previous.order.strong_count() == 0
            {
                let _: Option<SharedOrder> = self.shared.remove(&group);
            }
        } else {
            self.len += 1;
        }
    }
}

/// The id that the server reads from a name in an HTTP path, `None` when the name stays a name
/// there.
fn number_in_name(identifier: &Identifier) -> Option<u32> {
    identifier.get_cow_str_value().ok()?.parse().ok()
}

fn numbered(
    identifier: &Arc<Identifier>,
    number: Option<u32>,
) -> Result<Arc<Identifier>, IggyError> {
    number.map_or_else(
        || Ok(Arc::clone(identifier)),
        |number| Identifier::numeric(number).map(Arc::new),
    )
}

fn kinds(name: &Destination) -> (IdKind, IdKind) {
    (name.stream.kind, name.topic.kind)
}

const fn kind_rank(kinds: (IdKind, IdKind)) -> u8 {
    let stream = match kinds.0 {
        IdKind::Numeric => 0,
        IdKind::String => 1,
    };
    let topic = match kinds.1 {
        IdKind::Numeric => 0,
        IdKind::String => 1,
    };
    stream * 2 + topic
}

fn canonical_pair(left: &Destination, right: &Destination) -> (Destination, Destination) {
    if kind_rank(kinds(left)) <= kind_rank(kinds(right)) {
        (left.clone(), right.clone())
    } else {
        (right.clone(), left.clone())
    }
}

/// Whether two names can mean one topic. Only a number and a name can be one stream or one topic
/// when they differ.
fn may_mean_one_topic(one: &Destination, other: &Destination) -> bool {
    [(&one.stream, &other.stream), (&one.topic, &other.topic)]
        .into_iter()
        .all(|(mine, theirs)| mine.kind != theirs.kind || mine == theirs)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(stream: &Identifier, topic: &Identifier) -> Destination {
        Destination::new(Arc::new(stream.clone()), Arc::new(topic.clone()))
    }

    fn named(value: &str) -> Identifier {
        Identifier::named(value).unwrap()
    }

    fn numeric(value: u32) -> Identifier {
        Identifier::numeric(value).unwrap()
    }

    fn order(claim: Claim) -> Arc<Destination> {
        match claim {
            Claim::Order(order) => Arc::clone(&order.key),
            Claim::Ask(names, _) => panic!("asks for {names:?}"),
            Claim::Wait(_) => panic!("waiting for verification"),
        }
    }

    fn asked(claim: Claim) -> Vec<Destination> {
        match claim {
            Claim::Order(order) => panic!("took {order:?}"),
            Claim::Ask(names, _) => names,
            Claim::Wait(_) => panic!("waiting for verification"),
        }
    }

    #[test]
    fn given_a_name_when_an_http_path_carries_it_should_read_the_number_that_the_server_reads() {
        for value in [
            "1",
            "01",
            "+1",
            "4294967295",
            "4294967296",
            "-1",
            "1a",
            "orders",
        ] {
            let read = Identifier::from_str_value(value).unwrap();

            let number = number_in_name(&named(value));

            assert_eq!(
                number.map(numeric),
                Some(read).filter(|read| read.kind == IdKind::Numeric)
            );
        }
        assert_eq!(number_in_name(&numeric(1)), None);
    }

    #[test]
    fn given_a_live_name_when_a_name_of_the_other_kind_comes_should_ask_for_both() {
        let orders = TopicOrders::default();
        let by_name = name(&named("stream"), &named("topic"));
        let by_number = name(&named("stream"), &numeric(1));
        let _live = order(orders.claim(&by_name, &Identities::new(), 0));

        let names = asked(orders.claim(&by_number, &Identities::new(), 0));

        assert_eq!(names, [by_name, by_number]);
    }

    #[test]
    fn given_drained_aliases_when_reusing_the_pair_should_release_the_previous_order() {
        let orders = TopicOrders::default();
        let by_name = name(&named("stream"), &named("topic"));
        let by_number = name(&named("stream"), &numeric(1));
        let same = Some(TopicIdentity::Incarnation(7));
        let identities = Identities::from([(by_name.clone(), same), (by_number.clone(), same)]);
        for _ in 0..3 {
            let first = order(orders.claim(&by_number, &Identities::new(), 0));
            let second = order(orders.claim(&by_name, &identities, 0));
            assert!(Arc::ptr_eq(&first, &second));
            assert_eq!(orders.live().shared.len(), 1);
        }
    }

    #[test]
    fn given_a_shared_order_when_rechecking_should_ask_only_for_the_shared_aliases() {
        let orders = TopicOrders::default();
        let by_name = name(&named("stream"), &named("topic"));
        let by_number = name(&named("stream"), &numeric(1));
        let other = name(&named("stream"), &numeric(2));
        let _first = order(orders.claim(&by_number, &Identities::new(), 0));
        let _other = order(orders.claim(&other, &Identities::new(), 0));
        let same = Some(TopicIdentity::Incarnation(7));
        let identities = Identities::from([(by_name.clone(), same), (by_number.clone(), same)]);
        let shared = order(orders.claim(&by_name, &identities, 0));
        // Cached verification serves without re-asking while fresh and unchanged.
        assert!(Arc::ptr_eq(
            &order(orders.claim(&by_name, &Identities::new(), 0)),
            &shared
        ));
        // Invalidation asks only for the shared aliases, not unrelated live topics.
        orders.invalidate(&by_name.stream, &by_name.topic);
        assert_eq!(
            asked(orders.claim(&by_name, &Identities::new(), 0)),
            [by_number, by_name]
        );
    }

    #[test]
    fn given_overlapping_claims_when_the_first_lookup_ends_should_check_unresolved_names_again() {
        let orders = TopicOrders::default();
        let number = name(&numeric(1), &numeric(1));
        let first = name(&numeric(1), &named("first"));
        let second = name(&numeric(1), &named("second"));
        let _live = order(orders.claim(&number, &Identities::new(), 0));
        let lookup = orders.claim(&first, &Identities::new(), 0);
        let Claim::Wait(pending) = orders.claim(&second, &Identities::new(), 0) else {
            panic!("only one lookup of the numeric name may run at a time");
        };
        let identity = Some(TopicIdentity::Incarnation(7));
        let answers = Identities::from([(number.clone(), identity), (first.clone(), identity)]);
        let _shared = order(orders.claim(&first, &answers, 0));
        drop(lookup);

        assert!(pending.is_closed());
        assert_eq!(
            asked(orders.claim(&second, &Identities::new(), 0)),
            [number, second]
        );
    }

    #[test]
    fn given_a_cancelled_verification_when_an_alias_retries_should_allow_another_lookup() {
        let orders = TopicOrders::default();
        let by_name = name(&named("stream"), &named("topic"));
        let by_number = name(&named("stream"), &numeric(1));
        let live = order(orders.claim(&by_name, &Identities::new(), 0));
        let identity = Some(TopicIdentity::Incarnation(7));
        let identities =
            Identities::from([(by_name.clone(), identity), (by_number.clone(), identity)]);
        let shared = order(orders.claim(&by_number, &identities, 0));
        assert!(Arc::ptr_eq(&live, &shared));

        orders.invalidate(&by_name.stream, &by_name.topic);
        let verifier = orders.claim(&by_name, &Identities::new(), 0);
        let Claim::Wait(pending) = orders.claim(&by_number, &Identities::new(), 0) else {
            panic!("the other spelling should wait for verification");
        };
        assert!(!pending.is_closed());
        drop(verifier);
        assert!(pending.is_closed());
        assert!(orders.expired_order(&by_number, 0).is_none());
        assert_eq!(
            asked(orders.claim(&by_number, &Identities::new(), 0)),
            [by_name, by_number]
        );
    }

    #[test]
    fn given_names_of_one_topic_when_both_are_known_should_share_one_order() {
        let orders = TopicOrders::default();
        let by_name = name(&named("stream"), &named("topic"));
        let by_number = name(&numeric(1), &numeric(1));
        let live = order(orders.claim(&by_name, &Identities::new(), 0));
        let one_topic = Some(TopicIdentity::Incarnation(7));
        let identities =
            Identities::from([(by_name.clone(), one_topic), (by_number.clone(), one_topic)]);

        let shared = order(orders.claim(&by_number, &identities, 0));

        assert!(Arc::ptr_eq(&shared, &live));
        assert!(Arc::ptr_eq(
            &order(orders.claim(&by_number, &Identities::new(), 0)),
            &live
        ));
        // An incarnation change epoch bump triggers re-verification.
        assert_eq!(
            asked(orders.claim(&by_number, &Identities::new(), 1)),
            [by_name, by_number.clone()]
        );
        assert!(Arc::ptr_eq(
            &order(orders.claim(&by_number, &identities, 1)),
            &live
        ));
    }

    #[test]
    fn given_names_of_two_topics_when_both_are_known_should_keep_two_orders() {
        let orders = TopicOrders::default();
        let by_name = name(&named("stream"), &named("topic"));
        let by_number = name(&named("stream"), &numeric(2));
        let live = order(orders.claim(&by_name, &Identities::new(), 0));
        for other in [Some(TopicIdentity::Incarnation(8)), None] {
            let identities = Identities::from([
                (by_name.clone(), Some(TopicIdentity::Incarnation(7))),
                (by_number.clone(), other),
            ]);

            let own = order(orders.claim(&by_number, &identities, 0));

            assert!(!Arc::ptr_eq(&own, &live));
        }
    }

    #[test]
    fn given_names_that_cannot_mean_one_topic_when_both_are_live_should_not_ask() {
        let orders = TopicOrders::default();
        let _live = [
            order(orders.claim(
                &name(&named("stream"), &named("topic")),
                &Identities::new(),
                0,
            )),
            order(orders.claim(
                &name(&named("stream"), &named("other")),
                &Identities::new(),
                0,
            )),
        ];

        // The stream differs, and both name it.
        let _other_stream =
            order(orders.claim(&name(&named("second"), &numeric(1)), &Identities::new(), 0));
    }

    #[test]
    fn given_a_name_without_batches_when_another_name_comes_should_not_ask() {
        let orders = TopicOrders::default();
        drop(order(orders.claim(
            &name(&named("stream"), &named("topic")),
            &Identities::new(),
            0,
        )));

        let _own = order(orders.claim(&name(&named("stream"), &numeric(1)), &Identities::new(), 0));
    }

    #[test]
    fn given_names_without_batches_when_more_names_come_should_drop_them() {
        let orders = TopicOrders::default();
        for number in 0..10 * u32::try_from(PRUNE_FROM).unwrap() {
            drop(order(orders.claim(
                &name(&numeric(1), &numeric(number)),
                &Identities::new(),
                0,
            )));
        }

        let live = orders.live();
        let held: usize = live.by_kinds.values().map(HashMap::len).sum();

        assert_eq!(held, live.len);
        assert!(held <= PRUNE_FROM, "{held}");
    }

    #[test]
    fn given_three_shared_aliases_when_rechecking_should_verify_every_live_alias_before_renewing() {
        let orders = TopicOrders::default();
        let a = name(&named("stream"), &named("topic"));
        let b = name(&numeric(1), &named("topic"));
        let c = name(&numeric(1), &numeric(1));
        let same = Some(TopicIdentity::Incarnation(7));
        let _oa = order(orders.claim(&a, &Identities::new(), 0));
        let _ob = order(orders.claim(
            &b,
            &Identities::from([(a.clone(), same), (b.clone(), same)]),
            0,
        ));
        let _oc = order(orders.claim(
            &c,
            &Identities::from([(a.clone(), same), (b.clone(), same), (c.clone(), same)]),
            0,
        ));
        orders.invalidate(&a.stream, &a.topic);

        // Rechecking `a` must ask for every live alias (`b`, `c`, and `a`).
        let mut ask = asked(orders.claim(&a, &Identities::new(), 0));
        assert_eq!(ask.len(), 3);
        assert!(ask.contains(&a) && ask.contains(&b) && ask.contains(&c));
        ask.clear();

        // If `b` still matches `a` but `c` diverged, the group must stay unverified so `c` rechecks.
        let diverged = Some(TopicIdentity::Incarnation(9));
        let partial = Identities::from([(a.clone(), same), (b, same), (c.clone(), diverged)]);
        let _: Arc<Destination> = order(orders.claim(&a, &partial, 0));
        assert!(
            matches!(orders.claim(&c, &Identities::new(), 0), Claim::Ask(..)),
            "group must not renew while a third live alias points to another topic"
        );
    }

    #[test]
    fn given_an_invalidated_group_when_third_alias_joins_should_not_renew_without_checking_all_aliases()
     {
        let orders = TopicOrders::default();
        let a = name(&named("stream"), &named("topic"));
        let b = name(&numeric(1), &named("topic"));
        let c = name(&numeric(1), &numeric(1));
        let same = Some(TopicIdentity::Incarnation(7));
        let _oa = order(orders.claim(&a, &Identities::new(), 0));
        let _ob = order(orders.claim(
            &b,
            &Identities::from([(a.clone(), same), (b.clone(), same)]),
            0,
        ));
        orders.invalidate(&a.stream, &a.topic);

        // `c` matches `a`, while `b` was not re-verified in `identities`.
        let _oc = order(orders.claim(&c, &Identities::from([(a, same), (c.clone(), same)]), 0));
        assert!(
            matches!(orders.claim(&b, &Identities::new(), 0), Claim::Ask(..)),
            "joining a group without verifying all live aliases must not renew its cached check"
        );
    }

    #[test]
    fn given_two_separate_live_queues_when_rename_unifies_them_should_recheck_and_drain_both() {
        let orders = TopicOrders::default();
        let by_name = name(&numeric(1), &named("alpha"));
        let by_number = name(&numeric(1), &numeric(2));
        let Claim::Order(batch_name) = orders.claim(&by_name, &Identities::new(), 0) else {
            panic!("expected first order");
        };
        let distinct_ids = Identities::from([
            (by_name.clone(), Some(TopicIdentity::Incarnation(1))),
            (by_number.clone(), Some(TopicIdentity::Incarnation(2))),
        ]);
        let Claim::Order(batch_number) = orders.claim(&by_number, &distinct_ids, 0) else {
            panic!("expected separate second order");
        };
        assert!(!Arc::ptr_eq(&batch_name.key, &batch_number.key));

        // After a rename / invalidation, `claim_unshared` must not bypass the alias check.
        assert!(orders.claim_unshared(&by_name).is_none());
        orders.invalidate(&by_name.stream, &by_name.topic);
        let ask = asked(orders.claim(&by_name, &Identities::new(), 0));
        assert_eq!(ask, [by_number.clone(), by_name.clone()]);

        // Server now reports both refer to topic incarnation 2: both queues must drain first.
        let unified_ids = Identities::from([
            (by_name.clone(), Some(TopicIdentity::Incarnation(2))),
            (by_number.clone(), Some(TopicIdentity::Incarnation(2))),
        ]);
        let Claim::Wait(wait_first) = orders.claim(&by_name, &unified_ids, 0) else {
            panic!("must wait for both live queues to drain");
        };
        assert!(!wait_first.is_closed());
        assert!(
            matches!(orders.claim(&by_number, &unified_ids, 0), Claim::Wait(_)),
            "the other spelling must also wait while both queues drain"
        );

        // Dropping only the first queue is not enough: the second queue must drain too.
        drop(batch_name);
        let Claim::Wait(wait_second) = orders.claim(&by_name, &unified_ids, 0) else {
            panic!("must still wait until the second live queue drains");
        };
        assert!(!wait_second.is_closed());

        drop(batch_number);
        assert!(wait_second.is_closed());
        let next = order(orders.claim(&by_name, &Identities::new(), 0));
        let shared = order(orders.claim(&by_number, &unified_ids, 0));
        assert!(Arc::ptr_eq(&next, &shared));
    }
}
