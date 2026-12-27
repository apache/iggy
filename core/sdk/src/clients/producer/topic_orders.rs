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
                        // Another sender may have verified or split the order while we waited.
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

    /// Drops the cached verification of any shared order referencing `(stream, topic)` so the
    /// next claim re-verifies its aliases against the server.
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
    }

    /// O(1) fast path for a live order that is not shared with another spelling.
    fn claim_unshared(&self, name: &Destination) -> Option<Arc<BatchOrder>> {
        let mut live = self.live();
        let entry = live
            .entry(name)
            .filter(|entry| entry.shared_group.is_none())?;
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
        let mut same_topic: Option<(Arc<Destination>, Destination)> = None;
        for (other, entry) in live.other_kinds(name) {
            if !may_mean_one_topic(name, other) {
                continue;
            }
            let Some(order) = entry.order.upgrade() else {
                continue;
            };
            match (own, identities.get(other).copied()) {
                (Some(Some(own_id)), Some(Some(identity))) if own_id == identity => {
                    same_topic = Some((order, other.clone()));
                    break;
                }
                (Some(_), Some(_)) | (Some(None), None) | (None, Some(None)) => {}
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
        let (order, shared_group) = if let Some((order, other)) = same_topic {
            let group_id = live.share_order(&order, &other, name, incarnation_epoch);
            (order, Some(group_id))
        } else {
            let mut fresh = name.clone();
            if existing.is_some() {
                live.next_generation = live.next_generation.saturating_add(1);
                fresh.generation = live.next_generation;
            }
            (Arc::new(fresh), None)
        };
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

    fn check_existing(
        &mut self,
        name: &Destination,
        identities: &Identities,
        incarnation_epoch: u64,
    ) -> ExistingCheck {
        let own = identities.get(name).copied();
        let Some((order, shared_group)) = self
            .entry(name)
            .and_then(|entry| Some((entry.order.upgrade()?, entry.shared_group)))
        else {
            return ExistingCheck::Proceed(None);
        };
        let Some(group_id) = shared_group else {
            return ExistingCheck::Resolved(Claim::Order(self.hold(name, order)));
        };
        let alias = self
            .shared
            .get(&group_id)
            .and_then(|shared| {
                shared.members.iter().find(|other| {
                    *other != name
                        && may_mean_one_topic(name, other)
                        && self
                            .entry(other)
                            .is_some_and(|entry| entry.order.as_ptr() == Arc::as_ptr(&order))
                })
            })
            .cloned();
        let Some(alias) = alias else {
            if let Some(entry) = self.entry_mut(name) {
                entry.shared_group = None;
            }
            let _: Option<SharedOrder> = self.shared.remove(&group_id);
            return ExistingCheck::Resolved(Claim::Order(self.hold(name, order)));
        };
        let cached_valid = self.shared.get(&group_id).is_some_and(|shared| {
            shared.incarnation_epoch == incarnation_epoch
                && shared
                    .verified_at
                    .is_some_and(|verified_at| verified_at.elapsed() < ROUTE_IDLE_MAX)
        });
        if cached_valid {
            return ExistingCheck::Resolved(Claim::Order(self.hold(name, order)));
        }
        if own.is_none() || !identities.contains_key(&alias) {
            let names = [alias, name.clone()]
                .into_iter()
                .filter(|member| !identities.contains_key(member))
                .collect();
            return ExistingCheck::Resolved(self.ask(names));
        }
        if let Some(Some(identity)) = own
            && identities.get(&alias) == Some(&Some(identity))
        {
            if let Some(shared) = self.shared.get_mut(&group_id) {
                shared.verified_at = Some(Instant::now());
                shared.incarnation_epoch = incarnation_epoch;
            }
            return ExistingCheck::Resolved(Claim::Order(self.hold(name, order)));
        }
        // A queued request still uses the original spelling, which can resolve to the new topic by the time the worker sends it.
        let active = self.entry(name).and_then(|entry| entry.batches.upgrade());
        if let Some(shared) = self.shared.get_mut(&group_id) {
            shared.verified_at = None;
            if let Some(batches) = active {
                return ExistingCheck::Resolved(Claim::Wait(batches.drained()));
            }
            shared.members.retain(|member| member != name);
        }
        ExistingCheck::Proceed(Some(order))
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
        incarnation_epoch: u64,
    ) -> u64 {
        let existing_group = self.entry(other).and_then(|entry| entry.shared_group);
        if let Some(group_id) = existing_group
            && let Some(shared) = self.shared.get_mut(&group_id)
        {
            if !shared.members.iter().any(|member| member == name) {
                shared.members.push(name.clone());
            }
            shared.verified_at = Some(Instant::now());
            shared.incarnation_epoch = incarnation_epoch;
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
                orders.retain(|_, held| held.order.strong_count() > 0);
            }
            self.shared
                .retain(|_, shared| shared.order.strong_count() > 0);
            self.len = self.by_kinds.values().map(HashMap::len).sum();
            self.prune_at = self.len.saturating_mul(2);
        }
        let replaced = self.by_kinds.entry(kinds(&name)).or_default().insert(
            name,
            LiveOrder {
                order: Arc::downgrade(order),
                batches: Weak::new(),
                shared_group,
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
}
