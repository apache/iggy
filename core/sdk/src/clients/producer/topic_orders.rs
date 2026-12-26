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

use super::{ProducerCore, write_retry_pause};
use crate::client_wrappers::client_wrapper::TopicIdentity;
use crate::clients::producer_sharding::Destination;
use iggy_common::locking::IggyRwLockFn;
use iggy_common::{IdKind, Identifier, IggyError, binary_operation_deadline, with_binary_deadline};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use tokio::time::{sleep, timeout_at};

/// How many names [`LiveTopics`] holds before it drops the ones without a batch.
const PRUNE_FROM: usize = 64;

/// The topics with a background batch that is not written yet, by the names that their callers
/// gave them.
#[derive(Default)]
pub(super) struct TopicOrders(Mutex<LiveTopics>);

#[derive(Default)]
struct LiveTopics {
    /// Two names of one topic differ in the kind of the stream or of the topic, so a name is
    /// compared only with the names of other kinds.
    by_kinds: HashMap<(IdKind, IdKind), HashMap<Destination, Weak<Destination>>>,
    len: usize,
    prune_at: usize,
    next_generation: u64,
}

/// What the server told about the topics of some names, `None` for a name without a topic.
type Identities = HashMap<Destination, Option<TopicIdentity>>;

enum Claim {
    Order(Arc<Destination>),
    /// The names whose topics must be known first.
    Ask(Vec<Destination>),
}

impl ProducerCore {
    /// The topic that a background batch for `stream` and `topic` keeps its order with: the one
    /// of the batches that still wait under another name of it, else itself. The server is asked
    /// only while batches wait under a name that can mean the same topic.
    ///
    /// Without an answer, the batch waits until those batches are written, for at most one
    /// operation deadline.
    pub(super) async fn topic_order(
        &self,
        stream: &Arc<Identifier>,
        topic: &Arc<Identifier>,
    ) -> Result<Arc<Destination>, IggyError> {
        let name = self.requested_topic(stream, topic).await?;
        let mut ask = match self.topic_orders.claim(&name, &Identities::new()) {
            Claim::Order(order) => return Ok(order),
            Claim::Ask(names) => names,
        };
        let deadline = binary_operation_deadline();
        with_binary_deadline(deadline, async {
            let mut identities = Identities::new();
            let mut retry = 0_u32;
            loop {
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
                ask = match self.topic_orders.claim(&name, &identities) {
                    Claim::Order(order) => return Ok(order),
                    Claim::Ask(names) => names,
                };
                if let Some(error) = failure
                    && gives_up
                {
                    return Err(error);
                }
                retry = retry.saturating_add(1);
            }
        })
        .await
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

    /// The order of `name`, once `identities` tells every name apart that could mean its topic.
    fn claim(&self, name: &Destination, identities: &Identities) -> Claim {
        let mut live = self.live();
        let existing = live.order(name);
        let own = identities.get(name).copied();
        if let Some(order) = &existing {
            let alias = live.other_kinds(name).find_map(|(other, other_order)| {
                (may_mean_one_topic(name, other) && other_order.as_ptr() == Arc::as_ptr(order))
                    .then_some(other)
            });
            let Some(alias) = alias else {
                return Claim::Order(Arc::clone(order));
            };
            if identities.is_empty() {
                return Claim::Ask(vec![alias.clone(), name.clone()]);
            }
            if let Some(Some(identity)) = own
                && identities.get(alias) == Some(&Some(identity))
            {
                return Claim::Order(Arc::clone(order));
            }
        }
        let mut ask = Vec::new();
        let mut undecided = false;
        let mut same_topic = None;
        for (other, order) in live.other_kinds(name) {
            if !may_mean_one_topic(name, other) {
                continue;
            }
            let Some(order) = order.upgrade() else {
                continue;
            };
            match (own, identities.get(other).copied()) {
                (Some(Some(own)), Some(Some(identity))) if own == identity => {
                    same_topic = Some(order);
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
            return Claim::Ask(ask);
        }
        let order = same_topic.unwrap_or_else(|| {
            let mut fresh = name.clone();
            if existing.is_some() {
                live.next_generation = live.next_generation.saturating_add(1);
                fresh.generation = live.next_generation;
            }
            Arc::new(fresh)
        });
        live.insert(name.clone(), &order);
        drop(live);
        Claim::Order(order)
    }

    fn live(&self) -> MutexGuard<'_, LiveTopics> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl LiveTopics {
    fn order(&self, name: &Destination) -> Option<Arc<Destination>> {
        self.by_kinds.get(&kinds(name))?.get(name)?.upgrade()
    }

    fn other_kinds(
        &self,
        name: &Destination,
    ) -> impl Iterator<Item = (&Destination, &Weak<Destination>)> {
        let own = kinds(name);
        self.by_kinds
            .iter()
            .filter(move |(kinds, _)| **kinds != own)
            .flat_map(|(_, orders)| orders)
    }

    fn insert(&mut self, name: Destination, order: &Arc<Destination>) {
        if self.len >= self.prune_at.max(PRUNE_FROM) {
            for orders in self.by_kinds.values_mut() {
                orders.retain(|_, held| held.strong_count() > 0);
            }
            self.len = self.by_kinds.values().map(HashMap::len).sum();
            self.prune_at = self.len.saturating_mul(2);
        }
        let replaced = self
            .by_kinds
            .entry(kinds(&name))
            .or_default()
            .insert(name, Arc::downgrade(order));
        if replaced.is_none() {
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
            Claim::Order(order) => order,
            Claim::Ask(names) => panic!("asks for {names:?}"),
        }
    }

    fn asked(claim: Claim) -> Vec<Destination> {
        match claim {
            Claim::Order(order) => panic!("took {order:?}"),
            Claim::Ask(names) => names,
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
        let _live = order(orders.claim(&by_name, &Identities::new()));

        let names = asked(orders.claim(&by_number, &Identities::new()));

        assert_eq!(names, [by_name, by_number]);
    }

    #[test]
    fn given_a_shared_order_when_rechecking_should_ask_only_for_the_shared_aliases() {
        let orders = TopicOrders::default();
        let by_name = name(&named("stream"), &named("topic"));
        let by_number = name(&named("stream"), &numeric(1));
        let other = name(&named("stream"), &numeric(2));
        let _first = order(orders.claim(&by_number, &Identities::new()));
        let _other = order(orders.claim(&other, &Identities::new()));
        let same = Some(TopicIdentity::Incarnation(7));
        let identities = Identities::from([(by_name.clone(), same), (by_number.clone(), same)]);
        let _shared = order(orders.claim(&by_name, &identities));
        assert_eq!(
            asked(orders.claim(&by_name, &Identities::new())),
            [by_number, by_name]
        );
    }

    #[test]
    fn given_names_of_one_topic_when_both_are_known_should_share_one_order() {
        let orders = TopicOrders::default();
        let by_name = name(&named("stream"), &named("topic"));
        let by_number = name(&numeric(1), &numeric(1));
        let live = order(orders.claim(&by_name, &Identities::new()));
        let one_topic = Some(TopicIdentity::Incarnation(7));
        let identities =
            Identities::from([(by_name.clone(), one_topic), (by_number.clone(), one_topic)]);

        let shared = order(orders.claim(&by_number, &identities));

        assert!(Arc::ptr_eq(&shared, &live));
        assert_eq!(
            asked(orders.claim(&by_number, &Identities::new())),
            [by_name, by_number.clone()]
        );
        assert!(Arc::ptr_eq(
            &order(orders.claim(&by_number, &identities)),
            &live
        ));
    }

    #[test]
    fn given_names_of_two_topics_when_both_are_known_should_keep_two_orders() {
        let orders = TopicOrders::default();
        let by_name = name(&named("stream"), &named("topic"));
        let by_number = name(&named("stream"), &numeric(2));
        let live = order(orders.claim(&by_name, &Identities::new()));
        for other in [Some(TopicIdentity::Incarnation(8)), None] {
            let identities = Identities::from([
                (by_name.clone(), Some(TopicIdentity::Incarnation(7))),
                (by_number.clone(), other),
            ]);

            let own = order(orders.claim(&by_number, &identities));

            assert!(!Arc::ptr_eq(&own, &live));
        }
    }

    #[test]
    fn given_names_that_cannot_mean_one_topic_when_both_are_live_should_not_ask() {
        let orders = TopicOrders::default();
        let _live = [
            order(orders.claim(&name(&named("stream"), &named("topic")), &Identities::new())),
            order(orders.claim(&name(&named("stream"), &named("other")), &Identities::new())),
        ];

        // The stream differs, and both name it.
        let _other_stream =
            order(orders.claim(&name(&named("second"), &numeric(1)), &Identities::new()));
    }

    #[test]
    fn given_a_name_without_batches_when_another_name_comes_should_not_ask() {
        let orders = TopicOrders::default();
        drop(order(orders.claim(
            &name(&named("stream"), &named("topic")),
            &Identities::new(),
        )));

        let _own = order(orders.claim(&name(&named("stream"), &numeric(1)), &Identities::new()));
    }

    #[test]
    fn given_names_without_batches_when_more_names_come_should_drop_them() {
        let orders = TopicOrders::default();
        for number in 0..10 * u32::try_from(PRUNE_FROM).unwrap() {
            drop(order(orders.claim(
                &name(&numeric(1), &numeric(number)),
                &Identities::new(),
            )));
        }

        let live = orders.live();
        let held: usize = live.by_kinds.values().map(HashMap::len).sum();

        assert_eq!(held, live.len);
        assert!(held <= PRUNE_FROM, "{held}");
    }
}
