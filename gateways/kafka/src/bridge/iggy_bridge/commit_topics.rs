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

//! The Iggy topic that the commits of a Kafka topic go to, with the incarnation of each partition.
//!
//! A topic can be deleted and created again under its name while a commit is on its way, and the
//! name alone then leads the store to the newer topic. So each store names the incarnation of its
//! partition, and Iggy refuses it for any other. The bridge reads the topic from Iggy at its first
//! commit, and keeps it until Iggy's change log shows another one or Iggy refuses a store.
//!
//! The coordinator log names the incarnation of the topic with each offset, and gets it from the
//! change log. A topic that was created again shows there a moment later. A commit that names the
//! older topic in the log would go with it, so the bridge waits until the change log shows the
//! topic that it read. The creation time tells whether both name the same topic.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use iggy::prelude::{
    IggyClient, IggyError, PartitionContext, TopicClient, TopicCreateOptions, TopicDetails,
};
use tokio::time::{Instant, timeout_at};

use super::change_log::TopicShape;
use super::group_index::OffsetGroupSource;
use super::group_offsets::{OffsetCalls, slot_of};
use super::{IggyBridge, TopicShapes};
use crate::bridge::error::BridgeError;

/// How many topics [`CommitTopics`] keeps while the bridge may not read the change log. Only a
/// refused store then tells that a topic is gone, so the topics that no group commits to any more
/// would stay.
const MAX_UNSHOWN_TOPICS: usize = 10_000;

/// How many topics go once more than [`MAX_UNSHOWN_TOPICS`] are kept: those that no commit used
/// for the longest time. Several go at once, because finding them looks at each kept topic.
const UNSHOWN_TOPICS_DROPPED: usize = MAX_UNSHOWN_TOPICS / 10;

/// The Iggy topic that the commits of a Kafka topic go to.
#[derive(Debug, Clone)]
pub struct CommitTopic {
    /// See [`TopicShape::incarnation`]. `None` when the change log did not show the topic, because
    /// the bridge may not read it, or because no coordinator log waits for it.
    pub(crate) incarnation: Option<u64>,
    pub(crate) geo: bool,
    partitions: Arc<[PartitionContext]>,
}

impl CommitTopic {
    /// The context that a store for partition `index` names, `None` when the topic has no such
    /// partition.
    pub(crate) fn partition(&self, index: u32) -> Option<PartitionContext> {
        self.partitions.get(usize::try_from(index).ok()?).copied()
    }
}

/// The topics that the bridge read for commits.
#[derive(Default)]
pub(super) struct CommitTopics(Mutex<KeptTopics>);

#[derive(Default)]
struct KeptTopics {
    /// By Kafka name.
    topics: HashMap<String, KeptTopic>,
    /// Counts the uses of all topics, so each use has its own number.
    uses: u64,
}

struct KeptTopic {
    read: ReadTopic,
    /// The number of its last use.
    used: u64,
}

impl CommitTopics {
    /// Keeps `topic` as `kafka_topic`. Drops the topics that `shown` does not show, once more are
    /// kept than it shows, since [`IggyBridge::commit_topic`] never returns those. Without `shown`,
    /// it drops [`UNSHOWN_TOPICS_DROPPED`] of them past [`MAX_UNSHOWN_TOPICS`], and their next
    /// commits read them again.
    fn keep(&self, kafka_topic: &str, topic: ReadTopic, shown: Option<&TopicShapes>) {
        let mut kept = self.lock();
        kept.uses += 1;
        let topic = KeptTopic {
            read: topic,
            used: kept.uses,
        };
        let _: Option<KeptTopic> = kept.topics.insert(kafka_topic.to_owned(), topic);
        match shown {
            Some(shown) if kept.topics.len() > shown.len() => {
                kept.topics.retain(|name, _| shown.contains_key(name));
            }
            None if kept.topics.len() > MAX_UNSHOWN_TOPICS => {
                kept.drop_unused(UNSHOWN_TOPICS_DROPPED);
            }
            Some(_) | None => {}
        }
    }

    fn kept(&self, kafka_topic: &str) -> Option<ReadTopic> {
        let mut kept = self.lock();
        kept.uses += 1;
        let used = kept.uses;
        let read = kept.topics.get_mut(kafka_topic).map(|topic| {
            topic.used = used;
            topic.read.clone()
        });
        drop(kept);
        read
    }

    fn forget(&self, kafka_topic: &str) {
        let _: Option<KeptTopic> = self.lock().topics.remove(kafka_topic);
    }

    /// Each update is whole, so the topics stay sound after a panic elsewhere.
    fn lock(&self) -> MutexGuard<'_, KeptTopics> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl KeptTopics {
    /// Drops the `count` topics whose last use is the longest ago. More than `count` are kept.
    fn drop_unused(&mut self, count: usize) {
        let mut uses: Vec<u64> = self.topics.values().map(|topic| topic.used).collect();
        let (_, &mut first_kept, _) = uses.select_nth_unstable(count);
        self.topics.retain(|_, topic| topic.used >= first_kept);
    }
}

/// A topic as one read of it from Iggy returned it.
#[derive(Debug, Clone)]
struct ReadTopic {
    /// See [`TopicShape::created_at`].
    created_at: u64,
    geo: bool,
    partitions: Arc<[PartitionContext]>,
}

impl ReadTopic {
    /// Whether `shape` shows this topic, with as many partitions.
    fn is_shown_as(&self, shape: &TopicShape) -> bool {
        shape.created_at == self.created_at
            && u32::try_from(self.partitions.len()) == Ok(shape.partitions)
    }
}

impl From<TopicDetails> for ReadTopic {
    fn from(details: TopicDetails) -> Self {
        let mut partitions = details.partitions;
        partitions.sort_unstable_by_key(|partition| partition.id);
        Self {
            created_at: details.created_at.as_micros(),
            geo: TopicCreateOptions::from_resource_options(&details.options).is_geo(),
            partitions: partitions
                .into_iter()
                .map(|partition| partition.context)
                .collect(),
        }
    }
}

impl IggyBridge {
    /// The Iggy topic of `kafka_topic` from the last [`Self::read_commit_topic`], when the change
    /// log still shows that one. While the bridge may not read the change log, it is the one of the
    /// last read until [`Self::forget_commit_topic`]. Makes no Iggy call.
    pub(crate) fn commit_topic(&self, kafka_topic: &str) -> Option<CommitTopic> {
        let read = self.commit_topics.kept(kafka_topic)?;
        let incarnation = self
            .topic_shape(kafka_topic)
            .filter(|shape| read.is_shown_as(shape))
            .map(|shape| shape.incarnation);
        (incarnation.is_some() || !self.follows_topics()).then_some(CommitTopic {
            incarnation,
            geo: read.geo || self.is_shadow(kafka_topic),
            partitions: read.partitions,
        })
    }

    /// Reads the Iggy topic of `kafka_topic` on an offset slot. `for_log` waits until the change
    /// log shows the topic, because the coordinator log names its incarnation. `None` when Iggy
    /// holds no such topic.
    ///
    /// # Errors
    ///
    /// As [`Self::topic_target`]. [`BridgeError::Iggy`] when the read fails or returns an older
    /// topic than the change log shows, and [`BridgeError::Timeout`] past the deadline of `calls`.
    pub(crate) async fn read_commit_topic(
        &self,
        kafka_topic: &str,
        for_log: bool,
        calls: &OffsetCalls,
    ) -> Result<Option<CommitTopic>, BridgeError> {
        let target = self.topic_target(kafka_topic)?;
        let ids = &target;
        let lookup = |client: Arc<IggyClient>| async move {
            client
                .get_topic(&ids.stream_id, &ids.topic_id)
                .await
                .map_err(BridgeError::Iggy)
        };
        // Any slot will do. Partition 0's keeps the choice fixed.
        let Some(details) = self
            .read_in_slot(slot_of(&target, 0), calls, lookup)
            .await?
        else {
            return Ok(None);
        };
        let read = ReadTopic::from(details);
        let incarnation = if for_log {
            self.shown_incarnation(kafka_topic, read.created_at, calls.deadline())
                .await?
        } else {
            refuse_replaced(self.topic_shape(kafka_topic), read.created_at)?;
            None
        };
        self.keep_commit_topic(kafka_topic, read.clone());
        Ok(Some(CommitTopic {
            incarnation,
            geo: read.geo || self.is_shadow(kafka_topic),
            partitions: read.partitions,
        }))
    }

    /// Makes the next commit for `kafka_topic` read its topic from Iggy again.
    pub(crate) fn forget_commit_topic(&self, kafka_topic: &str) {
        self.commit_topics.forget(kafka_topic);
    }

    fn keep_commit_topic(&self, kafka_topic: &str, read: ReadTopic) {
        let shown = self.follows_topics().then(|| self.topic_shapes.borrow());
        self.commit_topics
            .keep(kafka_topic, read, shown.as_deref().map(AsRef::as_ref));
    }

    /// Whether the change log shows each topic that Iggy creates or deletes.
    fn follows_topics(&self) -> bool {
        self.offset_group_source() == OffsetGroupSource::ChangeLog
    }

    /// The incarnation of the topic that Iggy created at `created_at` as `kafka_topic`, once the
    /// change log shows it. `None` when the bridge may no longer read the change log, which then
    /// shows no new topic and reports no deletion.
    async fn shown_incarnation(
        &self,
        kafka_topic: &str,
        created_at: u64,
        deadline: Instant,
    ) -> Result<Option<u64>, BridgeError> {
        let mut changes = self.topic_shapes();
        loop {
            let shown = changes.borrow_and_update().get(kafka_topic).copied();
            refuse_replaced(shown, created_at)?;
            if let Some(shape) = shown.filter(|shape| shape.created_at == created_at) {
                return Ok(Some(shape.incarnation));
            }
            if !self.follows_topics() {
                return Ok(None);
            }
            if !matches!(timeout_at(deadline, changes.changed()).await, Ok(Ok(()))) {
                return Err(BridgeError::Timeout);
            }
        }
    }
}

/// Refuses a topic that a read returned, created at `created_at`, when the change log shows a newer
/// one of the name, `shown`. The node that answered the read then lags behind the one that serves
/// the change log.
///
/// # Errors
///
/// [`IggyError::TransientNotAccepted`], so the client tries again.
const fn refuse_replaced(shown: Option<TopicShape>, created_at: u64) -> Result<(), BridgeError> {
    match shown {
        Some(shape) if shape.created_at > created_at => {
            Err(BridgeError::Iggy(IggyError::TransientNotAccepted))
        }
        Some(_) | None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    /// The topic that op `incarnation` created, at a time of the same number.
    fn shape(incarnation: u64, partitions: u32) -> TopicShape {
        TopicShape {
            incarnation,
            created_at: incarnation,
            partitions,
            stream_id: 1,
            topic_id: 1,
            geo: false,
        }
    }

    fn show(bridge: &IggyBridge, shape: TopicShape) {
        bridge.show_topic_shapes(TopicShapes::from([("orders".to_string(), shape)]));
    }

    /// Reads the topic of `shape` from Iggy, as far as `bridge` can tell.
    fn read(bridge: &IggyBridge, shape: &TopicShape) {
        let topic = ReadTopic {
            created_at: shape.created_at,
            geo: shape.geo,
            partitions: (0..shape.partitions)
                .map(|partition| PartitionContext {
                    incarnation: shape.incarnation + u64::from(partition),
                    ..PartitionContext::default()
                })
                .collect(),
        };
        bridge.keep_commit_topic("orders", topic);
    }

    /// The change log can show a new topic a moment after Iggy created it. Logged before then, an
    /// offset would name the older topic, and the deletion of that one would remove it.
    #[tokio::test(start_paused = true)]
    async fn given_a_topic_created_again_when_the_change_log_shows_it_late_should_wait_for_it() {
        let bridge = Arc::new(IggyBridge::offline_following());
        show(&bridge, shape(7, 1));
        let change_log = Arc::clone(&bridge);
        let later = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            show(&change_log, shape(9, 1));
        });

        let deadline = Instant::now() + Duration::from_secs(5);
        let incarnation = bridge.shown_incarnation("orders", 9, deadline).await;

        assert_eq!(incarnation.unwrap(), Some(9));
        assert!(Instant::now() < deadline, "it ends once the topic shows");
        later.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn given_a_topic_the_change_log_never_shows_should_stop_waiting_at_the_deadline() {
        let bridge = IggyBridge::offline_following();
        let deadline = Instant::now() + Duration::from_secs(1);

        let incarnation = bridge.shown_incarnation("orders", 9, deadline).await;

        assert!(matches!(incarnation, Err(BridgeError::Timeout)));
        assert!(Instant::now() >= deadline);
    }

    /// The bridge reads the topic and the change log through two connections, which can lead to
    /// two nodes.
    #[tokio::test]
    async fn given_an_older_topic_than_the_change_log_shows_should_not_take_its_incarnation() {
        let bridge = IggyBridge::offline_following();
        show(&bridge, shape(9, 1));
        let deadline = Instant::now() + Duration::from_secs(1);

        let incarnation = bridge.shown_incarnation("orders", 7, deadline).await;

        assert!(matches!(
            incarnation,
            Err(BridgeError::Iggy(IggyError::TransientNotAccepted))
        ));
    }

    /// A change log that the bridge may no longer read shows the topics of the past.
    #[tokio::test]
    async fn given_a_lost_change_log_should_name_an_incarnation_only_for_a_topic_it_showed() {
        let bridge = IggyBridge::offline();
        show(&bridge, shape(7, 1));
        let deadline = Instant::now() + Duration::from_secs(1);

        for (created_at, expected) in [(7, Some(7)), (9, None)] {
            let incarnation = bridge
                .shown_incarnation("orders", created_at, deadline)
                .await;
            assert_eq!(incarnation.unwrap(), expected, "created at {created_at}");
        }
    }

    #[tokio::test]
    async fn given_a_kept_topic_should_return_it_only_while_the_change_log_shows_it() {
        let bridge = IggyBridge::offline_following();
        show(&bridge, shape(7, 2));
        assert!(bridge.commit_topic("orders").is_none(), "never read");

        read(&bridge, &shape(7, 2));
        let topic = bridge.commit_topic("orders").unwrap();
        assert_eq!(topic.incarnation, Some(7));
        assert_eq!(topic.partition(1).unwrap().incarnation, 8);
        assert_eq!(topic.partition(2), None, "it has two partitions");

        show(&bridge, shape(7, 3));
        assert!(bridge.commit_topic("orders").is_none(), "it grew");
        show(&bridge, shape(9, 2));
        assert!(bridge.commit_topic("orders").is_none(), "created again");
        show(&bridge, shape(7, 2));
        assert!(bridge.commit_topic("orders").is_some());
        bridge.forget_commit_topic("orders");
        assert!(bridge.commit_topic("orders").is_none(), "forgotten");
    }

    /// Only a refused store tells then that the topic is another one, see
    /// [`IggyBridge::forget_commit_topic`].
    #[tokio::test]
    async fn given_no_change_log_should_keep_a_topic_until_it_is_forgotten() {
        let bridge = IggyBridge::offline();

        read(&bridge, &shape(7, 2));

        let topic = bridge.commit_topic("orders").unwrap();
        assert_eq!(topic.incarnation, None, "no change log names it");
        assert_eq!(topic.partition(1).unwrap().incarnation, 8);
        bridge.forget_commit_topic("orders");
        assert!(bridge.commit_topic("orders").is_none(), "forgotten");
    }

    /// Without the coordinator log, nothing waits for the change log. The older topic would still
    /// be the one that the next commits use.
    #[test]
    fn given_a_read_of_an_older_topic_than_the_change_log_shows_should_be_refused() {
        for (shown, accepted) in [(None, true), (Some(7), true), (Some(9), false)] {
            let answer = refuse_replaced(shown.map(|created_at| shape(created_at, 1)), 7);
            assert_eq!(answer.is_ok(), accepted, "the change log shows {shown:?}");
        }
    }

    #[test]
    fn given_no_change_log_when_too_many_topics_are_kept_should_drop_only_those_unused_longest() {
        let topics = CommitTopics::default();
        let topic = ReadTopic {
            created_at: 7,
            geo: false,
            partitions: Arc::default(),
        };
        let name = |number: usize| format!("orders-{number}");
        for number in 0..MAX_UNSHOWN_TOPICS {
            topics.keep(&name(number), topic.clone(), None);
        }
        assert!(topics.kept(&name(0)).is_some(), "a commit uses it again");

        topics.keep("payments", topic, None);

        let kept = topics.lock();
        let dropped: Vec<usize> = (0..MAX_UNSHOWN_TOPICS)
            .filter(|number| !kept.topics.contains_key(&name(*number)))
            .collect();
        let unused: Vec<usize> = (1..=UNSHOWN_TOPICS_DROPPED).collect();
        assert_eq!(dropped, unused);
        assert!(kept.topics.contains_key("payments"));
        drop(kept);
    }

    #[test]
    fn given_more_kept_topics_than_the_change_log_shows_should_drop_the_ones_it_does_not() {
        let topics = CommitTopics::default();
        let topic = ReadTopic {
            created_at: 7,
            geo: false,
            partitions: Arc::default(),
        };
        let shown = |names: &[&str]| -> TopicShapes {
            names
                .iter()
                .map(|name| ((*name).to_string(), shape(7, 0)))
                .collect()
        };
        topics.keep("orders", topic.clone(), Some(&shown(&["orders"])));
        topics.keep("payments", topic, Some(&shown(&["payments"])));

        let kept: Vec<String> = topics.lock().topics.keys().cloned().collect();
        assert_eq!(kept, ["payments"]);
    }
}
