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

//! The positions of consumers of a geo topic between two datacenters.
//!
//! A peer's published positions come from an object that the test places in
//! the peer's bucket, as another node of the peer would store it.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, UNIX_EPOCH};

use bytes::Bytes;
use consensus::{MetadataHandle, PartitionsHandle};
use iggy_binary_protocol::{AckLevel, KIND_CONSUMER, RoutedRequestHeader};
use iggy_common::IggyError;
use iggy_object_store::{
    GeoLog, GeoPosition, PositionHolder, PositionValue, PositionsKey, PositionsObject,
};
use metadata::impls::metadata::StreamsFrontend;
use partitions::geo_positions::{GEO_POSITIONS_CROWDED, GEO_POSITIONS_PER_KIND_MAX};
use partitions::{Partition, PollingConsumer};
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::geo_positions::local_logs;

use crate::bucket::ClusterId;
use crate::client::SimClient;
use crate::geo::PositionsPace;
use crate::geo_world::{GeoWorld, GeoWorldOptions, ORIGINS};

type Published = BTreeMap<PositionHolder, GeoPosition>;

const CLIENT_ID: u128 = 1;
const CROWD: u128 = 16;
const STREAM: &str = "geo";
const TOPIC: &str = "orders";
const ORIGIN: usize = 0;
const PEER: usize = 1;
/// The node of the peer whose object the tests write.
const PEER_NODE: u8 = 7;
/// The messages of the log, so consumers can store the offsets below it.
const MESSAGES: usize = 200;
const CONSUMER: u32 = 900_000;
/// Steps of 10 ms each. A held store is answered as uncertain after 1000.
const DEFINITE_STEPS: usize = 500;
const ANSWER_STEPS: usize = 3_000;
const SETTLE_STEPS: usize = 3_000;
const FAST: PositionsPace = PositionsPace {
    publish_interval: Duration::from_millis(250),
    poll_interval: Duration::from_millis(250),
    resume_timeout: Duration::from_secs(1),
};
const DELETED_OFFSET: GeoPosition = GeoPosition {
    reset: 1,
    value: PositionValue::Unset,
};

/// A geo topic, and the partition of it that the calls name.
struct Positions {
    world: GeoWorld,
    client: SimClient,
    /// Clients of the origin that send at the same time.
    crowd: Vec<SimClient>,
    namespace: IggyNamespace,
}

impl Positions {
    /// A topic of one partition in clusters of one node each.
    fn new(clusters: u8, pace: PositionsPace) -> Self {
        Self::with_nodes(clusters, 1, 1, pace)
    }

    fn with_nodes(clusters: u8, nodes: u8, partitions: u32, pace: PositionsPace) -> Self {
        let clients: Vec<u128> = (CLIENT_ID..=CLIENT_ID + CROWD).collect();
        let mut options = GeoWorldOptions::new(11, clusters, nodes, &clients);
        options.positions = Some(pace);
        let mut world = GeoWorld::new(&options);
        let client = SimClient::new(CLIENT_ID);
        for cluster in 0..usize::from(clusters) {
            world.shell_login(cluster, &client);
        }
        let namespace = world.create_geo_topic(ORIGIN, &client, STREAM, TOPIC, partitions)[0];
        let crowd: Vec<SimClient> = (CLIENT_ID + 1..=CLIENT_ID + CROWD)
            .map(SimClient::new)
            .collect();
        if clusters == 1 {
            for client in &crowd {
                world.shell_login(ORIGIN, client);
                world.sim(ORIGIN).discover_partition_contexts(client);
            }
        }
        let mut positions = Self {
            world,
            client,
            crowd,
            namespace,
        };
        positions.fill();
        positions
    }

    fn fill(&mut self) {
        let messages = vec![Bytes::from_static(b"message"); MESSAGES];
        let sent = (0..SETTLE_STEPS).any(|_| {
            let send = self.client.send_messages(self.namespace, &messages);
            self.ask(&send, ANSWER_STEPS) == Some(0)
        });
        assert!(sent, "the partition takes messages");
    }

    /// The status that the origin answers `request` with, `None` when it
    /// gives no answer within `steps`.
    fn ask(&mut self, request: &Message<RoutedRequestHeader>, steps: usize) -> Option<u32> {
        let number = request.header().request;
        let node = self
            .world
            .primary(ORIGIN, self.namespace)
            .unwrap_or_default();
        self.world.sim_mut(ORIGIN).submit_request(
            self.client.client_id(),
            node,
            request.clone().into_generic(),
        );
        (0..steps).find_map(|_| {
            self.world.step()[ORIGIN]
                .iter()
                .find(|reply| reply.header().request == number)
                .map(|reply| reply.header().status)
        })
    }

    fn store(&mut self, consumer: u32, offset: u64, ack: AckLevel, steps: usize) -> Option<u32> {
        let request =
            self.client
                .store_consumer_offset(self.namespace, KIND_CONSUMER, consumer, offset, ack);
        self.ask(&request, steps)
    }

    /// Every client sends the origin the `request` of one of `count`
    /// consumers at a time, until each of them was answered.
    fn for_each_consumer(
        &mut self,
        count: usize,
        request: impl Fn(&SimClient, IggyNamespace, u32) -> Message<RoutedRequestHeader>,
    ) {
        let ids: Vec<u32> = (0..u32::try_from(count).expect("the count fits u32")).collect();
        for batch in ids.chunks(self.crowd.len()) {
            let mut open: BTreeSet<(u128, u64)> = BTreeSet::new();
            for (client, id) in self.crowd.iter().zip(batch) {
                let request = request(client, self.namespace, *id);
                let _: bool = open.insert((client.client_id(), request.header().request));
                self.world.sim_mut(ORIGIN).submit_request(
                    client.client_id(),
                    0,
                    request.into_generic(),
                );
            }
            for _ in 0..ANSWER_STEPS {
                for reply in &self.world.step()[ORIGIN] {
                    let header = reply.header();
                    if open.remove(&(header.client, header.request)) {
                        assert_eq!(header.status, 0);
                    }
                }
                if open.is_empty() {
                    break;
                }
            }
            assert!(open.is_empty(), "every request is answered");
        }
        // The origin evicted the session of the client that was idle since.
        self.world.shell_login(ORIGIN, &self.client);
    }

    fn delete(&mut self, consumer: u32) -> Option<u32> {
        let request = self.client.delete_consumer_offset(
            self.namespace,
            KIND_CONSUMER,
            consumer,
            AckLevel::Quorum,
        );
        self.ask(&request, ANSWER_STEPS)
    }

    fn create_group(&mut self, name: &str) {
        let request = self.client.create_consumer_group(STREAM, TOPIC, name);
        self.world.complete(ORIGIN, &self.client, &request);
    }

    fn delete_group(&mut self, name: &str) {
        let request = self.client.delete_consumer_group(STREAM, TOPIC, name);
        self.world.complete(ORIGIN, &self.client, &request);
    }

    fn group_id(&self, name: &str) -> u32 {
        let shard = &self.world.sim(ORIGIN).replicas[0].shards[0];
        shard.plane.metadata().mux_stm.streams().read(|inner| {
            let stream = &inner.items[self.namespace.stream_id()];
            let topic = &stream.topics[self.namespace.topic_id()];
            topic
                .consumer_groups
                .iter()
                .find(|(_, group)| &*group.name == name)
                .and_then(|(id, _)| u32::try_from(*id).ok())
                .expect("the group exists")
        })
    }

    fn steps(&mut self, count: usize) {
        for _ in 0..count {
            self.world.step();
        }
    }

    fn until(&mut self, what: &str, mut done: impl FnMut(&Self) -> bool) {
        let reached = (0..SETTLE_STEPS).any(|_| {
            self.world.step();
            done(self)
        });
        assert!(reached, "{what}");
    }

    fn log(&self) -> GeoLog {
        let shard = &self.world.sim(ORIGIN).replicas[0].shards[0];
        shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .read(|inner| local_logs(inner, ORIGINS[ORIGIN]).remove(0).log)
    }

    /// The object of the node `replica` of `cluster`, as a positions round
    /// stores it.
    fn object_key(&self, cluster: usize, replica: u8) -> (String, PositionsKey) {
        let key = PositionsKey {
            log: self.log(),
            replica,
        };
        let layout = self.world.sim(cluster).geo().expect("geo is on").layout();
        (layout.positions_key(&key), key)
    }

    /// Another node of the peer publishes `positions` for the partition.
    fn publish(&self, positions: &Published) {
        let (path, key) = self.object_key(PEER, PEER_NODE);
        let object = PositionsObject {
            key,
            published_at: 0,
            partitions: BTreeMap::from([(0, positions.clone())]),
            forgotten: BTreeMap::new(),
        };
        let body = Bytes::from(object.encode().expect("the positions encode"));
        self.world.bucket(PEER).place(&path, body, UNIX_EPOCH);
    }

    /// What the bucket of the origin holds for `holder`.
    fn stored(&self, holder: &PositionHolder) -> Option<GeoPosition> {
        let (path, key) = self.object_key(ORIGIN, 0);
        let body = self.world.bucket(ORIGIN).object(&path)?;
        let object = PositionsObject::decode_under(&key, &body).expect("the object decodes");
        object.partitions.get(&0)?.get(holder).copied()
    }

    /// The position of `holder` in the table of the origin's partition.
    fn position(&self, holder: &PositionHolder) -> Option<GeoPosition> {
        let shard = self.world.sim(ORIGIN).replicas[0].partition_shard(self.namespace);
        let partitions = shard.plane.partitions();
        let partition = partitions.get_by_ns(&self.namespace)?;
        let entry = partition.geo_positions()?.get(holder)?;
        Some(entry.position)
    }

    /// The first `count` partitions of the topic.
    fn partitions(&self, count: usize) -> Vec<IggyNamespace> {
        (0..count)
            .map(|id| IggyNamespace::new(self.namespace.stream_id(), self.namespace.topic_id(), id))
            .collect()
    }

    fn led_by(&self, partitions: &[IggyNamespace], node: u8) -> IggyNamespace {
        *partitions
            .iter()
            .find(|namespace| self.world.primary(ORIGIN, **namespace) == Some(node))
            .expect("the node leads a partition")
    }

    /// The partitions of which the object of `node` holds a position of
    /// `holder`.
    fn partitions_stored_by(&self, node: u8, holder: &PositionHolder) -> Vec<usize> {
        let (path, key) = self.object_key(ORIGIN, node);
        let Some(body) = self.world.bucket(ORIGIN).object(&path) else {
            return Vec::new();
        };
        PositionsObject::decode_under(&key, &body)
            .expect("the object decodes")
            .partitions
            .iter()
            .filter(|(_, positions)| positions.contains_key(holder))
            .map(|(partition_id, _)| usize::try_from(*partition_id).expect("the id fits usize"))
            .collect()
    }

    /// Use the partition `namespace`, with a session at its leader.
    fn go_to(&mut self, namespace: IggyNamespace) {
        self.namespace = namespace;
        let leader = self.world.primary(ORIGIN, namespace);
        self.world
            .shell_login_via(ORIGIN, &self.client, leader.expect("the partition is led"));
        self.world
            .sim(ORIGIN)
            .discover_partition_contexts(&self.client);
    }

    fn holders(&self) -> usize {
        let shard = self.world.sim(ORIGIN).replicas[0].partition_shard(self.namespace);
        shard
            .plane
            .partitions()
            .get_by_ns(&self.namespace)
            .and_then(|partition| Some(partition.geo_positions()?.entries().len()))
            .unwrap_or_default()
    }

    /// The offset that `consumer` resumes after on the origin.
    fn offset_of(&self, consumer: PollingConsumer) -> Option<u64> {
        let shard = self.world.sim(ORIGIN).replicas[0].partition_shard(self.namespace);
        shard
            .plane
            .partitions()
            .get_by_ns(&self.namespace)
            .and_then(|partition| partition.get_consumer_offset(consumer))
    }

    fn resume_waiting(&self) -> bool {
        self.world.sim(ORIGIN).replicas[0]
            .partition_shard(self.namespace)
            .geo_positions_resume_waiting(self.namespace)
    }

    fn restart(&mut self) {
        self.world.sim_mut(ORIGIN).replica_crash(0);
        self.steps(10);
        self.world.sim_mut(ORIGIN).replica_restart(0);
        let namespace = self.namespace;
        self.until("the partition is led again", |positions| {
            positions.world.primary(ORIGIN, namespace).is_some()
        });
    }
}

fn group(name: &str) -> PositionHolder {
    PositionHolder::Group(name.to_owned())
}

fn consumer(id: u32) -> PositionHolder {
    PositionHolder::Consumer(id)
}

fn at(reset: u64, offset: u64) -> GeoPosition {
    GeoPosition {
        reset,
        value: PositionValue::Offset(offset),
    }
}

/// As many plain consumers as a table holds, all at `position`.
fn full_table(position: GeoPosition) -> Published {
    (0..u32::try_from(GEO_POSITIONS_PER_KIND_MAX).expect("the limit fits u32"))
        .map(|id| (consumer(id), position))
        .collect()
}

#[test]
fn given_a_table_full_of_deleted_offsets_when_a_new_consumer_stores_should_answer_once_the_bucket_holds_it()
 {
    let mut origin = Positions::new(1, FAST);
    let consumers = GEO_POSITIONS_PER_KIND_MAX - 1;
    origin.for_each_consumer(consumers, |client, namespace, id| {
        client.store_consumer_offset(namespace, KIND_CONSUMER, id, 3, AckLevel::NoAck)
    });
    origin.until("every store is folded", |origin| {
        origin.holders() >= consumers
    });
    origin.for_each_consumer(consumers, |client, namespace, id| {
        client.delete_consumer_offset(namespace, KIND_CONSUMER, id, AckLevel::NoAck)
    });

    for id in [CONSUMER, CONSUMER + 1, CONSUMER + 2] {
        let status = origin.store(id, 5, AckLevel::Quorum, DEFINITE_STEPS);

        assert_eq!(status, Some(0), "the store of consumer {id}");
        assert_eq!(origin.stored(&consumer(id)), Some(at(0, 5)));
    }
}

#[test]
fn given_a_table_full_of_a_peers_consumers_when_a_new_consumer_stores_should_refuse_it_at_once() {
    let mut origin = Positions::new(2, FAST);
    origin.publish(&full_table(at(0, 3)));
    origin.until("the origin adopts the consumers", |origin| {
        origin.holders() == GEO_POSITIONS_PER_KIND_MAX
    });

    let new = origin.store(CONSUMER, 5, AckLevel::Quorum, DEFINITE_STEPS);
    let known = origin.store(0, 5, AckLevel::Quorum, DEFINITE_STEPS);

    assert_eq!(new, Some(IggyError::TooManyConsumerOffsets.as_code()));
    assert_eq!(known, Some(0));
    assert_eq!(origin.stored(&consumer(0)), Some(at(0, 5)));
}

#[test]
fn given_a_dropped_consumer_when_it_stores_again_should_keep_its_offset_over_the_peers_old_end() {
    let mut origin = Positions::new(2, FAST);
    origin.publish(&full_table(at(0, 3)));
    origin.until("the origin adopts the live consumers", |origin| {
        origin.holders() == GEO_POSITIONS_PER_KIND_MAX
    });
    origin.publish(&full_table(DELETED_OFFSET));
    origin.until("the origin drops the first consumer", |origin| {
        origin.holders() > GEO_POSITIONS_PER_KIND_MAX / 2 && origin.position(&consumer(0)).is_none()
    });

    let status = origin.store(0, 5, AckLevel::Quorum, DEFINITE_STEPS);
    origin.steps(200);

    assert_eq!(status, Some(0));
    assert_eq!(origin.position(&consumer(0)), Some(at(1, 5)));
    assert_eq!(origin.offset_of(PollingConsumer::Consumer(0, 0)), Some(5));
}

#[test]
fn given_a_deleted_group_whose_old_position_a_peer_publishes_when_the_table_fills_should_start_over_when_created_again()
 {
    let mut origin = Positions::new(2, FAST);
    let mut peer: Published = (0..GEO_POSITIONS_PER_KIND_MAX - 2)
        .map(|index| (group(&format!("job-{index:05}")), at(0, 1)))
        .collect();
    let _: Option<GeoPosition> = peer.insert(group("billing"), at(0, 149));
    let _: Option<GeoPosition> = peer.insert(group("zz-report"), at(0, 1));
    origin.publish(&peer);
    origin.until("the origin adopts the groups", |origin| {
        origin.holders() == GEO_POSITIONS_PER_KIND_MAX
    });
    for name in ["billing", "zz-report"] {
        origin.create_group(name);
        origin.steps(100);
        origin.delete_group(name);
    }
    origin.until("both groups leave a tombstone", |origin| {
        ["billing", "zz-report"].iter().all(|name| {
            origin
                .position(&group(name))
                .is_none_or(|position| position.value == PositionValue::Deleted)
        })
    });
    let _: Option<GeoPosition> = peer.insert(
        group("zz-report"),
        GeoPosition {
            reset: 1,
            value: PositionValue::Deleted,
        },
    );
    origin.publish(&peer);
    origin.create_group("new-job");
    origin.until(
        "the new group gets the room of a confirmed tombstone",
        |origin| origin.position(&group("new-job")).is_some(),
    );
    origin.steps(200);

    origin.create_group("billing");
    origin.steps(200);

    let id = usize::try_from(origin.group_id("billing")).expect("the id fits usize");
    assert_eq!(
        origin.offset_of(PollingConsumer::ConsumerGroup(id, 0)),
        None
    );
    assert_eq!(
        origin.position(&group("zz-report")),
        None,
        "the peer had confirmed this one"
    );
}

#[test]
fn given_a_store_not_folded_yet_when_a_peer_moved_back_should_keep_the_move() {
    let mut origin = Positions::new(
        2,
        PositionsPace {
            publish_interval: Duration::from_secs(5),
            ..FAST
        },
    );
    assert_eq!(
        origin.store(CONSUMER, 80, AckLevel::NoAck, ANSWER_STEPS),
        Some(0)
    );

    origin.publish(&Published::from([(consumer(CONSUMER), at(1, 5))]));
    origin.steps(2_000);

    assert_eq!(origin.position(&consumer(CONSUMER)), Some(at(1, 5)));
    assert_eq!(
        origin.offset_of(PollingConsumer::Consumer(
            usize::try_from(CONSUMER).expect("the id fits usize"),
            0
        )),
        Some(5)
    );
}

#[test]
fn given_an_offset_taken_from_a_peer_when_deleting_it_should_reset_it_in_every_datacenter() {
    let mut origin = Positions::new(2, FAST);
    origin.publish(&Published::from([(consumer(CONSUMER), at(0, 50))]));
    origin.until("the origin adopts the offset", |origin| {
        origin.position(&consumer(CONSUMER)) == Some(at(0, 50))
    });
    origin.steps(100);

    let deleted = origin.delete(CONSUMER);
    origin.steps(200);

    assert_eq!(deleted, Some(0));
    assert_eq!(origin.position(&consumer(CONSUMER)), Some(DELETED_OFFSET));
    assert_eq!(origin.stored(&consumer(CONSUMER)), Some(DELETED_OFFSET));
    assert_eq!(
        origin.offset_of(PollingConsumer::Consumer(
            usize::try_from(CONSUMER).expect("the id fits usize"),
            0
        )),
        None
    );
}

#[test]
fn given_an_object_of_a_peer_that_cannot_be_read_when_a_node_starts_should_wait_until_it_was_read()
{
    let mut origin = Positions::new(
        2,
        PositionsPace {
            resume_timeout: Duration::from_secs(600),
            ..FAST
        },
    );
    origin.until("the first wait ends", |origin| !origin.resume_waiting());
    let holder = consumer(CONSUMER);
    let (path, _) = origin.object_key(PEER, PEER_NODE);
    origin.world.bucket(PEER).set_unreadable(Some(path));
    origin.publish(&Published::from([(holder.clone(), at(0, 50))]));
    origin.restart();

    origin.steps(1_000);

    assert!(origin.resume_waiting(), "the peer's position is not read");
    assert_eq!(origin.position(&holder), None);

    origin.world.bucket(PEER).set_unreadable(None);
    origin.until("the wait ends", |origin| !origin.resume_waiting());
    assert_eq!(origin.position(&holder), Some(at(0, 50)));
}

#[test]
fn given_more_positions_than_one_batch_commits_when_a_node_starts_should_wait_until_it_took_all() {
    let mut origin = Positions::new(
        2,
        PositionsPace {
            resume_timeout: Duration::from_secs(600),
            ..FAST
        },
    );
    origin.until("the first wait ends", |origin| !origin.resume_waiting());
    let mut peer = full_table(at(0, 3));
    let name = |index: usize| format!("{index:05}-{}", "n".repeat(200));
    for index in 0..GEO_POSITIONS_PER_KIND_MAX {
        let _: Option<GeoPosition> = peer.insert(group(&name(index)), at(0, 3));
        let _: Option<GeoPosition> =
            peer.insert(PositionHolder::ExternalGroup(name(index)), at(0, 3));
    }
    origin.world.sim_mut(ORIGIN).replica_crash(0);
    origin.publish(&peer);
    origin.steps(10);
    origin.world.sim_mut(ORIGIN).replica_restart(0);
    let namespace = origin.namespace;
    origin.until("the partition is led again", |origin| {
        origin.world.primary(ORIGIN, namespace).is_some()
    });

    origin.until("the wait ends", |origin| !origin.resume_waiting());

    assert_eq!(origin.holders(), peer.len());
}

#[test]
fn given_a_put_that_lands_after_the_next_one_when_a_store_was_answered_should_keep_its_offset() {
    let mut origin = Positions::new(1, FAST);
    let holder = consumer(CONSUMER);
    assert_eq!(
        origin.store(CONSUMER, 9, AckLevel::Quorum, ANSWER_STEPS),
        Some(0)
    );
    let (path, _) = origin.object_key(ORIGIN, 0);
    origin.world.bucket(ORIGIN).hold_next_put(path);
    let first = origin.client.store_consumer_offset(
        origin.namespace,
        KIND_CONSUMER,
        CONSUMER,
        19,
        AckLevel::Quorum,
    );
    origin
        .world
        .sim_mut(ORIGIN)
        .submit_request(origin.client.client_id(), 0, first.into_generic());
    origin.until("the bucket holds the put of 19", |origin| {
        origin.world.bucket(ORIGIN).holds_put()
    });
    std::mem::swap(&mut origin.client, &mut origin.crowd[0]);

    let answered = origin.store(CONSUMER, 29, AckLevel::Quorum, ANSWER_STEPS);
    let landed = origin.world.bucket(ORIGIN).release_held_put();
    origin.steps(200);

    assert_eq!(answered, Some(0));
    assert_eq!(origin.stored(&holder), Some(at(0, 29)));
    assert!(!landed, "the late put is refused");
}

#[test]
fn given_a_former_leader_that_restarted_when_it_stores_again_should_keep_the_positions_it_stored() {
    let mut origin = Positions::with_nodes(
        1,
        3,
        3,
        PositionsPace {
            publish_interval: Duration::from_secs(600),
            ..FAST
        },
    );
    let partitions = origin.partitions(3);
    let leaders = |origin: &Positions| -> Option<BTreeSet<u8>> {
        partitions
            .iter()
            .map(|namespace| origin.world.primary(ORIGIN, *namespace))
            .collect()
    };
    origin.until("each node leads one partition", |origin| {
        leaders(origin).is_some_and(|leaders| leaders.len() == 3)
    });
    for namespace in &partitions[1..] {
        origin.go_to(*namespace);
        origin.fill();
    }
    let returning = 1;
    let moved = origin.led_by(&partitions, returning);
    origin.world.sim_mut(ORIGIN).replica_crash(returning);
    origin.until("another node leads the partition", |origin| {
        origin.world.primary(ORIGIN, moved).is_some()
    });
    let former = origin
        .world
        .primary(ORIGIN, moved)
        .expect("the partition is led");
    origin.go_to(moved);
    assert_eq!(
        origin.store(CONSUMER, 0, AckLevel::Quorum, ANSWER_STEPS),
        Some(0)
    );
    origin.world.sim_mut(ORIGIN).replica_restart(returning);
    origin.until("the node leads its partition again", |origin| {
        origin.world.primary(ORIGIN, moved) == Some(returning)
    });
    let home = origin.led_by(&partitions, former);
    origin.world.sim_mut(ORIGIN).replica_crash(former);
    // The rebalancer sees that the node is down. It gives a node that lost a
    // partition while it was up nothing for minutes.
    origin.steps(1_000);
    origin.world.sim_mut(ORIGIN).replica_restart(former);
    origin.until("the former leader leads its partition again", |origin| {
        origin.world.primary(ORIGIN, home) == Some(former)
    });

    origin.go_to(home);
    let status = origin.store(CONSUMER, 0, AckLevel::Quorum, ANSWER_STEPS);

    assert_eq!(status, Some(0));
    let held: BTreeSet<usize> = origin
        .partitions_stored_by(former, &consumer(CONSUMER))
        .into_iter()
        .collect();
    assert_eq!(
        held,
        BTreeSet::from([moved.partition_id(), home.partition_id()])
    );
}

#[test]
fn given_two_concurrent_new_consumers_for_the_last_slot_when_storing_should_refuse_one_without_local_commit()
 {
    let mut origin = Positions::new(2, FAST);
    let mut almost_full = full_table(at(0, 3));
    let last_id = u32::try_from(GEO_POSITIONS_PER_KIND_MAX - 1).expect("fits u32");
    let _: Option<GeoPosition> = almost_full.remove(&consumer(last_id));
    origin.publish(&almost_full);
    origin.until("the origin adopts 4095 consumers", |origin| {
        origin.holders() == GEO_POSITIONS_PER_KIND_MAX - 1
    });

    let first_client = SimClient::new(CLIENT_ID + 1);
    let second_client = SimClient::new(CLIENT_ID + 2);
    for client in [&first_client, &second_client] {
        origin.world.shell_login(ORIGIN, client);
        origin.world.sim(ORIGIN).discover_partition_contexts(client);
    }
    let first_id = CONSUMER;
    let second_id = CONSUMER + 1;
    let first_req = first_client.store_consumer_offset(
        origin.namespace,
        KIND_CONSUMER,
        first_id,
        10,
        AckLevel::Quorum,
    );
    let second_req = second_client.store_consumer_offset(
        origin.namespace,
        KIND_CONSUMER,
        second_id,
        20,
        AckLevel::Quorum,
    );
    let first_num = first_req.header().request;
    let second_num = second_req.header().request;
    origin.world.sim_mut(ORIGIN).submit_request(
        first_client.client_id(),
        0,
        first_req.into_generic(),
    );
    origin.world.sim_mut(ORIGIN).submit_request(
        second_client.client_id(),
        0,
        second_req.into_generic(),
    );

    let (mut first_status, mut second_status) = (None, None);
    for _ in 0..ANSWER_STEPS {
        for reply in &origin.world.step()[ORIGIN] {
            let header = reply.header();
            if header.client == first_client.client_id() && header.request == first_num {
                first_status = Some(header.status);
            } else if header.client == second_client.client_id() && header.request == second_num {
                second_status = Some(header.status);
            }
        }
        if first_status.is_some() && second_status.is_some() {
            break;
        }
    }

    let winner_and_loser = match (first_status, second_status) {
        (Some(0), Some(code)) if code == IggyError::TooManyConsumerOffsets.as_code() => {
            (first_id, second_id)
        }
        (Some(code), Some(0)) if code == IggyError::TooManyConsumerOffsets.as_code() => {
            (second_id, first_id)
        }
        other => panic!("expected one 0 and one 3024, got {other:?}"),
    };
    let (winner, loser) = winner_and_loser;
    assert!(
        origin.stored(&consumer(winner)).is_some(),
        "the admitted consumer's position must reach the bucket"
    );
    assert_eq!(
        origin.offset_of(PollingConsumer::Consumer(
            usize::try_from(loser).expect("fits usize"),
            0
        )),
        None,
        "the refused consumer must not have committed locally"
    );
}

#[test]
fn given_a_peer_reset_when_storing_before_bind_should_defer_until_bound_and_publish_the_stored_offset()
 {
    let mut origin = Positions::new(
        2,
        PositionsPace {
            publish_interval: Duration::from_secs(5),
            ..FAST
        },
    );
    origin.publish(&Published::from([(consumer(CONSUMER), at(1, 5))]));
    origin.until("the origin adopts the peer reset", |origin| {
        origin.position(&consumer(CONSUMER)) == Some(at(1, 5))
    });

    // First store while unbound is deferred so the first bind does not
    // acknowledge 80 while publishing 5.
    let first = origin.store(CONSUMER, 80, AckLevel::Quorum, DEFINITE_STEPS);
    assert_eq!(first, Some(IggyError::TransientNotAccepted.as_code()));

    // Wait for the triggered bind, then retry the store.
    origin.steps(50);
    let retried = origin.store(CONSUMER, 80, AckLevel::Quorum, ANSWER_STEPS);
    assert_eq!(retried, Some(0));
    assert_eq!(origin.stored(&consumer(CONSUMER)), Some(at(1, 80)));
}

#[test]
fn given_a_restarted_crowded_partition_without_peer_views_when_an_unknown_consumer_stores_should_wait_for_peer_views()
 {
    let mut origin = Positions::new(
        2,
        PositionsPace {
            resume_timeout: Duration::from_secs(5),
            ..FAST
        },
    );
    origin.publish(&full_table(at(0, 3)));
    origin.until("the origin adopts the live consumers", |origin| {
        origin.holders() == GEO_POSITIONS_PER_KIND_MAX
    });
    origin.publish(&full_table(DELETED_OFFSET));
    origin.until("the origin drops consumer 0", |origin| {
        origin.holders() > GEO_POSITIONS_PER_KIND_MAX / 2 && origin.position(&consumer(0)).is_none()
    });

    // Make the peer bucket unreadable before restart so the restarted primary
    // has no complete peer view yet.
    let (path, _) = origin.object_key(PEER, PEER_NODE);
    origin.world.bucket(PEER).set_unreadable(Some(path));
    origin.restart();
    origin.world.shell_login(ORIGIN, &origin.client);

    // Store consumer 0 with NoAck so it commits locally without waiting for a
    // bucket reply, then advance within `resume_timeout` while peer views are
    // still missing.
    assert_eq!(origin.store(0, 5, AckLevel::NoAck, ANSWER_STEPS), Some(0));
    origin.steps(100);
    assert_eq!(
        origin.position(&consumer(0)),
        None,
        "an unknown holder in a crowded table must not fold at reset 0 before peer views arrive"
    );

    // Once the peer bucket becomes readable, peer views arrive and consumer 0
    // folds above the peer's remembered end.
    origin.world.bucket(PEER).set_unreadable(None);
    origin.until("consumer 0 folds at reset 1", |origin| {
        origin.position(&consumer(0)) == Some(at(1, 5))
    });
    assert_eq!(origin.offset_of(PollingConsumer::Consumer(0, 0)), Some(5));
}

#[test]
fn given_a_crowded_partition_with_an_unreachable_peer_when_resume_timeout_passes_should_fold_unknown_holder_and_count_timeout()
 {
    let mut origin = Positions::new(2, FAST);
    origin.publish(&full_table(at(0, 3)));
    origin.until("the origin adopts the live consumers", |origin| {
        origin.holders() == GEO_POSITIONS_PER_KIND_MAX
    });
    origin.publish(&full_table(DELETED_OFFSET));
    origin.until("the origin drops consumer 0", |origin| {
        origin.holders() > GEO_POSITIONS_PER_KIND_MAX / 2 && origin.position(&consumer(0)).is_none()
    });

    // Keep the peer bucket unreadable past `resume_timeout` (1 s) after restart.
    let (path, _) = origin.object_key(PEER, PEER_NODE);
    origin.world.bucket(PEER).set_unreadable(Some(path));
    origin.restart();
    origin.world.shell_login(ORIGIN, &origin.client);

    // A brand-new consumer waits while peer views are missing, then folds at
    // reset 0 once `positions_resume_timeout` expires.
    assert_eq!(
        origin.store(CONSUMER, 5, AckLevel::NoAck, ANSWER_STEPS),
        Some(0)
    );
    origin.steps(40);
    assert_eq!(origin.position(&consumer(CONSUMER)), None);

    origin.until("new consumer folds after resume timeout", |origin| {
        origin.position(&consumer(CONSUMER)) == Some(at(0, 5))
    });
    let timeouts = origin.world.sim(ORIGIN).replicas[0]
        .partition_shard(origin.namespace)
        .metrics()
        .positions_crowded_wait_timeouts();
    assert!(
        timeouts >= 1,
        "crowded wait timeout metric must count the expiry"
    );
}

#[test]
fn given_two_crowded_clusters_when_one_forgets_first_should_confirm_via_forgotten_records_and_keep_new_consumers_across_failover()
 {
    let mut origin = Positions::new(2, FAST);
    let log = origin.log();
    let shadow_ns = |positions: &Positions| -> Option<IggyNamespace> {
        let shard = &positions.world.sim(PEER).replicas[0].shards[0];
        shard.plane.metadata().mux_stm.streams().read(|inner| {
            local_logs(inner, ORIGINS[PEER])
                .into_iter()
                .find(|local| local.log == log)
                .and_then(|local| local.partitions.first().map(|(_, ns, _)| *ns))
        })
    };
    origin.until("peer adopts the shadow topic", |origin| {
        shadow_ns(origin).is_some()
    });
    let peer_ns = shadow_ns(&origin).expect("shadow namespace");
    let peer_holders = |positions: &Positions| -> usize {
        positions.world.sim(PEER).replicas[0]
            .partition_shard(peer_ns)
            .plane
            .partitions()
            .get_by_ns(&peer_ns)
            .and_then(|partition| Some(partition.geo_positions()?.entries().len()))
            .unwrap_or_default()
    };
    let peer_position = |positions: &Positions, holder: &PositionHolder| -> Option<GeoPosition> {
        positions.world.sim(PEER).replicas[0]
            .partition_shard(peer_ns)
            .plane
            .partitions()
            .get_by_ns(&peer_ns)
            .and_then(|partition| partition.geo_positions()?.get(holder).map(|e| e.position))
    };

    // Seed both clusters with 4,096 live entries, then remove the helper object
    // so only the two live clusters publish and confirm each other.
    origin.publish(&full_table(at(0, 3)));
    origin.until("origin adopts all 4,096 live entries", |origin| {
        origin.holders() == GEO_POSITIONS_PER_KIND_MAX
    });
    origin.until("peer adopts all 4,096 live entries", |origin| {
        peer_holders(origin) == GEO_POSITIONS_PER_KIND_MAX
    });
    let (helper_path, _) = origin.object_key(PEER, PEER_NODE);
    origin.world.bucket(PEER).remove(&helper_path);
    origin.steps(100);

    // Cut origin from reading peer's bucket so origin cannot forget while peer
    // adopts the 80 deletes, confirms them against origin, and forgets first.
    let origin_cluster = ClusterId(u8::try_from(ORIGIN).expect("cluster id fits u8"));
    origin.world.bucket(PEER).set_cut(origin_cluster, true);
    for id in 0..80_u32 {
        assert_eq!(origin.delete(id), Some(0));
    }
    origin.until("peer forgets first down to crowded floor", |origin| {
        peer_holders(origin) == GEO_POSITIONS_CROWDED
    });
    let (peer_path, peer_key) = origin.object_key(PEER, 0);
    origin.until("peer publishes forgotten records in IGGYPOS3", |origin| {
        origin
            .world
            .bucket(PEER)
            .object(&peer_path)
            .and_then(|body| PositionsObject::decode_under(&peer_key, &body).ok())
            .is_some_and(|obj| {
                obj.partitions
                    .get(&0)
                    .is_some_and(|p| p.len() == GEO_POSITIONS_CROWDED)
                    && obj.forgotten.get(&0).is_some_and(|f| f.len() == 64)
            })
    });
    assert_eq!(
        origin.holders(),
        GEO_POSITIONS_PER_KIND_MAX,
        "origin has not forgotten yet while cut from peer's bucket"
    );

    // Heal the cut: origin reads peer's IGGYPOS3 object (whose active map no
    // longer contains the 64 dropped holders) and must confirm them through
    // peer's forgotten records instead of stranding them.
    origin.world.bucket(PEER).set_cut(origin_cluster, false);
    origin.until(
        "origin confirms via forgotten records and drops to crowded floor",
        |origin| origin.holders() == GEO_POSITIONS_CROWDED,
    );

    // Store 64 brand-new consumers on origin and verify every one succeeds
    // without 3024 and is adopted by peer for failover.
    for offset_idx in 0..64_u32 {
        let id = CONSUMER + offset_idx;
        let expected = u64::from(offset_idx) + 1;
        let status = origin.store(id, expected, AckLevel::Quorum, ANSWER_STEPS);
        assert_eq!(
            status,
            Some(0),
            "new consumer {id} must succeed without 3024"
        );
    }
    origin.until(
        "peer adopts all 64 new consumers after failover",
        |origin| {
            (0..64_u32).all(|offset_idx| {
                let id = CONSUMER + offset_idx;
                peer_position(origin, &consumer(id)) == Some(at(0, u64::from(offset_idx) + 1))
            })
        },
    );
}
