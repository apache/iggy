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

//! A peer that pulls a `geo_link` topic holds its retention with the offset
//! it stores under its link group. The primary that judges retention reads
//! the hold from its own copy, and metadata commits the truncation it asks
//! for without knowing which view asked. The request of a primary that the
//! backups deposed, or one in flight when the hold first appeared, can so
//! commit a truncation past the hold. A replica that applied the hold must
//! still keep what it holds when it enforces that truncation.
//!
//! The peer cluster is not modelled: its first store is a client store of
//! the external offset of its link group. The simulator runs neither the
//! segment cleaner nor the reconciler's trim, so the tests stage the
//! retention pass and the enforcement themselves.

use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use consensus::{MetadataHandle, PartitionsHandle, Status};
use iggy_binary_protocol::primitives::consumer::KIND_EXTERNAL_GROUP;
use iggy_binary_protocol::requests::topics::CreateTopicRequest;
use iggy_binary_protocol::{
    AckLevel, Command, HEADER_SIZE, Operation, RoutedRequestHeader, WireEncode, WireIdentifier,
    WireName,
};
use iggy_common::{
    Durability, GeoMode, IggyDuration, IggyError, IggyExpiry, IggyTimestamp, TopicCreateOptions,
    TopicType, link_group_name,
};
use message_bus::{AUTO_COMMIT_CLIENT_ID, MessageBus};
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::stream::GeoLinkHolder;
use partitions::{IggyPartition, LinkHoldCap};
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::link_holds::LinkHoldSettings;

use crate::Simulator;
use crate::client::SimClient;
use crate::metadata_read_frontier_tests::commit_write;
use crate::packet::{PacketSimulatorOptions, ProcessId};
use crate::partition_repair_driver_tests::step_until_true;
use crate::tests::submit_and_wait_for_reply;

const REPLICAS: u8 = 5;
const FACTOR: u32 = 3;
const CLIENT_ID: u128 = 1;
const STREAM: &str = "linked";
const TOPIC: &str = "orders";
/// Placed first, so that the linked topic lands on nodes that do not lead
/// the metadata plane.
const FILLER: &str = "filler";
const PEER: &str = "dc-b";
const MESSAGE_EXPIRY: Duration = Duration::from_secs(1);
const LINK_HOLD_MAX_AGE: Duration = Duration::from_hours(7 * 24);
const MESSAGES: u64 = 3;
const SETTLE_STEPS: u32 = 5_000;
/// Well past the idle heartbeat timeout of a partition group.
const ELECTION_STEPS: u32 = 5_000;
const TRANSIENT_RETRIES: usize = 64;
/// Enforcement passes before the primary's trim commits and every member
/// removes up to it.
const TRIM_PASSES: usize = 4;
const RETRY_STEPS: usize = 10;

struct LinkOrigin {
    sim: Simulator,
    client: SimClient,
    namespace: IggyNamespace,
    group_id: u32,
    /// The partition primary of the first view.
    primary: u8,
    /// The two other members.
    backups: [u8; 2],
}

#[test]
fn given_deposed_partition_primary_when_its_truncate_commits_after_view_change_should_keep_held_segment()
 {
    let mut origin = LinkOrigin::new(0x11CE_0001);
    origin.send_and_seal();
    let view = origin.view_of(origin.primary);
    let in_flight = ELECTION_STEPS + SETTLE_STEPS;

    // Cut off from its backups, the primary keeps judging retention until
    // its quorum lease runs out.
    origin.isolate_primary_from_backups();
    origin.retain_in_flight(in_flight);
    let elected = origin.elect_new_primary(view);
    origin.store_hold(elected, 0);
    assert_eq!(
        origin.watermark(),
        None,
        "the truncation must commit after the hold"
    );
    origin.await_watermark(MESSAGES - 1, in_flight + SETTLE_STEPS);

    origin.enforce_on_members();
    origin.assert_held_on(elected);

    let deposed = origin.primary;
    origin.reconnect_members();
    origin.await_hold_on(deposed, 0);
    origin.enforce_on_members();
    origin.elect(deposed);
    origin.assert_held_on(deposed);
}

#[test]
fn given_truncate_in_flight_when_peer_first_holds_after_view_change_should_keep_held_segment() {
    let mut origin = LinkOrigin::new(0x11CE_0002);
    origin.send_and_seal();
    let view = origin.view_of(origin.primary);
    let in_flight = ELECTION_STEPS + SETTLE_STEPS;

    origin.retain_in_flight(in_flight);

    origin.isolate_primary_from_backups();
    let elected = origin.elect_new_primary(view);
    origin.store_hold(elected, 0);
    assert_eq!(
        origin.watermark(),
        None,
        "the truncation must commit after the hold"
    );
    origin.await_watermark(MESSAGES - 1, in_flight + SETTLE_STEPS);

    origin.enforce_on_members();
    origin.assert_held_on(elected);
}

#[test]
fn given_hold_past_sealed_segment_when_truncation_commits_should_remove_it_on_every_member() {
    let mut origin = LinkOrigin::new(0x11CE_0003);
    origin.send_and_seal();
    origin.store_hold_on_members(MESSAGES - 1);
    origin.retain_on(origin.primary);
    origin.await_watermark(MESSAGES - 1, SETTLE_STEPS);

    // The first pass sends the primary's trim, a later one removes up to it.
    let members = origin.members();
    for _ in 0..TRIM_PASSES {
        origin.enforce_on_members();
        if members
            .iter()
            .all(|&member| segments(&origin.sim, member, origin.namespace)[0].0 == MESSAGES)
        {
            break;
        }
    }

    for member in members {
        assert_eq!(
            segments(&origin.sim, member, origin.namespace),
            [(MESSAGES, MESSAGES, false)],
            "member {member} removes the segment that {PEER} pulled"
        );
        assert_eq!(origin.link_trim_point(member), Some(MESSAGES - 1));
    }
}

#[test]
fn given_a_member_whose_metadata_lacks_the_link_group_when_it_enforces_an_earlier_truncation_should_keep_held_segment()
 {
    let mut origin = LinkOrigin::without_link_group(0x11CE_0004);
    origin.send_and_seal();
    origin.retain_on(origin.primary);
    origin.await_watermark(MESSAGES - 1, SETTLE_STEPS);
    let metadata_primary = origin.metadata_primary();
    let lagging = origin.backups[0];
    let namespace = origin.namespace;
    assert!(
        step_until_true(&mut origin.sim, SETTLE_STEPS, |sim| watermark(
            sim, lagging, namespace
        ) == Some(MESSAGES - 1)),
        "member {lagging} applies the truncation"
    );

    origin.set_metadata_links(lagging, metadata_primary, false);
    let create_group = origin
        .client
        .create_consumer_group(STREAM, TOPIC, &link_group_name(PEER));
    commit_write(&mut origin.sim, CLIENT_ID, metadata_primary, create_group);
    let primary = origin.primary;
    assert!(
        step_until_true(&mut origin.sim, SETTLE_STEPS, |sim| link_holders(
            sim, primary, namespace
        )
        .len()
            == 1),
        "the primary applies the link group"
    );
    origin.group_id = link_holders(&origin.sim, primary, namespace)[0].group_id;
    origin.store_hold_on_members(0);
    assert!(
        link_holders(&origin.sim, lagging, namespace).is_empty(),
        "member {lagging} applied the hold before the link group"
    );

    origin.enforce_on_members();

    origin.assert_held_on(primary);
    origin.assert_held_on(lagging);

    origin.set_metadata_links(lagging, metadata_primary, true);
    assert!(
        step_until_true(&mut origin.sim, ELECTION_STEPS, |sim| link_holders(
            sim, lagging, namespace
        )
        .len()
            == 1),
        "member {lagging} catches up with the link group"
    );
    origin.enforce_on_members();
    origin.assert_held_on(lagging);
}

#[test]
fn given_a_member_that_lacks_the_link_group_and_its_hold_when_it_enforces_an_earlier_truncation_should_keep_held_segment()
 {
    let mut origin = LinkOrigin::without_link_group(0x11CE_0005);
    origin.send_and_seal();
    origin.retain_on(origin.primary);
    origin.await_watermark(MESSAGES - 1, SETTLE_STEPS);
    let metadata_primary = origin.metadata_primary();
    let (primary, namespace) = (origin.primary, origin.namespace);
    let [lagging, current] = origin.backups;
    assert!(
        step_until_true(&mut origin.sim, SETTLE_STEPS, |sim| watermark(
            sim, lagging, namespace
        ) == Some(MESSAGES - 1)),
        "member {lagging} applies the truncation"
    );

    origin.set_member_links(&[lagging], false);
    origin.set_metadata_links(lagging, metadata_primary, false);
    let create_group = origin
        .client
        .create_consumer_group(STREAM, TOPIC, &link_group_name(PEER));
    commit_write(&mut origin.sim, CLIENT_ID, metadata_primary, create_group);
    assert!(
        step_until_true(&mut origin.sim, SETTLE_STEPS, |sim| link_holders(
            sim, primary, namespace
        )
        .len()
            == 1),
        "the primary applies the link group"
    );
    origin.group_id = link_holders(&origin.sim, primary, namespace)[0].group_id;
    origin.store_hold_on(&[primary, current], 0);
    assert_eq!(hold(&origin.sim, lagging, namespace, origin.group_id), None);
    assert!(
        link_holders(&origin.sim, lagging, namespace).is_empty(),
        "member {lagging} applied neither the hold nor the link group"
    );

    origin.enforce_on_members();

    origin.assert_held_on(primary);
    origin.assert_held_on(current);
    let kept = segments(&origin.sim, lagging, namespace);
    assert_eq!(
        kept.first(),
        Some(&(0, MESSAGES - 1, true)),
        "member {lagging} keeps the segment that the others hold: {kept:?}"
    );

    origin.reconnect_members();
    origin.set_metadata_links(lagging, metadata_primary, true);
    origin.await_hold_on(lagging, 0);
    origin.enforce_on_members();
    origin.elect(lagging);
    origin.assert_held_on(lagging);
}

impl LinkOrigin {
    /// A five-node origin cluster with one `geo_link` topic of one partition
    /// on three nodes, whose messages expire after a second, and the link
    /// group of [`PEER`] that holds it. Every node names the peer and caps
    /// its hold at the default age.
    fn new(seed: u64) -> Self {
        Self::build(seed, true)
    }

    /// [`Self::new`] before the peer created its link group.
    fn without_link_group(seed: u64) -> Self {
        Self::build(seed, false)
    }

    fn build(seed: u64, link_group: bool) -> Self {
        server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
            enabled: false,
            size: iggy_common::IggyByteSize::from(0u64),
            bucket_capacity: 1,
        });
        let mut sim = Simulator::with_shards_shell(
            usize::from(REPLICAS),
            1,
            std::iter::once(CLIENT_ID),
            PacketSimulatorOptions {
                node_count: REPLICAS,
                client_count: 1,
                seed,
                ..PacketSimulatorOptions::default()
            },
        );
        for replica in &sim.replicas {
            for shard in &replica.shards {
                shard.plane.metadata().set_geo_origin_configured(true);
                shard.set_link_hold_settings(LinkHoldSettings {
                    peers: vec![PEER.to_owned()],
                    cap: LinkHoldCap {
                        max_age: Some(IggyDuration::from(LINK_HOLD_MAX_AGE)),
                        max_bytes: None,
                    },
                });
            }
        }
        let client = SimClient::new(CLIENT_ID);
        sim.shell_login(&client);
        let created = create_link_topic(&mut sim, &client, link_group);
        let namespace = namespace_of(&sim, TOPIC);
        sim.init_partition(namespace_of(&sim, FILLER));
        sim.init_partition(namespace);
        let holders = link_holders(&sim, 0, namespace);
        assert_eq!(
            holders.len(),
            usize::from(link_group),
            "the link group of {PEER} holds the topic once it exists"
        );
        let group_id = holders.first().map_or(0, |holder| holder.group_id);

        sim.discover_partition_contexts(&client);
        for replica in 1..REPLICAS {
            let reply = submit_and_wait_for_reply(
                &mut sim,
                CLIENT_ID,
                replica,
                client.bind_session_request(created),
            );
            assert_eq!(reply.header().status, 0, "bind replica {replica}");
        }
        let (primary, _) = step_until_some(&mut sim, SETTLE_STEPS, |sim| {
            normal_primary(sim, namespace, None)
        })
        .expect("a member leads the partition");
        let members = sim.replicas[0].shards[0]
            .plane
            .metadata()
            .mux_stm
            .streams()
            .members_for_namespace(namespace)
            .flatten()
            .expect("a placed partition lists its members");
        let backups: Vec<u8> = members
            .nodes()
            .iter()
            .copied()
            .filter(|node| *node != primary)
            .collect();
        let backups: [u8; 2] = backups
            .try_into()
            .expect("three members: the primary and two backups");
        let origin = Self {
            sim,
            client,
            namespace,
            group_id,
            primary,
            backups,
        };
        assert_ne!(
            origin.metadata_primary(),
            primary,
            "the partition primary must not lead the metadata plane"
        );
        origin
    }

    /// Commit [`MESSAGES`] messages and seal the segment that holds them on
    /// every member, so retention has a sealed segment to remove.
    fn send_and_seal(&mut self) {
        for index in 0..MESSAGES {
            assert_eq!(self.send(&Bytes::from(format!("message {index}"))), 0);
        }
        self.roll_segment();
        let (members, namespace) = (self.members(), self.namespace);
        // The simulator's partitions keep committed batches in the journal
        // until something flushes them, which the roll then seals.
        for member in members {
            let shard =
                Rc::clone(self.sim.replicas[usize::from(member)].partition_shard(namespace));
            let timer = self.sim.executor.timer();
            self.sim.executor.spawn(async move {
                loop {
                    let sealed = {
                        let partitions = shard.plane.partitions();
                        let partition = partitions
                            .get_mut_by_ns(&namespace)
                            .expect("a member hosts the partition");
                        partition
                            .flush_committed_messages(partitions.config())
                            .await
                            .expect("the committed messages flush")
                            && partition.nth_oldest_sealed_end_offset(1) == Some(MESSAGES - 1)
                    };
                    if sealed {
                        break;
                    }
                    timer.sleep(Duration::from_millis(1)).await;
                }
            });
        }
        let sealed = step_until_true(&mut self.sim, SETTLE_STEPS, |sim| {
            members.iter().all(|&member| {
                segments(sim, member, namespace).first() == Some(&(0, MESSAGES - 1, true))
            })
        });
        assert!(
            sealed,
            "every member seals the sent messages: {:?}",
            members.map(|member| segments(&self.sim, member, namespace))
        );
    }

    fn send(&mut self, payload: &Bytes) -> u32 {
        let mut status = IggyError::TransientNotAccepted.as_code();
        for _ in 0..TRANSIENT_RETRIES {
            status = submit_and_wait_for_reply(
                &mut self.sim,
                CLIENT_ID,
                self.primary,
                self.client
                    .send_messages(self.namespace, std::slice::from_ref(payload)),
            )
            .header()
            .status;
            if status != IggyError::TransientNotAccepted.as_code() {
                break;
            }
            for _ in 0..RETRY_STEPS {
                self.sim.step();
            }
        }
        status
    }

    /// Commit a roll of the active segment through the primary, as the
    /// segment cleaner asks for once the newest message of a partition
    /// expires, and wait until every member committed it.
    fn roll_segment(&mut self) {
        let shard = self.sim.replicas[usize::from(self.primary)].partition_shard(self.namespace);
        let metadata_op = shard.plane.metadata().applied_frontier().get();
        let incarnation = shard
            .plane
            .partitions()
            .with_partition(&self.namespace, IggyPartition::created_revision)
            .expect("the primary hosts the partition");
        let request = Message::<RoutedRequestHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut RoutedRequestHeader| {
                *header = RoutedRequestHeader {
                    command: Command::Request,
                    operation: Operation::RollSegment,
                    size: u32::try_from(HEADER_SIZE).expect("the header fits"),
                    client: AUTO_COMMIT_CLIENT_ID,
                    session: 1,
                    request: metadata_op,
                    group: self.namespace.inner(),
                    partition_incarnation: incarnation,
                    minimum_metadata_op: metadata_op,
                    metadata_watermark: metadata_op,
                    ..Default::default()
                };
            },
        );
        let _ticket = shard
            .partition_submit(self.namespace, request)
            .expect("the primary accepts a roll");
        let (members, namespace) = (self.members(), self.namespace);
        let rolled = step_until_true(&mut self.sim, SETTLE_STEPS, |sim| {
            members.iter().all(|&member| {
                sim.replicas[usize::from(member)]
                    .partition_shard(namespace)
                    .plane
                    .partitions()
                    .with_partition(&namespace, |partition| {
                        partition
                            .applied_header(partition.consensus().commit_min())
                            .is_some_and(|header| {
                                header.operation == Operation::RollSegment
                                    && header.request == metadata_op
                            })
                    })
                    == Some(true)
            })
        });
        assert!(rolled, "every member commits the roll");
    }

    /// Cut the primary off from both backups, and leave its links to every
    /// other node, the leader of the metadata plane among them.
    fn isolate_primary_from_backups(&mut self) {
        for backup in self.backups {
            for (from, to) in [(self.primary, backup), (backup, self.primary)] {
                self.sim.network.set_link_filter(
                    ProcessId::Replica(from),
                    ProcessId::Replica(to),
                    false,
                );
            }
        }
    }

    /// Stage a retention pass on the primary and let it run, while the
    /// truncation it asks for spends `steps` more on its way to the leader
    /// of the metadata plane.
    fn retain_in_flight(&mut self, steps: u32) {
        let (from, to) = (
            ProcessId::Replica(self.primary),
            ProcessId::Replica(self.metadata_primary()),
        );
        *self.sim.network.link_extra_delay(from, to) = u64::from(steps);
        self.retain_on(self.primary);
        for _ in 0..RETRY_STEPS {
            self.sim.step();
        }
        *self.sim.network.link_extra_delay(from, to) = 0;
        assert_eq!(
            self.watermark(),
            None,
            "the truncation must still be in flight"
        );
    }

    fn set_metadata_links(&mut self, replica: u8, metadata_primary: u8, enabled: bool) {
        for (from, to) in [(replica, metadata_primary), (metadata_primary, replica)] {
            self.sim.network.set_link_filter(
                ProcessId::Replica(from),
                ProcessId::Replica(to),
                enabled,
            );
        }
    }

    /// Let every member reach every other one again.
    fn reconnect_members(&mut self) {
        self.set_member_links(&self.members(), true);
    }

    fn set_member_links(&mut self, members: &[u8], enabled: bool) {
        for &from in members {
            for to in self.members() {
                if from != to {
                    for (from, to) in [(from, to), (to, from)] {
                        self.sim.network.set_link_filter(
                            ProcessId::Replica(from),
                            ProcessId::Replica(to),
                            enabled,
                        );
                    }
                }
            }
        }
    }

    fn await_hold_on(&mut self, replica: u8, offset: u64) {
        let (namespace, group_id) = (self.namespace, self.group_id);
        assert!(
            step_until_true(&mut self.sim, ELECTION_STEPS, |sim| {
                hold(sim, replica, namespace, group_id) == Some(offset)
            }),
            "replica {replica} applies the hold at {offset}"
        );
    }

    /// Cut off whichever member leads until `replica` leads a normal view.
    fn elect(&mut self, replica: u8) {
        let namespace = self.namespace;
        for _ in 0..usize::from(REPLICAS) {
            let (leader, view) = step_until_some(&mut self.sim, ELECTION_STEPS, |sim| {
                newest_primary(sim, namespace)
            })
            .expect("a member leads the partition");
            if leader == replica {
                return;
            }
            self.reconnect_members();
            self.set_member_links(&[leader], false);
            step_until_some(&mut self.sim, ELECTION_STEPS, |sim| {
                normal_primary(sim, namespace, Some(leader)).filter(|(_, next)| *next > view)
            })
            .expect("the other members elect one of them");
        }
        panic!("replica {replica} never leads the partition");
    }

    /// Step until the backups elect one of them in a view past `view`.
    fn elect_new_primary(&mut self, view: u32) -> u8 {
        let (namespace, deposed) = (self.namespace, self.primary);
        let (elected, _) = step_until_some(&mut self.sim, ELECTION_STEPS, |sim| {
            normal_primary(sim, namespace, Some(deposed))
                .filter(|(_, elected_view)| *elected_view > view)
        })
        .expect("the backups elect a new primary");
        assert!(self.backups.contains(&elected));
        elected
    }

    /// Store `offset` under the link group of [`PEER`] through `primary`, as
    /// the peer does when it pulls, and wait for both backups to apply it.
    fn store_hold(&mut self, primary: u8, offset: u64) {
        let reply = submit_and_wait_for_reply(
            &mut self.sim,
            CLIENT_ID,
            primary,
            self.client.store_consumer_offset(
                self.namespace,
                KIND_EXTERNAL_GROUP,
                self.group_id,
                offset,
                AckLevel::Quorum,
            ),
        );
        assert_eq!(reply.header().status, 0, "the hold commits");
        let (backups, namespace, group_id) = (self.backups, self.namespace, self.group_id);
        assert!(
            step_until_true(&mut self.sim, SETTLE_STEPS, |sim| {
                backups
                    .iter()
                    .all(|&backup| hold(sim, backup, namespace, group_id) == Some(offset))
            }),
            "both members of the new view apply the hold"
        );
        assert_eq!(
            hold(&self.sim, self.primary, self.namespace, self.group_id),
            None
        );
    }

    /// Store `offset` under the link group of [`PEER`] through the primary
    /// and wait for every member to apply it.
    fn store_hold_on_members(&mut self, offset: u64) {
        self.store_hold_on(&self.members(), offset);
    }

    /// Store `offset` under the link group of [`PEER`] through the primary
    /// and wait for each of `members` to apply it.
    fn store_hold_on(&mut self, members: &[u8], offset: u64) {
        let reply = submit_and_wait_for_reply(
            &mut self.sim,
            CLIENT_ID,
            self.primary,
            self.client.store_consumer_offset(
                self.namespace,
                KIND_EXTERNAL_GROUP,
                self.group_id,
                offset,
                AckLevel::Quorum,
            ),
        );
        assert_eq!(reply.header().status, 0, "the hold commits");
        for &member in members {
            self.await_hold_on(member, offset);
        }
    }

    fn link_trim_point(&self, replica: u8) -> Option<u64> {
        self.sim.replicas[usize::from(replica)]
            .partition_shard(self.namespace)
            .plane
            .partitions()
            .with_partition(&self.namespace, IggyPartition::link_trim_point)
            .flatten()
    }

    /// Stage a retention pass on `replica` with the messages past their
    /// expiry, as the segment cleaner does on every tick.
    fn retain_on(&self, replica: u8) {
        let shard = self.sim.replicas[usize::from(replica)].partition_shard(self.namespace);
        let created_revision = shard
            .plane
            .partitions()
            .with_partition(&self.namespace, IggyPartition::created_revision)
            .expect("the replica hosts the partition");
        let expired = shard.bus.realtime_micros()
            + u64::try_from(MESSAGE_EXPIRY.as_micros()).expect("fits")
            + 1;
        shard.request_retain_partition(
            self.namespace,
            created_revision,
            IggyTimestamp::from(expired),
            IggyExpiry::ExpireDuration(IggyDuration::from(MESSAGE_EXPIRY)),
            None,
            self.watermark(),
        );
    }

    fn await_watermark(&mut self, up_to_offset: u64, steps: u32) {
        let namespace = self.namespace;
        assert!(
            step_until_true(&mut self.sim, steps, |sim| {
                sim.metadata_leader()
                    .is_some_and(|leader| watermark(sim, leader, namespace) == Some(up_to_offset))
            }),
            "metadata commits the truncation through {up_to_offset}"
        );
    }

    /// Enforce the committed truncation on every member, as the reconciler of
    /// each does, and let the removals run.
    fn enforce_on_members(&mut self) {
        let up_to_offset = self.watermark().expect("a committed truncation");
        for member in self.members() {
            let shard = self.sim.replicas[usize::from(member)].partition_shard(self.namespace);
            let created_revision = shard
                .plane
                .partitions()
                .with_partition(&self.namespace, IggyPartition::created_revision)
                .expect("the member hosts the partition");
            shard.request_truncate_partition(self.namespace, created_revision, up_to_offset);
        }
        for _ in 0..SETTLE_STEPS {
            self.sim.step();
        }
    }

    /// The simulator's partitions cannot read a flushed segment back, so
    /// the segment list stands in for a poll from offset 0.
    fn assert_held_on(&self, replica: u8) {
        assert_eq!(
            hold(&self.sim, replica, self.namespace, self.group_id),
            Some(0)
        );
        let kept = segments(&self.sim, replica, self.namespace);
        assert_eq!(
            kept.first(),
            Some(&(0, MESSAGES - 1, true)),
            "replica {replica} keeps the sealed segment that {PEER} holds: {kept:?}"
        );
    }

    fn members(&self) -> [u8; 3] {
        [self.primary, self.backups[0], self.backups[1]]
    }

    fn view_of(&self, replica: u8) -> u32 {
        self.sim
            .partition_consensus_state(usize::from(replica), self.namespace)
            .expect("a member hosts the partition")
            .view
    }

    fn metadata_primary(&self) -> u8 {
        self.sim
            .metadata_leader()
            .expect("a node leads the metadata plane")
    }

    fn watermark(&self) -> Option<u64> {
        watermark(&self.sim, self.metadata_primary(), self.namespace)
    }
}

/// Create the stream, the filler topic, the `geo_link` topic and, with
/// `link_group`, the link group of [`PEER`], and wait for every node to
/// apply them. Returns the op of the last.
fn create_link_topic(sim: &mut Simulator, client: &SimClient, link_group: bool) -> u64 {
    commit_write(sim, CLIENT_ID, 0, client.create_stream(STREAM));
    commit_write(
        sim,
        CLIENT_ID,
        0,
        client.create_topic_with_factor(STREAM, FILLER, 1, Some(FACTOR)),
    );
    let topic_created = commit_write(sim, CLIENT_ID, 0, link_topic_request(client));
    let created = if link_group {
        commit_write(
            sim,
            CLIENT_ID,
            0,
            client.create_consumer_group(STREAM, TOPIC, &link_group_name(PEER)),
        )
    } else {
        topic_created
    };
    assert!(
        step_until_true(sim, SETTLE_STEPS, |sim| (0..REPLICAS)
            .all(|replica| metadata_commit(sim, replica) >= created)),
        "every node applies the topic and its link group"
    );
    created
}

fn link_topic_request(client: &SimClient) -> Message<RoutedRequestHeader> {
    let request = CreateTopicRequest {
        stream_id: WireIdentifier::named(STREAM).expect("a valid stream name"),
        partitions_count: 1,
        name: WireName::new(TOPIC).expect("a valid topic name"),
        options: TopicCreateOptions {
            durability: Durability::Persisted,
            consumer_offset_durability: Durability::Persisted,
            replication_factor: Some(FACTOR),
            message_expiry: Some(IggyExpiry::ExpireDuration(IggyDuration::from(
                MESSAGE_EXPIRY,
            ))),
            topic_type: Some(TopicType::Geo),
            geo_mode: Some(GeoMode::GeoLink),
            ..TopicCreateOptions::default()
        }
        .to_wire()
        .expect("valid geo_link topic options"),
    };
    client.build_request(Operation::CreateTopic, &request.to_bytes())
}

/// The link groups that hold `namespace` in the metadata `replica` applied.
fn link_holders(sim: &Simulator, replica: u8, namespace: IggyNamespace) -> Vec<GeoLinkHolder> {
    sim.replicas[usize::from(replica)].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .geo_link_holders(namespace, &[PEER.to_owned()])
}

fn namespace_of(sim: &Simulator, topic: &str) -> IggyNamespace {
    sim.replicas[0].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .namespace_from_partition(
            &WireIdentifier::named(STREAM).expect("a valid stream name"),
            &WireIdentifier::named(topic).expect("a valid topic name"),
            0,
        )
        .expect("the topic has a partition")
}

fn metadata_commit(sim: &Simulator, replica: u8) -> u64 {
    sim.metadata_consensus(usize::from(replica))
        .expect("shard 0 owns metadata consensus")
        .commit_min()
}

/// The member of `namespace` that leads a normal view, other than `skip`,
/// and its view.
fn normal_primary(
    sim: &Simulator,
    namespace: IggyNamespace,
    skip: Option<u8>,
) -> Option<(u8, u32)> {
    (0..REPLICAS)
        .filter(|replica| Some(*replica) != skip)
        .find_map(|replica| {
            sim.partition_consensus_state(usize::from(replica), namespace)
                .filter(|state| state.is_primary && state.status == Status::Normal)
                .map(|state| (replica, state.view))
        })
}

/// The member of `namespace` that leads the newest normal view, and its
/// view. A member cut off can still lead an older one.
fn newest_primary(sim: &Simulator, namespace: IggyNamespace) -> Option<(u8, u32)> {
    (0..REPLICAS)
        .filter_map(|replica| {
            sim.partition_consensus_state(usize::from(replica), namespace)
                .filter(|state| state.is_primary && state.status == Status::Normal)
                .map(|state| (replica, state.view))
        })
        .max_by_key(|(_, view)| *view)
}

fn step_until_some<T>(
    sim: &mut Simulator,
    steps: u32,
    found: impl Fn(&Simulator) -> Option<T>,
) -> Option<T> {
    (0..steps).find_map(|_| {
        sim.step();
        found(sim)
    })
}

/// `(start_offset, end_offset, sealed)` of each segment of `replica`.
fn segments(sim: &Simulator, replica: u8, namespace: IggyNamespace) -> Vec<(u64, u64, bool)> {
    sim.replicas[usize::from(replica)]
        .partition_shard(namespace)
        .plane
        .partitions()
        .with_partition(&namespace, |partition| {
            partition
                .log
                .segments()
                .iter()
                .map(|segment| (segment.start_offset, segment.end_offset, segment.sealed))
                .collect()
        })
        .unwrap_or_default()
}

/// The offset `replica` applied for the external group `group_id`.
fn hold(sim: &Simulator, replica: u8, namespace: IggyNamespace, group_id: u32) -> Option<u64> {
    sim.replicas[usize::from(replica)]
        .partition_shard(namespace)
        .plane
        .partitions()
        .with_partition(&namespace, |partition| {
            partition.external_group_offset(group_id)
        })
        .flatten()
}

/// The truncation watermark that `replica` committed for `namespace`.
fn watermark(sim: &Simulator, replica: u8, namespace: IggyNamespace) -> Option<u64> {
    sim.replicas[usize::from(replica)].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .with_committed_partition(
            namespace,
            metadata::stm::stream::Partition::delete_watermark,
        )
        .flatten()
}
