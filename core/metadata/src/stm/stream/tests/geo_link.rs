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

//! The retention of the topics a link connects: the shadow keeps what the
//! peer's topic keeps, and the peers' positions hold the origin's topic.

use super::*;
use crate::stm::result::CreateConsumerGroupResult;
use crate::stm::shadow::{ShadowStream, ShadowTopicRequest, ShadowTopicTarget, shadow_stream_name};
use crate::stm::stream::{GeoLinkHolder, LinkedShadowSource};
use iggy_binary_protocol::requests::consumer_groups::{
    CreateConsumerGroupRequest, CreateLinkGroupRequest,
};
use iggy_binary_protocol::requests::system::RetireGeoOriginRequest;
use iggy_common::{TopicCreateOptions, TopicType, link_group_name};

const PEER: &str = "dc-b";
const PEER_TOPIC: u32 = 3;

/// A day and a gigabyte.
const PEER_RETENTION: ShadowRetention = ShadowRetention {
    message_expiry: 86_400_000_000,
    max_topic_size: 1 << 30,
};

fn assignments(count: u32) -> Vec<CreatedPartitionAssignment> {
    (0..count)
        .map(|partition_id| CreatedPartitionAssignment {
            partition_id,
            consensus_group_id: 100 + u64::from(partition_id),
            initial_view: 0,
            members: Vec::new(),
        })
        .collect()
}

fn apply_at<R: StateHandler<State = StreamsInner>>(
    inner: &mut StreamsInner,
    op: u64,
    request: &R,
) -> u32 {
    inner.apply_context.metadata_op = op;
    request.apply(inner, IggyTimestamp::now()).code
}

/// A shadow stream of `PEER` that holds its topic `PEER_TOPIC` in `mode`,
/// with two partitions. Returns the shadow stream's id.
fn adopted(inner: &mut StreamsInner, mode: GeoMode) -> u32 {
    let source = ShadowStream {
        origin: PEER.to_owned(),
        cluster_uid: 0x0b0b,
        stream_id: 7,
    };
    let name = shadow_stream_name(PEER, "orders").unwrap();
    let create = ShadowTopicRequest::CreateStream {
        source: source.clone(),
        name: WireName::new(&name).unwrap(),
    };
    assert_eq!(apply_at(inner, 1, &create), 0);
    let stream_id = u32::try_from(inner.index[name.as_str()]).unwrap();
    let adopt = ShadowTopicRequest::AdoptTopic {
        target: ShadowTopicTarget {
            stream_id,
            source,
            topic_id: PEER_TOPIC,
            created_revision: 41,
        },
        create: Box::new(CreateTopicWithAssignmentsRequest {
            request: CreateTopicRequest {
                stream_id: WireIdentifier::numeric(stream_id),
                partitions_count: 2,
                name: WireName::new("payments").unwrap(),
                options: TopicCreateOptions {
                    tiered_storage: mode.is_link().then_some(false),
                    ..TopicCreateOptions::default()
                }
                .to_wire()
                .unwrap(),
            },
            derived_options: WireOptions::empty(),
            partitions: assignments(2),
            initial_segments_count: 1,
        }),
        retention: PEER_RETENTION,
        geo_mode: mode,
        origin_tiers: false,
        published: false,
    };
    assert_eq!(apply_at(inner, 2, &adopt), 0);
    stream_id
}

fn retire_peer(inner: &mut StreamsInner) {
    let retire = RetireGeoOriginRequest {
        origin: WireName::new(PEER).unwrap(),
    };
    assert_eq!(apply_at(inner, 3, &retire), 0);
}

#[test]
fn given_a_linked_shadow_when_asking_for_its_retention_should_give_the_peers_limits() {
    let mut inner = StreamsInner::new();
    let stream_id = adopted(&mut inner, GeoMode::GeoLink) as usize;
    let streams = Streams::from(inner);

    let (message_expiry, max_topic_size, partitions, _) = streams
        .topic_retention_config(stream_id, PEER_TOPIC as usize)
        .unwrap();

    assert_eq!(
        message_expiry,
        IggyExpiry::ExpireDuration(Duration::from_hours(24).into())
    );
    assert_eq!(
        max_topic_size,
        MaxTopicSize::Custom(IggyByteSize::from(1_u64 << 30))
    );
    assert_eq!(partitions, 2);
    assert!(
        streams
            .topic_local_retention(stream_id, PEER_TOPIC as usize)
            .is_none(),
        "a linked shadow tiers its log only once told to"
    );
}

#[test]
fn given_a_shadow_that_reads_the_peers_store_when_asking_for_its_retention_should_give_its_own() {
    let mut inner = StreamsInner::new();
    let stream_id = adopted(&mut inner, GeoMode::Geo) as usize;
    let streams = Streams::from(inner);

    let (message_expiry, max_topic_size, _, _) = streams
        .topic_retention_config(stream_id, PEER_TOPIC as usize)
        .unwrap();

    assert_ne!(
        message_expiry,
        IggyExpiry::ExpireDuration(Duration::from_hours(24).into())
    );
    assert_ne!(
        max_topic_size,
        MaxTopicSize::Custom(IggyByteSize::from(1_u64 << 30))
    );
}

#[test]
fn given_a_retired_origin_when_asking_for_the_retention_of_its_shadows_should_leave_out_the_linked_one()
 {
    for (mode, retired) in [(GeoMode::Geo, true), (GeoMode::GeoLink, false)] {
        let mut inner = StreamsInner::new();
        let stream_id = adopted(&mut inner, mode) as usize;
        retire_peer(&mut inner);
        let streams = Streams::from(inner);
        let namespace = IggyNamespace::new(stream_id, PEER_TOPIC as usize, 0);

        assert_eq!(
            streams.retired_shadow_retention(namespace).is_some(),
            retired,
            "{mode}"
        );
    }
}

/// A stream with a `geo_link` topic of this cluster and one normal topic,
/// each with the consumer groups `groups`.
fn link_origin_topics(groups: &[&str]) -> StreamsInner {
    let mut inner = StreamsInner::new();
    create_stream(&mut inner, "orders");
    let geo_link = TopicCreateOptions {
        topic_type: Some(TopicType::Geo),
        geo_mode: Some(GeoMode::GeoLink),
        ..TopicCreateOptions::default()
    };
    for (name, options) in [
        ("linked", geo_link.to_wire().unwrap()),
        ("plain", WireOptions::empty()),
    ] {
        let create = CreateTopicWithAssignmentsRequest {
            request: CreateTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                partitions_count: 1,
                name: WireName::new(name).unwrap(),
                options,
            },
            derived_options: WireOptions::empty(),
            partitions: assignments(1),
            initial_segments_count: 1,
        };
        assert_eq!(apply_at(&mut inner, 2, &create), 0);
    }
    for topic in ["linked", "plain"] {
        for group in groups {
            let create = ReplicatedCreateConsumerGroupRequest {
                request: CreateConsumerGroupRequest {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::named(topic).unwrap(),
                    name: WireName::new(*group).unwrap(),
                },
                created_revision: None,
            };
            assert_eq!(apply_at(&mut inner, 3, &create), 0);
        }
    }
    inner
}

#[test]
fn given_the_groups_of_a_geo_link_topic_when_asking_what_holds_it_should_name_only_the_link_groups_of_configured_peers()
 {
    const GONE: &str = "dc-gone";
    let link_group = link_group_name(PEER);
    let gone_group = link_group_name(GONE);
    let inner = link_origin_topics(&["readers", &link_group, "link_dc-b", &gone_group]);
    let linked = inner.items[0]
        .topics
        .iter()
        .find(|(_, topic)| &*topic.name == "linked");
    let (linked_id, linked) = linked.unwrap();
    assert!(linked.resolved.runtime.geo_link_origin);
    let group_id = |name: &str| {
        linked
            .consumer_groups
            .values()
            .find(|group| *group.name == *name)
            .map(|group| u32::try_from(group.id).unwrap())
            .unwrap()
    };
    let holder = |name: &str, origin: &str| GeoLinkHolder {
        group_id: group_id(name),
        origin: origin.to_owned(),
    };
    let expected = holder(&link_group, PEER);
    let gone = holder(&gone_group, GONE);
    let plain_id = inner.items[0]
        .topics
        .iter()
        .find(|(_, topic)| &*topic.name == "plain")
        .unwrap()
        .0;
    let streams = Streams::from(inner);
    let namespace = IggyNamespace::new(0, linked_id, 0);
    let configured = [PEER.to_owned()];

    assert_eq!(
        streams.geo_link_holders(namespace, &configured),
        std::slice::from_ref(&expected)
    );
    assert_eq!(
        streams.geo_link_holders(namespace, &[PEER.to_owned(), GONE.to_owned()]),
        [expected, gone]
    );
    assert_eq!(
        streams.geo_link_holders(namespace, &[]),
        Vec::<GeoLinkHolder>::new(),
        "the group of a peer this node does not configure holds nothing"
    );
    assert_eq!(
        streams.geo_link_holders(IggyNamespace::new(0, plain_id, 0), &configured),
        Vec::<GeoLinkHolder>::new(),
        "a link group holds only a geo_link topic"
    );
    assert_eq!(
        streams.geo_link_holders(IggyNamespace::new(0, 99, 0), &configured),
        Vec::<GeoLinkHolder>::new()
    );
}

#[test]
fn given_shadow_partitions_when_asking_where_the_link_pulls_them_from_should_name_only_a_followed_linked_one()
 {
    let mut inner = StreamsInner::new();
    let stream_id = adopted(&mut inner, GeoMode::GeoLink) as usize;
    let namespace = IggyNamespace::new(stream_id, PEER_TOPIC as usize, 1);
    let streams = Streams::from(inner.clone());
    assert_eq!(
        streams.linked_shadow_source(namespace),
        Some(LinkedShadowSource {
            origin: PEER.to_owned(),
            cluster_uid: 0x0b0b,
            stream_id: 7,
            topic_id: PEER_TOPIC,
            incarnation: 41,
            tiers: false,
        })
    );
    assert_eq!(
        streams.linked_shadow_source(IggyNamespace::new(stream_id, PEER_TOPIC as usize, 2)),
        None,
        "no such partition"
    );

    let mut detached = inner.clone();
    let source = ShadowStream {
        origin: PEER.to_owned(),
        cluster_uid: 0x0b0b,
        stream_id: 7,
    };
    let detach = ShadowTopicRequest::DetachTopic {
        target: ShadowTopicTarget {
            stream_id: u32::try_from(stream_id).unwrap(),
            source,
            topic_id: PEER_TOPIC,
            created_revision: 41,
        },
        deleted_at: 1_000,
    };
    assert_eq!(apply_at(&mut detached, 3, &detach), 0);
    assert_eq!(
        Streams::from(detached).linked_shadow_source(namespace),
        None
    );

    retire_peer(&mut inner);
    assert_eq!(Streams::from(inner).linked_shadow_source(namespace), None);

    let mut followed = StreamsInner::new();
    let stream_id = adopted(&mut followed, GeoMode::Geo) as usize;
    assert_eq!(
        Streams::from(followed).linked_shadow_source(IggyNamespace::new(
            stream_id,
            PEER_TOPIC as usize,
            0
        )),
        None
    );
}

fn created_revisions(inner: &StreamsInner, stream_id: usize, topic_id: usize) -> Vec<u64> {
    inner.items[stream_id].topics[topic_id]
        .partitions
        .iter()
        .map(|partition| partition.created_revision)
        .collect()
}

#[test]
fn given_a_geo_link_topic_when_adding_partitions_should_keep_one_incarnation_and_its_link_holders()
{
    let link_group = link_group_name(PEER);
    let mut inner = link_origin_topics(&[&link_group]);
    let (topic_id, topic) = inner.items[0]
        .topics
        .iter()
        .find(|(_, topic)| &*topic.name == "linked")
        .unwrap();
    let incarnation = topic.partitions[0].created_revision;
    let grow = CreatePartitionsWithAssignmentsRequest {
        request: CreatePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(u32::try_from(topic_id).unwrap()),
            partitions_count: 2,
        },
        partitions: assignments(2)
            .into_iter()
            .map(|assignment| CreatedPartitionAssignment {
                consensus_group_id: assignment.consensus_group_id + 10,
                ..assignment
            })
            .collect(),
    };
    let revision = inner.revision;

    assert_eq!(apply_at(&mut inner, 4, &grow), 0);

    assert!(inner.revision > revision);
    assert_eq!(
        created_revisions(&inner, 0, topic_id),
        vec![incarnation; 3],
        "a peer fetches and positions every partition under one incarnation"
    );
    let holders = Streams::from(inner);
    let peers = [PEER.to_owned()];
    assert_eq!(
        holders.geo_link_holders(IggyNamespace::new(0, topic_id, 2), &peers),
        holders.geo_link_holders(IggyNamespace::new(0, topic_id, 0), &peers),
    );
    assert_eq!(
        holders
            .geo_link_holders(IggyNamespace::new(0, topic_id, 2), &peers)
            .len(),
        1
    );
}

#[test]
fn given_a_linked_shadow_when_its_peer_grows_should_pull_the_added_partitions_under_its_incarnation()
 {
    let mut inner = StreamsInner::new();
    let stream_id = adopted(&mut inner, GeoMode::GeoLink);
    let shadow_partition =
        inner.items[stream_id as usize].topics[PEER_TOPIC as usize].partitions[0].created_revision;
    let grow = ShadowTopicRequest::AddPartitions {
        target: ShadowTopicTarget {
            stream_id,
            source: ShadowStream {
                origin: PEER.to_owned(),
                cluster_uid: 0x0b0b,
                stream_id: 7,
            },
            topic_id: PEER_TOPIC,
            created_revision: 41,
        },
        partition_count: 4,
        create: Box::new(CreatePartitionsWithAssignmentsRequest {
            request: CreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(stream_id),
                topic_id: WireIdentifier::numeric(PEER_TOPIC),
                partitions_count: 2,
            },
            partitions: assignments(2)
                .into_iter()
                .map(|assignment| CreatedPartitionAssignment {
                    consensus_group_id: assignment.consensus_group_id + 10,
                    ..assignment
                })
                .collect(),
        }),
    };

    assert_eq!(apply_at(&mut inner, 3, &grow), 0);

    assert_eq!(
        created_revisions(&inner, stream_id as usize, PEER_TOPIC as usize),
        vec![shadow_partition; 4]
    );
    let streams = Streams::from(inner);
    for partition_id in 0..4 {
        let source = streams
            .linked_shadow_source(IggyNamespace::new(
                stream_id as usize,
                PEER_TOPIC as usize,
                partition_id,
            ))
            .expect("the link pulls every partition");
        assert_eq!(source.incarnation, 41, "partition {partition_id}");
    }
}

/// The id of the topic `name` of stream 0.
fn topic_named(inner: &StreamsInner, name: &str) -> usize {
    inner.items[0]
        .topics
        .iter()
        .find(|(_, topic)| &*topic.name == name)
        .unwrap()
        .0
}

fn group_names(inner: &StreamsInner, topic_id: usize) -> Vec<String> {
    inner.items[0].topics[topic_id]
        .consumer_groups
        .values()
        .map(|group| group.name.to_string())
        .collect()
}

/// The request of `PEER`'s link that creates its group on the topic
/// `topic_id` of the revision `created_revision`, as the origin's replicas
/// decode it from the link's bytes.
fn link_group_request(
    topic_id: usize,
    created_revision: u64,
) -> ReplicatedCreateConsumerGroupRequest {
    let request = CreateLinkGroupRequest {
        group: CreateConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(u32::try_from(topic_id).unwrap()),
            name: WireName::new(link_group_name(PEER)).unwrap(),
        },
        created_revision,
    };
    ReplicatedCreateConsumerGroupRequest::decode_from(&request.to_bytes()).unwrap()
}

#[test]
fn given_a_link_group_request_of_another_topic_revision_when_applied_should_refuse_it_and_create_no_group()
 {
    let mut inner = link_origin_topics(&[]);
    let linked = topic_named(&inner, "linked");
    let plain = topic_named(&inner, "plain");
    let incarnation = inner.items[0].topics[linked].partitions[0].created_revision;
    let plain_revision = inner.items[0].topics[plain].partitions[0].created_revision;
    let refused = u32::from(CreateConsumerGroupResult::HistoryUnavailable);

    assert_eq!(
        apply_at(&mut inner, 4, &link_group_request(linked, incarnation + 1)),
        refused,
        "a geo_link topic created again under the id has another incarnation"
    );
    assert_eq!(
        apply_at(&mut inner, 5, &link_group_request(plain, plain_revision)),
        refused,
        "a normal topic that took the id of a geo_link topic has no incarnation"
    );

    assert_eq!(group_names(&inner, linked), Vec::<String>::new());
    assert_eq!(group_names(&inner, plain), Vec::<String>::new());
    assert_eq!(inner.catalog_counts.consumer_groups, 0);
}

#[test]
fn given_a_link_group_request_of_the_topic_revision_when_applied_should_create_the_group() {
    let mut inner = link_origin_topics(&[]);
    let linked = topic_named(&inner, "linked");
    let incarnation = inner.items[0].topics[linked].partitions[0].created_revision;

    assert_eq!(
        apply_at(&mut inner, 4, &link_group_request(linked, incarnation)),
        0
    );

    assert_eq!(group_names(&inner, linked), vec![link_group_name(PEER)]);
}
