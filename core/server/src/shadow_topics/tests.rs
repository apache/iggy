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

mod link;

use super::*;
use crate::dispatch::test_support::assert_shadow_topic_at_frame_limit;
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::requests::system::RetireGeoOriginRequest;
use iggy_object_store::TopicGeoMode;
use metadata::stm::StateHandler;

const PEER: &str = "dc-b";
const PEER_CLUSTER: u128 = 0x0b0b_0b0b_0b0b_0b0b_0b0b_0b0b_0b0b_0b0b;
const PEER_STREAM: u64 = 7;
const PEER_TOPIC: u64 = 3;
const PEER_TOPIC_SLOT: usize = 3;
const PEER_REVISION: u64 = 41;
const SHADOW_NAME: &str = "__shadow_dc-b_orders";
const GRACE: u64 = 60_000_000;
const NOW: u64 = 1_000_000_000;

fn key() -> TopicKey {
    TopicKey {
        stream_id: PEER_STREAM,
        topic_id: PEER_TOPIC,
        created_revision: PEER_REVISION,
    }
}

fn object(key: TopicKey, stream_name: &str, published_at: u64) -> TopicObject {
    TopicObject {
        key,
        origin: PEER.to_owned(),
        cluster_uid: PEER_CLUSTER,
        stream_name: stream_name.to_owned(),
        topic_name: format!("topic-{}", key.topic_id),
        partition_count: 2,
        compression: TopicCompression::Gzip,
        max_message_size: 1024,
        message_expiry: u64::MAX,
        max_topic_size: u64::MAX,
        geo_mode: TopicGeoMode::Geo,
        created_at: 1,
        published_at,
        state: TopicState::Live,
        tombstone_grace: 0,
        read_cache_size: None,
        read_ahead: None,
    }
}

fn view(objects: impl IntoIterator<Item = TopicObject>) -> BTreeMap<String, PeerView> {
    let mut tombstone_since = BTreeMap::new();
    let objects: BTreeMap<TopicKey, Seen> = objects
        .into_iter()
        .map(|object| {
            if !object.is_live() {
                let _: Option<u64> = tombstone_since
                    .insert(object.key, NOW.saturating_sub(micros(TOMBSTONE_CONFIRM)));
            }
            (
                object.key,
                Seen {
                    object: Some(object),
                    read_at: NOW,
                },
            )
        })
        .collect();
    let view = PeerView {
        predecessors: Vec::new(),
        restored_revision: None,
        reused: BTreeSet::new(),
        accepted_successor: None,
        share: Share::All,
        can_tier: false,
        tiered: BTreeSet::new(),
        cluster_uid: Some(PEER_CLUSTER),
        stale: false,
        complete: true,
        tombstone_since,
        missing_since: BTreeMap::new(),
        not_recovered: BTreeSet::new(),
        other_mode: BTreeSet::new(),
        objects,
    };
    BTreeMap::from([(PEER.to_owned(), view)])
}

fn source() -> ShadowStream {
    ShadowStream {
        origin: PEER.to_owned(),
        cluster_uid: PEER_CLUSTER,
        stream_id: PEER_STREAM,
    }
}

fn apply(inner: &mut StreamsInner, request: &ShadowTopicRequest) {
    let reply = request.apply(inner, IggyTimestamp::from(NOW));
    assert_eq!(reply.code, 0, "{request:?}");
}

/// Apply what `plan` proposes, giving an adoption or a growth the
/// assignments that the metadata primary would.
fn apply_plan<'a>(inner: &mut StreamsInner, peers: impl Into<Views<'a>>) {
    let mut proposal = plan(
        inner,
        peers,
        NOW,
        GRACE,
        Adoptions::Propose,
        &Growths::default(),
    )
    .proposal
    .expect("a proposal");
    let assignments = |count: u32, first_group: u64| -> Vec<CreatedPartitionAssignment> {
        (0..count)
            .map(|partition_id| CreatedPartitionAssignment {
                partition_id,
                consensus_group_id: first_group + u64::from(partition_id),
                initial_view: 0,
                members: Vec::new(),
            })
            .collect()
    };
    match &mut proposal {
        ShadowTopicRequest::AdoptTopic { create, .. } => {
            create.partitions = assignments(create.request.partitions_count, 100);
        }
        ShadowTopicRequest::AddPartitions { create, .. } => {
            create.partitions = assignments(create.request.partitions_count, 200);
        }
        ShadowTopicRequest::CreateStream { .. }
        | ShadowTopicRequest::RenameStream { .. }
        | ShadowTopicRequest::RemoveStream { .. }
        | ShadowTopicRequest::DetachTopic { .. }
        | ShadowTopicRequest::RemoveTopic { .. }
        | ShadowTopicRequest::RestoreStream { .. }
        | ShadowTopicRequest::RestoreTopic { .. }
        | ShadowTopicRequest::SetReadCache { .. }
        | ShadowTopicRequest::FollowSuccessor { .. }
        | ShadowTopicRequest::SetGeoMode { .. }
        | ShadowTopicRequest::StartTiering { .. }
        | ShadowTopicRequest::ProveTopics { .. }
        | ShadowTopicRequest::FinishRecovery { .. }
        | ShadowTopicRequest::RestorePartitions { .. }
        | ShadowTopicRequest::LegacyUnchecked(_) => {}
    }
    apply(inner, &proposal);
}

/// The committed state once the pass adopted the peer's topic.
fn adopted() -> (StreamsInner, u32) {
    adopted_from(object(key(), "orders", 10))
}

/// The committed state once the pass adopted the topic of `object`.
fn adopted_from(object: TopicObject) -> (StreamsInner, u32) {
    let mut inner = StreamsInner::new();
    let peers = view([object]);
    apply_plan(&mut inner, &peers);
    apply_plan(&mut inner, &peers);
    let stream_id = u32::try_from(inner.resolve_stream_id(&named(SHADOW_NAME)).unwrap()).unwrap();
    (inner, stream_id)
}

/// The peer's object of a topic whose messages live `expiry`
/// microseconds, in at most `bytes` bytes.
fn retained(expiry: u64, bytes: u64) -> TopicObject {
    TopicObject {
        message_expiry: expiry,
        max_topic_size: bytes,
        ..object(key(), "orders", 10)
    }
}

fn target(stream_id: u32) -> ShadowTopicTarget {
    ShadowTopicTarget {
        stream_id,
        source: source(),
        topic_id: u32::try_from(PEER_TOPIC).unwrap(),
        created_revision: PEER_REVISION,
    }
}

/// Commit the retirement of `origin` at `at`.
fn retire_origin(inner: &mut StreamsInner, origin: &str, at: u64) {
    let retire = RetireGeoOriginRequest {
        origin: WireName::new(origin).unwrap(),
    };
    assert_eq!(retire.apply(inner, IggyTimestamp::from(at)).code, 0);
}

fn named(name: &str) -> WireIdentifier {
    WireIdentifier::named(name).unwrap()
}

fn detach(inner: &mut StreamsInner, stream_id: u32, deleted_at: u64) {
    apply(
        inner,
        &ShadowTopicRequest::DetachTopic {
            target: ShadowTopicTarget {
                stream_id,
                source: source(),
                topic_id: u32::try_from(PEER_TOPIC).unwrap(),
                created_revision: PEER_REVISION,
            },
            deleted_at,
        },
    );
}

fn tombstone(deleted_at: u64) -> TopicObject {
    object(key(), "orders", 10).into_tombstone(deleted_at)
}

#[test]
fn given_a_live_object_of_a_new_stream_when_planning_should_create_its_shadow_stream() {
    let inner = StreamsInner::new();

    let plan = plan(
        &inner,
        &view([object(key(), "orders", 10)]),
        NOW,
        GRACE,
        Adoptions::Propose,
        &Growths::default(),
    );

    assert_eq!(
        plan.proposal,
        Some(ShadowTopicRequest::CreateStream {
            source: source(),
            name: WireName::new(SHADOW_NAME).unwrap(),
        })
    );
}

#[compio::test]
async fn given_a_one_kib_frame_when_adopting_should_fit_one_partition() {
    const TOPIC_NAME_LEN: usize = 103;
    let peers = view([TopicObject {
        topic_name: "t".repeat(TOPIC_NAME_LEN),
        ..counted(1)
    }]);
    let mut inner = StreamsInner::new();
    let propose = |inner: &StreamsInner| {
        plan(
            inner,
            &peers,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default(),
        )
        .proposal
        .unwrap()
    };
    let stream = propose(&inner);
    apply(&mut inner, &stream);
    Box::pin(assert_shadow_topic_at_frame_limit(stream, propose(&inner))).await;
}

#[test]
fn given_a_shadow_stream_when_planning_should_adopt_the_topic_with_the_peers_ids() {
    let (inner, stream_id) = adopted();

    let topic = &inner.items[stream_id as usize].topics[PEER_TOPIC_SLOT];
    assert_eq!(&*topic.name, "topic-3");
    assert_eq!(topic.partitions.len(), 2);
    assert_eq!(
        topic.resolved.compression_algorithm,
        CompressionAlgorithm::Gzip
    );
    assert_eq!(
        plan(
            &inner,
            &view([object(key(), "orders", 10)]),
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        None,
        "nothing more to do"
    );
}

#[test]
fn given_an_object_with_retention_when_adopting_should_keep_the_peers_retention() {
    let (inner, stream_id) = adopted_from(retained(3_600_000_000, 1 << 30));

    let shadow = inner.items[stream_id as usize].topics[PEER_TOPIC_SLOT]
        .shadow
        .unwrap();
    assert_eq!(
        shadow.retention,
        ShadowRetention {
            message_expiry: 3_600_000_000,
            max_topic_size: 1 << 30,
        }
    );
}

const MIB: u64 = 1024 * 1024;

/// The peer's object of a topic that sets `read_cache_size` to `size` and
/// `read_ahead` to `read_ahead`.
fn cached(size: Option<u64>, read_ahead: Option<u64>) -> TopicObject {
    TopicObject {
        read_cache_size: size,
        read_ahead,
        ..object(key(), "orders", 10)
    }
}

/// The proposal that gives the adopted topic `size` and `read_ahead`.
fn set_read_cache(
    stream_id: u32,
    size: Option<u64>,
    read_ahead: Option<u64>,
) -> ShadowTopicRequest {
    ShadowTopicRequest::SetReadCache {
        target: target(stream_id),
        read_cache: ShadowReadCache { size, read_ahead },
    }
}

#[test]
fn given_an_object_with_a_read_cache_when_adopting_should_give_the_shadow_topic_the_same() {
    let published = cached(Some(16 * MIB), Some(0));
    let (inner, stream_id) = adopted_from(published.clone());

    let topic = &inner.items[stream_id as usize].topics[PEER_TOPIC_SLOT];
    assert_eq!(
        topic.resolved.read_cache,
        iggy_common::TopicReadCache {
            size: Some(IggyByteSize::from(16 * MIB)),
            read_ahead: Some(IggyByteSize::from(0)),
        }
    );
    assert_eq!(
        plan(
            &inner,
            &view([published]),
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        None,
        "the shadow topic holds what the peer sets"
    );
}

#[test]
fn given_a_peer_that_changes_its_read_cache_when_planning_should_set_each_change_on_the_shadow_topic()
 {
    let (mut inner, stream_id) = adopted();
    let steps = [
        (Some(16 * MIB), None),
        (Some(16 * MIB), Some(MIB)),
        (Some(0), Some(MIB)),
        (None, Some(MIB)),
        (None, None),
    ];

    for (size, read_ahead) in steps {
        let peers = view([cached(size, read_ahead)]);
        assert_eq!(
            plan(
                &inner,
                &peers,
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            Some(set_read_cache(stream_id, size, read_ahead)),
            "{size:?}, {read_ahead:?}"
        );
        apply_plan(&mut inner, &peers);
        assert_eq!(
            plan(
                &inner,
                &peers,
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            None,
            "applied {size:?}, {read_ahead:?}"
        );
    }
}

#[test]
fn given_a_peer_that_is_not_followed_when_its_read_cache_changes_should_propose_nothing() {
    let (inner, stream_id) = adopted();
    let changed = cached(Some(16 * MIB), Some(MIB));

    let mut stale = view([changed.clone()]);
    let peer = stale.get_mut(PEER).unwrap();
    peer.stale = true;
    peer.complete = false;
    assert_eq!(
        plan(
            &inner,
            &stale,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        None,
        "stale"
    );

    let mut taken = view([changed.clone()]);
    taken.get_mut(PEER).unwrap().cluster_uid = Some(PEER_CLUSTER + 1);
    assert_eq!(
        plan(
            &inner,
            &taken,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        None,
        "an object of another cluster than the one that owns the store now"
    );

    let recreated = TopicObject {
        key: TopicKey {
            created_revision: PEER_REVISION + 5,
            ..key()
        },
        ..changed.clone()
    };
    assert_eq!(
        plan(
            &inner,
            &view([recreated]),
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        None,
        "another incarnation"
    );

    let (mut retired, _) = adopted();
    retire_origin(&mut retired, PEER, NOW);
    assert_eq!(
        plan(
            &retired,
            &view([changed.clone()]),
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        None,
        "a retired origin"
    );

    assert_eq!(
        plan(
            &inner,
            &view([changed]),
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        Some(set_read_cache(stream_id, Some(16 * MIB), Some(MIB))),
        "the same change from the followed peer"
    );
}

fn counted(partition_count: u32) -> TopicObject {
    TopicObject {
        partition_count,
        ..object(key(), "orders", 10)
    }
}

fn partition_ids(inner: &StreamsInner, stream_id: u32) -> Vec<usize> {
    inner.items[stream_id as usize].topics[PEER_TOPIC_SLOT]
        .partitions
        .iter()
        .map(|partition| partition.id)
        .collect()
}

#[test]
fn given_a_peer_that_adds_partitions_when_planning_should_add_them_with_the_next_ids() {
    let (mut inner, stream_id) = adopted();
    let peers = view([counted(4)]);

    let proposal = plan(
        &inner,
        &peers,
        NOW,
        GRACE,
        Adoptions::Propose,
        &Growths::default(),
    )
    .proposal;

    let Some(ShadowTopicRequest::AddPartitions {
        target: grown,
        partition_count,
        create,
    }) = proposal
    else {
        panic!("a growth: {proposal:?}");
    };
    assert_eq!(grown, target(stream_id));
    assert_eq!(partition_count, 4);
    assert_eq!(create.request.partitions_count, 2);
    apply_plan(&mut inner, &peers);
    assert_eq!(partition_ids(&inner, stream_id), vec![0, 1, 2, 3]);
    assert_eq!(
        plan(
            &inner,
            &peers,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        None,
        "the shadow topic holds the peer's count"
    );
}

#[test]
fn given_a_peer_with_fewer_partitions_when_planning_should_report_it_and_keep_them() {
    let (inner, stream_id) = adopted();

    let plan = plan(
        &inner,
        &view([counted(1)]),
        NOW,
        GRACE,
        Adoptions::Propose,
        &Growths::default(),
    );

    assert_eq!(plan.proposal, None);
    assert_eq!(
        plan.reports,
        vec![Report::Shrunk {
            origin: PEER.to_owned(),
            key: key(),
            published: 1,
            held: 2,
        }]
    );
    assert_eq!(partition_ids(&inner, stream_id), vec![0, 1]);
}

#[test]
fn given_a_peer_that_is_not_followed_when_it_adds_partitions_should_propose_nothing() {
    let (inner, _) = adopted();
    let grown = counted(4);

    let mut stale = view([grown.clone()]);
    let peer = stale.get_mut(PEER).unwrap();
    peer.stale = true;
    peer.complete = false;
    let mut taken = view([grown.clone()]);
    taken.get_mut(PEER).unwrap().cluster_uid = Some(PEER_CLUSTER + 1);
    let recreated = view([TopicObject {
        key: TopicKey {
            created_revision: PEER_REVISION + 5,
            ..key()
        },
        ..grown.clone()
    }]);
    let (mut retired, _) = adopted();
    retire_origin(&mut retired, PEER, NOW);
    let (mut detached, stream_id) = adopted();
    detach(&mut detached, stream_id, NOW);
    let tombstoned = view([grown.clone().into_tombstone(NOW)]);

    for (state, peers, case) in [
        (&inner, &stale, "stale"),
        (&inner, &taken, "an object of another cluster"),
        (&inner, &recreated, "another incarnation"),
        (&retired, &view([grown.clone()]), "a retired origin"),
        (&detached, &view([grown]), "a detached topic"),
        (&inner, &tombstoned, "a tombstone"),
    ] {
        assert!(
            !matches!(
                plan(
                    state,
                    peers,
                    NOW,
                    GRACE,
                    Adoptions::Propose,
                    &Growths::default()
                )
                .proposal,
                Some(ShadowTopicRequest::AddPartitions { .. })
            ),
            "{case}"
        );
    }
}

#[test]
fn given_a_growth_and_a_read_cache_change_when_planning_should_grow_first_unless_refused() {
    let (inner, stream_id) = adopted();
    let peers = view([TopicObject {
        partition_count: 3,
        ..cached(Some(16 * MIB), None)
    }]);
    let refused = Growths {
        refused: BTreeSet::from([(stream_id, u32::try_from(PEER_TOPIC).unwrap())]),
        ..Growths::default()
    };

    assert!(matches!(
        plan(
            &inner,
            &peers,
            NOW,
            GRACE,
            Adoptions::Skip,
            &Growths::default()
        )
        .proposal,
        Some(ShadowTopicRequest::AddPartitions { .. })
    ));
    assert_eq!(
        plan(&inner, &peers, NOW, GRACE, Adoptions::Propose, &refused).proposal,
        Some(set_read_cache(stream_id, Some(16 * MIB), None)),
        "a refused growth keeps no read cache change behind it"
    );
}

#[test]
fn given_a_refused_growth_when_planning_again_should_grow_the_next_shadow_topic() {
    let other_key = TopicKey {
        topic_id: PEER_TOPIC + 1,
        ..key()
    };
    let mut inner = adopted_from(object(key(), "orders", 10)).0;
    let peers = view([object(key(), "orders", 10), object(other_key, "orders", 10)]);
    apply_plan(&mut inner, &peers);
    let stream_id = u32::try_from(inner.resolve_stream_id(&named(SHADOW_NAME)).unwrap()).unwrap();
    let first = u32::try_from(PEER_TOPIC).unwrap();
    let grown = view([
        TopicObject {
            partition_count: 4,
            ..object(key(), "orders", 10)
        },
        TopicObject {
            partition_count: 3,
            ..object(other_key, "orders", 10)
        },
    ]);
    let refused = Growths {
        refused: BTreeSet::from([(stream_id, first)]),
        ..Growths::default()
    };

    let proposal = plan(&inner, &grown, NOW, GRACE, Adoptions::Propose, &refused).proposal;

    let Some(ShadowTopicRequest::AddPartitions {
        target,
        partition_count,
        ..
    }) = proposal
    else {
        panic!("a growth: {proposal:?}");
    };
    assert_eq!((target.topic_id, partition_count), (first + 1, 3));
}

#[test]
fn given_growths_an_earlier_pass_tried_when_planning_should_go_on_after_the_last_one() {
    let other_key = TopicKey {
        topic_id: PEER_TOPIC + 1,
        ..key()
    };
    let mut inner = adopted_from(object(key(), "orders", 10)).0;
    let peers = view([object(key(), "orders", 10), object(other_key, "orders", 10)]);
    apply_plan(&mut inner, &peers);
    let stream_id = u32::try_from(inner.resolve_stream_id(&named(SHADOW_NAME)).unwrap()).unwrap();
    let first = u32::try_from(PEER_TOPIC).unwrap();
    let grown = view([
        TopicObject {
            partition_count: 4,
            ..object(key(), "orders", 10)
        },
        TopicObject {
            partition_count: 3,
            ..object(other_key, "orders", 10)
        },
    ]);
    let grown_topic = |resume_after| {
        let growths = Growths {
            resume_after,
            ..Growths::default()
        };
        match plan(&inner, &grown, NOW, GRACE, Adoptions::Propose, &growths).proposal {
            Some(ShadowTopicRequest::AddPartitions { target, .. }) => target.topic_id,
            proposal => panic!("a growth: {proposal:?}"),
        }
    };

    assert_eq!(grown_topic(None), first);
    assert_eq!(grown_topic(Some((stream_id, first))), first + 1);
    assert_eq!(
        grown_topic(Some((stream_id, first + 1))),
        first,
        "past the last topic it starts over"
    );
}

#[test]
fn given_a_peer_far_ahead_when_adopting_and_growing_should_add_at_most_one_request_of_partitions_at_a_time()
 {
    let far = MAX_PARTITIONS_PER_REQUEST * 2 + 5;
    let ahead = TopicObject {
        partition_count: far,
        ..object(key(), "orders", 10)
    };
    let peers = view([ahead.clone()]);
    let (mut inner, stream_id) = adopted_from(ahead);
    assert_eq!(
        partition_ids(&inner, stream_id).len(),
        MAX_PARTITIONS_PER_REQUEST as usize,
        "the adoption holds one request of partitions"
    );

    let mut steps = Vec::new();
    loop {
        let proposal = plan(
            &inner,
            &peers,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default(),
        )
        .proposal;
        let Some(ShadowTopicRequest::AddPartitions {
            partition_count,
            create,
            ..
        }) = &proposal
        else {
            break;
        };
        steps.push((create.request.partitions_count, *partition_count));
        apply_plan(&mut inner, &peers);
    }

    assert_eq!(
        steps,
        vec![
            (MAX_PARTITIONS_PER_REQUEST, MAX_PARTITIONS_PER_REQUEST * 2),
            (5, far),
        ]
    );
    assert_eq!(partition_ids(&inner, stream_id).len(), far as usize);
}

#[test]
fn given_an_adoption_that_the_primary_refused_when_planning_again_should_propose_the_read_cache_change()
 {
    let (inner, stream_id) = adopted();
    let new_topic = object(
        TopicKey {
            topic_id: PEER_TOPIC + 1,
            ..key()
        },
        "orders",
        10,
    );
    let peers = view([cached(Some(16 * MIB), Some(MIB)), new_topic]);
    assert!(matches!(
        plan(
            &inner,
            &peers,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        Some(ShadowTopicRequest::AdoptTopic { .. })
    ));

    assert_eq!(
        plan(
            &inner,
            &peers,
            NOW,
            GRACE,
            Adoptions::Skip,
            &Growths::default()
        )
        .proposal,
        Some(set_read_cache(stream_id, Some(16 * MIB), Some(MIB)))
    );
}

#[test]
fn given_an_origin_that_recovered_when_its_successor_changes_the_read_cache_should_set_it_on_the_existing_shadow_topic()
 {
    const SUCCESSOR: u128 = PEER_CLUSTER + 1;
    let read_as_successor = |objects: Vec<TopicObject>| {
        let mut peers = view(objects.into_iter().map(|object| TopicObject {
            cluster_uid: SUCCESSOR,
            ..object
        }));
        peers.get_mut(PEER).unwrap().cluster_uid = Some(SUCCESSOR);
        peers
    };
    let (mut inner, stream_id) = adopted();

    let recovered = read_as_successor(vec![cached(Some(16 * MIB), Some(MIB))]);
    assert_eq!(
        plan(
            &inner,
            &recovered,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        Some(set_read_cache(stream_id, Some(16 * MIB), Some(MIB))),
        "the successor of the cluster that the shadow stream came from"
    );
    apply_plan(&mut inner, &recovered);
    assert_eq!(
        plan(
            &inner,
            &recovered,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        None
    );

    let other_stream = TopicKey {
        stream_id: PEER_STREAM + 1,
        ..key()
    };
    apply(
        &mut inner,
        &ShadowTopicRequest::CreateStream {
            source: ShadowStream {
                cluster_uid: SUCCESSOR,
                stream_id: other_stream.stream_id,
                ..source()
            },
            name: WireName::new("__shadow_dc-b_payments").unwrap(),
        },
    );
    let recorded_too = read_as_successor(vec![
        cached(Some(32 * MIB), None),
        object(other_stream, "payments", 10),
    ]);
    assert_eq!(
        plan(
            &inner,
            &recorded_too,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        None,
        "a cluster that metadata records too proves no succession"
    );
}

#[test]
fn given_a_retired_origin_when_planning_should_follow_nothing_of_it() {
    let mut inner = StreamsInner::new();
    retire_origin(&mut inner, PEER, NOW);

    let plan = plan(
        &inner,
        &view([object(key(), "orders", 10)]),
        NOW,
        GRACE,
        Adoptions::Propose,
        &Growths::default(),
    );

    assert_eq!(plan.proposal, None);
    assert_eq!(plan.reports, Vec::new());
}

#[test]
fn given_a_retired_origin_when_the_topics_expiry_passed_should_remove_the_topic() {
    let expiry = 60_000_000;
    let (mut early, stream_id) = adopted_from(retained(expiry, u64::MAX));
    let (mut late, _) = adopted_from(retained(expiry, u64::MAX));
    retire_origin(&mut early, PEER, NOW - expiry + 1);
    retire_origin(&mut late, PEER, NOW - expiry);
    let no_peers = BTreeMap::new();

    assert_eq!(
        plan(
            &early,
            &no_peers,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        None
    );
    assert_eq!(
        plan(
            &late,
            &no_peers,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        Some(ShadowTopicRequest::RemoveTopic {
            target: target(stream_id),
        })
    );
    assert!(holds_retired_shadow_streams(&late));
}

#[test]
fn given_a_retired_origin_with_a_topic_that_never_expires_should_keep_it() {
    let (mut inner, _) = adopted();
    retire_origin(&mut inner, PEER, 0);

    assert_eq!(
        plan(
            &inner,
            &BTreeMap::new(),
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        None
    );
}

#[test]
fn given_a_detached_topic_of_a_retired_origin_when_its_grace_ended_should_remove_it() {
    let (mut inner, stream_id) = adopted();
    detach(&mut inner, stream_id, NOW - GRACE);
    retire_origin(&mut inner, PEER, NOW);

    assert_eq!(
        plan(
            &inner,
            &BTreeMap::new(),
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        Some(ShadowTopicRequest::RemoveTopic {
            target: target(stream_id),
        })
    );
}

#[test]
fn given_an_empty_shadow_stream_of_a_retired_origin_when_planning_should_remove_it() {
    let mut inner = StreamsInner::new();
    apply_plan(&mut inner, &view([object(key(), "orders", 10)]));
    let stream_id = u32::try_from(inner.resolve_stream_id(&named(SHADOW_NAME)).unwrap()).unwrap();
    retire_origin(&mut inner, PEER, NOW);

    assert_eq!(
        plan(
            &inner,
            &BTreeMap::new(),
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        Some(ShadowTopicRequest::RemoveStream {
            stream_id,
            source: source(),
        })
    );
}

#[test]
fn given_a_tombstone_when_planning_should_detach_and_remove_after_the_grace() {
    let (mut inner, stream_id) = adopted();
    let deleted_at = NOW - 10;
    let peers = view([tombstone(deleted_at)]);

    assert!(matches!(
        plan(&inner, &peers, NOW, GRACE, Adoptions::Propose, &Growths::default()).proposal,
        Some(ShadowTopicRequest::DetachTopic { deleted_at: at, .. }) if at == deleted_at
    ));
    detach(&mut inner, stream_id, deleted_at);
    assert_eq!(
        plan(
            &inner,
            &peers,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        None,
        "within the grace"
    );
    assert!(matches!(
        plan(
            &inner,
            &peers,
            deleted_at + GRACE,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        Some(ShadowTopicRequest::RemoveTopic { .. })
    ));
}

#[test]
fn given_a_slow_tombstone_read_when_the_interval_passes_should_reread_even_after_a_recent_check() {
    let mut peers = view([tombstone(NOW)]);
    let peer = peers.get_mut(PEER).unwrap();
    let completed = NOW + micros(TOMBSTONE_CONFIRM) - 1;
    let _: Option<u64> = peer.tombstone_since.insert(key(), completed);
    let deadline = completed + micros(TOMBSTONE_CONFIRM);
    peer.objects.get_mut(&key()).unwrap().read_at = deadline - 1;
    assert!(!peer.due(&key(), deadline - 1));
    assert!(peer.due(&key(), deadline));
    peer.objects.get_mut(&key()).unwrap().read_at = deadline;
    assert!(!peer.due(&key(), deadline));
}

#[test]
fn given_a_first_tombstone_read_when_planning_before_second_read_should_not_detach_until_confirmed()
{
    let (inner, _) = adopted();
    let deleted_at = NOW - 10;
    let mut peers = view([tombstone(deleted_at)]);
    let peer = peers.get_mut(PEER).unwrap();
    let _: Option<u64> = peer.tombstone_since.insert(key(), NOW);
    peer.objects.get_mut(&key()).unwrap().read_at = NOW;

    assert_eq!(
        plan(
            &inner,
            &peers,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        None,
        "first tombstone read must not detach immediately"
    );

    let reread_early = NOW + micros(REREAD_INTERVAL);
    peers
        .get_mut(PEER)
        .unwrap()
        .objects
        .get_mut(&key())
        .unwrap()
        .read_at = reread_early;
    assert_eq!(
        plan(
            &inner,
            &peers,
            NOW + micros(TOMBSTONE_CONFIRM),
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        None,
        "wall time passing without a fresh read past TOMBSTONE_CONFIRM must not detach"
    );

    let confirmed_read = NOW + micros(TOMBSTONE_CONFIRM);
    peers
        .get_mut(PEER)
        .unwrap()
        .objects
        .get_mut(&key())
        .unwrap()
        .read_at = confirmed_read;
    assert!(matches!(
        plan(
            &inner,
            &peers,
            confirmed_read,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        Some(ShadowTopicRequest::DetachTopic { deleted_at: at, .. }) if at == deleted_at
    ));
}

#[test]
fn given_a_stale_peer_when_planning_should_remove_only_topics_past_their_grace() {
    let (mut inner, stream_id) = adopted();
    let mut peers = view([]);
    let peer = peers.get_mut(PEER).unwrap();
    peer.stale = true;
    peer.complete = false;

    assert_eq!(
        plan(
            &inner,
            &peers,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        None,
        "an object a failed listing lacks is not gone"
    );
    detach(&mut inner, stream_id, NOW - GRACE);
    assert!(matches!(
        plan(
            &inner,
            &peers,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        Some(ShadowTopicRequest::RemoveTopic { .. })
    ));
}

#[test]
fn given_listings_without_the_object_when_planning_should_remove_the_topic_once_confirmed() {
    let (inner, _) = adopted();
    let mut peers = view([]);
    let confirmed = NOW + micros(ABSENCE_CONFIRM);

    note_absences(&inner, &mut peers, NOW);
    assert_eq!(
        plan(
            &inner,
            &peers,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        None,
        "an empty root lists nothing until the peer reads as unverified"
    );
    note_absences(&inner, &mut peers, confirmed);
    assert!(matches!(
        plan(
            &inner,
            &peers,
            confirmed,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        Some(ShadowTopicRequest::RemoveTopic { .. })
    ));

    let mut back = view([object(key(), "orders", 10)]);
    back.get_mut(PEER).unwrap().missing_since = peers[PEER].missing_since.clone();
    note_absences(&inner, &mut back, confirmed);
    assert!(back[PEER].missing_since.is_empty(), "the object came back");
}

#[test]
fn given_a_detached_shadow_whose_object_is_gone_when_absence_confirms_should_remove_before_peer_grace()
 {
    let peer_grace = micros(Duration::from_hours(1));
    let (mut inner, stream_id) = adopted();
    detach(&mut inner, stream_id, NOW - 10);
    let mut peers = view([]);
    let confirmed = NOW + micros(ABSENCE_CONFIRM);
    assert!(confirmed < (NOW - 10) + peer_grace);

    note_absences(&inner, &mut peers, NOW);
    assert_eq!(
        plan(
            &inner,
            &peers,
            NOW,
            peer_grace,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        None,
        "before absence confirmation"
    );

    note_absences(&inner, &mut peers, confirmed);
    assert!(
        matches!(
            plan(
                &inner,
                &peers,
                confirmed,
                peer_grace,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            Some(ShadowTopicRequest::RemoveTopic { .. })
        ),
        "detached shadow whose origin purged its objects must be removed once absence confirms"
    );
}

#[test]
fn given_an_empty_shadow_stream_without_live_objects_when_planning_should_remove_it() {
    let mut inner = StreamsInner::new();
    apply(
        &mut inner,
        &ShadowTopicRequest::CreateStream {
            source: source(),
            name: WireName::new(SHADOW_NAME).unwrap(),
        },
    );

    assert!(matches!(
        plan(
            &inner,
            &view([]),
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        Some(ShadowTopicRequest::RemoveStream { .. })
    ));
}

#[test]
fn given_a_renamed_peer_stream_when_planning_should_rename_the_shadow_stream() {
    let (inner, stream_id) = adopted();

    let plan = plan(
        &inner,
        &view([object(key(), "billing", 20)]),
        NOW,
        GRACE,
        Adoptions::Propose,
        &Growths::default(),
    );

    assert_eq!(
        plan.proposal,
        Some(ShadowTopicRequest::RenameStream {
            stream_id,
            source: source(),
            name: WireName::new("__shadow_dc-b_billing").unwrap(),
        })
    );
}

#[test]
fn given_a_stream_that_holds_the_shadow_name_when_planning_should_report_it_and_adopt_nothing() {
    let mut inner = StreamsInner::new();
    apply(
        &mut inner,
        &ShadowTopicRequest::CreateStream {
            source: ShadowStream {
                origin: "dc-c".to_owned(),
                ..source()
            },
            name: WireName::new(SHADOW_NAME).unwrap(),
        },
    );

    let plan = plan(
        &inner,
        &view([object(key(), "orders", 10)]),
        NOW,
        GRACE,
        Adoptions::Propose,
        &Growths::default(),
    );

    assert_eq!(plan.proposal, None);
    assert_eq!(
        plan.reports,
        [Report::NameTaken {
            origin: PEER.to_owned(),
            name: SHADOW_NAME.to_owned(),
        }]
    );
}

#[test]
fn given_an_object_of_another_cluster_when_planning_should_report_it_and_adopt_nothing() {
    let inner = StreamsInner::new();
    let mut foreign = object(key(), "orders", 10);
    foreign.cluster_uid = PEER_CLUSTER + 1;

    let plan = plan(
        &inner,
        &view([foreign]),
        NOW,
        GRACE,
        Adoptions::Propose,
        &Growths::default(),
    );

    assert_eq!(plan.proposal, None);
    assert_eq!(
        plan.reports,
        [Report::Foreign {
            origin: PEER.to_owned(),
            key: key(),
        }]
    );
}

/// The peer's store read as `cluster_uid`, holding `objects`, each
/// published by that cluster.
fn read_as(
    cluster_uid: u128,
    objects: impl IntoIterator<Item = TopicObject>,
) -> BTreeMap<String, PeerView> {
    let mut peers = view(objects.into_iter().map(|object| TopicObject {
        cluster_uid,
        ..object
    }));
    peers.get_mut(PEER).unwrap().cluster_uid = Some(cluster_uid);
    peers
}

/// The shadow streams of a peer came from clusters that the node does
/// not read the peer as, and committed metadata records more than one
/// of them, so none is the predecessor of the store's owner. They get no
/// adoption, detach or removal, and the pass reports it once.
#[test]
fn given_shadow_streams_of_two_clusters_when_the_store_is_read_as_a_third_should_report_it_and_change_nothing()
 {
    let (mut inner, _) = adopted();
    apply(
        &mut inner,
        &ShadowTopicRequest::CreateStream {
            source: ShadowStream {
                cluster_uid: PEER_CLUSTER + 2,
                stream_id: PEER_STREAM + 1,
                ..source()
            },
            name: WireName::new("__shadow_dc-b_payments").unwrap(),
        },
    );
    let another_topic = TopicKey {
        topic_id: PEER_TOPIC + 1,
        ..key()
    };
    let peers = read_as(
        PEER_CLUSTER + 1,
        [tombstone(NOW - GRACE), object(another_topic, "orders", 20)],
    );

    let plan = plan(
        &inner,
        &peers,
        NOW,
        GRACE,
        Adoptions::Propose,
        &Growths::default(),
    );

    assert_eq!(plan.proposal, None);
    assert_eq!(
        plan.reports,
        [Report::OtherCluster {
            origin: PEER.to_owned(),
            cluster_uid: PEER_CLUSTER,
        }]
    );
}

/// A recovery of the cluster that the shadow streams came from gives
/// the peer's store a successor, which the node reads the peer as. The
/// shadow streams follow its objects: its tombstone detaches a topic,
/// and its new topic in a shadowed stream is adopted into that shadow
/// stream. Its stream without a shadow stream gets none.
#[test]
fn given_shadow_streams_of_the_only_recorded_cluster_when_the_store_is_read_as_its_successor_should_follow_its_objects()
 {
    const SUCCESSOR: u128 = PEER_CLUSTER + 1;
    let (inner, stream_id) = adopted();
    let deleted_at = NOW - 10;

    assert_eq!(
        plan(
            &inner,
            &read_as(SUCCESSOR, [tombstone(deleted_at)]),
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        Some(ShadowTopicRequest::DetachTopic {
            target: target(stream_id),
            deleted_at,
        })
    );

    let another_topic = TopicKey {
        topic_id: PEER_TOPIC + 1,
        created_revision: PEER_REVISION + 1,
        ..key()
    };
    let added = read_as(
        SUCCESSOR,
        [
            object(key(), "orders", 10),
            object(another_topic, "orders", 20),
        ],
    );
    let Some(ShadowTopicRequest::AdoptTopic { target: into, .. }) = plan(
        &inner,
        &added,
        NOW,
        GRACE,
        Adoptions::Propose,
        &Growths::default(),
    )
    .proposal
    else {
        panic!("the successor's new topic is adopted");
    };
    assert_eq!(
        into,
        ShadowTopicTarget {
            stream_id,
            source: source(),
            topic_id: u32::try_from(PEER_TOPIC + 1).unwrap(),
            created_revision: PEER_REVISION + 1,
        },
        "into the shadow stream of the cluster it succeeded"
    );

    let another_stream = TopicKey {
        stream_id: PEER_STREAM + 1,
        ..key()
    };
    let new_stream = read_as(
        SUCCESSOR,
        [
            object(key(), "orders", 10),
            object(another_stream, "payments", 20),
        ],
    );
    let plan = plan(
        &inner,
        &new_stream,
        NOW,
        GRACE,
        Adoptions::Propose,
        &Growths::default(),
    );
    assert_eq!(plan.proposal, None);
    assert_eq!(
        plan.reports,
        [Report::SuccessorStream {
            origin: PEER.to_owned(),
            stream_id: PEER_STREAM + 1,
        }]
    );
}

#[test]
fn given_a_new_incarnation_at_a_detached_topic_id_when_planning_should_wait_for_the_old_one() {
    let (mut inner, stream_id) = adopted();
    detach(&mut inner, stream_id, NOW - 10);
    let recreated = TopicKey {
        created_revision: PEER_REVISION + 5,
        ..key()
    };
    let peers = view([tombstone(NOW - 10), object(recreated, "orders", 30)]);

    assert_eq!(
        plan(
            &inner,
            &peers,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default()
        )
        .proposal,
        None
    );
    assert!(matches!(
        plan(&inner, &peers, NOW + GRACE, GRACE, Adoptions::Propose, &Growths::default()).proposal,
        Some(ShadowTopicRequest::RemoveTopic { target }) if target.created_revision == PEER_REVISION
    ));
}

/// The peer's topic places its batches, and a partition that does cannot
/// follow a peer's log. The shadow topic is a topic of this cluster that
/// is no geo topic, so its partitions take the log.
#[test]
fn given_the_shadow_of_a_topic_that_places_batches_when_deriving_its_runtime_options_should_place_none()
 {
    assert_eq!(object(key(), "orders", NOW).geo_mode, TopicGeoMode::Geo);
    let (inner, stream_id) = adopted();
    let topic = &inner.items[stream_id as usize].topics[PEER_TOPIC_SLOT];

    let runtime = topic.resolved.runtime;

    assert!(!runtime.places_batches);
    assert!(!runtime.geo_topic);
    assert!(!runtime.geo_link_shadow);
    assert!(!runtime.tiered_storage);
}

/// A linked shadow topic holds the copy of the peer's log that the link
/// appends to, so its partitions follow no log in the peer's store. They
/// tier their own only in a cluster that can.
#[test]
fn given_the_object_of_a_geo_link_topic_when_adopted_should_keep_a_log_of_its_own_and_follow_no_peer_log()
 {
    let (inner, stream_id) = adopted_from(TopicObject {
        geo_mode: TopicGeoMode::GeoLink,
        ..object(key(), "orders", 10)
    });
    let stream = &inner.items[stream_id as usize];
    let topic = &stream.topics[PEER_TOPIC_SLOT];

    assert_eq!(
        topic.shadow.map(|shadow| shadow.geo_mode),
        Some(GeoMode::GeoLink)
    );
    let runtime = topic.resolved.runtime;
    assert!(runtime.geo_link_shadow);
    assert!(!runtime.tiered_storage);
    assert!(!runtime.places_batches);
    assert!(!runtime.geo_topic);
    assert!(!runtime.geo_link_origin);
    assert_eq!(runtime.durability, iggy_common::Durability::Persisted);
    let namespace = IggyNamespace::new(stream_id as usize, PEER_TOPIC_SLOT, 1);
    assert_eq!(peer_log_of(stream, topic, namespace), None);
    assert!(!topic.skips_object_deletes());
}

#[test]
fn given_the_shadow_of_a_topic_in_each_mode_when_deriving_its_runtime_options_should_run_the_durability_the_mode_fixes()
 {
    let expected = iggy_common::Durability::Persisted;
    for geo_mode in [
        TopicGeoMode::Geo,
        TopicGeoMode::GeoTiered,
        TopicGeoMode::GeoLink,
    ] {
        let (inner, stream_id) = adopted_from(TopicObject {
            geo_mode,
            ..object(key(), "orders", 10)
        });
        let topic = &inner.items[stream_id as usize].topics[PEER_TOPIC_SLOT];

        let runtime = iggy_common::TopicRuntimeOptions::from_resource_options(&topic.options);

        assert_eq!(runtime.durability, expected, "{geo_mode:?}");
        assert_eq!(runtime.consumer_offset_durability, expected, "{geo_mode:?}");
    }
}

#[test]
fn given_a_shadow_partition_when_naming_its_peer_log_should_use_the_peers_incarnation() {
    let (inner, stream_id) = adopted();
    let stream = &inner.items[stream_id as usize];
    let topic = &stream.topics[PEER_TOPIC_SLOT];
    let namespace = IggyNamespace::new(stream_id as usize, PEER_TOPIC_SLOT, 1);

    assert_eq!(
        peer_log_of(stream, topic, namespace),
        Some((
            PEER.to_owned(),
            ObjectPrefix {
                stream_id: PEER_STREAM,
                topic_id: PEER_TOPIC,
                partition_id: 1,
                created_revision: PEER_REVISION,
            },
        ))
    );
}

/// The peer switches its topic between `geo` and `geo_tiered`. The pass
/// proposes the switch, after which `GetTopic` on the shadow topic reports
/// the peer's mode, and a link mode in the object proposes nothing.
#[test]
fn given_a_peer_that_switches_its_mode_when_planning_should_make_the_shadow_topic_follow() {
    let (mut inner, stream_id) = adopted();
    let planned = |inner: &StreamsInner, peers: &BTreeMap<String, PeerView>| {
        plan(
            inner,
            peers,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default(),
        )
        .proposal
    };

    for (published, geo_mode) in [
        (TopicGeoMode::GeoTiered, GeoMode::GeoTiered),
        (TopicGeoMode::Geo, GeoMode::Geo),
    ] {
        let peers = view([TopicObject {
            geo_mode: published,
            ..object(key(), "orders", 10)
        }]);
        assert_eq!(
            planned(&inner, &peers),
            Some(ShadowTopicRequest::SetGeoMode {
                target: target(stream_id),
                geo_mode,
            }),
            "{published:?}"
        );
        apply_plan(&mut inner, &peers);
        let topic = &inner.items[stream_id as usize].topics[PEER_TOPIC_SLOT];
        assert_eq!(topic.shadow.map(|shadow| shadow.geo_mode), Some(geo_mode));
        assert_eq!(planned(&inner, &peers), None, "applied {published:?}");
    }
    let linked = view([TopicObject {
        geo_mode: TopicGeoMode::GeoLink,
        ..object(key(), "orders", 10)
    }]);
    assert_eq!(planned(&inner, &linked), None);
}

#[test]
fn given_an_apply_gap_in_the_view_this_node_leads_when_passing_should_pause_and_keep_what_it_read()
{
    let leads = |caught_up, settled, claimed| Leadership {
        caught_up,
        settled,
        claimed,
        view: Some(4),
    };

    assert_eq!(leads(false, true, false).gate(Some(4)), Gate::Pause);
    assert_eq!(leads(true, true, false).gate(Some(4)), Gate::Run);
    assert_eq!(leads(true, true, false).gate(Some(3)), Gate::Restart);
    assert_eq!(leads(false, true, false).gate(Some(3)), Gate::Stop);
    assert_eq!(leads(false, true, false).gate(None), Gate::Stop);
    assert_eq!(leads(false, false, false).gate(Some(4)), Gate::Stop);
    assert_eq!(leads(true, true, true).gate(Some(4)), Gate::Stop);
}

#[test]
fn given_a_detached_linked_shadow_when_store_confirms_absence_before_grace_should_not_remove_early()
{
    let (mut inner, stream_id) = adopted_from(TopicObject {
        geo_mode: TopicGeoMode::GeoLink,
        ..object(key(), "orders", 10)
    });
    detach(&mut inner, stream_id, NOW - 10);

    let mut peers = view([]);
    let peer = peers.get_mut(PEER).expect("peer view");
    peer.complete = true;
    let _: Option<u64> = peer
        .missing_since
        .insert(key(), NOW - micros(ABSENCE_CONFIRM));

    assert_eq!(
        plan(
            &inner,
            &peers,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default(),
        )
        .proposal,
        None,
        "store absence must not remove a detached geo_link shadow before its local grace expires"
    );
    assert!(matches!(
        plan(
            &inner,
            &peers,
            NOW + GRACE,
            GRACE,
            Adoptions::Propose,
            &Growths::default(),
        )
        .proposal,
        Some(ShadowTopicRequest::RemoveTopic { target }) if target.created_revision == PEER_REVISION
    ));
}
