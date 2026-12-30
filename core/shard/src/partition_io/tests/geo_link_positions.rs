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

//! The positions that a linked shadow partition takes over the link: which
//! hand-outs it weighs for the wait of its group polls, and which positions
//! it adopts.

use super::segment_uploads::namespace;
use super::*;
use crate::PartitionRead;
use crate::geo_link_positions::LinkPositions;
use crate::geo_positions::{GeoPositionSettings, PeerPositions, PeerPositionsSource};
use iggy_common::{GeoMode, IggyError, LINK_GROUP_PREFIX};
use iggy_object_store::{GeoPosition, PositionHolder, PositionValue};
use metadata::stm::consumer_group::ConsumerGroup;
use metadata::stm::shadow::{RetiredOrigin, ShadowTopic};
use metadata::stm::stamped_slab::WITHOUT_OP;
use partitions::PollingConsumer;
use partitions::geo_positions::{ADOPT_GEO_POSITIONS, encode_adoptions};

const ORIGIN: &str = "dc-a";
const STORE_PEER: &str = "dc-s";
const GROUP: u32 = 5;
const LINK_GROUP: u32 = 6;
const PEER_STREAM_ID: u64 = 7;
const PEER_CREATED_REVISION: u64 = 41;
/// The revision of the partitions here, which an in-memory partition starts
/// at.
const LOCAL_CREATED_REVISION: u64 = 0;

/// How the linked shadow topic of the tests stands.
#[derive(Clone, Copy)]
struct Shadow {
    geo_mode: GeoMode,
    detached: bool,
    origin_retired: bool,
}

const LINKED: Shadow = Shadow {
    geo_mode: GeoMode::GeoLink,
    detached: false,
    origin_retired: false,
};

/// A shard whose partition [`namespace`] is the primary of a shadow
/// partition of [`ORIGIN`], on a node that dials [`ORIGIN`] and reads the
/// store of [`STORE_PEER`].
fn link_owner(shadow: Shadow) -> IoTestShard {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (mut owner, _sender) = test_owner(&bus, None);
    owner.plane.inner_mut().0 = shadow_metadata(shadow);
    {
        let partitions = owner.plane.partitions();
        let partition = partitions.get_mut_by_ns(&namespace()).unwrap();
        partition.register_builtin_state_machines().unwrap();
    }
    owner.set_geo_positions(Some(GeoPositionSettings {
        origin: "dc-b".to_owned(),
        peers: vec![STORE_PEER.to_owned()],
        publish_interval: Duration::from_secs(1),
        offset_upload_interval: None,
        resume_timeout: Duration::from_secs(3600),
        link_peers: vec![ORIGIN.to_owned()],
        link_positions: LinkPositions::default(),
    }));
    owner
}

fn shadow_metadata(
    shadow: Shadow,
) -> IggyMetadata<
    VsrConsensus<Rc<IggyMessageBus>>,
    PrepareJournal,
    (),
    IoTestMetadata,
    HeldSuperblock,
> {
    let mut stream = Stream::default();
    stream.shadow = Some(ShadowStream {
        origin: ORIGIN.to_owned(),
        cluster_uid: 7,
        stream_id: PEER_STREAM_ID,
    });
    let mut topic = Topic {
        shadow: Some(ShadowTopic {
            created_revision: PEER_CREATED_REVISION,
            deleted_at: shadow.detached.then_some(1_000_000),
            retention: ShadowRetention::default(),
            geo_mode: shadow.geo_mode,
            origin_tiers: false,
            published: false,
            proven_from: None,
            not_restored: false,
        }),
        ..Default::default()
    };
    for partition_id in 0..TEST_PARTITIONS {
        topic.partitions.push(Partition::new(
            partition_id,
            IggyNamespace::new(0, 0, partition_id).inner(),
            IggyTimestamp::default(),
            LOCAL_CREATED_REVISION,
            0,
        ));
    }
    for (group_id, name) in [
        (GROUP, "billing".to_owned()),
        (LINK_GROUP, format!("{LINK_GROUP_PREFIX}dc-c")),
    ] {
        topic.consumer_groups.insert(
            u64::from(group_id),
            Box::new(ConsumerGroup::new(
                u64::from(group_id),
                Arc::from(name.as_str()),
            )),
        );
    }
    stream.topics.insert(topic);
    let mut inner = StreamsInner::default();
    inner.items.insert(Arc::new(stream), WITHOUT_OP);
    if shadow.origin_retired {
        inner.retired_origins.insert(
            ORIGIN.to_owned(),
            RetiredOrigin {
                cluster_uids: vec![7],
                retired_at: 1,
            },
        );
    }
    let metadata = IoTestMetadata::new((Users::default(), (inner.into(), ())));
    IggyMetadata::new(None, None, None, None, metadata, None)
}

fn at(offset: u64) -> GeoPosition {
    GeoPosition {
        reset: 0,
        value: PositionValue::Offset(offset),
    }
}

/// The hand-out of `origin` for the partition [`namespace`], over the link
/// when `linked`.
fn hand_out(
    origin: &str,
    linked: bool,
    positions: &[(PositionHolder, GeoPosition)],
) -> PeerPositions {
    PeerPositions {
        origin: origin.to_owned(),
        partitions: vec![(
            namespace(),
            LOCAL_CREATED_REVISION,
            positions.iter().cloned().collect(),
        )],
        complete: true,
        source: if linked {
            PeerPositionsSource::PeerLink
        } else {
            PeerPositionsSource::PeerStore
        },
        ..PeerPositions::default()
    }
}

#[compio::test]
async fn given_a_linked_shadow_partition_when_only_the_store_peer_answered_should_wait_for_the_link_peer()
 {
    let owner = link_owner(LINKED);
    assert!(owner.geo_positions_resume_waiting(namespace()));

    owner
        .on_peer_positions_listed(hand_out(STORE_PEER, false, &[]))
        .await;

    assert!(
        owner.geo_positions_resume_waiting(namespace()),
        "a store gives no positions of a geo_link topic"
    );
    assert_eq!(
        owner.geo_missing_reader_refusal(namespace(), "billing"),
        Some(IggyError::TransientNotAccepted)
    );

    owner
        .on_peer_positions_listed(hand_out(ORIGIN, true, &[]))
        .await;

    assert!(!owner.geo_positions_resume_waiting(namespace()));
    assert_eq!(
        owner.geo_missing_reader_refusal(namespace(), "billing"),
        None
    );
}

#[compio::test]
async fn given_a_link_hand_out_that_leaves_the_partition_out_when_weighing_should_keep_waiting() {
    let owner = link_owner(LINKED);

    owner
        .on_peer_positions_listed(PeerPositions {
            origin: ORIGIN.to_owned(),
            complete: true,
            source: PeerPositionsSource::PeerLink,
            ..PeerPositions::default()
        })
        .await;

    assert!(
        owner.geo_positions_resume_waiting(namespace()),
        "a node of the peer that did not answer leaves the partition unweighed"
    );
}

#[compio::test]
async fn given_a_hand_out_that_misses_some_positions_of_the_peer_when_weighing_should_keep_waiting()
{
    let owner = link_owner(LINKED);

    owner
        .on_peer_positions_listed(PeerPositions {
            complete: false,
            ..hand_out(ORIGIN, true, &[])
        })
        .await;
    assert!(owner.geo_positions_resume_waiting(namespace()));

    owner
        .on_peer_positions_listed(hand_out(ORIGIN, true, &[]))
        .await;

    assert!(!owner.geo_positions_resume_waiting(namespace()));
}

#[compio::test]
async fn given_an_adoption_that_was_refused_when_its_reply_came_should_keep_waiting() {
    let owner = link_owner(LINKED);

    // The test shard has no row of the partition, so it refuses the write.
    owner
        .on_peer_positions_listed(hand_out(
            ORIGIN,
            true,
            &[(PositionHolder::Group("billing".to_owned()), at(12))],
        ))
        .await;
    let again = loop {
        match owner.inbox.try_recv() {
            Ok(ShardFrame::Lifecycle(LifecycleFrame::PeerPositionsListed(again))) => break again,
            Ok(_) => {}
            Err(_) => compio::time::sleep(Duration::from_millis(1)).await,
        }
    };
    assert!(owner.geo_positions_resume_waiting(namespace()));

    owner.on_peer_positions_listed(*again).await;

    assert!(
        owner.geo_positions_resume_waiting(namespace()),
        "the position that nobody took still wins"
    );
}

#[compio::test]
async fn given_an_adoption_in_flight_when_its_group_reads_should_wait_for_it() {
    let owner = link_owner(LINKED);
    owner
        .on_peer_positions_listed(hand_out(ORIGIN, true, &[]))
        .await;
    let refusal = |group| owner.geo_reader_refusal(namespace(), ConsumerKind::ConsumerGroup, group);
    assert_eq!(refusal(GROUP), None);

    let adoptions = encode_adoptions(&[(PositionHolder::Group("billing".to_owned()), at(12))]);
    let requests = owner
        .plane
        .partitions()
        .with_partition(&namespace(), |partition| {
            partition.geo_position_requests(ADOPT_GEO_POSITIONS, &adoptions, 1)
        })
        .unwrap()
        .unwrap();
    for request in requests {
        owner
            .plane
            .partitions()
            .on_request_with_reply(request, None)
            .await;
    }
    let in_flight = owner
        .plane
        .partitions()
        .with_partition(&namespace(), |partition| {
            partition.geo_adoptions_in_flight().len()
        });
    assert_eq!(in_flight, Some(1), "the adoption did not commit yet");

    assert_eq!(refusal(GROUP), Some(IggyError::TransientNotAccepted));
    assert_eq!(refusal(LINK_GROUP), None, "it moves no other group");
    let offset_read = PartitionRead::ConsumerOffset {
        consumer: PollingConsumer::ConsumerGroup(GROUP as usize, 0),
    };
    let other_read = PartitionRead::ConsumerOffset {
        consumer: PollingConsumer::ConsumerGroup(LINK_GROUP as usize, 0),
    };
    assert_eq!(
        owner.geo_read_refusal(namespace(), &offset_read),
        Some(IggyError::TransientNotAccepted)
    );
    assert_eq!(owner.geo_read_refusal(namespace(), &other_read), None);
}

#[compio::test]
async fn given_a_winning_position_over_the_link_when_handed_out_should_propose_its_adoption() {
    let owner = link_owner(LINKED);

    owner
        .on_peer_positions_listed(hand_out(
            ORIGIN,
            true,
            &[(PositionHolder::Group("billing".to_owned()), at(12))],
        ))
        .await;

    assert!(
        owner.geo_positions_resume_waiting(namespace()),
        "group polls wait for the adoption to commit"
    );
}

#[compio::test]
async fn given_only_groups_of_the_link_when_handed_out_should_adopt_nothing() {
    let owner = link_owner(LINKED);
    let name = format!("{LINK_GROUP_PREFIX}dc-c");

    owner
        .on_peer_positions_listed(hand_out(
            ORIGIN,
            true,
            &[
                (PositionHolder::Group(name.clone()), at(12)),
                (PositionHolder::ExternalGroup(name), at(12)),
            ],
        ))
        .await;

    assert!(
        !owner.geo_positions_resume_waiting(namespace()),
        "no adoption is in flight, so the weighed partition resumes"
    );
    let positions = owner
        .plane
        .partitions()
        .with_partition(&namespace(), |partition| {
            partition
                .geo_positions()
                .map(|positions| positions.entries().len())
        })
        .flatten();
    assert_eq!(positions, Some(0));
}

#[compio::test]
async fn given_a_detached_linked_shadow_when_a_group_reads_should_not_wait() {
    let owner = link_owner(Shadow {
        detached: true,
        ..LINKED
    });

    assert_eq!(
        owner.geo_reader_refusal(namespace(), ConsumerKind::ConsumerGroup, GROUP),
        None,
        "its origin deleted the topic, so no positions come for it"
    );

    owner
        .on_peer_positions_listed(hand_out(
            ORIGIN,
            true,
            &[(PositionHolder::Group("billing".to_owned()), at(12))],
        ))
        .await;

    assert_eq!(
        owner.geo_reader_refusal(namespace(), ConsumerKind::ConsumerGroup, GROUP),
        None,
        "nothing was adopted for the detached topic"
    );
}

#[compio::test]
async fn given_a_retired_origin_when_a_linked_shadow_partition_waits_should_wait_for_none() {
    let owner = link_owner(Shadow {
        origin_retired: true,
        ..LINKED
    });

    assert!(!owner.geo_positions_resume_waiting(namespace()));
}
