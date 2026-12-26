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

//! The plans of the shadow topics of a peer's `geo_link` topics, which its
//! link lists.

use super::*;
use crate::link_topics::LinkListing;
use shard::peer_links::{LinkUnusable, PeerLinks};

const OTHER_CLUSTER: u128 = 0x0c0c;
const RECREATED_REVISION: u64 = 60;

fn linked(key: TopicKey) -> TopicObject {
    TopicObject {
        geo_mode: TopicGeoMode::GeoLink,
        max_message_size: 0,
        ..object(key, "orders", NOW)
    }
}

fn recreated_key() -> TopicKey {
    TopicKey {
        created_revision: RECREATED_REVISION,
        ..key()
    }
}

/// What a listing over the peer's link found: `objects`, and the
/// incarnations it confirmed gone with when.
fn link_view(
    objects: impl IntoIterator<Item = TopicObject>,
    gone: &[(TopicKey, u64)],
    with_store: bool,
) -> BTreeMap<String, PeerView> {
    let view = PeerView {
        predecessors: Vec::new(),
        restored_revision: None,
        reused: BTreeSet::new(),
        accepted_successor: None,
        share: Share::Linked { with_store },
        can_tier: false,
        tiered: BTreeSet::new(),
        cluster_uid: Some(PEER_CLUSTER),
        stale: false,
        complete: true,
        tombstone_since: BTreeMap::new(),
        missing_since: gone.iter().copied().collect(),
        not_recovered: BTreeSet::new(),
        other_mode: BTreeSet::new(),
        objects: objects
            .into_iter()
            .map(|object| {
                (
                    object.key,
                    Seen {
                        object: Some(object),
                        read_at: NOW,
                    },
                )
            })
            .collect(),
    };
    BTreeMap::from([(PEER.to_owned(), view)])
}

/// The store view of a peer that also has a link.
fn store_view_beside_a_link(
    objects: impl IntoIterator<Item = TopicObject>,
) -> BTreeMap<String, PeerView> {
    let mut stores = view(objects);
    for view in stores.values_mut() {
        view.share = Share::Unlinked;
    }
    stores
}

fn proposal(
    inner: &StreamsInner,
    stores: &BTreeMap<String, PeerView>,
    links: &BTreeMap<String, PeerView>,
    now: u64,
) -> Option<ShadowTopicRequest> {
    plan(
        inner,
        Views { stores, links },
        now,
        GRACE,
        Adoptions::Propose,
        &Growths::default(),
    )
    .proposal
}

/// The committed state once the link adopted the peer's topic.
fn adopted_over_the_link() -> (StreamsInner, u32) {
    let mut inner = StreamsInner::new();
    let links = link_view([linked(key())], &[], false);
    let views = Views {
        stores: &NO_VIEWS,
        links: &links,
    };
    apply_plan(&mut inner, views);
    apply_plan(&mut inner, views);
    let stream_id = u32::try_from(inner.resolve_stream_id(&named(SHADOW_NAME)).unwrap()).unwrap();
    (inner, stream_id)
}

/// The committed state with the peer stream's shadow stream and no topic.
fn only_the_shadow_stream() -> (StreamsInner, u32) {
    let mut inner = StreamsInner::new();
    apply(
        &mut inner,
        &ShadowTopicRequest::CreateStream {
            source: source(),
            name: WireName::new(SHADOW_NAME).unwrap(),
        },
    );
    let stream_id = u32::try_from(inner.resolve_stream_id(&named(SHADOW_NAME)).unwrap()).unwrap();
    (inner, stream_id)
}

fn shadow_of(inner: &StreamsInner, stream_id: u32) -> Option<ShadowTopic> {
    inner.items[stream_id as usize]
        .topics
        .get(PEER_TOPIC_SLOT)
        .and_then(|topic| topic.shadow)
}

#[test]
fn given_a_listed_geo_link_topic_when_planning_should_adopt_it_as_a_linked_shadow_topic() {
    let (inner, stream_id) = adopted_over_the_link();

    let shadow = shadow_of(&inner, stream_id).expect("a shadow topic");
    assert!(shadow.is_linked());
    assert_eq!(shadow.created_revision, PEER_REVISION);
    assert_eq!(
        proposal(
            &inner,
            &NO_VIEWS,
            &link_view([linked(key())], &[], false),
            NOW
        ),
        None
    );
}

#[test]
fn given_a_listing_with_another_read_cache_when_planning_should_set_it_on_the_shadow_topic() {
    let (inner, stream_id) = adopted_over_the_link();
    let changed = TopicObject {
        read_cache_size: Some(16 << 20),
        ..linked(key())
    };

    assert_eq!(
        proposal(&inner, &NO_VIEWS, &link_view([changed], &[], false), NOW),
        Some(set_read_cache(stream_id, Some(16 << 20), None))
    );
}

#[test]
fn given_a_topic_that_a_listing_confirmed_gone_should_detach_it_and_remove_it_after_the_grace() {
    let (mut inner, stream_id) = adopted_over_the_link();
    let confirmed_at = NOW + 7;
    let links = link_view([], &[(key(), confirmed_at)], false);

    let detach = ShadowTopicRequest::DetachTopic {
        target: target(stream_id),
        deleted_at: confirmed_at,
    };
    assert_eq!(
        proposal(&inner, &NO_VIEWS, &links, NOW),
        Some(detach.clone())
    );
    apply(&mut inner, &detach);
    assert_eq!(
        proposal(&inner, &NO_VIEWS, &links, confirmed_at + GRACE - 1),
        None
    );
    assert_eq!(
        proposal(&inner, &NO_VIEWS, &links, confirmed_at + GRACE),
        Some(ShadowTopicRequest::RemoveTopic {
            target: target(stream_id),
        })
    );
}

#[test]
fn given_an_empty_shadow_stream_that_no_listing_shows_when_planning_should_remove_it() {
    let (inner, stream_id) = only_the_shadow_stream();

    assert_eq!(
        proposal(&inner, &NO_VIEWS, &link_view([], &[], false), NOW),
        Some(ShadowTopicRequest::RemoveStream {
            stream_id,
            source: source(),
        })
    );
}

#[test]
fn given_a_topic_created_again_when_planning_should_remove_the_old_incarnation_then_adopt_the_new()
{
    let (mut inner, stream_id) = adopted_over_the_link();
    let links = link_view([linked(recreated_key())], &[(key(), NOW)], false);

    let detach = proposal(&inner, &NO_VIEWS, &links, NOW).expect("a detach");
    assert!(matches!(detach, ShadowTopicRequest::DetachTopic { .. }));
    apply(&mut inner, &detach);
    assert_eq!(proposal(&inner, &NO_VIEWS, &links, NOW + 1), None);
    assert_eq!(
        proposal(&inner, &NO_VIEWS, &links, NOW + GRACE),
        Some(ShadowTopicRequest::RemoveTopic {
            target: target(stream_id),
        })
    );

    // Once the old incarnation is gone.
    let (mut inner, stream_id) = only_the_shadow_stream();
    apply_plan(
        &mut inner,
        Views {
            stores: &NO_VIEWS,
            links: &links,
        },
    );
    let shadow = shadow_of(&inner, stream_id).expect("the new incarnation");
    assert_eq!(shadow.created_revision, RECREATED_REVISION);
    assert!(shadow.is_linked());
}

#[test]
fn given_a_failed_listing_when_planning_should_remove_nothing() {
    let (inner, _) = adopted_over_the_link();
    let mut links = link_view([], &[], false);
    for view in links.values_mut() {
        view.stale = true;
        view.complete = false;
    }

    assert_eq!(proposal(&inner, &NO_VIEWS, &links, NOW + 100 * GRACE), None);
}

#[test]
fn given_a_peer_with_a_store_and_a_link_when_planning_should_take_geo_link_topics_from_the_link_alone()
 {
    let inner = StreamsInner::new();
    let stores = store_view_beside_a_link([linked(key())]);

    assert_eq!(
        proposal(&inner, &stores, &link_view([], &[], true), NOW),
        None
    );
    assert!(matches!(
        proposal(&inner, &stores, &link_view([linked(key())], &[], true), NOW),
        Some(ShadowTopicRequest::CreateStream { .. })
    ));
}

#[test]
fn given_a_store_beside_a_link_that_lacks_a_linked_shadow_topic_should_leave_it_to_the_link() {
    let (inner, _) = adopted_over_the_link();
    let mut stores = store_view_beside_a_link([]);
    note_absences(&inner, &mut stores, NOW);
    let links = link_view([linked(key())], &[], true);

    assert_eq!(
        proposal(&inner, &stores, &links, NOW + micros(ABSENCE_CONFIRM) + 1),
        None
    );
}

#[test]
fn given_an_empty_shadow_stream_whose_topic_only_the_link_lists_should_adopt_and_not_remove_it() {
    let mut inner = StreamsInner::new();
    let links = link_view([linked(key())], &[], true);
    let create = proposal(&inner, &NO_VIEWS, &links, NOW).expect("a stream");
    apply(&mut inner, &create);

    let next = proposal(&inner, &store_view_beside_a_link([]), &links, NOW);

    assert!(
        matches!(next, Some(ShadowTopicRequest::AdoptTopic { .. })),
        "{next:?}"
    );
}

#[test]
fn given_a_link_that_reaches_another_cluster_than_metadata_records_should_change_nothing() {
    let (inner, _) = adopted_over_the_link();
    let mut links = link_view([], &[(key(), NOW)], false);
    for view in links.values_mut() {
        view.cluster_uid = Some(OTHER_CLUSTER);
    }

    let plan = plan(
        &inner,
        Views {
            stores: &NO_VIEWS,
            links: &links,
        },
        NOW + 10 * GRACE,
        GRACE,
        Adoptions::Propose,
        &Growths::default(),
    );

    assert_eq!(plan.proposal, None);
    assert!(plan.reports.contains(&Report::OtherCluster {
        origin: PEER.to_owned(),
        cluster_uid: PEER_CLUSTER,
    }));
}

#[test]
fn given_a_peer_without_link_settings_when_its_store_adopts_a_geo_link_topic_should_count_it_unlinked()
 {
    let (inner, _) = adopted_from(linked(key()));

    assert_eq!(
        unlinked_topics(&inner, &PeerLinks::default()),
        BTreeMap::from([(PEER.to_owned(), 1)])
    );
    let (bucket_only, _) = adopted();
    assert!(unlinked_topics(&bucket_only, &PeerLinks::default()).is_empty());
}

#[test]
fn given_listings_when_recorded_should_keep_the_first_time_a_topic_was_confirmed_gone() {
    let mut state = State::default();
    let listing = |gone: Vec<TopicKey>| {
        Ok(LinkListing {
            cluster_uid: PEER_CLUSTER,
            predecessors: Vec::new(),
            restored_revision: None,
            reused: BTreeSet::new(),
            topics: vec![linked(recreated_key())],
            tiered: BTreeSet::from([recreated_key()]),
            gone,
            unlisted: Vec::new(),
            other_mode: BTreeSet::new(),
        })
    };

    record_listing(&mut state, PEER, (false, None), listing(vec![key()]), NOW);
    record_listing(
        &mut state,
        PEER,
        (false, Some(OTHER_CLUSTER)),
        listing(vec![key()]),
        NOW + 5,
    );

    let view = &state.links[PEER];
    assert_eq!(view.missing_since, BTreeMap::from([(key(), NOW)]));
    assert!(view.objects.contains_key(&recreated_key()));
    assert_eq!(view.tiered, BTreeSet::from([recreated_key()]));
    assert!(view.complete && !view.stale);
    assert_eq!(view.accepted_successor, Some(OTHER_CLUSTER));

    record_listing(
        &mut state,
        PEER,
        (false, None),
        Err(LinkListError::Unusable(LinkUnusable::NotReady)),
        NOW + 10,
    );
    let view = &state.links[PEER];
    assert!(view.stale && !view.complete);
    assert!(view.objects.contains_key(&recreated_key()));
    assert_eq!(view.missing_since, BTreeMap::from([(key(), NOW)]));
}

/// An operator can remove the link settings of a peer and keep its store,
/// which never held an object of a topic that does not tier.
#[test]
fn given_an_untiered_linked_shadow_when_only_the_store_is_read_should_keep_it_though_the_store_lacks_it()
 {
    let (mut inner, stream_id) = adopted_over_the_link();
    let mut stores = view([]);
    note_absences(&inner, &mut stores, NOW);
    let later = NOW + micros(ABSENCE_CONFIRM) + 1;

    assert_eq!(proposal(&inner, &stores, &NO_VIEWS, later), None);

    let tiers = |published| ShadowTopicRequest::StartTiering {
        target: target(stream_id),
        here: false,
        published,
    };
    apply(&mut inner, &tiers(false));
    assert_eq!(
        proposal(&inner, &stores, &NO_VIEWS, later),
        None,
        "the peer can lose its disks before it publishes the topic"
    );
    let record = proposal(&inner, &view([linked(key())]), &NO_VIEWS, NOW);
    assert_eq!(record, Some(tiers(true)));
    apply(&mut inner, &record.unwrap());
    assert_eq!(
        proposal(&inner, &stores, &NO_VIEWS, later),
        Some(ShadowTopicRequest::RemoveTopic {
            target: target(stream_id)
        }),
        "the peer's store held the topic once, though this cluster keeps it on disk"
    );
}

/// The store beside the link holds the object of a topic that tiers, which
/// a store read alone after the link is removed needs to know.
#[test]
fn given_a_link_and_a_store_that_holds_the_linked_topic_when_planning_should_record_it_published() {
    let (inner, stream_id) = adopted_over_the_link();
    let stores = store_view_beside_a_link([linked(key())]);
    let links = link_view([linked(key())], &[], true);

    assert_eq!(
        proposal(&inner, &stores, &links, NOW),
        Some(ShadowTopicRequest::StartTiering {
            target: target(stream_id),
            here: false,
            published: true,
        })
    );
    let other_cluster = store_view_beside_a_link([TopicObject {
        cluster_uid: PEER_CLUSTER + 1,
        ..linked(key())
    }]);
    assert_eq!(proposal(&inner, &other_cluster, &links, NOW), None);
}

#[test]
fn given_an_untiered_linked_shadow_when_the_store_gives_its_ids_to_another_topic_should_remove_it()
{
    let (inner, stream_id) = adopted_over_the_link();
    for geo_mode in [
        TopicGeoMode::Geo,
        TopicGeoMode::GeoTiered,
        TopicGeoMode::GeoLink,
    ] {
        let reused = TopicObject {
            geo_mode,
            ..linked(recreated_key())
        };
        let mut stores = view([reused]);
        note_absences(&inner, &mut stores, NOW);
        assert_eq!(proposal(&inner, &stores, &NO_VIEWS, NOW), None);
        assert_eq!(
            proposal(
                &inner,
                &stores,
                &NO_VIEWS,
                NOW + micros(ABSENCE_CONFIRM) + 1
            ),
            Some(ShadowTopicRequest::RemoveTopic {
                target: target(stream_id)
            }),
            "{geo_mode:?}"
        );
    }
}

/// The recovery of an origin takes back only what its store held.
#[test]
fn given_a_recovered_peer_that_lacks_an_untiered_topic_when_planning_should_keep_the_shadow_unless_it_was_deleted_there()
 {
    let (mut inner, stream_id) = adopted_over_the_link();
    apply(
        &mut inner,
        &ShadowTopicRequest::FollowSuccessor {
            source: ShadowStream {
                stream_id: 0,
                ..source()
            },
            successor: OTHER_CLUSTER,
            restored_revision: Some(key().created_revision),
        },
    );
    let followed = ShadowTopicTarget {
        source: ShadowStream {
            cluster_uid: OTHER_CLUSTER,
            ..source()
        },
        ..target(stream_id)
    };
    let of_successor = |key: TopicKey| TopicObject {
        cluster_uid: OTHER_CLUSTER,
        ..linked(key)
    };
    let gone = |objects: Vec<TopicObject>| {
        let mut links = link_view(objects, &[(key(), NOW)], false);
        let view = links.get_mut(PEER).unwrap();
        view.cluster_uid = Some(OTHER_CLUSTER);
        view.predecessors = vec![PEER_CLUSTER];
        links
    };
    let detach = Some(ShadowTopicRequest::DetachTopic {
        target: followed.clone(),
        deleted_at: NOW,
    });

    let links = gone(Vec::new());
    let kept = plan(
        &inner,
        Views {
            stores: &NO_VIEWS,
            links: &links,
        },
        NOW,
        GRACE,
        Adoptions::Propose,
        &Growths::default(),
    );
    assert_eq!(kept.proposal, None);
    assert_eq!(
        kept.reports,
        vec![Report::NotRecovered {
            origin: PEER.to_owned(),
            key: key(),
        }]
    );

    assert_eq!(
        proposal(
            &inner,
            &NO_VIEWS,
            &gone(vec![of_successor(recreated_key())]),
            NOW
        ),
        detach,
        "the cluster gave the id to another topic"
    );
    let mut stores = view([TopicObject {
        geo_mode: TopicGeoMode::Geo,
        ..of_successor(recreated_key())
    }]);
    let store = stores.get_mut(PEER).unwrap();
    store.cluster_uid = Some(OTHER_CLUSTER);
    store.share = Share::of_store(true);
    assert_eq!(
        proposal(&inner, &stores, &gone(Vec::new()), NOW),
        detach,
        "the store shows another topic under the id, which the link does not list"
    );

    apply(
        &mut inner,
        &ShadowTopicRequest::ProveTopics {
            source: followed.source,
            topics: vec![ProvenTopic {
                stream_id,
                topic_id: followed.topic_id,
                created_revision: followed.created_revision,
            }],
        },
    );
    assert_eq!(
        proposal(&inner, &NO_VIEWS, &gone(Vec::new()), NOW),
        detach,
        "the cluster held the topic, so someone deleted it there"
    );
}

/// The shadow stream of the peer, followed to the successor, with a topic
/// that tiers in the peer when `tiers`.
fn followed_unproven(
    tiers: bool,
    restored_revision: Option<u64>,
) -> (StreamsInner, ShadowTopicTarget) {
    let (mut inner, stream_id) = adopted_over_the_link();
    if tiers {
        apply(
            &mut inner,
            &ShadowTopicRequest::StartTiering {
                target: target(stream_id),
                here: false,
                published: false,
            },
        );
    }
    apply(
        &mut inner,
        &ShadowTopicRequest::FollowSuccessor {
            source: ShadowStream {
                stream_id: 0,
                ..source()
            },
            successor: OTHER_CLUSTER,
            restored_revision,
        },
    );
    let followed = ShadowTopicTarget {
        source: ShadowStream {
            cluster_uid: OTHER_CLUSTER,
            ..source()
        },
        ..target(stream_id)
    };
    (inner, followed)
}

/// The successor's store and link, where both lack the peer's topic.
fn successor_without_the_topic() -> (BTreeMap<String, PeerView>, BTreeMap<String, PeerView>) {
    let mut stores = store_view_beside_a_link([]);
    stores.get_mut(PEER).unwrap().cluster_uid = Some(OTHER_CLUSTER);
    let mut links = link_view([], &[(key(), NOW)], true);
    let link = links.get_mut(PEER).unwrap();
    link.cluster_uid = Some(OTHER_CLUSTER);
    link.predecessors = vec![PEER_CLUSTER];
    link.restored_revision = Some(key().created_revision);
    (stores, links)
}

/// The peer can lose its disks after it turned tiering on and before its
/// store held the object of the topic.
#[test]
fn given_a_recovered_peer_that_lacks_a_tiered_topic_when_planning_should_keep_the_shadow_until_it_is_known_gone()
 {
    let (inner, followed) = followed_unproven(true, Some(key().created_revision));
    let detach = Some(ShadowTopicRequest::DetachTopic {
        target: followed,
        deleted_at: NOW,
    });
    let (stores, links) = successor_without_the_topic();
    assert_eq!(proposal(&inner, &stores, &links, NOW), None);

    let (_, mut reusing) = successor_without_the_topic();
    let _: bool = reusing.get_mut(PEER).unwrap().reused.insert(key());
    assert_eq!(
        proposal(&inner, &stores, &reusing, NOW),
        detach,
        "a topic of another mode took the id, which only the link saw"
    );

    let mut deleted = store_view_beside_a_link([TopicObject {
        state: TopicState::Tombstone { deleted_at: 1 },
        ..linked(key())
    }]);
    deleted.get_mut(PEER).unwrap().cluster_uid = Some(OTHER_CLUSTER);
    assert_eq!(proposal(&inner, &deleted, &links, NOW), detach);

    let mut store_only = view([]);
    store_only.get_mut(PEER).unwrap().cluster_uid = Some(OTHER_CLUSTER);
    note_absences(&inner, &mut store_only, NOW);
    assert_eq!(
        proposal(
            &inner,
            &store_only,
            &NO_VIEWS,
            NOW + micros(ABSENCE_CONFIRM) + 1
        ),
        None,
        "a node that only reads the store keeps it as well"
    );
}

/// A successor whose clock runs behind can create a topic under the id and
/// the revision of one that the recovery lost.
#[test]
fn given_a_successor_that_lists_the_key_of_an_unproven_topic_when_planning_should_prove_only_a_restored_one()
 {
    let planned = |restored_revision| {
        let (inner, _) = followed_unproven(false, restored_revision);
        let links = successor_view(OTHER_CLUSTER, &[PEER_CLUSTER], Some(OTHER_CLUSTER));
        proposal(&inner, &NO_VIEWS, &links, NOW)
    };
    let (_, followed) = followed_unproven(false, None);
    let revision = key().created_revision;

    assert!(matches!(
        planned(Some(revision)),
        Some(ShadowTopicRequest::ProveTopics { topics, .. }) if topics.len() == 1
    ));
    assert_eq!(
        planned(Some(revision - 1)),
        Some(ShadowTopicRequest::DetachTopic {
            target: followed,
            deleted_at: NOW,
        }),
        "created since the recovery"
    );
    let (inner, _) = followed_unproven(false, None);
    assert!(
        inner
            .items
            .iter()
            .flat_map(|(_, stream)| stream.topics.iter())
            .filter_map(|(_, topic)| topic.shadow)
            .all(|shadow| shadow.follows_link()),
        "a peer that does not say is followed by the keys alone"
    );
}

/// The successor failed as well before the link listed it, and the cluster
/// that recovered it restored the topic that it had created under the key.
#[test]
fn given_a_topic_that_the_first_of_two_recoveries_lost_when_the_second_lists_its_key_should_not_prove_it()
 {
    let revision = key().created_revision;
    let last_cluster = 0x0d0d;
    let planned = |first_restored| {
        let (mut inner, _) = followed_unproven(false, Some(first_restored));
        let mut links = successor_view(last_cluster, &[OTHER_CLUSTER], Some(last_cluster));
        links.get_mut(PEER).unwrap().restored_revision = Some(revision + 10);
        let follow = proposal(&inner, &NO_VIEWS, &links, NOW).unwrap();
        assert!(matches!(follow, ShadowTopicRequest::FollowSuccessor { .. }));
        apply(&mut inner, &follow);
        proposal(&inner, &NO_VIEWS, &links, NOW)
    };

    assert!(matches!(
        planned(revision),
        Some(ShadowTopicRequest::ProveTopics { .. })
    ));
    assert!(matches!(
        planned(revision - 1),
        Some(ShadowTopicRequest::DetachTopic { .. })
    ));
}

/// A node that lost the link reads what the store kept of an older topic.
#[test]
fn given_an_older_object_under_the_ids_of_an_untiered_shadow_when_only_the_store_is_read_should_keep_the_shadow()
 {
    let (inner, _) = adopted_over_the_link();
    let older = TopicKey {
        created_revision: key().created_revision - 1,
        ..key()
    };
    let foreign = TopicObject {
        origin: "dc-z".to_owned(),
        ..linked(recreated_key())
    };
    for object in [linked(older), foreign] {
        let mut stores = view([object]);
        note_absences(&inner, &mut stores, NOW);
        assert_eq!(
            proposal(
                &inner,
                &stores,
                &NO_VIEWS,
                NOW + micros(ABSENCE_CONFIRM) + 1
            ),
            None
        );
    }
}

/// Before the shadows follow the successor, its store alone can prove the
/// recovery.
#[test]
fn given_a_successor_that_only_the_store_proves_when_it_lacks_an_untiered_topic_should_keep_the_shadow()
 {
    let (inner, _) = adopted_over_the_link();
    let mut stores = view([]);
    let store = stores.get_mut(PEER).unwrap();
    store.cluster_uid = Some(OTHER_CLUSTER);
    store.share = Share::of_store(true);
    let mut links = link_view([], &[(key(), NOW)], true);
    let link = links.get_mut(PEER).unwrap();
    link.cluster_uid = Some(OTHER_CLUSTER);

    assert_eq!(proposal(&inner, &stores, &links, NOW), None);
}

fn tiers(inner: &StreamsInner, stream_id: u32) -> bool {
    inner.items[stream_id as usize].topics[PEER_TOPIC_SLOT]
        .resolved
        .tiered_storage
}

/// The shadow topic tiers once its topic does and this cluster can, and the
/// end of either leaves it tiered.
#[test]
fn given_an_untiered_linked_shadow_when_its_topic_tiers_and_this_cluster_can_should_start_once() {
    let (mut inner, stream_id) = adopted_over_the_link();
    assert!(!tiers(&inner, stream_id));
    let listed = |tiered: bool, can_tier: bool| {
        let mut links = link_view([linked(key())], &[], false);
        let view = links.get_mut(PEER).unwrap();
        view.can_tier = can_tier;
        if tiered {
            let _: bool = view.tiered.insert(key());
        }
        links
    };
    for can_tier in [false, true] {
        assert_eq!(
            proposal(&inner, &NO_VIEWS, &listed(false, can_tier), NOW),
            None,
            "can tier {can_tier}"
        );
    }
    let record = proposal(&inner, &NO_VIEWS, &listed(true, false), NOW);
    assert_eq!(
        record,
        Some(ShadowTopicRequest::StartTiering {
            target: target(stream_id),
            here: false,
            published: false,
        })
    );
    apply(&mut inner, &record.unwrap());
    assert!(!tiers(&inner, stream_id));
    assert_eq!(
        proposal(&inner, &NO_VIEWS, &listed(true, false), NOW),
        None,
        "recorded once"
    );
    let links = listed(true, true);
    assert_eq!(
        proposal(&inner, &NO_VIEWS, &links, NOW),
        Some(ShadowTopicRequest::StartTiering {
            target: target(stream_id),
            here: true,
            published: false,
        })
    );
    apply_plan(
        &mut inner,
        Views {
            stores: &NO_VIEWS,
            links: &links,
        },
    );
    assert!(tiers(&inner, stream_id));
    for (tiered, can_tier) in [(true, true), (false, true), (true, false)] {
        assert_eq!(
            proposal(&inner, &NO_VIEWS, &listed(tiered, can_tier), NOW),
            None
        );
    }
}

/// The object of a `geo_link` topic is in its cluster's store only once the
/// topic tiers.
#[test]
fn given_a_tiered_geo_link_topic_when_adopted_should_tier_its_shadow_only_in_a_cluster_that_can() {
    for can_tier in [false, true] {
        let mut stores = view([linked(key())]);
        stores.get_mut(PEER).unwrap().can_tier = can_tier;
        let mut inner = StreamsInner::new();
        let views = Views::from(&stores);
        apply_plan(&mut inner, views);
        apply_plan(&mut inner, views);
        let stream_id =
            u32::try_from(inner.resolve_stream_id(&named(SHADOW_NAME)).unwrap()).unwrap();
        assert_eq!(tiers(&inner, stream_id), can_tier);
    }
}

/// The peer's `geo_link` topic with `partition_count` partitions.
fn linked_count(partition_count: u32) -> TopicObject {
    TopicObject {
        partition_count,
        ..linked(key())
    }
}

/// The growth of the shadow topic in `stream_id` to `partition_count`
/// partitions that a plan proposes, from the two it was adopted with.
fn growth_to(stream_id: u32, partition_count: u32) -> ShadowTopicRequest {
    growth(target(stream_id), partition_count, 2)
}

#[test]
fn given_a_link_only_peer_that_grows_its_topic_when_planning_should_add_the_partitions_once() {
    let (mut inner, stream_id) = adopted_over_the_link();
    let links = link_view([linked_count(4)], &[], false);
    let views = Views {
        stores: &NO_VIEWS,
        links: &links,
    };

    assert_eq!(
        proposal(&inner, &NO_VIEWS, &links, NOW),
        Some(growth_to(stream_id, 4))
    );
    apply_plan(&mut inner, views);

    assert_eq!(partition_ids(&inner, stream_id), vec![0, 1, 2, 3]);
    let topic = &inner.items[stream_id as usize].topics[PEER_TOPIC_SLOT];
    assert!(
        topic
            .partitions
            .iter()
            .all(|partition| partition.created_revision == topic.partitions[0].created_revision)
    );
    assert_eq!(proposal(&inner, &NO_VIEWS, &links, NOW), None);
}

#[test]
fn given_a_listing_with_fewer_partitions_when_planning_should_report_it_and_keep_them() {
    let (inner, stream_id) = adopted_over_the_link();

    let plan = plan(
        &inner,
        Views {
            stores: &NO_VIEWS,
            links: &link_view([linked_count(1)], &[], false),
        },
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
fn given_a_growth_on_the_store_and_the_link_when_planning_should_plan_the_same_one_once() {
    let (mut inner, stream_id) = adopted_over_the_link();
    let stores = store_view_beside_a_link([linked_count(4)]);
    let links = link_view([linked_count(4)], &[], true);
    // A peer without link settings grows the shadow through its store
    // alone, with the operation that the link plans.
    let store_only = view([linked_count(4)]);

    assert_eq!(
        proposal(&inner, &store_only, &NO_VIEWS, NOW),
        Some(growth_to(stream_id, 4))
    );
    assert_eq!(
        proposal(&inner, &stores, &links, NOW),
        Some(growth_to(stream_id, 4))
    );
    let published = ShadowTopicRequest::StartTiering {
        target: target(stream_id),
        here: false,
        published: true,
    };
    assert_eq!(
        proposal(&inner, &stores, &link_view([linked(key())], &[], true), NOW),
        Some(published.clone()),
        "the store of a peer with a link does not grow a linked shadow topic, it only shows it published"
    );
    apply_plan(
        &mut inner,
        Views {
            stores: &stores,
            links: &links,
        },
    );

    assert_eq!(partition_ids(&inner, stream_id), vec![0, 1, 2, 3]);
    assert_eq!(
        proposal(&inner, &stores, &links, NOW),
        Some(published.clone())
    );
    assert_eq!(
        proposal(&inner, &store_only, &NO_VIEWS, NOW),
        Some(published),
        "the store holds the topic's object, so the topic tiers there"
    );
}

#[test]
fn given_a_detached_linked_shadow_when_its_listing_grows_should_add_no_partition() {
    let (mut inner, stream_id) = adopted_over_the_link();
    detach(&mut inner, stream_id, NOW);
    let links = link_view([linked_count(4)], &[], false);

    let proposal = proposal(&inner, &NO_VIEWS, &links, NOW);

    assert!(
        !matches!(proposal, Some(ShadowTopicRequest::AddPartitions { .. })),
        "{proposal:?}"
    );
    assert_eq!(partition_ids(&inner, stream_id), vec![0, 1]);
}

/// The view of a link that reaches `cluster_uid`, which names
/// `predecessors`, and lists the peer's topic as that cluster's. The
/// operator named `accepted` in the peer's `link.accept_successor_uid`.
fn successor_view(
    cluster_uid: u128,
    predecessors: &[u128],
    accepted: Option<u128>,
) -> BTreeMap<String, PeerView> {
    let mut links = link_view(
        [TopicObject {
            cluster_uid,
            ..linked(key())
        }],
        &[],
        false,
    );
    for view in links.values_mut() {
        view.cluster_uid = Some(cluster_uid);
        view.predecessors = predecessors.to_vec();
        view.restored_revision = Some(key().created_revision);
        view.accepted_successor = accepted;
    }
    links
}

#[test]
fn given_a_link_that_reaches_the_successor_of_the_recorded_cluster_when_planning_should_move_the_shadows_to_it_first()
 {
    let (mut inner, stream_id) = adopted_over_the_link();
    let links = successor_view(OTHER_CLUSTER, &[PEER_CLUSTER], Some(OTHER_CLUSTER));

    let follow = proposal(&inner, &NO_VIEWS, &links, NOW);

    assert_eq!(
        follow,
        Some(ShadowTopicRequest::FollowSuccessor {
            source: ShadowStream {
                stream_id: 0,
                ..source()
            },
            successor: OTHER_CLUSTER,
            restored_revision: Some(key().created_revision),
        })
    );
    apply(&mut inner, &follow.unwrap());
    assert_eq!(
        inner.recorded_cluster_uids(PEER),
        BTreeSet::from([OTHER_CLUSTER])
    );
    assert!(
        inner.items[stream_id as usize]
            .topics
            .contains(usize::try_from(key().topic_id).unwrap())
    );
    let prove = proposal(&inner, &NO_VIEWS, &links, NOW).unwrap();
    assert!(
        matches!(prove, ShadowTopicRequest::ProveTopics { .. }),
        "{prove:?}"
    );
    apply(&mut inner, &prove);
    assert_eq!(proposal(&inner, &NO_VIEWS, &links, NOW), None);
}

#[test]
fn given_a_successor_that_reused_an_incarnation_for_another_topic_when_planning_should_detach_the_shadow_before_moving_it()
 {
    let (mut inner, stream_id) = adopted_over_the_link();
    let mut links = successor_view(OTHER_CLUSTER, &[PEER_CLUSTER], Some(OTHER_CLUSTER));
    for view in links.values_mut() {
        for seen in view.objects.values_mut() {
            if let Some(object) = &mut seen.object {
                object.topic_name = "payments".to_owned();
            }
        }
    }

    let detach = proposal(&inner, &NO_VIEWS, &links, NOW);

    assert_eq!(
        detach,
        Some(ShadowTopicRequest::DetachTopic {
            target: target(stream_id),
            deleted_at: NOW,
        })
    );
    apply(&mut inner, &detach.unwrap());
    assert!(matches!(
        proposal(&inner, &NO_VIEWS, &links, NOW),
        Some(ShadowTopicRequest::FollowSuccessor { .. })
    ));
}

#[test]
fn given_a_successor_that_reused_the_ids_for_a_topic_of_another_mode_when_planning_should_detach_the_shadow()
 {
    let (inner, stream_id) = adopted_over_the_link();
    let mut links = successor_view(OTHER_CLUSTER, &[PEER_CLUSTER], Some(OTHER_CLUSTER));
    for view in links.values_mut() {
        let keys: Vec<TopicKey> = view.objects.keys().copied().collect();
        for key in keys {
            let _: Option<Seen> = view.objects.remove(&key);
            let _: bool = view.other_mode.insert((key.stream_id, key.topic_id));
        }
    }

    let detach = proposal(&inner, &NO_VIEWS, &links, NOW);

    assert_eq!(
        detach,
        Some(ShadowTopicRequest::DetachTopic {
            target: target(stream_id),
            deleted_at: NOW,
        })
    );
}

#[test]
fn given_a_peer_whose_store_is_read_when_its_link_reaches_a_successor_should_move_the_shadows_only_once_the_store_names_it()
 {
    let (inner, _) = adopted_over_the_link();
    let mut links = successor_view(OTHER_CLUSTER, &[PEER_CLUSTER], None);
    for view in links.values_mut() {
        view.share = Share::Linked { with_store: true };
    }
    let mut stores = store_view_beside_a_link([]);
    let follows = |stores: &BTreeMap<String, PeerView>| {
        matches!(
            proposal(&inner, stores, &links, NOW),
            Some(ShadowTopicRequest::FollowSuccessor { .. })
        )
    };

    assert!(!follows(&NO_VIEWS), "no store view proves the successor");
    for store_cluster in [None, Some(PEER_CLUSTER)] {
        for view in stores.values_mut() {
            view.cluster_uid = store_cluster;
        }
        assert!(!follows(&stores), "{store_cluster:?}");
    }
    for view in stores.values_mut() {
        view.cluster_uid = Some(OTHER_CLUSTER);
    }
    assert!(follows(&stores));
}

#[test]
fn given_a_peer_whose_store_is_read_and_a_named_successor_when_its_link_reaches_a_successor_should_move_the_shadows_only_with_both_proofs()
 {
    let (inner, _) = adopted_over_the_link();
    let follows = |accepted: Option<u128>, store_cluster: Option<u128>| {
        let mut links = successor_view(OTHER_CLUSTER, &[PEER_CLUSTER], accepted);
        for view in links.values_mut() {
            view.share = Share::Linked { with_store: true };
        }
        let mut stores = store_view_beside_a_link([]);
        for view in stores.values_mut() {
            view.cluster_uid = store_cluster;
        }
        matches!(
            proposal(&inner, &stores, &links, NOW),
            Some(ShadowTopicRequest::FollowSuccessor { .. })
        )
    };

    assert!(follows(Some(OTHER_CLUSTER), Some(OTHER_CLUSTER)));
    assert!(
        !follows(Some(OTHER_CLUSTER), Some(PEER_CLUSTER)),
        "the named successor without the store's proof"
    );
    assert!(
        !follows(Some(0x0d0d), Some(OTHER_CLUSTER)),
        "the store's proof of another successor than the named one"
    );
}

#[test]
fn given_a_link_only_peer_when_its_link_reaches_a_successor_should_move_the_shadows_only_to_the_named_one_and_report_the_others()
 {
    let (inner, _) = adopted_over_the_link();
    let planned = |accepted: Option<u128>| {
        plan(
            &inner,
            Views {
                stores: &NO_VIEWS,
                links: &successor_view(OTHER_CLUSTER, &[PEER_CLUSTER], accepted),
            },
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default(),
        )
    };
    let unaccepted = Report::UnacceptedSuccessor {
        origin: PEER.to_owned(),
        predecessor: PEER_CLUSTER,
        successor: OTHER_CLUSTER,
    };

    for accepted in [None, Some(0x0d0d)] {
        let refused = planned(accepted);
        assert!(
            !matches!(
                refused.proposal,
                Some(ShadowTopicRequest::FollowSuccessor { .. })
            ),
            "{accepted:?}"
        );
        assert!(refused.reports.contains(&unaccepted), "{accepted:?}");
    }
    let followed = planned(Some(OTHER_CLUSTER));
    assert!(matches!(
        followed.proposal,
        Some(ShadowTopicRequest::FollowSuccessor {
            successor: OTHER_CLUSTER,
            ..
        })
    ));
    assert!(!followed.reports.contains(&unaccepted));
}

#[test]
fn given_a_link_that_reaches_a_cluster_naming_other_predecessors_when_planning_should_move_nothing()
{
    let (inner, _) = adopted_over_the_link();
    for predecessors in [&[][..], &[0x0d0d]] {
        let links = successor_view(OTHER_CLUSTER, predecessors, Some(OTHER_CLUSTER));

        assert_eq!(
            proposal(&inner, &NO_VIEWS, &links, NOW),
            None,
            "{predecessors:?}"
        );
    }
}

#[test]
fn given_a_link_outage_when_the_bucket_holds_a_live_object_should_record_publication() {
    let (inner, stream_id) = adopted_over_the_link();
    let stores = view([linked(key())]);
    let mut links = link_view([], &[], false);
    links.get_mut(PEER).unwrap().stale = true;

    assert_eq!(
        proposal(&inner, &stores, &links, NOW),
        Some(ShadowTopicRequest::StartTiering {
            target: target(stream_id),
            here: false,
            published: true,
        })
    );
}

#[test]
fn given_an_unrecovered_shadow_before_a_detached_one_when_planning_should_keep_the_not_recovered_report()
 {
    const OTHER_PEER: &str = "z-peer";
    let key1 = key();
    let key2 = key();
    let mut obj2 = linked(key2);
    obj2.origin = OTHER_PEER.to_owned();
    obj2.cluster_uid = OTHER_CLUSTER;
    let (mut inner, _) = adopted_over_the_link();
    let mut successor = successor_view(OTHER_CLUSTER, &[PEER_CLUSTER], Some(OTHER_CLUSTER));
    apply_plan(
        &mut inner,
        Views {
            stores: &NO_VIEWS,
            links: &successor,
        },
    );
    let mut other_links = link_view([obj2], &[], false);
    let other_view = other_links.remove(PEER).unwrap();
    let _: Option<PeerView> = other_links.insert(OTHER_PEER.to_owned(), other_view);
    let other_view = other_links.get_mut(OTHER_PEER).unwrap();
    other_view.cluster_uid = Some(OTHER_CLUSTER);
    for _ in 0..2 {
        apply_plan(
            &mut inner,
            Views {
                stores: &NO_VIEWS,
                links: &other_links,
            },
        );
    }
    let other_stream = u32::try_from(
        inner
            .resolve_stream_id(&named(&shadow_stream_name(OTHER_PEER, "orders").unwrap()))
            .unwrap(),
    )
    .unwrap();
    let view = successor.get_mut(PEER).unwrap();
    view.objects.clear();
    view.restored_revision = Some(key1.created_revision);
    let _: Option<u64> = view.missing_since.insert(key1, NOW);
    let mut other_missing = other_links.remove(OTHER_PEER).unwrap();
    other_missing.objects.clear();
    let _: Option<u64> = other_missing.missing_since.insert(key2, NOW);
    let _: Option<PeerView> = successor.insert(OTHER_PEER.to_owned(), other_missing);
    let planned = plan(
        &inner,
        Views {
            stores: &NO_VIEWS,
            links: &successor,
        },
        NOW,
        GRACE,
        Adoptions::Propose,
        &Growths::default(),
    );

    assert!(matches!(
        planned.proposal,
        Some(ShadowTopicRequest::DetachTopic { target, .. })
            if target.stream_id == other_stream
    ));
    assert!(planned.reports.contains(&Report::NotRecovered {
        origin: PEER.to_owned(),
        key: key1,
    }));
}
