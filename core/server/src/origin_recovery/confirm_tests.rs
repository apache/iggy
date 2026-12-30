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

//! The second question to the peers of a `geo_link` partition, after its
//! tail was taken and before the record fences the retired cluster.

use std::cell::{Cell, RefCell};
use std::iter;
use std::task::Poll;

use configs::geo::{GeoConfig, GeoPeerConfig, GeoPeerLinkConfig, GeoRecoverLinkConfig, MAX_PEERS};
use futures::executor::block_on;
use futures::future::poll_fn;
use iggy_common::Validatable;
use iggy_object_store::{MemoryStore, RecordingStore, StoreCall, record_puller};
use partitions::TailPage;
use shard::metrics::ShardMetrics;
use shard::peer_links::{
    LinkAddresses, PeerLinkEntry, ResolverWake, SharedLinkAddresses, SharedLinkStatus,
};
use shard::peers::PeerStores;

use super::link_tail::ShadowPartition;
use super::*;
use crate::geo_links::{link_dial, node_links};

const RETIRED: u128 = 0x0a0a;
const SUCCESSOR: u128 = 0x0b0b;
const PEER: &str = "dc-b";
/// Where the planned tail ends: the partition restarts there.
const CUTOVER: u64 = 150;
const SHADOW: ShadowPartition = ShadowPartition {
    stream_id: 4,
    topic_id: 2,
    incarnation: 3,
};

fn recovery(accept_link_loss: bool) -> OriginRecovery {
    OriginRecovery {
        retired_cluster_uid: RETIRED,
        adopt_unproven: false,
        accept_link_loss,
        origin: "dc-a".to_owned(),
        broken_copies: RefCell::default(),
    }
}

fn holds(end: u64) -> PeerAnswer {
    PeerAnswer::Holds {
        end,
        shadow: Some(SHADOW),
    }
}

fn prefix(partition_id: u64) -> ObjectPrefix {
    ObjectPrefix {
        stream_id: 1,
        topic_id: 2,
        partition_id,
        created_revision: 7,
    }
}

fn walk() -> StoreWalk {
    StoreWalk {
        trim_point: None,
        segments: Vec::new(),
        stopped_at: None,
        left_out: 0,
    }
}

/// The tail of the partition `prefix` past a store that holds nothing.
fn target(prefix: ObjectPrefix) -> TailTarget {
    TailTarget {
        shadow: GetShadowPartitionRequest {
            origin: "dc-a".to_owned(),
            stream_id: prefix.stream_id,
            topic_id: prefix.topic_id,
            created_revision: prefix.created_revision,
            origin_cluster_uid: RETIRED,
            successor_cluster_uid: SUCCESSOR,
            partition_id: u32::try_from(prefix.partition_id).unwrap(),
        },
        store_end: 0,
        walk_stopped: false,
    }
}

/// A partition whose store holds nothing, with a tail up to [`CUTOVER`]
/// taken from [`PEER`], which held up to there when the probe asked.
fn linked() -> LinkedRecovery {
    linked_of(0, vec![(PEER.to_owned(), holds(CUTOVER))])
}

/// [`linked`] for the partition `partition_id`, whose peers gave `peers`
/// at the first question.
fn linked_of(partition_id: u64, peers: Vec<(String, PeerAnswer)>) -> LinkedRecovery {
    let prefix = prefix(partition_id);
    LinkedRecovery {
        plan: LinkRecoveryPlan {
            retired_cluster_uid: RETIRED,
            attempt: 1,
            prefix,
            trim_point: None,
            segments: Vec::new(),
            tail: vec![TailPage {
                first_offset: 0,
                end_offset: CUTOVER,
                len: 1,
                crc32c: 0,
            }],
        },
        walk: walk(),
        target: target(prefix),
        peers,
        tail_from: Some(PEER.to_owned()),
        link_loss_accepted: false,
    }
}

/// Return pending once, so that the other questions of a pass start.
async fn yield_now() {
    let mut yielded = false;
    poll_fn(|context| {
        if yielded {
            return Poll::Ready(());
        }
        yielded = true;
        context.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

/// Ask the peer of [`linked`] again, which answers `answer`, and fence the
/// retired cluster in `store` when that confirms the cutover.
fn ask_again(
    recovery: &OriginRecovery,
    store: &MemoryStore,
    answer: &PeerAnswer,
) -> Result<RecoveryReport, OriginRecoveryError> {
    let layout = KeyLayout::new("iggy").unwrap();
    let mut linked = [linked()];
    block_on(recovery.confirm_and_fence(
        (store, &layout),
        (SUCCESSOR, IggyTimestamp::from(1)),
        (&FreshScan::default(), &[]),
        (&[], &mut linked),
        async |origin: &str, _: &TailTarget| {
            assert_eq!(origin, PEER);
            ProbeOutcome::answered(answer.clone())
        },
    ))
}

fn stored_cutover(store: &MemoryStore) -> Option<u64> {
    let layout = KeyLayout::new("iggy").unwrap();
    match block_on(RecoveryRecord::read(store, &layout, RETIRED)).unwrap() {
        RecoveryRead::Found(record) => Some(record.partitions[0].cutover),
        RecoveryRead::Missing | RecoveryRead::Invalid(_) => None,
    }
}

#[test]
fn given_a_shadow_that_moved_past_the_cutover_since_the_probe_when_asking_again_should_store_no_record_until_it_stays()
 {
    let store = MemoryStore::new();
    for accept_link_loss in [false, true] {
        let moved = ask_again(&recovery(accept_link_loss), &store, &holds(CUTOVER + 10));

        assert!(
            matches!(
                moved,
                Err(OriginRecoveryError::LinkTailMoved {
                    cutover: CUTOVER,
                    ..
                })
            ),
            "{moved:?}"
        );
        assert_eq!(stored_cutover(&store), None);
    }

    let report = ask_again(&recovery(false), &store, &holds(CUTOVER)).unwrap();

    assert_eq!(stored_cutover(&store), Some(CUTOVER));
    assert!(!report.linked_partitions[0].link_loss_accepted);
}

#[test]
fn given_a_peer_whose_loss_the_operator_accepts_when_asking_again_should_store_the_record_and_report_the_loss()
 {
    let gap_past_the_cutover = PeerAnswer::Gap {
        first: CUTOVER + 10,
        end: CUTOVER + 20,
    };
    for (answer, end, reason) in [
        (
            gap_past_the_cutover,
            Some(CUTOVER + 20),
            format!(
                "its shadow's copy breaks at {} and gives no tail",
                CUTOVER + 10
            ),
        ),
        (
            PeerAnswer::NoAnswer("unreachable".to_owned()),
            None,
            "unreachable".to_owned(),
        ),
    ] {
        let store = MemoryStore::new();
        let waits = ask_again(&recovery(false), &store, &answer);
        assert!(
            matches!(waits, Err(OriginRecoveryError::LinkTailMoved { .. })),
            "{answer:?}: {waits:?}"
        );
        assert_eq!(stored_cutover(&store), None);

        let report = ask_again(&recovery(true), &store, &answer).unwrap();

        assert_eq!(stored_cutover(&store), Some(CUTOVER), "{answer:?}");
        let partition = &report.linked_partitions[0];
        assert!(partition.link_loss_accepted, "{answer:?}");
        assert_eq!(partition.peers[0].end, end, "{answer:?}");
        assert_eq!(
            partition.peers[0].reason.as_deref(),
            Some(reason.as_str()),
            "the report tells why the recovery went on without the peer"
        );
    }
}

/// A pull of this attempt found the copy of `dc-c` broken. The second
/// question reads only the start of its shadow, which goes on whole past the
/// cutover, so without the break it knows it would stop the attempt, and every
/// attempt after it, as one whose shadow moved. With the loss accepted it
/// stores the record and reports the loss.
#[test]
fn given_a_copy_that_a_pull_found_broken_when_asking_again_should_keep_the_break_and_store_the_record_once_the_loss_is_accepted()
 {
    let first = CUTOVER - 10;
    let end = CUTOVER + 20;
    for (accept_link_loss, stored) in [(false, None), (true, Some(CUTOVER))] {
        let recovery = recovery(accept_link_loss);
        recovery.broken_copies.borrow_mut().note(
            (prefix(0), "dc-c"),
            SHADOW,
            (0, first),
            Instant::now(),
        );
        let store = MemoryStore::new();
        let layout = KeyLayout::new("iggy").unwrap();
        let mut linked = [linked_of(
            0,
            vec![
                (PEER.to_owned(), holds(CUTOVER)),
                ("dc-c".to_owned(), PeerAnswer::Gap { first, end }),
            ],
        )];

        let confirmed = block_on(recovery.confirm_and_fence(
            (&store, &layout),
            (SUCCESSOR, IggyTimestamp::from(1)),
            (&FreshScan::default(), &[]),
            (&[], &mut linked),
            async |origin: &str, _: &TailTarget| {
                ProbeOutcome::answered(if origin == PEER {
                    holds(CUTOVER)
                } else {
                    holds(end)
                })
            },
        ));

        if accept_link_loss {
            let report = confirmed.unwrap();
            let partition = &report.linked_partitions[0];
            assert!(partition.link_loss_accepted);
            assert_eq!(partition.peers[1].end, Some(end));
        } else {
            assert!(
                matches!(confirmed, Err(OriginRecoveryError::LinkTailMoved { .. })),
                "{confirmed:?}"
            );
        }
        assert_eq!(stored_cutover(&store), stored);
    }
}

#[test]
fn given_a_peer_whose_gap_past_the_cutover_the_operator_accepted_when_it_gives_no_answer_again_should_report_where_its_shadow_ends()
 {
    let gap = PeerAnswer::Gap {
        first: CUTOVER + 10,
        end: CUTOVER + 20,
    };
    let store = MemoryStore::new();
    let layout = KeyLayout::new("iggy").unwrap();
    let mut linked = [linked_of(
        0,
        vec![(PEER.to_owned(), holds(CUTOVER)), ("dc-c".to_owned(), gap)],
    )];

    let report = block_on(recovery(true).confirm_and_fence(
        (&store, &layout),
        (SUCCESSOR, IggyTimestamp::from(1)),
        (&FreshScan::default(), &[]),
        (&[], &mut linked),
        async |origin: &str, _: &TailTarget| {
            if origin == PEER {
                ProbeOutcome::answered(holds(CUTOVER))
            } else {
                ProbeOutcome::link_down("timed out".to_owned())
            }
        },
    ))
    .unwrap();

    let partition = &report.linked_partitions[0];
    assert!(partition.link_loss_accepted);
    assert_eq!(partition.peers[1].end, Some(CUTOVER + 20));
    assert_eq!(
        partition.peers[1].reason.as_deref(),
        Some(
            format!(
                "its shadow's copy breaks at {} and gives no tail",
                CUTOVER + 10
            )
            .as_str()
        )
    );
}

#[test]
fn given_many_partitions_and_peers_that_answer_when_asking_again_should_ask_the_peers_of_a_partition_at_once_within_the_limit_of_each_link()
 {
    const PEERS: [&str; 3] = [PEER, "dc-c", "dc-d"];
    const PARTITIONS: usize = 3 * ASK_AGAIN_AT_ONCE;
    let mut linked: Vec<LinkedRecovery> = (0..PARTITIONS as u64)
        .map(|partition_id| {
            linked_of(
                partition_id,
                PEERS
                    .iter()
                    .map(|origin| ((*origin).to_owned(), holds(CUTOVER)))
                    .collect(),
            )
        })
        .collect();
    let in_flight = RefCell::new(BTreeMap::<String, usize>::new());
    let most_in_flight = RefCell::new(BTreeMap::<String, usize>::new());
    let most_in_flight_overall = Cell::new(0_usize);
    let asked = RefCell::new(BTreeMap::<String, usize>::new());
    let store = MemoryStore::new();
    let layout = KeyLayout::new("iggy").unwrap();

    let _: RecoveryReport = block_on(recovery(false).confirm_and_fence(
        (&store, &layout),
        (SUCCESSOR, IggyTimestamp::from(1)),
        (&FreshScan::default(), &[]),
        (&[], &mut linked),
        async |origin: &str, _: &TailTarget| {
            *asked.borrow_mut().entry(origin.to_owned()).or_default() += 1;
            let now = {
                let mut in_flight = in_flight.borrow_mut();
                let now = in_flight.entry(origin.to_owned()).or_default();
                *now += 1;
                *now
            };
            let most = *most_in_flight
                .borrow_mut()
                .entry(origin.to_owned())
                .and_modify(|most| *most = (*most).max(now))
                .or_insert(now);
            assert!(most <= ASK_AGAIN_AT_ONCE);
            let overall: usize = in_flight.borrow().values().sum();
            most_in_flight_overall.set(most_in_flight_overall.get().max(overall));
            yield_now().await;
            *in_flight.borrow_mut().get_mut(origin).unwrap() -= 1;
            ProbeOutcome::answered(holds(CUTOVER))
        },
    ))
    .unwrap();

    assert!(
        most_in_flight_overall.get() > ASK_AGAIN_AT_ONCE,
        "{} questions at once",
        most_in_flight_overall.get()
    );
    for origin in PEERS {
        assert_eq!(asked.borrow()[origin], PARTITIONS);
        assert!(most_in_flight.borrow()[origin] >= 2, "{origin}");
    }
    assert_eq!(stored_cutover(&store), Some(CUTOVER));
}

#[test]
fn given_many_partitions_and_a_silent_peer_whose_loss_the_first_question_accepted_when_asking_again_should_ask_them_at_once_and_that_peer_once()
 {
    const SILENT: &str = "dc-c";
    const PARTITIONS: usize = 3 * ASK_AGAIN_AT_ONCE;
    let mut linked: Vec<LinkedRecovery> = (0..PARTITIONS as u64)
        .map(|partition_id| {
            linked_of(
                partition_id,
                vec![
                    (PEER.to_owned(), holds(CUTOVER)),
                    (
                        SILENT.to_owned(),
                        PeerAnswer::NoAnswer("unreachable".to_owned()),
                    ),
                ],
            )
        })
        .collect();
    let in_flight = Cell::new(0_usize);
    let most_in_flight = Cell::new(0_usize);
    let asked = RefCell::new(BTreeMap::<String, usize>::new());
    let store = MemoryStore::new();
    let layout = KeyLayout::new("iggy").unwrap();

    let report = block_on(recovery(true).confirm_and_fence(
        (&store, &layout),
        (SUCCESSOR, IggyTimestamp::from(1)),
        (&FreshScan::default(), &[]),
        (&[], &mut linked),
        async |origin: &str, _: &TailTarget| {
            *asked.borrow_mut().entry(origin.to_owned()).or_default() += 1;
            in_flight.set(in_flight.get() + 1);
            most_in_flight.set(most_in_flight.get().max(in_flight.get()));
            yield_now().await;
            in_flight.set(in_flight.get() - 1);
            if origin == SILENT {
                ProbeOutcome::link_down("timed out".to_owned())
            } else {
                ProbeOutcome::answered(holds(CUTOVER))
            }
        },
    ))
    .unwrap();

    assert!(
        (2..=2 * ASK_AGAIN_AT_ONCE).contains(&most_in_flight.get()),
        "{} questions at once",
        most_in_flight.get()
    );
    let asked = asked.into_inner();
    assert_eq!(asked[PEER], PARTITIONS);
    assert_eq!(
        asked[SILENT], 1,
        "a link that is down holds each question to its peer until it times out"
    );
    assert_eq!(stored_cutover(&store), Some(CUTOVER));
    assert_eq!(report.linked_partitions.len(), PARTITIONS);
    for partition in &report.linked_partitions {
        assert!(partition.link_loss_accepted);
        assert!(partition.peers[1].reason.is_some());
    }
}

#[test]
fn given_recorded_pullers_of_several_geo_link_topics_when_choosing_whom_to_ask_should_list_the_records_once()
 {
    let topic = |topic_id, geo_mode| RetiredTopic {
        key: TopicKey {
            stream_id: 1,
            topic_id,
            created_revision: 7,
        },
        stream_name: "orders".to_owned(),
        topic_name: format!("topic-{topic_id}"),
        partition_count: 1,
        origin: "dc-a".to_owned(),
        geo_mode,
        compression: TopicCompression::None,
        message_expiry: u64::MAX,
        max_topic_size: u64::MAX,
        deleted_at: None,
        described_at: 1,
        tombstone_grace: 0,
        read_cache_size: None,
        read_ahead: None,
    };
    let topics = [
        topic(1, TopicGeoMode::GeoLink),
        topic(2, TopicGeoMode::GeoLink),
        topic(3, TopicGeoMode::GeoLink),
        topic(4, TopicGeoMode::Geo),
    ];
    let store = RecordingStore::new(MemoryStore::new());
    let calls = store.calls();
    let layout = KeyLayout::new("iggy").unwrap();
    for (topic_id, origin) in [
        (1, "dc-c"),
        (1, PEER),
        (2, "dc-d"),
        (2, "dc-a"),
        (4, "dc-e"),
    ] {
        block_on(record_puller(
            &store,
            &layout,
            &topics[topic_id - 1].key,
            origin,
        ))
        .unwrap();
    }
    let before = calls.all().len();

    let pullers =
        block_on(recovery(false).pullers_of((&store, &layout), iter::once(PEER), &topics)).unwrap();

    let peers = |origins: &[&str]| origins.iter().map(|origin| (*origin).to_owned()).collect();
    assert_eq!(
        pullers,
        BTreeMap::from([
            (topics[0].key, peers(&[PEER, "dc-c"])),
            (topics[1].key, peers(&[PEER, "dc-d"])),
            (topics[2].key, peers(&[PEER])),
        ])
    );
    assert_eq!(
        calls.all()[before..],
        [StoreCall::List {
            prefix: layout.pullers_prefix()
        }],
        "one listing reads the records of every topic"
    );
}

/// The link of the peer `origin`, at a node of its own.
fn link_of(origin: &str, node: u8) -> GeoPeerLinkConfig {
    GeoPeerLinkConfig {
        addresses: vec![format!("10.0.1.{node}:8090")],
        token: format!("token-of-{origin}"),
        ..GeoPeerLinkConfig::default()
    }
}

/// A `geo_link` topic of the retired cluster with one partition.
fn linked_topic() -> RetiredTopic {
    RetiredTopic {
        key: TopicKey {
            stream_id: 1,
            topic_id: 2,
            created_revision: 7,
        },
        stream_name: "orders".to_owned(),
        topic_name: "payments".to_owned(),
        partition_count: 1,
        origin: "dc-a".to_owned(),
        geo_mode: TopicGeoMode::GeoLink,
        compression: TopicCompression::None,
        message_expiry: u64::MAX,
        max_topic_size: u64::MAX,
        deleted_at: None,
        described_at: 1,
        tombstone_grace: 0,
        read_cache_size: None,
        read_ahead: None,
    }
}

/// The links of a shard of a node with `config`.
fn shard_links(config: &GeoConfig) -> PeerLinks {
    let entries = node_links(config)
        .expect("the links of the node")
        .entries(&PeerStores::<()>::default(), true);
    PeerLinks::new(entries, ShardMetrics::for_shard())
}

#[test]
fn given_seventeen_recorded_pullers_with_sixteen_peers_and_a_recover_link_when_choosing_whom_to_ask_should_reach_every_puller()
 {
    let pullers: Vec<String> = (0..=MAX_PEERS).map(|index| format!("dc-{index}")).collect();
    let (last, peers) = pullers.split_last().expect("seventeen pullers");
    let mut config = GeoConfig {
        origin: "dc-a".to_owned(),
        recover_cluster_uid: format!("{RETIRED:032x}"),
        peers: peers
            .iter()
            .zip(1..)
            .map(|(origin, node)| GeoPeerConfig {
                origin: origin.clone(),
                link: link_of(origin, node),
                ..GeoPeerConfig::default()
            })
            .collect(),
        recover_links: vec![GeoRecoverLinkConfig {
            origin: last.clone(),
            link: link_of(last, 99),
        }],
        ..GeoConfig::default()
    };
    config
        .validate()
        .expect("sixteen peers and a recover link validate");
    let topic = linked_topic();
    let store = MemoryStore::new();
    let layout = KeyLayout::new("iggy").unwrap();
    for origin in &pullers {
        block_on(record_puller(&store, &layout, &topic.key, origin)).unwrap();
    }

    let links = shard_links(&config);
    let asked = block_on(recovery(false).peers_to_ask(
        (&store, &layout),
        &links,
        std::slice::from_ref(&topic),
    ))
    .expect("every recorded puller has a link");

    assert_eq!(asked, BTreeMap::from([(topic.key, pullers.clone())]));
    assert_eq!(
        links.origins().count(),
        MAX_PEERS,
        "a recover link pulls nothing"
    );
    assert!(!links.is_configured(last));
    config.recover_cluster_uid = String::new();
    let refused = block_on(recovery(false).peers_to_ask(
        (&store, &layout),
        &shard_links(&config),
        std::slice::from_ref(&topic),
    ));
    let Err(OriginRecoveryError::UnlinkedPullers { records }) = refused else {
        panic!("without a recovery the recover link is not built: {refused:?}");
    };
    assert_eq!(records, layout.puller_key(&topic.key, last));
}

#[test]
fn given_a_recover_link_that_reaches_no_address_when_asking_should_give_no_answer_and_wait_unless_the_loss_is_accepted()
 {
    let unresolved = LinkAddresses {
        seeds: Vec::new(),
        hosts: Vec::new(),
    };
    let links = PeerLinks::new(
        vec![PeerLinkEntry {
            origin: PEER.to_owned(),
            dial: link_dial(&link_of(PEER, 1)),
            addresses: SharedLinkAddresses::new(unresolved, ResolverWake::default()),
            status: SharedLinkStatus::configured(),
            store_status: None,
            accepted_successor: None,
            recovery_only: true,
        }],
        ShardMetrics::for_shard(),
    );
    let layout = KeyLayout::new("iggy").unwrap();
    let target = target(prefix(0));

    let outcome = block_on(ask_peer((&links, &layout), PEER, &target));
    assert!(outcome.link_failed, "missing address is a link failure");
    let answer = outcome.answer;

    let PeerAnswer::NoAnswer(reason) = &answer else {
        panic!("{answer:?}");
    };
    assert!(!reason.contains("no link settings"), "{reason}");
    let answers = [answer.clone()];
    assert_eq!(
        link_tail::choose(&answers, target.store_end, false),
        TailChoice::Wait
    );
    assert_eq!(
        link_tail::choose(&answers, target.store_end, true),
        TailChoice::AcceptLoss
    );
}

#[test]
fn given_recorded_pullers_of_several_topics_without_link_settings_when_checking_should_name_every_record_in_one_error()
 {
    let layout = KeyLayout::new("iggy").unwrap();
    let topic = |topic_id| TopicKey {
        stream_id: 1,
        topic_id,
        created_revision: 7,
    };
    let pullers = BTreeMap::from([
        (topic(1), vec![PEER.to_owned(), "dc-c".to_owned()]),
        (topic(2), vec!["dc-c".to_owned(), "dc-d".to_owned()]),
    ]);

    let refused = refuse_unlinked_pullers(&layout, &pullers, |origin| origin == PEER);

    let Err(OriginRecoveryError::UnlinkedPullers { records }) = refused else {
        panic!("{refused:?}");
    };
    for (key, origin) in [(topic(1), "dc-c"), (topic(2), "dc-c"), (topic(2), "dc-d")] {
        assert!(
            records.contains(&layout.puller_key(&key, origin)),
            "{records}"
        );
    }
    assert!(!records.contains(&layout.puller_key(&topic(1), PEER)));
    assert!(refuse_unlinked_pullers(&layout, &pullers, |_| true).is_ok());
}

#[test]
fn given_the_answers_of_the_probes_when_renewing_their_fence_should_ask_each_peer_that_may_hold_a_shadow_once()
 {
    let not_held = PeerAnswer::Holds {
        end: 0,
        shadow: None,
    };
    let probed = |partition_id, peers: Vec<(&str, PeerAnswer)>| ProbedPartition {
        prefix: prefix(partition_id),
        walk: walk(),
        target: target(prefix(partition_id)),
        peers: peers
            .into_iter()
            .map(|(origin, answer)| (origin.to_owned(), answer))
            .collect(),
        choice: TailChoice::Nothing,
    };
    let probed = [
        probed(
            0,
            vec![
                (PEER, not_held.clone()),
                ("dc-c", holds(CUTOVER)),
                ("dc-d", not_held.clone()),
            ],
        ),
        probed(
            1,
            vec![
                (PEER, holds(CUTOVER)),
                ("dc-c", holds(CUTOVER)),
                ("dc-d", not_held),
            ],
        ),
        probed(
            2,
            vec![("dc-e", PeerAnswer::NoAnswer("unreachable".to_owned()))],
        ),
    ];

    let questions = renewal_questions(&probed);

    assert_eq!(
        questions
            .iter()
            .map(|(origin, question)| (origin.as_str(), question.partition_id))
            .collect::<Vec<_>>(),
        vec![("dc-c", 0), (PEER, 1), ("dc-e", 2)]
    );
}

#[test]
fn given_the_time_the_second_question_took_when_checking_it_should_refuse_one_that_leaves_no_time_to_claim()
 {
    assert!(asked_again_in_time(Duration::ZERO).is_ok());
    assert!(asked_again_in_time(ASK_AGAIN_MAX).is_ok());
    assert!(matches!(
        asked_again_in_time(ASK_AGAIN_MAX + Duration::from_secs(1)),
        Err(OriginRecoveryError::LinkFenceLapsed { .. })
    ));
    assert!(ASK_AGAIN_MAX + Duration::from_mins(2) < RECOVERY_PROBE_FENCE);
}

#[test]
fn given_a_partition_local_no_answer_when_asking_again_should_still_ask_other_partitions_of_the_peer()
 {
    const FLAKY: &str = "dc-c";
    let mut linked = vec![
        linked_of(
            0,
            vec![
                (PEER.to_owned(), holds(CUTOVER)),
                (
                    FLAKY.to_owned(),
                    PeerAnswer::NoAnswer("not built yet".to_owned()),
                ),
            ],
        ),
        linked_of(
            1,
            vec![
                (PEER.to_owned(), holds(CUTOVER)),
                (
                    FLAKY.to_owned(),
                    PeerAnswer::NoAnswer("not built yet".to_owned()),
                ),
            ],
        ),
    ];
    let asked = RefCell::new(Vec::<u32>::new());
    let store = MemoryStore::new();
    let layout = KeyLayout::new("iggy").unwrap();

    // Partition 0 returns a partition-local NoAnswer (link_failed == false);
    // partition 1 has since grown past CUTOVER and must still be asked.
    let result = block_on(recovery(true).confirm_and_fence(
        (&store, &layout),
        (SUCCESSOR, IggyTimestamp::from(1)),
        (&FreshScan::default(), &[]),
        (&[], &mut linked),
        async |origin: &str, target: &TailTarget| {
            if origin != FLAKY {
                return ProbeOutcome::answered(holds(CUTOVER));
            }
            asked.borrow_mut().push(target.shadow.partition_id);
            if target.shadow.partition_id == 0 {
                ProbeOutcome::answered(PeerAnswer::NoAnswer("transient refusal".to_owned()))
            } else {
                ProbeOutcome::answered(holds(CUTOVER + 25))
            }
        },
    ));

    assert!(
        matches!(
            result,
            Err(OriginRecoveryError::LinkTailMoved {
                cutover: CUTOVER,
                ..
            })
        ),
        "partition 1 moved past CUTOVER and must abort confirmation: {result:?}"
    );
    assert_eq!(asked.borrow().len(), 2, "both partitions must be probed");
    assert_eq!(stored_cutover(&store), None);
}

#[test]
fn given_a_peer_that_drops_after_answering_first_round_when_asking_again_should_short_circuit_remaining_partitions()
 {
    const DROPPED: &str = "dc-c";
    const PARTITIONS: usize = 3 * ASK_AGAIN_AT_ONCE;
    let mut linked: Vec<LinkedRecovery> = (0..PARTITIONS as u64)
        .map(|partition_id| {
            linked_of(
                partition_id,
                vec![
                    (PEER.to_owned(), holds(CUTOVER)),
                    (DROPPED.to_owned(), holds(CUTOVER)),
                ],
            )
        })
        .collect();
    let asked = RefCell::new(BTreeMap::<String, usize>::new());
    let store = MemoryStore::new();
    let layout = KeyLayout::new("iggy").unwrap();

    let report = block_on(recovery(true).confirm_and_fence(
        (&store, &layout),
        (SUCCESSOR, IggyTimestamp::from(1)),
        (&FreshScan::default(), &[]),
        (&[], &mut linked),
        async |origin: &str, _: &TailTarget| {
            *asked.borrow_mut().entry(origin.to_owned()).or_default() += 1;
            yield_now().await;
            if origin == DROPPED {
                ProbeOutcome::link_down("timed out".to_owned())
            } else {
                ProbeOutcome::answered(holds(CUTOVER))
            }
        },
    ))
    .unwrap();

    assert_eq!(asked.borrow()[PEER], PARTITIONS);
    assert_eq!(
        asked.borrow()[DROPPED],
        1,
        "a peer whose link went down must be short-circuited even when Round 1 answered"
    );
    assert!(
        report
            .linked_partitions
            .iter()
            .all(|partition| partition.link_loss_accepted
                && partition.peers[1].reason.as_deref() == Some("timed out"))
    );
}

#[test]
fn given_a_peer_with_no_answer_before_a_held_shadow_when_renewing_fence_should_prefer_the_confirmed_shadow_and_retry_failures_promptly()
 {
    let probed = |partition_id, peers: Vec<(&str, PeerAnswer)>| ProbedPartition {
        prefix: prefix(partition_id),
        walk: walk(),
        target: target(prefix(partition_id)),
        peers: peers
            .into_iter()
            .map(|(origin, answer)| (origin.to_owned(), answer))
            .collect(),
        choice: TailChoice::Nothing,
    };
    let partitions = [
        probed(
            0,
            vec![(PEER, PeerAnswer::NoAnswer("not adopted".to_owned()))],
        ),
        probed(1, vec![(PEER, holds(CUTOVER))]),
    ];
    let questions = renewal_questions(&partitions);
    assert_eq!(
        questions
            .iter()
            .map(|(origin, question)| (origin.as_str(), question.partition_id))
            .collect::<Vec<_>>(),
        vec![(PEER, 1)],
        "must prefer the confirmed held shadow partition over an earlier NoAnswer partition"
    );

    let t0 = Instant::now();
    let mut renewal = FenceRenewal::empty();
    renewal.record_probe(
        PEER,
        &partitions[0].target.shadow,
        &partitions[0].peers[0].1,
        t0,
    );
    renewal.record_probe(
        PEER,
        &partitions[1].target.shadow,
        &partitions[1].peers[0].1,
        t0 + Duration::from_mins(2),
    );
    let asked = RefCell::new(Vec::<u32>::new());
    let should_succeed = Cell::new(false);
    // Due at t0 + 5 min (earliest probe time, not t0 + 2m + 5m), asking partition 1.
    block_on(
        renewal.keep_with(t0 + Duration::from_mins(5), async |origin, question| {
            assert_eq!(origin, PEER);
            asked.borrow_mut().push(question.partition_id);
            should_succeed.get()
        }),
    );
    assert_eq!(*asked.borrow(), vec![1]);

    // Because the first renewal failed, it must retry after 15s, not wait 5 minutes.
    should_succeed.set(true);
    block_on(renewal.keep_with(
        t0 + Duration::from_mins(5) + Duration::from_secs(15),
        async |_, question| {
            asked.borrow_mut().push(question.partition_id);
            should_succeed.get()
        },
    ));
    assert_eq!(*asked.borrow(), vec![1, 1]);

    // After success, it stays quiet until 5 minutes later.
    block_on(renewal.keep_with(
        t0 + Duration::from_mins(5) + Duration::from_mins(4),
        async |_, question| {
            asked.borrow_mut().push(question.partition_id);
            true
        },
    ));
    assert_eq!(*asked.borrow(), vec![1, 1]);
}

#[test]
fn given_a_won_record_when_a_peer_moved_past_the_pinned_cutover_should_fail_closed_unless_loss_accepted()
 {
    let key = TopicKey {
        stream_id: 1,
        topic_id: 2,
        created_revision: 7,
    };
    let topic = RetiredTopic {
        key,
        stream_name: "stream".to_owned(),
        topic_name: "topic".to_owned(),
        partition_count: 1,
        origin: "dc-a".to_owned(),
        geo_mode: TopicGeoMode::GeoLink,
        compression: TopicCompression::None,
        message_expiry: u64::MAX,
        max_topic_size: u64::MAX,
        deleted_at: None,
        described_at: 1,
        tombstone_grace: 0,
        read_cache_size: None,
        read_ahead: None,
    };
    let record = RecoveryRecord {
        retired_cluster_uid: RETIRED,
        successor_cluster_uid: SUCCESSOR,
        recovered_at: 1,
        adopted_unproven: false,
        partitions: vec![RecoveredCutover {
            prefix: prefix(0),
            published_end: 100,
            proven_end: CUTOVER,
            cutover: CUTOVER,
        }],
    };
    let pullers = BTreeMap::from([(key, vec![PEER.to_owned()])]);

    let refused = block_on(recovery(false).confirm_won_linked_with(
        SUCCESSOR,
        &record,
        std::slice::from_ref(&topic),
        &pullers,
        async |_, _| ProbeOutcome::answered(holds(CUTOVER + 10)),
    ));
    assert!(
        matches!(
            refused,
            Err(OriginRecoveryError::LinkTailMoved {
                cutover: CUTOVER,
                ..
            })
        ),
        "won-record retry must fail closed if a peer overtook the pinned cutover: {refused:?}"
    );

    let accepted = block_on(recovery(true).confirm_won_linked_with(
        SUCCESSOR,
        &record,
        &[topic],
        &pullers,
        async |_, _| ProbeOutcome::answered(holds(CUTOVER + 10)),
    ));
    assert!(
        accepted.is_ok(),
        "with accept_link_loss set, won-record retry warns and continues: {accepted:?}"
    );
}
