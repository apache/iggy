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

use std::cell::Cell;
use std::task::Poll;

use futures::executor::block_on;
use futures::future::poll_fn;
use iggy_object_store::MemoryStore;
use partitions::TailPage;

use super::link_tail::ShadowPartition;
use super::*;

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
            answer.clone()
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
                "its shadow goes on at {}, above the store's end",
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

#[test]
fn given_many_partitions_and_a_silent_peer_whose_loss_the_first_question_accepted_when_asking_again_should_ask_them_at_once_and_that_peer_until_it_fails()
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
                PeerAnswer::NoAnswer("timed out".to_owned())
            } else {
                holds(CUTOVER)
            }
        },
    ))
    .unwrap();

    assert!(
        (2..=ASK_AGAIN_AT_ONCE).contains(&most_in_flight.get()),
        "{} questions at once",
        most_in_flight.get()
    );
    let asked = asked.into_inner();
    assert_eq!(asked[PEER], PARTITIONS);
    assert!(
        asked[SILENT] <= ASK_AGAIN_AT_ONCE,
        "the silent peer was asked {} times",
        asked[SILENT]
    );
    assert_eq!(stored_cutover(&store), Some(CUTOVER));
    assert_eq!(report.linked_partitions.len(), PARTITIONS);
    for partition in &report.linked_partitions {
        assert!(partition.link_loss_accepted);
        assert!(partition.peers[1].reason.is_some());
    }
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
