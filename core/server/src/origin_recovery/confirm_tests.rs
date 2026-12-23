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

use futures::executor::block_on;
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

/// A partition whose store holds nothing, with a tail up to [`CUTOVER`]
/// taken from [`PEER`], which held up to there when the probe asked.
fn linked() -> LinkedRecovery {
    let prefix = ObjectPrefix {
        stream_id: 1,
        topic_id: 2,
        partition_id: 0,
        created_revision: 7,
    };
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
        walk: StoreWalk {
            trim_point: None,
            segments: Vec::new(),
            stopped_at: None,
            left_out: 0,
        },
        target: TailTarget {
            shadow: GetShadowPartitionRequest {
                origin: "dc-a".to_owned(),
                stream_id: prefix.stream_id,
                topic_id: prefix.topic_id,
                created_revision: prefix.created_revision,
                origin_cluster_uid: RETIRED,
                successor_cluster_uid: SUCCESSOR,
                partition_id: 0,
            },
            store_end: 0,
        },
        peers: vec![(PEER.to_owned(), holds(CUTOVER))],
        tail_from: Some(PEER.to_owned()),
        link_loss_accepted: false,
    }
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
    for answer in [
        gap_past_the_cutover,
        PeerAnswer::NoAnswer("unreachable".to_owned()),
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
        assert!(report.linked_partitions[0].link_loss_accepted, "{answer:?}");
    }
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
