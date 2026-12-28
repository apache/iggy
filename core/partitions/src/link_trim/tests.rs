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

use iggy_common::{ConsumerKind, IggyByteSize, IggyError, IggyExpiry, IggyTimestamp};
use message_bus::IggyMessageBus;
use server_common::SegmentStorage;

use super::{
    LINK_TRIM_MACHINE, LinkTrim, LinkTrimHold, TRIM_LINKED_SEGMENTS, TrimDecodeError,
    TrimLinkedSegments,
};
use crate::iggy_partition::tests::test_partition_with_replicas;
use crate::state_machine::tests::{commit_all, refusal};
use crate::state_machine::{Applied, MachineCommand, PartitionStateMachine};
use crate::{IggyPartition, LINK_NOTHING_PULLED, LinkHold, LinkHoldCap, Segment};

const LINK_GROUP: u32 = 7;
/// The end offsets of the sealed segments of [`primary`].
const SEALED_ENDS: [u64; 4] = [0, 3, 5, 9];

fn trim(up_to: u64, held_at: Option<u64>) -> TrimLinkedSegments {
    TrimLinkedSegments {
        up_to,
        holds: vec![LinkTrimHold {
            group_id: LINK_GROUP,
            offset: held_at,
        }],
    }
}

fn apply(machine: &mut LinkTrim, op: u64, trim: &TrimLinkedSegments) -> Applied {
    let payload = trim.encode();
    machine.apply(
        op,
        MachineCommand {
            kind: TRIM_LINKED_SEGMENTS,
            payload: &payload,
        },
    )
}

/// Registered the way every builder does it, with sealed segments that end
/// at [`SEALED_ENDS`] before the active one. Boxed: a partition is large.
fn primary() -> Box<IggyPartition<IggyMessageBus>> {
    primary_from(0, &SEALED_ENDS)
}

/// [`primary`] with its first segment at `start_offset` and sealed segments
/// that end at `sealed_ends`.
fn primary_from(start_offset: u64, sealed_ends: &[u64]) -> Box<IggyPartition<IggyMessageBus>> {
    let mut partition = Box::new(test_partition_with_replicas(1));
    partition.register_builtin_state_machines().unwrap();
    let mut segments = Vec::with_capacity(sealed_ends.len() + 1);
    let mut next_offset = start_offset;
    for &end_offset in sealed_ends {
        let mut sealed = Segment::new(next_offset, IggyByteSize::from(0u64));
        sealed.end_offset = end_offset;
        sealed.sealed = true;
        segments.push(sealed);
        next_offset = end_offset + 1;
    }
    segments.push(Segment::new(next_offset, IggyByteSize::from(0u64)));
    let mut segments = segments.into_iter();
    if let Some(first) = segments.next() {
        partition.log.segments_mut()[0] = first;
    }
    for segment in segments {
        partition
            .log
            .add_persisted_segment(segment, SegmentStorage::default(), None, None);
    }
    partition
}

fn hold_of_link_group() -> LinkHold {
    LinkHold {
        now: IggyTimestamp::from(0),
        message_expiry: IggyExpiry::NeverExpire,
        max_bytes: None,
        holders: vec![LINK_GROUP],
        group_ids_end: u64::from(LINK_GROUP) + 1,
        cap: LinkHoldCap::default(),
    }
}

fn store_hold(partition: &IggyPartition<IggyMessageBus>, offset: u64) {
    partition.seed_recovered_consumer_offset(
        ConsumerKind::ExternalGroup,
        LINK_GROUP,
        offset,
        offset,
    );
}

#[test]
fn given_trims_when_applied_should_keep_the_highest_point() {
    let mut machine = LinkTrim::default();
    assert_eq!(machine.trim_point(), None);

    assert_eq!(apply(&mut machine, 1, &trim(5, Some(5))), Applied::Changed);
    assert_eq!(apply(&mut machine, 2, &trim(3, None)), Applied::Changed);

    assert_eq!(machine.trim_point(), Some(5));
}

#[test]
fn given_a_malformed_trim_when_applied_should_refuse_it() {
    let mut machine = LinkTrim::default();
    let mut payload = trim(5, Some(5)).encode();
    payload.truncate(payload.len() - 1);

    assert_eq!(
        machine.apply(
            1,
            MachineCommand {
                kind: TRIM_LINKED_SEGMENTS,
                payload: &payload,
            },
        ),
        Applied::Refused
    );
    assert_eq!(machine.trim_point(), None);
}

#[test]
fn given_a_trim_when_encoded_should_decode_the_same_trim() {
    for held_at in [None, Some(0), Some(u64::MAX)] {
        let trim = trim(9, held_at);
        assert_eq!(
            TrimLinkedSegments::try_from(trim.encode().as_slice()),
            Ok(trim)
        );
    }

    let mut unstored_offset = trim(9, None).encode();
    *unstored_offset.last_mut().unwrap() = 1;
    assert_eq!(
        TrimLinkedSegments::try_from(unstored_offset.as_slice()),
        Err(TrimDecodeError { length: 21 })
    );
}

#[test]
fn given_a_trim_point_when_snapshotted_should_restore_it() {
    let mut machine = LinkTrim::default();
    assert!(!machine.holds_state());
    assert_eq!(apply(&mut machine, 1, &trim(11, None)), Applied::Changed);
    let mut snapshot = Vec::new();
    machine.snapshot_into(&mut snapshot);
    assert_eq!(snapshot, 11u64.to_le_bytes());

    let mut restored = LinkTrim::default();
    restored.restore(&snapshot).unwrap();
    assert_eq!(restored.trim_point(), Some(11));
    assert!(restored.restore(&snapshot[..3]).is_err());
    restored.reset();
    assert_eq!(restored, LinkTrim::default());
}

#[test]
fn given_a_hold_below_the_watermark_when_the_primary_judges_a_trim_should_stop_at_the_hold() {
    let partition = primary();
    assert_eq!(
        partition.link_trim(3, &hold_of_link_group()),
        Some(trim(3, None)),
        "a link group that stored nothing holds nothing"
    );

    store_hold(&partition, 0);

    assert_eq!(
        partition.link_trim(3, &hold_of_link_group()),
        Some(trim(0, Some(0)))
    );
}

#[test]
fn given_a_peer_that_pulled_nothing_yet_when_the_primary_judges_a_trim_should_trim_nothing() {
    let partition = primary();
    store_hold(&partition, LINK_NOTHING_PULLED);

    assert_eq!(partition.link_trim(3, &hold_of_link_group()), None);
}

#[test]
fn given_a_primary_that_removed_its_front_when_no_sealed_segment_fits_should_trim_below_its_first_segment()
 {
    let partition = primary_from(6, &[9]);
    store_hold(&partition, 7);
    assert_eq!(
        partition.link_trim(9, &hold_of_link_group()),
        Some(trim(5, Some(7))),
        "a backup may remove the front the primary lost"
    );

    let held_lower = primary_from(6, &[9]);
    store_hold(&held_lower, 2);
    assert_eq!(
        held_lower.link_trim(9, &hold_of_link_group()),
        Some(trim(2, Some(2))),
        "the hold still stops a backup below the primary's first segment"
    );

    let whole = primary_from(0, &[9]);
    store_hold(&whole, 7);
    assert_eq!(whole.link_trim(9, &hold_of_link_group()), None);
}

#[test]
fn given_a_group_the_hold_does_not_know_that_stored_an_offset_when_the_primary_judges_a_trim_should_judge_none()
 {
    let partition = primary();
    assert_eq!(
        partition.link_trim(9, &hold_of_link_group()),
        Some(trim(9, None))
    );

    partition.seed_recovered_consumer_offset(ConsumerKind::ExternalGroup, LINK_GROUP + 1, 0, 0);

    assert_eq!(partition.link_trim(9, &hold_of_link_group()), None);
}

#[test]
fn given_a_store_of_a_group_the_hold_does_not_know_in_flight_when_the_primary_judges_a_trim_should_judge_none()
 {
    let mut partition = primary();
    partition.stage_consumer_offset_upsert(
        1,
        ConsumerKind::ExternalGroup,
        LINK_GROUP + 1,
        0,
        false,
    );

    assert_eq!(partition.link_trim(9, &hold_of_link_group()), None);
}

#[compio::test]
async fn given_holds_as_judged_when_the_trim_commits_should_raise_the_trim_point() {
    let mut partition = primary();
    store_hold(&partition, 5);
    let trim = partition.link_trim(9, &hold_of_link_group()).unwrap();
    let request = partition.trim_linked_segments_request(&trim, 1).unwrap();

    Box::pin(partition.on_request(request, None)).await;
    commit_all(&mut partition).await;

    assert_eq!(partition.link_trim_point(), Some(5));
    assert!(
        partition
            .state_machine::<LinkTrim>(LINK_TRIM_MACHINE)
            .is_some()
    );
    assert_eq!(
        partition.link_trim(9, &hold_of_link_group()),
        None,
        "the committed trim reaches as far already"
    );
}

#[compio::test]
async fn given_a_hold_lower_than_judged_when_the_trim_is_admitted_should_refuse_it() {
    let mut partition = primary();
    let judged = partition.link_trim(9, &hold_of_link_group()).unwrap();
    store_hold(&partition, 2);

    let request = partition.trim_linked_segments_request(&judged, 1).unwrap();

    assert_eq!(
        refusal(&mut partition, request).await,
        IggyError::TransientNotAccepted.as_code()
    );
    assert_eq!(partition.link_trim_point(), None);
}

#[compio::test]
async fn given_a_store_of_a_hold_in_flight_when_the_trim_is_admitted_should_refuse_it() {
    let mut partition = primary();
    store_hold(&partition, 5);
    let judged = partition.link_trim(9, &hold_of_link_group()).unwrap();
    partition.stage_consumer_offset_upsert(1, ConsumerKind::ExternalGroup, LINK_GROUP, 1, false);

    let request = partition.trim_linked_segments_request(&judged, 1).unwrap();

    assert_eq!(
        refusal(&mut partition, request).await,
        IggyError::TransientNotAccepted.as_code()
    );
}

#[compio::test]
async fn given_a_hold_that_moved_back_to_nothing_pulled_when_the_trim_is_admitted_should_refuse_it()
{
    let mut partition = primary();
    store_hold(&partition, 5);
    let judged = partition.link_trim(9, &hold_of_link_group()).unwrap();
    store_hold(&partition, LINK_NOTHING_PULLED);

    let request = partition.trim_linked_segments_request(&judged, 1).unwrap();

    assert_eq!(
        refusal(&mut partition, request).await,
        IggyError::TransientNotAccepted.as_code()
    );
}

#[compio::test]
async fn given_a_hold_inside_a_sealed_segment_when_the_primary_judges_a_trim_should_stop_at_the_segment_before()
 {
    let mut partition = primary();
    store_hold(&partition, 7);
    let judged = partition.link_trim(9, &hold_of_link_group()).unwrap();
    assert_eq!(judged, trim(5, Some(7)), "the segment through 9 stays held");
    let request = partition.trim_linked_segments_request(&judged, 1).unwrap();
    Box::pin(partition.on_request(request, None)).await;
    commit_all(&mut partition).await;

    store_hold(&partition, 8);

    assert_eq!(
        partition.link_trim(9, &hold_of_link_group()),
        None,
        "a hold that moves inside the held segment lets no more leave"
    );
}

#[compio::test]
async fn given_a_copy_that_removed_its_front_when_no_trim_reached_it_should_trail_until_one_commits()
 {
    assert!(
        !primary().link_trim_trails(9),
        "a copy that keeps its front owes no trim for it"
    );
    let mut partition = primary_from(10, &[12]);
    assert!(partition.link_trim_trails(9), "no trim committed yet");

    let judged = partition.link_trim(9, &hold_of_link_group()).unwrap();
    assert_eq!(judged, trim(9, None));
    let request = partition.trim_linked_segments_request(&judged, 1).unwrap();
    Box::pin(partition.on_request(request, None)).await;
    assert!(
        partition.link_trim_trails(9),
        "a trim that waits to commit lets no backup remove the front"
    );
    commit_all(&mut partition).await;

    assert_eq!(partition.link_trim_point(), Some(9));
    assert!(!partition.link_trim_trails(9));
}

#[compio::test]
async fn given_a_trim_in_flight_when_the_primary_judges_again_should_wait_for_it() {
    let mut partition = primary();
    let judged = partition.link_trim(9, &hold_of_link_group()).unwrap();
    let request = partition.trim_linked_segments_request(&judged, 1).unwrap();
    Box::pin(partition.on_request(request, None)).await;

    assert_eq!(partition.link_trim(9, &hold_of_link_group()), None);

    commit_all(&mut partition).await;
    assert_eq!(partition.link_trim_point(), Some(9));
}
