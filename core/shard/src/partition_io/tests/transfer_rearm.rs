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

use super::*;
use server_common::tracing_capture::logged_events_while;

pub(super) async fn arm_missing_voter(
    owner: &IoTestShard,
    bus: &Rc<IggyMessageBus>,
    directory: &Path,
    namespace: IggyNamespace,
) -> PrepareHeader {
    let partitions = owner.plane.partitions();
    let mut backup = repairing_backup(bus, namespace, 0, 0);
    mark_missing(&mut backup, directory).await;
    partitions.insert(namespace, backup);
    let head = *primary_prepares(bus, namespace, 1).await[0].header();
    owner
        .on_start_view(start_view_suffix(namespace, REPAIR_VIEW, 1, 1, &[head]))
        .await;
    let partition = partitions.peek_by_ns(&namespace).unwrap();
    assert_eq!(partition.consensus().commit_max(), 1);
    assert!(partition.consensus().view_log_unproven());
    head
}

async fn mark_missing(
    backup: &mut IggyPartition<Rc<IggyMessageBus>, HeldSuperblock>,
    directory: &Path,
) {
    let path = directory.join(backup.consensus().group().to_string());
    std::fs::create_dir(&path).unwrap();
    let path = path.to_str().unwrap();
    backup.set_partition_dir(path.to_owned());
    partitions::state_transfer::mark_materialization_missing(path, 0)
        .await
        .unwrap();
    Box::pin(backup.open_persistence()).await.unwrap();
    backup.consensus().begin_storage_recovery();
}

#[compio::test]
async fn given_repeated_refusals_when_capacity_returns_should_yield_after_a_reservation_window() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(1);
    let partitions = owner.plane.partitions();
    let directory = tempfile::tempdir().unwrap();
    let [reserved, waiting] = [2, 1].map(|id| IggyNamespace::new(0, 0, id));
    for namespace in [reserved, waiting] {
        arm_missing_voter(&owner, &bus, directory.path(), namespace).await;
    }
    let yield_after = 2 + crate::STATE_TRANSFER_OFFER_EXPIRY_MULTIPLE;
    for refusal in 1..=yield_after {
        let expected = if refusal == yield_after {
            waiting
        } else {
            reserved
        };
        let nonce = partitions
            .peek_by_ns(&reserved)
            .unwrap()
            .transfer()
            .unwrap()
            .nonce;
        owner
            .on_message(transient_transfer_refusal(
                reserved,
                (REPAIR_PRIMARY, nonce),
            ))
            .await;
        let cap = crate::PARTITION_TRANSFERS_INFLIGHT_MAX;
        let slots: Vec<_> = (0..cap)
            .map(|_| partitions.try_transfer_slot(cap).unwrap())
            .collect();
        for _ in 0..2 {
            assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        }
        drop(slots);
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        assert_eq!(partitions.transfers_inflight(), 1);
        assert!(
            partitions
                .peek_by_ns(&expected)
                .unwrap()
                .transfer()
                .is_some(),
            "expected {expected:?}"
        );
    }
}

#[compio::test]
async fn given_a_lone_refused_group_when_another_arrives_should_yield_after_one_window() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let slots = partitions::TransferSlots::new(1);
    let (owner, _sender) = receiver(&bus, &slots, 0, 1);
    let partitions = owner.plane.partitions();
    let directory = tempfile::tempdir().unwrap();
    let [first, waiting] = [1, 2].map(|id| IggyNamespace::new(0, 0, id));
    arm_missing_voter(&owner, &bus, directory.path(), first).await;
    let window = crate::STATE_TRANSFER_OFFER_EXPIRY_MULTIPLE;
    let solo = window + 2;
    for refusal in 0..=solo + window {
        if refusal == solo {
            arm_missing_voter(&owner, &bus, directory.path(), waiting).await;
        }
        let nonce = partitions
            .peek_by_ns(&first)
            .unwrap()
            .transfer()
            .unwrap()
            .nonce;
        owner
            .on_message(transient_transfer_refusal(first, (REPAIR_PRIMARY, nonce)))
            .await;
        for _ in 0..2 {
            assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
            if refusal >= solo
                && partitions
                    .peek_by_ns(&waiting)
                    .unwrap()
                    .transfer()
                    .is_some()
            {
                return;
            }
        }
    }
    panic!("a group earned a longer turn without a competing request");
}

#[compio::test]
async fn given_two_empty_groups_when_a_third_arrives_after_several_turns_should_bound_its_wait() {
    const RETRY_TICKS: u32 = 1;
    const TURN_TICKS: u32 = (1 + crate::STATE_TRANSFER_OFFER_EXPIRY_MULTIPLE) * (1 + RETRY_TICKS);
    const WARMUP_TICKS: u32 = 6 * TURN_TICKS;
    let bus = Rc::new(IggyMessageBus::new(0));
    let slots = partitions::TransferSlots::new(1);
    let (owner, _sender) = receiver(&bus, &slots, 0, RETRY_TICKS);
    let partitions = owner.plane.partitions();
    let directory = tempfile::tempdir().unwrap();
    let [one, two, waiting] = [1, 2, 3].map(|id| IggyNamespace::new(0, 0, id));
    for namespace in [one, two] {
        arm_missing_voter(&owner, &bus, directory.path(), namespace).await;
    }

    for tick in 0..WARMUP_TICKS + 2 * TURN_TICKS {
        if tick == WARMUP_TICKS {
            arm_missing_voter(&owner, &bus, directory.path(), waiting).await;
        }
        if let Some((namespace, nonce)) = [one, two].into_iter().find_map(|ns| {
            let session = partitions.peek_by_ns(&ns)?.transfer()?;
            Some((ns, session.nonce))
        }) {
            owner
                .on_message(transient_transfer_refusal(
                    namespace,
                    (REPAIR_PRIMARY, nonce),
                ))
                .await;
        }
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        if partitions
            .peek_by_ns(&waiting)
            .is_some_and(|copy| copy.transfer().is_some())
        {
            return;
        }
    }
    panic!("the third group waited longer than two donor turns");
}

#[compio::test]
async fn given_more_waiters_than_reservation_ticks_when_the_source_frees_a_slot_should_claim_it() {
    let groups = crate::STATE_TRANSFER_OFFER_EXPIRY_MULTIPLE as usize + 2;
    Box::pin(claim_free_slot(groups, 1, 1, (1, 1), false)).await;
}

#[compio::test]
async fn given_a_group_with_nothing_committed_when_others_have_data_should_yield_the_reservation() {
    let groups = crate::STATE_TRANSFER_OFFER_EXPIRY_MULTIPLE as usize + 2;
    Box::pin(claim_free_slot(groups, 1, 1, (1, 1), true)).await;
}

#[compio::test]
async fn given_a_faster_donor_when_two_groups_retry_should_break_alternating_reservations() {
    const DONOR_TICKS: usize = 6;
    Box::pin(claim_free_slot(2, 1, 1, (DONOR_TICKS, 1), false)).await;
}

#[compio::test]
async fn given_three_groups_when_retrying_at_the_default_interval_should_outlive_the_previous_reservation()
 {
    Box::pin(claim_free_slot(
        3,
        1,
        partitions::REPAIR_RETRY_TICKS,
        (1, 1),
        false,
    ))
    .await;
}

#[compio::test]
async fn given_two_receivers_sharing_one_slot_when_the_donor_ticks_faster_should_claim_the_slot() {
    const DONOR_TICKS: usize = 6;
    Box::pin(claim_free_slot(2, 2, 1, (DONOR_TICKS, 1), false)).await;
}

#[compio::test]
async fn given_three_groups_when_the_donor_ticks_slower_should_claim_the_slot() {
    for clocks in [(2, 3), (1, 3)] {
        Box::pin(claim_free_slot(
            3,
            1,
            partitions::REPAIR_RETRY_TICKS,
            clocks,
            false,
        ))
        .await;
    }
}

pub(super) fn receiver(
    bus: &Rc<IggyMessageBus>,
    slots: &partitions::TransferSlots,
    id: u16,
    retry: u32,
) -> (IoTestShard, TaggedSender) {
    let (owner, sender) = test_owner_with_slots(
        bus,
        None,
        (None, None),
        |_| {},
        Some((ShardId::new(id), slots.clone())),
    );
    owner.set_repair_retry_ticks(retry);
    (owner, sender)
}

#[compio::test]
async fn given_two_empty_groups_when_another_shard_waits_should_pass_the_donor_to_it() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let slots = partitions::TransferSlots::new(1);
    let (first, _first_sender) = receiver(&bus, &slots, 0, 1);
    let (second, _second_sender) = receiver(&bus, &slots, 1, 1);
    let directory = tempfile::tempdir().unwrap();
    let [one, two, waiting] = [1, 2, 3].map(|id| IggyNamespace::new(0, 0, id));
    for (owner, ns) in [(&first, one), (&first, two), (&second, waiting)] {
        arm_missing_voter(owner, &bus, directory.path(), ns).await;
    }
    for _ in 0..=crate::STATE_TRANSFER_OFFER_EXPIRY_MULTIPLE {
        for ns in [one, two] {
            if let Some(nonce) = first
                .plane
                .partitions()
                .peek_by_ns(&ns)
                .unwrap()
                .transfer()
                .map(|session| session.nonce)
            {
                first
                    .on_message(transient_transfer_refusal(ns, (REPAIR_PRIMARY, nonce)))
                    .await;
            }
        }
        for owner in [&first, &second] {
            assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        }
        if second
            .plane
            .partitions()
            .peek_by_ns(&waiting)
            .unwrap()
            .transfer()
            .is_some()
        {
            return;
        }
    }
    panic!("the shard with two empty groups reclaimed every donor turn");
}

#[compio::test]
async fn given_a_queued_receiver_when_two_slots_free_should_leave_one_for_another_shard() {
    const CAP: usize = 2;
    let bus = Rc::new(IggyMessageBus::new(0));
    let slots = partitions::TransferSlots::new(CAP);
    let (first, _first_sender) = receiver(&bus, &slots, 0, 1);
    let (second, _second_sender) = receiver(&bus, &slots, 1, 1);
    let partitions = first.plane.partitions();
    let held = [(); CAP].map(|()| partitions.try_transfer_slot(CAP).unwrap());
    let directory = tempfile::tempdir().unwrap();
    let [waiting, other] = [1, 2].map(|id| IggyNamespace::new(0, 0, id));
    arm_missing_voter(&second, &bus, directory.path(), waiting).await;
    for _ in 0..2 {
        assert!(second.tick_partitions(&mut Vec::new()).await.is_none());
    }

    drop(held);
    let _spare = partitions
        .try_recovery_slot(CAP, REPAIR_NEXT_PEER, other)
        .expect("one free slot beyond the queued receiver");
    assert!(second.tick_partitions(&mut Vec::new()).await.is_none());
    assert!(
        second
            .plane
            .partitions()
            .peek_by_ns(&waiting)
            .unwrap()
            .transfer()
            .is_some()
    );
}

#[compio::test]
async fn given_a_queued_receiver_when_it_retires_should_release_its_place_at_the_donor() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let slots = partitions::TransferSlots::new(1);
    let (first, _first_sender) = receiver(&bus, &slots, 0, 1);
    let partitions = first.plane.partitions();
    let [active, waiting] = [1, 2].map(|id| IggyNamespace::new(0, 0, id));
    let claim = || partitions.try_recovery_slot(1, REPAIR_PRIMARY, active);
    for tombstone in [true, false] {
        let held = claim().unwrap();
        let (second, _second_sender) = receiver(&bus, &slots, 1, 1);
        let directory = tempfile::tempdir().unwrap();
        arm_missing_voter(&second, &bus, directory.path(), waiting).await;
        assert!(second.tick_partitions(&mut Vec::new()).await.is_none());
        drop(held);
        assert!(claim().is_none(), "the waiting shard should be next");
        if tombstone {
            second.plane.partitions().tombstone(waiting);
            assert!(second.tick_partitions(&mut Vec::new()).await.is_none());
        } else {
            drop(second);
        }
        assert!(
            claim().is_some(),
            "a retired shard must not block the donor"
        );
    }
}

async fn claim_free_slot(
    groups: usize,
    receivers: usize,
    retry: u32,
    (donor_ticks, receiver_ticks): (usize, usize),
    first_empty: bool,
) {
    let bus = Rc::new(IggyMessageBus::new(0));
    let slots = partitions::TransferSlots::new(1);
    let owners: Vec<_> = (0..receivers)
        .map(|id| receiver(&bus, &slots, u16::try_from(id).unwrap(), retry))
        .collect();
    let (source, _source_sender) = one_transfer_slot_owner(&bus);
    source.set_repair_retry_ticks(retry);
    let directory = tempfile::tempdir().unwrap();
    let voters: Vec<_> = (1..=groups)
        .rev()
        .enumerate()
        .map(|(index, id)| (&owners[index % receivers].0, IggyNamespace::new(0, 0, id)))
        .collect();
    for &(owner, namespace) in &voters {
        arm_missing_voter(owner, &bus, directory.path(), namespace).await;
    }
    let window = (crate::STATE_TRANSFER_OFFER_EXPIRY_MULTIPLE * retry) as usize;
    let release = groups * window / 2;
    let mut refused_empty = false;
    for tick in 0..release + 4 * window + groups * 2 {
        if tick < release && !(first_empty && tick == 0) {
            serve_partition_offer(&source, IggyNamespace::new(0, 0, 0).inner(), false);
        } else {
            source.state_transfer_offers.borrow_mut().clear();
        }
        for _ in tick * donor_ticks / receiver_ticks..(tick + 1) * donor_ticks / receiver_ticks {
            source.plane.partitions().tick_clock().advance();
            source.expire_idle_state_transfer_offers();
        }
        if let Some((owner, namespace, nonce)) = voters.iter().find_map(|&(owner, ns)| {
            let partition = owner.plane.partitions().peek_by_ns(&ns)?;
            Some((owner, ns, partition.transfer()?.nonce))
        }) {
            if source.admit_partition_transfer(namespace.inner()) {
                if first_empty && namespace == voters[0].1 {
                    refused_empty = true;
                } else {
                    assert!(tick >= release);
                    assert_eq!(refused_empty, first_empty);
                    return;
                }
            }
            owner
                .on_message(transient_transfer_refusal(
                    namespace,
                    (REPAIR_PRIMARY, nonce),
                ))
                .await;
        }
        for (owner, _) in &owners {
            assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        }
    }
    panic!(
        "no group claimed the slot at {donor_ticks} donor ticks per {receiver_ticks} receiver ticks"
    );
}

#[compio::test]
async fn given_one_receive_slot_when_two_sources_keep_refusing_should_try_the_third_source() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(1);
    let partitions = owner.plane.partitions();
    let cap = crate::PARTITION_TRANSFERS_INFLIGHT_MAX;
    let _occupied: Vec<_> = (1..cap)
        .map(|_| partitions.try_transfer_slot(cap).unwrap())
        .collect();
    try_third_source(&bus, &[&owner], [TransferNeed::Missing; 3]).await;
}

#[compio::test]
async fn given_one_shared_slot_when_two_sources_keep_refusing_should_try_another_shards_source() {
    Box::pin(try_other_shard(
        TransferNeed::Missing,
        TransferNeed::Missing,
    ))
    .await;
}

#[compio::test]
async fn given_a_live_gap_when_another_shard_is_first_should_keep_its_retry_and_receive_turn() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let slots = partitions::TransferSlots::new(1);
    let (first, _first_sender) = receiver(&bus, &slots, 0, 1);
    let (second, _second_sender) = receiver(&bus, &slots, 1, 1);
    let held = first.plane.partitions().try_transfer_slot(1).unwrap();
    let [one, two] = [1, 2].map(|id| IggyNamespace::new(0, 0, id));
    for (owner, ns) in [(&first, one), (&second, two)] {
        let mut backup = repairing_backup(&bus, ns, 0, 1);
        backup.set_repair(None);
        backup.schedule_transfer_rearm(REPAIR_PRIMARY, 0);
        owner.plane.partitions().insert(ns, backup);
        for _ in 0..2 {
            assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        }
    }

    let waiting = || second.plane.partitions().peek_by_ns(&two).unwrap();
    let deadline = waiting().transfer_rearm.unwrap().retry_at;
    drop(held);
    for _ in 0..3 {
        let (result, events) = logged_events_while(second.tick_partitions(&mut Vec::new())).await;
        assert!(result.is_none());
        assert!(
            !events
                .iter()
                .any(|event| event.field("message") == Some("state transfer stage")),
            "a queued journal gap changed stage: {events:?}"
        );
        assert_eq!(waiting().transfer_rearm.unwrap().retry_at, deadline);
        assert_eq!(
            waiting().consensus().state_transfer_stage(),
            StateTransferStage::Idle
        );
    }
    assert!(
        second
            .metrics()
            .scrape()
            .contains("partition_transfer_slot_deferrals_total 1")
    );
    assert!(first.tick_partitions(&mut Vec::new()).await.is_none());
    let partitions = first.plane.partitions();
    assert!(partitions.peek_by_ns(&one).unwrap().transfer().is_some());
    drop(partitions.remove(&one));
    assert!(partitions.try_transfer_slot(1).is_none());
    assert!(second.tick_partitions(&mut Vec::new()).await.is_none());
    assert!(waiting().transfer().is_some());
    assert_eq!(
        waiting().consensus().state_transfer_stage(),
        StateTransferStage::AwaitingTarget
    );
}

#[compio::test]
async fn given_one_shared_slot_when_live_repairs_retry_should_admit_another_shards_missing_copy() {
    Box::pin(try_other_shard(
        TransferNeed::JournalGap,
        TransferNeed::Missing,
    ))
    .await;
}

#[compio::test]
async fn given_one_shared_slot_when_missing_copies_retry_should_admit_another_shards_live_repair() {
    Box::pin(try_other_shard(
        TransferNeed::Missing,
        TransferNeed::JournalGap,
    ))
    .await;
}

#[derive(Clone, Copy)]
enum TransferNeed {
    Missing,
    JournalGap,
}

async fn try_other_shard(retrying: TransferNeed, waiting: TransferNeed) {
    let bus = Rc::new(IggyMessageBus::new(0));
    let slots = partitions::TransferSlots::new(1);
    let (first, _first_sender) = receiver(&bus, &slots, 0, 1);
    let (second, _second_sender) = receiver(&bus, &slots, 1, 1);
    try_third_source(&bus, &[&first, &second], [retrying, retrying, waiting]).await;
}

async fn try_third_source(
    bus: &Rc<IggyMessageBus>,
    receivers: &[&IoTestShard],
    needs: [TransferNeed; 3],
) {
    const MEMBERS: u8 = 4;
    let directory = tempfile::tempdir().unwrap();
    let sources = [REPAIR_PRIMARY, REPAIR_NEXT_PEER, MEMBERS - 1];
    let voters = [1, 2, 3].map(|id| IggyNamespace::new(0, 0, id));
    let first = receivers[0];
    let owners = [first, first, *receivers.last().unwrap()];
    for (index, namespace) in voters.into_iter().enumerate() {
        let peer = sources[index];
        let mut backup = repairing_replica(bus, namespace, (REPAIR_BACKUP, MEMBERS), peer, 0, 0);
        match needs[index] {
            TransferNeed::Missing => mark_missing(&mut backup, directory.path()).await,
            TransferNeed::JournalGap => {
                backup.set_repair(None);
                backup.consensus().advance_commit_max(1);
            }
        }
        backup
            .consensus()
            .observe_primary(u32::from(MEMBERS + peer), peer);
        assert_eq!(backup.consensus().primary_hint(), Some(peer));
        backup.schedule_transfer_rearm(peer, 0);
        owners[index].plane.partitions().insert(namespace, backup);
    }
    for _ in 0..voters.len() * 2 {
        for owner in receivers {
            assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        }
        let (namespace, peer, nonce) = voters
            .iter()
            .zip(owners)
            .find_map(|(&ns, owner)| {
                let session = owner.plane.partitions().peek_by_ns(&ns)?.transfer()?;
                Some((ns, session.peer, session.nonce))
            })
            .expect("one free receiver");
        if namespace == voters[2] {
            assert_eq!(peer, sources[2]);
            return;
        }
        first
            .on_message(transient_transfer_refusal(namespace, (peer, nonce)))
            .await;
    }
    panic!("the third source never received a request");
}

#[compio::test]
async fn given_two_tiered_retries_when_the_store_is_down_should_let_another_shard_recover() {
    for donor in [REPAIR_PRIMARY, REPAIR_NEXT_PEER] {
        Box::pin(recover_while_store_is_down(donor)).await;
    }
}

async fn recover_while_store_is_down(donor: u8) {
    let bus = Rc::new(IggyMessageBus::new(0));
    let slots = partitions::TransferSlots::new(1);
    let (first, _first_sender) = receiver(&bus, &slots, 0, 1);
    let (second, _second_sender) = receiver(&bus, &slots, 1, 1);
    first
        .plane
        .metadata()
        .applied_frontier()
        .set_tiered_storage_ready(false);
    let directory = tempfile::tempdir().unwrap();
    let held = first.plane.partitions().try_transfer_slot(1).unwrap();
    let [one, two, local] = [1, 2, 3].map(|id| IggyNamespace::new(0, 0, id));
    for (ns, delay) in [(one, 0), (two, 1)] {
        let mut backup = learner_copy(&bus, ns);
        mark_missing(&mut backup, directory.path()).await;
        backup.consensus().init();
        backup.consensus().advance_commit_max(1);
        backup.set_runtime_options(TopicRuntimeOptions {
            tiered_storage: true,
            ..Default::default()
        });
        backup.schedule_transfer_rearm(REPAIR_PRIMARY, delay);
        first.plane.partitions().insert(ns, backup);
    }
    let mut backup = repairing_backup(&bus, local, 0, 0);
    mark_missing(&mut backup, directory.path()).await;
    backup.schedule_transfer_rearm(donor, 0);
    second.plane.partitions().insert(local, backup);
    for owner in [&first, &second] {
        for _ in 0..2 {
            assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        }
    }
    drop(held);
    assert!(first.tick_partitions(&mut Vec::new()).await.is_none());
    assert_eq!(first.plane.partitions().transfers_inflight(), 0);
    assert!(second.tick_partitions(&mut Vec::new()).await.is_none());
    assert!(
        second
            .plane
            .partitions()
            .peek_by_ns(&local)
            .unwrap()
            .transfer()
            .is_some(),
        "tiered retries blocked recovery from donor {donor} while the store was down"
    );
}

#[compio::test]
async fn given_a_fenced_receiver_when_the_pump_runs_should_release_its_source() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let partitions = owner.plane.partitions();
    let directory = tempfile::tempdir().unwrap();
    let [retiring, waiting] = [3, 4].map(|id| IggyNamespace::new(0, 0, id));
    arm_missing_voter(&owner, &bus, directory.path(), retiring).await;
    partitions.fence(retiring, 0);
    assert_eq!(partitions.transfers_inflight(), 1);
    assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    assert_eq!(partitions.transfers_inflight(), 0);
    arm_missing_voter(&owner, &bus, directory.path(), waiting).await;
    assert!(
        partitions
            .peek_by_ns(&waiting)
            .unwrap()
            .transfer()
            .is_some()
    );
}

#[compio::test]
async fn given_a_tombstoned_receiver_when_deletion_stalls_should_release_capacity_for_its_source() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let partitions = owner.plane.partitions();
    let directory = tempfile::tempdir().unwrap();
    let [retiring, waiting] = [3, 4].map(|id| IggyNamespace::new(0, 0, id));
    arm_missing_voter(&owner, &bus, directory.path(), retiring).await;
    assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    assert!(partitions.recovery_at_capacity(1));
    assert_eq!(owner.metrics().partitions_storage_recovering_value(), 1);
    partitions.tombstone(retiring);
    assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    assert_eq!(partitions.transfers_inflight(), 0);
    assert!(!partitions.recovery_at_capacity(1));
    assert_eq!(owner.metrics().partitions_storage_recovering_value(), 0);
    arm_missing_voter(&owner, &bus, directory.path(), waiting).await;
    assert!(
        partitions
            .peek_by_ns(&waiting)
            .unwrap()
            .transfer()
            .is_some()
    );
}

#[compio::test]
async fn given_a_refused_transfer_when_retry_is_blocked_should_count_one_local_deferral() {
    for same_source in [false, true] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let (owner, _sender) = test_owner(&bus, None);
        owner.set_repair_retry_ticks(1);
        let partitions = owner.plane.partitions();
        let directory = tempfile::tempdir().unwrap();
        let [retry, other] = [3, 4].map(|id| IggyNamespace::new(0, 0, id));
        arm_missing_voter(&owner, &bus, directory.path(), retry).await;
        let nonce = partitions
            .peek_by_ns(&retry)
            .unwrap()
            .transfer()
            .unwrap()
            .nonce;
        owner
            .on_message(transient_transfer_refusal(retry, (REPAIR_PRIMARY, nonce)))
            .await;
        let cap = crate::PARTITION_TRANSFERS_INFLIGHT_MAX;
        let slots = if same_source {
            vec![
                partitions
                    .try_recovery_slot(cap, REPAIR_PRIMARY, other)
                    .unwrap(),
            ]
        } else {
            (0..cap)
                .map(|_| partitions.try_transfer_slot(cap).unwrap())
                .collect()
        };
        assert_eq!(stall_rounds(&owner, retry, 1).await, [(None, None)]);
        assert!(
            owner
                .metrics()
                .scrape()
                .contains("partition_transfer_slot_deferrals_total 0")
        );
        assert_eq!(stall_rounds(&owner, retry, 3).await, [(None, None); 3]);
        assert!(
            owner
                .metrics()
                .scrape()
                .contains("partition_transfer_slot_deferrals_total 1")
        );
        drop(slots);
        assert_eq!(
            stall_rounds(&owner, retry, 1).await,
            [(None, Some(REPAIR_PRIMARY))]
        );
    }
}

#[compio::test]
async fn given_missing_voters_when_a_source_is_busy_should_park_and_wake_in_order() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let partitions = owner.plane.partitions();
    let directory = tempfile::tempdir().unwrap();
    let voters = [4, 3, 2, 1].map(|id| IggyNamespace::new(0, 0, id));
    let [first, cancelled, second, third] = voters;
    for namespace in voters {
        arm_missing_voter(&owner, &bus, directory.path(), namespace).await;
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    }
    assert_eq!(partitions.transfers_inflight(), 1);
    let mut due = Vec::new();
    partitions.due_namespaces(owner.ticks() + 1, bus.monotonic_micros(), &mut due);
    due.retain(|namespace| voters.contains(namespace));
    assert_eq!(due, [first]);
    assert!(partitions.recovery_at_capacity(voters.len()));
    drop(partitions.remove(&cancelled));
    assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    assert!(partitions.recovery_at_capacity(3));
    assert!(!partitions.recovery_at_capacity(4));
    let held = partitions.remove(&first).unwrap();
    assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    assert!(!partitions.recovery_at_capacity(3));
    assert!(partitions.peek_by_ns(&second).unwrap().transfer().is_none());
    drop(held);
    assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    assert!(partitions.peek_by_ns(&second).unwrap().transfer().is_some());
    assert!(partitions.peek_by_ns(&third).unwrap().transfer().is_none());
    owner.set_repair_retry_ticks(1);
    for _ in 0..=consensus::STATE_TRANSFER_MAX_STALL_RETRIES {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    }
    let retry = partitions
        .peek_by_ns(&second)
        .unwrap()
        .transfer_rearm
        .unwrap();
    assert_eq!(retry.peer, REPAIR_NEXT_PEER);
    assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    assert!(partitions.peek_by_ns(&third).unwrap().transfer().is_some());
    while owner.ticks() < retry.retry_at {
        assert!(partitions.peek_by_ns(&second).unwrap().transfer().is_none());
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    }
    let resumed = partitions.peek_by_ns(&second).unwrap();
    assert_eq!(resumed.transfer().unwrap().peer, REPAIR_NEXT_PEER);
}

#[compio::test]
async fn given_a_queued_voter_when_a_new_primary_takes_over_should_wake_and_leave_the_old_queue() {
    const NEW_VIEW: u32 = 3;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let partitions = owner.plane.partitions();
    let directory = tempfile::tempdir().unwrap();
    let [first, moving, waiting] = [3, 2, 1].map(|id| IggyNamespace::new(0, 0, id));
    arm_missing_voter(&owner, &bus, directory.path(), first).await;
    let head = arm_missing_voter(&owner, &bus, directory.path(), moving).await;
    assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    arm_missing_voter(&owner, &bus, directory.path(), waiting).await;
    assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());

    owner
        .on_start_view(start_view_suffix(moving, NEW_VIEW, 1, 1, &[head]))
        .await;
    assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    let moved = partitions.peek_by_ns(&moving).unwrap();
    assert_eq!(moved.consensus().view(), NEW_VIEW);
    assert_eq!(moved.transfer().unwrap().peer, REPAIR_NEXT_PEER);
    assert!(moved.consensus().view_log_unproven());
    assert!(
        partitions
            .peek_by_ns(&waiting)
            .unwrap()
            .transfer()
            .is_none()
    );

    drop(partitions.remove(&first));
    assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    let resumed = partitions.peek_by_ns(&waiting).unwrap();
    assert_eq!(resumed.transfer().unwrap().peer, REPAIR_PRIMARY);
}

#[compio::test]
async fn given_a_voter_missing_its_data_when_slots_fill_should_retry_without_another_view_probe() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(1);
    let namespace = IggyNamespace::new(0, 0, 3);
    let mut backup = repairing_backup(&bus, namespace, 0, 0);
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().to_str().unwrap();
    backup.set_partition_dir(path.to_owned());
    partitions::state_transfer::mark_materialization_missing(path, 0)
        .await
        .unwrap();
    Box::pin(backup.open_persistence()).await.unwrap();
    assert!(backup.requires_state_transfer());
    backup.consensus().init();
    let partitions = owner.plane.partitions();
    partitions.insert(namespace, backup);
    let cap = crate::PARTITION_TRANSFERS_INFLIGHT_MAX;
    let slots: Vec<_> = (0..cap)
        .map(|_| partitions.try_transfer_slot(cap).unwrap())
        .collect();
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    owner
        .arm_partition_transfer(partition, REPAIR_PRIMARY)
        .await;
    assert!(partition.transfer_rearm.is_some());
    assert!(partition.consensus().is_transferring());
    assert!(partition.repair().is_none());
    assert_eq!(stall_rounds(&owner, namespace, 3).await, [(None, None); 3]);
    let waiting = partitions.get_by_ns(&namespace).unwrap();
    assert!(waiting.requires_state_transfer());
    assert!(waiting.consensus().is_normal());
    assert!(waiting.consensus().is_transferring());
    assert!(waiting.transfer_rearm.unwrap().retry_at <= owner.ticks());
    drop(slots);
    assert_eq!(
        stall_rounds(&owner, namespace, 1).await,
        [(None, Some(REPAIR_PRIMARY))]
    );
    assert!(
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .transfer_rearm
            .is_none()
    );
}

fn learner_copy(
    bus: &Rc<IggyMessageBus>,
    namespace: IggyNamespace,
) -> IggyPartition<Rc<IggyMessageBus>, HeldSuperblock> {
    let members = ReplicaSet::all(3);
    let learner = Learner {
        node: 4,
        incarnation: StorageIncarnation::from(1),
    };
    let consensus = VsrConsensus::learner(
        1,
        learner.node,
        GroupConfiguration::derived(members),
        LearnerSet::new(&members, &[learner]).unwrap(),
        namespace.inner(),
        Rc::clone(bus),
        LocalPipeline::new(),
        ConsensusClock::system(),
    )
    .unwrap();
    IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        IggyByteSize::from(SEGMENT_BYTES),
    )
}

#[compio::test]
async fn given_a_silent_primary_when_a_learner_waits_for_a_slot_should_sleep_past_its_heartbeat() {
    const HEARTBEAT_TICKS: u64 = 2;
    let bus = Rc::new(IggyMessageBus::new(0));
    let slots = partitions::TransferSlots::new(1);
    let (owner, _sender) = receiver(&bus, &slots, 0, 1);
    let partitions = owner.plane.partitions();
    let held = partitions.try_transfer_slot(1).unwrap();
    let namespace = IggyNamespace::new(0, 0, 3);
    let mut learner = learner_copy(&bus, namespace);
    let directory = tempfile::tempdir().unwrap();
    mark_missing(&mut learner, directory.path()).await;
    learner
        .consensus()
        .set_normal_heartbeat_ticks(HEARTBEAT_TICKS);
    learner.consensus().init();
    learner.consensus().advance_commit_max(1);
    learner.schedule_transfer_rearm(0, 1);
    let slot = partitions.insert(namespace, learner);
    for _ in 0..=HEARTBEAT_TICKS {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    }
    assert!(partitions.sleeper(*slot, owner.ticks() + 1).is_some());
    drop(held);
    assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    assert!(
        partitions
            .peek_by_ns(&namespace)
            .unwrap()
            .transfer()
            .is_some()
    );
}

#[compio::test]
async fn given_a_learner_awaiting_a_target_after_a_refusal_when_its_retry_is_due_should_request_the_transfer_again()
 {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(1);
    let namespace = IggyNamespace::new(0, 0, 3);
    let partitions = owner.plane.partitions();
    partitions.insert(namespace, learner_copy(&bus, namespace));
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().to_str().unwrap();
    partition.set_partition_dir(path.to_owned());
    partitions::state_transfer::mark_materialization_missing(path, 0)
        .await
        .unwrap();
    Box::pin(partition.open_persistence()).await.unwrap();
    assert!(partition.requires_state_transfer());
    partition.consensus().init();
    partition.consensus().advance_commit_max(1);
    owner.arm_partition_transfer(partition, 0).await;
    let nonce = partition.transfer().unwrap().nonce;
    owner
        .on_message(transient_transfer_refusal(namespace, (0, nonce)))
        .await;
    assert!(
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .transfer()
            .is_none()
    );

    assert_eq!(stall_rounds(&owner, namespace, 1).await, [(None, None)]);
    assert_eq!(partitions.transfers_inflight(), 0);
    assert!(partitions.recovery_at_capacity(1));
    assert!(!partitions.recovery_at_capacity(2));
    assert_eq!(owner.metrics().partitions_storage_recovering_value(), 0);
    assert_eq!(stall_rounds(&owner, namespace, 1).await, [(None, Some(0))]);
    assert_ne!(
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .transfer()
            .unwrap()
            .nonce,
        nonce
    );
}

/// The order a lagging backup saw under load. Its repair peer had evicted
/// the bottom of the window, so the reply carried `RangeEvicted` and then
/// ops above a hole. The backup armed a transfer, the peer refused it as
/// transient, and the live stream then delivered the hole. The live
/// prepares must fill the hole and carry the head over the run that repair
/// journaled, and the scheduled re-arm must not start a transfer while the
/// commit walk catches up.
#[compio::test]
async fn given_repair_above_a_hole_when_the_live_stream_fills_it_should_need_no_transfer() {
    /// Committed and applied before the repair round.
    const APPLIED: u64 = 4;
    /// The lowest op the repair peer still retains, so the hole
    /// `APPLIED + 1..RETAINED_FROM` is 28 ops long.
    const RETAINED_FROM: u64 = APPLIED + 29;
    /// The end of the one chunk the peer serves from `RETAINED_FROM`.
    const SERVED_THROUGH: u64 = RETAINED_FROM + crate::REPAIR_CHUNK_MAX - 1;
    /// The group head and commit point: four bounded commit walks above
    /// `APPLIED`, so the re-arm comes due while the walk still runs.
    const HEAD: u64 = APPLIED + 4 * partitions::COMMIT_WALK_OPS_MAX as u64;
    const NONCE: u128 = 1;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (mut owner, _sender) = test_owner(&bus, None);
    owner.partition_consensus.replica_count = 3;
    owner.set_repair_retry_ticks(1);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, HEAD).await;
    let applied = usize::try_from(APPLIED).unwrap();
    let mut backup = repairing_backup(&bus, namespace, 0, 0);
    backup.set_repair(None);
    for prepare in &prepares[..applied] {
        backup.on_replicate(prepare.clone()).await;
    }
    backup.consensus().advance_commit_max(APPLIED);
    backup
        .commit_journal(owner.plane.partitions().config())
        .await;
    assert_eq!(backup.consensus().commit_min(), APPLIED);
    backup.consensus().advance_commit_max(HEAD);
    backup.set_repair(Some(RepairSession {
        nonce: NONCE,
        view: REPAIR_VIEW,
        from_op: APPLIED + 1,
        commit_to_op: HEAD,
        fetch_to_op: HEAD,
        floor: None,
        peer: REPAIR_PRIMARY,
        idle_ticks: 0,
        floor_pulled_from: 0,
        requested_from: Some(APPLIED + 1),
    }));
    owner.plane.partitions().remove(&namespace).unwrap();
    owner.plane.partitions().insert(namespace, backup);

    let evicted = repair_done(namespace, REPAIR_PRIMARY, NONCE, RETAINED_FROM).transmute_header(
        |done, header: &mut RepairRangeReplyHeader| {
            *header = done;
            header.command = Command::RangeEvicted;
            header.seal();
        },
    );
    owner.on_repair_range_reply(&evicted).await;
    for op in RETAINED_FROM..=SERVED_THROUGH {
        let prepare = prepares[usize::try_from(op - 1).unwrap()].clone();
        owner.on_repair_prepare(as_repair_prepare(prepare)).await;
    }
    owner
        .on_repair_range_reply(&repair_done(
            namespace,
            REPAIR_PRIMARY,
            NONCE,
            SERVED_THROUGH,
        ))
        .await;
    let transfer_nonce = {
        let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
        partition
            .transfer()
            .expect("the floor the peer evicted past arms a transfer")
            .nonce
    };
    let refusal = Message::<StateTransferTargetHeader>::new(size_of::<StateTransferTargetHeader>())
        .transmute_header(|_, header: &mut StateTransferTargetHeader| {
            header.command = Command::StateTransferTarget;
            header.size = u32::try_from(size_of::<StateTransferTargetHeader>()).unwrap();
            header.cluster = 1;
            header.group = namespace.inner();
            header.replica = REPAIR_PRIMARY;
            header.nonce = transfer_nonce;
            header.unavailable_transient = 1;
            header.seal();
        });
    owner
        .on_message(MessageBag::StateTransferTarget(refusal))
        .await;
    {
        let partition = owner.plane.partitions().get_mut_by_ns(&namespace).unwrap();
        assert!(partition.transfer().is_none());
        assert!(partition.transfer_rearm.is_some());
        for prepare in &prepares[applied..] {
            partition.on_replicate(prepare.clone()).await;
        }
        assert_eq!(
            partition.held_through(),
            HEAD,
            "the live stream must fill the hole below the repaired run"
        );
        assert_eq!(partition.consensus().sequencer().current_sequence(), HEAD);
    }

    let rounds = usize::try_from(HEAD - APPLIED).unwrap() / partitions::COMMIT_WALK_OPS_MAX + 1;
    let observed = stall_rounds(&owner, namespace, rounds).await;

    assert!(
        observed.iter().all(|(_, transfer)| transfer.is_none()),
        "a journal that holds every committed op needs no transfer: {observed:?}"
    );
    let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
    assert_eq!(partition.consensus().commit_min(), HEAD);
    assert!(partition.transfer_rearm.is_none());
}

/// A live copy of an op that repair journaled above a hole leaves the head
/// below the hole. A head above a hole can win a view change that this
/// replica cannot walk.
#[compio::test]
async fn given_repaired_op_above_a_hole_when_its_live_copy_arrives_should_keep_the_head_below_the_hole()
 {
    let bus = Rc::new(IggyMessageBus::new(0));
    let namespace = IggyNamespace::new(0, 0, 0);
    let (mut backup, [below, _, above]) =
        Box::pin(backup_with_repaired_op_above_a_hole(&bus, namespace)).await;

    backup.on_replicate(above).await;

    assert_eq!(
        backup.consensus().sequencer().current_sequence(),
        below.header().op,
        "the head must stay below the hole"
    );
}

/// A live prepare that fills a hole below a repaired op carries offsets
/// below the dirty offset, so only its link to the entry below it shows
/// that it belongs to this log. A copy with another parent stays out of the
/// journal, and the chained copy then fills the hole.
#[compio::test]
async fn given_hole_below_a_repaired_op_when_a_live_prepare_does_not_chain_to_it_should_not_journal_it()
 {
    let bus = Rc::new(IggyMessageBus::new(0));
    let namespace = IggyNamespace::new(0, 0, 0);
    let (mut backup, [_, hole, _]) =
        Box::pin(backup_with_repaired_op_above_a_hole(&bus, namespace)).await;
    let op = hole.header().op;
    let unchained = hole
        .clone()
        .transmute_header(|original, header: &mut PrepareHeader| {
            *header = original;
            header.parent = !original.parent;
            header.checksum = header.identity_checksum();
        });

    backup.on_replicate(unchained).await;
    let unchained_journaled = backup.log.journal().inner.holds_op(op);
    backup.on_replicate(hole).await;

    assert_eq!(
        (unchained_journaled, backup.log.journal().inner.holds_op(op)),
        (false, true),
        "(unchained copy journaled, chained copy journaled)"
    );
}

/// A backup that journaled the first of three ops from the live stream and
/// the third from repair, so the second is a hole below a repaired op.
/// Returned with the three prepares.
async fn backup_with_repaired_op_above_a_hole(
    bus: &Rc<IggyMessageBus>,
    namespace: IggyNamespace,
) -> (
    IggyPartition<Rc<IggyMessageBus>, HeldSuperblock>,
    [Message<PrepareHeader>; 3],
) {
    let mut prepares = primary_prepares(bus, namespace, 3).await;
    let above = prepares.pop().unwrap();
    let hole = prepares.pop().unwrap();
    let below = prepares.pop().unwrap();
    let mut backup = repairing_backup(bus, namespace, 0, above.header().op);
    backup.on_replicate(below.clone()).await;
    backup.apply_repaired_prepare(above.clone()).await;
    assert!(
        backup.log.journal().inner.holds_op(above.header().op),
        "repair journals the op above the hole"
    );
    (backup, [below, hole, above])
}

/// A rotation that the live-session ceiling refuses opens no session, so
/// it does not count toward the ring. The detector re-arms the primary
/// later, and the ring still reaches the other backup before it converts.
#[compio::test]
async fn given_rotation_refused_at_session_ceiling_when_ring_resumes_should_ask_next_peer_before_transfer()
 {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(1);
    owner.set_repair_gap_debounce_ticks(REPAIR_GAP_DEBOUNCE_TICKS_MIN);
    let namespace = IggyNamespace::new(0, 0, 0);
    owner.plane.partitions().insert(
        namespace,
        repairing_backup(&bus, namespace, LAGGING_COMMIT_MIN, LAGGING_COMMIT_MAX),
    );
    let budget = REPAIR_MAX_STALL_RETRIES as usize;
    let mut expected = vec![(Some(REPAIR_PRIMARY), None); budget];
    expected.extend(vec![(None, None); REPAIR_GAP_DEBOUNCE_TICKS_MIN as usize]);
    expected.extend(vec![(Some(REPAIR_PRIMARY), None); budget + 1]);
    expected.extend(vec![(Some(REPAIR_NEXT_PEER), None); budget + 1]);
    expected.push((None, Some(REPAIR_PRIMARY)));

    let mut observed = stall_rounds(&owner, namespace, budget).await;
    // Other sessions fill the ceiling, for the sweep of the rotation only:
    // the rotation hands the slot of its dropped session to the successor,
    // and each sweep republishes the tally.
    owner
        .partition_repairs_inflight
        .set(PARTITION_REPAIRS_INFLIGHT_MAX + 1);
    observed.extend(stall_rounds(&owner, namespace, expected.len() - budget).await);

    assert_eq!(
        observed, expected,
        "a rotation refused at the ceiling must not spend the ring"
    );
}

/// Other groups hold every other session slot across sweeps, so the
/// shard stays at its live-session ceiling while this backup holds a
/// session. Each rotation hands the slot of the session it drops to its
/// successor, so the ring reaches the other backup and converts at the
/// pace of a shard below its ceiling.
#[compio::test]
async fn given_sustained_session_ceiling_when_backup_spends_the_ring_should_ask_next_peer_then_transfer()
 {
    const OTHER_SESSIONS: usize = PARTITION_REPAIRS_INFLIGHT_MAX - 1;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(1);
    let partitions = owner.plane.partitions();
    let namespace = IggyNamespace::new(0, 0, 0);
    partitions.insert(
        namespace,
        repairing_backup(&bus, namespace, LAGGING_COMMIT_MIN, LAGGING_COMMIT_MAX),
    );
    let budget = REPAIR_MAX_STALL_RETRIES as usize;
    let mut expected = vec![(Some(REPAIR_PRIMARY), None); budget];
    expected.extend(vec![(Some(REPAIR_NEXT_PEER), None); budget + 1]);
    expected.push((None, Some(REPAIR_PRIMARY)));

    let mut observed = Vec::with_capacity(expected.len());
    for _ in 0..expected.len() {
        let holds_session = partitions.get_by_ns(&namespace).unwrap().repair().is_some();
        owner
            .partition_repairs_inflight
            .set(OTHER_SESSIONS + usize::from(holds_session));
        observed.extend(stall_rounds(&owner, namespace, 1).await);
    }

    assert_eq!(
        observed, expected,
        "a ceiling that holds across sweeps must not stop the ring"
    );
}

/// Every group that holds a session spends its budget in the same sweep,
/// while one more group waits at the live-session ceiling. Each rotation
/// keeps the slot of the session it drops, and the sweep counts the
/// session it opens, so the waiting group does not arm past the ceiling
/// in the next sweep.
#[compio::test]
async fn given_sessions_rotating_at_ceiling_when_waiting_group_is_due_should_not_arm_past_it() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(1);
    owner.set_repair_gap_debounce_ticks(REPAIR_GAP_DEBOUNCE_TICKS_MIN);
    let partitions = owner.plane.partitions();
    let namespaces: Vec<_> = (0..=PARTITION_REPAIRS_INFLIGHT_MAX)
        .map(|partition_id| IggyNamespace::new(0, 0, partition_id))
        .collect();
    for &namespace in &namespaces {
        partitions.insert(
            namespace,
            repairing_backup(&bus, namespace, LAGGING_COMMIT_MIN, LAGGING_COMMIT_MAX),
        );
    }
    let waiting = partitions
        .get_mut_by_ns(&namespaces[PARTITION_REPAIRS_INFLIGHT_MAX])
        .unwrap();
    waiting.set_repair(None);
    // Past its debounce, so only the ceiling holds it back.
    waiting.gap_ticks.set(REPAIR_GAP_DEBOUNCE_TICKS_MIN);
    // The tally that arming the inserted sessions would have published.
    owner
        .partition_repairs_inflight
        .set(PARTITION_REPAIRS_INFLIGHT_MAX);
    let session_peers = || {
        namespaces
            .iter()
            .filter_map(|namespace| partitions.get_by_ns(namespace).unwrap().repair().copied())
            .map(|session| session.peer)
            .collect::<Vec<_>>()
    };
    let budget = REPAIR_MAX_STALL_RETRIES as usize;
    let mut expected = vec![vec![REPAIR_PRIMARY; PARTITION_REPAIRS_INFLIGHT_MAX]; budget];
    // The sweep of the rotations, then the sweep that reads its recount.
    expected.extend(vec![
        vec![REPAIR_NEXT_PEER; PARTITION_REPAIRS_INFLIGHT_MAX];
        2
    ]);

    let mut observed = Vec::with_capacity(expected.len());
    for _ in 0..expected.len() {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        observed.push(session_peers());
    }

    assert_eq!(
        observed, expected,
        "the peer of each live session per round, the waiting group last"
    );
}

#[compio::test]
async fn given_spent_rings_at_ceiling_when_transfers_cannot_arm_should_admit_waiting_group() {
    const REARM_BACKOFF_TICKS: u32 = 1024;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(1);
    owner.set_repair_gap_debounce_ticks(REPAIR_GAP_DEBOUNCE_TICKS_MIN);
    let partitions = owner.plane.partitions();
    let budget = REPAIR_MAX_STALL_RETRIES as usize + 1;
    let namespaces: Vec<_> = (0..=PARTITION_REPAIRS_INFLIGHT_MAX)
        .map(|partition_id| IggyNamespace::new(0, 0, partition_id))
        .collect();
    for (index, &namespace) in namespaces.iter().enumerate() {
        let mut backup = repairing_backup(&bus, namespace, LAGGING_COMMIT_MIN, LAGGING_COMMIT_MAX);
        if index < PARTITION_REPAIRS_INFLIGHT_MAX {
            for _ in 0..index % budget {
                assert!(!backup.burn_repair_attempt());
            }
            backup.transfer_rearm = Some(partitions::state_transfer::PendingTransferRearm {
                peer: REPAIR_PRIMARY,
                retry_at: u64::from(REARM_BACKOFF_TICKS) + 1,
                priority: false,
                slot_deferred: false,
            });
        } else {
            backup.set_repair(None);
            backup.gap_ticks.set(REPAIR_GAP_DEBOUNCE_TICKS_MIN);
        }
        partitions.insert(namespace, backup);
    }
    owner
        .partition_repairs_inflight
        .set(PARTITION_REPAIRS_INFLIGHT_MAX);
    let waiting = namespaces[PARTITION_REPAIRS_INFLIGHT_MAX];
    let mut waiting_armed = false;
    for sweep in 1..=2 * budget + 1 {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        let live = namespaces
            .iter()
            .filter(|namespace| partitions.get_by_ns(namespace).unwrap().repair().is_some())
            .count();
        assert_eq!(
            owner.partition_repairs_inflight.get(),
            live,
            "sweep {sweep}"
        );
        assert!(
            live <= PARTITION_REPAIRS_INFLIGHT_MAX,
            "sweep {sweep}: {live}"
        );
        waiting_armed |= partitions.get_by_ns(&waiting).unwrap().repair().is_some();
    }
    assert!(
        waiting_armed,
        "spent rings must release capacity for a waiting group"
    );
}

#[compio::test]
async fn given_staggered_sessions_at_ceiling_when_rotating_should_preserve_each_slot() {
    const WAITING_GROUPS: usize = 4;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(1);
    owner.set_repair_gap_debounce_ticks(REPAIR_GAP_DEBOUNCE_TICKS_MIN);
    let partitions = owner.plane.partitions();
    let budget = REPAIR_MAX_STALL_RETRIES as usize + 1;
    let namespaces: Vec<_> = (0..PARTITION_REPAIRS_INFLIGHT_MAX + WAITING_GROUPS)
        .map(|partition_id| IggyNamespace::new(0, 0, partition_id))
        .collect();
    for (index, &namespace) in namespaces.iter().enumerate() {
        let mut backup = repairing_backup(&bus, namespace, LAGGING_COMMIT_MIN, LAGGING_COMMIT_MAX);
        if index < PARTITION_REPAIRS_INFLIGHT_MAX {
            for _ in 0..index % budget {
                assert!(!backup.burn_repair_attempt());
            }
        } else {
            backup.set_repair(None);
            backup.gap_ticks.set(REPAIR_GAP_DEBOUNCE_TICKS_MIN);
        }
        partitions.insert(namespace, backup);
    }
    owner
        .partition_repairs_inflight
        .set(PARTITION_REPAIRS_INFLIGHT_MAX);
    for sweep in 1..=budget {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        let live = namespaces
            .iter()
            .filter(|namespace| partitions.get_by_ns(namespace).unwrap().repair().is_some())
            .count();
        assert_eq!(live, PARTITION_REPAIRS_INFLIGHT_MAX, "sweep {sweep}");
        assert_eq!(
            owner.partition_repairs_inflight.get(),
            live,
            "sweep {sweep}"
        );
        for (index, namespace) in namespaces.iter().enumerate() {
            let expected = if index >= PARTITION_REPAIRS_INFLIGHT_MAX {
                None
            } else if sweep >= budget - index % budget {
                Some(REPAIR_NEXT_PEER)
            } else {
                Some(REPAIR_PRIMARY)
            };
            let peer = partitions
                .get_by_ns(namespace)
                .unwrap()
                .repair()
                .map(|session| session.peer);
            assert_eq!(peer, expected, "sweep {sweep}, group {index}");
        }
    }
}

#[compio::test]
async fn given_two_backups_when_heartbeat_votes_are_due_should_start_apart_and_finish_without_a_peer()
 {
    const ROUNDS: usize = 4;
    const GROUPS: usize = ROUNDS * PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX;
    const HEARTBEAT_TICKS: u64 = 2 * ROUNDS as u64;
    let namespaces: Vec<_> = (0..GROUPS)
        .map(|partition_id| IggyNamespace::new(0, 0, partition_id))
        .collect();
    for replica in [REPAIR_BACKUP, REPAIR_NEXT_PEER] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let (owner, sender) = test_owner(&bus, None);
        let partitions = owner.plane.partitions();
        for &namespace in &namespaces {
            partitions.insert(
                namespace,
                quiet_backup_at(&bus, namespace, HEARTBEAT_TICKS, replica),
            );
        }
        for _ in 1..HEARTBEAT_TICKS {
            assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
            assert!(!sender.placement().failover_pending());
        }
        for round in 1..=ROUNDS {
            assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
            assert!(sender.placement().failover_pending());
            let cast = round * PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX;
            let expected = if replica == REPAIR_BACKUP {
                &namespaces[..cast]
            } else {
                &namespaces[GROUPS - cast..]
            };
            let voted: Vec<_> = namespaces
                .iter()
                .copied()
                .filter(|namespace| {
                    let group = partitions.get_by_ns(namespace).unwrap();
                    group.consensus().votes_to_leave_view()
                })
                .collect();
            assert_eq!(voted, expected, "replica {replica}, round {round}");
            assert_eq!(
                owner.metrics().partition_vote_holds_value(),
                (i64::try_from(GROUPS - cast).unwrap(), 0)
            );
        }
        for namespace in &namespaces {
            partitions.remove(namespace).unwrap();
        }
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        assert!(!sender.placement().failover_pending());
    }
}

#[compio::test]
async fn given_a_sleeping_voter_when_the_next_sweep_skips_it_should_still_hold_off_moves() {
    const HEARTBEAT_TICKS: u64 = 3;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, sender) = test_owner(&bus, None);
    let partitions = owner.plane.partitions();
    let ns = IggyNamespace::new(0, 0, 0);
    let slot = partitions.insert(ns, quiet_backup(&bus, ns, HEARTBEAT_TICKS));
    for _ in 0..HEARTBEAT_TICKS {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    }
    assert!(
        partitions
            .peek_by_ns(&ns)
            .unwrap()
            .consensus()
            .votes_to_leave_view()
    );
    assert!(sender.placement().failover_pending());
    assert!(partitions.sleeper(*slot, owner.ticks() + 1).is_some());
    assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    assert!(sender.placement().failover_pending());
    partitions.remove(&ns).unwrap();
    assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    assert!(!sender.placement().failover_pending());
}

#[compio::test]
async fn given_early_peer_votes_when_heartbeats_expire_should_prioritize_without_counting_them() {
    const LIMIT: usize = PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX;
    const HEARTBEAT_TICKS: u64 = 3;
    let namespaces: Vec<_> = (0..2 * LIMIT)
        .map(|id| IggyNamespace::new(0, 0, id))
        .collect();
    for (replica, peer) in [
        (REPAIR_BACKUP, REPAIR_NEXT_PEER),
        (REPAIR_NEXT_PEER, REPAIR_BACKUP),
    ] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let (owner, _sender) = test_owner(&bus, None);
        let partitions = owner.plane.partitions();
        for &namespace in &namespaces {
            partitions.insert(
                namespace,
                quiet_backup_at(&bus, namespace, HEARTBEAT_TICKS, replica),
            );
        }
        let (first, last) = namespaces.split_at(LIMIT);
        let (ordinary, early) = if replica == REPAIR_BACKUP {
            (first, last)
        } else {
            (last, first)
        };
        for &namespace in early {
            let MessageBag::StartViewChange(vote) =
                view_control_message(namespace, Command::StartViewChange, REPAIR_VIEW + 1, peer)
            else {
                unreachable!()
            };
            owner.on_start_view_change(vote).await;
        }
        let votes = |groups: &[IggyNamespace]| {
            groups
                .iter()
                .filter(|namespace| {
                    let consensus = partitions.get_by_ns(namespace).unwrap().consensus();
                    assert!(consensus.is_normal());
                    assert_eq!(consensus.view(), REPAIR_VIEW);
                    consensus.votes_to_leave_view()
                })
                .count()
        };
        for _ in 1..HEARTBEAT_TICKS {
            assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
            assert_eq!(votes(&namespaces), 0);
        }
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        assert_eq!(votes(early), LIMIT - 1, "replica {replica}");
        assert_eq!(votes(ordinary), 1, "ordinary votes must still advance");
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        assert_eq!(votes(&namespaces), namespaces.len());
    }
}

#[compio::test]
async fn given_a_declined_vote_when_the_primary_heartbeats_should_drop_priority_only_on_new_evidence()
 {
    const HEARTBEAT_TICKS: u64 = 3;
    let bus = Rc::new(IggyMessageBus::new(0));
    let namespace = IggyNamespace::new(0, 0, 0);
    let partition = quiet_backup(&bus, namespace, HEARTBEAT_TICKS);
    let consensus = partition.consensus();
    let heartbeat = |stamp| {
        CommitEntry::new(
            namespace.inner(),
            0,
            REPAIR_VIEW,
            0,
            stamp,
            HeartbeatState::Busy,
            REPAIR_PRIMARY,
            0,
        )
    };
    let vote = |peer| {
        let MessageBag::StartViewChange(message) =
            view_control_message(namespace, Command::StartViewChange, REPAIR_VIEW + 1, peer)
        else {
            unreachable!()
        };
        consensus.handle_start_view_change(PlaneKind::Partitions, message.header())
    };
    let _ = consensus.handle_commit(&heartbeat(1));
    assert!(vote(REPAIR_NEXT_PEER).is_empty());
    assert!(consensus.declined_early_vote());
    let _ = consensus.handle_commit(&heartbeat(1));
    assert!(consensus.declined_early_vote());
    let _ = consensus.handle_commit(&heartbeat(2));
    assert!(!consensus.declined_early_vote());
    assert!(vote(REPAIR_NEXT_PEER).is_empty());
    assert!(consensus.declined_early_vote());
    let _ = vote(REPAIR_PRIMARY);
    assert_eq!(consensus.view(), REPAIR_VIEW + 1);
    assert!(!consensus.declined_early_vote());
}

#[compio::test]
async fn given_a_skipped_heartbeat_vote_when_the_other_backup_votes_should_join_immediately() {
    const HEARTBEAT_TICKS: u64 = 2;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let partitions = owner.plane.partitions();
    for partition_id in 0..=PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX {
        let namespace = IggyNamespace::new(0, 0, partition_id);
        partitions.insert(
            namespace,
            quiet_backup_at(&bus, namespace, HEARTBEAT_TICKS, REPAIR_NEXT_PEER),
        );
    }
    for _ in 0..HEARTBEAT_TICKS {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    }
    let first = IggyNamespace::new(0, 0, 0);
    let consensus = partitions.get_by_ns(&first).unwrap().consensus();
    assert!(consensus.heartbeat_timed_out());
    assert!(!consensus.votes_to_leave_view());
    let MessageBag::StartViewChange(vote) = view_control_message(
        first,
        Command::StartViewChange,
        REPAIR_VIEW + 1,
        REPAIR_BACKUP,
    ) else {
        unreachable!()
    };
    let _ = consensus.handle_start_view_change(PlaneKind::Partitions, vote.header());
    assert_eq!(consensus.status(), consensus::Status::ViewChange);
    assert_eq!(consensus.view(), REPAIR_VIEW + 1);
}

/// Every backup stops hearing its primary on the same tick, as after the
/// death of a node. The sweep casts the votes a few per tick and reports the
/// rest as held.
#[compio::test]
async fn given_more_timed_out_backups_than_the_tick_limit_when_sweeping_should_cast_a_few_votes_per_sweep()
 {
    const ROUNDS: usize = 3;
    const GROUPS: usize = ROUNDS * PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX;
    // Past the sweeps that cast the votes, so no backup starts a second
    // round of them.
    const HEARTBEAT_TICKS: u64 = 2 * ROUNDS as u64;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let partitions = owner.plane.partitions();
    let namespaces: Vec<_> = (0..GROUPS)
        .map(|partition_id| IggyNamespace::new(0, 0, partition_id))
        .collect();
    for &namespace in &namespaces {
        partitions.insert(namespace, quiet_backup(&bus, namespace, HEARTBEAT_TICKS));
    }

    let mut voters = 0;
    let mut rounds = Vec::new();
    for _ in 0..HEARTBEAT_TICKS + ROUNDS as u64 {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        let voted = namespaces
            .iter()
            .filter(|namespace| {
                let consensus = partitions.get_by_ns(namespace).unwrap().consensus();
                consensus.votes_to_leave_view()
            })
            .count();
        if voted > voters {
            let (_, held) = owner.metrics().partition_view_changes_value();
            rounds.push((voted - voters, held));
            voters = voted;
        }
    }

    let cast = PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX;
    let expected: Vec<_> = (1..=ROUNDS)
        .map(|round| (cast, i64::try_from(GROUPS - round * cast).unwrap()))
        .collect();
    assert_eq!(
        rounds, expected,
        "(votes cast, votes held) of each sweep that cast a vote"
    );
}

#[compio::test]
async fn given_a_newer_view_when_heartbeats_expire_should_probe_without_spending_votes() {
    const HEARTBEAT_TICKS: u64 = 2;
    const LIMIT: usize = PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX;
    for replica in [REPAIR_BACKUP, REPAIR_NEXT_PEER] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let (owner, _sender) = test_owner(&bus, None);
        let partitions = owner.plane.partitions();
        for id in 0..=LIMIT {
            let namespace = IggyNamespace::new(0, 0, id);
            let backup = quiet_backup_at(&bus, namespace, HEARTBEAT_TICKS, replica);
            if id < LIMIT {
                backup.consensus().observe_newer_view(REPAIR_VIEW + 1);
            }
            partitions.insert(namespace, backup);
        }
        for _ in 0..HEARTBEAT_TICKS {
            assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        }
        for id in 0..=LIMIT {
            let namespace = IggyNamespace::new(0, 0, id);
            let consensus = partitions.peek_by_ns(&namespace).unwrap().consensus();
            if id < LIMIT {
                assert_eq!(consensus.status(), consensus::Status::Recovering);
            } else {
                assert!(
                    consensus.votes_to_leave_view(),
                    "replica {replica} lost its vote"
                );
            }
        }
        assert_eq!(owner.metrics().partition_view_changes_value().1, 0);
    }
}

#[compio::test]
async fn given_expired_learners_when_sweeping_should_leave_the_vote_budget_for_a_later_voter() {
    const HEARTBEAT_TICKS: u64 = 2;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let partitions = owner.plane.partitions();
    for id in 0..PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX {
        let namespace = IggyNamespace::new(0, 0, id);
        let learner = learner_copy(&bus, namespace);
        learner
            .consensus()
            .set_normal_heartbeat_ticks(HEARTBEAT_TICKS);
        learner.consensus().init();
        partitions.insert(namespace, learner);
    }
    let voter = IggyNamespace::new(0, 0, PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX);
    partitions.insert(voter, quiet_backup(&bus, voter, HEARTBEAT_TICKS));
    for _ in 0..HEARTBEAT_TICKS {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    }
    assert!(
        partitions
            .peek_by_ns(&voter)
            .unwrap()
            .consensus()
            .votes_to_leave_view()
    );
    assert_eq!(owner.metrics().partition_view_changes_value().1, 0);
}

/// A view change counts against the limit however it started. At the limit
/// no backup casts its heartbeat vote, and the first sweep below the limit
/// casts it.
#[compio::test]
async fn given_view_changes_at_the_inflight_limit_when_a_backup_times_out_should_hold_its_vote_until_one_ends()
 {
    const HEARTBEAT_TICKS: u64 = 2;
    const HELD_SWEEPS: u64 = 3 * HEARTBEAT_TICKS;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let partitions = owner.plane.partitions();
    let namespaces: Vec<_> = (0..=PARTITION_VIEW_CHANGES_INFLIGHT_MAX)
        .map(|partition_id| IggyNamespace::new(0, 0, partition_id))
        .collect();
    let (&waiting, changing) = namespaces.split_last().unwrap();
    for &namespace in changing {
        partitions.insert(
            namespace,
            backup_in_view_change(&bus, namespace, HEARTBEAT_TICKS),
        );
    }
    partitions.insert(waiting, quiet_backup(&bus, waiting, HEARTBEAT_TICKS));
    let waiting_votes = || {
        let consensus = partitions.get_by_ns(&waiting).unwrap().consensus();
        consensus.votes_to_leave_view()
    };

    for sweep in 1..=HELD_SWEEPS {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        assert!(!waiting_votes(), "sweep {sweep}");
    }
    let limit = i64::try_from(PARTITION_VIEW_CHANGES_INFLIGHT_MAX).unwrap();
    assert_eq!(owner.metrics().partition_vote_holds_value(), (0, 1));
    assert_eq!(
        owner.metrics().partition_view_changes_value(),
        (limit, 1),
        "(partitions in view change, votes held) at the limit"
    );

    partitions.remove(&changing[0]).unwrap();
    assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());

    assert!(waiting_votes());
    assert_eq!(owner.metrics().partition_vote_holds_value(), (0, 0));
    assert_eq!(
        owner.metrics().partition_view_changes_value(),
        (limit - 1, 0),
        "(partitions in view change, votes held) below the limit"
    );
}

/// A view change that lost its quorum never ends. Once its status timeout
/// fires it waits for its peers, not for the I/O lane, so the held vote
/// leaves while the gauge still reports the stalled view changes.
#[compio::test]
async fn given_view_changes_stalled_past_their_status_timeout_when_a_backup_times_out_should_cast_its_vote()
 {
    const HEARTBEAT_TICKS: u64 = 2;
    // The stalled groups vote for the next view on the sweep their status
    // timeout fires, which spends the vote limit of that sweep.
    const SWEEPS_PAST_TIMEOUT: u64 = 2;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let partitions = owner.plane.partitions();
    let namespaces: Vec<_> = (0..=PARTITION_VIEW_CHANGES_INFLIGHT_MAX)
        .map(|partition_id| IggyNamespace::new(0, 0, partition_id))
        .collect();
    let (&waiting, stalled) = namespaces.split_last().unwrap();
    for &namespace in stalled {
        partitions.insert(
            namespace,
            backup_in_view_change(&bus, namespace, HEARTBEAT_TICKS),
        );
    }
    partitions.insert(waiting, quiet_backup(&bus, waiting, HEARTBEAT_TICKS));
    let waiting_votes = || {
        let consensus = partitions.get_by_ns(&waiting).unwrap().consensus();
        consensus.votes_to_leave_view()
    };

    let mut voted_on = None;
    for sweep in 1..=TimeoutManager::VIEW_CHANGE_STATUS_TICKS + SWEEPS_PAST_TIMEOUT {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        if waiting_votes() {
            voted_on = Some(sweep);
            break;
        }
    }

    let voted_on = voted_on.expect("the held vote never left");
    assert!(
        voted_on > TimeoutManager::VIEW_CHANGE_STATUS_TICKS,
        "voted on sweep {voted_on}, before the status timeout"
    );
    let limit = i64::try_from(PARTITION_VIEW_CHANGES_INFLIGHT_MAX).unwrap();
    assert_eq!(
        owner.metrics().partition_view_changes_value(),
        (limit, 0),
        "(partitions in view change, votes held) once the vote left"
    );
}

/// A rolling restart reads this gauge to learn when the next node may stop.
/// A recovering partition never sleeps, so every sweep counts it.
#[compio::test]
async fn given_a_partition_in_storage_recovery_when_the_tick_sweeps_should_count_it_until_it_leaves()
 {
    const SWEEPS: usize = 3;
    // Far past the sweeps, so neither backup votes to leave its view.
    const HEARTBEAT_TICKS: u64 = 1_000;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let partitions = owner.plane.partitions();
    let recovering = IggyNamespace::new(0, 0, 0);
    let trusted = IggyNamespace::new(0, 0, 1);
    partitions.remove(&recovering).expect("fixture partition");
    partitions.insert(trusted, quiet_backup(&bus, trusted, HEARTBEAT_TICKS));
    let copy = quiet_backup(&bus, recovering, HEARTBEAT_TICKS);
    copy.consensus().begin_storage_recovery();
    owner.enqueue_reconcile_op(crate::ReconcileOp::InsertOwned {
        namespace: recovering,
        epoch: copy.created_revision(),
        partition: Box::new(copy),
    });
    owner.apply_reconcile_ops();
    assert_eq!(owner.metrics().partitions_storage_recovering_value(), 1);
    let consensus = || partitions.get_by_ns(&recovering).unwrap().consensus();

    let mut counted = Vec::new();
    for _ in 0..SWEEPS {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        counted.push(owner.metrics().partitions_storage_recovering_value());
    }
    assert_eq!(
        counted, [1; SWEEPS],
        "recovering partitions counted by each sweep"
    );

    consensus().settle_view_log_proof();
    assert!(!consensus().is_storage_recovering());
    assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    assert_eq!(owner.metrics().partitions_storage_recovering_value(), 0);
}

#[compio::test]
async fn given_a_deadlocked_merge_when_sweeping_should_count_it_until_the_view_changes() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let partitions = owner.plane.partitions();
    let namespace = IggyNamespace::new(0, 0, 0);
    let view = REPAIR_VIEW + 1;
    let candidate = quiet_backup(&bus, namespace, 1000);
    let suffix = DvcSuffix::new(vec![consensus::dvc_blank(1)], 0, 0);
    candidate.consensus().sequencer().set_sequence(1);
    candidate.consensus().restore_commit_state(1, 1);
    partitions.remove(&namespace).unwrap();
    partitions.insert(namespace, candidate);
    let mut registry = Registry::default();
    owner.metrics().register(&mut registry);

    for peer in [REPAIR_PRIMARY, REPAIR_NEXT_PEER] {
        let vote = do_view_change_suffix(namespace, peer, view, REPAIR_VIEW, 1, &suffix)
            .transmute_header(|old, header: &mut DoViewChangeHeader| {
                *header = old;
                header.commit = 1;
                header.flags = DoViewChangeHeader::FLAG_LOG_SCANNED;
                header.seal();
            });
        owner.on_message(MessageBag::DoViewChange(vote)).await;
    }
    let consensus = partitions.get_by_ns(&namespace).unwrap().consensus();
    assert!(consensus.merge_deadlocked());
    for expected in [1, 0] {
        if expected == 0 {
            owner
                .on_start_view(start_view_suffix(namespace, view + 1, 1, 1, &[]))
                .await;
            assert!(!consensus.merge_deadlocked());
        }
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        let mut scrape = String::new();
        prometheus_client::encoding::text::encode(&mut scrape, &registry).unwrap();
        assert!(
            scrape
                .lines()
                .any(|line| line == format!("partitions_merge_deadlocked {expected}"))
        );
    }
}

/// A transfer abandoned at the session ceiling schedules a re-arm and opens
/// no repair session while it waits, so its slot goes to a waiting group.
#[compio::test]
async fn given_transfer_abandoned_at_ceiling_when_its_re_arm_waits_should_give_the_slot_to_a_waiting_group()
 {
    const OTHER_SESSIONS: usize = PARTITION_REPAIRS_INFLIGHT_MAX - 1;
    const SWEEPS: usize = 2;
    for retry_ticks in [1, partitions::REPAIR_RETRY_TICKS] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let (owner, _sender) = test_owner(&bus, None);
        owner.set_repair_retry_ticks(retry_ticks);
        owner.set_repair_gap_debounce_ticks(REPAIR_GAP_DEBOUNCE_TICKS_MIN);
        let partitions = owner.plane.partitions();
        let namespaces: Vec<_> = (0..=PARTITION_REPAIRS_INFLIGHT_MAX)
            .map(|partition_id| IggyNamespace::new(0, 0, partition_id))
            .collect();
        for &namespace in &namespaces[..OTHER_SESSIONS] {
            partitions.insert(
                namespace,
                repairing_backup(&bus, namespace, LAGGING_COMMIT_MIN, LAGGING_COMMIT_MAX),
            );
        }
        let transferring = namespaces[OTHER_SESSIONS];
        let mut backup =
            repairing_backup(&bus, transferring, LAGGING_COMMIT_MIN, LAGGING_COMMIT_MAX);
        backup.consensus().begin_state_transfer_await();
        owner
            .arm_partition_transfer(&mut backup, REPAIR_PRIMARY)
            .await;
        assert!(backup.transfer().is_some());
        for _ in 0..consensus::STATE_TRANSFER_MAX_STALL_RETRIES {
            assert!(!backup.burn_transfer_attempt());
        }
        backup.transfer_mut().unwrap().idle_ticks = retry_ticks - 1;
        partitions.insert(transferring, backup);
        let waiting = namespaces[PARTITION_REPAIRS_INFLIGHT_MAX];
        let mut late = repairing_backup(&bus, waiting, LAGGING_COMMIT_MIN, LAGGING_COMMIT_MAX);
        late.set_repair(None);
        late.gap_ticks.set(REPAIR_GAP_DEBOUNCE_TICKS_MIN);
        partitions.insert(waiting, late);
        owner.partition_repairs_inflight.set(OTHER_SESSIONS);

        for sweep in 1..=SWEEPS {
            assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
            let live = namespaces
                .iter()
                .filter(|namespace| partitions.get_by_ns(namespace).unwrap().repair().is_some())
                .count();
            assert_eq!(
                live, PARTITION_REPAIRS_INFLIGHT_MAX,
                "interval {retry_ticks}, sweep {sweep}"
            );
            assert_eq!(
                owner.partition_repairs_inflight.get(),
                live,
                "interval {retry_ticks}, sweep {sweep}"
            );
            let abandoned = partitions.get_by_ns(&transferring).unwrap();
            assert_eq!(
                (
                    abandoned.repair().is_some(),
                    abandoned.transfer_rearm.is_some(),
                    partitions.get_by_ns(&waiting).unwrap().repair().is_some(),
                ),
                (false, true, true),
                "(abandoned group repairs, its re-arm waits, waiting group repairs) at \
                 interval {retry_ticks}, sweep {sweep}"
            );
        }
    }
}

/// A transfer that supersedes a partly spent repair restarts the repair
/// budget. Once the transfer is abandoned, no repair session opens while
/// its re-arm waits, and the re-arm then arms the transfer again.
#[compio::test]
async fn given_superseded_repair_when_its_transfer_is_abandoned_should_open_no_repair_until_the_re_arm()
 {
    /// Long enough for a repair session to spend a whole budget and rotate
    /// while the re-arm waits.
    const REARM_BACKOFF_TICKS: u32 = 2 * (REPAIR_MAX_STALL_RETRIES + 1);
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(1);
    let namespace = IggyNamespace::new(0, 0, 0);
    let mut backup = repairing_backup(&bus, namespace, LAGGING_COMMIT_MIN, LAGGING_COMMIT_MAX);
    for _ in 0..REPAIR_MAX_STALL_RETRIES {
        assert!(!backup.burn_repair_attempt());
    }
    backup.note_repair_rotation();
    backup.repair_mut().unwrap().peer = REPAIR_NEXT_PEER;
    backup.consensus().begin_state_transfer_await();

    owner
        .arm_partition_transfer(&mut backup, REPAIR_PRIMARY)
        .await;
    assert!(backup.transfer().is_some());
    assert!(backup.repair().is_none());
    assert_eq!(backup.repair_rotations(), 0);
    owner
        .abandon_or_rearm_partition_transfer(&mut backup, REPAIR_PRIMARY)
        .await;
    assert!(backup.repair().is_none());
    let rearm = backup.transfer_rearm.as_mut().unwrap();
    rearm.retry_at = u64::from(REARM_BACKOFF_TICKS) + 1;
    let rearm_peer = rearm.peer;
    owner.plane.partitions().insert(namespace, backup);
    let waiting = REARM_BACKOFF_TICKS as usize;
    let observed = stall_rounds(&owner, namespace, waiting + 1).await;
    let mut expected = vec![(None, None); waiting];
    expected.push((None, Some(rearm_peer)));
    assert_eq!(
        observed, expected,
        "a repair session must not open while the re-arm waits"
    );
}

/// A lagging backup whose peers evicted the ops it misses converts its
/// repair to a state transfer. Each transient refusal schedules a re-arm,
/// and no repair session opens while it waits. The frames that peers
/// serve above their floor and the live prepares above the hole therefore
/// stay out of the journal until the transfer installs.
#[compio::test]
async fn given_peers_serving_above_their_floor_when_the_transfer_is_refused_repeatedly_should_not_grow_the_journal()
 {
    const FIRST_FLOOR: u64 = 4;
    const REFUSALS: u64 = 3;
    /// Room for one more served reply per refusal above the first one.
    const COMMIT_MAX: u64 = FIRST_FLOOR + (REFUSALS + 1) * FRAMES_ABOVE_FLOOR;
    /// A flat re-arm fires on the second tick at a one-tick retry interval,
    /// so four ticks leave slack.
    const REARM_TICKS_MAX: usize = 4;
    let bus = Rc::new(IggyMessageBus::new(0));
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    bus.set_replica_forward_fn(Box::new(move |peer, _, frame| {
        captured.borrow_mut().push((peer, frame));
        Ok(())
    }));
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, COMMIT_MAX + REFUSALS).await;
    let mut floor = FIRST_FLOOR;
    let (owner, _sender) = Box::pin(floor_converted_backup(
        &bus,
        namespace,
        floor,
        &prepares[..usize::try_from(COMMIT_MAX).unwrap()],
    ))
    .await;
    let partitions = owner.plane.partitions();
    let recovery = || {
        let partition = partitions.get_by_ns(&namespace).unwrap();
        let journal = &partition.log.journal().inner;
        (
            journal.resident_count(),
            journal.last_op(),
            partition.transfer().is_some(),
        )
    };
    let converted = recovery();
    assert_eq!(
        converted,
        (
            usize::try_from(FRAMES_ABOVE_FLOOR).unwrap(),
            Some(FIRST_FLOOR + FRAMES_ABOVE_FLOOR),
            true
        ),
        "the first conversion journals the frames served above the floor and arms a transfer"
    );
    sent.borrow_mut().clear();

    for refusal in 1..=REFUSALS {
        let (peer, nonce) = {
            let partition = partitions.get_by_ns(&namespace).unwrap();
            let transfer = partition.transfer().unwrap();
            (transfer.peer, transfer.nonce)
        };
        owner
            .on_message(transient_transfer_refusal(namespace, (peer, nonce)))
            .await;
        let live = prepares[usize::try_from(COMMIT_MAX + refusal - 1).unwrap()].clone();
        partitions
            .get_mut_by_ns(&namespace)
            .unwrap()
            .on_replicate(live)
            .await;
        for _ in 0..REARM_TICKS_MAX {
            let requests: Vec<_> = sent
                .borrow_mut()
                .drain(..)
                .filter_map(|(peer, frame)| {
                    let request = Message::<RequestPreparesHeader>::try_from(
                        Owned::copy_from_slice(frame.as_slice()),
                    )
                    .ok()?;
                    (request.header().command == Command::RequestPrepares)
                        .then(|| (peer, request.header().nonce))
                })
                .collect();
            for request in requests {
                floor += FRAMES_ABOVE_FLOOR;
                serve_above_floor(&owner, namespace, request, floor, &prepares).await;
            }
            if partitions
                .get_by_ns(&namespace)
                .unwrap()
                .transfer()
                .is_some()
            {
                break;
            }
            assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
        }
        assert_eq!(
            recovery(),
            converted,
            "(resident entries, last op, transfer re-armed) after refusal {refusal}"
        );
    }
}

/// A backup adopts a `StartView` at the head it holds while a transfer
/// re-arm waits, so the next live prepare passes the gap check above its
/// hole. The backup journals and acknowledges nothing, because the
/// install wipes the journal. The primary sends to the other backups.
#[compio::test]
async fn given_start_view_adopted_while_a_transfer_re_arm_waits_when_a_live_prepare_arrives_should_drop_it_without_growing_the_journal()
 {
    const FLOOR: u64 = 4;
    /// The backup holds every op above the floor through the group head.
    const HEAD: u64 = FLOOR + FRAMES_ABOVE_FLOOR;
    let bus = Rc::new(IggyMessageBus::new(0));
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    bus.set_replica_forward_fn(Box::new(move |replica, _, frame| {
        let message =
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        captured
            .borrow_mut()
            .push((replica, message.header().command));
        Ok(())
    }));
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, HEAD + 1).await;
    let head = usize::try_from(HEAD).unwrap();
    let (owner, _sender) = Box::pin(floor_converted_backup(
        &bus,
        namespace,
        FLOOR,
        &prepares[..head],
    ))
    .await;
    let partitions = owner.plane.partitions();
    let transfer = {
        let partition = partitions.get_by_ns(&namespace).unwrap();
        let transfer = partition.transfer().unwrap();
        (transfer.peer, transfer.nonce)
    };
    owner
        .on_message(transient_transfer_refusal(namespace, transfer))
        .await;
    owner
        .on_start_view(start_view_suffix(
            namespace,
            REPAIR_VIEW,
            HEAD,
            HEAD,
            &[*prepares[head - 1].header()],
        ))
        .await;
    let journal_shape = || {
        let journal = &partitions
            .get_by_ns(&namespace)
            .unwrap()
            .log
            .journal()
            .inner;
        (journal.resident_count(), journal.last_op())
    };
    let adopted = journal_shape();
    {
        let partition = partitions.get_by_ns(&namespace).unwrap();
        assert!(partition.transfer_rearm.is_some(), "the re-arm still waits");
        assert_eq!(partition.consensus().sequencer().current_sequence(), HEAD);
    }
    sent.borrow_mut().clear();

    partitions
        .get_mut_by_ns(&namespace)
        .unwrap()
        .on_replicate(prepares[head].clone())
        .await;

    assert_eq!(journal_shape(), adopted, "(resident entries, last op)");
    assert!(
        sent.borrow().is_empty(),
        "refused data is neither forwarded nor acknowledged"
    );
}

/// The live stream fills the hole of a backup whose transfer re-arm waits
/// out a long backoff. The re-arm stands down at once, so a gap that opens
/// later reaches the gap detector and is repaired, not transferred.
#[compio::test]
async fn given_hole_filled_while_a_long_re_arm_waits_when_a_new_gap_opens_should_repair_it() {
    /// The ops that the live stream delivers into the hole.
    const HEAD: u64 = 3;
    /// Far past the rounds below, so only a stand-down lets repair run.
    const REARM_BACKOFF_TICKS: u32 = 1024;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    owner.set_repair_retry_ticks(1);
    owner.set_repair_gap_debounce_ticks(REPAIR_GAP_DEBOUNCE_TICKS_MIN);
    let namespace = IggyNamespace::new(0, 0, 0);
    let mut backup = repairing_backup(&bus, namespace, 0, HEAD);
    backup.set_repair(None);
    backup.transfer_rearm = Some(partitions::state_transfer::PendingTransferRearm {
        peer: REPAIR_PRIMARY,
        retry_at: u64::from(REARM_BACKOFF_TICKS) + 1,
        priority: false,
        slot_deferred: false,
    });
    for prepare in primary_prepares(&bus, namespace, HEAD).await {
        backup.on_replicate(prepare).await;
    }
    assert_eq!(backup.held_through(), HEAD);
    owner.plane.partitions().insert(namespace, backup);

    assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    {
        let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
        assert!(
            partition.transfer_rearm.is_none(),
            "a journal that holds every op through commit_max must stand the re-arm down"
        );
        partition.consensus().advance_commit_max(HEAD + 1);
    }
    let debounce = REPAIR_GAP_DEBOUNCE_TICKS_MIN as usize;
    let observed = stall_rounds(&owner, namespace, debounce).await;

    let mut expected = vec![(None, None); debounce - 1];
    expected.push((Some(REPAIR_PRIMARY), None));
    assert_eq!(
        observed, expected,
        "the new gap must open a repair session, never a transfer"
    );
}

/// A backup lagging from op 1 to the last of `prepares` whose first repair
/// met a peer that evicted every op up to `floor`. The backup journaled the
/// prepares served above the floor and armed a transfer.
async fn floor_converted_backup(
    bus: &Rc<IggyMessageBus>,
    namespace: IggyNamespace,
    floor: u64,
    prepares: &[Message<PrepareHeader>],
) -> (IoTestShard, TaggedSender) {
    for peer in [REPAIR_NEXT_PEER, REPAIR_PRIMARY] {
        connect_replica_on(bus, peer, 1);
    }
    let (mut owner, sender) = test_owner(bus, None);
    owner.partition_consensus.replica_count = 3;
    owner.set_repair_retry_ticks(1);
    let commit_max = u64::try_from(prepares.len()).unwrap();
    let partitions = owner.plane.partitions();
    partitions.remove(&namespace).unwrap();
    partitions.insert(namespace, repairing_backup(bus, namespace, 0, commit_max));
    let session = partitions
        .get_by_ns(&namespace)
        .unwrap()
        .repair()
        .copied()
        .unwrap();
    serve_above_floor(
        &owner,
        namespace,
        (session.peer, session.nonce),
        floor,
        prepares,
    )
    .await;
    assert!(
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .transfer()
            .is_some(),
        "the evicted floor arms a transfer"
    );
    (owner, sender)
}

/// The answer of the transfer peer that it cannot serve the session
/// `(peer, nonce)` yet.
fn transient_transfer_refusal(namespace: IggyNamespace, (peer, nonce): (u8, u128)) -> MessageBag {
    MessageBag::StateTransferTarget(
        Message::<StateTransferTargetHeader>::new(size_of::<StateTransferTargetHeader>())
            .transmute_header(|_, header: &mut StateTransferTargetHeader| {
                header.command = Command::StateTransferTarget;
                header.size = u32::try_from(size_of::<StateTransferTargetHeader>()).unwrap();
                header.cluster = 1;
                header.group = namespace.inner();
                header.replica = peer;
                header.nonce = nonce;
                header.unavailable_transient = 1;
                header.seal();
            }),
    )
}

/// Prepares a peer serves above its eviction floor in one repair reply.
const FRAMES_ABOVE_FLOOR: u64 = 4;

/// Answer the repair request `(peer, nonce)` as a peer that evicted every
/// op up to `floor`: `RangeEvicted`, the next [`FRAMES_ABOVE_FLOOR`]
/// prepares, then `RepairDone`.
async fn serve_above_floor(
    owner: &IoTestShard,
    namespace: IggyNamespace,
    (peer, nonce): (u8, u128),
    floor: u64,
    prepares: &[Message<PrepareHeader>],
) {
    let last = floor + FRAMES_ABOVE_FLOOR;
    let evicted = repair_done(namespace, peer, nonce, floor + 1).transmute_header(
        |done, evicted: &mut RepairRangeReplyHeader| {
            *evicted = done;
            evicted.command = Command::RangeEvicted;
            evicted.seal();
        },
    );
    owner.on_repair_range_reply(&evicted).await;
    let served = usize::try_from(floor).unwrap()..usize::try_from(last).unwrap();
    for prepare in &prepares[served] {
        owner
            .on_repair_prepare(as_repair_prepare(prepare.clone()))
            .await;
    }
    owner
        .on_repair_range_reply(&repair_done(namespace, peer, nonce, last))
        .await;
}

/// A group whose served transfer finished asks again at once. The slot
/// goes to the group that waited while it was served.
#[compio::test]
async fn given_fully_served_group_when_it_asks_again_should_leave_its_slot_to_the_waiting_group() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = one_transfer_slot_owner(&bus);
    let [served, waiting] =
        [0, 1].map(|partition_id| IggyNamespace::new(0, 0, partition_id).inner());
    serve_partition_offer(&owner, served, false);
    assert!(!owner.admit_partition_transfer(waiting));

    serve_partition_offer(&owner, served, true);

    assert_eq!(
        (
            owner.admit_partition_transfer(served),
            owner.admit_partition_transfer(waiting)
        ),
        (false, true),
        "(finished group admitted, waiting group admitted)"
    );
}

/// A requester that asks again under a new nonce before it pulled a chunk
/// of its offer, such as one without the disk space to stage it, queues
/// behind the group that waited for the slot. An offer that served a chunk
/// keeps the slot.
#[compio::test]
async fn given_an_unpulled_offer_when_its_requester_asks_again_should_leave_its_slot_to_the_waiting_group()
 {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = one_transfer_slot_owner(&bus);
    let [renewed, waiting] =
        [0, 1].map(|partition_id| IggyNamespace::new(0, 0, partition_id).inner());
    let requester = TransferPeer::Member(REPAIR_BACKUP);
    let next_nonce = 1;
    serve_partition_offer(&owner, renewed, false);
    let _: Option<u128> = owner.drop_unpulled_partition_offer(renewed, requester, next_nonce);
    assert!(!owner.admit_partition_transfer(waiting));

    owner
        .state_transfer_offers
        .borrow_mut()
        .get_mut(&(renewed, requester))
        .unwrap()
        .pulled = false;
    let _: Option<u128> = owner.drop_unpulled_partition_offer(renewed, requester, next_nonce);

    assert_eq!(
        (
            owner.admit_partition_transfer(renewed),
            owner.admit_partition_transfer(waiting)
        ),
        (false, true),
        "(renewed group admitted, waiting group admitted)"
    );
}

/// Refused groups take a freed slot in the order of their first refusal,
/// whichever of them asks first.
#[compio::test]
async fn given_two_waiting_groups_when_a_slot_frees_should_admit_the_oldest_waiter() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = one_transfer_slot_owner(&bus);
    let [served, oldest, newest] =
        [0, 1, 2].map(|partition_id| IggyNamespace::new(0, 0, partition_id).inner());
    serve_partition_offer(&owner, served, false);
    assert!(!owner.admit_partition_transfer(oldest));
    assert!(!owner.admit_partition_transfer(newest));

    owner.state_transfer_offers.borrow_mut().clear();

    assert_eq!(
        (
            owner.admit_partition_transfer(newest),
            owner.admit_partition_transfer(oldest)
        ),
        (false, true),
        "(newest waiter admitted, oldest waiter admitted)"
    );
}

/// A waiter that stops asking ages out on the clock of an abandoned build,
/// so the free slot it held reaches the waiter behind it.
#[compio::test]
async fn given_waiter_that_stops_asking_when_its_idle_window_passes_should_free_its_turn() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = one_transfer_slot_owner(&bus);
    owner.set_repair_retry_ticks(1);
    let [served, silent, asking] =
        [0, 1, 2].map(|partition_id| IggyNamespace::new(0, 0, partition_id).inner());
    serve_partition_offer(&owner, served, false);
    assert!(!owner.admit_partition_transfer(silent));
    assert!(!owner.admit_partition_transfer(asking));
    owner.state_transfer_offers.borrow_mut().clear();

    for sweep in 0..crate::STATE_TRANSFER_OFFER_EXPIRY_MULTIPLE {
        assert!(
            !owner.admit_partition_transfer(asking),
            "the silent waiter keeps its turn through sweep {sweep}"
        );
        owner.expire_idle_state_transfer_offers();
    }

    assert!(owner.admit_partition_transfer(asking));
}

#[compio::test]
async fn given_rotating_waiters_when_a_slot_stays_free_should_let_one_queued_group_pass() {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = one_transfer_slot_owner(&bus);
    owner.set_repair_retry_ticks(1);
    let [served, silent, next, retrying, newcomer] =
        [0, 1, 2, 3, 4].map(|id| IggyNamespace::new(0, 0, id).inner());
    serve_partition_offer(&owner, served, false);
    assert!(!owner.admit_partition_transfer(silent));
    owner.state_transfer_offers.borrow_mut().clear();
    for _ in 0..crate::STATE_TRANSFER_OFFER_EXPIRY_MULTIPLE {
        assert!(!owner.admit_partition_transfer(next));
        assert!(!owner.admit_partition_transfer(retrying));
        owner.plane.partitions().tick_clock().advance();
        owner.expire_idle_state_transfer_offers();
    }

    assert!(!owner.admit_partition_transfer(newcomer));
    assert!(owner.admit_partition_transfer(retrying));
    assert!(!owner.admit_partition_transfer(newcomer));
    assert!(owner.admit_partition_transfer(next));
}

/// A replica that is not the primary of a group refuses a transfer request
/// for it without queueing the group, so a freed slot goes to the next
/// group that asks.
#[compio::test]
async fn given_backup_of_a_group_when_its_transfer_is_requested_should_refuse_without_queueing_it()
{
    const REQUESTER: u8 = 0;
    const NONCE: u128 = 1;
    let bus = Rc::new(IggyMessageBus::new(0));
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        captured.borrow_mut().push(frame);
        Ok(())
    }));
    connect_replica_on(&bus, REQUESTER, 1);
    let (mut owner, _sender) = one_transfer_slot_owner(&bus);
    owner.partition_consensus.replica_count = 3;
    let [served, backed_up, next] =
        [0, 1, 2].map(|partition_id| IggyNamespace::new(0, 0, partition_id));
    let mut backup = repairing_backup(&bus, backed_up, 0, 0);
    backup.set_repair(None);
    owner.plane.partitions().insert(backed_up, backup);
    serve_partition_offer(&owner, served.inner(), false);
    let request =
        Message::<RequestStateTransferHeader>::new(size_of::<RequestStateTransferHeader>())
            .transmute_header(|_, header: &mut RequestStateTransferHeader| {
                header.command = Command::RequestStateTransfer;
                header.size = u32::try_from(size_of::<RequestStateTransferHeader>()).unwrap();
                header.cluster = 1;
                header.group = backed_up.inner();
                header.replica = REQUESTER;
                header.nonce = NONCE;
                header.seal();
            });

    owner
        .on_partition_request_state_transfer(&request, TransferPeer::Member(REQUESTER))
        .await;
    owner.state_transfer_offers.borrow_mut().clear();

    let refusals: Vec<_> = sent
        .borrow()
        .iter()
        .map(|frame| {
            let reply = Message::<StateTransferTargetHeader>::try_from(Owned::copy_from_slice(
                frame.as_slice(),
            ))
            .unwrap();
            (
                reply.header().available,
                reply.header().unavailable_transient,
            )
        })
        .collect();
    let queued = owner.partition_transfer_waiters.borrow().len();
    assert_eq!(
        (
            refusals,
            queued,
            owner.admit_partition_transfer(next.inner())
        ),
        (vec![(0, 1)], 0, true),
        "((available, transient) per reply, queued groups, next group admitted)"
    );
}

/// A test owner whose served-payload budget holds one transfer slot.
pub(super) fn one_transfer_slot_owner(bus: &Rc<IggyMessageBus>) -> (IoTestShard, TaggedSender) {
    let (owner, sender) = test_owner(bus, None);
    owner.set_served_segment_cache_bytes_max(crate::PARTITION_ARTIFACT_LEN_DEFAULT);
    assert_eq!(owner.partition_transfer_admission_cap(), 1);
    (owner, sender)
}

/// Record an offer of the partition `namespace` served to [`REPAIR_BACKUP`].
fn serve_partition_offer(owner: &IoTestShard, namespace: u64, fully_served: bool) {
    let offer = partitions::state_transfer::PartitionStateTransferOffer {
        commit_op: 0,
        segments: Vec::new(),
        chain: None,
        offsets: (
            StateArtifact::for_bytes(artifact_kind::CONSUMER_OFFSETS, 0, &[]),
            Rc::new(Vec::new()),
        ),
    };
    owner.state_transfer_offers.borrow_mut().insert(
        (namespace, TransferPeer::Member(REPAIR_BACKUP)),
        crate::ServedStateTransfer {
            nonce: 0,
            offer: crate::ServedOffer::Partition(Rc::new(offer)),
            view: 0,
            idle_ticks: 0,
            fully_served,
            pulled: true,
        },
    );
}

/// A backup of a 3-replica group in [`REPAIR_VIEW`] that never hears its
/// primary, so its heartbeat timer fires after `heartbeat_ticks`.
fn quiet_backup(
    bus: &Rc<IggyMessageBus>,
    namespace: IggyNamespace,
    heartbeat_ticks: u64,
) -> IggyPartition<Rc<IggyMessageBus>, HeldSuperblock> {
    quiet_backup_at(bus, namespace, heartbeat_ticks, REPAIR_BACKUP)
}

fn quiet_backup_at(
    bus: &Rc<IggyMessageBus>,
    namespace: IggyNamespace,
    heartbeat_ticks: u64,
    replica: u8,
) -> IggyPartition<Rc<IggyMessageBus>, HeldSuperblock> {
    let mut consensus = VsrConsensus::new(
        1,
        replica,
        3,
        namespace.inner(),
        Rc::clone(bus),
        LocalPipeline::new(),
    );
    consensus.set_view(REPAIR_VIEW);
    consensus.set_log_view(REPAIR_VIEW);
    consensus.set_normal_heartbeat_ticks(heartbeat_ticks);
    consensus.init();
    IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        IggyByteSize::from(SEGMENT_BYTES),
    )
}

/// A [`quiet_backup`] that joined the vote of its primary to leave
/// [`REPAIR_VIEW`]. The next primary never answers, so the view change
/// does not end.
fn backup_in_view_change(
    bus: &Rc<IggyMessageBus>,
    namespace: IggyNamespace,
    heartbeat_ticks: u64,
) -> IggyPartition<Rc<IggyMessageBus>, HeldSuperblock> {
    let partition = quiet_backup(bus, namespace, heartbeat_ticks);
    let MessageBag::StartViewChange(vote) = view_control_message(
        namespace,
        Command::StartViewChange,
        REPAIR_VIEW + 1,
        REPAIR_PRIMARY,
    ) else {
        unreachable!()
    };
    let _ = partition
        .consensus()
        .handle_start_view_change(PlaneKind::Partitions, vote.header());
    assert_eq!(
        partition.consensus().status(),
        consensus::Status::ViewChange
    );
    partition
}
