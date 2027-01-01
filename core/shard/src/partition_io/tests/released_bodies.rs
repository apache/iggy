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

#[compio::test]
async fn given_abandoned_prepares_when_a_backup_requests_repair_should_serve_only_committed_ops() {
    const REPLICAS: u8 = 5;
    const DONOR: u8 = 3;
    const BACKUP: u8 = 4;
    const NEXT_VIEW: u32 = 2;
    const NEXT_PRIMARY: u8 = 2;
    const COMMITTED: u64 = 2;
    const HEAD: u64 = 3;
    let bus = Rc::new(IggyMessageBus::new(0));
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        let message =
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        if message.header().command == Command::RepairPrepare {
            let prepare = Message::<iggy_binary_protocol::RepairPrepareHeader>::try_from(
                Owned::copy_from_slice(frame.as_slice()),
            )
            .unwrap();
            captured.borrow_mut().push(prepare.header().0);
        }
        Ok(())
    }));
    for requester in [BACKUP, NEXT_PRIMARY] {
        crate::test_support::connect_replica_on(&bus, requester, 1);
    }
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, HEAD).await;
    let mut donor = repairing_replica(&bus, namespace, (DONOR, REPLICAS), REPAIR_PRIMARY, 0, 0);
    donor.set_repair(None);
    for prepare in prepares {
        donor.on_replicate(prepare).await;
    }
    donor.consensus().advance_commit_max(COMMITTED);
    donor
        .commit_journal(owner.plane.partitions().config())
        .await;
    for voter in [REPAIR_PRIMARY, BACKUP] {
        let change = view_control_message(namespace, Command::StartViewChange, NEXT_VIEW, voter);
        let MessageBag::StartViewChange(change) = change else {
            unreachable!()
        };
        donor
            .consensus()
            .handle_start_view_change(consensus::PlaneKind::Partitions, change.header());
    }
    assert_eq!(donor.consensus().status(), consensus::Status::ViewChange);
    owner.plane.partitions().remove(&namespace).unwrap();
    owner.plane.partitions().insert(namespace, donor);

    for (requester, view, through) in [
        (BACKUP, NEXT_VIEW, COMMITTED),
        (NEXT_PRIMARY, NEXT_VIEW, HEAD),
        (NEXT_PRIMARY, REPAIR_VIEW, COMMITTED),
    ] {
        let request = Message::<RequestPreparesHeader>::new(size_of::<RequestPreparesHeader>())
            .transmute_header(|_, header: &mut RequestPreparesHeader| {
                header.command = Command::RequestPrepares;
                header.cluster = 1;
                header.group = namespace.inner();
                header.replica = requester;
                header.view = view;
                header.from_op = 1;
                header.to_op = HEAD;
                header.size = u32::try_from(size_of::<RequestPreparesHeader>()).unwrap();
                header.seal();
            });
        sent.borrow_mut().clear();
        owner.on_request_prepares(&request).await;
        let served: Vec<_> = sent.borrow().iter().map(|header| header.op).collect();
        assert_eq!(
            served,
            (1..=through).collect::<Vec<_>>(),
            "requester {requester} in view {view}"
        );
    }
}

/// A fenced donor votes for the ops from its commit point up, and the merge
/// of the next view takes no header from it below that point. The candidate
/// gets the voted ops and nothing from the fenced window below them, which
/// the donor cannot vouch for.
#[compio::test]
async fn given_a_fenced_donor_when_the_candidate_asks_below_its_vote_window_should_serve_nothing_there()
 {
    const REPLICAS: u8 = 5;
    const DONOR: u8 = 3;
    const BACKUP: u8 = 4;
    const NEXT_VIEW: u32 = 2;
    const NEXT_PRIMARY: u8 = 2;
    const VOTE_COMMIT: u64 = 3;
    const HEAD: u64 = 4;
    let bus = Rc::new(IggyMessageBus::new(0));
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        let message =
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        if message.header().command == Command::RepairPrepare {
            let prepare = Message::<iggy_binary_protocol::RepairPrepareHeader>::try_from(
                Owned::copy_from_slice(frame.as_slice()),
            )
            .unwrap();
            captured.borrow_mut().push(prepare.header().0);
        }
        Ok(())
    }));
    crate::test_support::connect_replica_on(&bus, NEXT_PRIMARY, 1);
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, HEAD).await;
    let mut donor = repairing_replica(&bus, namespace, (DONOR, REPLICAS), REPAIR_PRIMARY, 0, 0);
    donor.set_repair(None);
    for prepare in prepares {
        donor.on_replicate(prepare).await;
    }
    donor.consensus().advance_commit_max(VOTE_COMMIT);
    donor.fence_view_window(HEAD, None);
    assert!(donor.view_fenced());
    assert_eq!(donor.fence_floor(), 0);
    assert!(!donor.consensus().view_log_unproven());
    for voter in [REPAIR_PRIMARY, BACKUP] {
        let change = view_control_message(namespace, Command::StartViewChange, NEXT_VIEW, voter);
        let MessageBag::StartViewChange(change) = change else {
            unreachable!()
        };
        donor
            .consensus()
            .handle_start_view_change(consensus::PlaneKind::Partitions, change.header());
    }
    assert_eq!(donor.consensus().status(), consensus::Status::ViewChange);
    assert_eq!(donor.consensus().dvc_commit(), VOTE_COMMIT);
    owner.plane.partitions().remove(&namespace).unwrap();
    owner.plane.partitions().insert(namespace, donor);

    for (from_op, expected) in [(1, Vec::new()), (VOTE_COMMIT, vec![VOTE_COMMIT, HEAD])] {
        let request = Message::<RequestPreparesHeader>::new(size_of::<RequestPreparesHeader>())
            .transmute_header(|_, header: &mut RequestPreparesHeader| {
                header.command = Command::RequestPrepares;
                header.cluster = 1;
                header.group = namespace.inner();
                header.replica = NEXT_PRIMARY;
                header.view = NEXT_VIEW;
                header.from_op = from_op;
                header.to_op = HEAD;
                header.size = u32::try_from(size_of::<RequestPreparesHeader>()).unwrap();
                header.seal();
            });
        sent.borrow_mut().clear();
        owner.on_request_prepares(&request).await;
        let served: Vec<_> = sent.borrow().iter().map(|header| header.op).collect();
        assert_eq!(served, expected, "a request from op {from_op}");
    }
}

/// A donor whose evicted ring released the bodies of ops 1..=3 to their
/// segment serves them from the segment, byte for byte. It never serves a
/// corrupt or a torn body: the round stops there, and from then on the
/// ops up to it answer `RangeEvicted`.
#[compio::test]
async fn given_bodies_released_to_a_segment_when_a_backup_requests_them_should_serve_only_intact_ones()
 {
    let donor = Box::pin(SegmentDonor::new(4)).await;
    let SegmentDonor {
        prepares,
        log_path,
        positions,
        ..
    } = &donor;

    assert_eq!(
        donor.answers(1).await,
        [
            (Command::RepairPrepare, 1),
            (Command::RepairPrepare, 2),
            (Command::RepairPrepare, 3),
            (Command::RepairPrepare, 4),
            (Command::RepairDone, 4),
        ]
    );

    // A flipped byte at the end of the body of op 2, and op 3 cut in half.
    let mut segment = std::fs::read(log_path).unwrap();
    let op_3_start = usize::try_from(positions[&3]).unwrap();
    segment[op_3_start - 1] ^= 0xFF;
    segment.truncate(op_3_start + (prepares[2].as_slice().len() - size_of::<PrepareHeader>()) / 2);
    std::fs::write(log_path, &segment).unwrap();
    assert_eq!(
        donor.answers(1).await,
        [(Command::RepairPrepare, 1), (Command::RepairDone, 1)],
        "the corrupt body of op 2 is not served"
    );
    assert_eq!(
        donor.answers(2).await,
        [(Command::RangeEvicted, 3), (Command::RepairDone, 2)],
        "the torn body of op 3 is not served"
    );
    assert_eq!(
        donor.answers(3).await,
        [
            (Command::RangeEvicted, 4),
            (Command::RepairPrepare, 4),
            (Command::RepairDone, 4),
        ]
    );
}

/// A round that needs released bodies sends nothing until a detached read
/// brings them back, so the pump goes on while the disk works: another
/// requester's round of a resident op goes out first. A request that
/// repeats the round waits for its read. Once the bodies land, the round
/// goes out in op order and `RepairDone` ends it.
#[compio::test]
async fn given_a_read_of_released_bodies_when_other_requests_arrive_should_serve_them_meanwhile() {
    const OTHER_REQUESTER: u8 = 0;
    let donor = Box::pin(SegmentDonor::new(4)).await;
    connect_replica_on(&donor.owner.bus, OTHER_REQUESTER, 1);
    donor.sent.borrow_mut().clear();
    let request = repair_request(donor.namespace, 1, donor.prepares.len());
    let resident = repair_request(donor.namespace, 4, donor.prepares.len()).transmute_header(
        |old, header: &mut RequestPreparesHeader| {
            *header = old;
            header.replica = OTHER_REQUESTER;
        },
    );

    let held = donor.owner.served_reads.hold();
    donor.owner.on_request_prepares(&request).await;
    donor.owner.on_request_prepares(&request).await;
    donor.owner.on_request_prepares(&resident).await;
    assert_eq!(
        sent_answers(&donor.sent, &donor.prepares),
        [(Command::RepairPrepare, 4), (Command::RepairDone, 4)],
        "only the resident round goes out while the read waits"
    );

    drop(held);
    donor.owner.settle_served_reads().await;
    assert_eq!(
        sent_answers(&donor.sent, &donor.prepares),
        [
            (Command::RepairPrepare, 1),
            (Command::RepairPrepare, 2),
            (Command::RepairPrepare, 3),
            (Command::RepairPrepare, 4),
            (Command::RepairDone, 4),
        ],
        "the repeated request is answered once"
    );
}

/// The running pump serves other frames while a round waits for its
/// released bodies, and answers that round once the bodies land.
#[compio::test]
async fn given_a_running_pump_when_a_round_waits_for_released_bodies_should_serve_other_frames() {
    const OTHER_REQUESTER: u8 = 0;
    const PUMP_WAITS_MAX: usize = 1000;
    let donor = &Box::pin(SegmentDonor::new(4)).await;
    connect_replica_on(&donor.owner.bus, OTHER_REQUESTER, 1);
    donor.sent.borrow_mut().clear();
    let deliver = |request: Message<RequestPreparesHeader>| {
        donor
            .sender
            .try_send(ShardFrame::consensus(
                donor.owner.id,
                MessageBag::RequestPrepares(request),
            ))
            .expect("fixture request fits the inbox");
    };
    let sent_frames = |count: usize| async move {
        for _ in 0..PUMP_WAITS_MAX {
            if donor.sent.borrow().len() >= count {
                return;
            }
            donor.owner.bus.sleep(Duration::from_millis(1)).await;
        }
        panic!(
            "the pump sent {} of {count} frames",
            donor.sent.borrow().len()
        );
    };
    let (stop, stopped) = channel(1);
    let pump = donor
        .owner
        .run_message_pump(stopped, Arc::new(AtomicBool::new(false)));
    let exercise = async {
        let held = donor.owner.served_reads.hold();
        deliver(repair_request(donor.namespace, 1, donor.prepares.len()));
        deliver(
            repair_request(donor.namespace, 4, donor.prepares.len()).transmute_header(
                |old, header: &mut RequestPreparesHeader| {
                    *header = old;
                    header.replica = OTHER_REQUESTER;
                },
            ),
        );
        sent_frames(2).await;
        assert_eq!(
            sent_answers(&donor.sent, &donor.prepares),
            [(Command::RepairPrepare, 4), (Command::RepairDone, 4)]
        );

        drop(held);
        sent_frames(5).await;
        assert_eq!(
            sent_answers(&donor.sent, &donor.prepares),
            [
                (Command::RepairPrepare, 1),
                (Command::RepairPrepare, 2),
                (Command::RepairPrepare, 3),
                (Command::RepairPrepare, 4),
                (Command::RepairDone, 4),
            ]
        );
        stop.try_send(()).unwrap();
    };
    let (fault, ()) = futures::join!(pump, exercise);
    assert!(fault.is_none());
}

/// The bodies can land after the partition left the shard. The serve
/// checks the state again, so it sends nothing, and a later request reads
/// again.
#[compio::test]
async fn given_a_read_of_released_bodies_when_the_partition_leaves_should_send_nothing() {
    let donor = Box::pin(SegmentDonor::new(4)).await;
    let partitions = donor.owner.plane.partitions();
    donor.sent.borrow_mut().clear();
    donor
        .owner
        .on_request_prepares(&repair_request(donor.namespace, 1, donor.prepares.len()))
        .await;
    let partition = partitions.remove(&donor.namespace).unwrap();
    donor.owner.settle_served_reads().await;
    assert!(donor.sent.borrow().is_empty());

    partitions.insert(donor.namespace, partition);
    assert_eq!(
        donor.answers(1).await,
        [
            (Command::RepairPrepare, 1),
            (Command::RepairPrepare, 2),
            (Command::RepairPrepare, 3),
            (Command::RepairPrepare, 4),
            (Command::RepairDone, 4),
        ]
    );
}

/// A read starts only after the pump took the bytes of the read before
/// it, so a busy pump holds the bodies of one round, not of every round
/// that waits.
#[compio::test]
async fn given_a_landed_read_when_the_pump_has_not_taken_it_should_start_no_other_read() {
    const OTHER_REQUESTER: u8 = 0;
    // Ample time for a second read of the fixture segment to land, if it
    // could start before the take.
    const SECOND_READ_WINDOW: Duration = Duration::from_millis(10);
    let donor = Box::pin(SegmentDonor::new(4)).await;
    connect_replica_on(&donor.owner.bus, OTHER_REQUESTER, 1);
    donor.sent.borrow_mut().clear();
    let round = [
        (Command::RepairPrepare, 1),
        (Command::RepairPrepare, 2),
        (Command::RepairPrepare, 3),
        (Command::RepairPrepare, 4),
        (Command::RepairDone, 4),
    ];
    let other = repair_request(donor.namespace, 1, donor.prepares.len()).transmute_header(
        |old, header: &mut RequestPreparesHeader| {
            *header = old;
            header.replica = OTHER_REQUESTER;
        },
    );
    donor
        .owner
        .on_request_prepares(&repair_request(donor.namespace, 1, donor.prepares.len()))
        .await;
    donor.owner.on_request_prepares(&other).await;

    donor.owner.served_reads.landed().await;
    donor.owner.bus.sleep(SECOND_READ_WINDOW).await;
    assert_eq!(
        donor.owner.served_reads.landed_count(),
        1,
        "the second read waits for the pump to take the first"
    );

    donor.owner.settle_served_reads().await;
    assert_eq!(
        sent_answers(&donor.sent, &donor.prepares),
        [round, round].concat()
    );
}

#[compio::test]
async fn given_a_detached_repair_read_when_the_requester_index_changes_owner_should_send_no_reply()
{
    const INCOMING: u8 = 3;
    const HEAD: u64 = 4;
    let donor = Box::pin(SegmentDonor::new(HEAD)).await;
    connect_replica_on(&donor.owner.bus, INCOMING, 1);
    let partitions = donor.owner.plane.partitions();
    let partition = partitions.get_by_ns(&donor.namespace).unwrap();
    partition.consensus().restore_commit_state(HEAD, HEAD);
    donor.sent.borrow_mut().clear();
    donor
        .owner
        .on_request_prepares(&repair_request(donor.namespace, 1, donor.prepares.len()))
        .await;
    assert!(!donor.owner.served_reads.is_empty());

    let target = GroupConfiguration::new(
        1.into(),
        ReplicaSet::new(&[0, INCOMING, REPAIR_BACKUP]).unwrap(),
        &[1, 2, 3].map(StorageIncarnation::from),
    )
    .unwrap();
    partition
        .consensus()
        .enter_configuration_in_place(target, REPAIR_VIEW)
        .unwrap();
    donor.owner.drop_transfers_for(donor.namespace.inner());
    donor.owner.settle_served_reads().await;
    assert!(
        donor.sent.borrow().is_empty(),
        "the incoming voter inherited a repair reply"
    );
}

/// A replay to a backup reads no released body that the replication
/// window refuses. A window with room for op 1 reads op 1 only, and a full
/// window reads nothing. The body of op 2 is corrupt, so a read of it
/// would drop ops 1..=2 from the ring.
#[compio::test]
async fn given_released_bodies_when_the_replication_window_refuses_them_should_not_read_them() {
    const HEAD: u64 = 3;
    let bus = Rc::new(IggyMessageBus::new(0));
    let replayed = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&replayed);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        let message =
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        if message.header().command == Command::Prepare {
            let prepare: Message<PrepareHeader> = message.try_into_typed().unwrap();
            captured.borrow_mut().push(prepare.header().op);
        }
        Ok(())
    }));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let (mut primary, prepares) = journaling_primary(&bus, namespace, HEAD, 1).await;
    let directory = tempfile::tempdir().unwrap();
    let (log_path, _) = attach_segment_files(&mut primary, directory.path(), false).await;
    let positions = release_bodies_to_segment(&primary, &log_path, &prepares);
    let mut segment = std::fs::read(&log_path).unwrap();
    segment[usize::try_from(positions[&2]).unwrap()] ^= 0xFF;
    std::fs::write(&log_path, &segment).unwrap();
    let partitions = owner.plane.partitions();
    partitions.remove(&namespace).unwrap();
    partitions.insert(namespace, primary);
    connect_replica_on(&bus, REPAIR_BACKUP, 1);
    let first = u64::from(prepares[0].header().size);
    let incarnation = {
        let consensus = partitions.get_by_ns(&namespace).unwrap().consensus();
        assert!(consensus.admit_replication(REPAIR_BACKUP, 1, first, ReplicationSend::Live));
        consensus.record_replication_failure(REPAIR_BACKUP, 1);
        let _checkpoint = consensus.record_replication_send(
            REPAIR_BACKUP,
            1,
            REPLICATION_BATCH_BYTES_MAX - first,
            ReplicationSend::Retransmit,
        );
        consensus.partition_incarnation()
    };
    let replay = |from_op| {
        Message::<RequestPreparesHeader>::new(size_of::<RequestPreparesHeader>()).transmute_header(
            |_, header: &mut RequestPreparesHeader| {
                header.command = Command::RequestPrepares;
                header.size = u32::try_from(size_of::<RequestPreparesHeader>()).unwrap();
                header.replica = REPAIR_BACKUP;
                header.group = namespace.inner();
                header.partition_incarnation = incarnation;
                header.from_op = from_op;
                header.to_op = HEAD;
            },
        )
    };
    let retained_from = || {
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .log
            .journal()
            .inner
            .repair_retained_from()
    };

    assert_eq!(
        owner.serve_prepares(&replay(1), true, None, None).await,
        None,
        "the body of op 1 is on disk"
    );
    owner.settle_served_reads().await;
    assert_eq!(*replayed.borrow(), [1], "the window must take op 1 only");
    assert_eq!(
        retained_from(),
        Some(1),
        "the replay must not read the body of op 2 that the window refuses"
    );
    assert_eq!(
        owner.serve_prepares(&replay(2), true, None, None).await,
        Some(1)
    );
    assert_eq!(*replayed.borrow(), [1], "a full window must take nothing");
    assert_eq!(
        retained_from(),
        Some(1),
        "a full window must not read a body"
    );
}

/// A log file that cannot be opened for now fails the read with an error
/// that can pass, like a file descriptor limit. A link that points at
/// itself stands in for it, because a lower limit would reach the other
/// tests in the process. The round answers without the released ops and
/// keeps them, so a later round serves them.
#[compio::test]
async fn given_a_log_file_that_cannot_be_opened_when_a_backup_requests_released_bodies_should_serve_them_once_it_opens()
 {
    let donor = Box::pin(SegmentDonor::new(3)).await;
    let segment = std::fs::read(&donor.log_path).unwrap();
    std::fs::remove_file(&donor.log_path).unwrap();
    std::os::unix::fs::symlink(&donor.log_path, &donor.log_path).unwrap();
    assert_eq!(donor.answers(1).await, [(Command::RepairDone, 0)]);

    std::fs::remove_file(&donor.log_path).unwrap();
    std::fs::write(&donor.log_path, &segment).unwrap();
    assert_eq!(
        donor.answers(1).await,
        [
            (Command::RepairPrepare, 1),
            (Command::RepairPrepare, 2),
            (Command::RepairPrepare, 3),
            (Command::RepairDone, 3),
        ]
    );
}

/// A whole batch that passes its own checks, but sits where the ring
/// expects another body, is never served: here the body of op 3 written
/// over the body of op 2, which has the same length.
#[compio::test]
async fn given_another_batch_at_a_released_body_position_when_a_backup_requests_it_should_not_serve_it()
 {
    let donor = Box::pin(SegmentDonor::new(4)).await;
    let body = |op: usize| &donor.prepares[op - 1].as_slice()[size_of::<PrepareHeader>()..];
    assert_eq!(body(2).len(), body(3).len());
    let mut segment = std::fs::read(&donor.log_path).unwrap();
    let op_2_start = usize::try_from(donor.positions[&2]).unwrap();
    segment[op_2_start..op_2_start + body(3).len()].copy_from_slice(body(3));
    std::fs::write(&donor.log_path, &segment).unwrap();

    assert_eq!(
        donor.answers(1).await,
        [(Command::RepairPrepare, 1), (Command::RepairDone, 1)],
        "the batch of op 3 is not served as op 2"
    );
    assert_eq!(
        donor.answers(2).await,
        [
            (Command::RangeEvicted, 3),
            (Command::RepairPrepare, 3),
            (Command::RepairPrepare, 4),
            (Command::RepairDone, 4),
        ]
    );
}

/// Released bodies that lie back to back in a segment file come back in
/// one read. A run ends at a gap in the file and at the end of its
/// segment, also where the next body starts at the same position in the
/// next file. Every body reaches the backup byte for byte.
#[compio::test]
async fn given_released_bodies_in_runs_across_two_segments_when_a_backup_requests_them_should_serve_each_one()
 {
    const HEAD: u64 = 6;
    const GAP: usize = 64;
    const SECOND_SEGMENT_START: u64 = 1000;
    let bus = Rc::new(IggyMessageBus::new(0));
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        captured.borrow_mut().push(
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap(),
        );
        Ok(())
    }));
    connect_replica_on(&bus, REPAIR_PRIMARY, 1);
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = primary_prepares(&bus, namespace, HEAD).await;
    let mut donor = repairing_replica(&bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
    donor.set_repair(None);
    let directory = tempfile::tempdir().unwrap();
    let (first_path, _) = attach_segment_files(&mut donor, directory.path(), false).await;
    for prepare in &prepares {
        donor.on_replicate(prepare.clone()).await;
    }
    let second_path =
        attach_next_segment_file(&mut donor, directory.path(), SECOND_SEGMENT_START).await;

    // Ops 1 and 2 back to back, a gap, then op 3 in the first file. Ops 4
    // and 5 back to back in the second file, op 4 where op 3 ends.
    let body = |op: u64| {
        &prepares[usize::try_from(op - 1).unwrap()].as_slice()[size_of::<PrepareHeader>()..]
    };
    let mut first = Vec::new();
    let mut second = Vec::new();
    let mut positions = BTreeMap::new();
    for op in 1..=2 {
        positions.insert(op, (0, first.len()));
        first.extend_from_slice(body(op));
    }
    first.resize(first.len() + GAP, u8::MAX);
    positions.insert(3, (0, first.len()));
    first.extend_from_slice(body(3));
    second.resize(first.len(), 0);
    for op in 4..=5 {
        positions.insert(op, (SECOND_SEGMENT_START, second.len()));
        second.extend_from_slice(body(op));
    }
    std::fs::write(&first_path, &first).unwrap();
    std::fs::write(&second_path, &second).unwrap();
    release_bodies(&donor, &prepares, |op| {
        positions
            .get(&op)
            .map(|&(segment_start, position)| partitions::BodyPosition {
                segment_start,
                position: u64::try_from(position).unwrap(),
            })
    });
    owner.plane.partitions().remove(&namespace).unwrap();
    owner.plane.partitions().insert(namespace, donor);

    assert_eq!(
        repair_answers(&owner, &sent, namespace, 1, &prepares).await,
        (1..=HEAD)
            .map(|op| (Command::RepairPrepare, op))
            .chain([(Command::RepairDone, HEAD)])
            .collect::<Vec<_>>()
    );
}

/// Past the ring budget of its shard, the tick releases the bodies that
/// segments hold, and the gauges report where it left the budget. A
/// backup that asks for the released ops still gets each one, read back
/// from the segment file.
#[compio::test]
async fn given_rings_past_the_shard_budget_when_the_shard_ticks_should_release_bodies_and_serve_them_from_segments()
 {
    const HEAD: u64 = 4;
    /// Partitions whose ring holds ops `1..=HEAD`.
    const WRITTEN: usize = 2;
    /// The buffer of a one-message prepare, which a ring charges for its
    /// body.
    const BODY_BUFFER_BYTES: usize = 4096;
    /// Room for the newest body of each ring and the headers of the
    /// released ones, not for one more body.
    const RING_BUDGET_BYTES: usize = (WRITTEN + 1) * BODY_BUFFER_BYTES;
    /// The second tick finds the shard within its budget.
    const TICKS: usize = 2;
    let bus = Rc::new(IggyMessageBus::new(0));
    let sent = capture_sent_frames(&bus);
    connect_replica_on(&bus, REPAIR_PRIMARY, 1);
    let budget = Rc::new(partitions::RepairRingBudget::new(RING_BUDGET_BYTES));
    let (owner, _sender) =
        test_owner_with_repair_budgets(&bus, None, None, Some(Rc::clone(&budget)));
    let directory = tempfile::tempdir().unwrap();
    let mut written = Vec::with_capacity(WRITTEN);
    for partition_id in 0..WRITTEN {
        let namespace = IggyNamespace::new(0, 0, partition_id);
        let prepares = primary_prepares(&bus, namespace, HEAD).await;
        let segment_directory = directory.path().join(partition_id.to_string());
        std::fs::create_dir(&segment_directory).unwrap();
        let (backup, log_path) =
            journaling_backup(&bus, namespace, &prepares, &segment_directory).await;
        let positions = write_bodies_to_segment(&log_path, &prepares);
        backup
            .log
            .journal()
            .inner
            .evict_prefix_located(prepares.len(), |op| first_segment_body(&positions, op));
        owner.plane.partitions().remove(&namespace).unwrap();
        owner.plane.partitions().insert(namespace, backup);
        written.push((namespace, prepares));
    }
    let grown = budget.usage();
    assert!(
        grown.charged_bytes > grown.budget_bytes,
        "the rings must start past the budget: {grown:?}"
    );

    for _ in 0..TICKS {
        assert!(owner.tick_partitions(&mut Vec::new()).await.is_none());
    }

    let shed = owner.metrics.repair_ring_shed_value();
    assert_eq!(
        shed.usage,
        budget.usage(),
        "the gauges report the budget as the tick left it"
    );
    assert!(
        shed.usage.charged_bytes <= shed.usage.budget_bytes.max(shed.usage.floor_bytes),
        "the tick left the rings past the budget: {:?}",
        shed.usage
    );
    assert_eq!(
        shed.entries_dropped, 0,
        "the shed dropped an entry while a body was left to release"
    );
    let mut released = 0;
    for (namespace, prepares) in &written {
        let partition = owner.plane.partitions().get_by_ns(namespace).unwrap();
        let journal = &partition.log.journal().inner;
        released += (1..=HEAD)
            .filter(|&op| {
                journal.repair_entry(op).is_none() && journal.evicted_header(op).is_some()
            })
            .count();
        assert_eq!(
            repair_answers(&owner, &sent, *namespace, 1, prepares).await,
            (1..=HEAD)
                .map(|op| (Command::RepairPrepare, op))
                .chain([(Command::RepairDone, HEAD)])
                .collect::<Vec<_>>(),
            "partition {namespace:?} serves every op, released or not"
        );
    }
    assert!(released > 0, "no ring holds an op without its body");
    assert_eq!(shed.bodies_released, released);
}

/// Asks `owner` for ops `from_op..` of `prepares` as the primary of
/// [`REPAIR_VIEW`], serves the reads that land, and returns what
/// [`sent_answers`] finds.
async fn repair_answers(
    owner: &IoTestShard,
    sent: &RefCell<Vec<Message<GenericHeader>>>,
    namespace: IggyNamespace,
    from_op: u64,
    prepares: &[Message<PrepareHeader>],
) -> Vec<(Command, u64)> {
    sent.borrow_mut().clear();
    owner
        .on_request_prepares(&repair_request(namespace, from_op, prepares.len()))
        .await;
    owner.settle_served_reads().await;
    sent_answers(sent, prepares)
}

#[compio::test]
async fn given_large_resident_repairs_when_serving_should_bound_bytes_and_allow_one_oversized_frame()
 {
    const HEAD: u64 = 3;
    for payload_bytes in [4 * 1024 * 1024, 12 * 1024 * 1024] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let sent = Rc::new(RefCell::new(Vec::new()));
        let captured = Rc::clone(&sent);
        bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
            captured.borrow_mut().push(
                Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice()))
                    .unwrap(),
            );
            Ok(())
        }));
        connect_replica_on(&bus, REPAIR_PRIMARY, 1);
        let (owner, _sender) = test_owner(&bus, None);
        let namespace = IggyNamespace::new(0, 0, 0);
        let prepares = sized_primary_prepares(&bus, namespace, HEAD, payload_bytes).await;
        let mut donor =
            repairing_replica(&bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
        donor.set_repair(None);
        for prepare in &prepares {
            donor.on_replicate(prepare.clone()).await;
        }
        owner.plane.partitions().remove(&namespace).unwrap();
        owner.plane.partitions().insert(namespace, donor);

        let mut from_op = 1;
        while from_op <= HEAD {
            let answers = repair_answers(&owner, &sent, namespace, from_op, &prepares).await;
            let served: Vec<_> = answers
                .iter()
                .filter(|(command, _)| *command == Command::RepairPrepare)
                .map(|(_, op)| *op)
                .collect();
            assert!(
                !served.is_empty(),
                "a legal oversized frame must make progress"
            );
            let bytes: usize = served
                .iter()
                .map(|op| prepares[usize::try_from(op - 1).unwrap()].total_len())
                .sum();
            assert!(
                bytes <= usize::try_from(crate::REPAIR_BYTES_MAX).unwrap() || served.len() == 1,
                "resident response exceeded the byte budget: {bytes} bytes, ops {served:?}"
            );
            let through = *served.last().unwrap();
            assert_eq!(answers.last(), Some(&(Command::RepairDone, through)));
            assert_eq!(served, (from_op..=through).collect::<Vec<_>>());
            from_op = through + 1;
        }
    }
}

/// A primary whose evicted ring released bodies of 1 MiB to their segment
/// reads at most `REPAIR_BYTES_MAX` of them per round, from the
/// bottom of the window. A backup that adopted the view walks its unproven
/// log down from the hole below the adopted head. Each window starts above
/// the bodies the backup holds below the hole, and a round that brought
/// such bodies pulls the next window at once, so the walk reaches the hole
/// and proves the log without a state transfer.
#[compio::test]
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "the catch-all arm handles every answer other than `RepairPrepare` as a range \
              reply, and asserts that no `RangeEvicted` comes"
)]
async fn given_released_bodies_past_the_disk_budget_when_a_backup_walks_down_should_reach_the_hole()
{
    const HEAD: u64 = 40;
    const BATCH_BYTES: usize = 1024 * 1024;
    const NEW_VIEW: u32 = REPAIR_VIEW + 3;
    const EXCHANGES_MAX: usize = 32;
    let primary_bus = Rc::new(IggyMessageBus::new(0));
    let backup_bus = Rc::new(IggyMessageBus::new(0));
    let served = capture_replica_frames(&primary_bus);
    let requested = capture_replica_frames(&backup_bus);
    connect_replica_on(&primary_bus, REPAIR_BACKUP, 1);
    connect_replica_on(&backup_bus, REPAIR_PRIMARY, 1);
    let namespace = IggyNamespace::new(0, 0, 0);
    let prepares = sized_primary_prepares(&primary_bus, namespace, HEAD, BATCH_BYTES).await;
    served.borrow_mut().clear();

    let mut consensus = VsrConsensus::new(
        1,
        REPAIR_PRIMARY,
        3,
        namespace.inner(),
        Rc::clone(&primary_bus),
        LocalPipeline::new(),
    );
    consensus.set_view(NEW_VIEW);
    consensus.set_log_view(NEW_VIEW);
    consensus.init();
    consensus.advance_commit_max(HEAD);
    let mut primary = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        IggyByteSize::from(SEGMENT_BYTES),
    );
    let directory = tempfile::tempdir().unwrap();
    let (log_path, _) = attach_segment_files(&mut primary, directory.path(), false).await;
    for prepare in &prepares {
        primary
            .log
            .journal()
            .inner
            .append(prepare.clone().into_frozen())
            .await
            .unwrap();
    }
    release_bodies_to_segment(&primary, &log_path, &prepares);
    let (primary_owner, _primary_sender) = test_owner(&primary_bus, None);
    primary_owner.plane.partitions().remove(&namespace).unwrap();
    primary_owner.plane.partitions().insert(namespace, primary);

    let (backup_owner, _backup_sender) = test_owner(&backup_bus, None);
    backup_owner.set_repair_retry_ticks(1);
    let mut backup = repairing_replica(
        &backup_bus,
        namespace,
        (REPAIR_BACKUP, 3),
        REPAIR_PRIMARY,
        0,
        0,
    );
    backup.set_repair(None);
    let partitions = backup_owner.plane.partitions();
    partitions.remove(&namespace).unwrap();
    partitions.insert(namespace, backup);
    backup_owner
        .on_start_view(start_view_suffix(
            namespace,
            NEW_VIEW,
            HEAD,
            HEAD,
            &[*prepares.last().unwrap().header()],
        ))
        .await;
    let backup = partitions.get_by_ns(&namespace).unwrap();
    let hole = backup.consensus().view_log_repair_op().unwrap();
    assert!(!backup.consensus().view_log_entry_proven(hole));

    let mut stall_ticks = 0;
    for _ in 0..EXCHANGES_MAX {
        if !backup.consensus().view_log_unproven() {
            break;
        }
        let requests: Vec<_> = requested
            .borrow_mut()
            .drain(..)
            .filter(|(_, frame)| frame.header().command == Command::RequestPrepares)
            .collect();
        if requests.is_empty() {
            stall_ticks += 1;
            assert!(
                backup_owner
                    .tick_partitions(&mut Vec::new())
                    .await
                    .is_none()
            );
            continue;
        }
        for (peer, request) in requests {
            assert_eq!(peer, REPAIR_PRIMARY, "the walk left the primary");
            primary_owner
                .on_request_prepares(&request.try_into_typed().unwrap())
                .await;
            primary_owner.settle_served_reads().await;
        }
        let frames: Vec<_> = served.borrow_mut().drain(..).collect();
        for (_, frame) in frames {
            match frame.header().command {
                Command::RepairPrepare => {
                    backup_owner
                        .on_repair_prepare(frame.try_into_typed().unwrap())
                        .await;
                }
                command => {
                    assert_ne!(command, Command::RangeEvicted, "the primary holds every op");
                    backup_owner
                        .on_repair_range_reply(&frame.try_into_typed().unwrap())
                        .await;
                }
            }
        }
    }
    assert!(
        !backup.consensus().view_log_unproven(),
        "the walk never reached its hole at op {hole}"
    );
    assert_eq!(
        stall_ticks, 0,
        "a round that brought ops below the hole pulls the next window at once"
    );
    assert!(backup.log.journal().inner.holds_op(hole));
    assert!(backup.transfer().is_none());
    assert_eq!(
        backup.consensus().state_transfer_stage(),
        consensus::StateTransferStage::Idle
    );
}

/// Frames a shard sent to claimed replicas, each with its replica.
type ReplicaFrames = Rc<RefCell<Vec<(u8, Message<GenericHeader>)>>>;

/// Every frame the shard on `bus` sends to a claimed replica, with that
/// replica.
fn capture_replica_frames(bus: &IggyMessageBus) -> ReplicaFrames {
    let frames = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&frames);
    bus.set_replica_forward_fn(Box::new(move |replica, _, frame| {
        captured.borrow_mut().push((
            replica,
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap(),
        ));
        Ok(())
    }));
    frames
}

/// A primary of [`REPAIR_VIEW`] that journaled ops `1..=head` and released
/// every body but the newest one to the log file of its first segment.
struct SegmentDonor {
    owner: IoTestShard,
    sent: Rc<RefCell<Vec<Message<GenericHeader>>>>,
    namespace: IggyNamespace,
    prepares: Vec<Message<PrepareHeader>>,
    log_path: PathBuf,
    /// The position of each released body in the log file.
    positions: BTreeMap<u64, u64>,
    sender: TaggedSender,
    _directory: tempfile::TempDir,
}

impl SegmentDonor {
    async fn new(head: u64) -> Self {
        let bus = Rc::new(IggyMessageBus::new(0));
        let sent = capture_sent_frames(&bus);
        connect_replica_on(&bus, REPAIR_PRIMARY, 1);
        let (owner, sender) = test_owner(&bus, None);
        let namespace = IggyNamespace::new(0, 0, 0);
        let prepares = primary_prepares(&bus, namespace, head).await;
        let directory = tempfile::tempdir().unwrap();
        let (donor, log_path) =
            journaling_backup(&bus, namespace, &prepares, directory.path()).await;
        let positions = release_bodies_to_segment(&donor, &log_path, &prepares);
        owner.plane.partitions().remove(&namespace).unwrap();
        owner.plane.partitions().insert(namespace, donor);
        Self {
            owner,
            sent,
            namespace,
            prepares,
            log_path,
            positions,
            sender,
            _directory: directory,
        }
    }

    /// See [`repair_answers`].
    async fn answers(&self, from_op: u64) -> Vec<(Command, u64)> {
        repair_answers(
            &self.owner,
            &self.sent,
            self.namespace,
            from_op,
            &self.prepares,
        )
        .await
    }
}

/// A backup of [`REPAIR_VIEW`] that journaled `prepares` over segment
/// files in `directory`, with the path of its log file.
async fn journaling_backup(
    bus: &Rc<IggyMessageBus>,
    namespace: IggyNamespace,
    prepares: &[Message<PrepareHeader>],
    directory: &Path,
) -> (IggyPartition<Rc<IggyMessageBus>, HeldSuperblock>, PathBuf) {
    let mut backup = repairing_replica(bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
    backup.set_repair(None);
    let (log_path, _) = attach_segment_files(&mut backup, directory, false).await;
    for prepare in prepares {
        backup.on_replicate(prepare.clone()).await;
    }
    (backup, log_path)
}

/// Writes the bodies of `prepares`, which `donor` journaled, back to back
/// into the log file of the first segment at `log_path`, and releases
/// them there with [`release_bodies`]. Returns the position of each body
/// in the file.
fn release_bodies_to_segment(
    donor: &IggyPartition<Rc<IggyMessageBus>, HeldSuperblock>,
    log_path: &Path,
    prepares: &[Message<PrepareHeader>],
) -> BTreeMap<u64, u64> {
    let positions = write_bodies_to_segment(log_path, prepares);
    release_bodies(donor, prepares, |op| first_segment_body(&positions, op));
    positions
}

/// Writes the bodies of `prepares` back to back into the log file of the
/// first segment at `log_path`, and returns the position of each body in
/// the file.
fn write_bodies_to_segment(
    log_path: &Path,
    prepares: &[Message<PrepareHeader>],
) -> BTreeMap<u64, u64> {
    let mut segment = Vec::new();
    let mut positions = BTreeMap::new();
    for prepare in prepares {
        positions.insert(prepare.header().op, u64::try_from(segment.len()).unwrap());
        segment.extend_from_slice(&prepare.as_slice()[size_of::<PrepareHeader>()..]);
    }
    std::fs::write(log_path, &segment).unwrap();
    positions
}

/// Where the log file of the first segment holds the body of `op`.
fn first_segment_body(positions: &BTreeMap<u64, u64>, op: u64) -> Option<partitions::BodyPosition> {
    positions
        .get(&op)
        .map(|&position| partitions::BodyPosition {
            segment_start: 0,
            position,
        })
}

/// Moves `prepares`, which `donor` journaled, into its evicted ring with
/// every body but the newest one released to the place `locate` names.
fn release_bodies(
    donor: &IggyPartition<Rc<IggyMessageBus>, HeldSuperblock>,
    prepares: &[Message<PrepareHeader>],
    locate: impl Fn(u64) -> Option<partitions::BodyPosition>,
) {
    let journal = &donor.log.journal().inner;
    // Room for the body of the newest op only.
    journal.set_ring_caps(
        partitions::EVICTED_RING_CAPACITY,
        u64::try_from(prepares.last().unwrap().as_slice().len()).unwrap(),
    );
    journal.evict_prefix_located(prepares.len(), locate);
}

/// Adds a segment that starts at `start_offset` behind the ones of
/// `partition`, backed by a fresh log file in `directory`, and returns the
/// path of that file.
async fn attach_next_segment_file(
    partition: &mut IggyPartition<Rc<IggyMessageBus>, HeldSuperblock>,
    directory: &Path,
    start_offset: u64,
) -> PathBuf {
    let log_path = directory.join(format!("{start_offset:020}.log"));
    let index_path = directory.join(format!("{start_offset:020}.index"));
    let storage = SegmentStorage::new(
        log_path.to_str().unwrap(),
        index_path.to_str().unwrap(),
        0,
        0,
        false,
    )
    .await
    .unwrap();
    partition.log.add_persisted_segment(
        Segment::new(start_offset, IggyByteSize::from(SEGMENT_BYTES)),
        storage,
        None,
        None,
    );
    log_path
}
