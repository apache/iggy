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

/// Parks `request` after a first disk read that selected only offset 0, with
/// that message evicted from the journal.
async fn parked_after_disk_read(
    owner: &TestShard,
    request: DeferredPollRequest,
) -> Receiver<PartitionReadReply> {
    let first_read = resident_read(owner, request.consumer, request.args.count);
    evict_messages_for_disk_dispatch(owner, namespace());
    let replies = submit(owner, request).await;
    assert_eq!(owner.bus.spawned_tasks.borrow().len(), 1, "a disk read");
    // Dropping the captured read frees its completion slot and reservation,
    // and the result arrives as a read of the evicted message would.
    owner.bus.spawned_tasks.borrow_mut().clear();
    owner.on_deferred_poll_completed(1, first_read).await;
    pending(&replies);
    replies
}

fn resident_read(owner: &TestShard, consumer: PollingConsumer, count: u32) -> PollReadResult {
    owner
        .plane
        .partitions()
        .build_poll_snapshot(
            &namespace(),
            consumer,
            &PollingArgs::new(PollingStrategy::offset(0), count, false),
        )
        .unwrap()
        .execute_resident()
}

/// Commits `payloads` and, like a persisted topic on one replica, can drop
/// them from the journal in the same step.
async fn commit_and_evict(owner: &TestShard, payloads: &[&str], request: u64, evict: bool) {
    commit(owner, payloads, request).await;
    if evict {
        evict_messages_for_disk_dispatch(owner, namespace());
    }
}

/// Routes timestamp polls to the disk, as segment bytes do.
fn persist_segment_bytes(owner: &TestShard) {
    let partitions = owner.plane.partitions();
    let mut partition = partitions.remove(&namespace()).unwrap();
    partition.log.active_segment_mut().size = IggyByteSize::from(1);
    partitions.insert(namespace(), partition);
}

#[compio::test]
async fn waiter_reads_from_disk_again_only_once_new_messages_can_reach_min_count() {
    for evict in [false, true] {
        let owner = owner(&["first"]).await;
        let replies = parked_after_disk_read(&owner, request(&owner, 3, false, false)).await;

        commit_and_evict(&owner, &["second"], 2, evict).await;
        owner.service_deferred_polls().await;
        pending(&replies);
        assert!(
            owner.bus.spawned_tasks.borrow().is_empty(),
            "two of three messages start no read, evicted: {evict}"
        );
        assert_eq!(
            owner.deferred_polls.state.borrow().waiters[&1]
                .last_visibility
                .map(|visibility| visibility.offset),
            Some(Some(1))
        );

        commit_and_evict(&owner, &["third"], 3, evict).await;
        owner.service_deferred_polls().await;
        assert_eq!(
            owner.bus.spawned_tasks.borrow().len(),
            1,
            "three messages start a read, evicted: {evict}"
        );
    }
}

#[compio::test]
async fn timestamp_waiter_reads_again_only_once_new_messages_can_reach_min_count() {
    let owner = owner(&["first"]).await;
    let mut request = request(&owner, 3, false, false);
    request.args = PollingArgs::new(PollingStrategy::timestamp(IggyTimestamp::from(0)), 3, false);
    persist_segment_bytes(&owner);
    let replies = parked_after_disk_read(&owner, request).await;

    commit(&owner, &["second"], 2).await;
    owner.service_deferred_polls().await;
    pending(&replies);
    assert!(
        owner.bus.spawned_tasks.borrow().is_empty(),
        "two of three messages start no read"
    );

    commit(&owner, &["third"], 3).await;
    owner.service_deferred_polls().await;
    assert_eq!(owner.bus.spawned_tasks.borrow().len(), 1);
}

#[compio::test]
async fn waiter_below_min_count_reads_again_once_new_bytes_reach_the_byte_limit() {
    // Payloads of one length keep every batch at `batch_bytes`.
    let owner = owner(&["first"]).await;
    let mut request = request(&owner, 100, false, false);
    let batch_bytes = resident_read(&owner, request.consumer, 1).encoded_bytes();
    request.options.max_bytes =
        u32::try_from(POLL_RESPONSE_HEADER_SIZE + batch_bytes * 5 / 2).unwrap();
    let replies = parked_after_disk_read(&owner, request).await;

    commit(&owner, &["third"], 2).await;
    owner.service_deferred_polls().await;
    pending(&replies);
    assert!(
        owner.bus.spawned_tasks.borrow().is_empty(),
        "two batches stay below the byte limit"
    );

    commit(&owner, &["fifth"], 3).await;
    owner.service_deferred_polls().await;
    assert_eq!(
        owner.bus.spawned_tasks.borrow().len(),
        1,
        "three batches reach the byte limit before min_count"
    );
}

#[compio::test]
async fn commit_below_min_count_probes_no_parked_waiter() {
    // One waiter more than a pump turn serves, so a probe of each would leave
    // one queued.
    const WAITERS: usize = SERVICE_BUDGET + 1;
    for reach_min_count in [true, false] {
        let owner = owner(&["first"]).await;
        let mut waiters = Vec::with_capacity(WAITERS);
        for _ in 0..WAITERS {
            waiters.push(submit(&owner, request(&owner, 3, false, false)).await);
        }

        commit(&owner, &["second"], 2).await;
        owner.service_deferred_polls().await;
        waiters.iter().for_each(pending);
        {
            let state = owner.deferred_polls.state.borrow();
            assert!(
                state.ready.is_empty(),
                "two of three messages probe no waiter"
            );
            assert!(
                state.waiters.values().all(|waiter| {
                    waiter.last_visibility.map(|visibility| visibility.offset) == Some(Some(1))
                }),
                "each waiter counts the second message"
            );
        }

        if reach_min_count {
            commit(&owner, &["third"], 3).await;
        } else {
            owner.bus.now.set(DEADLINE);
        }
        owner.service_deferred_polls().await;
        owner.service_deferred_polls().await;
        let expected: &[u64] = if reach_min_count { &[0, 1, 2] } else { &[0, 1] };
        for replies in &waiters {
            assert_eq!(
                offsets(replies),
                expected,
                "min_count reached: {reach_min_count}"
            );
        }
    }
}

#[compio::test]
async fn replacement_history_rejects_parked_poll_on_its_next_signal() {
    let owner = owner(&["old"]).await;
    let replies = submit(&owner, request(&owner, 2, false, false)).await;
    let (replacement, _) = partition_with_messages(&owner.bus, namespace(), &["new"]).await;
    owner.plane.partitions().insert(namespace(), replacement);
    // A partition publishes its visibility when it replaces its history.
    owner.deferred_polls.signals.borrow_mut().mark(namespace());
    owner.service_deferred_polls().await;
    assert!(matches!(
        replies.try_recv(),
        Ok(PartitionReadReply::Rejected(
            IggyError::TransientNotAccepted
        ))
    ));
}

#[compio::test]
async fn given_a_delete_fence_when_admitting_reads_should_apply_it_only_to_its_incarnation() {
    const REPLACEMENT_REVISION: u64 = CREATED_REVISION + 2;
    for revision in [CREATED_REVISION, REPLACEMENT_REVISION] {
        let owner = shard_of(0, PollTestBus::default(), &[&["new"]], REPLACEMENT_REVISION).await;
        let (mut partition, config) =
            partition_with_messages_at_revision(&owner.bus, namespace(), &["old"], revision).await;
        delete_history(&mut partition, &config, revision + 1).await;
        owner.plane.partitions().insert(namespace(), partition);
        owner.shards_table.insert(
            namespace(),
            PartitionLocation::new(ShardId::new(0), revision),
        );
        let expected = if revision == REPLACEMENT_REVISION {
            IggyError::HistoryUnavailable
        } else {
            IggyError::TransientNotAccepted
        };
        for group in [false, true] {
            for primary in [false, true] {
                for auto_commit in [false, true] {
                    let mut request = request(&owner, 1, group, auto_commit);
                    request.context.primary = primary;
                    let replies = submit(&owner, request).await;
                    let reply = replies.try_recv();
                    assert!(
                        matches!(&reply, Ok(PartitionReadReply::Rejected(error)) if error == &expected),
                        "revision {revision}, group {group}, primary {primary}, auto_commit {auto_commit}: {reply:?}"
                    );
                    assert_released(&owner);
                }
                let target = if group {
                    group_target(&owner, 0, PollingStrategy::offset(0))
                } else {
                    readiness_target(&owner, 0, PollingStrategy::offset(0))
                };
                let (reply, replies) = channel(1);
                owner.admit_readiness_wait(
                    ReadinessWait {
                        context: DeferredPollContext {
                            primary,
                            ..readiness_caller()
                        },
                        targets: vec![target],
                        deadline: DEADLINE,
                        min_count: ANY_MESSAGE,
                    },
                    &reply,
                    None,
                );
                let reply = replies.try_recv();
                assert!(
                    matches!(&reply, Ok(PartitionReadReply::Rejected(error)) if error == &expected),
                    "readiness, revision {revision}, group {group}, primary {primary}: {reply:?}"
                );
                assert_released(&owner);
            }
        }
    }
}

#[compio::test]
async fn given_a_stale_incarnation_when_checking_primary_should_wait_for_its_replacement() {
    const REPLACEMENT_REVISION: u64 = CREATED_REVISION + 1;
    let owner = shard_of(0, PollTestBus::default(), &[&["new"]], REPLACEMENT_REVISION).await;
    let request = request(&owner, 1, false, false);
    for backup in [false, true] {
        for revision in [CREATED_REVISION, REPLACEMENT_REVISION] {
            let status = PartitionStatus {
                deleted: false,
                backup,
                unstable: false,
                view_started: true,
                primary: !backup,
                refers_readers: false,
                epoch: 0,
                incarnation: Some(revision),
            };
            let expected = if revision != REPLACEMENT_REVISION {
                Err(IggyError::TransientNotAccepted)
            } else if backup {
                Err(IggyError::NotPrimary)
            } else {
                Ok(true)
            };
            assert_eq!(
                status.check(
                    namespace(),
                    true,
                    &request.metadata,
                    request.consumer,
                    |_| None
                ),
                expected,
                "revision {revision}, backup {backup}"
            );
        }
    }
}

#[compio::test]
async fn given_a_backup_when_checking_a_read_that_needs_no_primary_should_serve_unless_it_refers_readers()
 {
    let owner = owner(&["message"]).await;
    let request = request(&owner, 1, false, false);
    for refers_readers in [false, true] {
        for primary in [false, true] {
            let status = PartitionStatus {
                deleted: false,
                backup: true,
                unstable: false,
                view_started: true,
                primary: false,
                refers_readers,
                epoch: 0,
                incarnation: Some(CREATED_REVISION),
            };
            let expected = if primary || refers_readers {
                Err(IggyError::NotPrimary)
            } else {
                Ok(true)
            };
            assert_eq!(
                status.check(
                    namespace(),
                    primary,
                    &request.metadata,
                    request.consumer,
                    |_| None
                ),
                expected,
                "refers_readers {refers_readers}, primary {primary}"
            );
        }
    }
}

#[compio::test]
async fn given_a_backup_that_heard_a_newer_view_when_checking_a_read_should_refer_it_to_the_primary()
 {
    let owner = owner(&["message"]).await;
    let request = request(&owner, 1, false, false);
    let partition = normal_backup(PollTestBus::default(), namespace(), CREATED_REVISION);
    let check = || {
        PartitionStatus::of(&partition, Some(CREATED_REVISION)).check(
            namespace(),
            false,
            &request.metadata,
            request.consumer,
            |_| None,
        )
    };
    assert_eq!(check(), Ok(true), "a backup that hears its primary serves");

    let consensus = partition.consensus();
    consensus.observe_newer_view(consensus.view() + 1);

    assert!(consensus.is_normal_backup() && !consensus.heartbeat_timed_out());
    assert_eq!(check(), Err(IggyError::NotPrimary));
}

#[compio::test]
async fn given_a_damaged_local_batch_when_a_rack_read_fails_should_refer_only_a_backup_reader_to_the_primary()
 {
    for backup in [false, true] {
        let owner = owner(&["message"]).await;
        evict_messages_for_disk_dispatch(&owner, namespace());
        // The partition has no files, so no read finds the bytes of this
        // segment, as with a damaged batch.
        owner
            .plane
            .partitions()
            .get_mut_by_ns(&namespace())
            .unwrap()
            .log
            .active_segment_mut()
            .size = IggyByteSize::from(1);
        let mut rack_read = request(&owner, 1, false, false);
        rack_read.args = PollingArgs::new(PollingStrategy::offset(0), 1, false);
        let (consumer, args) = (rack_read.consumer, rack_read.args.clone());
        let replies = submit(&owner, rack_read).await;
        assert_eq!(owner.bus.spawned_tasks.borrow().len(), 1, "a disk read");
        owner.bus.spawned_tasks.borrow_mut().clear();
        let failure = owner
            .plane
            .partitions()
            .build_poll_snapshot(&namespace(), consumer, &args)
            .unwrap()
            .execute()
            .await
            .permanent_read_failure();
        assert_eq!(failure, Some(IggyError::CannotReadMessage));
        // A completion checks the history of the waiter first, which another
        // partition replaces, so the waiter is rejected as that completion
        // rejects it.
        let waiter = owner
            .deferred_polls
            .state
            .borrow_mut()
            .waiters
            .remove(&1)
            .unwrap();
        if backup {
            owner.plane.partitions().insert(
                namespace(),
                normal_backup(PollTestBus::default(), namespace(), CREATED_REVISION),
            );
        }

        owner.reject_deferred_poll(1, &waiter, IggyError::CannotReadMessage);

        // The primary of the partition keeps the failure, as no other node
        // holds a better copy.
        let expected = if backup {
            IggyError::NotPrimary
        } else {
            IggyError::CannotReadMessage
        };
        let reply = replies.try_recv();
        assert!(
            matches!(&reply, Ok(PartitionReadReply::Rejected(error)) if *error == expected),
            "backup {backup}: {reply:?}"
        );
    }
}

#[compio::test]
async fn given_a_pending_view_write_when_checking_a_primary_poll_should_refuse_until_it_lands() {
    let owner = owner(&["message"]).await;
    let request = request(&owner, 1, false, false);
    let partition =
        primary_with_pending_view_write(PollTestBus::default(), namespace(), CREATED_REVISION);
    for landed in [false, true] {
        if landed {
            assert!(partition.persist_superblock_if_needed().await);
            grant_quorum_lease(partition.consensus());
        }
        // A read meant for a replica that reaches the primary waits for the
        // same view write and lease as one that needs the primary.
        for primary in [false, true] {
            let expected = if landed {
                Ok(true)
            } else {
                Err(IggyError::TransientNotAccepted)
            };
            assert_eq!(
                PartitionStatus::of(&partition, Some(CREATED_REVISION)).check(
                    namespace(),
                    primary,
                    &request.metadata,
                    request.consumer,
                    |_| None
                ),
                expected,
                "landed {landed}, primary {primary}"
            );
        }
    }
}

#[compio::test]
async fn read_budget_caps_a_resident_reply_after_its_first_message() {
    let owner = owner(&["first", "second"]).await;
    owner.set_deferred_poll_config(DeferredPollConfig {
        max_read_bytes: 1,
        ..Default::default()
    });
    let replies = submit(&owner, request(&owner, 2, false, false)).await;
    assert_eq!(offsets(&replies), [0]);
}

#[compio::test]
async fn full_result_completes_before_deadline() {
    let owner = owner(&["first", "second"]).await;
    let replies = submit(&owner, request(&owner, 2, false, false)).await;
    assert_eq!(offsets(&replies), [0, 1]);
    assert!(owner.deferred_polls.state.borrow().waiters.is_empty());
    assert_eq!(
        owner.deferred_polls.inflight_bytes.load(Ordering::Relaxed),
        0
    );
}

#[compio::test]
async fn partial_result_waits_until_deadline_without_progress() {
    for group in [false, true] {
        let owner = owner(&["first", "second"]).await;
        let request = request(&owner, 3, group, false);
        let consumer = request.consumer;
        let replies = submit(&owner, request).await;
        pending(&replies);
        assert_eq!(
            owner
                .plane
                .partitions()
                .consumer_offset_read(&namespace(), consumer)
                .unwrap()
                .0,
            None
        );
        owner.bus.now.set(DEADLINE - 1);
        owner.service_deferred_polls().await;
        pending(&replies);
        owner.bus.now.set(DEADLINE);
        owner.service_deferred_polls().await;
        assert_eq!(offsets(&replies), [0, 1]);
        assert!(
            owner.bus.spawned_tasks.borrow().is_empty(),
            "resident expiry does not require IO"
        );
        assert!(owner.deferred_polls.state.borrow().deadlines.is_empty());
    }
}

#[compio::test]
async fn a_committing_poll_whose_cancel_won_stores_nothing_and_a_commit_makes_the_cancel_lose() {
    // A cancel proved nothing: a read that the owner served had stored its
    // offset, the aborted request got no reply, and its batch was lost.
    let owner = owner(&["first"]).await;
    let cancelled = CommitGate::default();
    assert!(cancelled.cancel());
    let mut poll = request(&owner, 1, false, true);
    poll.commit_gate = Some(cancelled);

    let replies = submit(&owner, poll).await;

    assert!(matches!(
        replies.try_recv(),
        Ok(PartitionReadReply::Rejected(
            IggyError::TransientNotAccepted
        ))
    ));
    assert_eq!(stored_offset(&owner, PollingConsumer::Consumer(0, 0)), None);
    let open = CommitGate::default();
    let mut poll = request(&owner, 1, false, true);
    poll.commit_gate = Some(open.clone());
    assert_eq!(offsets(&submit(&owner, poll).await), [0]);
    assert_eq!(
        stored_offset(&owner, PollingConsumer::Consumer(0, 0)),
        Some(0)
    );
    assert!(!open.cancel(), "a cancel after a commit loses");
}

#[compio::test]
async fn readiness_expiry_returns_committed_data_even_after_the_wait() {
    for arrival in [DEADLINE - 1, DEADLINE, DEADLINE + 1] {
        let owner = owner(&["first"]).await;
        owner
            .plane
            .partitions()
            .get_mut_by_ns(&namespace())
            .unwrap()
            .set_offset_space_used(false);
        let replies = submit(&owner, request(&owner, 1, false, true)).await;
        pending(&replies);
        owner.bus.now.set(arrival);
        owner
            .plane
            .partitions()
            .get_mut_by_ns(&namespace())
            .unwrap()
            .set_offset_space_used(true);
        owner.service_deferred_polls().await;
        assert_eq!(offsets(&replies), vec![0]);
    }
}

#[compio::test]
async fn expired_or_cancelled_waiter_discards_queued_read_without_progress() {
    for cancel in [false, true] {
        let owner = owner(&["first"]).await;
        let request = request(&owner, 2, false, true);
        let consumer = request.consumer;
        let replies = submit(&owner, request).await;
        let id = *owner
            .deferred_polls
            .state
            .borrow()
            .waiters
            .keys()
            .next()
            .unwrap();
        let result = owner
            .plane
            .partitions()
            .build_poll_snapshot(
                &namespace(),
                consumer,
                &PollingArgs {
                    kind: PollingKind::First,
                    value: 0,
                    count: 1,
                    auto_commit: true,
                },
            )
            .unwrap()
            .execute_resident();
        // A read dispatched before expiry still owns its byte reservation after cancellation.
        let reservation = owner
            .deferred_polls
            .reserve_read(read_bytes(&owner))
            .unwrap();
        owner
            .poll_completions
            .try_reserve_deferred(namespace(), id, Some(reservation))
            .unwrap()
            .complete(result)
            .await;
        owner.bus.now.set(DEADLINE);
        if cancel {
            drop(replies);
        } else {
            owner.service_deferred_polls().await;
            assert_eq!(offsets(&replies), [0]);
        }
        assert!(owner.deferred_polls.inflight_bytes.load(Ordering::Relaxed) > 0);
        let completion = owner.poll_completions.try_recv().unwrap();
        assert!(owner.deferred_polls.inflight_bytes.load(Ordering::Relaxed) > 0);
        owner.on_poll_completed(*completion).await;
        assert!(owner.deferred_polls.state.borrow().waiters.is_empty());
        assert_eq!(
            owner.deferred_polls.inflight_bytes.load(Ordering::Relaxed),
            0
        );
        if cancel {
            assert_eq!(
                owner
                    .plane
                    .partitions()
                    .consumer_offset_read(&namespace(), consumer)
                    .unwrap()
                    .0,
                None
            );
        }
    }
}

#[compio::test]
async fn replacement_history_invalidates_pending_manual_poll() {
    let owner = owner(&["old"]).await;
    let replies = submit(&owner, request(&owner, 2, false, false)).await;
    let (replacement, _) = partition_with_messages(&owner.bus, namespace(), &["new"]).await;
    owner.plane.partitions().insert(namespace(), replacement);
    owner.bus.now.set(DEADLINE);
    owner.service_deferred_polls().await;
    assert!(matches!(
        replies.try_recv(),
        Ok(PartitionReadReply::Rejected(
            IggyError::TransientNotAccepted
        ))
    ));
}

#[compio::test]
async fn given_a_primary_that_heard_a_newer_view_when_checking_a_replica_read_should_refuse_it() {
    let owner = owner(&["message"]).await;
    let request = request(&owner, 1, false, false);
    let (partition, _) = partition_with_messages(&owner.bus, namespace(), &["message"]).await;
    let check = |primary| {
        PartitionStatus::of(&partition, Some(CREATED_REVISION)).check(
            namespace(),
            primary,
            &request.metadata,
            request.consumer,
            |_| None,
        )
    };
    assert_eq!(
        check(false),
        Ok(true),
        "a current primary serves a replica read"
    );

    let consensus = partition.consensus();
    consensus.observe_newer_view(consensus.view() + 1);

    assert!(consensus.is_primary() && !consensus.is_normal_backup());
    for primary in [false, true] {
        assert_eq!(
            check(primary),
            Err(IggyError::TransientNotAccepted),
            "primary {primary}"
        );
    }
}

#[compio::test]
async fn given_a_partition_status_when_epoch_changes_or_source_seals_should_reject_poll() {
    let owner = owner(&["message"]).await;
    let request = request(&owner, 1, false, false);
    let sealed_status = PartitionStatus {
        deleted: false,
        backup: false,
        unstable: true,
        view_started: true,
        primary: true,
        refers_readers: false,
        epoch: 1,
        incarnation: Some(CREATED_REVISION),
    };
    assert_eq!(
        sealed_status.check(
            namespace(),
            true,
            &request.metadata,
            request.consumer,
            |_| None,
        ),
        Err(IggyError::TransientNotAccepted)
    );
    assert_eq!(
        sealed_status.check(
            namespace(),
            false,
            &request.metadata,
            request.consumer,
            |_| None,
        ),
        Err(IggyError::TransientNotAccepted)
    );
}

#[compio::test]
async fn given_a_parked_poll_when_its_partition_seals_or_loses_its_primary_role_should_answer_once_without_a_maintenance_pass()
 {
    for seal in [false, true] {
        for auto_commit in [false, true] {
            let owner = owner(&["first"]).await;
            let consumer = PollingConsumer::Consumer(0, 0);
            let replies = submit(&owner, request(&owner, 2, false, auto_commit)).await;
            pending(&replies);
            if seal {
                seal_source(&owner).await;
            } else {
                lose_primary_role(&owner).await;
            }
            owner.service_deferred_polls().await;
            let reply = replies.try_recv();
            assert!(
                matches!(
                    reply,
                    Ok(PartitionReadReply::Rejected(
                        IggyError::TransientNotAccepted
                    ))
                ),
                "seal {seal}, auto_commit {auto_commit}: {reply:?}"
            );
            assert!(replies.try_recv().is_err(), "one answer");
            assert_released(&owner);
            assert_eq!(
                owner
                    .plane
                    .partitions()
                    .with_partition(&namespace(), |partition| partition
                        .get_consumer_offset(consumer))
                    .expect("fixture partition"),
                None,
                "seal {seal}, auto_commit {auto_commit}"
            );
        }
    }
}

#[compio::test]
async fn given_a_parked_group_poll_when_a_newer_owner_installs_should_answer_once_without_a_maintenance_pass()
 {
    for auto_commit in [false, true] {
        let owner = owner(&["first"]).await;
        let consumer = PollingConsumer::ConsumerGroup(0, 0);
        let replies = submit(&owner, request(&owner, 2, true, auto_commit)).await;
        pending(&replies);
        install_reconnected_owner(&owner).await;
        owner.service_deferred_polls().await;
        let reply = replies.try_recv();
        assert!(
            matches!(
                reply,
                Ok(PartitionReadReply::Rejected(
                    IggyError::ConsumerGroupPartitionNotOwned(..)
                ))
            ),
            "auto_commit {auto_commit}: {reply:?}"
        );
        assert!(replies.try_recv().is_err(), "one answer");
        assert_released(&owner);
        assert_eq!(
            owner
                .plane
                .partitions()
                .with_partition(&namespace(), |partition| partition
                    .get_consumer_offset(consumer))
                .expect("fixture partition"),
            None,
            "auto_commit {auto_commit}"
        );
    }
}

/// The fixture group owner reconnects with a new session, and the partition
/// installs the owner of that session over the one a parked poll names.
async fn install_reconnected_owner(owner: &TestShard) {
    let partitions = [MetadataPartition::new(
        0,
        namespace().inner(),
        IggyTimestamp::default(),
        CREATED_REVISION,
        0,
    )];
    let mut group = ConsumerGroup::new(0, Arc::from("group"));
    let mut member = ConsumerGroupMember::new(0, CLIENT);
    member.session = Some(1);
    group.members.insert(member);
    group.rebalance_members(&partitions, METADATA_OP, 1);
    for (_, member) in &mut group.members {
        member.session = Some(2);
    }
    group.rebalance_members(&partitions, METADATA_OP + 2, 2);
    let pending = group.assignments[&0]
        .pending
        .expect("a new owner is pending");
    let installation = InstallConsumerGroupOwnerRequest {
        incarnation: group.assignments[&0].incarnation,
        group_id: 0,
        owner: pending.owner,
        metadata_op: pending.metadata_op,
    };
    let config = owner.plane.partitions().config().clone();
    let partition = owner
        .plane
        .partitions()
        .get_mut_by_ns(&namespace())
        .expect("fixture partition");
    install_group_owner(partition, &config, installation).await;
}

/// The in-place answer to a partition read that this shard neither holds
/// nor defers.
async fn partition_read_reply(owner: &TestShard, read: PartitionRead) -> PartitionReadReply {
    let (reply, replies) = channel(1);
    owner
        .on_partition_read(namespace(), read, reply, None)
        .await;
    replies.try_recv().expect("the read answers at once")
}

/// The reads that carry a partition's read authority without reading its
/// messages: the gate that stops a stale copy from reading must stop these too.
const AUTHORITY_READS: [fn() -> PartitionRead; 2] = [
    || PartitionRead::Primary,
    || PartitionRead::ResolveSegmentDeleteOffset { count: 1 },
];

/// A sealed source has handed the partition to its target, so it must not
/// name itself the primary or resolve a segment delete: both carry read
/// authority the source no longer holds.
#[compio::test]
async fn given_a_sealed_source_when_asked_for_the_primary_or_a_segment_delete_offset_should_refuse()
{
    for make in AUTHORITY_READS {
        let owner = owner(&["first"]).await;
        seal_source(&owner).await;
        let read = make();
        let label = format!("{read:?}");
        assert!(
            matches!(
                partition_read_reply(&owner, read).await,
                PartitionReadReply::Rejected(IggyError::TransientNotAccepted)
            ),
            "a sealed source must refuse {label}"
        );
    }
}

/// A copy whose history this fence deleted no longer owns the incarnation it
/// served, so a primary lookup and the segment-delete offset must report the
/// history as gone rather than answer from the stale copy.
#[compio::test]
async fn given_deleted_history_when_asked_for_the_primary_or_a_segment_delete_offset_should_refuse()
{
    for make in AUTHORITY_READS {
        let owner = owner(&["first"]).await;
        delete_fixture_history(&owner).await;
        let read = make();
        let label = format!("{read:?}");
        assert!(
            matches!(
                partition_read_reply(&owner, read).await,
                PartitionReadReply::Rejected(IggyError::HistoryUnavailable)
            ),
            "a deleted history must refuse {label}"
        );
    }
}

#[compio::test]
async fn given_a_parked_poll_when_its_partition_leaves_the_shard_should_answer_once_without_a_maintenance_pass()
 {
    for fenced in [false, true] {
        for auto_commit in [false, true] {
            let owner = owner(&["first"]).await;
            let replies = submit(&owner, request(&owner, 2, false, auto_commit)).await;
            pending(&replies);
            if fenced {
                fence_for_rebuild(&owner);
            } else {
                confirm_removal(&owner);
            }
            owner.service_deferred_polls().await;
            let reply = replies.try_recv();
            assert!(
                matches!(
                    reply,
                    Ok(PartitionReadReply::Rejected(
                        IggyError::TransientNotAccepted
                    ))
                ),
                "fenced {fenced}, auto_commit {auto_commit}: {reply:?}"
            );
            assert!(replies.try_recv().is_err(), "one answer");
            assert_released(&owner);
        }
    }
}

/// Commits a cut and enters target epoch 1 without confirming it, leaving
/// `sealed_source() == false` and `awaiting_epoch_confirmation() == true`.
async fn enter_unconfirmed_target_epoch(owner: &TestShard) {
    seal_source(owner).await;
    let partitions = owner.plane.partitions();
    let partition = partitions
        .get_mut_by_ns(&namespace())
        .expect("fixture partition");
    let open = partition.open_cut().expect("committed cut");
    let target_view = consensus::target_view_after(
        partition.consensus().view(),
        open.target.members().nodes(),
        0,
    )
    .expect("target view");
    let _cut = partition
        .enter_cut_target(target_view)
        .expect("enters target epoch");
    grant_quorum_lease(partition.consensus());
    assert!(!partition.sealed_source());
    assert!(partition.awaiting_epoch_confirmation());
    assert!(partition.consensus().is_primary());
    assert!(partition.consensus().is_normal());
}

#[compio::test]
async fn given_an_unconfirmed_target_epoch_when_serving_deferred_polls_without_auto_commit_should_refuse_new_and_pending()
 {
    let fresh = owner(&["first"]).await;
    enter_unconfirmed_target_epoch(&fresh).await;
    let replies = submit(&fresh, request(&fresh, 1, false, false)).await;
    assert!(
        matches!(
            replies.try_recv(),
            Ok(PartitionReadReply::Rejected(
                IggyError::TransientNotAccepted
            ))
        ),
        "a deferred poll without auto-commit must be refused before target epoch confirmation"
    );
    assert_released(&fresh);

    let pending_owner = owner(&["first"]).await;
    let replies = submit(&pending_owner, request(&pending_owner, 2, false, false)).await;
    pending(&replies);
    enter_unconfirmed_target_epoch(&pending_owner).await;
    pending_owner.service_deferred_polls().await;
    assert!(
        matches!(
            replies.try_recv(),
            Ok(PartitionReadReply::Rejected(
                IggyError::TransientNotAccepted
            ))
        ),
        "an already-pending deferred poll without auto-commit must be rejected when entering an unconfirmed target epoch"
    );
    assert!(replies.try_recv().is_err(), "one answer");
    assert_released(&pending_owner);
}
