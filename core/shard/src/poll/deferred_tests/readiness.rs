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
async fn readiness_answers_ready_targets_at_admission_without_parking() {
    let owner = owner_of(&[&["first"], &["first", "second"]]).await;
    let replies = wait(
        &owner,
        vec![
            readiness_target(&owner, 0, PollingStrategy::offset(1)),
            readiness_target(&owner, 1, PollingStrategy::offset(1)),
        ],
    );
    assert_eq!(answer(&replies), (None, vec![1]));
    assert_released(&owner);
}

#[compio::test]
async fn expired_readiness_answers_at_admission_without_parking() {
    let owner = owner(&["first"]).await;
    owner.bus.now.set(DEADLINE);
    let replies = wait(
        &owner,
        vec![readiness_target(&owner, 0, PollingStrategy::offset(1))],
    );
    assert_eq!(answer(&replies), (None, Vec::new()));
    assert_released(&owner);
}

#[compio::test]
async fn parked_readiness_reports_every_ready_target_once() {
    let owner = owner_of(&[&["first"], &["first"]]).await;
    set_committed(&owner, 0, false);
    set_committed(&owner, 1, false);
    let replies = wait(
        &owner,
        vec![
            readiness_target(&owner, 0, PollingStrategy::offset(0)),
            readiness_target(&owner, 1, PollingStrategy::offset(0)),
        ],
    );
    let (parked, partitions) = answer(&replies);
    assert!(parked.is_some() && partitions.is_empty());
    owner.service_deferred_polls().await;
    pending(&replies);
    set_committed(&owner, 0, true);
    set_committed(&owner, 1, true);
    owner.service_deferred_polls().await;
    assert_eq!(answer(&replies), (None, vec![0, 1]));
    assert!(
        matches!(
            replies.try_recv(),
            Err(crossfire::TryRecvError::Disconnected)
        ),
        "a waiter answers once"
    );
    assert_released(&owner);
}

#[compio::test]
async fn next_readiness_starts_after_the_stored_offset() {
    let owner = owner(&["first"]).await;
    let before = wait(
        &owner,
        vec![readiness_target(&owner, 0, PollingStrategy::next())],
    );
    assert_eq!(answer(&before), (None, vec![0]));
    assert_eq!(
        offsets(&submit(&owner, request(&owner, 1, false, true)).await),
        [0]
    );
    let after = wait(
        &owner,
        vec![readiness_target(&owner, 0, PollingStrategy::next())],
    );
    let (parked, partitions) = answer(&after);
    assert!(parked.is_some() && partitions.is_empty());
}

#[compio::test]
async fn readiness_waiter_leaves_on_cancel_disconnect_or_deadline() {
    for exit in ["cancel", "disconnect", "deadline"] {
        let owner = owner(&["first"]).await;
        let replies = wait(
            &owner,
            vec![readiness_target(&owner, 0, PollingStrategy::offset(1))],
        );
        let (Some(id), _) = answer(&replies) else {
            panic!("nothing is ready, so the waiter parks");
        };
        match exit {
            "cancel" => owner.cancel_readiness_wait(id),
            "disconnect" => {
                drop(replies);
                owner.deferred_polls.maintenance();
                owner.service_deferred_polls().await;
            }
            _ => {
                owner.bus.now.set(DEADLINE);
                owner.service_deferred_polls().await;
                assert!(
                    matches!(
                        replies.try_recv(),
                        Err(crossfire::TryRecvError::Disconnected)
                    ),
                    "the origin answers an expired wait"
                );
            }
        }
        assert_released(&owner);
    }
}

#[compio::test]
async fn replacement_history_rejects_parked_readiness() {
    let owner = owner(&["old"]).await;
    let replies = wait(
        &owner,
        vec![readiness_target(&owner, 0, PollingStrategy::offset(1))],
    );
    assert!(answer(&replies).0.is_some());
    let (replacement, _) =
        partition_with_messages(&owner.bus, namespace(), &["new", "newer"]).await;
    owner.plane.partitions().insert(namespace(), replacement);
    owner.deferred_polls.maintenance();
    owner.service_deferred_polls().await;
    assert!(matches!(
        replies.try_recv(),
        Ok(PartitionReadReply::Rejected(
            IggyError::TransientNotAccepted
        ))
    ));
    assert_released(&owner);
}

/// An owner whose partitions each hold one message, and a parked wait for
/// the next message of every partition.
async fn parked_wait_on(partitions: usize) -> (TestShard, Receiver<PartitionReadReply>) {
    let owner = owner_of(&vec![&["first"][..]; partitions]).await;
    let targets = (0..partitions)
        .map(|partition| readiness_target(&owner, partition, PollingStrategy::offset(1)))
        .collect();
    let replies = wait(&owner, targets);
    assert!(answer(&replies).0.is_some());
    (owner, replies)
}

#[compio::test]
async fn commit_evaluates_only_the_readiness_target_of_its_partition() {
    let (owner, replies) = parked_wait_on(MAINTENANCE_BUDGET + 1).await;
    begin_state_transfer(&owner, MAINTENANCE_BUDGET);
    commit(&owner, &["second"], 2).await;
    owner.service_deferred_polls().await;
    assert_eq!(answer(&replies), (None, vec![0]));
    assert_released(&owner);
}

#[compio::test]
async fn maintenance_evaluates_a_large_readiness_wait_one_budget_per_tick() {
    let (owner, replies) = parked_wait_on(MAINTENANCE_BUDGET + 1).await;
    let tick = async || {
        owner.deferred_polls.maintenance();
        owner.service_deferred_polls().await;
    };
    // The first pass takes two ticks. The second starts again at the first
    // target, so it reaches the last one on the fourth tick.
    tick().await;
    tick().await;
    begin_state_transfer(&owner, MAINTENANCE_BUDGET);
    tick().await;
    pending(&replies);
    tick().await;
    assert!(matches!(
        replies.try_recv(),
        Ok(PartitionReadReply::Rejected(
            IggyError::TransientNotAccepted
        ))
    ));
    assert_released(&owner);
}

#[compio::test]
async fn status_change_ends_a_parked_readiness_wait_within_one_pass_of_the_ticks() {
    // A partition that stopped serving reads marks nothing, so a large wait
    // learned it only when the sweep of its targets reached it.
    let (owner, replies) = parked_wait_on(4 * MAINTENANCE_BUDGET).await;
    begin_state_transfer(&owner, 4 * MAINTENANCE_BUDGET - 1);
    // A pass over the parked partitions takes four ticks.
    for _ in 0..4 {
        owner.tick_deferred_polls();
    }
    owner.service_deferred_polls().await;
    assert!(matches!(
        replies.try_recv(),
        Ok(PartitionReadReply::Rejected(
            IggyError::TransientNotAccepted
        ))
    ));
    assert_released(&owner);
}

#[compio::test]
async fn tick_checks_the_status_of_one_budget_of_parked_partitions() {
    // A tick read the status of every partition with parked reads.
    const PARTITIONS: usize = 3 * MAINTENANCE_BUDGET;
    let (owner, _replies) = parked_wait_on(PARTITIONS).await;
    owner.tick_deferred_polls();
    for partition in 0..PARTITIONS {
        begin_state_transfer(&owner, partition);
    }
    let changed = |owner: &TestShard| owner.deferred_polls.signals.borrow().changed.len();

    owner.tick_deferred_polls();
    assert_eq!(changed(&owner), MAINTENANCE_BUDGET);
    for _ in 0..2 {
        owner.tick_deferred_polls();
    }
    assert_eq!(
        changed(&owner),
        PARTITIONS,
        "one pass over the parked partitions finds every change"
    );
}

#[compio::test]
async fn status_change_ends_a_parked_poll_on_the_next_tick() {
    let owner = owner(&["first"]).await;
    // The sweep reaches the last poll only on the third tick.
    let mut parked = Vec::new();
    for _ in 0..2 * MAINTENANCE_BUDGET {
        let other = PollingConsumer::Consumer(parked.len() + 2, 0);
        let mut request = request(&owner, 2, false, false);
        request.consumer = other;
        parked.push(submit(&owner, request).await);
    }
    let replies = submit(&owner, request(&owner, 2, false, false)).await;
    owner.tick_deferred_polls();
    owner.service_deferred_polls().await;
    begin_state_transfer(&owner, 0);
    owner.tick_deferred_polls();
    // The pump turns until the woken polls are served, a budget per turn.
    for _ in 0..=parked.len().div_ceil(SERVICE_BUDGET) {
        owner.service_deferred_polls().await;
    }
    assert!(matches!(
        replies.try_recv(),
        Ok(PartitionReadReply::Rejected(
            IggyError::TransientNotAccepted
        ))
    ));
}

#[compio::test]
async fn stale_session_rejects_parked_readiness_on_a_commit() {
    let owner = owner(&["first"]).await;
    let mut table = ClientTable::new(1);
    let registration = PrepareHeader {
        client: CLIENT,
        operation: Operation::Register,
        op: 1,
        ..Default::default()
    };
    table
        .commit_register(
            CLIENT,
            0,
            [0x5a; 32],
            build_reply_message_with(&registration, 0, |_| {}),
        )
        .unwrap();
    let session = table.attach_session(CLIENT, 1, 0).unwrap();
    let (reply, replies) = channel(2);
    owner.admit_readiness_wait(
        ReadinessWait {
            context: DeferredPollContext {
                session: Some(session),
                ..readiness_caller()
            },
            targets: vec![readiness_target(&owner, 0, PollingStrategy::offset(1))],
            deadline: DEADLINE,
            min_count: ANY_MESSAGE,
        },
        &reply,
        None,
    );
    assert!(answer(&replies).0.is_some());
    drop(table);
    commit(&owner, &["second"], 2).await;
    owner.service_deferred_polls().await;
    assert!(matches!(
        replies.try_recv(),
        Ok(PartitionReadReply::Rejected(IggyError::StaleClient))
    ));
    assert_released(&owner);
}

#[compio::test]
async fn given_session_credential_expiring_while_parked_when_a_commit_wakes_it_should_reject() {
    const LIFETIME_MICROS: u64 = 200_000;
    let owner = owner(&["first"]).await;
    let mut table = ClientTable::new(1);
    let registration = PrepareHeader {
        client: CLIENT,
        operation: Operation::Register,
        op: 1,
        ..Default::default()
    };
    table
        .commit_register(
            CLIENT,
            0,
            [0x5a; 32],
            build_reply_message_with(&registration, 0, |_| {}),
        )
        .unwrap();
    let expires_at = owner.bus.realtime_micros() + LIFETIME_MICROS;
    let session = table
        .attach_session(CLIENT, 1, 0)
        .unwrap()
        .expiring_at(expires_at);
    let (reply, replies) = channel(2);
    owner.admit_readiness_wait(
        ReadinessWait {
            context: DeferredPollContext {
                session: Some(session),
                ..readiness_caller()
            },
            targets: vec![readiness_target(&owner, 0, PollingStrategy::offset(1))],
            deadline: DEADLINE,
            min_count: ANY_MESSAGE,
        },
        &reply,
        None,
    );
    assert!(answer(&replies).0.is_some());
    while owner.bus.realtime_micros() < expires_at {
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    commit(&owner, &["second"], 2).await;
    owner.service_deferred_polls().await;
    assert!(matches!(
        replies.try_recv(),
        Ok(PartitionReadReply::Rejected(IggyError::StaleClient))
    ));
    assert_released(&owner);
    drop(table);
}

#[compio::test]
async fn given_a_parked_poll_without_a_session_when_its_password_changes_should_reject() {
    const CHANGE_OP: u64 = 2;
    let owner = owner(&["first"]).await;
    let (reply, replies) = channel(2);
    owner.admit_readiness_wait(
        ReadinessWait {
            context: DeferredPollContext {
                credential: Some(CredentialProof::account(
                    ROOT_USER_CREATED_AT_MICROS,
                    ROOT_USER_ACCESS_REVISION,
                )),
                ..readiness_caller()
            },
            targets: vec![readiness_target(&owner, 0, PollingStrategy::offset(1))],
            deadline: DEADLINE,
            min_count: ANY_MESSAGE,
        },
        &reply,
        None,
    );
    assert!(answer(&replies).0.is_some());

    let body = ChangePasswordRequest {
        user_id: WireIdentifier::numeric(0),
        access_revision: ROOT_USER_ACCESS_REVISION,
        keep_session: true,
        password_hash: "new-hash".to_owned(),
    }
    .to_bytes();
    let size = size_of::<PrepareHeader>() + body.len();
    let mut change = Message::<PrepareHeader>::new(size);
    change.as_mut_slice()[size_of::<PrepareHeader>()..].copy_from_slice(&body);
    let change = change.transmute_header::<PrepareHeader>(|_, header| {
        *header = PrepareHeader {
            command: Command::Prepare,
            op: CHANGE_OP,
            operation: Operation::ChangePassword,
            size: u32::try_from(size).expect("a small prepare"),
            ..Default::default()
        };
    });
    let changed = owner.plane.metadata().mux_stm.update(change);
    assert_eq!(changed.expect("the change applies").code, 0);

    commit(&owner, &["second"], 2).await;
    owner.service_deferred_polls().await;
    assert!(matches!(
        replies.try_recv(),
        Ok(PartitionReadReply::Rejected(IggyError::Unauthenticated))
    ));
    assert_released(&owner);
}

#[compio::test]
async fn readiness_refuses_targets_of_more_than_one_topic() {
    let owner = owner(&["first"]).await;
    let mut other_topic = readiness_target(&owner, 0, PollingStrategy::offset(1));
    other_topic.namespace = IggyNamespace::new(0, 1, 0);
    let replies = wait(
        &owner,
        vec![
            readiness_target(&owner, 0, PollingStrategy::offset(1)),
            other_topic,
        ],
    );
    assert!(matches!(
        replies.try_recv(),
        Ok(PartitionReadReply::Rejected(IggyError::InvalidCommand))
    ));
    assert_released(&owner);
}

#[compio::test]
async fn readiness_quota_counts_parked_waiters_only() {
    let owner = owner(&["first"]).await;
    owner.set_deferred_poll_config(DeferredPollConfig {
        max_pending_per_session: 1,
        ..Default::default()
    });
    let parked = wait(
        &owner,
        vec![readiness_target(&owner, 0, PollingStrategy::offset(1))],
    );
    assert!(answer(&parked).0.is_some());
    for refused in [
        wait(
            &owner,
            vec![readiness_target(&owner, 0, PollingStrategy::offset(1))],
        ),
        submit(&owner, request(&owner, 2, false, false)).await,
    ] {
        assert!(matches!(
            refused.try_recv(),
            Ok(PartitionReadReply::Rejected(
                IggyError::DeferredPollCapacityExceeded
            ))
        ));
    }
    let ready = wait(
        &owner,
        vec![readiness_target(&owner, 0, PollingStrategy::offset(0))],
    );
    assert_eq!(answer(&ready), (None, vec![0]));
}

#[compio::test]
async fn fan_out_evaluates_its_own_targets_in_place_merges_admissions_and_cancels_what_stays_parked()
 {
    for (later, duration) in [
        (false, PARTITION_READ_TIMEOUT),
        // A zero wait still collects every admission answer.
        (false, Duration::ZERO),
        (true, PARTITION_READ_TIMEOUT),
    ] {
        let mut owner = owner_of(&[&["first"], &["first"]]).await;
        let (local, local_inbox, _) = shard_channel(0, 4, 1);
        let (remote, remote_inbox, _) = shard_channel(1, 4, 1);
        owner.attach_senders(vec![local, remote]);
        owner.shards_table.insert(
            partition_namespace(1),
            PartitionLocation::new(ShardId::new(1), 1),
        );
        // Partition 0 is ready now unless the remote shard answers later.
        let start = u64::from(later);
        let targets = vec![
            readiness_target(&owner, 0, PollingStrategy::offset(start)),
            readiness_target(&owner, 1, PollingStrategy::offset(0)),
        ];
        let owners = async {
            // The wait evaluated partition 0 in place, without a frame to its own inbox.
            assert!(local_inbox.try_recv().is_err(), "shard 0 holds partition 0");
            let Ok(ShardFrame::Lifecycle(LifecycleFrame::ReadinessWait { wait, reply, watch })) =
                remote_inbox.recv().await
            else {
                panic!("shard 1 holds partition 1");
            };
            assert_eq!(wait.targets.len(), 1);
            assert_eq!(
                watch.is_some(),
                !duration.is_zero(),
                "only a wait that can park starts a watch"
            );
            let ready = ReadyTarget {
                partition_id: 1,
                available: 1,
                known_bytes: None,
            };
            for answer in [
                Some((Some(7), Vec::new())),
                later.then(|| (None, vec![ready])),
            ]
            .into_iter()
            .flatten()
            {
                reply
                    .try_send(PartitionReadReply::Ready {
                        shard: 1,
                        parked: answer.0,
                        partitions: answer.1,
                    })
                    .unwrap();
            }
        };
        let (ready, ()) = futures::join!(
            owner.wait_for_messages(readiness_caller(), targets, duration, ANY_MESSAGE, None),
            owners
        );
        if later {
            assert_eq!(ids(&ready.unwrap()), [1]);
            assert!(
                local_inbox.try_recv().is_err(),
                "the local waiter ends in place, without a cancel"
            );
            assert!(
                remote_inbox.try_recv().is_err(),
                "the remote waiter answered"
            );
        } else {
            assert_eq!(ids(&ready.unwrap()), [0]);
            assert!(local_inbox.try_recv().is_err(), "nothing parked locally");
            assert!(matches!(
                remote_inbox.try_recv(),
                Ok(ShardFrame::Lifecycle(LifecycleFrame::ReadinessCancel {
                    waiter: 7
                }))
            ));
        }
        assert_released(&owner);
    }
}

#[compio::test]
async fn given_stored_offsets_of_this_shard_and_another_when_read_should_read_in_place_and_send_one_frame()
 {
    // Each stored offset was a frame of its own, also on this shard, so a
    // fetch of many partitions paid one inbox trip for each of them.
    const STORED: u64 = 7;
    let mut owner = owner_of(&[&["first"], &["first"], &["first"]]).await;
    let (local, local_inbox, _) = shard_channel(0, 4, 1);
    let (remote, remote_inbox, _) = shard_channel(1, 4, 1);
    owner.attach_senders(vec![local, remote]);
    for partition in [1, 2] {
        owner.shards_table.insert(
            partition_namespace(partition),
            PartitionLocation::new(ShardId::new(1), 1),
        );
    }
    store_offset(&owner, PollingConsumer::Consumer(0, 0), STORED);
    let reads = (0..3)
        .map(|partition| {
            let target = readiness_target(&owner, partition, PollingStrategy::next());
            ConsumerOffsetRead {
                namespace: target.namespace,
                consumer: Some(target.consumer),
                metadata: target.metadata,
            }
        })
        .collect();
    let remote_owner = async {
        let Ok(ShardFrame::Lifecycle(LifecycleFrame::PartitionRead {
            namespace,
            read,
            reply,
            hold,
        })) = remote_inbox.recv().await
        else {
            panic!("the other owner gets one frame");
        };
        let PartitionRead::ConsumerOffsetsOnPrimary { reads, .. } = &read else {
            panic!("the frame reads the stored offsets of its partitions");
        };
        assert_eq!(
            reads.iter().map(|read| read.namespace).collect::<Vec<_>>(),
            [partition_namespace(1), partition_namespace(2)]
        );
        owner.on_partition_read(namespace, read, reply, hold).await;
    };

    let (offsets, ()) = futures::join!(
        owner.consumer_offsets_on_primary(
            reads,
            OffsetReadDeadlines {
                hold_until: u64::MAX,
                answer_by: u64::MAX,
            },
        ),
        remote_owner
    );

    let offsets: Vec<_> = offsets
        .into_iter()
        .map(|offset| match offset {
            Some(PartitionReadReply::ConsumerOffset {
                stored,
                current_offset,
            }) => (stored, current_offset),
            other => panic!("each partition answers its stored offset, not {other:?}"),
        })
        .collect();
    assert_eq!(offsets, [(Some(STORED), 0), (None, 0), (None, 0)]);
    assert!(
        local_inbox.try_recv().is_err(),
        "the partition of this shard is read in place"
    );
    assert!(remote_inbox.try_recv().is_err(), "one frame for one owner");
}
