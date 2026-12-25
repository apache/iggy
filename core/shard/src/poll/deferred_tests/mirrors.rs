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
use crate::shard_mesh_channels;

const WATCHER: u16 = 0;

const OWNER: u16 = 1;

/// Room for the frames of one test step.
const INBOX: usize = 4;

/// Shard `WATCHER` serves the waits, and shard `OWNER` holds a partition for
/// each entry of `partitions`. Both read one clock.
async fn watched_pair(partitions: &[&[&str]]) -> (TestShard, TestShard, [Inbox; 2]) {
    let (watcher, mut owners, inboxes) = watched_by(1, partitions).await;
    let Ok(inboxes) = <[Inbox; 2]>::try_from(inboxes) else {
        panic!("one watcher and one owner");
    };
    (watcher, owners.remove(0), inboxes)
}

/// Shard `WATCHER` serves the waits, and each of the `owners` shards after
/// it holds a partition for each entry of `partitions`. Partition `p` is the
/// one of shard `OWNER + p % owners`. All read one clock, and the inbox of
/// a shard is at its id.
async fn watched_by(
    owners: u16,
    partitions: &[&[&str]],
) -> (TestShard, Vec<TestShard>, Vec<Inbox>) {
    let bus = PollTestBus::default();
    // Boxed: one shard held across the build of another outgrows the
    // `large_futures` cap.
    let mut shards =
        vec![Box::pin(shard_of(WATCHER, bus.clone(), partitions, CREATED_REVISION)).await];
    for owner in OWNER..OWNER + owners {
        shards.push(Box::pin(shard_of(owner, bus.clone(), partitions, CREATED_REVISION)).await);
    }
    for partition in 0..partitions.len() {
        let namespace = partition_namespace(partition);
        assert!(shards[0].plane.partitions().remove(&namespace).is_some());
        let owner = OWNER + u16::try_from(partition).unwrap() % owners;
        shards[0]
            .shards_table
            .insert(namespace, PartitionLocation::new(ShardId::new(owner), 1));
    }
    let (senders, inboxes): (Vec<_>, Vec<_>) = (WATCHER..OWNER + owners)
        .map(|shard| {
            let (sender, main, replies) = shard_channel(shard, INBOX, INBOX);
            (sender, Inbox { main, replies })
        })
        .unzip();
    for shard in &mut shards {
        shard.attach_senders(senders.clone());
    }
    let watcher = shards.remove(0);
    (watcher, shards, inboxes)
}

/// Applies the next push of `inbox` alone, without the service loop that
/// [`pump`] runs after every frame.
fn apply_next_push(shard: &TestShard, inbox: &Inbox) {
    let Ok(ShardFrame::Lifecycle(LifecycleFrame::ReadinessUpdate { from, states })) =
        inbox.replies.try_recv().or_else(|_| inbox.main.try_recv())
    else {
        panic!("a push is next in the inbox");
    };
    shard.apply_readiness_update(from, states);
}

/// A first wait for `partition` goes to the owner. The owner answers it and
/// pushes the state, which the watcher then mirrors.
async fn mirror(watcher: &TestShard, owner: &TestShard, inboxes: &[Inbox], partition: usize) {
    let target = readiness_target(watcher, partition, PollingStrategy::offset(0));
    mirror_on(watcher, owner, inboxes, target).await;
}

/// [`mirror`] through the ready `target`, so that the pushes carry the
/// installed owner of its group too.
async fn mirror_on(
    watcher: &TestShard,
    owner: &TestShard,
    inboxes: &[Inbox],
    target: ReadinessTarget,
) {
    let namespace = target.namespace;
    let partition = target.partition_id;
    let (ready, ()) = futures::join!(
        watcher.wait_for_messages(
            readiness_caller(),
            vec![target],
            PARTITION_READ_TIMEOUT,
            ANY_MESSAGE,
            None
        ),
        async {
            let Ok(ShardFrame::Lifecycle(LifecycleFrame::ReadinessWait {
                wait,
                reply,
                watch: Some(watch),
            })) = inboxes[usize::from(owner.id)].main.try_recv()
            else {
                panic!("the first wait goes to the owner and starts a watch");
            };
            owner.admit_readiness_wait(*wait, &reply, Some(watch));
            owner.flush_readiness_pushes();
        }
    );
    assert_eq!(ids(&ready.unwrap()), [partition]);
    pump(watcher, &inboxes[usize::from(WATCHER)]).await;
    assert!(
        watcher.deferred_polls.mirrors.borrow().entries[&namespace]
            .state
            .is_some()
    );
}

/// Parks a wait for offset 1 of partition 0 on the mirror of the watcher,
/// makes `change` on the owner, and passes on what the owner pushes.
async fn wait_through(
    watcher: &TestShard,
    owner: &TestShard,
    inboxes: &[Inbox; 2],
    change: impl AsyncFnOnce(),
) -> Result<Vec<ReadyTarget>, IggyError> {
    let target = readiness_target(watcher, 0, PollingStrategy::offset(1));
    wait_through_on(watcher, owner, inboxes, target, change).await
}

/// [`wait_through`] for `target`.
async fn wait_through_on(
    watcher: &TestShard,
    owner: &TestShard,
    inboxes: &[Inbox; 2],
    target: ReadinessTarget,
    change: impl AsyncFnOnce(),
) -> Result<Vec<ReadyTarget>, IggyError> {
    let (ready, ()) = futures::join!(
        watcher.wait_for_messages(
            readiness_caller(),
            vec![target],
            PARTITION_READ_TIMEOUT,
            ANY_MESSAGE,
            None
        ),
        async {
            pump(watcher, &inboxes[0]).await;
            assert_eq!(
                watcher.deferred_polls.state.borrow().readiness.len(),
                1,
                "the wait parks on the watcher"
            );
            change().await;
            pump(owner, &inboxes[1]).await;
            pump(watcher, &inboxes[0]).await;
            assert!(
                watcher.deferred_polls.state.borrow().readiness.is_empty(),
                "the push ends the wait"
            );
        }
    );
    ready
}

#[compio::test]
async fn wait_on_a_mirror_sends_no_frame_to_the_owner() {
    let (watcher, owner, inboxes) = watched_pair(&[&["first"]]).await;
    mirror(&watcher, &owner, &inboxes, 0).await;
    let ready = wait_through(&watcher, &owner, &inboxes, async || {
        commit(&owner, &["second"], 2).await;
    })
    .await;
    assert_eq!(ids(&ready.unwrap()), [0]);
    assert!(
        inboxes[1].main.try_recv().is_err(),
        "the wait and its end stay on the watcher"
    );
    assert!(
        inboxes[0].main.try_recv().is_err(),
        "an answered waiter needs no cancel"
    );
    assert_eq!(owner.metrics.deferred_polls.readiness_pushes.get(), 2);
    assert_eq!(owner.metrics.deferred_polls.readiness_watches.get(), 1);
    assert_released(&watcher);
    assert_released(&owner);
}

#[compio::test]
async fn zero_wait_or_next_target_asks_the_owner_without_a_watch() {
    let (watcher, owner, inboxes) = watched_pair(&[&["first"]]).await;
    mirror(&watcher, &owner, &inboxes, 0).await;
    for (strategy, duration) in [
        (PollingStrategy::offset(0), Duration::ZERO),
        (PollingStrategy::next(), PARTITION_READ_TIMEOUT),
    ] {
        let target = readiness_target(&watcher, 0, strategy);
        let (ready, ()) = futures::join!(
            watcher.wait_for_messages(
                readiness_caller(),
                vec![target],
                duration,
                ANY_MESSAGE,
                None
            ),
            async {
                let Ok(ShardFrame::Lifecycle(LifecycleFrame::ReadinessWait {
                    wait,
                    reply,
                    watch: None,
                })) = inboxes[1].main.try_recv()
                else {
                    panic!("the owner evaluates the target without a watch");
                };
                owner.admit_readiness_wait(*wait, &reply, None);
            }
        );
        assert_eq!(ids(&ready.unwrap()), [0]);
    }
}

#[compio::test]
async fn mirror_that_refuses_a_target_sends_it_to_the_owner() {
    let (watcher, owner, inboxes) = watched_pair(&[&["first"]]).await;
    mirror(&watcher, &owner, &inboxes, 0).await;
    begin_state_transfer(&owner, 0);
    // As a push to a shard with a parked wait carries the state transfer.
    change_mirror(&watcher, |state| state.status.unstable = true);
    pump(&watcher, &inboxes[0]).await;
    let target = readiness_target(&watcher, 0, PollingStrategy::offset(1));
    let (ready, ()) = futures::join!(
        watcher.wait_for_messages(
            readiness_caller(),
            vec![target],
            PARTITION_READ_TIMEOUT,
            ANY_MESSAGE,
            None
        ),
        async {
            let Ok(ShardFrame::Lifecycle(LifecycleFrame::ReadinessWait {
                wait,
                reply,
                watch: Some(watch),
            })) = inboxes[1].main.try_recv()
            else {
                panic!("the owner answers the error, and the watch goes on");
            };
            owner.admit_readiness_wait(*wait, &reply, Some(watch));
        }
    );
    assert!(matches!(ready, Err(IggyError::TransientNotAccepted)));
}

#[compio::test]
async fn frames_from_before_a_renewed_watch_change_nothing() {
    let (watcher, owner, inboxes) = watched_pair(&[&["first"]]).await;
    mirror(&watcher, &owner, &inboxes, 0).await;
    let stale = watcher.deferred_polls.mirrors.borrow().entries[&namespace()].seq;
    let renewed = watcher.next_readiness_watch();
    watcher.mirror_partitions(OWNER, renewed.seq, &[namespace()], 0);
    owner.watch_partitions(
        renewed,
        &[readiness_target(&owner, 0, PollingStrategy::offset(0))],
    );
    watcher.apply_readiness_update(
        OWNER,
        vec![WatchedState {
            namespace: namespace(),
            seq: stale,
            state: None,
        }],
    );
    assert!(
        watcher.deferred_polls.mirrors.borrow().entries[&namespace()]
            .state
            .is_some(),
        "a stale push keeps the mirror"
    );
    assert!(inboxes[1].main.try_recv().is_err(), "and unwatches nothing");
    owner.unwatch_readiness(WATCHER, vec![(namespace(), stale)]);
    assert_eq!(
        owner.deferred_polls.state.borrow().watches[&namespace()].watchers,
        [renewed],
        "a stale unwatch keeps the renewed watch"
    );
}

#[compio::test]
async fn wait_that_ends_on_another_ready_target_asks_the_owner_of_a_mirror_without_pushes() {
    let (watcher, owner, inboxes) = watched_pair(&[&["first"], &["first"]]).await;
    mirror(&watcher, &owner, &inboxes, 1).await;
    // No wait parks on the mirror, so the owner pushes nothing of this commit.
    commit_to(&owner, 1, &["second"], 2).await;
    pump(&owner, &inboxes[1]).await;
    assert!(inboxes[0].replies.try_recv().is_err());
    let targets = vec![
        readiness_target(&watcher, 0, PollingStrategy::offset(0)),
        readiness_target(&watcher, 1, PollingStrategy::offset(1)),
    ];

    let (ready, ()) = futures::join!(
        watcher.wait_for_messages(
            readiness_caller(),
            targets,
            PARTITION_READ_TIMEOUT,
            ANY_MESSAGE,
            None
        ),
        async {
            pump(&owner, &inboxes[1]).await;
            yield_now().await;
            pump(&owner, &inboxes[1]).await;
        }
    );

    assert_eq!(
        ids(&ready.unwrap()),
        [0, 1],
        "the answer names the mirrored partition that holds a record"
    );
}

#[compio::test]
async fn mirror_that_a_wait_found_behind_keeps_its_pushes_while_waits_name_it() {
    let (watcher, owner, inboxes) = watched_pair(&[&["first"], &["first"]]).await;
    mirror(&watcher, &owner, &inboxes, 1).await;
    commit_to(&owner, 1, &["second"], 2).await;
    pump(&owner, &inboxes[1]).await;
    let behind = vec![
        readiness_target(&watcher, 0, PollingStrategy::offset(0)),
        readiness_target(&watcher, 1, PollingStrategy::offset(1)),
    ];
    let (ready, ()) = futures::join!(
        watcher.wait_for_messages(
            readiness_caller(),
            behind,
            PARTITION_READ_TIMEOUT,
            ANY_MESSAGE,
            None
        ),
        async {
            pump(&owner, &inboxes[1]).await;
            yield_now().await;
            pump(&owner, &inboxes[1]).await;
        }
    );
    assert_eq!(ids(&ready.unwrap()), [0, 1]);
    pump(&owner, &inboxes[1]).await;
    pump(&watcher, &inboxes[0]).await;
    // Without a parked wait, only the hold keeps these commits coming.
    for request in [3, 4] {
        commit_to(&owner, 1, &["more"], request).await;
        pump(&owner, &inboxes[1]).await;
        pump(&watcher, &inboxes[0]).await;
    }
    let current = vec![
        readiness_target(&watcher, 0, PollingStrategy::offset(0)),
        readiness_target(&watcher, 1, PollingStrategy::offset(3)),
    ];

    let (ready, ()) = futures::join!(
        watcher.wait_for_messages(
            readiness_caller(),
            current,
            PARTITION_READ_TIMEOUT,
            ANY_MESSAGE,
            None
        ),
        async {
            yield_now().await;
            assert!(
                inboxes[1].main.try_recv().is_err(),
                "the wait asks the owner nothing"
            );
            pump(&owner, &inboxes[1]).await;
        }
    );

    assert_eq!(ids(&ready.unwrap()), [0, 1]);
}

#[compio::test]
async fn wait_whose_owner_refuses_the_second_evaluation_keeps_its_answer() {
    let (watcher, owner, inboxes) = watched_pair(&[&["first"], &["first"]]).await;
    mirror(&watcher, &owner, &inboxes, 1).await;
    commit_to(&owner, 1, &["second"], 2).await;
    pump(&owner, &inboxes[1]).await;
    let targets = vec![
        readiness_target(&watcher, 0, PollingStrategy::offset(0)),
        readiness_target(&watcher, 1, PollingStrategy::offset(1)),
    ];

    let (ready, ()) = futures::join!(
        watcher.wait_for_messages(
            readiness_caller(),
            targets,
            PARTITION_READ_TIMEOUT,
            ANY_MESSAGE,
            None
        ),
        async {
            pump(&owner, &inboxes[1]).await;
            // A full inbox refuses the frame that asks the owner again.
            while watcher.senders[usize::from(OWNER)]
                .try_send(ShardFrame::lifecycle(LifecycleFrame::ReadinessUnwatch {
                    from: WATCHER,
                    watches: Vec::new(),
                }))
                .is_ok()
            {}
            yield_now().await;
        }
    );

    assert_eq!(
        ids(&ready.unwrap()),
        [0],
        "the answer keeps the target that was ready"
    );
}

#[compio::test]
async fn wait_reads_a_mirror_that_a_push_refreshed_after_its_last_evaluation() {
    let (watcher, owner, inboxes) = watched_pair(&[&["first"], &["first"]]).await;
    mirror(&watcher, &owner, &inboxes, 0).await;
    mirror(&watcher, &owner, &inboxes, 1).await;
    let targets = (0..2)
        .map(|partition| readiness_target(&watcher, partition, PollingStrategy::offset(1)))
        .collect();

    let (ready, ()) = futures::join!(
        watcher.wait_for_messages(
            readiness_caller(),
            targets,
            PARTITION_READ_TIMEOUT,
            ANY_MESSAGE,
            None
        ),
        async {
            // The park asks for pushes, and each commit then comes in a frame of its own.
            pump(&owner, &inboxes[1]).await;
            pump(&watcher, &inboxes[0]).await;
            commit_to(&owner, 0, &["second"], 2).await;
            pump(&owner, &inboxes[1]).await;
            commit_to(&owner, 1, &["second"], 3).await;
            pump(&owner, &inboxes[1]).await;
            // The first push fires the wait, and the second lands before the wait reads its answer.
            apply_next_push(&watcher, &inboxes[0]);
            watcher.service_deferred_polls().await;
            apply_next_push(&watcher, &inboxes[0]);
        }
    );

    assert_eq!(
        ids(&ready.unwrap()),
        [0, 1],
        "the answer names the partition whose push came after the wait fired"
    );
    while let Ok(frame) = inboxes[1].main.try_recv() {
        assert!(
            !matches!(
                frame,
                ShardFrame::Lifecycle(LifecycleFrame::ReadinessWait { .. })
            ),
            "the wait asks the owner nothing"
        );
    }
}

#[compio::test]
async fn unused_mirror_ends_its_watch() {
    for commits in [true, false] {
        let (watcher, owner, inboxes) = watched_pair(&[&["first"]]).await;
        mirror(&watcher, &owner, &inboxes, 0).await;
        watcher.bus.now.set(MIRROR_IDLE_US);
        if commits {
            // Without a parked wait a commit pushes nothing.
            commit(&owner, &["second"], 2).await;
            pump(&owner, &inboxes[1]).await;
            assert!(inboxes[0].replies.try_recv().is_err());
        }
        watcher.sweep_readiness_watches();
        assert!(watcher.deferred_polls.mirrors.borrow().entries.is_empty());
        pump(&owner, &inboxes[1]).await;
        assert!(owner.deferred_polls.state.borrow().watches.is_empty());
        assert_eq!(owner.metrics.deferred_polls.readiness_watches.get(), 0);
        set_committed(&owner, 0, true);
        assert!(
            owner.deferred_polls.signals.borrow().dirty.is_empty(),
            "the notifier goes with the last watch"
        );
    }
}

#[compio::test]
async fn finished_poll_keeps_the_notifier_of_a_watched_partition() {
    let (watcher, owner, inboxes) = watched_pair(&[&["first"]]).await;
    mirror(&watcher, &owner, &inboxes, 0).await;
    let replies = submit(&owner, request(&owner, 2, false, false)).await;
    commit(&owner, &["second"], 2).await;
    pump(&owner, &inboxes[1]).await;
    assert_eq!(offsets(&replies), [0, 1]);
    commit(&owner, &["third"], 3).await;
    assert!(
        owner
            .deferred_polls
            .signals
            .borrow()
            .queued
            .contains(&namespace()),
        "the commit still reaches the watch"
    );
}

#[compio::test]
async fn owner_close_rejects_a_wait_parked_on_its_mirror() {
    let (watcher, owner, inboxes) = watched_pair(&[&["first"]]).await;
    mirror(&watcher, &owner, &inboxes, 0).await;
    let ready = wait_through(&watcher, &owner, &inboxes, async || {
        owner.deferred_polls.close(OWNER, &owner.senders);
    })
    .await;
    assert!(matches!(ready, Err(IggyError::TransientNotAccepted)));
    assert_released(&watcher);
}

#[compio::test]
async fn replacement_history_in_a_push_rejects_a_parked_wait() {
    let (watcher, owner, inboxes) = watched_pair(&[&["old"]]).await;
    mirror(&watcher, &owner, &inboxes, 0).await;
    let ready = wait_through(&watcher, &owner, &inboxes, async || {
        let (replacement, _) =
            partition_with_messages(&owner.bus, namespace(), &["new", "newer"]).await;
        owner.plane.partitions().insert(namespace(), replacement);
        // The rebuilt partition has no notifier, so the sweep finds it.
        owner.sweep_readiness_watches();
    })
    .await;
    assert!(matches!(ready, Err(IggyError::TransientNotAccepted)));
    set_committed(&owner, 0, true);
    assert!(
        owner
            .deferred_polls
            .signals
            .borrow()
            .queued
            .contains(&namespace()),
        "the sweep installs the notifier again"
    );
    assert_released(&watcher);
}

#[compio::test]
async fn given_a_wait_parked_on_a_mirror_when_the_owner_seals_or_loses_its_primary_role_should_answer_at_the_next_push()
 {
    for seal in [false, true] {
        let (watcher, owner, inboxes) = watched_pair(&[&["first"]]).await;
        mirror(&watcher, &owner, &inboxes, 0).await;
        let target = readiness_target(&watcher, 0, PollingStrategy::offset(1));
        let (ready, ()) = futures::join!(
            watcher.wait_for_messages(
                readiness_caller(),
                vec![target],
                PARTITION_READ_TIMEOUT,
                ANY_MESSAGE,
                None
            ),
            async {
                pump(&watcher, &inboxes[0]).await;
                pump(&owner, &inboxes[1]).await;
                pump(&watcher, &inboxes[0]).await;
                assert_eq!(
                    watcher.deferred_polls.state.borrow().readiness.len(),
                    1,
                    "the wait parks on the watcher"
                );
                assert!(
                    owner.deferred_polls.state.borrow().watches[&namespace()]
                        .parked
                        .contains(&WATCHER),
                    "the owner knows of the parked wait before the change"
                );
                if seal {
                    seal_source(&owner).await;
                } else {
                    lose_primary_role(&owner).await;
                }
                pump(&owner, &inboxes[1]).await;
                pump(&watcher, &inboxes[0]).await;
                assert!(
                    watcher.deferred_polls.state.borrow().readiness.is_empty(),
                    "seal {seal}: the next push ends the wait"
                );
            }
        );
        assert!(
            matches!(ready, Err(IggyError::TransientNotAccepted)),
            "seal {seal}: {ready:?}"
        );
        assert_released(&watcher);
    }
}

#[compio::test]
async fn given_a_wait_parked_on_a_mirror_when_the_partition_leaves_its_owner_or_the_routing_should_answer_at_once()
 {
    for fenced in [false, true] {
        let (watcher, owner, inboxes) = watched_pair(&[&["first"]]).await;
        mirror(&watcher, &owner, &inboxes, 0).await;
        let target = readiness_target(&watcher, 0, PollingStrategy::offset(1));
        let (ready, ()) = futures::join!(
            watcher.wait_for_messages(
                readiness_caller(),
                vec![target],
                PARTITION_READ_TIMEOUT,
                ANY_MESSAGE,
                None
            ),
            async {
                pump(&watcher, &inboxes[0]).await;
                pump(&owner, &inboxes[1]).await;
                pump(&watcher, &inboxes[0]).await;
                assert_eq!(
                    watcher.deferred_polls.state.borrow().readiness.len(),
                    1,
                    "the wait parks on the watcher"
                );
                if fenced {
                    fence_for_rebuild(&owner);
                    pump(&owner, &inboxes[1]).await;
                } else {
                    apply_reconcile_op(
                        &watcher,
                        ReconcileOp::RemoveRouted {
                            namespace: namespace(),
                        },
                    );
                }
                pump(&watcher, &inboxes[0]).await;
                assert!(
                    watcher.deferred_polls.state.borrow().readiness.is_empty(),
                    "fenced {fenced}: the departure ends the wait"
                );
            }
        );
        assert!(
            matches!(ready, Err(IggyError::TransientNotAccepted)),
            "fenced {fenced}: {ready:?}"
        );
        assert_released(&watcher);
    }
}

#[compio::test]
async fn refused_push_goes_at_the_next_flush() {
    let (watcher, owner, inboxes) = watched_pair(&[&["first"]]).await;
    mirror(&watcher, &owner, &inboxes, 0).await;
    hold_interest(&watcher, &owner);
    let lane = owner.senders[usize::from(WATCHER)].reply_sender();
    while lane
        .try_send(ShardFrame::lifecycle(LifecycleFrame::ReadinessUpdate {
            from: OWNER,
            states: Vec::new(),
        }))
        .is_ok()
    {}
    commit(&owner, &["second"], 2).await;
    pump(&owner, &inboxes[1]).await;
    assert!(
        !owner.deferred_polls.state.borrow().pushes.is_empty(),
        "a full lane keeps the push"
    );
    while inboxes[0].replies.try_recv().is_ok() {}
    owner.flush_readiness_pushes();
    let Ok(ShardFrame::Lifecycle(LifecycleFrame::ReadinessUpdate { states, .. })) =
        inboxes[0].replies.try_recv()
    else {
        panic!("the next flush sends the push");
    };
    assert!(matches!(
        &states[..],
        [WatchedState { state: Some(state), .. }] if state.visibility.offset == Some(1)
    ));
    assert!(owner.deferred_polls.state.borrow().pushes.is_empty());
}

#[test]
fn pending_push_keeps_namespaces_unique_and_ordered() {
    let mut pending = PendingPush::default();
    let mut expected = BTreeSet::new();
    for partition in [5, 5, 7, 3, 5, 1, 0, 3, 2, 6, 4, 0] {
        let namespace = partition_namespace(partition);
        assert_eq!(pending.insert(namespace), expected.insert(namespace));
        assert!(pending.iter().eq(&expected));
    }
}

#[compio::test]
async fn shared_partitions_push_each_watch_sequence_and_retry_with_the_latest_state() {
    let mut owner = owner_of(&[&["first"], &["other", "partition"]]).await;
    let (senders, _main, mut replies) = shard_mesh_channels(3, INBOX, 1);
    owner.attach_senders(senders);
    let fast = replies[1].take().unwrap();
    let slow = replies[2].take().unwrap();
    let targets = [
        readiness_target(&owner, 1, PollingStrategy::offset(0)),
        group_target(&owner, 0, PollingStrategy::offset(0)),
    ];
    for (shard, seq) in [(1, 7), (2, 11)] {
        owner.watch_partitions(ReadinessWatch { shard, seq }, &targets);
        owner.set_readiness_interest(
            shard,
            vec![(namespace(), seq), (partition_namespace(1), seq)],
            true,
        );
    }

    let take_push = |lane: &Receiver<ShardFrame>, seq| {
        let Ok(ShardFrame::Lifecycle(LifecycleFrame::ReadinessUpdate { from, states })) =
            lane.try_recv()
        else {
            panic!("expected a readiness update");
        };
        assert_eq!(from, owner.id);
        states
            .into_iter()
            .map(|update| {
                assert_eq!(update.seq, seq);
                (update.namespace, update.state.unwrap())
            })
            .collect::<Vec<_>>()
    };
    owner.flush_readiness_pushes();
    let initial = take_push(&fast, 7);
    let group = namespace();
    let other = partition_namespace(1);
    assert_eq!(
        initial,
        [
            (
                group,
                owner.served_state(group, &BTreeSet::from([0])).unwrap()
            ),
            (other, owner.served_state(other, &BTreeSet::new()).unwrap()),
        ]
    );
    assert_eq!(owner.metrics.deferred_polls.readiness_pushes.get(), 4);

    owner.deferred_polls.state.borrow_mut().flush_id = u64::MAX;
    commit(&owner, &["second"], 2).await;
    commit_to(&owner, 1, &["more"], 2).await;
    owner.service_deferred_polls().await;
    owner.flush_readiness_pushes();
    let next = take_push(&fast, 7);
    assert_eq!(next.len(), 2);
    assert_eq!((next[0].0, next[0].1.visibility.offset), (group, Some(1)));
    assert_eq!((next[1].0, next[1].1.visibility.offset), (other, Some(2)));
    assert_eq!(owner.metrics.deferred_polls.readiness_pushes.get(), 6);

    assert_eq!(take_push(&slow, 11), initial);
    commit(&owner, &["third"], 3).await;
    commit_to(&owner, 1, &["latest"], 3).await;
    owner.flush_readiness_pushes();
    let retried = take_push(&slow, 11);
    assert_eq!(retried.len(), 2);
    assert_eq!(
        (retried[0].0, retried[0].1.visibility.offset),
        (group, Some(2))
    );
    assert_eq!(
        (retried[1].0, retried[1].1.visibility.offset),
        (other, Some(3))
    );
    assert_eq!(owner.metrics.deferred_polls.readiness_pushes.get(), 8);
    assert!(owner.deferred_polls.state.borrow().pushes.is_empty());
}

#[compio::test]
async fn commits_push_nothing_to_a_watcher_without_a_parked_wait() {
    let (watcher, owner, inboxes) = watched_pair(&[&["first"]]).await;
    mirror(&watcher, &owner, &inboxes, 0).await;
    let pushes = owner.metrics.deferred_polls.readiness_pushes.get();
    // A consumer behind the end names the mirror in every wait and never parks.
    for request in 2..5 {
        let target = readiness_target(&watcher, 0, PollingStrategy::offset(0));
        let (ready, ()) = futures::join!(
            watcher.wait_for_messages(
                readiness_caller(),
                vec![target],
                PARTITION_READ_TIMEOUT,
                ANY_MESSAGE,
                None
            ),
            pump(&watcher, &inboxes[0])
        );
        assert_eq!(ids(&ready.unwrap()), [0]);
        commit(&owner, &["more"], request).await;
        pump(&owner, &inboxes[1]).await;
    }
    assert!(inboxes[0].replies.try_recv().is_err(), "no push goes");
    assert!(inboxes[1].main.try_recv().is_err(), "and no frame comes");
    assert_eq!(owner.metrics.deferred_polls.readiness_pushes.get(), pushes);
}

#[compio::test]
async fn parked_waits_get_the_pushes_until_a_push_finds_none_parked() {
    let (watcher, owner, inboxes) = watched_pair(&[&["first"]]).await;
    mirror(&watcher, &owner, &inboxes, 0).await;
    let pushes = owner.metrics.deferred_polls.readiness_pushes.get();
    for (start, request) in [(1, 2), (2, 3)] {
        let target = readiness_target(&watcher, 0, PollingStrategy::offset(start));
        let (ready, ()) = futures::join!(
            watcher.wait_for_messages(
                readiness_caller(),
                vec![target],
                PARTITION_READ_TIMEOUT,
                ANY_MESSAGE,
                None
            ),
            async {
                pump(&watcher, &inboxes[0]).await;
                assert_eq!(parked_waits(&watcher), 1);
                let told = inboxes[1].main.try_recv();
                if start == 1 {
                    assert!(
                        matches!(
                            &told,
                            Ok(ShardFrame::Lifecycle(LifecycleFrame::ReadinessInterest {
                                from: WATCHER,
                                parked: true,
                                ..
                            }))
                        ),
                        "the first park tells the owner"
                    );
                    let Ok(ShardFrame::Lifecycle(LifecycleFrame::ReadinessInterest {
                        from,
                        watches,
                        parked,
                    })) = told
                    else {
                        unreachable!();
                    };
                    owner.set_readiness_interest(from, watches, parked);
                } else {
                    assert!(
                        told.is_err(),
                        "a park before the next commit keeps the pushes on"
                    );
                }
                commit(&owner, &["more"], request).await;
                pump(&owner, &inboxes[1]).await;
                pump(&watcher, &inboxes[0]).await;
            }
        );
        assert_eq!(ids(&ready.unwrap()), [0]);
    }
    commit(&owner, &["unread"], 4).await;
    pump(&owner, &inboxes[1]).await;
    pump(&watcher, &inboxes[0]).await;
    assert!(
        matches!(
            inboxes[1].main.try_recv(),
            Ok(ShardFrame::Lifecycle(LifecycleFrame::ReadinessInterest {
                from: WATCHER,
                parked: false,
                ..
            }))
        ),
        "a push that finds no parked wait ends the pushes"
    );
    owner.set_readiness_interest(
        WATCHER,
        vec![(
            namespace(),
            watcher.deferred_polls.mirrors.borrow().entries[&namespace()].seq,
        )],
        false,
    );
    commit(&owner, &["unread"], 5).await;
    pump(&owner, &inboxes[1]).await;
    assert!(inboxes[0].replies.try_recv().is_err());
    assert_eq!(
        owner.metrics.deferred_polls.readiness_pushes.get(),
        pushes + 3,
        "one push per commit with a parked wait, and one that found none"
    );
}

#[compio::test]
async fn pushes_leave_half_the_reply_lane_to_client_replies() {
    let (watcher, owner, inboxes) = watched_pair(&[&["first"]]).await;
    mirror(&watcher, &owner, &inboxes, 0).await;
    hold_interest(&watcher, &owner);
    let lane = owner.senders[usize::from(WATCHER)].reply_sender();
    let reply = || {
        ShardFrame::lifecycle(LifecycleFrame::ReadinessUpdate {
            from: OWNER,
            states: Vec::new(),
        })
    };
    for _ in 0..INBOX / 2 {
        assert!(lane.try_send(reply()).is_ok());
    }
    commit(&owner, &["second"], 2).await;
    pump(&owner, &inboxes[1]).await;
    assert!(
        !owner.deferred_polls.state.borrow().pushes.is_empty(),
        "a lane that holds half its capacity keeps the push"
    );
    for _ in 0..INBOX / 2 {
        assert!(
            lane.try_send(reply()).is_ok(),
            "the other half takes client replies"
        );
    }
}

#[compio::test]
async fn mirror_of_a_partition_that_moved_asks_its_new_owner_for_pushes() {
    let (watcher, owner, inboxes) = watched_pair(&[&["first"]]).await;
    mirror(&watcher, &owner, &inboxes, 0).await;
    hold_interest(&watcher, &owner);
    let renewed = watcher.next_readiness_watch();
    watcher.mirror_partitions(OWNER + 1, renewed.seq, &[namespace()], 0);
    assert!(
        !watcher.deferred_polls.mirrors.borrow().entries[&namespace()].interest,
        "the next park tells the new owner"
    );
}

/// Holds the interest of the watcher in partition 0 on both sides, as a
/// parked wait does.
fn hold_interest(watcher: &TestShard, owner: &TestShard) {
    let seq = {
        let mut mirrors = watcher.deferred_polls.mirrors.borrow_mut();
        let mirror = mirrors
            .entries
            .get_mut(&namespace())
            .expect("the watcher mirrors partition 0");
        mirror.interest = true;
        mirror.seq
    };
    owner.set_readiness_interest(WATCHER, vec![(namespace(), seq)], true);
}

/// The messages that a fetch read asks for, more than any test commits.
const FETCH_COUNT: u32 = 16;

/// A read of a fetch from `start` of `partition`.
fn fetch_read(
    shard: &TestShard,
    partition: usize,
    start: u64,
    max_bytes: u32,
    auto_commit: bool,
) -> DeferredPollRequest {
    let target = readiness_target(shard, partition, PollingStrategy::offset(start));
    DeferredPollRequest::new(
        target.consumer,
        PollingArgs::new(target.strategy, FETCH_COUNT, auto_commit),
        target.metadata,
        readiness_caller(),
        DeferredPollOptions {
            max_bytes,
            ..Default::default()
        },
    )
}

/// Changes the mirror of partition 0 as a push would, and marks it.
fn change_mirror(watcher: &TestShard, change: impl FnOnce(&mut ServedState)) {
    change(
        watcher
            .deferred_polls
            .mirrors
            .borrow_mut()
            .entries
            .get_mut(&namespace())
            .and_then(|mirror| mirror.state.as_mut())
            .expect("the watcher mirrors partition 0"),
    );
    watcher
        .deferred_polls
        .signals
        .borrow_mut()
        .mark(namespace());
}

/// Lets the other futures of a `join!` run once.
async fn yield_now() {
    let mut yielded = false;
    std::future::poll_fn(|context| {
        if yielded {
            return Poll::Ready(());
        }
        yielded = true;
        context.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

fn parked_waits(shard: &TestShard) -> usize {
    shard.deferred_polls.state.borrow().readiness.len()
}

#[compio::test]
async fn wait_fires_at_the_min_count_sum_of_targets_on_two_owners() {
    let (watcher, owners, inboxes) = watched_by(2, &[&["first"], &["first"]]).await;
    for (partition, owner) in owners.iter().enumerate() {
        mirror(&watcher, owner, &inboxes, partition).await;
    }
    let targets = (0..owners.len())
        .map(|partition| readiness_target(&watcher, partition, PollingStrategy::offset(1)))
        .collect();
    let (ready, ()) = futures::join!(
        watcher.wait_for_messages(readiness_caller(), targets, PARTITION_READ_TIMEOUT, 2, None),
        async {
            pump(&watcher, &inboxes[usize::from(WATCHER)]).await;
            for (partition, owner) in owners.iter().enumerate() {
                assert_eq!(parked_waits(&watcher), 1, "the sum is below min_count");
                commit_to(owner, partition, &["second"], 2).await;
                pump(owner, &inboxes[usize::from(owner.id)]).await;
                pump(&watcher, &inboxes[usize::from(WATCHER)]).await;
            }
        }
    );
    let ready = ready.unwrap();
    assert_eq!(ids(&ready), [0, 1]);
    assert!(ready.iter().all(|target| target.available == 1));
    assert_released(&watcher);
}

#[compio::test]
async fn expired_wait_returns_the_targets_below_min_count_or_nothing() {
    for commits in [true, false] {
        let (watcher, owner, inboxes) = watched_pair(&[&["first"], &["first"]]).await;
        mirror(&watcher, &owner, &inboxes, 0).await;
        mirror(&watcher, &owner, &inboxes, 1).await;
        let targets = (0..2)
            .map(|partition| readiness_target(&watcher, partition, PollingStrategy::offset(1)))
            .collect();
        let (ready, ()) = futures::join!(
            watcher.wait_for_messages(readiness_caller(), targets, PARTITION_READ_TIMEOUT, 3, None),
            async {
                pump(&watcher, &inboxes[0]).await;
                // The wait takes its admission answer before the clock moves.
                yield_now().await;
                if commits {
                    commit(&owner, &["second"], 2).await;
                    pump(&owner, &inboxes[1]).await;
                    pump(&watcher, &inboxes[0]).await;
                    assert_eq!(parked_waits(&watcher), 1, "one message is below min_count");
                }
                watcher
                    .bus
                    .now
                    .set(u64::try_from(PARTITION_READ_TIMEOUT.as_micros()).unwrap());
                pump(&watcher, &inboxes[0]).await;
            }
        );
        let ready = ready.unwrap();
        if commits {
            assert_eq!(ids(&ready), [0]);
            assert_eq!(ready[0].available, 1);
        } else {
            assert_eq!(ready, []);
        }
        assert_eq!(watcher.metrics.deferred_polls.expired.get(), 1);
        assert_released(&watcher);
    }
}

#[compio::test]
async fn known_bytes_are_what_a_read_from_the_start_returns() {
    let (watcher, owner, inboxes) = watched_pair(&[&["first"], &["first"]]).await;
    mirror(&watcher, &owner, &inboxes, 0).await;
    mirror(&watcher, &owner, &inboxes, 1).await;
    // Partition 0 waits at its end, and partition 1 behind its last offset.
    let targets = vec![
        readiness_target(&watcher, 0, PollingStrategy::offset(1)),
        readiness_target(&watcher, 1, PollingStrategy::offset(0)),
    ];
    let (ready, ()) = futures::join!(
        watcher.wait_for_messages(readiness_caller(), targets, PARTITION_READ_TIMEOUT, 4, None),
        async {
            pump(&watcher, &inboxes[0]).await;
            commit(&owner, &["second", "third"], 2).await;
            commit_to(&owner, 1, &["second"], 2).await;
            pump(&owner, &inboxes[1]).await;
            pump(&watcher, &inboxes[0]).await;
        }
    );
    let ready = ready.unwrap();
    let [at_end, behind] = &ready[..] else {
        panic!("both targets hold messages");
    };
    assert_eq!((at_end.partition_id, at_end.available), (0, 2));
    assert_eq!(
        (behind.partition_id, behind.available, behind.known_bytes),
        (1, 2, None)
    );
    let known = at_end
        .known_bytes
        .expect("the start was the next offset to commit");
    let room = u32::try_from(known).unwrap() + KNOWN_BYTES_SLACK;
    // The slack is exact: one byte less cuts the batch after its first message.
    for (max_bytes, next) in [(room, 3), (room - 1, 2)] {
        let read = fetch_read(&watcher, 0, 1, max_bytes, false);
        let (reply, ()) = futures::join!(
            watcher.deferred_read(namespace(), read, REQUEST_DEADLINE),
            pump(&owner, &inboxes[1])
        );
        let Some(PartitionReadReply::Poll {
            fragments,
            next_offset,
            ..
        }) = reply
        else {
            panic!("the read returns messages");
        };
        let bytes = fragments.iter().map(Fragment::len).sum::<usize>() as u64;
        assert_eq!(
            bytes == known,
            next == 3,
            "{bytes} bytes against {known} known"
        );
        assert_eq!(next_offset, Some(next));
    }
}

#[compio::test]
async fn one_commit_gives_one_push_one_fire_and_no_cancel() {
    let (watcher, owner, inboxes) = watched_pair(&[&["first"], &["first"]]).await;
    mirror(&watcher, &owner, &inboxes, 0).await;
    mirror(&watcher, &owner, &inboxes, 1).await;
    let pushes = owner.metrics.deferred_polls.readiness_pushes.get();
    let targets = (0..2)
        .map(|partition| readiness_target(&watcher, partition, PollingStrategy::offset(1)))
        .collect();
    let (ready, ()) = futures::join!(
        watcher.wait_for_messages(readiness_caller(), targets, PARTITION_READ_TIMEOUT, 1, None),
        async {
            pump(&watcher, &inboxes[0]).await;
            commit(&owner, &["second"], 2).await;
            pump(&owner, &inboxes[1]).await;
            pump(&watcher, &inboxes[0]).await;
        }
    );
    assert_eq!(ids(&ready.unwrap()), [0]);
    assert_eq!(
        owner.metrics.deferred_polls.readiness_pushes.get(),
        pushes + 2,
        "the park and the commit push both partitions once, in one frame"
    );
    assert_eq!(watcher.metrics.deferred_polls.filled.get(), 1);
    assert!(
        watcher
            .metrics
            .scrape()
            .lines()
            .any(|line| line == "readiness_push_to_fire_seconds_count 1")
    );
    assert!(
        inboxes[1].main.try_recv().is_err(),
        "nothing but the news of the park goes to the owner"
    );
    assert!(inboxes[0].main.try_recv().is_err(), "no cancel");
    assert_released(&watcher);
}

#[compio::test]
async fn only_a_mirror_that_lags_an_owner_install_is_not_ready() {
    for cause in ["install", "unstable", "view", "incarnation"] {
        let (watcher, owner, inboxes) = watched_pair(&[&["first"]]).await;
        // A first wait of the group starts pushes that carry its owner.
        mirror_on(
            &watcher,
            &owner,
            &inboxes,
            group_target(&watcher, 0, PollingStrategy::offset(0)),
        )
        .await;
        let target = group_target(&watcher, 0, PollingStrategy::offset(1));
        let ready = wait_through_on(&watcher, &owner, &inboxes, target, async || match cause {
            "install" => {
                change_mirror(&watcher, |state| {
                    state.visibility.offset = Some(1);
                    state.owners = vec![(0, None)];
                });
                pump(&watcher, &inboxes[0]).await;
                assert_eq!(parked_waits(&watcher), 1, "a lagging install waits");
                commit(&owner, &["second"], 2).await;
            }
            "unstable" => {
                begin_state_transfer(&owner, 0);
                owner.sweep_readiness_watches();
            }
            // The push that the park asked for comes first, so the change stays.
            "view" => {
                pump(&owner, &inboxes[1]).await;
                pump(&watcher, &inboxes[0]).await;
                change_mirror(&watcher, |state| state.status.view_started = false);
            }
            _ => {
                pump(&owner, &inboxes[1]).await;
                pump(&watcher, &inboxes[0]).await;
                change_mirror(&watcher, |state| state.status.incarnation = None);
            }
        })
        .await;
        if cause == "install" {
            assert_eq!(ids(&ready.unwrap()), [0]);
        } else {
            assert!(
                matches!(ready, Err(IggyError::TransientNotAccepted)),
                "{cause} fails the wait"
            );
        }
        assert_released(&watcher);
    }
}

#[compio::test]
async fn deferred_read_commits_only_before_its_request_deadline() {
    for late in [false, true] {
        let (watcher, owner, inboxes) = watched_pair(&[&["first"]]).await;
        let read = fetch_read(&watcher, 0, 0, DEFAULT_POLL_MAX_BYTES, true);
        let consumer = read.consumer;
        let (reply, ()) = futures::join!(
            watcher.deferred_read(namespace(), read, REQUEST_DEADLINE),
            async {
                if late {
                    owner.bus.now.set(REQUEST_DEADLINE);
                }
                pump(&owner, &inboxes[1]).await;
            }
        );
        if late {
            assert!(matches!(
                reply,
                Some(PartitionReadReply::Rejected(
                    IggyError::TransientNotCommitted
                ))
            ));
            assert_eq!(stored_offset(&owner, consumer), None);
        } else {
            assert!(matches!(
                reply,
                Some(PartitionReadReply::Poll {
                    next_offset: Some(1),
                    ..
                })
            ));
            assert_eq!(stored_offset(&owner, consumer), Some(0));
        }
    }
    let (watcher, _owner, inboxes) = watched_pair(&[&["first"]]).await;
    watcher.bus.now.set(REQUEST_DEADLINE);
    let read = fetch_read(&watcher, 0, 0, DEFAULT_POLL_MAX_BYTES, true);
    assert!(
        watcher
            .deferred_read(namespace(), read, REQUEST_DEADLINE)
            .await
            .is_none()
    );
    assert!(
        inboxes[1].main.try_recv().is_err(),
        "a read without time stays"
    );
}

#[compio::test]
async fn deferred_read_at_the_end_names_its_start_as_next_offset() {
    let (watcher, owner, inboxes) = watched_pair(&[&["first"]]).await;
    let read = fetch_read(&watcher, 0, 1, DEFAULT_POLL_MAX_BYTES, true);
    let (reply, ()) = futures::join!(
        watcher.deferred_read(namespace(), read, REQUEST_DEADLINE),
        pump(&owner, &inboxes[1])
    );
    let Some(PartitionReadReply::Poll {
        fragments,
        next_offset,
        ..
    }) = reply
    else {
        panic!("a read without messages still returns a poll");
    };
    assert!(fragments.is_empty());
    assert_eq!(next_offset, Some(1));
}

#[compio::test]
async fn empty_read_before_the_retained_offsets_moves_to_the_first_one() {
    let owner = owner(&["first", "second"]).await;
    evict_messages_for_disk_dispatch(&owner, namespace());
    // As after retention deleted offsets 0 and 1: the log starts at offset 2.
    let partitions = owner.plane.partitions();
    let mut partition = partitions.remove(&namespace()).unwrap();
    partition.log.active_segment_mut().start_offset = 2;
    partitions.insert(namespace(), partition);
    let mut read = request(&owner, 1, false, false);
    read.args = PollingArgs::new(PollingStrategy::offset(0), 1, false);
    let consumer = read.consumer;
    let replies = submit(&owner, read).await;
    assert_eq!(owner.bus.spawned_tasks.borrow().len(), 1, "a disk read");
    owner.bus.spawned_tasks.borrow_mut().clear();
    owner.bus.now.set(DEADLINE);
    // What a disk read of the empty active segment finds.
    let nothing = partitions
        .build_poll_snapshot(
            &namespace(),
            consumer,
            &PollingArgs::new(PollingStrategy::offset(2), 1, false),
        )
        .unwrap()
        .execute_resident();
    owner.on_deferred_poll_completed(1, nothing).await;
    let Ok(PartitionReadReply::Poll {
        fragments,
        next_offset,
        ..
    }) = replies.try_recv()
    else {
        panic!("the expired poll returns what it read");
    };
    assert!(fragments.is_empty());
    assert_eq!(next_offset, Some(2));
}

#[compio::test]
async fn given_cancelled_watches_when_flushing_should_skip_only_the_cancelled_targets() {
    let mut owner = owner_of(&[&["first"], &["second"]]).await;
    let (senders, _main, mut replies) = shard_mesh_channels(3, INBOX, 1);
    owner.attach_senders(senders);
    let cancelled = replies[1].take().unwrap();
    let remaining = replies[2].take().unwrap();
    let targets = [
        readiness_target(&owner, 0, PollingStrategy::offset(0)),
        readiness_target(&owner, 1, PollingStrategy::offset(0)),
    ];
    owner.watch_partitions(ReadinessWatch { shard: 1, seq: 7 }, &targets);
    owner.watch_partitions(ReadinessWatch { shard: 2, seq: 11 }, &targets[1..]);
    owner.unwatch_readiness(1, vec![(namespace(), 7), (partition_namespace(1), 7)]);
    owner.flush_readiness_pushes();
    assert!(cancelled.try_recv().is_err());
    let Ok(ShardFrame::Lifecycle(LifecycleFrame::ReadinessUpdate { states, .. })) =
        remaining.try_recv()
    else {
        panic!("the remaining watcher must receive its partition");
    };
    assert_eq!(states.len(), 1);
    assert_eq!(states[0].namespace, partition_namespace(1));
    assert_eq!(states[0].seq, 11);
    assert_eq!(owner.metrics.deferred_polls.readiness_pushes.get(), 1);
    assert!(owner.deferred_polls.state.borrow().pushes.is_empty());
}

#[compio::test]
async fn given_single_then_multi_watcher_flush_should_refresh_and_reuse_state() {
    let mut owner = owner_of(&[&["first"]]).await;
    let (senders, _main, mut replies) = shard_mesh_channels(3, INBOX, 4);
    owner.attach_senders(senders);
    let first = replies[1].take().unwrap();
    let second = replies[2].take().unwrap();
    let target = [readiness_target(&owner, 0, PollingStrategy::offset(0))];
    // Single watcher flush takes the uncached path without touching flush_id.
    owner.watch_partitions(ReadinessWatch { shard: 1, seq: 3 }, &target);
    owner.flush_readiness_pushes();
    let Ok(ShardFrame::Lifecycle(LifecycleFrame::ReadinessUpdate { states, .. })) =
        first.try_recv()
    else {
        panic!("single watcher receives its initial update");
    };
    assert_eq!(states.len(), 1);
    assert_eq!(states[0].seq, 3);
    assert_eq!(states[0].state.as_ref().unwrap().visibility.offset, Some(0));

    // Add a second watcher and advance the partition, then flush both together.
    owner.watch_partitions(ReadinessWatch { shard: 2, seq: 5 }, &target);
    owner.flush_readiness_pushes();
    let _ = second.try_recv().expect("second watcher initial update");
    commit(&owner, &["second"], 2).await;
    {
        let mut state = owner.deferred_polls.state.borrow_mut();
        let _: bool = state.pushes.entry(1).or_default().insert(namespace());
        let _: bool = state.pushes.entry(2).or_default().insert(namespace());
    }
    owner.flush_readiness_pushes();
    for (lane, expected_seq) in [(first, 3), (second, 5)] {
        let Ok(ShardFrame::Lifecycle(LifecycleFrame::ReadinessUpdate { states, .. })) =
            lane.try_recv()
        else {
            panic!("watcher receives refreshed shared state");
        };
        assert_eq!(states.len(), 1);
        assert_eq!(states[0].seq, expected_seq);
        assert_eq!(states[0].state.as_ref().unwrap().visibility.offset, Some(1));
    }
}
