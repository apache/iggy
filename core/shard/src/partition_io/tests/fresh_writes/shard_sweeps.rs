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

/// [`swept_owner`] whose committed topic places its batches, as the topic
/// of a placing partition does outside these fixtures.
#[allow(clippy::future_not_send)]
async fn swept_owner_of_placing_topic(
    directory: &Path,
) -> (IoTestShard, super::object_deletes::Shared) {
    let committed = TopicRuntimeOptions {
        places_batches: true,
        ..Default::default()
    };
    with_swept_store(Box::pin(placing_owner_of_topic(directory, committed)).await)
}

/// The owner of [`swept_owner`] as the first of two shards. The second one
/// is the test: it reads what the first asks it, and answers by hand.
#[allow(clippy::future_not_send)]
async fn first_of_two_shards(
    directory: &Path,
) -> (
    IoTestShard,
    super::object_deletes::Shared,
    Receiver<ShardFrame>,
) {
    let (mut owner, executor) = Box::pin(swept_owner(directory)).await;
    let (second, asked, _replies) = crate::shard_channel(1, 8, 1);
    owner.senders.push(second);
    (owner, executor, asked)
}

/// The sweep that the first shard asked the second about.
fn asked_sweep(asked: &Receiver<ShardFrame>) -> Option<u64> {
    match asked.try_recv().ok()? {
        ShardFrame::Lifecycle(LifecycleFrame::ReportFreshObjects { sweep }) => Some(sweep),
        _ => None,
    }
}

/// Start a sweep at `now`, and return its number once the second shard was
/// asked.
#[allow(clippy::future_not_send)]
async fn sweep_asking_the_second_shard(
    owner: &IoTestShard,
    asked: &Receiver<ShardFrame>,
    now: IggyTimestamp,
) -> u64 {
    owner.request_sweep_fresh_objects(now);
    until(owner, |_| !asked.is_empty()).await;
    asked_sweep(asked).expect("the first shard asks the second")
}

/// Answer the first shard as its second shard.
fn answer_as_second_shard(owner: &IoTestShard, sweep: u64, in_use: Option<&[u128]>) {
    let report = Box::new(crate::FreshObjectsReport {
        sweep,
        shard: 1,
        in_use: in_use.map(|objects| objects.iter().copied().collect()),
        floors: partitions::ProofFloors::default(),
    });
    owner.senders[0]
        .try_send(ShardFrame::lifecycle(LifecycleFrame::FreshObjectsReported(
            report,
        )))
        .unwrap();
}

/// A fresh object of this replica that no partition of the first shard
/// names, as a shard of an earlier life left it.
#[allow(clippy::future_not_send)]
async fn store_unnamed_object(owner: &IoTestShard, store: &MemoryStore) -> u128 {
    use iggy_object_store::{PutBody, PutOptions};

    let replica = owner.partition_consensus.self_replica_id;
    let object = FreshObjectId::new(replica, 1, 1, 0).unwrap().get();
    store
        .put(
            &layout().fresh_key(object),
            PutBody::from_bytes(bytes::Bytes::from_static(b"IGGYFRS1 of another shard")),
            &PutOptions::default(),
        )
        .await
        .unwrap();
    object
}

/// The first shard holds none of the partitions of the other shards. An
/// object stays until every shard answered, and for as long as one of them
/// names it.
#[compio::test]
async fn given_two_shards_when_the_other_one_names_an_object_should_keep_it_until_it_does_not() {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor, asked) = Box::pin(first_of_two_shards(directory.path())).await;
    let store = executor.0.store();
    let object = Box::pin(store_unnamed_object(&owner, store)).await;
    let now = IggyTimestamp::now();

    pumped(&owner, async {
        // The second shard has not answered: past the grace, nothing goes.
        let unanswered = sweep_asking_the_second_shard(&owner, &asked, now).await;
        compio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(owner.fresh_sweeps_settled(), 0);
        answer_as_second_shard(&owner, unanswered, Some(&[object]));
        until(&owner, |owner| owner.fresh_sweeps_settled() == 1).await;

        // It names the object in every sweep, however late.
        let late = past_grace(past_grace(now));
        let sweep = sweep_asking_the_second_shard(&owner, &asked, late).await;
        answer_as_second_shard(&owner, sweep, Some(&[object]));
        until(&owner, |owner| owner.fresh_sweeps_settled() == 2).await;
        compio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fresh_objects(store), vec![object]);

        // It stops naming it: the grace starts then.
        let sweep = sweep_asking_the_second_shard(&owner, &asked, late).await;
        answer_as_second_shard(&owner, sweep, Some(&[]));
        until(&owner, |owner| owner.fresh_sweeps_settled() == 3).await;
        compio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fresh_objects(store), vec![object]);

        let sweep = sweep_asking_the_second_shard(&owner, &asked, past_grace(late)).await;
        answer_as_second_shard(&owner, sweep, Some(&[]));
        until(&owner, |_| fresh_objects(store).is_empty()).await;
    })
    .await;
}

/// A shard with a placing partition outside normal status answers that it
/// cannot tell. The sweep then deletes nothing, whatever the others say,
/// and the object's grace does not run.
#[compio::test]
async fn given_a_shard_that_cannot_tell_when_a_sweep_runs_past_the_grace_should_delete_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor, asked) = Box::pin(first_of_two_shards(directory.path())).await;
    let store = executor.0.store();
    let object = Box::pin(store_unnamed_object(&owner, store)).await;
    let now = IggyTimestamp::now();

    pumped(&owner, async {
        for at in [now, past_grace(now), past_grace(past_grace(now))] {
            let sweep = sweep_asking_the_second_shard(&owner, &asked, at).await;
            answer_as_second_shard(&owner, sweep, None);
            // The answer ends the sweep, so the next one starts at once.
            compio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(owner.fresh_sweeps_settled(), 0);
        assert_eq!(fresh_objects(store), vec![object]);
        until(&owner, |owner| {
            owner.metrics().fresh_sweeps_held_value() == 1
        })
        .await;

        // Once it can tell, the grace starts from that sweep.
        let able = past_grace(past_grace(now));
        let sweep = sweep_asking_the_second_shard(&owner, &asked, able).await;
        answer_as_second_shard(&owner, sweep, Some(&[]));
        until(&owner, |owner| owner.fresh_sweeps_settled() == 1).await;
        compio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fresh_objects(store), vec![object]);
        assert_eq!(owner.metrics().fresh_sweeps_held_value(), 0);
    })
    .await;
}

/// An answer to a sweep that a later one replaced says nothing about the
/// objects the later one listed.
#[compio::test]
async fn given_an_answer_to_an_earlier_sweep_when_it_arrives_should_change_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor, asked) = Box::pin(first_of_two_shards(directory.path())).await;
    let store = executor.0.store();
    let object = Box::pin(store_unnamed_object(&owner, store)).await;
    let now = IggyTimestamp::now();

    pumped(&owner, async {
        let sweep = sweep_asking_the_second_shard(&owner, &asked, now).await;
        answer_as_second_shard(&owner, sweep + 7, Some(&[]));
        answer_as_second_shard(&owner, sweep.wrapping_sub(1), Some(&[]));
        compio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(owner.fresh_sweeps_settled(), 0);
    })
    .await;

    assert_eq!(fresh_objects(store), vec![object]);
}

/// A time one grace period and a second before `now`.
fn before_grace(now: IggyTimestamp) -> IggyTimestamp {
    let grace = u64::try_from(partitions::FRESH_OBJECT_GRACE.as_micros()).unwrap();
    IggyTimestamp::from(now.as_micros() - grace - 1_000_000)
}

/// Store `count` fresh objects of this replica that no partition names, as
/// `shard` wrote them in an earlier life.
#[allow(clippy::future_not_send)]
async fn store_orphans(
    owner: &IoTestShard,
    store: &MemoryStore,
    shard: u16,
    count: u64,
) -> Vec<u128> {
    use iggy_object_store::{PutBody, PutOptions};

    let replica = owner.partition_consensus.self_replica_id;
    let mut objects = Vec::new();
    for sequence in 0..count {
        let object = FreshObjectId::new(replica, shard, 1, sequence)
            .unwrap()
            .get();
        store
            .put(
                &layout().fresh_key(object),
                PutBody::from_bytes(bytes::Bytes::from_static(b"IGGYFRS1 of an earlier life")),
                &PutOptions::default(),
            )
            .await
            .unwrap();
        objects.push(object);
    }
    objects
}

/// Sweeps through the owner's sweeper, except for the deletes the test
/// tells it to leave undone.
struct FlakySweeper {
    sweeper: Rc<dyn FreshObjectSweeper>,
    /// Deletes nothing while set.
    refuses: Cell<bool>,
    /// Objects the next delete that holds them leaves in the store.
    keeps: RefCell<Vec<u128>>,
    deletes: Cell<usize>,
    /// Every listing fails at its first page while set.
    lists_nothing: Cell<bool>,
    lists: Cell<usize>,
    /// The next listing ends only after this fires.
    held_list: RefCell<Option<futures::channel::oneshot::Receiver<()>>>,
    /// The next delete ends only after this fires.
    held_delete: RefCell<Option<futures::channel::oneshot::Receiver<()>>>,
}

impl FlakySweeper {
    /// Put one between `owner` and the sweeper it has.
    fn wrap(owner: &IoTestShard) -> Rc<Self> {
        let flaky = Rc::new(Self {
            sweeper: owner.fresh_sweeper().unwrap(),
            refuses: Cell::new(false),
            keeps: RefCell::default(),
            deletes: Cell::new(0),
            lists_nothing: Cell::new(false),
            lists: Cell::new(0),
            held_list: RefCell::new(None),
            held_delete: RefCell::new(None),
        });
        owner.set_fresh_sweeper(Some(flaky.clone()));
        flaky
    }
}

impl FreshObjectSweeper for FlakySweeper {
    fn list(
        &self,
        replica: u8,
        requests: Vec<FreshListRequest>,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, FreshListOutcome> {
        self.lists.set(self.lists.get() + 1);
        if let Some(held) = self.held_list.borrow_mut().take() {
            let list = self.sweeper.list(replica, requests, scope);
            return Box::pin(async move {
                let _ = held.await;
                list.await
            });
        }
        if self.lists_nothing.get() {
            let scopes = requests
                .into_iter()
                .map(|request| partitions::FreshListedScope {
                    scope: request.scope,
                    from: request.resume.and_then(|cursor| cursor.after),
                    objects: Vec::new(),
                    end: partitions::FreshListEnd::Failed,
                })
                .collect();
            return Box::pin(std::future::ready(Ok(partitions::FreshListing {
                scopes,
                ..Default::default()
            })));
        }
        self.sweeper.list(replica, requests, scope)
    }

    fn delete(
        &self,
        objects: Vec<u128>,
        floors: Rc<partitions::ProofFloors>,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, FreshDeleteOutcome> {
        self.deletes.set(self.deletes.get() + 1);
        if self.refuses.get() {
            return Box::pin(std::future::ready(Ok(partitions::FreshDeleted {
                failed: objects,
                kept: Vec::new(),
            })));
        }
        let keeps = std::mem::take(&mut *self.keeps.borrow_mut());
        let (kept, sent): (Vec<u128>, Vec<u128>) =
            objects.into_iter().partition(|id| keeps.contains(id));
        let delete = self.sweeper.delete(sent, floors, scope);
        let held = self.held_delete.borrow_mut().take();
        Box::pin(async move {
            if let Some(held) = held {
                let _ = held.await;
            }
            let mut deleted = delete.await?;
            deleted.failed.extend(kept);
            Ok(deleted)
        })
    }
}

/// Ask for a sweep at `now` until one brought the owner to `done`. A sweep
/// asked for while another runs is dropped, and the owner starts sweeps of
/// its own.
#[allow(clippy::future_not_send)]
async fn sweep_until(owner: &IoTestShard, now: IggyTimestamp, done: impl Fn(&IoTestShard) -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !done(owner) {
        assert!(
            std::time::Instant::now() < deadline,
            "the sweeps did not get there"
        );
        owner.request_sweep_fresh_objects(now);
        compio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A delete job takes only so many objects. The sweep runs one job after
/// another until nothing is due, so what it deletes has no ceiling.
#[compio::test]
async fn given_more_objects_past_their_grace_than_one_delete_job_takes_when_a_sweep_runs_should_delete_them_all()
 {
    const OBJECTS: usize = FRESH_DELETES_PER_BATCH + 10;
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner(directory.path())).await;
    let store = executor.0.store();
    let sweeper = FlakySweeper::wrap(&owner);
    Box::pin(store_orphans(&owner, store, 5, OBJECTS as u64)).await;
    let now = IggyTimestamp::now();

    pumped(&owner, async {
        sweep(&owner, now).await;
        assert_eq!(fresh_objects(store).len(), OBJECTS);
        assert_eq!(
            owner.metrics().fresh_objects_unnamed_value(),
            i64::try_from(OBJECTS).unwrap()
        );
        owner.request_sweep_fresh_objects(past_grace(now));
        until(&owner, |_| fresh_objects(store).is_empty()).await;
        compio::time::sleep(Duration::from_millis(50)).await;
    })
    .await;

    assert_eq!(sweeper.deletes.get(), 2);
    assert_eq!(
        owner.fresh_sweeps_settled(),
        2,
        "one sweep deleted them all"
    );
    assert_eq!(
        owner.metrics().fresh_objects_deleted_value(),
        OBJECTS as u64
    );
    assert_eq!(owner.metrics().fresh_sweep_backlog_value(), (0, 0));
}

/// Nothing but the shard's own tick asks for these sweeps.
#[compio::test]
async fn given_a_sweeper_when_the_pump_ticks_should_sweep_without_being_asked() {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner(directory.path())).await;
    let store = executor.0.store();
    Box::pin(store_orphans(&owner, store, 0, 2)).await;
    owner.set_fresh_sweep_pace(Duration::from_millis(50), FRESH_OBJECTS_PER_SWEEP);

    pumped(&owner, async {
        until(&owner, |owner| owner.fresh_sweeps_settled() >= 2).await;
    })
    .await;

    assert_eq!(owner.metrics().fresh_objects_value(), 2);
    assert_eq!(owner.metrics().fresh_objects_unnamed_value(), 2);
    assert_eq!(fresh_objects(store).len(), 2, "their grace has not passed");
}

/// The next sweep on the timer is a minute away here. The object a delete
/// left behind goes long before that.
#[compio::test]
async fn given_a_sweep_that_deleted_some_objects_and_left_one_due_when_it_ends_should_start_the_next_one_at_once()
 {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner(directory.path())).await;
    let store = executor.0.store();
    let sweeper = FlakySweeper::wrap(&owner);
    let objects = Box::pin(store_orphans(&owner, store, 0, 3)).await;
    owner.set_fresh_sweep_pace(Duration::from_mins(1), FRESH_OBJECTS_PER_SWEEP);
    let now = IggyTimestamp::now();

    pumped(&owner, async {
        // The sweep the owner starts by itself reads the clock, so the
        // objects are found unnamed in the past.
        sweep(&owner, before_grace(now)).await;
        sweeper.keeps.borrow_mut().push(objects[0]);
        owner.request_sweep_fresh_objects(now);
        until(&owner, |_| fresh_objects(store).is_empty()).await;
        compio::time::sleep(Duration::from_millis(50)).await;
    })
    .await;

    assert_eq!(owner.fresh_sweeps_settled(), 3);
    assert_eq!(sweeper.deletes.get(), 2);
    assert_eq!(owner.metrics().fresh_objects_deleted_value(), 3);
    assert_eq!(owner.metrics().fresh_sweep_backlog_value(), (0, 0));
}

/// A store that deletes nothing is not asked again without a pause, and the
/// objects it keeps past their grace show in a gauge.
#[compio::test]
async fn given_a_store_that_deletes_nothing_when_a_sweep_ends_should_report_the_objects_left_due_and_wait_for_the_timer()
 {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner(directory.path())).await;
    let store = executor.0.store();
    let sweeper = FlakySweeper::wrap(&owner);
    Box::pin(store_orphans(&owner, store, 0, 2)).await;
    let now = IggyTimestamp::now();

    pumped(&owner, async {
        sweep(&owner, before_grace(now)).await;
        assert_eq!(owner.metrics().fresh_sweep_backlog_value(), (0, 0));
        sweeper.refuses.set(true);
        sweep(&owner, now).await;
        assert_eq!(owner.metrics().fresh_sweep_backlog_value(), (0, 2));
        compio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(owner.fresh_sweeps_settled(), 2);
        assert_eq!(sweeper.deletes.get(), 1);
        assert_eq!(fresh_objects(store).len(), 2);

        sweeper.refuses.set(false);
        sweep(&owner, now).await;
    })
    .await;

    assert_eq!(fresh_objects(store), Vec::<u128>::new());
    assert_eq!(owner.metrics().fresh_sweep_backlog_value(), (0, 0));
}

/// The gauge of listed objects holds only what one sweep listed. Another
/// one says that the listings stopped short, so the first is not read as
/// the whole store. The sweep found nothing to do, so it waits for the timer.
#[compio::test]
async fn given_listings_that_stop_at_their_share_of_keys_when_a_sweep_ends_should_report_how_many_did()
 {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor, asked) = Box::pin(first_of_two_shards(directory.path())).await;
    let store = executor.0.store();
    let objects = Box::pin(store_orphans(&owner, store, 1, 3)).await;
    // One key for each shard and one for the replica as a whole.
    owner.set_fresh_sweep_pace(Duration::from_mins(1), 3);

    pumped(&owner, async {
        let sweep = sweep_asking_the_second_shard(&owner, &asked, IggyTimestamp::now()).await;
        answer_as_second_shard(&owner, sweep, Some(&objects));
        until(&owner, |owner| owner.fresh_sweeps_settled() == 1).await;
        compio::time::sleep(Duration::from_millis(100)).await;
        assert!(asked.is_empty(), "no sweep follows at once");
    })
    .await;

    assert_eq!(owner.metrics().fresh_objects_value(), 1);
    assert_eq!(
        owner.metrics().fresh_sweep_backlog_value(),
        (2, 0),
        "the listing of the second shard and the one of the replica"
    );
}

/// The first shard's directory holds more objects than a sweep lists of it.
/// The sweeps follow each other at once while they find objects, each from
/// where the last stopped, and they reach the directory of a shard this node
/// no longer runs. Every object is found and then deleted.
#[compio::test]
async fn given_a_shard_that_holds_more_objects_than_a_sweep_lists_when_sweeps_run_should_find_and_delete_those_of_every_shard()
 {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner(directory.path())).await;
    let store = executor.0.store();
    Box::pin(store_orphans(&owner, store, 0, 6)).await;
    Box::pin(store_orphans(&owner, store, 5, 1)).await;
    // Two keys for the shard and two for the replica as a whole.
    owner.set_fresh_sweep_pace(Duration::from_mins(1), 4);
    let now = IggyTimestamp::now();

    pumped(&owner, async {
        owner.request_sweep_fresh_objects(now);
        until(&owner, |owner| {
            owner.metrics().fresh_objects_unnamed_value() == 7
        })
        .await;
        assert!(owner.fresh_sweeps_settled() >= 4);
        assert_eq!(fresh_objects(store).len(), 7);

        // Past the grace of the object that was found last. Each sweep
        // lists two objects of the shard, and deletes all seven.
        sweep_until(&owner, past_grace(IggyTimestamp::now()), |_| {
            fresh_objects(store).is_empty()
        })
        .await;
    })
    .await;

    assert_eq!(owner.metrics().fresh_objects_deleted_value(), 7);
}

/// An object found unnamed stays due whether a later sweep lists it or not.
/// A sweep that listed nothing still asks the shards before it deletes one,
/// and keeps what a shard names.
#[compio::test]
async fn given_a_sweep_that_listed_nothing_when_an_object_found_earlier_is_due_should_ask_the_shards_before_deleting_it()
 {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor, asked) = Box::pin(first_of_two_shards(directory.path())).await;
    let store = executor.0.store();
    let sweeper = FlakySweeper::wrap(&owner);
    let object = Box::pin(store_unnamed_object(&owner, store)).await;
    let now = IggyTimestamp::now();

    pumped(&owner, async {
        let sweep = sweep_asking_the_second_shard(&owner, &asked, now).await;
        answer_as_second_shard(&owner, sweep, Some(&[]));
        until(&owner, |owner| owner.fresh_sweeps_settled() == 1).await;

        sweeper.lists_nothing.set(true);
        let sweep = sweep_asking_the_second_shard(&owner, &asked, past_grace(now)).await;
        answer_as_second_shard(&owner, sweep, Some(&[object]));
        until(&owner, |owner| owner.fresh_sweeps_settled() == 2).await;
        compio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fresh_objects(store), vec![object]);
        assert_eq!(sweeper.deletes.get(), 0);

        // Named no more: it is due once the grace passed again, from the
        // sweep that lists it once more.
        sweeper.lists_nothing.set(false);
        let later = past_grace(now);
        let sweep = sweep_asking_the_second_shard(&owner, &asked, later).await;
        answer_as_second_shard(&owner, sweep, Some(&[]));
        until(&owner, |owner| owner.fresh_sweeps_settled() == 3).await;
        let sweep = sweep_asking_the_second_shard(&owner, &asked, past_grace(later)).await;
        answer_as_second_shard(&owner, sweep, Some(&[]));
        until(&owner, |_| fresh_objects(store).is_empty()).await;
    })
    .await;

    assert_eq!(sweeper.deletes.get(), 1);
}

/// A partition in a view change may be missing batches its group holds, so
/// its shard cannot tell what it needs, and the sweep deletes nothing.
#[compio::test]
async fn given_a_placing_partition_that_is_not_normal_when_a_sweep_runs_past_the_grace_should_delete_nothing()
 {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner(directory.path())).await;
    let store = executor.0.store();
    let changing = place_stuck_partition(&owner);
    let sweeper = FlakySweeper::wrap(&owner);
    Box::pin(store_orphans(&owner, store, 0, 1)).await;
    let now = IggyTimestamp::now();

    pumped(&owner, async {
        sweep(&owner, before_grace(now)).await;
        let partitions = owner.plane.partitions();
        let consensus = partitions.get_by_ns(&changing).unwrap().consensus();
        let MessageBag::StartViewChange(change) =
            view_control_message(changing, Command::StartViewChange, consensus.view() + 2, 1)
        else {
            unreachable!()
        };
        consensus.handle_start_view_change(consensus::PlaneKind::Partitions, change.header());
        assert!(!consensus.is_normal());

        owner.request_sweep_fresh_objects(now);
        until(&owner, |owner| {
            owner.metrics().fresh_sweeps_held_value() == 1
        })
        .await;
    })
    .await;

    assert_eq!(owner.fresh_sweeps_settled(), 1);
    assert_eq!(sweeper.deletes.get(), 0);
    assert_eq!(fresh_objects(store).len(), 1);
}

/// Ask for a sweep at `now` that a shard which cannot tell ends, and give it
/// the time a sweep takes to settle and delete.
#[allow(clippy::future_not_send)]
pub(super) async fn sweep_that_cannot_settle(owner: &IoTestShard, now: IggyTimestamp) {
    owner.request_sweep_fresh_objects(now);
    compio::time::sleep(Duration::from_millis(200)).await;
}

/// Commit one send to the partition and run the sweep that first finds its
/// object named. Returns the object.
#[allow(clippy::future_not_send)]
async fn commit_a_named_object(
    owner: &IoTestShard,
    store: &MemoryStore,
    now: IggyTimestamp,
) -> u128 {
    let _send = submit_send(owner, 1, 100);
    until(owner, |owner| committed_sends(owner) == 1).await;
    let objects = fresh_objects(store);
    assert_eq!(objects.len(), 1);
    sweep(owner, now).await;
    assert_eq!(owner.fresh_sweeps_settled(), 1);
    objects[0]
}

/// A partition fenced for a rebuild keeps its slot behind the tombstone
/// until its files are quarantined. Its group still holds the placed batches
/// that name this replica's objects, and the copy that comes back reads them
/// again, so the shard cannot tell and the sweep deletes nothing.
#[compio::test]
async fn given_a_placing_partition_fenced_for_a_rebuild_when_sweeps_run_past_the_grace_should_keep_the_objects_it_named()
 {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner(directory.path())).await;
    let store = executor.0.store();
    let now = IggyTimestamp::now();

    let object = pumped(&owner, async {
        let object = commit_a_named_object(&owner, store, now).await;

        owner.plane.partitions().tombstone(namespace());
        sweep_that_cannot_settle(&owner, past_grace(now)).await;
        sweep_that_cannot_settle(&owner, past_grace(past_grace(now))).await;
        until(&owner, |owner| {
            owner.metrics().fresh_sweeps_held_value() == 1
        })
        .await;
        let kept = fresh_objects(store);
        // The pump does not stop while it holds a partition tombstoned
        // without a teardown.
        drop_fenced_partition(&owner, namespace()).await;
        assert_eq!(kept, vec![object]);
        object
    })
    .await;

    assert_eq!(fresh_objects(store), vec![object]);
    assert_eq!(owner.metrics().fresh_objects_deleted_value(), 0);
    assert_eq!(owner.fresh_sweeps_settled(), 1);
}

/// The rebuild drops the fenced partition before the reconciler builds the
/// next copy, and a build that fails leaves the namespace without one for
/// as long as it keeps failing. The committed topic still places its
/// batches there, so the shard cannot tell until a copy is back.
#[compio::test]
async fn given_a_committed_placing_partition_this_shard_does_not_hold_when_sweeps_run_past_the_grace_should_keep_the_objects_it_named()
 {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner_of_placing_topic(directory.path())).await;
    let store = executor.0.store();
    let now = IggyTimestamp::now();

    let object = pumped(&owner, async {
        let object = commit_a_named_object(&owner, store, now).await;

        drop_for_a_rebuild(&owner).await;
        sweep_that_cannot_settle(&owner, past_grace(now)).await;
        sweep_that_cannot_settle(&owner, past_grace(past_grace(now))).await;
        object
    })
    .await;

    assert_eq!(fresh_objects(store), vec![object]);
    assert_eq!(owner.metrics().fresh_objects_deleted_value(), 0);
    assert_eq!(owner.fresh_sweeps_settled(), 1);
}

/// The copy that a rebuild builds holds no placed batch until a state
/// transfer installs those of its group, and its status is normal while it
/// waits.
#[compio::test]
async fn given_a_rebuilt_placing_partition_awaiting_a_state_transfer_when_sweeps_run_past_the_grace_should_keep_the_objects_its_group_named()
 {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner_of_placing_topic(directory.path())).await;
    let store = executor.0.store();
    let now = IggyTimestamp::now();

    let object = pumped(&owner, async {
        let object = commit_a_named_object(&owner, store, now).await;

        drop_for_a_rebuild(&owner).await;
        insert_copy_awaiting_a_state_transfer(&owner).await;
        let partitions = owner.plane.partitions();
        let consensus = partitions.get_by_ns(&namespace()).unwrap().consensus();
        assert!(consensus.is_normal() && consensus.is_transferring());
        sweep_that_cannot_settle(&owner, past_grace(now)).await;
        sweep_that_cannot_settle(&owner, past_grace(past_grace(now))).await;
        object
    })
    .await;

    assert_eq!(fresh_objects(store), vec![object]);
    assert_eq!(owner.metrics().fresh_objects_deleted_value(), 0);
    assert_eq!(owner.fresh_sweeps_settled(), 1);
}

/// The sweeps that a rebuilt copy holds back show in a gauge, which the
/// first sweep that settles once the copy is back in its group clears.
#[compio::test]
async fn given_sweeps_held_by_a_rebuilt_placing_partition_when_its_state_transfer_ends_should_report_them_held_until_one_settles()
 {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner_of_placing_topic(directory.path())).await;
    let store = executor.0.store();
    let now = IggyTimestamp::now();
    let held = |owner: &IoTestShard| owner.metrics().fresh_sweeps_held_value();

    pumped(&owner, async {
        commit_a_named_object(&owner, store, now).await;
        assert_eq!(held(&owner), 0);

        drop_for_a_rebuild(&owner).await;
        insert_copy_awaiting_a_state_transfer(&owner).await;
        sweep_that_cannot_settle(&owner, past_grace(now)).await;
        until(&owner, |owner| held(owner) == 1).await;
        sweep_that_cannot_settle(&owner, past_grace(past_grace(now))).await;
        assert_eq!(held(&owner), 1);
        assert_eq!(owner.fresh_sweeps_settled(), 1);

        let partitions = owner.plane.partitions();
        let consensus = partitions.get_by_ns(&namespace()).unwrap().consensus();
        consensus.set_state_transfer_stage(consensus::StateTransferStage::Idle);
        sweep(&owner, past_grace(past_grace(now))).await;
        assert_eq!(owner.fresh_sweeps_settled(), 2);
        assert_eq!(held(&owner), 0);
    })
    .await;
}

/// Fence the partition for a rebuild, as a replica does when its copy
/// diverged from the view, and wait for the pump to drop the fenced copy.
#[allow(clippy::future_not_send)]
async fn drop_for_a_rebuild(owner: &IoTestShard) {
    let partitions = owner.plane.partitions();
    let partition = partitions.get_mut_by_ns(&namespace()).unwrap();
    owner.fence_partition_for_rebuild(namespace(), partition, partition.offset_frontier());
    until(owner, |owner| {
        let partitions = owner.plane.partitions();
        !partitions.contains(&namespace()) && !partitions.is_tombstoned(&namespace())
    })
    .await;
}

/// Hand the pump the next copy of the partition, as the reconciler does
/// after a rebuild: it places its batches, holds none, and waits for a state
/// transfer.
#[allow(clippy::future_not_send)]
async fn insert_copy_awaiting_a_state_transfer(owner: &IoTestShard) {
    use consensus::MetadataHandle;
    use metadata::impls::metadata::StreamsFrontend;

    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        namespace().inner(),
        Rc::clone(&owner.bus),
        LocalPipeline::new(),
    );
    consensus.init();
    let mut copy = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        IggyByteSize::from(SEGMENT_BYTES),
    );
    copy.set_runtime_options(TopicRuntimeOptions {
        places_batches: true,
        ..Default::default()
    });
    copy.register_builtin_state_machines().unwrap();
    copy.consensus().begin_state_transfer_await();
    let epoch = owner
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace())
        .unwrap();
    owner.enqueue_reconcile_op(ReconcileOp::InsertOwned {
        namespace: namespace(),
        partition: Box::new(copy),
        epoch,
    });
    until(owner, |owner| {
        owner.plane.partitions().contains(&namespace())
    })
    .await;
}

/// A delete commits the removal of the partition before the reconciler
/// fences its copy. No committed partition is left to read the placed
/// batches of that copy, so it holds back no sweep, fenced or not.
#[compio::test]
async fn given_a_fenced_placing_partition_that_committed_metadata_dropped_when_sweeps_run_past_the_grace_should_delete_the_objects_it_named()
 {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner_of_placing_topic(directory.path())).await;
    let store = executor.0.store();
    let now = IggyTimestamp::now();
    let unnamed_since = past_grace(now);

    pumped(&owner, async {
        commit_a_named_object(&owner, store, now).await;

        delete_committed_topic(&owner);
        owner.plane.partitions().tombstone(namespace());
        sweep(&owner, unnamed_since).await;
        assert_eq!(fresh_objects(store).len(), 1);
        sweep(&owner, past_grace(unnamed_since)).await;
        let left = fresh_objects(store);
        drop_fenced_partition(&owner, namespace()).await;
        assert_eq!(left, Vec::<u128>::new());
    })
    .await;

    assert_eq!(fresh_objects(store), Vec::<u128>::new());
    assert_eq!(owner.metrics().fresh_objects_deleted_value(), 1);
}

/// Drop the fenced `partition` from the shard, as the pump does once the
/// files of the copy are gone or quarantined.
#[allow(clippy::future_not_send)]
async fn drop_fenced_partition(owner: &IoTestShard, partition: IggyNamespace) {
    owner.enqueue_reconcile_op(ReconcileOp::ConfirmRemove {
        namespace: partition,
    });
    until(owner, |owner| {
        !owner.plane.partitions().contains(&partition)
    })
    .await;
}

/// Commit the delete of the fixture's topic in the shard's metadata, with
/// the fence every partition of it installs before the topic goes.
fn delete_committed_topic(owner: &IoTestShard) {
    use consensus::MetadataHandle;
    use iggy_binary_protocol::WireIdentifier;
    use iggy_binary_protocol::requests::topics::DeleteTopicRequest;
    use metadata::impls::metadata::StreamsFrontend;
    use metadata::stm::StateMachine;
    use metadata::stm::lifecycle::{CompleteLifecycleRequest, LifecycleCompletion};

    let body = DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
    }
    .to_bytes();
    let message = metadata_prepare(100, Operation::DeleteTopic, &body);
    let metadata = &owner.plane.metadata().mux_stm;
    assert_eq!(metadata.update(message).unwrap().code, 0);
    for intent in metadata.streams().pending_lifecycles() {
        for target in intent.partitions {
            let completion = CompleteLifecycleRequest::new(
                intent.context.metadata_op,
                intent.stream_id,
                vec![LifecycleCompletion {
                    topic_id: target.topic_id,
                    partition_id: target.partition_id,
                    partition_op: 1,
                }],
            )
            .unwrap();
            metadata
                .update(metadata_prepare(
                    intent.context.metadata_op,
                    Operation::CompleteLifecycle,
                    &completion.to_bytes(),
                ))
                .unwrap();
        }
    }
    assert_eq!(
        owner
            .plane
            .metadata()
            .mux_stm
            .streams()
            .created_revision_for_namespace(namespace()),
        None
    );
}

/// The prepare of the metadata op `op` that carries `body`.
fn metadata_prepare(op: u64, operation: Operation, body: &[u8]) -> Message<PrepareHeader> {
    let size = size_of::<PrepareHeader>() + body.len();
    let mut message = Message::<PrepareHeader>::new(size);
    let header = PrepareHeader {
        command: Command::Prepare,
        op,
        operation,
        size: u32::try_from(size).unwrap(),
        ..Default::default()
    };
    message.as_mut_slice()[size_of::<PrepareHeader>()..].copy_from_slice(body);
    message.transmute_header::<PrepareHeader>(|_, target| *target = header)
}

/// One sweep at a time: a sweep asked for while a listing or a delete of
/// another runs starts nothing, however often it is asked for.
#[compio::test]
async fn given_a_sweep_in_flight_when_more_sweeps_are_asked_for_should_start_none() {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner(directory.path())).await;
    let store = executor.0.store();
    let sweeper = FlakySweeper::wrap(&owner);
    Box::pin(store_orphans(&owner, store, 0, 1)).await;
    let now = IggyTimestamp::now();
    let ask_often = || async {
        for _ in 0..12 {
            owner.request_sweep_fresh_objects(past_grace(now));
            compio::time::sleep(Duration::from_millis(5)).await;
        }
    };

    pumped(&owner, async {
        let (release, held) = futures::channel::oneshot::channel();
        *sweeper.held_list.borrow_mut() = Some(held);
        owner.request_sweep_fresh_objects(now);
        until(&owner, |_| sweeper.lists.get() == 1).await;
        ask_often().await;
        assert_eq!(sweeper.lists.get(), 1);
        release.send(()).unwrap();
        until(&owner, |owner| owner.fresh_sweeps_settled() == 1).await;

        let (release, held) = futures::channel::oneshot::channel();
        *sweeper.held_delete.borrow_mut() = Some(held);
        owner.request_sweep_fresh_objects(past_grace(now));
        until(&owner, |_| sweeper.deletes.get() == 1).await;
        ask_often().await;
        assert_eq!(sweeper.lists.get(), 2);
        release.send(()).unwrap();
        until(&owner, |_| fresh_objects(store).is_empty()).await;
    })
    .await;

    assert_eq!(owner.fresh_sweeps_settled(), 2);
}
