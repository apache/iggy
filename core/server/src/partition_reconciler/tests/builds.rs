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
use crate::partition_reconciler::{
    BootLoad, allow_history_acknowledgements, committed_target, load_boot_copies,
    partitions_awaiting_load, reconcile_namespace,
};
use consensus::CopyHistory;
use partitions::WakeAt;

const OTHER_CONFIG_KEY: &str = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=";

#[compio::test]
async fn given_a_fenced_copy_when_rebuilding_should_keep_counting_it_until_mounted() {
    let tmp = tempfile::tempdir().expect("data directory");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-a");
    seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let namespace = IggyNamespace::new(0, 0, 0);
    let partitions = shard.plane.partitions();
    partitions.refuse(namespace, 2);
    assert_eq!(partitions_awaiting_load(&ctx), Some(1));
    partitions.untombstone(&namespace);
    assert_eq!(partitions_awaiting_load(&ctx), Some(1));
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    assert_eq!(partitions_awaiting_load(&ctx), Some(0));
}

#[compio::test]
async fn given_a_refused_assigned_copy_when_reporting_rejoin_should_keep_the_slot_blocked() {
    let tmp = tempfile::tempdir().expect("data directory");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-a");
    seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    shard
        .plane
        .partitions()
        .refuse(IggyNamespace::new(0, 0, 0), 2);
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    assert_eq!(shard.metrics().partitions_awaiting_load_value(), 1);
}

#[compio::test]
async fn given_partitions_boot_left_unbuilt_when_passes_load_them_should_count_only_those_still_waiting()
 {
    let tmp = tempfile::tempdir().expect("data directory");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-a");
    seed_topic(
        &mux,
        2,
        0,
        "topic-a",
        vec![assignment(0, 1), assignment(1, 2), assignment(2, 3)],
    );
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    assert_eq!(shard.metrics().partitions_awaiting_load_value(), -1);
    let refused = IggyNamespace::new(0, 0, 9);
    shard.plane.partitions().refuse(refused, 1);
    ctx.mark_unbuilt(
        (0..2)
            .map(|id| (IggyNamespace::new(0, 0, id), u64::try_from(id).unwrap() + 1))
            .chain([(refused, 1)]),
    );

    assert_eq!(shard.metrics().partitions_awaiting_load_value(), 2);
    reconcile_pass(&ctx).await;
    assert_eq!(
        shard.metrics().partitions_awaiting_load_value(),
        3,
        "an unassigned copy does not block rejoin"
    );
    reconcile_pass(&ctx).await;
    assert_eq!(shard.metrics().partitions_awaiting_load_value(), 0);
}

#[compio::test]
async fn given_existing_copies_when_boot_hits_the_disk_limit_should_drain_loads_and_resume_in_order()
 {
    let tmp = TempDir::new().expect("data directory");
    let config = Rc::new(test_config(&tmp));
    let count = DISK_VISITS_PER_PASS + 1;
    let start = || {
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-a");
        seed_topic(
            &mux,
            2,
            0,
            "topic-a",
            (0..u32::try_from(count).unwrap())
                .map(|index| assignment(index, u64::from(index) + 1))
                .collect(),
        );
        make_ctx(build_test_shard(0, &config, mux), Rc::clone(&config))
    };
    {
        let ctx = start();
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        assert_eq!(ctx.shard.plane.partitions().len(), count);
    }

    let ctx = start();
    let partitions = ctx.shard.plane.partitions();
    let names = (0..count)
        .map(|id| IggyNamespace::new(0, 0, id))
        .collect::<Vec<_>>();
    ctx.mark_unbuilt(
        names
            .iter()
            .map(|&ns| (ns, committed_target(&ctx, ns).unwrap().created_revision)),
    );
    assert!(reconcile_once(&ctx).await);
    assert_eq!(partitions.len(), 0, "only the pump installs copies");
    assert!(
        !ctx.shard
            .has_staged_insert_owned(names[DISK_VISITS_PER_PASS])
    );
    ctx.shard.apply_reconcile_ops();
    assert_eq!(
        partitions.namespaces().copied().collect::<Vec<_>>(),
        names[..DISK_VISITS_PER_PASS]
    );
    assert_eq!(partitions.awaiting_load_count(), 1);
    assert!(!reconcile_once(&ctx).await);
    ctx.shard.apply_reconcile_ops();
    assert_eq!(partitions.namespaces().copied().collect::<Vec<_>>(), names);
    assert_eq!(partitions.awaiting_load_count(), 0);
    assert!(ctx.failure_state.borrow().is_empty());
}

async fn recovered_copy(tmp: &TempDir) -> (Rc<ReconcilerCtx>, StorageDates, IggyNamespace) {
    let config = test_config(tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-a");
    seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(shard, Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);
    let directory = ctx.config.get_partition_path(0, 0, 0);
    std::fs::create_dir_all(&directory).expect("existing copy");
    // The metadata recovery discovered this copy after the boot inventory.
    fill_pending(&ctx, FullRoundTrigger::Boot).await;
    let dates = StorageDates::read(&ctx.config.get_system_path())
        .await
        .unwrap();
    (ctx, dates, ns)
}

async fn queue_recovered_copy(tmp: &TempDir) -> (Rc<ReconcilerCtx>, StorageDates, Vec<BootLoad>) {
    let (ctx, dates, ns) = recovered_copy(tmp).await;
    let mut loads = Vec::new();
    let mut counters = PassCounters::default();
    let target = committed_target(&ctx, ns).unwrap();
    assert_eq!(
        Box::pin(reconcile_target(
            &ctx,
            dates,
            ns,
            target,
            &mut counters,
            &mut loads
        ))
        .await,
        Convergence::Pending
    );
    assert_eq!(loads.len(), 1);
    (ctx, dates, loads)
}

#[compio::test]
async fn given_an_unbuilt_copy_when_ids_return_before_the_first_visit_should_discard_unmarked_files()
 {
    let tmp = TempDir::new().unwrap();
    let (ctx, dates, ns) = recovered_copy(&tmp).await;
    let mux = &ctx.shard.plane.metadata().mux_stm;
    seed_delete_topic(mux, 3, 0, 0);
    seed_topic(mux, 4, 0, "replacement", vec![assignment(0, 1)]);
    assert_unmarked_copy_discarded(&ctx, dates, ns).await;
}

async fn incremental_removal(tmp: &TempDir) -> (Rc<ReconcilerCtx>, IggyNamespace) {
    let config = test_config(tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-a");
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(shard, Rc::new(config));
    fold_changes(&ctx).await;
    ctx.finish_round();
    let mux = &ctx.shard.plane.metadata().mux_stm;
    let ns = IggyNamespace::new(0, 0, 0);
    seed_topic(mux, 2, 0, "topic-a", vec![assignment(0, 1)]);
    seed_delete_topic(mux, 3, 0, 0);
    (ctx, ns)
}

#[compio::test]
async fn given_a_create_and_delete_in_one_batch_when_reconciling_should_remove_unmarked_files() {
    let tmp = TempDir::new().unwrap();
    let (ctx, ns) = incremental_removal(&tmp).await;
    let directory = ctx.config.get_partition_path(0, 0, 0);
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::write(Path::new(&directory).join("log"), b"deleted messages").unwrap();
    reconcile_pass(&ctx).await;
    assert!(!Path::new(&directory).exists());
    assert!(!ctx.shard.plane.partitions().is_tombstoned(&ns));
    assert!(!ctx.unbuilt_owned.borrow().contains_key(&ns));
}

#[compio::test]
async fn given_a_removed_copy_when_no_directory_exists_should_converge_without_a_tombstone() {
    let tmp = TempDir::new().unwrap();
    let (ctx, ns) = incremental_removal(&tmp).await;
    reconcile_once(&ctx).await;
    assert!(!ctx.pending.borrow().contains(&ns));
    assert!(!ctx.shard.plane.partitions().is_tombstoned(&ns));
    assert!(!ctx.unbuilt_owned.borrow().contains_key(&ns));
}

#[compio::test]
async fn given_incremental_changes_when_ids_return_before_the_first_visit_should_discard_unmarked_files()
 {
    let tmp = TempDir::new().unwrap();
    let (ctx, ns) = incremental_removal(&tmp).await;
    std::fs::create_dir_all(ctx.config.get_partition_path(0, 0, 0)).unwrap();
    let mux = &ctx.shard.plane.metadata().mux_stm;
    seed_topic(mux, 4, 0, "replacement", vec![assignment(0, 1)]);
    assert!(fold_changes(&ctx).await);
    assert!(ctx.full_round.get().is_none());
    let dates = StorageDates::read(&ctx.config.get_system_path())
        .await
        .unwrap();
    assert_unmarked_copy_discarded(&ctx, dates, ns).await;
}

async fn assert_unmarked_copy_discarded(
    ctx: &ReconcilerCtx,
    dates: StorageDates,
    ns: IggyNamespace,
) {
    let mut loads = Vec::new();
    let mut counters = PassCounters::default();
    assert_eq!(
        Box::pin(reconcile_namespace(
            ctx,
            dates,
            ns,
            &mut counters,
            &mut loads
        ))
        .await,
        Convergence::Pending
    );
    assert!(loads.is_empty());
    assert!(!Path::new(&ctx.config.get_partition_path(0, 0, 0)).exists());
}

#[compio::test]
async fn given_a_failed_first_lookup_when_ids_return_should_not_adopt_unmarked_files() {
    let tmp = TempDir::new().unwrap();
    let (ctx, dates, ns) = recovered_copy(&tmp).await;
    let directory = ctx.config.get_partition_path(0, 0, 0);
    let parent = Path::new(&directory).parent().unwrap();
    let saved = tmp.path().join("saved");
    std::fs::rename(parent, &saved).unwrap();
    std::fs::write(parent, []).unwrap();
    let mut loads = Vec::new();
    let mut counters = PassCounters::default();
    let revision = committed_target(&ctx, ns).unwrap().created_revision;
    assert_eq!(
        Box::pin(reconcile_namespace(
            &ctx,
            dates,
            ns,
            &mut counters,
            &mut loads
        ))
        .await,
        Convergence::Pending
    );
    assert!(loads.is_empty());
    assert_eq!(ctx.unbuilt_owned.borrow().get(&ns), Some(&revision));

    let mux = &ctx.shard.plane.metadata().mux_stm;
    seed_delete_topic(mux, 3, 0, 0);
    seed_topic(mux, 4, 0, "replacement", vec![assignment(0, 1)]);
    std::fs::remove_file(parent).unwrap();
    std::fs::rename(saved, parent).unwrap();
    ctx.record_success(ns, FailureCause::Add);
    assert_eq!(
        Box::pin(reconcile_namespace(
            &ctx,
            dates,
            ns,
            &mut counters,
            &mut loads
        ))
        .await,
        Convergence::Pending
    );
    assert!(loads.is_empty());
    assert!(!Path::new(&directory).exists());
}

#[compio::test]
async fn given_a_queued_boot_load_when_the_stream_is_deleted_should_skip_the_copy_and_remove_its_files()
 {
    let tmp = TempDir::new().unwrap();
    let (ctx, dates, loads) = queue_recovered_copy(&tmp).await;
    let ns = loads[0].ns;
    let mut counters = PassCounters::default();
    seed_delete_stream(&ctx.shard.plane.metadata().mux_stm, 3, 0);
    Box::pin(load_boot_copies(&ctx, dates, loads, &mut counters)).await;
    assert_eq!(counters.deferred, 1);
    assert!(!ctx.shard.has_staged_insert_owned(ns));
    assert!(ctx.pending.borrow().contains(&ns));
    reconcile_pass(&ctx).await;
    assert!(!Path::new(&ctx.config.get_partition_path(0, 0, 0)).exists());
}

#[compio::test]
async fn given_a_queued_boot_load_when_ids_are_reused_should_remove_only_unmarked_files() {
    for marked in [false, true] {
        let tmp = TempDir::new().unwrap();
        let (ctx, dates, loads) = queue_recovered_copy(&tmp).await;
        let ns = loads[0].ns;
        let mux = &ctx.shard.plane.metadata().mux_stm;
        seed_delete_topic(mux, 3, 0, 0);
        seed_topic(mux, 4, 0, "replacement", vec![assignment(0, 1)]);
        let revision = committed_target(&ctx, ns).unwrap().created_revision;
        assert_ne!(revision, loads[0].checked.metadata.created_revision);
        let directory = ctx.config.get_partition_path(0, 0, 0);
        if marked {
            partitions::write_created_revision(&directory, revision)
                .await
                .unwrap();
        }
        let mut counters = PassCounters::default();
        Box::pin(load_boot_copies(&ctx, dates, loads, &mut counters)).await;
        assert_eq!(counters.deferred, 1);
        assert!(!ctx.shard.has_staged_insert_owned(ns));
        assert!(ctx.pending.borrow().contains(&ns));
        assert_eq!(Path::new(&directory).exists(), marked);
        assert_eq!(ctx.shard.plane.partitions().is_tombstoned(&ns), !marked);
    }
}

#[compio::test]
async fn given_a_removed_boot_load_when_ids_return_next_pass_should_not_adopt_unmarked_files() {
    for marked in [false, true] {
        let tmp = TempDir::new().unwrap();
        let (ctx, dates, loads) = queue_recovered_copy(&tmp).await;
        let ns = loads[0].ns;
        let mux = &ctx.shard.plane.metadata().mux_stm;
        seed_delete_topic(mux, 3, 0, 0);
        let mut counters = PassCounters::default();
        Box::pin(load_boot_copies(&ctx, dates, loads, &mut counters)).await;
        assert_eq!(counters.deferred, 1);
        assert!(ctx.pending.borrow().contains(&ns));
        seed_topic(mux, 4, 0, "replacement", vec![assignment(0, 1)]);
        let directory = ctx.config.get_partition_path(0, 0, 0);
        if marked {
            let revision = committed_target(&ctx, ns).unwrap().created_revision;
            partitions::write_created_revision(&directory, revision)
                .await
                .unwrap();
        }
        let mut next = Vec::new();
        assert_eq!(
            Box::pin(reconcile_namespace(
                &ctx,
                dates,
                ns,
                &mut counters,
                &mut next
            ))
            .await,
            Convergence::Pending
        );
        assert_eq!(Path::new(&directory).exists(), marked);
        assert_eq!(ctx.shard.plane.partitions().is_tombstoned(&ns), !marked);
        assert_eq!(next.len(), usize::from(marked));
    }
}

#[compio::test]
async fn given_reused_ids_when_the_marker_read_fails_should_keep_the_queued_revision() {
    let tmp = TempDir::new().unwrap();
    let (ctx, dates, loads) = queue_recovered_copy(&tmp).await;
    let ns = loads[0].ns;
    let revision = loads[0].checked.metadata.created_revision;
    let mux = &ctx.shard.plane.metadata().mux_stm;
    seed_delete_topic(mux, 3, 0, 0);
    let mut counters = PassCounters::default();
    Box::pin(load_boot_copies(&ctx, dates, loads, &mut counters)).await;
    seed_topic(mux, 4, 0, "replacement", vec![assignment(0, 1)]);
    let directory = ctx.config.get_partition_path(0, 0, 0);
    let marker = Path::new(&directory).join(partitions::CREATED_REVISION_FILE);
    std::fs::write(&marker, []).unwrap();
    let mut next = Vec::new();
    assert_eq!(
        Box::pin(reconcile_namespace(
            &ctx,
            dates,
            ns,
            &mut counters,
            &mut next
        ))
        .await,
        Convergence::Pending
    );
    assert!(next.is_empty());
    assert_eq!(ctx.unbuilt_owned.borrow()[&ns], revision);
    assert!(marker.exists());

    std::fs::remove_file(marker).unwrap();
    ctx.record_success(ns, FailureCause::Add);
    assert_eq!(
        Box::pin(reconcile_namespace(
            &ctx,
            dates,
            ns,
            &mut counters,
            &mut next
        ))
        .await,
        Convergence::Pending
    );
    assert!(next.is_empty());
    assert!(!Path::new(&directory).exists());
}

#[compio::test]
async fn given_a_sleeping_copy_when_checking_its_history_should_wake_only_to_record_it() {
    let tmp = TempDir::new().expect("data directory");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-a");
    seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;

    let partitions = shard.plane.partitions();
    let ns = IggyNamespace::new(0, 0, 0);
    let copy = partitions.remove(&ns).expect("mounted copy");
    copy.consensus().set_copy_history(CopyHistory::Unbuilt);
    let slot = partitions.insert(ns, copy);
    let deadline = WakeAt {
        tick: 100,
        micros: u64::MAX,
    };
    partitions.settle(&ns, Some(deadline));

    ctx.record_failure(ns, FailureCause::HistoryMark, Instant::now());
    allow_history_acknowledgements(&ctx).await;
    assert_eq!(partitions.unsettled_history(), [ns]);
    assert!(partitions.sleeper(*slot, 0).is_some());

    ctx.record_success(ns, FailureCause::HistoryMark);
    allow_history_acknowledgements(&ctx).await;
    assert!(partitions.sleeper(*slot, 0).is_none());
    assert!(
        partitions
            .peek_by_ns(&ns)
            .unwrap()
            .consensus()
            .holds_history_record()
    );
    allow_history_acknowledgements(&ctx).await;
    assert_eq!(partitions.unsettled_history().len(), 0);
}

#[compio::test]
async fn given_a_history_mark_that_cannot_be_cleared_when_retried_at_once_should_wait_for_its_backoff()
 {
    let tmp = tempfile::tempdir().expect("data directory");
    let config = test_config(&tmp);
    let shard = build_test_shard(0, &config, TestMux::default());
    let ctx = make_ctx(shard, Rc::new(config));
    let namespace = IggyNamespace::new(1, 1, 0);
    let now = Instant::now();

    assert!(
        !ctx.clear_history_mark(namespace, now).await,
        "the mark's directory is missing, so its removal cannot be synced"
    );
    std::fs::create_dir_all(
        Path::new(&ctx.config.get_system_path())
            .join("partition-initialization")
            .join(namespace.inner().to_string()),
    )
    .expect("repair the mark's directory");
    assert!(
        !ctx.clear_history_mark(namespace, now).await,
        "a retry inside the backoff does not touch the disk"
    );
    assert!(
        ctx.clear_history_mark(namespace, now + Duration::from_secs(3600))
            .await
    );
}

#[test]
fn given_a_marked_copy_in_a_view_when_it_still_waits_for_its_transfer_should_keep_its_mark() {
    assert!(!partitions::gains_history_record(false, true, true));
    assert!(partitions::gains_history_record(false, true, false));
    assert!(!partitions::gains_history_record(false, false, false));
    assert!(!partitions::gains_history_record(true, true, false));
}

/// Sanity test that ensures the `()` channel can coalesce wakes
/// without blocking the producer when the consumer hasn't drained
/// yet. Production behaviour relies on this: the metadata commit
/// notifier runs on the metadata commit path and cannot await.
#[test]
fn wake_channel_coalesces_drops_when_full() {
    let (tx, rx) = shard::channel::<()>(1);
    assert!(tx.try_send(()).is_ok());
    assert!(
        tx.try_send(()).is_err(),
        "second send must fail; capacity 1 enforces coalescing"
    );
    assert!(rx.try_recv().is_ok());
    assert!(rx.try_recv().is_err());
}

fn served_encrypted(shard: &TestShard, ns: IggyNamespace) -> Option<bool> {
    shard
        .plane
        .partitions()
        .with_partition(&ns, |partition| partition.encryptor().is_some())
}

/// Single-shard scenario: every committed partition is owned locally.
/// After one reconcile pass every namespace must be materialised in
/// `partitions` and addressable through `shards_table`. Disk
/// hierarchy is created under the tempdir's system path; idempotent
/// retries are exercised by a second pass.
#[compio::test]
async fn reconcile_materialises_owned_partitions_single_shard() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-a");
    seed_topic(
        &mux,
        2,
        0,
        "topic-a",
        vec![assignment(0, 1), assignment(1, 2), assignment(2, 3)],
    );

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

    reconcile_pass(&ctx).await;

    let partitions = shard.plane.partitions();
    let shards_table = shard.shards_table();
    for partition_id in 0..3 {
        let ns = IggyNamespace::new(0, 0, partition_id);
        assert!(
            partitions.contains(&ns),
            "namespace {ns:?} must be materialised on its owning shard"
        );
        assert_eq!(
            shards_table.shard_for(ns),
            Some(0),
            "shards_table must point at the owning shard"
        );
    }
    assert_eq!(partitions.len(), 3, "exactly three partitions materialised");

    // Idempotency: a second pass with no new commits must not double-
    // insert or re-create disk hierarchy.
    reconcile_pass(&ctx).await;
    assert_eq!(
        partitions.len(),
        3,
        "second pass over an unchanged target must be a no-op"
    );
}

/// The enable is a topic update, which no partition takes part in, so the
/// reconciler is what tells each replica's partitions to start their
/// chain files.
#[compio::test]
async fn given_a_live_partition_when_its_topic_enables_tiered_storage_should_ask_it_to_start_its_chain()
 {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-a");
    seed_topic(
        &mux,
        2,
        0,
        "topic-a",
        vec![assignment(0, 1), assignment(1, 2)],
    );
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    let partitions = shard.plane.partitions();
    let pending = || partitions.with_partition(&ns, IggyPartition::pending_tiering);
    assert_eq!(pending(), Some(None), "the topic is not tiered yet");

    let enable = UpdateTopicResolvedRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        name: None,
        explicit_options: resource_options_to_wire(
            &ResourceOptions::from([(
                HeaderKey::from(OptionKey::TieredStorage),
                OptionValue::explicit(HeaderValue::from(true)),
            )]),
            OptionsProvenance::All,
        )
        .expect("options fit the wire"),
        derived_options: WireOptions::empty(),
    };
    shard
        .plane
        .metadata()
        .mux_stm
        .update(build_prepare(3, Operation::UpdateTopicResolved, &enable))
        .expect("UpdateTopic apply succeeds");
    reconcile_once(&ctx).await;
    assert_eq!(pending(), Some(None), "only the pump may start tiering");
    let replaced = IggyNamespace::new(0, 0, 1);
    let replacement = partitions
        .get_mut_by_ns(&replaced)
        .expect("second partition is live");
    replacement.set_created_revision(replacement.created_revision() + 1);
    shard.apply_reconcile_ops();

    assert_eq!(
        partitions.with_partition(&replaced, IggyPartition::pending_tiering),
        Some(None),
        "a refresh staged for the previous incarnation must be discarded"
    );
    assert!(
        !shard.reconcile_needed_contains(ns),
        "a refresh must not stage another pass"
    );
    let created_revision = partitions
        .with_partition(&ns, IggyPartition::created_revision)
        .expect("the partition is live");
    assert_eq!(
        pending(),
        Some(Some(partitions::object_prefix(ns, created_revision)))
    );
}

/// A partition built on a topic that is tiered already starts its chain
/// file with its directory, without waiting for a later pass.
#[compio::test]
async fn given_a_tiered_topic_when_its_partition_is_built_should_ask_it_to_start_its_chain() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-a");
    let request = CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            partitions_count: 1,
            name: WireName::new("topic-a").expect("test topic name fits WireName"),
            options: resource_options_to_wire(
                &ResourceOptions::from([(
                    HeaderKey::from(OptionKey::TieredStorage),
                    OptionValue::explicit(HeaderValue::from(true)),
                )]),
                OptionsProvenance::All,
            )
            .expect("options fit the wire"),
        },
        derived_options: WireOptions::empty(),
        partitions: vec![assignment(0, 1)],
        initial_segments_count: 1,
    };
    mux.update(build_prepare(
        2,
        Operation::CreateTopicWithAssignments,
        &request,
    ))
    .expect("CreateTopicWithAssignments apply succeeds");
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);

    reconcile_pass(&ctx).await;

    let partitions = shard.plane.partitions();
    let created_revision = partitions
        .with_partition(&ns, IggyPartition::created_revision)
        .expect("the partition is built");
    assert_eq!(
        partitions.with_partition(&ns, IggyPartition::pending_tiering),
        Some(Some(partitions::object_prefix(ns, created_revision)))
    );
}

#[compio::test]
async fn given_topic_with_unknown_critical_option_when_reconciling_should_not_build_its_partition()
{
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-a");
    let unreadable = ResourceOptions::from([
        (
            HeaderKey::from(OptionKey::CriticalKeys),
            OptionValue::explicit(HeaderValue::try_from("a_future_key").expect("marker fits")),
        ),
        (
            HeaderKey::try_from("a_future_key").expect("key fits"),
            OptionValue::explicit(HeaderValue::from(7u64)),
        ),
    ]);
    let request = CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            partitions_count: 1,
            name: WireName::new("topic-a").expect("test topic name fits WireName"),
            options: WireOptions::empty(),
        },
        derived_options: resource_options_to_wire(&unreadable, OptionsProvenance::All)
            .expect("options encode"),
        partitions: vec![assignment(0, 1)],
        initial_segments_count: 1,
    };
    mux.update(build_prepare(
        2,
        Operation::CreateTopicWithAssignments,
        &request,
    ))
    .expect("CreateTopicWithAssignments apply succeeds");
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

    reconcile_pass(&ctx).await;

    assert!(
        !shard
            .plane
            .partitions()
            .contains(&IggyNamespace::new(0, 0, 0)),
        "a topic this build cannot read must not be served"
    );
}

#[compio::test]
async fn given_stream_key_that_does_not_open_when_reconciling_should_not_build_its_partition() {
    let stream_context = key_context(CONFIG_KEY);
    let ns = IggyNamespace::new(0, 0, 0);
    for (node_context, opens) in [
        (Arc::clone(&stream_context), true),
        (key_context(OTHER_CONFIG_KEY), false),
    ] {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let partition_dir = config.get_partition_path(0, 0, 0);
        let mux = TestMux::default();
        seed_encrypted_stream(&mux, 1, "stream-a", &wrap_stream_key(&stream_context, 1));
        seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);
        let shard = build_test_shard_with_keys(0, &config, mux, node_context);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

        reconcile_pass(&ctx).await;

        assert_eq!(
            served_encrypted(&shard, ns),
            opens.then_some(true),
            "a partition is served only under its own stream's key"
        );
        assert_eq!(
            ctx.failure_state
                .borrow()
                .contains_key(&(ns, FailureCause::Add)),
            !opens
        );
        assert_eq!(Path::new(&partition_dir).exists(), opens);
    }
}

#[compio::test]
async fn given_only_backed_off_add_when_reconciling_should_skip_until_retry_is_due() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let stream_context = key_context(CONFIG_KEY);
    let node_context = key_context(OTHER_CONFIG_KEY);
    let mux = TestMux::default();
    seed_encrypted_stream(&mux, 1, "stream-a", &wrap_stream_key(&stream_context, 1));
    seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);
    let shard = build_test_shard_with_keys(0, &config, mux, node_context);
    let ctx = make_ctx(shard, Rc::new(config));
    let attempts = || {
        ctx.failure_state
            .borrow()
            .values()
            .map(|record| record.attempts)
            .sum::<u32>()
    };

    Box::pin(reconcile_once(&ctx)).await;
    assert_eq!(attempts(), 1, "the stream key does not open here");
    Box::pin(reconcile_once(&ctx)).await;
    assert_eq!(attempts(), 1, "a backed-off build must wait for its retry");

    for record in ctx.failure_state.borrow_mut().values_mut() {
        record.next_retry_at = Instant::now();
    }
    Box::pin(reconcile_once(&ctx)).await;
    assert_eq!(attempts(), 2, "a due retry must build again");
}

#[compio::test]
async fn given_unbuilt_encrypted_partition_when_its_stream_is_deleted_should_remove_its_files() {
    for boot_deferred in [false, true] {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let partition_dir = config.get_partition_path(0, 0, 0);
        let stream_context = key_context(CONFIG_KEY);
        let mux = TestMux::default();
        seed_encrypted_stream(&mux, 1, "stream-a", &wrap_stream_key(&stream_context, 1));
        seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);
        let shard = build_test_shard_with_keys(0, &config, mux, key_context(OTHER_CONFIG_KEY));
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);
        std::fs::create_dir_all(&partition_dir).expect("prior partition files");
        if boot_deferred {
            ctx.mark_unbuilt([(ns, 1)]);
        } else {
            reconcile_pass(&ctx).await;
            assert!(
                ctx.failure_state
                    .borrow()
                    .contains_key(&(ns, FailureCause::Add))
            );
        }

        seed_delete_stream(&shard.plane.metadata().mux_stm, 3, 0);
        reconcile_pass(&ctx).await;

        assert!(
            !Path::new(&partition_dir).exists(),
            "boot deferred {boot_deferred}: a deleted partition that never built keeps no files"
        );
        assert!(!shard.plane.partitions().is_tombstoned(&ns));
    }
}

#[compio::test]
async fn given_rewrap_committed_after_a_failed_build_when_reconciling_should_build_under_the_new_wrap()
 {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let old_context = key_context(CONFIG_KEY);
    let new_context = key_context(OTHER_CONFIG_KEY);
    let stored = wrap_stream_key(&old_context, 1);
    let mux = TestMux::default();
    seed_encrypted_stream(&mux, 1, "stream-a", &stored);
    seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);
    let shard = build_test_shard_with_keys(0, &config, mux, Arc::clone(&new_context));
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);

    reconcile_pass(&ctx).await;
    assert_eq!(served_encrypted(&shard, ns), None);

    let mux = &shard.plane.metadata().mux_stm;
    let created_op = mux
        .streams()
        .read(|inner| inner.items.get(0).map(|stream| stream.created_op))
        .expect("stream exists");
    let rewrap = RewrapStreamKeysRequest {
        entries: vec![RewrapStreamKeyEntry {
            stream_id: 0,
            created_op,
            key_fingerprint: stored
                .key_fingerprint_bytes()
                .try_into()
                .expect("8-byte fingerprint"),
            wrap_set: Bytes::copy_from_slice(wrap_stream_key(&new_context, 1).as_ref()),
        }],
    };
    mux.update(build_prepare(3, Operation::RewrapStreamKeys, &rewrap))
        .expect("RewrapStreamKeys apply succeeds");
    for record in ctx.failure_state.borrow_mut().values_mut() {
        record.next_retry_at = Instant::now();
    }
    reconcile_pass(&ctx).await;

    assert_eq!(served_encrypted(&shard, ns), Some(true));
}

#[compio::test]
async fn given_deleted_encrypted_stream_when_reconciling_should_forget_its_key() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let context = key_context(CONFIG_KEY);
    let mux = TestMux::default();
    seed_encrypted_stream(&mux, 1, "stream-a", &wrap_stream_key(&context, 1));
    seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);
    let shard = build_test_shard_with_keys(0, &config, mux, context);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

    reconcile_pass(&ctx).await;
    assert!(shard.plane.partitions().has_stream_keys());

    seed_delete_stream(&shard.plane.metadata().mux_stm, 3, 0);
    reconcile_pass(&ctx).await;

    assert!(!shard.plane.partitions().has_stream_keys());
}

/// A stream with no topic records no partition change when it is deleted,
/// so the delete of its last topic must already drop its key.
#[compio::test]
async fn given_stream_deleted_after_its_last_topic_when_reconciling_should_forget_its_key() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let context = key_context(CONFIG_KEY);
    let mux = TestMux::default();
    seed_encrypted_stream(&mux, 1, "stream-a", &wrap_stream_key(&context, 1));
    seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);
    let shard = build_test_shard_with_keys(0, &config, mux, context);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    assert!(shard.plane.partitions().has_stream_keys());

    let mux = &shard.plane.metadata().mux_stm;
    seed_delete_topic(mux, 3, 0, 0);
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    seed_delete_stream(mux, 4, 0);
    reconcile_pass(&ctx).await;

    assert!(!shard.plane.partitions().has_stream_keys());
}

/// A delete and a recreate of the same ids can commit while a pass runs,
/// so the pass holds an older epoch than the committed partition. The
/// directory of the committed incarnation must survive that deferral,
/// while an unmarked one, which the next pass would adopt, must go.
#[compio::test]
async fn mid_pass_recreate_tears_down_only_an_unmarked_directory() {
    for marked in [true, false] {
        let tmp = TempDir::new().expect("tempdir for system path");
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-a");
        seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);
        let shard = build_test_shard(0, &config, mux);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let ns = IggyNamespace::new(0, 0, 0);
        let partition = fetch_partition_build_inputs(&ctx, ns)
            .expect("committed namespace resolves")
            .metadata;
        let snapshot_epoch = partition
            .created_revision
            .checked_sub(1)
            .expect("the topic create follows the stream create");
        let directory =
            ctx.config
                .get_partition_path(ns.stream_id(), ns.topic_id(), ns.partition_id());
        std::fs::create_dir_all(&directory).unwrap();
        if marked {
            partitions::write_created_revision(&directory, partition.created_revision)
                .await
                .unwrap();
        }

        let target = CommittedTarget {
            created_revision: snapshot_epoch,
            delete_watermark: None,
        };
        let dates = StorageDates::read(&ctx.config.get_system_path())
            .await
            .unwrap();
        let convergence = Box::pin(reconcile_target(
            &ctx,
            dates,
            ns,
            target,
            &mut PassCounters::default(),
            &mut Vec::new(),
        ))
        .await;

        assert_eq!(convergence, Convergence::Pending, "marked: {marked}");
        assert_eq!(
            std::path::Path::new(&directory).exists(),
            marked,
            "marked: {marked}"
        );
        assert_eq!(
            shard.plane.partitions().is_tombstoned(&ns),
            !marked,
            "marked: {marked}"
        );
    }
}

/// A pass captures its targets once and then awaits disk work per
/// namespace, so a delete committed mid-pass leaves a stale target behind.
/// Resolving stats for it would get-or-CREATE the registry entry the delete
/// just evicted, and the apply on the second left-right buffer would then
/// zero and drop a live partition's counters.
#[compio::test]
async fn stats_are_refused_for_a_partition_the_committed_topic_no_longer_lists() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-a");
    seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

    let listed = IggyNamespace::new(0, 0, 0);
    assert!(
        fetch_partition_build_inputs(&ctx, listed).is_some(),
        "a partition the topic lists must still resolve"
    );

    let unlisted = IggyNamespace::new(0, 0, 7);
    assert!(
        fetch_partition_build_inputs(&ctx, unlisted).is_none(),
        "a partition the committed topic does not list must not resolve"
    );
    assert!(
        registry(&ctx).partition_get(0, 0, 7).is_none(),
        "and the refusal must not have created its entry on the way"
    );
}

/// The metadata apply rolls a deleted partition out of its parents at
/// commit, but the partition stays mounted until the reconciler tears it
/// down, and appends in that window land in parents with no entry left to
/// account for them. The `ConfirmRemove` arm is where that residue gets
/// settled: it drops the partition value, so it is the last moment a
/// suspended handler can still increment through its cached handle.
///
/// Named for the drop point because that is what it holds: the apply had
/// already evicted the entry here, so [`settle_partition_stats`] finds
/// nothing and the rollback comes from the mounted partition's own handle
/// in `shard`'s pump. The eviction is guarded by the sibling test below.
#[compio::test]
async fn confirm_remove_rolls_back_what_the_metadata_delete_could_not_reach() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-a");
    seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);

    Box::pin(reconcile_once(&ctx)).await;
    ctx.shard.apply_reconcile_ops();
    let stats = fetch_partition_build_inputs(&ctx, ns)
        .expect("materialised namespace has stats")
        .stats;
    stats.increment_size_bytes(512);

    seed_delete_topic(&ctx.shard.plane.metadata().mux_stm, 3, 0, 0);
    // The apply evicted the entry and rolled back what it could see. This
    // is the append that beat the teardown, through the handle the mounted
    // partition still holds.
    stats.increment_size_bytes(100);
    assert_eq!(stream_size(&ctx), 100);

    Box::pin(reconcile_once(&ctx)).await;
    ctx.shard.apply_reconcile_ops();

    assert_eq!(
        stream_size(&ctx),
        0,
        "the drop point must roll back what landed after the commit that acked the delete"
    );
}

/// [`settle_partition_stats`], the half the test above cannot reach: there
/// the metadata apply had already dropped the entry, so the rollback came
/// from the mounted partition's own handle at the drop point. A stale
/// incarnation left by a slab-key reuse still holds an entry the apply
/// never named, and it has to go, or the rebuild's get-or-create inherits
/// the dead incarnation's counters.
#[compio::test]
async fn teardown_evicts_a_registry_entry_the_metadata_delete_never_named() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-a");
    seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);

    Box::pin(reconcile_once(&ctx)).await;
    ctx.shard.apply_reconcile_ops();
    let inputs = fetch_partition_build_inputs(&ctx, ns).expect("materialised namespace has stats");
    let (stats, partition) = (inputs.stats, inputs.metadata);
    let topic_stats = stats.parent();

    seed_delete_topic(&ctx.shard.plane.metadata().mux_stm, 3, 0, 0);
    assert!(
        registry(&ctx).partition_get(0, 0, 0).is_none(),
        "the apply evicts the entry it named, which is what leaves this test something else \
         to prove"
    );
    // The entry a stale incarnation carries into the teardown, counting
    // into parents that outlive it. Minted here rather than left behind by
    // a slab-key reuse, which no in-crate fixture can stage.
    registry(&ctx)
        .partition(0, 0, &partition, topic_stats)
        .increment_size_bytes(100);
    assert_eq!(stream_size(&ctx), 100);

    Box::pin(reconcile_once(&ctx)).await;
    ctx.shard.apply_reconcile_ops();

    assert!(
        registry(&ctx).partition_get(0, 0, 0).is_none(),
        "an entry surviving teardown hands the rebuild the dead incarnation's counters"
    );
    assert_eq!(
        stream_size(&ctx),
        0,
        "and evicting without the rollback strands its bytes in the stream total"
    );
}

fn stream_size(ctx: &ReconcilerCtx) -> u64 {
    ctx.shard.plane.metadata().mux_stm.streams().read(|inner| {
        inner
            .items
            .get(0)
            .map_or(0, |stream| stream.stats.size_bytes_inconsistent())
    })
}

/// The cross-pass guard: a pass must not rebuild a namespace an earlier pass
/// already built and left queued. Rebuilding is not merely wasted work --
/// the second build shares the namespace's `PartitionStats` with the queued
/// sibling and re-opens segment 0 truncating -- so a pass has to recognise
/// the staged op, not just `partitions.contains`.
#[compio::test]
async fn second_pass_does_not_rebuild_a_namespace_already_staged() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-a");
    seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);

    Box::pin(reconcile_once(&ctx)).await;
    assert!(
        ctx.shard.has_staged_insert_owned(ns),
        "the first pass must leave an unapplied InsertOwned to guard against"
    );

    // Second pass while that op is still queued: `partitions.contains(ns)`
    // is false, so only the staged-op guard can stop the rebuild.
    Box::pin(reconcile_once(&ctx)).await;

    ctx.shard.apply_reconcile_ops();
    assert_eq!(
        shard.plane.partitions().len(),
        1,
        "the namespace must materialise exactly once"
    );

    // Counting builds, not partitions: the pump discards the redundant
    // `InsertOwned` either way, so `len` cannot tell one build from two.
    // `ensure_initial_segment` plants exactly one segment per build and
    // folds it into the namespace's shared stats, so this counter is the
    // observable that separates them.
    let stats = fetch_partition_build_inputs(&ctx, ns)
        .expect("materialised namespace has stats")
        .stats;
    assert_eq!(
        stats.segments_count_inconsistent(),
        1,
        "a second build ran: its initial segment was folded into the \
         namespace's shared stats on top of the live incarnation's"
    );
}

/// The stats registry keys on the namespace, not the incarnation, so
/// `current_offset` moves on adoption only: the pump seeds it from the
/// incarnation it inserts, and a build that never becomes addressable
/// leaves it alone. Seeding from the build instead zeroed it under the live
/// incarnation, after which the partition plane's admission check read an
/// empty offset space and answered every `store_consumer_offset` above 0
/// with `InvalidOffset` (error 4100) until the next send re-seeded it.
///
/// Both incarnations are built and staged by hand: the adopted one so its
/// counter is non-zero BEFORE insertion (a reconciler build always adopts
/// at 0, where the publish is indistinguishable from a no-op), and the
/// redundant one because `has_staged_insert_owned` now stops a pass from
/// producing it.
#[compio::test]
async fn discarded_build_leaves_live_partition_offset_intact() {
    const COMMITTED_OFFSET: u64 = 3;
    const LIVE_EPOCH: u64 = 1;

    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-a");
    seed_topic(&mux, 2, 0, "topic-a", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config.clone()));
    let ns = IggyNamespace::new(0, 0, 0);

    let stats = fetch_partition_build_inputs(&ctx, ns)
        .expect("committed namespace has stats")
        .stats;
    let live = build_partition_fresh(
        &config,
        StorageDates::read(&config.get_system_path())
            .await
            .expect("storage dates"),
        ctx.shard.plane.partitions().config(),
        FreshPartition {
            namespace: ns,
            stats: Arc::clone(&stats),
            created_revision: LIVE_EPOCH,
            created_op: 0,
            created_at_us: 0,
            runtime_options: iggy_common::TopicRuntimeOptions::default().into(),
            cluster_id: CLUSTER_ID,
            self_replica_id: 0,
        },
        consensus::ReplicaSet::all(1),
        created_view(&ctx, ns),
        Rc::clone(&ctx.shard.bus),
    )
    .await
    .expect("live build succeeds");
    // What a recovery leaves behind: an incarnation whose own counter is
    // ahead of the zeroed shared stats until adoption publishes it.
    live.offset.store(COMMITTED_OFFSET, Ordering::Release);
    ctx.shard.enqueue_reconcile_op(ReconcileOp::InsertOwned {
        namespace: ns,
        partition: Box::new(live),
        epoch: LIVE_EPOCH,
    });
    ctx.shard.apply_reconcile_ops();

    assert_eq!(
        stats.current_offset(),
        COMMITTED_OFFSET,
        "adoption must publish the incarnation's offset into the shared stats"
    );

    let redundant = build_partition_fresh(
        &config,
        StorageDates::read(&config.get_system_path())
            .await
            .expect("storage dates"),
        ctx.shard.plane.partitions().config(),
        FreshPartition {
            namespace: ns,
            stats: Arc::clone(&stats),
            created_revision: LIVE_EPOCH + 1,
            created_op: 0,
            created_at_us: 0,
            runtime_options: iggy_common::TopicRuntimeOptions::default().into(),
            cluster_id: CLUSTER_ID,
            self_replica_id: 0,
        },
        consensus::ReplicaSet::all(1),
        created_view(&ctx, ns),
        Rc::clone(&ctx.shard.bus),
    )
    .await;
    assert!(
        redundant.is_err(),
        "the live WAL must retain its exclusive writer"
    );

    assert_eq!(
        shard.plane.partitions().len(),
        1,
        "the redundant build must be discarded, not adopted: a second insert \
         overwrites the ns -> idx entry and orphans the first partition, \
         leaking its VSR group and segment writers"
    );
    // The epoch, not `shard_for`: on a single shard an adopt would write
    // `ShardId::new(0)` too, but it would stamp the redundant op's epoch.
    assert_eq!(
        shard.shards_table().epoch_for(ns),
        Some(LIVE_EPOCH),
        "the discarded op must not rewrite the routing row"
    );
    assert_eq!(
        stats.current_offset(),
        COMMITTED_OFFSET,
        "a discarded build must not reset the live incarnation's current_offset"
    );
}

#[compio::test]
async fn reconcile_only_materialises_namespaces_owned_by_self() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let total_shards: u16 = 4;
    let placement = PartitionShards::new(total_shards, false);
    let partition_count: u32 = 16;
    let shard_id = 1;

    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-shard-aware");
    let assignments: Vec<CreatedPartitionAssignment> = (0..partition_count)
        .map(|partition_id| assignment(partition_id, u64::from(partition_id) + 10))
        .collect();
    seed_topic(&mux, 2, 0, "topic-shard-aware", assignments);

    let shard = build_test_shard_in_mesh(shard_id, &config, mux, total_shards);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

    reconcile_pass(&ctx).await;

    let partitions = shard.plane.partitions();
    let shards_table = shard.shards_table();
    let mut owned = 0usize;
    let mut routed_only = 0usize;
    for partition_id in 0..partition_count {
        let ns = IggyNamespace::new(0, 0, partition_id as usize);
        let expected_owner = placement.shard_for(&ns);
        if expected_owner == shard_id {
            assert!(
                partitions.contains(&ns),
                "namespace {ns:?} owned by self must be materialised"
            );
            owned += 1;
        } else {
            assert!(
                !partitions.contains(&ns),
                "namespace {ns:?} owned by shard {expected_owner} \
                 must NOT be materialised on shard {shard_id}"
            );
            routed_only += 1;
        }
        assert_eq!(
            shards_table.shard_for(ns),
            Some(expected_owner),
            "shards_table must always resolve the owning shard"
        );
    }
    assert_eq!(
        partitions.len(),
        owned,
        "IggyPartitions size must match the count of self-owned namespaces"
    );
    assert_eq!(owned, 4);
    assert_eq!(routed_only, 12);
}

/// `CreatePartitions` on an existing topic adds new namespaces; the
/// reconciler picks them up on the next pass without touching the
/// partitions it already materialised.
#[compio::test]
async fn reconcile_picks_up_create_partitions_increments() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-b");
    seed_topic(
        &mux,
        2,
        0,
        "topic-b",
        vec![assignment(0, 1), assignment(1, 2)],
    );

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

    reconcile_pass(&ctx).await;
    assert_eq!(shard.plane.partitions().len(), 2);

    // Now commit two additional partitions on the same topic.
    // `CreatePartitionsWithAssignments` applies request-relative
    // offsets, so partition_id=0,1 below resolve to absolute ids
    // 2,3 once the STM adds the base offset.
    shard
        .plane
        .metadata()
        .mux_stm
        .update(build_prepare(
            3,
            Operation::CreatePartitionsWithAssignments,
            &CreatePartitionsWithAssignmentsRequest {
                request: CreatePartitionsRequest {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                    partitions_count: 2,
                },
                partitions: vec![assignment(0, 3), assignment(1, 4)],
            },
        ))
        .expect("CreatePartitions apply succeeds");

    reconcile_pass(&ctx).await;
    assert_eq!(
        shard.plane.partitions().len(),
        4,
        "reconciler must materialise the two new partitions"
    );
    for partition_id in 0..4 {
        let ns = IggyNamespace::new(0, 0, partition_id);
        assert!(
            shard.plane.partitions().contains(&ns),
            "namespace {ns:?} must be materialised after CreatePartitions"
        );
    }
}

/// `DeleteTopic` removes every partition under the topic on the next
/// reconcile pass: owning shard drops the `IggyPartition`, every
/// shard prunes its `shards_table` row, and the on-disk hierarchy
/// is removed.
#[compio::test]
async fn reconcile_removes_partitions_on_delete_topic() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-c");
    seed_topic(
        &mux,
        2,
        0,
        "topic-c",
        vec![assignment(0, 1), assignment(1, 2)],
    );

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

    reconcile_pass(&ctx).await;
    // Verify disk hierarchy exists before the delete commits.
    let partition_root_before = ctx.config.get_partition_path(0, 0, 0);
    assert!(
        std::path::Path::new(&partition_root_before).exists(),
        "partition directory must exist post-materialisation"
    );

    seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
    reconcile_pass(&ctx).await;

    assert_eq!(
        shard.plane.partitions().len(),
        0,
        "DeleteTopic must drop every partition under it"
    );
    for partition_id in 0..2 {
        let ns = IggyNamespace::new(0, 0, partition_id);
        assert!(
            !shard.plane.partitions().contains(&ns),
            "namespace {ns:?} must be removed from IggyPartitions"
        );
        assert_eq!(
            shard.shards_table().shard_for(ns),
            None,
            "shards_table row must be pruned for {ns:?}"
        );
        let path = ctx
            .config
            .get_partition_path(ns.stream_id(), ns.topic_id(), ns.partition_id());
        assert!(
            !std::path::Path::new(&path).exists(),
            "on-disk hierarchy for {ns:?} must be removed"
        );
    }
}

/// `DeleteStream` removes everything beneath it in one shot: every
/// topic, every partition, every routing row.
#[compio::test]
async fn reconcile_removes_partitions_on_delete_stream() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-d");
    seed_topic(
        &mux,
        2,
        0,
        "topic-d1",
        vec![assignment(0, 1), assignment(1, 2)],
    );
    seed_topic(&mux, 3, 0, "topic-d2", vec![assignment(0, 3)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

    reconcile_pass(&ctx).await;
    assert_eq!(
        shard.plane.partitions().len(),
        3,
        "two topics × (2+1) partitions must materialise before delete"
    );

    seed_delete_stream(&shard.plane.metadata().mux_stm, 4, 0);
    reconcile_pass(&ctx).await;
    assert_eq!(
        shard.plane.partitions().len(),
        0,
        "DeleteStream must remove every partition transitively"
    );
    assert!(
        shard.shards_table().namespaces().is_empty(),
        "shards_table must be empty after DeleteStream"
    );
}

/// A switch between `geo` and `geo_tiered` is a topic update, so the
/// reconciler is what tells each live partition how to write its next sends.
#[compio::test]
async fn given_a_live_geo_partition_when_its_topic_switches_mode_should_write_the_new_way() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-a");
    let geo_options = ResourceOptions::from_iter(
        [
            (OptionKey::TopicType, "geo"),
            (OptionKey::GeoMode, "geo"),
            (OptionKey::Durability, "persisted"),
            (OptionKey::ConsumerOffsetDurability, "persisted"),
        ]
        .map(|(key, value)| {
            (
                HeaderKey::from(key),
                OptionValue::explicit(HeaderValue::try_from(value).expect("a short text value")),
            )
        }),
    );
    let request = CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            partitions_count: 1,
            name: WireName::new("topic-a").expect("test topic name fits WireName"),
            options: resource_options_to_wire(&geo_options, OptionsProvenance::All)
                .expect("options fit the wire"),
        },
        derived_options: WireOptions::empty(),
        partitions: vec![assignment(0, 1)],
        initial_segments_count: 1,
    };
    mux.update(build_prepare(
        2,
        Operation::CreateTopicWithAssignments,
        &request,
    ))
    .expect("CreateTopicWithAssignments apply succeeds");
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    let partitions = shard.plane.partitions();
    let places = || partitions.with_partition(&ns, IggyPartition::places_batches);
    assert_eq!(places(), Some(true), "a geo partition places its batches");

    let switch_mode = |op, mode: &str| {
        let switch = UpdateTopicResolvedRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: None,
            explicit_options: resource_options_to_wire(
                &ResourceOptions::from([(
                    HeaderKey::from(OptionKey::GeoMode),
                    OptionValue::explicit(HeaderValue::try_from(mode).expect("a mode name")),
                )]),
                OptionsProvenance::All,
            )
            .expect("options fit the wire"),
            derived_options: WireOptions::empty(),
        };
        let applied = shard
            .plane
            .metadata()
            .mux_stm
            .update(build_prepare(op, Operation::UpdateTopicResolved, &switch))
            .expect("UpdateTopic apply succeeds");
        assert_eq!(applied.code, 0, "{mode}");
    };
    for (op, mode, placed) in [(3, "geo_tiered", false), (4, "geo", true)] {
        switch_mode(op, mode);
        reconcile_once(&ctx).await;
        assert_eq!(places(), Some(!placed), "only the pump may switch modes");
        shard.apply_reconcile_ops();
        assert_eq!(places(), Some(placed), "{mode}");
    }

    switch_mode(5, "geo_tiered");
    reconcile_once(&ctx).await;
    switch_mode(6, "geo");
    shard.apply_reconcile_ops();
    assert_eq!(
        places(),
        Some(true),
        "the pump must use the latest committed mode"
    );
}
