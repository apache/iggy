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

/// Store both objects of one segment and the manifest of `prefix`, and
/// return their keys.
async fn store_incarnation(deleter: &MemoryDeleter, prefix: ObjectPrefix) -> Vec<String> {
    store_objects(deleter.executor().store(), prefix).await
}

/// A moment by which everything queued so far has waited its grace
/// period.
fn past_the_grace_period() -> IggyTimestamp {
    IggyTimestamp::from(
        IggyTimestamp::now().as_micros() + u64::try_from(RETIRED_OBJECT_GRACE.as_micros()).unwrap(),
    )
}

#[compio::test]
async fn given_a_completed_topic_delete_when_the_metadata_primary_reconciles_should_delete_the_objects_of_each_partition_after_the_grace_period()
 {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-objects");
    seed_topic(
        &mux,
        2,
        0,
        "deleted",
        vec![assignment(0, 1), assignment(1, 2)],
    );
    seed_topic(&mux, 3, 0, "kept", vec![assignment(0, 3)]);
    let shard = build_metadata_primary_shard(&config, mux);
    let deleter = install_memory_deleter(&shard);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    let deleted = [IggyNamespace::new(0, 0, 0), IggyNamespace::new(0, 0, 1)]
        .map(|ns| committed_prefix(&shard, ns));
    let kept = committed_prefix(&shard, IggyNamespace::new(0, 1, 0));
    for prefix in deleted {
        store_incarnation(&deleter, prefix).await;
    }
    let kept_keys = store_incarnation(&deleter, kept).await;

    seed_delete_topic(&shard.plane.metadata().mux_stm, 4, 0, 0);
    reconcile_pass(&ctx).await;

    assert_eq!(ctx.incarnation_deletes.queued(), 2);
    for prefix in deleted {
        assert!(ctx.incarnation_deletes.is_queued(
            IggyNamespace::new(0, 0, usize::try_from(prefix.partition_id).unwrap()),
            prefix.created_revision
        ));
    }
    // The pass of the reconciler ran inside the grace period.
    incarnation_delete_pass(&ctx, IggyTimestamp::now()).await;
    assert_eq!(stored_keys(&deleter).len(), 9);

    incarnation_delete_pass(&ctx, past_the_grace_period()).await;

    assert_eq!(stored_keys(&deleter), kept_keys);
    assert_eq!(ctx.incarnation_deletes.queued(), 0);
    // A pass with nothing queued starts nothing.
    incarnation_delete_pass(&ctx, past_the_grace_period()).await;
    assert_eq!(stored_keys(&deleter), kept_keys);
}

#[compio::test]
async fn given_a_completed_stream_delete_when_the_metadata_primary_reconciles_should_queue_every_partition_of_the_stream()
 {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "deleted");
    seed_topic(
        &mux,
        2,
        0,
        "first",
        vec![assignment(0, 1), assignment(1, 2)],
    );
    seed_topic(&mux, 3, 0, "second", vec![assignment(0, 3)]);
    seed_stream(&mux, 4, "kept");
    seed_topic(&mux, 5, 1, "third", vec![assignment(0, 4)]);
    let shard = build_metadata_primary_shard(&config, mux);
    let deleter = install_memory_deleter(&shard);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    let deleted = [
        IggyNamespace::new(0, 0, 0),
        IggyNamespace::new(0, 0, 1),
        IggyNamespace::new(0, 1, 0),
    ]
    .map(|ns| (ns, committed_prefix(&shard, ns)));
    for (_, prefix) in deleted {
        store_incarnation(&deleter, prefix).await;
    }
    let kept_keys = store_incarnation(
        &deleter,
        committed_prefix(&shard, IggyNamespace::new(1, 0, 0)),
    )
    .await;

    seed_delete_stream(&shard.plane.metadata().mux_stm, 6, 0);
    reconcile_pass(&ctx).await;

    assert_eq!(ctx.incarnation_deletes.queued(), 3);
    for (ns, prefix) in deleted {
        assert!(
            ctx.incarnation_deletes
                .is_queued(ns, prefix.created_revision)
        );
    }
    incarnation_delete_pass(&ctx, past_the_grace_period()).await;
    assert_eq!(stored_keys(&deleter), kept_keys);
}

#[compio::test]
async fn given_a_topic_recreated_into_the_same_ids_when_the_deleted_one_is_cleaned_should_keep_the_objects_of_the_new_incarnation()
 {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-reuse");
    seed_topic(&mux, 2, 0, "topic-reuse", vec![assignment(0, 1)]);
    let shard = build_metadata_primary_shard(&config, mux);
    let deleter = install_memory_deleter(&shard);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    let ns = IggyNamespace::new(0, 0, 0);
    let old = committed_prefix(&shard, ns);

    seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
    seed_topic(
        &shard.plane.metadata().mux_stm,
        4,
        0,
        "topic-reuse",
        vec![assignment(0, 1)],
    );
    let new = committed_prefix(&shard, ns);
    assert_ne!(old.created_revision, new.created_revision);
    store_incarnation(&deleter, old).await;
    let new_keys = store_incarnation(&deleter, new).await;
    reconcile_pass(&ctx).await;

    assert!(ctx.incarnation_deletes.is_queued(ns, old.created_revision));
    assert!(!ctx.incarnation_deletes.is_queued(ns, new.created_revision));
    incarnation_delete_pass(&ctx, past_the_grace_period()).await;
    assert_eq!(stored_keys(&deleter), new_keys);
}

#[compio::test]
async fn given_a_queued_incarnation_that_committed_metadata_holds_when_the_delete_pass_runs_should_drop_it_and_keep_its_objects()
 {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-live");
    seed_topic(&mux, 2, 0, "topic-live", vec![assignment(0, 1)]);
    let shard = build_metadata_primary_shard(&config, mux);
    let deleter = install_memory_deleter(&shard);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    let ns = IggyNamespace::new(0, 0, 0);
    let live = committed_prefix(&shard, ns);
    let live_keys = store_incarnation(&deleter, live).await;

    // A removal that names the incarnation metadata still holds, which
    // no commit records.
    ctx.incarnation_deletes.observe(
        &shard,
        &[PartitionChange {
            namespace: ns,
            created_revision: live.created_revision,
            kind: PartitionChangeKind::Removed,
            skips_object_deletes: false,
        }],
        IggyTimestamp::now(),
    );
    assert!(ctx.incarnation_deletes.is_queued(ns, live.created_revision));
    incarnation_delete_pass(&ctx, past_the_grace_period()).await;

    assert_eq!(stored_keys(&deleter), live_keys);
    assert_eq!(ctx.incarnation_deletes.queued(), 0);
}

#[compio::test]
async fn given_a_node_that_is_not_the_metadata_primary_when_a_topic_delete_completes_should_queue_nothing()
 {
    // A backup of the metadata group, and a shard without its consensus.
    for metadata_replica in [Some((1, 3)), None] {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "stream-backup");
        seed_topic(&mux, 2, 0, "topic-backup", vec![assignment(0, 1)]);
        let shard = build_test_shard_with_metadata_replica(
            0,
            &config,
            mux,
            Arc::default(),
            metadata_replica,
        );
        let deleter = install_memory_deleter(&shard);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        reconcile_pass(&ctx).await;
        let ns = IggyNamespace::new(0, 0, 0);
        let stored = store_incarnation(&deleter, committed_prefix(&shard, ns)).await;

        seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
        reconcile_pass(&ctx).await;

        assert!(!shard.plane.partitions().contains(&ns));
        assert_eq!(ctx.incarnation_deletes.queued(), 0);
        // Not even until the next pass, which would drop it.
        ctx.incarnation_deletes.observe(
            &shard,
            &[PartitionChange {
                namespace: ns,
                created_revision: 1,
                kind: PartitionChangeKind::Removed,
                skips_object_deletes: false,
            }],
            IggyTimestamp::now(),
        );
        assert_eq!(ctx.incarnation_deletes.queued(), 0);
        incarnation_delete_pass(&ctx, past_the_grace_period()).await;
        assert_eq!(stored_keys(&deleter), stored);
    }
}

#[compio::test]
async fn given_a_teardown_the_change_feed_did_not_announce_when_reconciling_should_queue_nothing() {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-unannounced");
    seed_topic(&mux, 2, 0, "topic-unannounced", vec![assignment(0, 1)]);
    let shard = build_metadata_primary_shard(&config, mux);
    let deleter = install_memory_deleter(&shard);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    let ns = IggyNamespace::new(0, 0, 0);
    let stored = store_incarnation(&deleter, committed_prefix(&shard, ns)).await;

    // The pass finds the partition gone by walking the tree, as after a
    // restart or a feed that overflowed, and tears the local copy down.
    seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
    ctx.synced_revision.set(None);
    reconcile_pass(&ctx).await;

    assert!(!shard.plane.partitions().contains(&ns));
    assert_eq!(ctx.incarnation_deletes.queued(), 0);
    incarnation_delete_pass(&ctx, past_the_grace_period()).await;
    assert_eq!(stored_keys(&deleter), stored);
}

#[compio::test]
async fn given_a_shard_without_an_object_deleter_when_a_topic_delete_completes_should_queue_nothing()
 {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-no-deleter");
    seed_topic(&mux, 2, 0, "topic-no-deleter", vec![assignment(0, 1)]);
    let shard = build_metadata_primary_shard(&config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;

    seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
    reconcile_pass(&ctx).await;

    assert_eq!(ctx.incarnation_deletes.queued(), 0);
}

#[compio::test]
async fn given_queued_incarnations_when_the_node_stops_being_the_metadata_primary_should_drop_them_and_delete_nothing()
 {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-demoted");
    seed_topic(&mux, 2, 0, "topic-demoted", vec![assignment(0, 1)]);
    let shard = build_metadata_primary_shard(&config, mux);
    let deleter = install_memory_deleter(&shard);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    let ns = IggyNamespace::new(0, 0, 0);
    let stored = store_incarnation(&deleter, committed_prefix(&shard, ns)).await;
    seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
    reconcile_pass(&ctx).await;
    assert_eq!(ctx.incarnation_deletes.queued(), 1);

    // The node leaves the normal view it led.
    shard
        .plane
        .metadata()
        .consensus
        .as_ref()
        .unwrap()
        .begin_view_probe();
    incarnation_delete_pass(&ctx, past_the_grace_period()).await;

    assert_eq!(ctx.incarnation_deletes.queued(), 0);
    assert_eq!(stored_keys(&deleter), stored);
}
