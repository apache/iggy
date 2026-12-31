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

use super::shard_sweeps::sweep_that_cannot_settle;
use super::*;
use crate::host::ShardHost;
use crate::{ListClientsReply, MetadataSubmit};
use iggy_binary_protocol::GenericHeader;
use iggy_binary_protocol::requests::cluster::{ReportClusterTransitionRequest, WireStoreDuty};

/// The whole write path on one shard: a producer's sends are stored and
/// committed as placed batches, the rewrite passes store them again as
/// long-term segments, and the partition's long-term log names them. Nothing
/// stages a pass here: the shard starts them for the partition it leads. A
/// primary beside it that keeps its batches whole gets no pass.
#[compio::test]
async fn given_committed_sends_when_nothing_stages_a_pass_should_store_and_publish_them_as_long_term_segments()
 {
    use super::object_deletes::Shared;
    use crate::rewrite_pacing::REWRITE_INTERVAL_MAX;
    use iggy_object_store::{LongTermKey, SegmentObject};
    use partitions::{ExecutorLongTermWriter, ExecutorObjects, RemoteSegments};

    let directory = tempfile::tempdir().unwrap();
    let owner = Box::pin(placing_owner(directory.path())).await;
    let executor = Shared(Rc::new(InlineTierExecutor::new(MemoryStore::new())));
    owner.set_fresh_uploader(Some(Rc::new(ExecutorFreshUploader::new(
        executor.clone(),
        layout(),
    ))));
    owner.set_long_term_writer(Some(Rc::new(ExecutorLongTermWriter::new(
        executor.clone(),
        layout(),
    ))));
    let partitions = owner.plane.partitions();
    partitions.set_remote_segments(Rc::new(RemoteSegments::new(
        Rc::new(ExecutorObjects::new(executor.clone())),
        layout(),
    )));
    let revision = partitions
        .get_by_ns(&namespace())
        .unwrap()
        .created_revision();
    let floor = |owner: &IoTestShard| {
        owner
            .plane
            .partitions()
            .get_by_ns(&namespace())
            .unwrap()
            .long_term_floor()
    };

    let whole = IggyNamespace::new(0, 0, 1);
    partitions
        .get_mut_by_ns(&whole)
        .unwrap()
        .set_offset_space_used(true);

    // A shard that got its writer looks over all its partitions once. That
    // look must not be what finds the sends below.
    assert!(owner.rewrite_pacing.borrow_mut().take_sweep_wanted());

    let published_in = pumped(&owner, async {
        let _answers = [submit_send(&owner, 1, 100), submit_send(&owner, 2, 300)];
        until(&owner, |owner| committed_sends(owner) == 2).await;
        let committed = std::time::Instant::now();
        until(&owner, |owner| floor(owner) == Some(1)).await;
        committed.elapsed()
    })
    .await;

    assert!(published_in < REWRITE_INTERVAL_MAX, "{published_in:?}");
    assert!(paced(&owner, namespace()));
    assert!(!paced(&owner, whole));
    let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
    let segments = partition.long_term_segments();
    assert_eq!(segments.len(), 1);
    assert_eq!((segments[0].start_offset, segments[0].end_offset), (0, 1));
    assert_eq!(partition.unpublished_segment(), None);
    assert_eq!(
        partition.long_term_log().unwrap().registrations(),
        [],
        "the publish cleared the registration the rewrite made"
    );
    let store = executor.0.store();
    let log_key = layout().long_term_key(&LongTermKey {
        prefix: partitions::object_prefix(namespace(), revision),
        start_offset: 0,
        end_offset: 1,
        object: SegmentObject::Log,
    });
    assert_eq!(store.head(&log_key).await.unwrap().size, segments[0].size);
    let mut fresh_with_data = 0;
    for key in store.keys() {
        if let Some(id) = layout().parse_fresh_key(&key) {
            let size = store.head(&key).await.unwrap().size;
            let bytes = store.get_range(&key, 0..size).await.unwrap().bytes;
            let index = FreshIndex::decode(&bytes, FreshObjectId::from_raw(id)).unwrap();
            fresh_with_data += usize::from(!index.is_confirmation());
        }
    }
    assert_eq!(fresh_with_data, 2, "a fresh object per send");
    assert_eq!(
        store.keys().len()
            - store
                .keys()
                .iter()
                .filter(|key| layout().parse_fresh_key(key).is_some())
                .count(),
        2,
        "the log and its index"
    );
}

/// Make the partition beside [`namespace`] place its batches and keep them
/// in a segment file under `directory`, as [`placing_owner`] does for its
/// own.
async fn place_other_partition_on_disk(owner: &IoTestShard, directory: &Path) -> IggyNamespace {
    let other = IggyNamespace::new(0, 0, 1);
    let placing = owner.plane.partitions().get_mut_by_ns(&other).unwrap();
    placing.set_runtime_options(TopicRuntimeOptions {
        messages_required_to_save: Some(1),
        places_batches: true,
        ..Default::default()
    });
    attach_segment_files(placing, directory, false).await;
    placing.register_builtin_state_machines().unwrap();
    other
}

/// Take `partition` off the shard the way a delete of it does: the
/// reconciler fences the namespace, and the pump drops the partition once
/// its files are gone.
async fn delete_partition(owner: &IoTestShard, partition: IggyNamespace) {
    owner.plane.partitions().tombstone(partition);
    owner.enqueue_reconcile_op(ReconcileOp::ConfirmRemove {
        namespace: partition,
    });
    until(owner, |owner| {
        owner.plane.partitions().get_io_owner(&partition).is_none()
    })
    .await;
    // The marker of the op leaves the inbox a frame later, and a sweep
    // asked for while the inbox is full is dropped.
    compio::time::sleep(TASK_POLL_INTERVAL).await;
}

/// The object each placed batch of the segment under `directory` names, in
/// the order of the offsets.
fn named_objects(directory: &Path) -> Vec<u128> {
    stored_placed_batches(directory)
        .iter()
        .map(|placed| placed.placement.object_id)
        .collect()
}

/// Once the rewrite caught up and the primary stored a manifest that lists
/// it, nothing reads the fresh objects again, and the sweep leaves none
/// behind.
#[compio::test]
async fn given_sends_in_long_term_segments_when_sweeps_run_past_the_grace_should_delete_their_fresh_objects()
 {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner(directory.path())).await;
    let store = executor.0.store();
    let now = IggyTimestamp::now();

    pumped(&owner, async {
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_sends(owner) == 1).await;
        let _second = submit_send(&owner, 2, 100);
        until(&owner, |owner| committed_sends(owner) == 2).await;
        assert_eq!(fresh_objects(store).len(), 2);

        // Both are named above the floor.
        sweep(&owner, now).await;
        sweep(&owner, past_grace(now)).await;
        assert_eq!(fresh_objects(store).len(), 2);

        rewrite_up_to(&owner, 1).await;
        store_manifest(&owner, &executor, namespace()).await;
        let unnamed_since = past_grace(now);
        sweep(&owner, unnamed_since).await;
        assert_eq!(
            fresh_objects(store).len(),
            2,
            "an object waits out its grace period from when a sweep found it unnamed"
        );
        sweep(&owner, past_grace(unnamed_since)).await;
    })
    .await;

    assert_eq!(fresh_objects(store), Vec::<u128>::new());
    assert_eq!(
        store.keys().len(),
        3,
        "the long-term log, its index and the manifest"
    );
    assert_eq!(owner.metrics().fresh_objects_deleted_value(), 2);
}

/// A recovery from the store alone starts at the floor of the stored
/// manifest. A long-term segment that no stored manifest lists holds the
/// sends for this replica, and not for such a recovery, so their objects
/// stay until a manifest that lists it is stored.
#[compio::test]
async fn given_sends_in_long_term_segments_no_stored_manifest_lists_when_sweeps_run_past_the_grace_should_keep_their_fresh_objects()
 {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner(directory.path())).await;
    let store = executor.0.store();
    let now = IggyTimestamp::now();

    pumped(&owner, async {
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_sends(owner) == 1).await;
        let _second = submit_send(&owner, 2, 100);
        until(&owner, |owner| committed_sends(owner) == 2).await;
        rewrite_up_to(&owner, 1).await;

        sweep(&owner, now).await;
        sweep(&owner, past_grace(now)).await;
        assert_eq!(
            fresh_objects(store).len(),
            2,
            "no stored manifest lists the long-term segment"
        );

        store_manifest(&owner, &executor, namespace()).await;
        sweep(&owner, past_grace(now)).await;
    })
    .await;

    assert_eq!(fresh_objects(store), Vec::<u128>::new());
}

/// The stored manifest lags the floor this replica commits, and under a
/// steady stream of sends the floor moves on before each store. Two objects
/// became unnamed while the floor was where the stored manifest still is,
/// so it lists every batch they hold, and they go once their grace passed,
/// though the floor moved past it since.
#[compio::test]
async fn given_objects_unnamed_at_the_stored_floor_when_the_floor_moves_on_before_the_next_store_should_delete_them_after_the_grace()
 {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner(directory.path())).await;
    let store = executor.0.store();
    // So the second rewrite does not wait out the pace of an idle partition.
    owner.set_long_term_rewrite_max_interval(crate::rewrite_pacing::REWRITE_INTERVAL_MIN);
    let now = IggyTimestamp::now();

    let objects = pumped(&owner, async {
        let _first = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_sends(owner) == 1).await;
        let _second = submit_send(&owner, 2, 100);
        until(&owner, |owner| committed_sends(owner) == 2).await;
        rewrite_up_to(&owner, 1).await;
        store_manifest(&owner, &executor, namespace()).await;
        // No manifest is stored from here on.
        owner.set_manifest_publisher(None);
        sweep(&owner, now).await;

        let _third = submit_send(&owner, 3, 100);
        until(&owner, |owner| committed_sends(owner) == 3).await;
        rewrite_up_to(&owner, 2).await;
        let objects = fresh_objects(store);
        assert_eq!(objects.len(), 3);
        sweep(&owner, past_grace(now)).await;
        objects
    })
    .await;

    assert_eq!(long_term_floor(&owner, namespace()), Some(2));
    assert_eq!(
        fresh_objects(store),
        [objects[2]],
        "the objects unnamed at the stored floor go"
    );
}

/// Rewrites through the owner's writer, and ends every segment at `up_to` at
/// the latest, the way the size cap of a segment ends one before the commit
/// point. Past `up_to` it rewrites nothing.
struct CappedWriter {
    writer: Rc<dyn partitions::LongTermWriter>,
    up_to: u64,
}

impl partitions::LongTermWriter for CappedWriter {
    fn write(
        &self,
        mut rewrite: partitions::SegmentRewrite,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, partitions::RewriteOutcome> {
        if rewrite.start_offset > self.up_to {
            return Box::pin(std::future::ready(Err(iggy_object_store::TierJobCancelled)));
        }
        rewrite.up_to = rewrite.up_to.min(self.up_to);
        self.writer.write(rewrite, scope)
    }
}

/// One object can hold sends that are rewritten and sends that are not. It
/// stays for as long as one placed batch above the floor names it.
#[compio::test]
async fn given_a_send_above_the_long_term_floor_when_sweeps_run_should_keep_its_fresh_object() {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner(directory.path())).await;
    let store = executor.0.store();
    owner.set_fresh_upload_pace(LONG_INTERVAL, 1);
    owner.set_long_term_writer(Some(Rc::new(CappedWriter {
        writer: owner.long_term_writer().unwrap(),
        up_to: 1,
    })));
    let now = IggyTimestamp::now();

    let shared = pumped(&owner, async {
        // Stored at once, so the two sends after it share the next object.
        let _alone = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_sends(owner) == 1).await;
        let _shared = [submit_send(&owner, 2, 100), submit_send(&owner, 3, 100)];
        until(&owner, |owner| committed_sends(owner) == 3).await;
        let objects = fresh_objects(store);
        assert_eq!(objects.len(), 2);
        assert_eq!(
            named_objects(directory.path()),
            [objects[0], objects[1], objects[1]]
        );

        // The segment ends between the two sends of the second object.
        rewrite_up_to(&owner, 1).await;
        store_manifest(&owner, &executor, namespace()).await;
        sweep(&owner, now).await;
        sweep(&owner, past_grace(now)).await;
        sweep(&owner, past_grace(past_grace(now))).await;
        objects[1]
    })
    .await;

    assert_eq!(long_term_floor(&owner, namespace()), Some(1));
    assert_eq!(fresh_objects(store), vec![shared]);
}

/// A delete of a partition takes its placed batches with it, so nothing
/// names the objects only it named. An object it shared with a partition
/// that is still there stays, until the topic goes with every partition.
#[compio::test]
async fn given_a_deleted_partition_when_sweeps_run_past_the_grace_should_delete_the_fresh_objects_only_it_named()
 {
    let directory = tempfile::tempdir().unwrap();
    let other_directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner(directory.path())).await;
    let other = Box::pin(place_other_partition_on_disk(
        &owner,
        other_directory.path(),
    ))
    .await;
    let store = executor.0.store();
    owner.set_fresh_upload_pace(LONG_INTERVAL, 1);
    let now = IggyTimestamp::now();
    let unnamed_since = past_grace(now);
    let topic_deleted_at = past_grace(unnamed_since);

    let shared = pumped(&owner, async {
        // Stored at once, so the two sends after it share the next object.
        let _alone = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_sends(owner) == 1).await;
        let _first = submit_send(&owner, 2, 100);
        let _second = submit_send_to(&owner, other, 3, 100);
        until(&owner, |owner| {
            committed_sends(owner) == 2 && committed(owner, other) == 1
        })
        .await;
        let objects = fresh_objects(store);
        assert_eq!(objects.len(), 2);
        assert_eq!(named_objects(directory.path()), objects);
        assert_eq!(named_objects(other_directory.path()), [objects[1]]);
        sweep(&owner, now).await;

        delete_partition(&owner, namespace()).await;
        sweep(&owner, unnamed_since).await;
        assert_eq!(
            fresh_objects(store),
            objects,
            "the objects of a deleted partition wait out the grace period too"
        );
        sweep(&owner, topic_deleted_at).await;
        assert_eq!(
            fresh_objects(store),
            [objects[1]],
            "the other partition still names the object they share"
        );

        for partition in 1..TEST_PARTITIONS {
            delete_partition(&owner, IggyNamespace::new(0, 0, partition)).await;
        }
        sweep(&owner, topic_deleted_at).await;
        assert_eq!(fresh_objects(store), [objects[1]]);
        sweep(&owner, past_grace(topic_deleted_at)).await;
        objects[1]
    })
    .await;

    assert_eq!(fresh_objects(store), Vec::<u128>::new(), "{shared:032x}");
    assert_eq!(owner.metrics().fresh_objects_deleted_value(), 2);
}

/// An object holds the sends of every placing partition of its window, and
/// each partition's rewrite moves its floor alone. The object stays while
/// one of them still names it above its floor.
#[compio::test]
async fn given_an_object_two_partitions_share_when_one_is_rewritten_should_keep_it_until_both_are()
{
    let directory = tempfile::tempdir().unwrap();
    let other_directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner(directory.path())).await;
    let other = Box::pin(place_other_partition_on_disk(
        &owner,
        other_directory.path(),
    ))
    .await;
    let store = executor.0.store();
    owner.set_fresh_upload_pace(LONG_INTERVAL, 1);
    let now = IggyTimestamp::now();
    let rewritten_at = past_grace(now);

    pumped(&owner, async {
        // Stored at once, so the two sends after it share the next object.
        let _alone = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_sends(owner) == 1).await;
        let _first = submit_send(&owner, 2, 100);
        let _second = submit_send_to(&owner, other, 3, 100);
        until(&owner, |owner| {
            committed_sends(owner) == 2 && committed(owner, other) == 1
        })
        .await;
        let objects = fresh_objects(store);
        assert_eq!(objects.len(), 2);
        assert_eq!(named_objects(directory.path()), objects);
        assert_eq!(named_objects(other_directory.path()), [objects[1]]);

        rewrite_up_to(&owner, 1).await;
        store_manifest(&owner, &executor, namespace()).await;
        assert_eq!(long_term_floor(&owner, other), None);
        sweep(&owner, now).await;
        sweep(&owner, rewritten_at).await;
        assert_eq!(
            fresh_objects(store),
            [objects[1]],
            "the partition that is not rewritten still names the object"
        );

        rewrite_partition_up_to(&owner, other, 0).await;
        store_manifest(&owner, &executor, other).await;
        sweep(&owner, rewritten_at).await;
        assert_eq!(
            fresh_objects(store),
            [objects[1]],
            "the grace period starts when the last partition stops naming the object"
        );
        sweep(&owner, past_grace(rewritten_at)).await;
    })
    .await;

    assert_eq!(fresh_objects(store), Vec::<u128>::new());
}

/// An object whose sends never committed is named by no placed batch. So is
/// one a shard of an earlier life of this replica wrote. The objects of
/// another replica are that replica's to judge.
#[compio::test]
async fn given_objects_no_placed_batch_names_when_sweeps_run_should_delete_those_of_this_replica_after_the_grace()
 {
    use iggy_object_store::{PutBody, PutOptions};

    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner(directory.path())).await;
    let store = executor.0.store();
    let replica = owner.partition_consensus.self_replica_id;
    let orphan = FreshObjectId::new(replica, 5, 1, 0).unwrap().get();
    let foreign = FreshObjectId::new(replica + 1, 0, 1, 0).unwrap().get();
    for object in [orphan, foreign] {
        store
            .put(
                &layout().fresh_key(object),
                PutBody::from_bytes(bytes::Bytes::from_static(b"IGGYFRS1 never committed")),
                &PutOptions::default(),
            )
            .await
            .unwrap();
    }
    let now = IggyTimestamp::now();

    pumped(&owner, async {
        let _send = submit_send(&owner, 1, 100);
        until(&owner, |owner| committed_sends(owner) == 1).await;
        sweep(&owner, now).await;
        assert_eq!(fresh_objects(store).len(), 3);
        sweep(&owner, past_grace(now)).await;
    })
    .await;

    let left = fresh_objects(store);
    assert_eq!(left.len(), 2);
    assert!(!left.contains(&orphan));
    assert!(left.contains(&foreign));
}

/// A partition this node no longer stores still places its batches in the
/// objects the node wrote, so they stay past the grace. A retired node whose
/// objects passed to this one leaves an orphan, which goes.
#[compio::test]
async fn given_a_released_placing_partition_and_an_inherited_namespace_when_sweeps_run_past_the_grace_should_keep_the_moved_objects_and_delete_the_orphan()
 {
    const RETIRED: u8 = 1;
    let moved = IggyNamespace::new(0, 0, 1);
    let directory = tempfile::tempdir().unwrap();
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner_of_metadata(&bus, None, (None, None), |inner| {
        let topic = &mut inner
            .items
            .make_mut(0, metadata::stm::stamped_slab::WITHOUT_OP)
            .expect("stream")
            .topics[0];
        topic.resolved.runtime.places_batches = true;
        topic.partitions[1].configuration_epoch = 2;
        topic.partitions[1].members = Some(ReplicaSet::new(&[2]).expect("moved voters"));
        let incarnation = iggy_common::StorageIncarnation::from(0x11);
        inner.cluster.static_bindings.insert(RETIRED, incarnation);
        inner.cluster.store.releases.insert(
            RETIRED,
            StoreRelease {
                incarnation,
                successor: Some(0),
            },
        );
    });
    let owner = Box::pin(placing(owner, directory.path())).await;
    let (owner, executor) = with_swept_store(owner);
    owner
        .plane
        .partitions()
        .remove(&moved)
        .expect("release source");
    let store = executor.0.store();
    let written = [
        FreshObjectId::new(RETIRED, 0, 1, 0).unwrap(),
        FreshObjectId::new(RETIRED, 0, 1, 1).unwrap(),
    ];
    for (object_id, created_revision) in written.into_iter().zip([1, 99]) {
        let sealed = SealedFreshObject::seal(
            FreshObjectHeader {
                object_id,
                cluster_uid: 1,
                sealed_at: 1,
            },
            &[FreshPartition {
                namespace: moved.inner(),
                created_revision,
                view: 0,
                claimed_first_offset: 0,
                proven_below: 0,
                batches: vec![FreshBatch {
                    blob: b"retained".as_slice(),
                    message_count: 1,
                    origin_timestamp: 0,
                    blob_checksum: iggy_common::calculate_checksum(b"retained"),
                    producer: None,
                }],
                proofs: Vec::new(),
            }],
        )
        .expect("encoded batch object");
        store
            .put(
                &layout().fresh_key(object_id.get()),
                PutBody::from_bytes(sealed.bytes),
                &PutOptions::default(),
            )
            .await
            .expect("stored batch");
    }
    let now = IggyTimestamp::now();
    pumped(&owner, async {
        sweep(&owner, now).await;
        sweep(&owner, now).await;
        let frontier = owner.plane.metadata().applied_frontier();
        frontier.begin_storage_verification();
        sweep_that_cannot_settle(&owner, past_grace(now)).await;
        assert_eq!(
            fresh_objects(store).len(),
            2,
            "a rolled-back disk has no deletion authority"
        );
        frontier.finish_storage_verification(owner.bus.monotonic_now());
        sweep(&owner, past_grace(now)).await;
        sweep(&owner, past_grace(now)).await;
    })
    .await;
    assert_eq!(fresh_objects(store), [written[0].get()]);
    assert_eq!(owner.metrics().fresh_objects_deleted_value(), 1);

    let mut manifest = PartitionManifest {
        prefix: partitions::object_prefix(moved, 1),
        published_at: 1,
        writer: iggy_object_store::ManifestWriter {
            cluster_uid: 1,
            configuration_epoch: 2,
            view: 0,
        },
        floor: Some(0),
        trim_point: None,
        segments_keyed_by_both_offsets: true,
        may_hold_unpublished_whole_batches: false,
        segments: Vec::new(),
    };
    let publisher = ExecutorManifestPublisher::new(executor.clone(), layout());
    let scope = iggy_object_store::TierScope::new();
    let publish = |manifest| {
        publisher.publish_with_frontier(manifest, ManifestBase::Unread, scope.token(), Some(2))
    };
    let _: partitions::ManifestPublished = publish(manifest.clone()).await.unwrap().unwrap();
    let predicted = past_grace(past_grace(now));
    pumped(&owner, async {
        for at in [predicted, past_grace(predicted)] {
            sweep(&owner, at).await;
            sweep(&owner, at).await;
            assert_eq!(
                fresh_objects(store),
                [written[0].get()],
                "the predicted offset cannot prove placement"
            );
        }
    })
    .await;
    manifest.floor = Some(1);
    manifest.published_at += 1;
    let _: partitions::ManifestPublished = publish(manifest).await.unwrap().unwrap();
    pumped(&owner, async {
        let published = past_grace(past_grace(predicted));
        sweep(&owner, published).await;
        sweep(&owner, published).await;
        assert_eq!(
            fresh_objects(store),
            [written[0].get()],
            "a poll can still need the old batch"
        );
        sweep(&owner, past_grace(published)).await;
        sweep(&owner, past_grace(published)).await;
    })
    .await;
    assert_eq!(fresh_objects(store), Vec::<u128>::new());
    assert_eq!(owner.metrics().fresh_objects_deleted_value(), 2);
}

/// A switch of the topic to `geo_tiered` places no new batch, and the
/// batches a partition placed before stay in the objects that hold them. A
/// partition this node no longer stores keeps those objects past the grace
/// after the switch too.
#[compio::test]
async fn given_a_released_partition_of_a_topic_switched_to_geo_tiered_when_sweeps_run_past_the_grace_should_keep_its_objects()
 {
    let moved = IggyNamespace::new(0, 0, 1);
    let directory = tempfile::tempdir().unwrap();
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner_of_metadata(&bus, None, (None, None), |inner| {
        let topic = &mut inner
            .items
            .make_mut(0, metadata::stm::stamped_slab::WITHOUT_OP)
            .expect("stream")
            .topics[0];
        topic.resolved.runtime.long_term_log = true;
        topic.partitions[1].members = Some(ReplicaSet::new(&[2]).expect("moved voters"));
    });
    let owner = Box::pin(placing(owner, directory.path())).await;
    let (owner, executor) = with_swept_store(owner);
    owner
        .plane
        .partitions()
        .remove(&moved)
        .expect("release source");
    let store = executor.0.store();
    let written = FreshObjectId::new(owner.partition_consensus.self_replica_id, 0, 1, 0).unwrap();
    let sealed = SealedFreshObject::seal(
        FreshObjectHeader {
            object_id: written,
            cluster_uid: 1,
            sealed_at: 1,
        },
        &[FreshPartition {
            namespace: moved.inner(),
            created_revision: 1,
            view: 0,
            claimed_first_offset: 0,
            proven_below: 0,
            batches: vec![FreshBatch {
                blob: b"placed before the switch".as_slice(),
                message_count: 1,
                origin_timestamp: 0,
                blob_checksum: iggy_common::calculate_checksum(b"placed before the switch"),
                producer: None,
            }],
            proofs: Vec::new(),
        }],
    )
    .expect("encoded batch object");
    store
        .put(
            &layout().fresh_key(written.get()),
            PutBody::from_bytes(sealed.bytes),
            &PutOptions::default(),
        )
        .await
        .expect("stored batch");
    let now = IggyTimestamp::now();

    pumped(&owner, async {
        sweep(&owner, now).await;
        sweep(&owner, now).await;
        sweep(&owner, past_grace(now)).await;
        sweep(&owner, past_grace(now)).await;
    })
    .await;

    assert_eq!(fresh_objects(store), [written.get()]);
}

/// A retired node whose objects passed to this one keeps it sweeping until
/// a listing from the first key finds none, which ends the duty in metadata.
#[compio::test]
async fn given_an_inherited_namespace_when_a_sweep_finds_it_empty_should_report_the_duty_ended() {
    const RETIRED: u8 = 1;
    let directory = tempfile::tempdir().unwrap();
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner_of_metadata(&bus, None, (None, None), |inner| {
        inner
            .items
            .make_mut(0, metadata::stm::stamped_slab::WITHOUT_OP)
            .expect("stream")
            .topics[0]
            .resolved
            .runtime
            .places_batches = true;
        let incarnation = iggy_common::StorageIncarnation::from(0x11);
        inner.cluster.static_bindings.insert(RETIRED, incarnation);
        inner.cluster.store.releases.insert(
            RETIRED,
            StoreRelease {
                incarnation,
                successor: Some(0),
            },
        );
    });
    let owner = Box::pin(placing(owner, directory.path())).await;
    let (mut owner, executor) = with_swept_store(owner);
    let reports = Rc::new(ReportRecorder::default());
    owner.host = reports.clone();
    let store = executor.0.store();
    let orphan = FreshObjectId::new(RETIRED, 0, 1, 0).unwrap();
    let sealed = SealedFreshObject::seal(
        FreshObjectHeader {
            object_id: orphan,
            cluster_uid: 1,
            sealed_at: 1,
        },
        &[FreshPartition {
            namespace: IggyNamespace::new(0, 0, 1).inner(),
            created_revision: 99,
            view: 0,
            claimed_first_offset: 0,
            proven_below: 0,
            batches: vec![FreshBatch {
                blob: b"orphan".as_slice(),
                message_count: 1,
                origin_timestamp: 0,
                blob_checksum: iggy_common::calculate_checksum(b"orphan"),
                producer: None,
            }],
            proofs: Vec::new(),
        }],
    )
    .expect("encoded batch object");
    store
        .put(
            &layout().fresh_key(orphan.get()),
            PutBody::from_bytes(sealed.bytes),
            &PutOptions::default(),
        )
        .await
        .expect("stored batch");
    let now = IggyTimestamp::now();
    let ended = ReportClusterTransitionRequest::StoreDuty {
        node: 0,
        duty: WireStoreDuty::NamespaceSwept { replica: RETIRED },
    };
    pumped(&owner, async {
        sweep(&owner, now).await;
        sweep(&owner, now).await;
        assert_eq!(reports.taken(), [], "the orphan is still stored");
        sweep(&owner, past_grace(now)).await;
        sweep(&owner, past_grace(now)).await;
        assert_eq!(fresh_objects(store), Vec::<u128>::new());
        sweep(&owner, past_grace(now)).await;
        sweep(&owner, past_grace(now)).await;
    })
    .await;
    assert_eq!(reports.taken(), [ended]);
}

/// Keeps the cluster transition reports shard 0 hands its host.
#[derive(Default)]
struct ReportRecorder(RefCell<Vec<ReportClusterTransitionRequest>>);

impl ReportRecorder {
    fn taken(&self) -> Vec<ReportClusterTransitionRequest> {
        self.0.take()
    }
}

impl ShardHost for ReportRecorder {
    fn on_replica_message(&self, _replica_id: u8, _message: Message<GenericHeader>) {}

    fn on_client_request(&self, _client_id: u128, _message: Message<GenericHeader>) {}

    fn on_metadata_submit(&self, submit: MetadataSubmit) {
        if let MetadataSubmit::ReportClusterTransition(report) = submit {
            self.0.borrow_mut().push(report);
        }
    }

    fn on_list_clients(&self, _reply: ListClientsReply) {}
}

/// Stores the object, and then holds the answer back until told.
struct HeldSharedUploader {
    uploader: ExecutorFreshUploader<super::object_deletes::Shared>,
    release: RefCell<Option<futures::channel::oneshot::Receiver<()>>>,
}

impl FreshObjectUploader for HeldSharedUploader {
    fn upload(
        &self,
        object_id: FreshObjectId,
        bytes: bytes::Bytes,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, FreshUploadOutcome> {
        let upload = self.uploader.upload(object_id, bytes, scope);
        let release = self.release.borrow_mut().take();
        Box::pin(async move {
            let outcome = upload.await;
            if let Some(release) = release {
                let _ = release.await;
            }
            outcome
        })
    }
}

/// Between the moment the store holds an object and the moment its sends
/// reach their partitions, no journal names the object. The shard that
/// wrote it does.
#[compio::test]
async fn given_an_object_whose_sends_wait_when_sweeps_run_past_the_grace_should_keep_it() {
    let directory = tempfile::tempdir().unwrap();
    let (owner, executor) = Box::pin(swept_owner(directory.path())).await;
    let store = executor.0.store();
    let (release, held) = futures::channel::oneshot::channel();
    owner.set_fresh_uploader(Some(Rc::new(HeldSharedUploader {
        uploader: ExecutorFreshUploader::new(executor.clone(), layout()),
        release: RefCell::new(Some(held)),
    })));
    let now = IggyTimestamp::now();

    pumped(&owner, async {
        let _send = submit_send(&owner, 1, 100);
        until(&owner, |_| fresh_objects(store).len() == 1).await;
        assert_eq!(committed_sends(&owner), 0);

        sweep(&owner, now).await;
        sweep(&owner, past_grace(now)).await;
        assert_eq!(fresh_objects(store).len(), 1);

        release.send(()).unwrap();
        until(&owner, |owner| committed_sends(owner) == 1).await;
        sweep(&owner, past_grace(past_grace(now))).await;
    })
    .await;

    assert_eq!(fresh_objects(store).len(), 1);
}
