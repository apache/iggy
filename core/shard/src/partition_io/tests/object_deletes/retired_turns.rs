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
use iggy_object_store::TierJobCancelled;
use partitions::segment_chain::{Chain, ChainRecord};

/// Recover an already swept primary at the end of its grace period.
fn queue_retired(owner: &IoTestShard, namespace: IggyNamespace, directory: &Path, last: u64) {
    let partition = owner.plane.partitions().get_mut_by_ns(&namespace).unwrap();
    partition.set_partition_dir(directory.to_str().unwrap().to_owned());
    *partition.log.active_segment_mut() = Segment::new(last + 1, IggyByteSize::from(SEGMENT_BYTES));
    let prefix = partitions::object_prefix(namespace, partition.created_revision());
    let mut chain = Chain {
        prefix,
        records: vec![ChainRecord::TrimPoint(last)],
        valid_len: 0,
        torn_tail: false,
    };
    chain.valid_len = chain.encoded_len() as u64;
    partition.adopt_segment_chain(&chain).unwrap();
    let retired_at = IggyTimestamp::from(1);
    let (job, _scope) = partition
        .begin_object_delete(retired_at, Some(last))
        .unwrap();
    assert!(matches!(job.work, ObjectDeleteWork::Sweep { .. }));
    let swept = SweptObjects {
        listed: (0..=last).collect(),
        end_offsets: (0..=last).map(|start| (start, start)).collect(),
        unread_from: None,
    };
    partition.finish_object_delete(job.id, Ok(ObjectDeleteDone::Swept(Ok(swept))), retired_at);
}

fn owner_with_deleter(
    revision: u64,
    watermark: Option<u64>,
) -> (IoTestShard, Rc<RecordingDeleter>) {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner_shaped(&bus, None, (None, None), |topic| {
        let committed = &mut topic.partitions[0];
        committed.created_revision = revision;
        committed.deleted_up_to_offset = watermark.unwrap_or_default();
        committed.first_offset_deleted = watermark.is_some();
    });
    let executor = Shared(Rc::new(InlineTierExecutor::new(MemoryStore::new())));
    let deleter = RecordingDeleter::new(executor);
    owner.set_object_deleter(Some(deleter.clone()));
    (owner, deleter)
}

fn batch(starts: RangeInclusive<u64>, bound: u64) -> ObjectDeleteWork {
    ObjectDeleteWork::Delete {
        start_offsets: starts.collect(),
        retry_etags: BTreeMap::new(),
        bound,
    }
}

#[compio::test]
async fn given_many_due_segments_when_full_turns_succeed_should_drain_behind_other_partitions() {
    let (owner, deleter) = owner_with_deleter(0, Some(16));
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    let other = IggyNamespace::new(0, 0, 1);
    queue_retired(&owner, namespace(), first.path(), 16);
    queue_retired(&owner, other, second.path(), 0);
    let now = IggyTimestamp::now();
    owner.on_delete_objects(namespace(), staged_revision(&owner), now, Some(16));
    // The pass submits synchronously, before the detached waiter can be polled.
    assert_eq!(deleter.started(), [batch(0..=7, 16)]);
    let finished = finished_delete(&owner).await;
    let other_revision = owner
        .plane
        .partitions()
        .get_by_ns(&other)
        .unwrap()
        .created_revision();
    owner.request_delete_objects(other, other_revision, now, Some(0));
    owner.on_object_delete_finished(finished);

    assert_eq!(owner.inbox_len(), 2);
    pumped(&owner, async {
        until(&owner, |owner| {
            deleter.started.borrow().len() >= 4 && owner.inbox_len() == 0
        })
        .await;
    })
    .await;
    assert_eq!(
        deleter.started(),
        [
            batch(0..=7, 16),
            batch(0..=0, 0),
            batch(8..=15, 16),
            batch(16..=16, 16)
        ]
    );
}

#[compio::test]
async fn given_a_full_turn_when_it_fails_or_no_more_segments_are_due_should_wait_for_the_cleaner() {
    for (bound, outcome, next_starts) in [
        (
            8,
            Ok(ObjectDeleteDone::Deleted {
                failed: BTreeMap::from([(0, None)]),
                wider: vec![],
            }),
            vec![8, 0],
        ),
        (
            8,
            Ok(ObjectDeleteDone::Deleted {
                failed: BTreeMap::new(),
                wider: vec![(0, 18)],
            }),
            vec![8],
        ),
        (8, Err(TierJobCancelled), (0..=7).collect()),
        // Offset 8 stays queued but outside this turn's watermark.
        (
            7,
            Ok(ObjectDeleteDone::Deleted {
                failed: BTreeMap::new(),
                wider: vec![],
            }),
            vec![8],
        ),
    ] {
        let (owner, deleter) = owner_with_deleter(0, Some(16));
        let directory = tempfile::tempdir().unwrap();
        queue_retired(&owner, namespace(), directory.path(), 8);
        owner.on_delete_objects(
            namespace(),
            staged_revision(&owner),
            IggyTimestamp::now(),
            Some(bound),
        );
        let mut finished = finished_delete(&owner).await;
        assert_eq!(deleter.started(), [batch(0..=7, bound)]);
        finished.outcome = outcome;
        owner.on_object_delete_finished(finished);
        assert_eq!(owner.inbox_len(), 0, "no immediate retry");
        owner.on_delete_objects(
            namespace(),
            staged_revision(&owner),
            IggyTimestamp::now(),
            Some(8),
        );
        let _next = finished_delete(&owner).await;
        assert_eq!(
            deleter.started()[1],
            ObjectDeleteWork::Delete {
                start_offsets: next_starts,
                retry_etags: BTreeMap::new(),
                bound: 8,
            }
        );
    }
}

#[compio::test]
async fn given_a_queued_continuation_when_metadata_changed_should_honor_the_committed_incarnation_and_watermark()
 {
    for (revision, watermark, next_bound) in [
        (1, Some(16), None), // The local partition still has revision 0.
        (0, None, None),
        (0, Some(8), Some(8)),
        (0, Some(16), Some(9)), // The continuation keeps its original bound.
    ] {
        let (owner, deleter) = owner_with_deleter(revision, watermark);
        let directory = tempfile::tempdir().unwrap();
        queue_retired(&owner, namespace(), directory.path(), 16);
        assert_eq!(staged_revision(&owner), 0);
        owner.on_delete_objects(namespace(), 0, IggyTimestamp::now(), Some(9));
        let finished = finished_delete(&owner).await;
        owner.on_object_delete_finished(finished);
        let Ok(ShardFrame::Lifecycle(LifecycleFrame::ContinueObjectDelete {
            namespace,
            created_revision,
            bound,
        })) = owner.inbox.try_recv()
        else {
            panic!("the full turn should have queued its continuation");
        };
        owner.on_continue_object_delete(namespace, created_revision, bound);
        let mut expected = vec![batch(0..=7, 9)];
        if let Some(bound) = next_bound {
            expected.push(batch(8..=bound, bound));
        }
        assert_eq!(deleter.started(), expected);
    }
}

#[compio::test]
async fn given_a_full_inbox_when_a_continuation_is_refused_should_delete_only_the_remainder_on_the_next_pass()
 {
    let (owner, deleter) = owner_with_deleter(0, Some(8));
    let directory = tempfile::tempdir().unwrap();
    queue_retired(&owner, namespace(), directory.path(), 8);
    owner.on_delete_objects(namespace(), 0, IggyTimestamp::now(), Some(8));
    let finished = finished_delete(&owner).await;
    while owner.senders[0]
        .try_send(ShardFrame::lifecycle(LifecycleFrame::ReconcileApply))
        .is_ok()
    {}
    owner.on_object_delete_finished(finished);
    while let Ok(frame) = owner.inbox.try_recv() {
        assert!(matches!(
            frame,
            ShardFrame::Lifecycle(LifecycleFrame::ReconcileApply)
        ));
    }
    owner.on_delete_objects(namespace(), 0, IggyTimestamp::now(), Some(8));
    let finished = finished_delete(&owner).await;
    owner.on_object_delete_finished(finished);
    assert_eq!(deleter.started(), [batch(0..=7, 8), batch(8..=8, 8)]);
    assert_eq!(owner.inbox_len(), 0);
}
