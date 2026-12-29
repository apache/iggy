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

use super::eviction::{KEEP_NOTHING, confirm, evict};
use super::object_delete::{
    after, deleter as faulty_deleter, grace, pass, past_the_grace_period, store as faulty_store,
    upload_wider_segment,
};
use super::placed_batches::SharedStore;
use super::remote_poll::{attach, layout};
use super::segment_chain::{PREFIX, tiered_partition};
use super::*;
use crate::{ExecutorDeleter, ObjectDeleteWork, ObjectDeleter, SegmentLocation, upload_segment};
use iggy_common::PollingStrategy;
use iggy_object_store::{InlineTierExecutor, MemoryStore, SegmentKey, SegmentObject};

/// Sealed segments of a partition with [`RECEIVER_OPS`] one-message ops, as
/// `(start offset, end offset)`. The active segment starts at offset 4.
const SEALED: [(u64, u64); 2] = [(0, 1), (2, 3)];

const CONSUMER: u32 = 7;

fn polling_consumer() -> PollingConsumer {
    PollingConsumer::Consumer(usize::try_from(CONSUMER).unwrap(), 0)
}

/// The client that stores the consumer's offsets.
const CLIENT: u128 = 42;

type SharedDeleter = ExecutorDeleter<InlineTierExecutor<SharedStore>>;

fn deleter_of(store: &Rc<MemoryStore>) -> SharedDeleter {
    ExecutorDeleter::new(
        InlineTierExecutor::new(SharedStore(Rc::clone(store))),
        layout(),
    )
}

/// Both keys of the segment that starts at `start_offset`, as a store lists
/// them.
fn keys_of(start_offset: u64) -> [String; 2] {
    [SegmentObject::Index, SegmentObject::Log].map(|object| {
        layout().segment_key(&SegmentKey {
            prefix: PREFIX,
            start_offset,
            object,
        })
    })
}

fn holds(store: &MemoryStore, start_offset: u64) -> bool {
    let keys = store.keys();
    keys_of(start_offset).iter().all(|key| keys.contains(key))
}

/// Two replicas of a tiered partition over one bucket that holds both sealed
/// segments. The primary keeps them on disk, and the backup keeps the first
/// one only in the bucket.
struct Replicas {
    _directories: [tempfile::TempDir; 2],
    primary: Box<IggyPartition<IggyMessageBus>>,
    backup: Box<IggyPartition<IggyMessageBus>>,
    store: Rc<MemoryStore>,
}

async fn replicas() -> Replicas {
    let records = segment_records(RECEIVER_OPS);
    let (primary_directory, primary) = Box::pin(tiered_partition(&records, 0)).await;
    let (backup_directory, mut backup) = Box::pin(tiered_partition(&records, 0)).await;
    let store = Rc::new(MemoryStore::new());
    while let Some(next) = backup.next_segment_upload() {
        upload_segment(&*store, &layout(), &next).await.unwrap();
        backup.note_segment_uploaded(&next.record);
    }
    attach(&mut backup, Rc::new(SharedStore(Rc::clone(&store))));
    confirm(&mut backup, &[SEALED[0].0]);
    Box::pin(evict(&mut backup, SEALED[0].1, KEEP_NOTHING)).await;
    assert_eq!(backup.log.segments()[0].location, SegmentLocation::Remote);
    backup.consensus.set_view(1);
    assert!(!backup.consensus.is_primary());
    Replicas {
        _directories: [primary_directory, backup_directory],
        primary: Box::new(primary),
        backup: Box::new(backup),
        store,
    }
}

/// Commit a store of `offset` for [`CONSUMER`] by [`CLIENT`], as every
/// replica applies it.
async fn commit_store(partition: &mut IggyPartition<IggyMessageBus>, offset: u64) {
    let op = Box::pin(stage_store(partition, offset)).await;
    partition.consensus().sequencer().set_sequence(op);
    partition.consensus().advance_commit_max(op);
    Box::pin(settle_partition_io(partition, &repair_config())).await;
    assert_eq!(partition.consensus().commit_min(), op);
    assert_eq!(
        partition.get_consumer_offset(polling_consumer()),
        Some(offset)
    );
}

/// Journal a store of `offset` for [`CONSUMER`] by [`CLIENT`] as the op
/// after the commit point, which stages it as a prepare does, and return
/// that op.
async fn stage_store(partition: &mut IggyPartition<IggyMessageBus>, offset: u64) -> u64 {
    let op = partition.consensus().commit_min() + 1;
    let mut body = StoreConsumerOffsetRequest {
        consumer: WireConsumer::consumer(WireIdentifier::Numeric(CONSUMER)),
        stream_id: WireIdentifier::Numeric(1),
        topic_id: WireIdentifier::Numeric(1),
        partition_id: Some(0),
        offset,
        ack: AckLevel::Quorum,
    }
    .to_bytes()
    .to_vec();
    body.extend_from_slice(&0u64.to_le_bytes());
    let header_size = std::mem::size_of::<PrepareHeader>();
    let total = header_size + body.len();
    let mut message = Message::<PrepareHeader>::new(total);
    message.as_mut_slice()[header_size..].copy_from_slice(&body);
    let message = message.transmute_header(|_, header: &mut PrepareHeader| {
        header.command = Command::Prepare;
        header.partition_incarnation = partition.created_revision();
        header.retry_capacity = u32::try_from(consensus::PARTITION_DEDUP_CLIENTS_MAX).unwrap();
        header.client = CLIENT;
        header.session = 1;
        header.request = op;
        header.operation = Operation::StoreConsumerOffset;
        header.op = op;
        header.group = IggyNamespace::new(1, 1, 0).inner();
        header.size = u32::try_from(total).unwrap();
    });
    partition
        .apply_replicated_operation(message)
        .await
        .expect("journal the store");
    op
}

/// Enforce a committed truncation through `up_to_offset`, as the pump does.
async fn enforce(partition: &mut IggyPartition<IggyMessageBus>, up_to_offset: u64) {
    Box::pin(partition.remove_sealed_segments_up_to(up_to_offset)).await;
    Box::pin(settle_partition_io(partition, &repair_config())).await;
}

fn lead(partition: &mut IggyPartition<IggyMessageBus>) {
    loop {
        let view = partition.consensus.view() + 1;
        partition.consensus.set_view(view);
        if partition.consensus.is_primary() {
            break;
        }
    }
    assert!(partition.deletes_objects());
}

/// Poll [`CONSUMER`] with `strategy`, and return the last offset the poll
/// read, or the error that stopped it.
async fn poll(
    partition: &mut IggyPartition<IggyMessageBus>,
    strategy: PollingStrategy,
) -> Result<Option<u64>, IggyError> {
    let args = PollingArgs::new(strategy, 10, false);
    let result = partition
        .build_poll_plan(polling_consumer(), &args, false)
        .execute()
        .await;
    match result.read_error {
        Some(error) => Err(error),
        None => Ok(result.last_matching_offset),
    }
}

/// Run delete passes on `partition` with the committed watermark
/// `committed_up_to`: the sweep of a new primary, then one past the grace
/// period of everything queued so far.
async fn delete_passes(
    partition: &mut IggyPartition<IggyMessageBus>,
    deleter: &SharedDeleter,
    committed_up_to: u64,
) {
    let _: Option<_> = pass(partition, deleter, IggyTimestamp::now(), committed_up_to).await;
    let _: Option<_> = pass(partition, deleter, past_the_grace_period(), committed_up_to).await;
}

/// The primary removes the first segment before it applies a store inside
/// it, and the backup applies the store first, so its barrier keeps the
/// segment.
#[compio::test]
async fn given_a_store_that_a_backup_applied_before_the_truncation_when_the_primary_deletes_should_keep_the_objects_the_backup_reads()
 {
    let Replicas {
        _directories,
        mut primary,
        mut backup,
        store,
    } = Box::pin(replicas()).await;
    let watermark = SEALED[0].1;

    Box::pin(enforce(&mut primary, watermark)).await;
    assert_eq!(primary.log.segments()[0].start_offset, SEALED[1].0);
    Box::pin(commit_store(&mut primary, 0)).await;

    Box::pin(commit_store(&mut backup, 0)).await;
    Box::pin(enforce(&mut backup, watermark)).await;
    assert_eq!(backup.log.segments()[0].start_offset, SEALED[0].0);

    let deleter = deleter_of(&store);
    Box::pin(delete_passes(&mut primary, &deleter, watermark)).await;

    lead(&mut backup);
    assert_eq!(
        Box::pin(poll(&mut backup, PollingStrategy::next())).await,
        Ok(Some(RECEIVER_OPS - 1))
    );
    assert!(holds(&store, SEALED[0].0));
}

/// A backup was away while the primary removed the first segment past the
/// consumer, which then rewound into it. The backup returns, applies every
/// store, and its barrier keeps the segment.
#[compio::test]
async fn given_a_consumer_that_rewound_below_the_trim_point_when_the_primary_deletes_should_keep_the_objects_a_returning_backup_reads()
 {
    let Replicas {
        _directories,
        mut primary,
        mut backup,
        store,
    } = Box::pin(replicas()).await;
    let watermark = SEALED[0].1;
    let past_the_segment = SEALED[1].1;

    Box::pin(commit_store(&mut primary, 0)).await;
    Box::pin(commit_store(&mut primary, past_the_segment)).await;
    Box::pin(enforce(&mut primary, watermark)).await;
    assert_eq!(primary.log.segments()[0].start_offset, SEALED[1].0);
    Box::pin(commit_store(&mut primary, 0)).await;

    for offset in [0, past_the_segment, 0] {
        Box::pin(commit_store(&mut backup, offset)).await;
    }
    Box::pin(enforce(&mut backup, watermark)).await;
    assert_eq!(backup.log.segments()[0].start_offset, SEALED[0].0);

    let deleter = deleter_of(&store);
    Box::pin(delete_passes(&mut primary, &deleter, watermark)).await;

    lead(&mut backup);
    for strategy in [PollingStrategy::next(), PollingStrategy::first()] {
        assert_eq!(
            Box::pin(poll(&mut backup, strategy)).await,
            Ok(Some(RECEIVER_OPS - 1)),
            "{strategy:?}"
        );
    }
    assert!(holds(&store, SEALED[0].0));
}

/// A replica that trimmed through a watermark that no consumer barrier
/// clamped leads, with no segment of its own below that trim point, as one
/// whose chain was rebuilt from the watermark.
#[compio::test]
async fn given_a_trim_point_above_a_committed_offset_when_a_new_primary_sweeps_should_keep_the_objects_the_consumer_needs()
 {
    let records = segment_records(RECEIVER_OPS);
    let (_directory, mut partition) = Box::pin(tiered_partition(&records, 0)).await;
    let store = Rc::new(MemoryStore::new());
    while let Some(next) = partition.next_segment_upload() {
        upload_segment(&*store, &layout(), &next).await.unwrap();
        partition.note_segment_uploaded(&next.record);
    }
    let watermark = SEALED[1].1;
    Box::pin(enforce(&mut partition, watermark)).await;
    assert_eq!(partition.chain_trim_point(), Some(watermark));
    Box::pin(commit_store(&mut partition, 0)).await;
    lead(&mut partition);

    let deleter = deleter_of(&store);
    Box::pin(delete_passes(&mut partition, &deleter, watermark)).await;

    for (start_offset, _) in SEALED {
        assert!(holds(&store, start_offset), "segment {start_offset}");
    }
}

/// The listing of a new primary keeps what a committed offset needs, and the
/// objects go a grace period after the consumer moved past them.
#[compio::test]
async fn given_objects_a_committed_offset_kept_when_the_consumer_moves_past_them_should_delete_them_after_the_grace_period()
 {
    let records = segment_records(RECEIVER_OPS);
    let (_directory, mut partition) = Box::pin(tiered_partition(&records, 0)).await;
    let store = Rc::new(MemoryStore::new());
    while let Some(next) = partition.next_segment_upload() {
        upload_segment(&*store, &layout(), &next).await.unwrap();
        partition.note_segment_uploaded(&next.record);
    }
    let watermark = SEALED[1].1;
    Box::pin(enforce(&mut partition, watermark)).await;
    Box::pin(commit_store(&mut partition, 0)).await;
    lead(&mut partition);
    let deleter = deleter_of(&store);
    Box::pin(delete_passes(&mut partition, &deleter, watermark)).await;

    Box::pin(commit_store(&mut partition, watermark)).await;
    let moved_on = past_the_grace_period();
    assert_eq!(
        pass(&mut partition, &deleter, moved_on, watermark).await,
        None
    );
    assert!(
        SEALED
            .iter()
            .all(|(start_offset, _)| holds(&store, *start_offset))
    );
    assert_eq!(
        pass(
            &mut partition,
            &deleter,
            after(moved_on, grace()),
            watermark
        )
        .await,
        Some(ObjectDeleteWork::Delete {
            start_offsets: SEALED.map(|(start_offset, _)| start_offset).to_vec(),
            retry_etags: BTreeMap::new(),
            bound: watermark,
        })
    );
    assert_eq!(store.keys(), Vec::<String>::new());
}

/// The consumer rewinds into the segments after the pass that selected them
/// for their delete and before the job sends its first request.
#[compio::test]
async fn given_a_delete_that_waits_to_run_when_a_consumer_rewinds_should_keep_the_objects_until_it_moves_past_them()
 {
    let records = segment_records(RECEIVER_OPS);
    let (_directory, mut partition) = Box::pin(tiered_partition(&records, 0)).await;
    let store = Rc::new(MemoryStore::new());
    while let Some(next) = partition.next_segment_upload() {
        upload_segment(&*store, &layout(), &next).await.unwrap();
        partition.note_segment_uploaded(&next.record);
    }
    let watermark = SEALED[1].1;
    Box::pin(enforce(&mut partition, watermark)).await;
    lead(&mut partition);
    let deleter = deleter_of(&store);
    let _: Option<_> = pass(&mut partition, &deleter, IggyTimestamp::now(), watermark).await;
    let due = past_the_grace_period();
    let (job, scope) = partition
        .begin_object_delete(due, Some(watermark))
        .expect("the delete of both segments starts");
    assert_eq!(
        job.work,
        ObjectDeleteWork::Delete {
            start_offsets: SEALED.map(|(start_offset, _)| start_offset).to_vec(),
            retry_etags: BTreeMap::new(),
            bound: watermark,
        }
    );

    Box::pin(commit_store(&mut partition, 0)).await;
    let id = job.id;
    let outcome = deleter.run(job, scope).await;
    partition.finish_object_delete(id, outcome, due);

    for (start_offset, _) in SEALED {
        assert!(holds(&store, start_offset), "segment {start_offset}");
    }
    Box::pin(commit_store(&mut partition, watermark)).await;
    let _: Option<_> = pass(&mut partition, &deleter, due, watermark).await;
    assert_eq!(store.keys(), Vec::<String>::new());
}

/// A primary over both segments, uploaded and then trimmed through the
/// watermark, whose listing queued their objects.
async fn swept_primary() -> (
    tempfile::TempDir,
    IggyPartition<IggyMessageBus>,
    Rc<MemoryStore>,
    SharedDeleter,
) {
    let records = segment_records(RECEIVER_OPS);
    let (directory, mut partition) = Box::pin(tiered_partition(&records, 0)).await;
    let store = Rc::new(MemoryStore::new());
    while let Some(next) = partition.next_segment_upload() {
        upload_segment(&*store, &layout(), &next).await.unwrap();
        partition.note_segment_uploaded(&next.record);
    }
    let watermark = SEALED[1].1;
    Box::pin(enforce(&mut partition, watermark)).await;
    lead(&mut partition);
    let deleter = deleter_of(&store);
    let _: Option<_> = pass(&mut partition, &deleter, IggyTimestamp::now(), watermark).await;
    assert_eq!(
        partition.object_deletes.retired.start_offsets(),
        SEALED.map(|(start_offset, _)| start_offset)
    );
    (directory, partition, store, deleter)
}

/// The store that rewinds the consumer reached a quorum, and a backup may
/// apply it, while its offset file is not written on the primary yet.
#[compio::test]
async fn given_a_rewind_that_the_primary_staged_when_a_pass_runs_should_keep_the_objects_it_needs()
{
    let (_directory, mut partition, store, deleter) = Box::pin(swept_primary()).await;
    let watermark = SEALED[1].1;

    let _op = Box::pin(stage_store(&mut partition, 0)).await;
    let ran = pass(&mut partition, &deleter, past_the_grace_period(), watermark).await;

    assert_eq!(ran, None);
    for (start_offset, _) in SEALED {
        assert!(holds(&store, start_offset), "segment {start_offset}");
    }
}

/// The primary stages the rewind after the pass started the delete and
/// before the job sends its first request.
#[compio::test]
async fn given_a_delete_that_waits_to_run_when_the_primary_stages_a_rewind_should_cancel_it() {
    let (_directory, mut partition, store, deleter) = Box::pin(swept_primary()).await;
    let watermark = SEALED[1].1;
    let due = past_the_grace_period();
    let (job, scope) = partition
        .begin_object_delete(due, Some(watermark))
        .expect("the delete of both segments starts");

    let _op = Box::pin(stage_store(&mut partition, 0)).await;
    let id = job.id;
    let outcome = deleter.run(job, scope).await;
    partition.finish_object_delete(id, outcome, due);

    for (start_offset, _) in SEALED {
        assert!(holds(&store, start_offset), "segment {start_offset}");
    }
    assert_eq!(
        partition.object_deletes.retired.start_offsets(),
        SEALED.map(|(start_offset, _)| start_offset)
    );
}

/// Another replica stored the `.log` of the first segment with an end that
/// covers the second segment too, and the second segment left this
/// replica's disk later, so its objects wait longer. The delete of the
/// first segment alone then removes offsets 2 and 3, which a consumer that
/// stores offset 1 while the job waits to run still reads.
#[compio::test]
async fn given_a_delete_of_a_wider_stored_log_when_a_consumer_stores_an_offset_below_its_bound_should_keep_the_objects()
 {
    let records = segment_records(RECEIVER_OPS);
    let (_directory, mut partition) = Box::pin(tiered_partition(&records, 0)).await;
    lead(&mut partition);
    let deleter = faulty_deleter();
    let store = faulty_store(&deleter);
    let watermark = Box::pin(upload_wider_segment(&records, store)).await;
    assert_eq!(watermark, SEALED[1].1);
    let (first_start, first_end) = SEALED[0];
    Box::pin(enforce(&mut partition, first_end)).await;
    let _: Option<_> = pass(&mut partition, &deleter, IggyTimestamp::now(), first_end).await;
    Box::pin(enforce(&mut partition, watermark)).await;
    let later = after(IggyTimestamp::now(), grace());
    partition
        .object_deletes
        .retired
        .retire(SEALED[1].0, SEALED[1].1, later);
    let due = past_the_grace_period();
    let (job, scope) = partition
        .begin_object_delete(due, Some(watermark))
        .expect("the delete of the first segment starts");
    assert_eq!(
        job.work,
        ObjectDeleteWork::Delete {
            start_offsets: vec![first_start],
            retry_etags: BTreeMap::new(),
            bound: watermark,
        }
    );

    Box::pin(commit_store(&mut partition, first_end)).await;
    let id = job.id;
    let outcome = deleter.run(job, scope).await;
    partition.finish_object_delete(id, outcome, due);

    assert!(holds(&store.inner, first_start));
}

/// Boot could not load the offset file of the consumer, so the primary does
/// not know what it committed, and a peer may keep segments for it. The
/// primary deletes nothing until the consumer stores an offset again.
#[compio::test]
async fn given_a_consumer_offset_that_did_not_load_when_the_primary_deletes_should_keep_every_object_until_it_stores_again()
 {
    let records = segment_records(RECEIVER_OPS);
    let (_directory, mut partition) = Box::pin(tiered_partition(&records, 0)).await;
    let store = Rc::new(MemoryStore::new());
    while let Some(next) = partition.next_segment_upload() {
        upload_segment(&*store, &layout(), &next).await.unwrap();
        partition.note_segment_uploaded(&next.record);
    }
    let watermark = SEALED[1].1;
    assert!(partition.seed_stranded_consumer_offset(ConsumerKind::Consumer, CONSUMER));
    Box::pin(enforce(&mut partition, watermark)).await;
    lead(&mut partition);
    let deleter = deleter_of(&store);

    Box::pin(delete_passes(&mut partition, &deleter, watermark)).await;

    for (start_offset, _) in SEALED {
        assert!(holds(&store, start_offset), "segment {start_offset}");
    }
    Box::pin(commit_store(&mut partition, watermark)).await;
    Box::pin(delete_passes(&mut partition, &deleter, watermark)).await;
    assert_eq!(store.keys(), Vec::<String>::new());
}

/// Boot could not load the offset file of a consumer group, and metadata
/// then deleted the group. Its id is never used again, so no store or delete
/// of its offset ends the hold, and once the installed catalog retires it,
/// the offset bounds nothing.
#[compio::test]
async fn given_a_group_offset_that_did_not_load_when_its_group_is_retired_should_let_the_primary_delete()
 {
    const GROUP: u32 = 5;
    let records = segment_records(RECEIVER_OPS);
    let (_directory, mut partition) = Box::pin(tiered_partition(&records, 0)).await;
    let store = Rc::new(MemoryStore::new());
    while let Some(next) = partition.next_segment_upload() {
        upload_segment(&*store, &layout(), &next).await.unwrap();
        partition.note_segment_uploaded(&next.record);
    }
    let watermark = SEALED[1].1;
    assert!(partition.seed_stranded_consumer_offset(ConsumerKind::ConsumerGroup, GROUP));
    Box::pin(enforce(&mut partition, watermark)).await;
    lead(&mut partition);
    let deleter = deleter_of(&store);
    let incarnation = partition.created_revision();
    let catalog = |live_group_ids| RetireConsumerGroupOwnersRequest {
        incarnation,
        metadata_op: 1,
        next_group_id: u64::from(GROUP) + 1,
        live_group_ids,
    };

    partition.owner_retirement = Some(catalog(vec![u64::from(GROUP)]));
    Box::pin(delete_passes(&mut partition, &deleter, watermark)).await;
    for (start_offset, _) in SEALED {
        assert!(holds(&store, start_offset), "segment {start_offset}");
    }

    partition.owner_retirement = Some(catalog(Vec::new()));
    Box::pin(delete_passes(&mut partition, &deleter, watermark)).await;
    assert_eq!(store.keys(), Vec::<String>::new());
}
