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

//! A tiered partition's chain crossing a state transfer.

use super::eviction::{KEEP_NOTHING, chain_records, confirm, evict, reboot, store_for_eviction};
use super::floor_eviction::advance_over;
use super::linked_gap_files::{checkpoint, commit_held_through};
use super::peer_log::polled;
use super::remote_poll::{attach, layout};
use super::segment_chain::{PREFIX, tiered_partition};
use super::*;
use crate::read_runtime::{CompioRuntime, ReadRuntime};
use crate::segment_chain::{
    Chain, ChainRecord, HEADER_SIZE, RECORD_SIZE, chain_path, decode_chain,
};
use crate::segment_upload::{SegmentUpload, upload_segment};
use crate::state_transfer::{PartitionInstallError, PartitionStateTransferOffer, TransferSlot};
use crate::tiered_floor::AdvanceTieredFloor;
use crate::{RemoteObjects, SegmentLocation};
use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::LocalBoxFuture;
use iggy_binary_protocol::primitives::cluster::PartitionStoreBlocker;
use iggy_common::PollingStrategy;
use iggy_object_store::{
    MemoryStore, ObjectMeta, ObjectRange, ObjectStore, ObjectStoreError, PutBody, PutOptions,
    SegmentKey, SegmentObject, TierScopeToken,
};
use std::time::Duration;

mod install_chain_validation;
mod journal_remote_replacement;

/// Sealed segments of a partition with [`ORIGIN_OPS`] one-message ops.
const ORIGIN_SEALED: [u64; 3] = [0, 2, 4];

/// An origin whose store holds every sealed segment, and whose first two
/// left the disk.
async fn tiered_origin() -> (tempfile::TempDir, Box<IggyPartition<IggyMessageBus>>) {
    let (directory, origin, _store) = Box::pin(tiered_origin_with_store()).await;
    (directory, origin)
}

/// [`tiered_origin`] with the store it reads from.
async fn tiered_origin_with_store() -> (
    tempfile::TempDir,
    Box<IggyPartition<IggyMessageBus>>,
    Rc<MemoryStore>,
) {
    let (directory, origin) = Box::pin(tiered_partition(&segment_records(ORIGIN_OPS), 0)).await;
    let mut origin = Box::new(origin);
    confirm(&mut origin, &ORIGIN_SEALED);
    let store = Box::pin(store_sealed(&mut origin, directory.path())).await;
    let floor = origin.sealed_segment_record(2).unwrap().end_offset;
    Box::pin(evict(&mut origin, floor, KEEP_NOTHING)).await;
    assert_eq!(
        locations(&origin),
        [
            SegmentLocation::Remote,
            SegmentLocation::Remote,
            SegmentLocation::Local,
            SegmentLocation::Local
        ]
    );
    (directory, origin, store)
}

/// Upload every sealed segment of `partition` from `directory` to a new store
/// that `partition` then reads from.
async fn store_sealed(
    partition: &mut IggyPartition<IggyMessageBus>,
    directory: &Path,
) -> Rc<MemoryStore> {
    let store = Rc::new(MemoryStore::new());
    for start_offset in ORIGIN_SEALED {
        let path = |extension: &str| {
            directory
                .join(format!("{start_offset:020}.{extension}"))
                .to_string_lossy()
                .into_owned()
        };
        let upload = SegmentUpload {
            disk_io: partition.disk_io(),
            prefix: PREFIX,
            record: partition.sealed_segment_record(start_offset).unwrap(),
            log_path: path("log"),
            index_path: path("index"),
        };
        upload_segment(&*store, &layout(), &upload).await.unwrap();
    }
    attach(partition, Rc::clone(&store) as Rc<dyn RemoteObjects>);
    store
}

fn object_key(start_offset: u64, object: SegmentObject) -> String {
    layout().segment_key(&SegmentKey {
        prefix: PREFIX,
        start_offset,
        object,
    })
}

/// Delete the `object` of the segment at `start_offset` from `store`.
async fn lose(store: &MemoryStore, start_offset: u64, object: SegmentObject) {
    let deleted = store
        .delete(&[object_key(start_offset, object)])
        .await
        .unwrap();
    assert!(deleted.is_complete());
}

fn offered(offer: &PartitionStateTransferOffer) -> Vec<u64> {
    offer
        .segments
        .iter()
        .map(|source| source.entry.frontier)
        .collect()
}

/// The advance that confirmed `segment`, as a chain carries it.
const fn advanced(segment: crate::segment_chain::SegmentRecord) -> ChainRecord {
    ChainRecord::Advanced(AdvanceTieredFloor {
        start: segment.start_offset,
        up_to: segment.end_offset,
        hash: segment.hash,
    })
}

/// An empty receiver at the path boot recovery looks in under `root`.
async fn receiver_on_disk(root: &Path) -> (PartitionsConfig, Box<IggyPartition<IggyMessageBus>>) {
    let mut config = repair_config();
    config.path_layout.streams_root = root.to_string_lossy().into_owned();
    let directory = config.get_partition_path(1, 1, 0);
    std::fs::create_dir_all(&directory).unwrap();
    let mut receiver = Box::new(test_partition_with_replicas(3));
    set_offset_dirs_under(&mut receiver, Path::new(&directory));
    receiver.set_partition_dir(directory);
    receiver.log.retire_front().unwrap();
    receiver.install_empty_segment(&config, 0).await.unwrap();
    receiver.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    (config, receiver)
}

fn locations<B: MessageBus>(partition: &IggyPartition<B>) -> Vec<SegmentLocation> {
    partition
        .log
        .segments()
        .iter()
        .map(|segment| segment.location)
        .collect()
}

/// The segments without where their bytes are: a receiver holds none of the
/// bytes of a segment the store has, while the sender may still hold them.
fn extents<B: MessageBus>(partition: &IggyPartition<B>) -> Vec<(u64, u64, u64)> {
    partition
        .log
        .segments()
        .iter()
        .map(|segment| {
            (
                segment.start_offset,
                segment.end_offset,
                segment.size.as_bytes_u64(),
            )
        })
        .collect()
}

fn offered_chain(offer: &PartitionStateTransferOffer) -> Chain {
    decode_chain(&offer.chain.as_ref().unwrap().1).unwrap()
}

/// Queues the install of `offer` with `chain_bytes` in place of its chain.
async fn install_with_chain(
    receiver: &mut IggyPartition<IggyMessageBus>,
    offer: &PartitionStateTransferOffer,
    chain_bytes: &[u8],
) -> Result<(), PartitionInstallError> {
    let staged = Box::pin(stage_install_logs(receiver, offer)).await;
    receiver.queue_state_transfer_install_with_chain(
        offer.commit_op,
        staged,
        &offer.offsets.1,
        Some(chain_bytes),
        0,
    )
}

#[compio::test]
async fn given_a_tiered_origin_when_offering_should_carry_its_chain_and_no_stored_bytes() {
    let (_directory, mut origin) = Box::pin(tiered_origin()).await;

    let offer = Box::pin(serve_offer(&mut origin)).await;

    assert_eq!(
        offered(&offer),
        [6],
        "a segment the store holds sends no bytes, on the sender's disk or not"
    );
    let manifest = offer.manifest();
    assert_eq!(manifest.len(), offer.artifact_count());
    assert_eq!(
        manifest[1].kind,
        consensus::state_manifest::artifact_kind::SEGMENT_CHAIN
    );
    assert!(matches!(
        offer.artifact_at(1),
        Some(crate::state_transfer::PartitionArtifactSource::Chain(_))
    ));
    assert!(matches!(
        offer.artifact_at(2),
        Some(crate::state_transfer::PartitionArtifactSource::Offsets(_))
    ));
    let chain = offered_chain(&offer);
    assert_eq!(chain.prefix, PREFIX);
    let sealed = ORIGIN_SEALED.map(|start| origin.sealed_segment_record(start).unwrap());
    assert_eq!(
        chain.records,
        [
            ChainRecord::Remote(sealed[0]),
            ChainRecord::Remote(sealed[1]),
            // Still on the sender's disk, and remote for the receiver.
            ChainRecord::Remote(sealed[2]),
        ]
    );
}

/// The store holds the segment, so the receiver needs none of its bytes: it
/// starts with the segment remote and reads it from the store.
#[compio::test]
async fn given_a_stored_segment_on_the_senders_disk_when_installed_should_be_remote_on_the_receiver()
 {
    let (_origin_directory, mut origin) = Box::pin(tiered_origin()).await;
    assert_eq!(locations(&origin)[2], SegmentLocation::Local);
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;

    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;

    let remote_front = [
        SegmentLocation::Remote,
        SegmentLocation::Remote,
        SegmentLocation::Remote,
        SegmentLocation::Local,
    ];
    assert_eq!(locations(&receiver), remote_front);
    assert_eq!(extents(&receiver), extents(&origin));
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    assert!(!directory.join(format!("{:020}.log", 4)).exists());
    drop(receiver);

    let rebooted = Box::pin(reboot(&config)).await;
    assert_eq!(locations(&rebooted), remote_front);
}

#[compio::test]
async fn given_only_the_index_is_missing_when_installing_should_replace_overlapping_local_bytes() {
    let (_directory, mut origin, memory) = Box::pin(tiered_origin_with_store()).await;
    assert_eq!(locations(&origin)[2], SegmentLocation::Local);
    let bucket = tempfile::tempdir().unwrap();
    let store = Rc::new(Box::pin(copy_store_to_filesystem(&memory, bucket.path())).await);
    let index_key = object_key(4, SegmentObject::Index);
    assert!(
        store
            .delete(std::slice::from_ref(&index_key))
            .await
            .unwrap()
            .is_complete()
    );
    attach(&mut origin, store.clone());
    let offer = Box::pin(serve_offer(&mut origin)).await;
    assert_eq!(offered(&offer), [6]);

    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;
    Box::pin(commit_records(&mut receiver, 1, &segment_records(5))).await;
    let log = config.get_messages_path(1, 1, 0, 0);
    assert_eq!(receiver.log.active_segment().end_offset, 4);
    assert!(Path::new(&log).exists());
    attach(&mut receiver, store.clone());

    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;

    assert!(!Path::new(&log).exists());
    assert_eq!(locations(&receiver)[2], SegmentLocation::Remote);
    assert_eq!(extents(&receiver), extents(&origin));
    let poll = Box::pin(polled(&mut receiver, PollingStrategy::offset(4), 1)).await;
    assert_eq!((poll.0, poll.1), (Some(4), 1));

    let records = [receiver.sealed_segment_record(4).unwrap()];
    let layout = layout();
    let inspection_store = Rc::new(iggy_object_store::FsStore::foreign(bucket.path()));
    let check =
        || crate::inspection::verify_remote_segments(&inspection_store, &layout, PREFIX, &records);
    let index_path = bucket.path().join(&index_key);
    let log_path = bucket.path().join(object_key(4, SegmentObject::Log));
    let before = std::fs::read(&log_path).unwrap();
    assert_eq!(check().await.unwrap(), 1);
    assert!(!index_path.exists());
    assert_eq!(std::fs::read(&log_path).unwrap(), before);

    let mut damaged = before;
    *damaged.last_mut().unwrap() ^= 1;
    std::fs::write(&log_path, damaged).unwrap();
    assert!(matches!(
        check().await,
        Err(crate::inspection::RemoteMismatch::IndexRebuild {
            start_offset: 4,
            ..
        })
    ));
    assert!(!index_path.exists());
}

#[compio::test]
async fn given_an_evicted_segment_lost_from_the_store_when_installing_should_keep_overlapping_local_bytes()
 {
    let records = segment_records(ORIGIN_OPS);
    let (directory, mut origin) = Box::pin(tiered_partition(&records, 0)).await;
    confirm(&mut origin, &ORIGIN_SEALED);
    let store = Box::pin(store_sealed(&mut origin, directory.path())).await;
    Box::pin(evict(&mut origin, 3, KEEP_NOTHING)).await;
    assert_eq!(locations(&origin)[1], SegmentLocation::Remote);
    assert!(!directory.path().join(format!("{:020}.log", 2)).exists());

    let key = object_key(2, SegmentObject::Log);
    let meta = ObjectStore::head(&*store, &key).await.unwrap();
    let bytes = ObjectStore::get_range(&*store, &key, 0..meta.size)
        .await
        .unwrap()
        .bytes;
    lose(&store, 2, SegmentObject::Log).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    assert_eq!(offered(&offer), [6]);

    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_with_wal(root.path(), &records[..3])).await;
    assert_eq!(receiver.log.segments().len(), 1);
    assert_eq!(receiver.log.active_segment().end_offset, 2);
    attach(&mut receiver, Rc::clone(&store) as Rc<dyn RemoteObjects>);
    let log = config.get_messages_path(1, 1, 0, 0);
    let original = std::fs::read(&log).unwrap();
    let chain = &offer.chain.as_ref().unwrap().1;

    Box::pin(install_with_chain(&mut receiver, &offer, chain))
        .await
        .unwrap();
    let outcome = Box::pin(finish_install_io(&mut receiver)).await;
    assert!(
        Path::new(&log).exists(),
        "install removed the only local bytes overlapping remote segment 2: {outcome:?}"
    );
    assert!(matches!(
        outcome,
        Err(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset: 2 })
    ));
    assert_eq!(std::fs::read(&log).unwrap(), original);
    assert_eq!(receiver.offset_frontier(), 3);
    assert_eq!(receiver.consensus().commit_min(), 3);
    assert!(receiver.fatal().is_none());
    assert!(
        !Path::new(&config.get_partition_path(1, 1, 0))
            .join(".install-backup")
            .exists()
    );
    let poll = Box::pin(polled(&mut receiver, PollingStrategy::offset(2), 1)).await;
    assert_eq!((poll.0, poll.1), (Some(2), 1));

    store
        .put(
            &key,
            PutBody::from_bytes(bytes),
            &PutOptions {
                metadata: meta.metadata,
                crc32c: meta.crc32c,
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    // A remote record outside the receiver's local range needs no check.
    lose(&store, 4, SegmentObject::Index).await;
    Box::pin(install_with_chain(&mut receiver, &offer, chain))
        .await
        .unwrap();
    Box::pin(finish_install_io(&mut receiver)).await.unwrap();
    assert!(!Path::new(&log).exists());
    assert_eq!(receiver.offset_frontier(), ORIGIN_OPS);
    drop(receiver);

    let mut recovered = Box::pin(super::linked_gap_files::reboot_with(&config, |_| {})).await;
    attach(&mut recovered, store);
    assert_eq!(locations(&recovered)[1], SegmentLocation::Remote);
    let poll = Box::pin(polled(&mut recovered, PollingStrategy::offset(2), 1)).await;
    assert_eq!((poll.0, poll.1), (Some(2), 1));
}

async fn receiver_with_wal(
    root: &Path,
    records: &[Vec<u8>],
) -> (PartitionsConfig, Box<IggyPartition<IggyMessageBus>>) {
    let (config, mut receiver) = Box::pin(receiver_on_disk(root)).await;
    receiver.open_persistence().await.unwrap();
    let persistence = receiver.persistence.as_ref().unwrap().clone();
    for (op, record) in (1..).zip(records) {
        Box::pin(journal_send_record(&mut receiver, op, record)).await;
        receiver.consensus().advance_commit_max(op);
        for _ in 0..8 {
            Box::pin(settle_partition_io(&mut receiver, &config)).await;
            persistence
                .drain_with_timeout(compio::runtime::time::sleep)
                .await
                .unwrap();
            if receiver.consensus().commit_min() == op {
                break;
            }
        }
        assert_eq!(receiver.consensus().commit_min(), op);
    }
    assert!(!receiver.flush_committed_messages(&config).await.unwrap());
    Box::pin(settle_partition_io(&mut receiver, &config)).await;
    (config, receiver)
}

#[compio::test]
async fn given_a_same_length_corrupt_index_when_installing_should_keep_the_local_log() {
    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let chain = &offer.chain.as_ref().unwrap().1;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;
    Box::pin(commit_records(&mut receiver, 1, &segment_records(3))).await;
    attach(&mut receiver, Rc::clone(&store) as Rc<dyn RemoteObjects>);

    let key = object_key(2, SegmentObject::Index);
    let size = ObjectStore::head(&*store, &key).await.unwrap().size;
    let bytes = ObjectStore::get_range(&*store, &key, 0..size)
        .await
        .unwrap()
        .bytes;
    let log = config.get_messages_path(1, 1, 0, 0);
    let original = std::fs::read(&log).unwrap();
    let header_bytes = iggy_binary_protocol::batch::BATCH_HEADER_SIZE as u64;
    let first =
        ObjectStore::get_range(&*store, &object_key(2, SegmentObject::Log), 0..header_bytes)
            .await
            .unwrap();
    let first = iggy_binary_protocol::batch::BatchHeader::decode(&first.bytes).unwrap();
    let mut wrong_position = bytes.to_vec();
    wrong_position[16..24].copy_from_slice(&first.batch_length.to_le_bytes());
    let mut wrong_timestamp = bytes.to_vec();
    wrong_timestamp[8..16].copy_from_slice(&(first.base_timestamp + 1).to_le_bytes());
    let malformed = vec![0xFF; usize::try_from(size).unwrap()];
    for corrupt in [wrong_position, wrong_timestamp, malformed] {
        store
            .put(&key, PutBody::from_bytes(corrupt), &PutOptions::default())
            .await
            .unwrap();

        Box::pin(install_with_chain(&mut receiver, &offer, chain))
            .await
            .unwrap();
        let outcome = Box::pin(finish_install_io(&mut receiver)).await;
        assert!(
            matches!(
                outcome,
                Err(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset: 2 })
            ),
            "{outcome:?}"
        );
        assert_eq!(std::fs::read(&log).unwrap(), original);
        assert_eq!(receiver.offset_frontier(), 3);
        let poll = Box::pin(polled(&mut receiver, PollingStrategy::offset(2), 1)).await;
        assert_eq!((poll.0, poll.1), (Some(2), 1));
    }

    store
        .put(&key, PutBody::from_bytes(bytes), &PutOptions::default())
        .await
        .unwrap();
    Box::pin(install_with_chain(&mut receiver, &offer, chain))
        .await
        .unwrap();
    Box::pin(finish_install_io(&mut receiver)).await.unwrap();
    let local_index = config.get_partition_path(1, 1, 0);
    assert!(
        !Path::new(&local_index)
            .join(format!("{:020}.index", 2))
            .exists()
    );
    let poll = Box::pin(polled(&mut receiver, PollingStrategy::offset(2), 1)).await;
    assert_eq!((poll.0, poll.1), (Some(2), 1));
}

#[derive(Default)]
struct InstallClock(Cell<Duration>);

impl ReadRuntime for InstallClock {
    fn now(&self) -> std::time::Instant {
        CompioRuntime.now() + self.0.get()
    }

    fn sleep(&self, duration: Duration) -> LocalBoxFuture<'_, ()> {
        CompioRuntime.sleep(duration)
    }

    fn spawn(&self, future: LocalBoxFuture<'static, ()>) {
        CompioRuntime.spawn(future);
    }
}

#[derive(Clone, Copy)]
enum FinalHeadFault {
    Etag,
    Size,
    LastModified,
    Elapsed,
}

struct PacedInstallStore {
    store: Rc<MemoryStore>,
    clock: Rc<InstallClock>,
    /// Elapsed time for each completed range of a real replacement.
    range_elapsed: Duration,
    deep_reads_finished: Cell<bool>,
    final_fault: Option<(SegmentObject, FinalHeadFault)>,
}

impl RemoteObjects for PacedInstallStore {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: std::ops::Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        async move {
            self.clock.0.set(self.clock.0.get() + self.range_elapsed);
            if key == object_key(2, SegmentObject::Log) {
                self.deep_reads_finished.set(true);
            }
            ObjectStore::get_range(&*self.store, key, range).await
        }
        .boxed_local()
    }

    fn head<'a>(
        &'a self,
        key: &'a str,
    ) -> LocalBoxFuture<'a, Result<ObjectMeta, ObjectStoreError>> {
        async move {
            let mut meta = ObjectStore::head(&*self.store, key).await?;
            if self.deep_reads_finished.get()
                && let Some((object, fault)) = self.final_fault
                && key == object_key(0, object)
            {
                match fault {
                    FinalHeadFault::Etag => meta.etag.push_str("-new-version"),
                    FinalHeadFault::Size => meta.size += 1,
                    FinalHeadFault::LastModified => meta.last_modified += Duration::from_secs(1),
                    FinalHeadFault::Elapsed => {
                        self.clock
                            .0
                            .set(self.clock.0.get() + Duration::from_secs(31));
                    }
                }
            }
            Ok(meta)
        }
        .boxed_local()
    }
}

fn attach_paced_store(
    receiver: &mut IggyPartition<IggyMessageBus>,
    store: Rc<MemoryStore>,
    elapsed: Duration,
    fault: Option<(SegmentObject, FinalHeadFault)>,
) -> Rc<InstallClock> {
    let clock = Rc::new(InstallClock::default());
    receiver.set_remote_segments(Rc::new(
        crate::RemoteSegments::new(
            Rc::new(PacedInstallStore {
                store,
                clock: Rc::clone(&clock),
                range_elapsed: elapsed,
                deep_reads_finished: Cell::new(false),
                final_fault: fault,
            }),
            layout(),
        )
        .with_runtime(Rc::clone(&clock) as Rc<dyn ReadRuntime>),
    ));
    clock
}

struct ManyReplacementHeads {
    store: MemoryStore,
    clock: Rc<InstallClock>,
    final_heads: Cell<u32>,
}

impl RemoteObjects for ManyReplacementHeads {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: std::ops::Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        ObjectStore::get_range(&self.store, key, range).boxed_local()
    }

    fn head<'a>(
        &'a self,
        key: &'a str,
    ) -> LocalBoxFuture<'a, Result<ObjectMeta, ObjectStoreError>> {
        ObjectStore::head(&self.store, key).boxed_local()
    }

    fn replacement_heads<'a>(
        &'a self,
        log: &'a str,
        index: &'a str,
        _scope: iggy_object_store::TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(ObjectMeta, ObjectMeta), ObjectStoreError>> {
        // Average elapsed time per pair at 40 ms RTT with two slots.
        self.clock
            .0
            .set(self.clock.0.get() + Duration::from_millis(20));
        self.final_heads.set(self.final_heads.get() + 1);
        futures::future::try_join(self.head(log), self.head(index)).boxed_local()
    }
}

#[compio::test]
async fn given_many_healthy_replacements_when_installing_should_allow_progress_past_thirty_seconds()
{
    use crate::segment::Segment;
    use crate::segment_chain::{HashSource, SegmentHasher, SegmentRecord};
    use crate::state_transfer::{ChunkHasher, ConsumerOffsetsWire};
    use crate::{PartitionIoJob, PartitionIoStep};
    use consensus::{StateArtifact, state_manifest::artifact_kind};

    const COUNT: u32 = 2_000;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;
    let clock = Rc::new(InstallClock::default());
    let store = Rc::new(ManyReplacementHeads {
        store: MemoryStore::new(),
        clock: Rc::clone(&clock),
        final_heads: Cell::new(0),
    });
    let mut records = Vec::new();
    let mut local = Vec::new();
    for start in 0..u64::from(COUNT) {
        let log = build_segment_record(receiver.namespace(), start);
        let mut hash = SegmentHasher::default();
        hash.update(&log);
        let mut segment = Segment::new(start, config.segment_size);
        segment.size = IggyByteSize::from(log.len() as u64);
        records.push(ChainRecord::Remote(SegmentRecord::new(
            &segment,
            0,
            hash.finalize(),
            HashSource::CommitPath,
        )));
        local.extend_from_slice(&log);
        let index: Vec<u8> = [start, 0, 0]
            .into_iter()
            .flat_map(u64::to_le_bytes)
            .collect();
        for (object, bytes) in [(SegmentObject::Log, log), (SegmentObject::Index, index)] {
            store
                .store
                .put(
                    &object_key(start, object),
                    PutBody::from_bytes(bytes),
                    &PutOptions::default(),
                )
                .await
                .unwrap();
        }
    }
    let offsets = ConsumerOffsetsWire {
        next_offset: u64::from(COUNT),
        dedup_capacity: receiver.dedup().capacity(),
        ..Default::default()
    }
    .encode();
    let staged = receiver
        .spill_transfer_segment(
            &StateArtifact::for_bytes(artifact_kind::SEGMENT_LOG, 0, &local),
            local,
            None,
        )
        .await
        .unwrap();
    // Seed the receiver with one real disk segment covering all offered ranges.
    receiver
        .queue_state_transfer_install(u64::from(COUNT), vec![staged], &offsets, 0)
        .unwrap();
    Box::pin(finish_install_io(&mut receiver)).await.unwrap();
    let chain = Chain {
        prefix: PREFIX,
        valid_len: (HEADER_SIZE + records.len() * RECORD_SIZE) as u64,
        records,
        torn_tail: false,
    }
    .encode();
    receiver.set_remote_segments(Rc::new(
        crate::RemoteSegments::new(Rc::clone(&store) as Rc<dyn RemoteObjects>, layout())
            .with_runtime(Rc::clone(&clock) as Rc<dyn ReadRuntime>),
    ));
    receiver
        .queue_state_transfer_install_with_chain(
            u64::from(COUNT),
            Vec::new(),
            &offsets,
            Some(&chain),
            0,
        )
        .unwrap();

    let outcome = compio::time::timeout(Duration::from_secs(15), async {
        loop {
            match receiver.resume_io(&config).await {
                PartitionIoStep::Ready(plan) => {
                    let captured = receiver.capture_io(plan, &config).unwrap().unwrap();
                    if matches!(captured.job, PartitionIoJob::RemoveSegment { .. })
                        && clock.0.get() < Duration::from_secs(55)
                    {
                        clock.0.set(clock.0.get() + Duration::from_secs(55));
                    }
                    let result = captured.job.execute().await;
                    receiver.accept_io(captured.identity, result).unwrap();
                }
                PartitionIoStep::Progress => {}
                PartitionIoStep::Pending => {
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                PartitionIoStep::InstallFinished { outcome, .. } => break outcome,
                PartitionIoStep::WireActions(_)
                | PartitionIoStep::Transition(_)
                | PartitionIoStep::PrimaryTransfer(_)
                | PartitionIoStep::ViewApplied { .. }
                | PartitionIoStep::QuarantineFinished(_)
                | PartitionIoStep::TransferReady => panic!("unexpected install continuation"),
            }
        }
    })
    .await
    .unwrap();
    assert!(outcome.is_ok(), "{outcome:?}");
    assert_eq!(store.final_heads.get(), COUNT);
    assert!(clock.0.get() >= Duration::from_secs(95));
    assert_eq!(
        locations(&receiver)[COUNT as usize - 1],
        SegmentLocation::Remote
    );
    let poll = Box::pin(polled(
        &mut receiver,
        PollingStrategy::offset(u64::from(COUNT) - 1),
        1,
    ))
    .await;
    assert_eq!((poll.0, poll.1), (Some(u64::from(COUNT) - 1), 1));
}

#[compio::test]
async fn given_slow_valid_replacement_reads_when_installing_should_start_the_proof_after_them() {
    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let chain = &offer.chain.as_ref().unwrap().1;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;
    Box::pin(commit_records(&mut receiver, 1, &segment_records(3))).await;
    let per_range = Duration::from_secs(3);
    let clock = attach_paced_store(&mut receiver, Rc::clone(&store), per_range, None);

    Box::pin(install_with_chain(&mut receiver, &offer, chain))
        .await
        .unwrap();
    Box::pin(finish_install_io(&mut receiver)).await.unwrap();
    // Two complete log/index pairs advance the clock across several GET deadlines.
    assert_eq!(clock.0.get(), 4 * per_range);
    assert_eq!(receiver.offset_frontier(), ORIGIN_OPS);
    assert!(!Path::new(&config.get_messages_path(1, 1, 0, 0)).exists());
}

#[compio::test]
async fn given_a_changed_or_expired_final_check_when_installing_should_keep_local_bytes() {
    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let chain = &offer.chain.as_ref().unwrap().1;
    for fault in [
        (SegmentObject::Index, FinalHeadFault::Etag),
        (SegmentObject::Index, FinalHeadFault::Size),
        (SegmentObject::Log, FinalHeadFault::LastModified),
        (SegmentObject::Log, FinalHeadFault::Elapsed),
    ] {
        let root = tempfile::tempdir().unwrap();
        let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;
        Box::pin(commit_records(&mut receiver, 1, &segment_records(3))).await;
        let log = config.get_messages_path(1, 1, 0, 0);
        let original = std::fs::read(&log).unwrap();
        drop(attach_paced_store(
            &mut receiver,
            Rc::clone(&store),
            Duration::ZERO,
            Some(fault),
        ));
        Box::pin(install_with_chain(&mut receiver, &offer, chain))
            .await
            .unwrap();
        let outcome = Box::pin(finish_install_io(&mut receiver)).await;
        assert!(
            matches!(
                outcome,
                Err(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset: 0 })
            ),
            "{outcome:?}"
        );
        assert!(receiver.fatal().is_some());
        drop(receiver);
        let directory = config.get_partition_path(1, 1, 0);
        crate::install_backup::recover(Path::new(&directory))
            .await
            .unwrap();
        assert_eq!(std::fs::read(&log).unwrap(), original);
    }
}

struct GatedInstallStore {
    store: Rc<MemoryStore>,
    earlier_sampled: RefCell<Option<oneshot::Sender<()>>>,
    later_gate: RefCell<Option<oneshot::Receiver<()>>>,
}

impl RemoteObjects for GatedInstallStore {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: std::ops::Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        async move {
            let gate = (key == object_key(2, SegmentObject::Index))
                .then(|| self.later_gate.borrow_mut().take())
                .flatten();
            if let Some(gate) = gate {
                gate.await.unwrap();
            }
            let result = ObjectStore::get_range(&*self.store, key, range).await;
            if key == object_key(0, SegmentObject::Log)
                && let Some(sampled) = self.earlier_sampled.borrow_mut().take()
            {
                sampled.send(()).unwrap();
            }
            result
        }
        .boxed_local()
    }

    fn head<'a>(
        &'a self,
        key: &'a str,
    ) -> LocalBoxFuture<'a, Result<ObjectMeta, ObjectStoreError>> {
        ObjectStore::head(&*self.store, key).boxed_local()
    }
}

#[compio::test]
async fn given_a_version_lost_while_deep_checks_run_when_installing_should_keep_the_backup() {
    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let chain = &offer.chain.as_ref().unwrap().1;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;
    Box::pin(commit_records(&mut receiver, 1, &segment_records(3))).await;
    let (sampled, first_sample) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    attach(
        &mut receiver,
        Rc::new(GatedInstallStore {
            store: Rc::clone(&store),
            earlier_sampled: RefCell::new(Some(sampled)),
            later_gate: RefCell::new(Some(gate)),
        }),
    );
    Box::pin(install_with_chain(&mut receiver, &offer, chain))
        .await
        .unwrap();
    let log = config.get_messages_path(1, 1, 0, 0);
    let original = std::fs::read(&log).unwrap();

    let advance = async {
        first_sample.await.unwrap();
        server_common::yield_to_reactor().await;
        lose(&store, 0, SegmentObject::Log).await;
        release.send(()).unwrap();
    };
    let (outcome, ()) = compio::time::timeout(
        Duration::from_secs(2),
        futures::future::join(Box::pin(finish_install_io(&mut receiver)), advance),
    )
    .await
    .unwrap();
    assert!(
        matches!(
            outcome,
            Err(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset: 0 })
        ),
        "{outcome:?}"
    );
    assert!(receiver.fatal().is_some());
    drop(receiver);
    let directory = config.get_partition_path(1, 1, 0);
    crate::install_backup::recover(Path::new(&directory))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&log).unwrap(), original);
}

struct CancelledCheckStore {
    store: Rc<MemoryStore>,
    recheck: bool,
    reached: RefCell<Option<oneshot::Sender<()>>>,
    release: RefCell<Option<oneshot::Receiver<()>>>,
}

impl CancelledCheckStore {
    async fn hold_once(&self) {
        let gate = self.release.borrow_mut().take();
        if let Some(gate) = gate {
            self.reached.borrow_mut().take().unwrap().send(()).unwrap();
            let _ = gate.await;
        }
    }
}

impl RemoteObjects for CancelledCheckStore {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: std::ops::Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        ObjectStore::get_range(&*self.store, key, range).boxed_local()
    }

    fn head<'a>(
        &'a self,
        key: &'a str,
    ) -> LocalBoxFuture<'a, Result<ObjectMeta, ObjectStoreError>> {
        async move {
            if !self.recheck {
                self.hold_once().await;
            }
            ObjectStore::head(&*self.store, key).await
        }
        .boxed_local()
    }

    fn replacement_heads<'a>(
        &'a self,
        log: &'a str,
        index: &'a str,
        _scope: iggy_object_store::TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(ObjectMeta, ObjectMeta), ObjectStoreError>> {
        async move {
            if self.recheck {
                self.hold_once().await;
            }
            futures::future::try_join(self.head(log), self.head(index)).await
        }
        .boxed_local()
    }
}

#[compio::test]
async fn given_a_cancelled_isolated_remote_check_when_retrying_should_finish_without_leaving_a_backup()
 {
    let (_origin, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let chain = &offer.chain.as_ref().unwrap().1;
    for (with_wal, recheck, lose_object) in [
        (false, false, false),
        (false, true, false),
        (true, false, false),
        (true, true, false),
        (true, true, true),
    ] {
        let root = tempfile::tempdir().unwrap();
        let records = segment_records(3);
        let (config, mut receiver) = if with_wal {
            Box::pin(receiver_with_wal(root.path(), &records)).await
        } else {
            let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;
            Box::pin(commit_records(&mut receiver, 1, &records)).await;
            (config, receiver)
        };
        let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
        let backup = directory.join(".install-backup");
        let original = config.get_messages_path(1, 1, 0, 0);
        let old_bytes = std::fs::read(&original).unwrap();
        let (reached, waiting) = oneshot::channel();
        let (release, gate) = oneshot::channel();
        attach(
            &mut receiver,
            Rc::new(CancelledCheckStore {
                store: Rc::clone(&store),
                recheck,
                reached: RefCell::new(Some(reached)),
                release: RefCell::new(Some(gate)),
            }),
        );
        let staged = Box::pin(stage_install_logs(&mut receiver, &offer)).await;
        match compio::time::timeout(
            Duration::from_secs(3),
            futures::future::select(
                Box::pin(receiver.install_state_transfer_with_chain(
                    &config,
                    offer.commit_op,
                    staged,
                    &offer.offsets.1,
                    Some(chain),
                )),
                waiting,
            ),
        )
        .await
        .unwrap()
        {
            futures::future::Either::Right((Ok(()), attempt)) => drop(attempt),
            futures::future::Either::Left(_) | futures::future::Either::Right((Err(_), _)) => {
                panic!("install completed before the remote check could be cancelled")
            }
        }
        assert!(backup.is_dir());
        assert_eq!(Path::new(&original).is_file(), !recheck);
        assert!(
            receiver.read_history_is_changing(),
            "lost transition: with_wal={with_wal}, recheck={recheck}",
        );
        if let Some(wal) = &receiver.persistence {
            assert!(!wal.has_capacity(1_024));
        }
        if lose_object {
            lose(&store, 0, SegmentObject::Index).await;
        }
        let _ = release.send(());
        let staged = Box::pin(stage_install_logs(&mut receiver, &offer)).await;
        let outcome = Box::pin(receiver.install_state_transfer_with_chain(
            &config,
            offer.commit_op,
            staged,
            &offer.offsets.1,
            Some(chain),
        ))
        .await;
        if lose_object {
            assert!(matches!(
                outcome,
                Err(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset: 0 })
            ));
            assert!(receiver.fatal().is_some());
            assert!(backup.is_dir());
            drop(receiver);
            crate::install_backup::recover(&directory).await.unwrap();
            assert_eq!(std::fs::read(&original).unwrap(), old_bytes);
            assert!(!backup.exists());
            continue;
        }
        assert_eq!(outcome.unwrap().applied_commit_op, offer.commit_op);
        assert!(!receiver.read_history_is_changing());
        if let Some(wal) = &receiver.persistence {
            assert!(wal.has_capacity(1_024));
            assert_eq!(wal.checkpoint_op(), offer.commit_op);
        }
        drop(receiver);
        assert!(!backup.exists());
        crate::install_backup::recover(&directory).await.unwrap();
        assert!(!Path::new(&original).exists());
        let recovered = Box::pin(reboot(&config)).await;
        assert_eq!(recovered.log.active_segment().start_offset, 6);
    }
}

async fn stage_install_logs<B: MessageBus>(
    receiver: &mut IggyPartition<B>,
    offer: &PartitionStateTransferOffer,
) -> Vec<crate::state_transfer::StagedSegmentMeta> {
    let mut staged = Vec::with_capacity(offer.segments.len());
    for source in &offer.segments {
        let mut bytes = std::fs::read(&source.log_path).unwrap();
        bytes.truncate(usize::try_from(source.entry.len).unwrap());
        staged.push(
            receiver
                .spill_transfer_segment(&source.entry, bytes, None)
                .await
                .unwrap(),
        );
    }
    staged
}

#[compio::test]
async fn given_a_cancelled_install_during_wal_drain_when_retrying_should_release_the_drain() {
    let (_origin, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let chain = &offer.chain.as_ref().unwrap().1;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) =
        Box::pin(receiver_with_wal(root.path(), &segment_records(3))).await;
    attach(&mut receiver, store);
    let wal = receiver.persistence.as_ref().unwrap().clone();
    wal.sync();
    // Keep the queued sync from running until the first install is cancelled.
    assert!(wal.start());
    let writer = Rc::clone(&wal).run();
    let staged = Box::pin(stage_install_logs(&mut receiver, &offer)).await;
    {
        let mut install = Box::pin(receiver.install_state_transfer_with_chain(
            &config,
            offer.commit_op,
            staged.clone(),
            &offer.offsets.1,
            Some(chain),
        ));
        assert!(futures::poll!(&mut install).is_pending());
    }
    assert!(!wal.has_capacity(1_024));
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    assert!(!directory.join(".install-backup").exists());
    writer.await;
    let outcome = Box::pin(receiver.install_state_transfer_with_chain(
        &config,
        offer.commit_op,
        staged,
        &offer.offsets.1,
        Some(chain),
    ))
    .await
    .unwrap();
    assert_eq!(outcome.applied_commit_op, offer.commit_op);
    assert!(wal.has_capacity(1_024));
    assert!(!directory.join(".install-backup").exists());
}

#[compio::test]
async fn given_a_cancelled_install_during_wal_reset_when_retrying_should_finish_the_swap() {
    let (_origin, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let chain = &offer.chain.as_ref().unwrap().1;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) =
        Box::pin(receiver_with_wal(root.path(), &segment_records(3))).await;
    attach(&mut receiver, store);
    let wal = receiver.persistence.as_ref().unwrap().clone();
    let staged = Box::pin(stage_install_logs(&mut receiver, &offer)).await;
    {
        let mut install = Box::pin(receiver.install_state_transfer_with_chain(
            &config,
            offer.commit_op,
            staged,
            &offer.offsets.1,
            Some(chain),
        ));
        compio::time::timeout(
            Duration::from_secs(3),
            futures::future::poll_fn(|cx| {
                use std::future::Future as _;
                use std::task::Poll;
                assert!(install.as_mut().poll(cx).is_pending());
                if wal.head() == offer.commit_op && !wal.is_written_through(offer.commit_op) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }),
        )
        .await
        .unwrap();
    }
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let backup = directory.join(".install-backup");
    assert!(backup.exists());
    assert!(!wal.has_capacity(1_024));
    let staged = Box::pin(stage_install_logs(&mut receiver, &offer)).await;
    let retry = Box::pin(receiver.install_state_transfer_with_chain(
        &config,
        offer.commit_op,
        staged,
        &offer.offsets.1,
        Some(chain),
    ))
    .await
    .unwrap();
    assert_eq!(retry.applied_commit_op, offer.commit_op);
    assert!(wal.has_capacity(1_024));
    assert_eq!(wal.checkpoint_op(), offer.commit_op);
    assert!(!backup.exists());
}

/// Checkpoint through `commit_op`: a checkpoint is what lets a rebooted
/// replica see which ops committed.
async fn checkpoint_through(
    receiver: &mut IggyPartition<IggyMessageBus>,
    config: &PartitionsConfig,
    commit_op: u64,
) {
    let wal = Rc::clone(receiver.persistence.as_ref().unwrap());
    wal.request_checkpoint();
    assert!(receiver.checkpoint_persistence(config).await.is_some());
    for _ in 0..8 {
        Box::pin(settle_partition_io(receiver, config)).await;
        wal.drain_with_timeout(compio::runtime::time::sleep)
            .await
            .unwrap();
        receiver.drive_persistence().await;
        if wal.checkpoint_op() == commit_op {
            break;
        }
    }
    assert_eq!(wal.checkpoint_op(), commit_op);
}

async fn cancel_after_unlink(install: impl std::future::Future, path: &Path) {
    use std::task::Poll;

    assert!(path.is_file());
    let mut install = std::pin::pin!(install);
    compio::time::timeout(
        Duration::from_secs(3),
        futures::future::poll_fn(|cx| {
            assert!(
                install.as_mut().poll(cx).is_pending(),
                "install finished before cancellation"
            );
            if path.try_exists().unwrap() {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        }),
    )
    .await
    .unwrap();
}

/// An isolated install cancelled after its first unlink still owns the
/// staging names a new attempt reuses, so the new offer must not take over.
/// The partition keeps that swap, with its WAL held, until boot recovery
/// restores the backup.
#[compio::test]
async fn given_a_cancelled_segment_removal_when_retrying_should_wait_for_recovery() {
    Box::pin(retry_remote_after_cancelled_install(true)).await;
}

#[compio::test]
async fn given_a_cancelled_local_wal_install_when_a_remote_offer_arrives_should_preserve_the_original_backup()
 {
    Box::pin(retry_remote_after_cancelled_install(false)).await;
}

async fn retry_remote_after_cancelled_install(first_is_remote: bool) {
    let (_origin, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let chain = &offer.chain.as_ref().unwrap().1;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) =
        Box::pin(receiver_with_wal(root.path(), &segment_records(3))).await;
    attach(&mut receiver, Rc::clone(&store) as Rc<dyn RemoteObjects>);
    Box::pin(checkpoint_through(&mut receiver, &config, 3)).await;
    let wal = receiver.persistence.as_ref().unwrap().clone();
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let backup = directory.join(".install-backup");
    let original = config.get_messages_path(1, 1, 0, 0);
    let old_bytes = std::fs::read(&original).unwrap();
    let receipt_path = receiver.retry_checkpoint_path(3).unwrap();
    let receipt = std::fs::read(&receipt_path).unwrap();
    let old_checksum = wal.checksum(3).unwrap();
    let original_poll = Box::pin(polled(&mut receiver, PollingStrategy::offset(0), 3)).await;
    let donor_root = tempfile::tempdir().unwrap();
    let local_offer = if first_is_remote {
        None
    } else {
        let (_, mut donor) =
            Box::pin(receiver_with_wal(donor_root.path(), &segment_records(5))).await;
        let offer = Box::pin(serve_offer(&mut donor)).await;
        assert!(offer.chain.is_none());
        Some(offer)
    };
    let first = local_offer.as_ref().unwrap_or(&offer);
    let staged = Box::pin(stage_install_logs(&mut receiver, first)).await;
    Box::pin(cancel_after_unlink(
        receiver.install_state_transfer_with_chain(
            &config,
            first.commit_op,
            staged,
            &first.offsets.1,
            first.chain.as_ref().map(|chain| chain.1.as_slice()),
        ),
        Path::new(&original),
    ))
    .await;
    assert!(backup.is_dir());
    assert!(
        receiver.read_history_is_changing(),
        "lost the cancelled swap"
    );
    assert!(!wal.has_capacity(1_024));

    let staged = Box::pin(stage_install_logs(&mut receiver, &offer)).await;
    let retry = Box::pin(receiver.install_state_transfer_with_chain(
        &config,
        offer.commit_op,
        staged,
        &offer.offsets.1,
        Some(chain),
    ))
    .await;
    assert!(
        matches!(retry, Err(PartitionInstallError::SwapIo { .. })),
        "a new offer took over the unfinished swap: {retry:?}"
    );
    assert!(receiver.read_history_is_changing());
    assert!(
        receiver.fatal().is_none(),
        "refusing the retry must not fence the old install"
    );
    assert!(!wal.has_capacity(1_024));
    assert!(backup.is_dir());
    drop(wal);
    drop(receiver);

    crate::install_backup::recover(&directory).await.unwrap();
    assert_eq!(std::fs::read(&original).unwrap(), old_bytes);
    assert_eq!(std::fs::read(receipt_path).unwrap(), receipt);
    let mut recovered = Box::pin(super::linked_gap_files::reboot_with(&config, |_| {})).await;
    assert_eq!(recovered.persistence.as_ref().unwrap().checkpoint_op(), 3);
    assert_eq!(recovered.consensus().commit_min(), 3);
    assert_eq!(
        recovered.persistence.as_ref().unwrap().checksum(3),
        Some(old_checksum)
    );
    let poll = Box::pin(polled(&mut recovered, PollingStrategy::offset(0), 3)).await;
    assert_eq!((poll.0, poll.1), (Some(2), 3));
    assert_eq!(poll, original_poll);
    attach(&mut recovered, store);
    let staged = Box::pin(stage_install_logs(&mut recovered, &offer)).await;
    let retried = Box::pin(recovered.install_state_transfer_with_chain(
        &config,
        offer.commit_op,
        staged,
        &offer.offsets.1,
        Some(chain),
    ))
    .await
    .unwrap();
    assert_eq!(retried.applied_commit_op, offer.commit_op);
    assert!(!backup.exists());
    let poll = Box::pin(polled(&mut recovered, PollingStrategy::offset(2), 1)).await;
    assert_eq!((poll.0, poll.1), (Some(2), 1));
}

/// Stop the install after it removes the old offset. The directory at the
/// incoming offset's name will make the remaining rename fail on retry.
async fn cancelled_offset_swap(
    root: &Path,
) -> (PartitionsConfig, Box<IggyPartition<IggyMessageBus>>, String) {
    use crate::state_transfer::ConsumerOffsetsWire;

    let (config, mut receiver) = Box::pin(receiver_on_disk(root)).await;
    let old = receiver
        .persisted_offset_path(ConsumerKind::Consumer, 1)
        .unwrap();
    persist_offset(&old, 0, true).await.unwrap();
    let incoming = receiver
        .persisted_offset_path(ConsumerKind::Consumer, 2)
        .unwrap();
    let offsets = ConsumerOffsetsWire {
        dedup_capacity: consensus::CLIENTS_TABLE_MAX,
        next_offset: 1,
        consumers: vec![(2, 0)],
        ..Default::default()
    }
    .encode();
    Box::pin(cancel_after_unlink(
        receiver.install_state_transfer(&config, 1, Vec::new(), &offsets),
        Path::new(&old),
    ))
    .await;
    std::fs::create_dir(&incoming).unwrap();
    (config, receiver, incoming)
}

#[compio::test]
async fn given_a_cancelled_offset_swap_when_recovery_fails_should_report_the_unserviceable_partition()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver, _) = Box::pin(cancelled_offset_swap(root.path())).await;
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    std::fs::create_dir(directory.join("blocked.log")).unwrap();
    let older = crate::state_transfer::ConsumerOffsetsWire {
        dedup_capacity: consensus::CLIENTS_TABLE_MAX,
        ..Default::default()
    }
    .encode();
    let error = receiver
        .install_state_transfer(&config, 0, Vec::new(), &older)
        .await
        .unwrap_err();
    assert!(!receiver.log.has_segments());
    assert!(
        matches!(
            error,
            PartitionInstallError::ConvergeFailed { frontier: 1, .. }
        ),
        "{error:?}"
    );
}

#[compio::test]
async fn given_a_cancelled_offset_swap_when_recovery_sweeps_staging_should_require_a_fresh_pull() {
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver, incoming) = Box::pin(cancelled_offset_swap(root.path())).await;
    let (_donor, mut donor) = Box::pin(partition_with_sealed_segments(&segment_records(2))).await;
    let offer = Box::pin(serve_offer(&mut donor)).await;
    let staged = Box::pin(stage_install_logs(&mut receiver, &offer)).await;
    let path = staged[0].log_staging.clone();
    assert!(path.is_file());
    let error = Box::pin(receiver.install_state_transfer(
        &config,
        offer.commit_op,
        staged,
        &offer.offsets.1,
    ))
    .await
    .unwrap_err();
    assert!(
        matches!(&error, PartitionInstallError::OffsetPersistence { path, .. } if *path == incoming),
        "{error:?}"
    );
    assert!(!path.try_exists().unwrap());
    assert!(receiver.log.has_segments());

    std::fs::remove_dir(incoming).unwrap();
    let fresh = Box::pin(stage_install_logs(&mut receiver, &offer)).await;
    let retry = Box::pin(receiver.install_state_transfer(
        &config,
        offer.commit_op,
        fresh,
        &offer.offsets.1,
    ))
    .await
    .unwrap();
    assert_eq!(retry.applied_commit_op, offer.commit_op);
    let poll = Box::pin(polled(&mut receiver, PollingStrategy::offset(0), 2)).await;
    assert_eq!((poll.0, poll.1), (Some(1), 2));
}

#[compio::test]
async fn given_a_lost_remote_replacement_after_wal_reset_when_recovering_should_restore_the_old_checkpoint()
 {
    Box::pin(assert_late_failure_restores_checkpoint(false)).await;
}

#[cfg(unix)]
#[compio::test]
async fn given_a_restored_fs_object_after_validation_when_installing_should_keep_the_old_checkpoint()
 {
    Box::pin(assert_late_failure_restores_checkpoint(true)).await;
}

async fn assert_late_failure_restores_checkpoint(replace_object: bool) {
    use consensus::StateTransferStage;
    use journal::superblock::SuperblockContents;

    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let chain = &offer.chain.as_ref().unwrap().1;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) =
        Box::pin(receiver_with_wal(root.path(), &segment_records(3))).await;
    Box::pin(checkpoint_through(&mut receiver, &config, 3)).await;
    let wal = receiver.persistence.as_ref().unwrap().clone();
    let old_receipt = receiver.retry_checkpoint_path(3).unwrap();
    let new_receipt = receiver.retry_checkpoint_path(offer.commit_op).unwrap();
    let original_receipt = std::fs::read(&old_receipt).unwrap();
    let directory = config.get_partition_path(1, 1, 0);
    let log = config.get_messages_path(1, 1, 0, 0);
    let original = std::fs::read(&log).unwrap();
    let superblock = Rc::new(PingPongSuperblock::open(&directory).await.unwrap());
    let mut original_state = receiver.consensus().vsr_state(0, 0);
    original_state.offset_frontier = 3;
    original_state.offset_reserved = 3;
    superblock.write(&original_state.to_bytes()).await.unwrap();
    receiver.set_superblock(Rc::clone(&superblock), Some(&original_state));

    let fs_root = tempfile::tempdir().unwrap();
    let objects: Rc<dyn RemoteObjects> = if replace_object {
        Rc::new(copy_store_to_filesystem(&store, fs_root.path()).await)
    } else {
        Rc::clone(&store) as Rc<dyn RemoteObjects>
    };
    attach(&mut receiver, objects);
    receiver.consensus().begin_state_transfer_await();
    receiver
        .consensus()
        .set_state_transfer_stage(StateTransferStage::Fetching);
    receiver
        .consensus()
        .set_state_transfer_stage(StateTransferStage::Installing);
    Box::pin(install_with_chain(&mut receiver, &offer, chain))
        .await
        .unwrap();
    Box::pin(drive_through_final_frontier(&mut receiver, &config)).await;
    assert_eq!(wal.checkpoint_op(), offer.commit_op);
    assert!(new_receipt.exists());
    assert!(!Path::new(&log).exists());
    let SuperblockContents::Present(bytes) = superblock.read_latest().await.unwrap() else {
        panic!("new frontier was not written");
    };
    assert_eq!(
        consensus::VsrState::try_from(bytes.as_slice())
            .unwrap()
            .offset_frontier,
        ORIGIN_OPS
    );
    if replace_object {
        replace_with_bad_object(fs_root.path());
    } else {
        lose(&store, 0, SegmentObject::Index).await;
    }
    Box::pin(assert_install_recheck_refused(&mut receiver, &config)).await;
    drop(wal);
    drop(receiver);
    drop(superblock);

    crate::install_backup::recover(Path::new(&directory))
        .await
        .unwrap();
    assert_eq!(std::fs::read(&log).unwrap(), original);
    assert_eq!(std::fs::read(&old_receipt).unwrap(), original_receipt);
    assert!(!new_receipt.exists());
    let SuperblockContents::Present(bytes) = PingPongSuperblock::inspect(Path::new(&directory))
        .await
        .unwrap()
    else {
        panic!("old frontier was not restored");
    };
    assert_eq!(
        consensus::VsrState::try_from(bytes.as_slice()).unwrap(),
        original_state
    );
    let mut recovered = Box::pin(super::linked_gap_files::reboot_with(&config, |_| {})).await;
    assert_eq!(recovered.persistence.as_ref().unwrap().checkpoint_op(), 3);
    assert_eq!(recovered.consensus().commit_min(), 3);
    let poll = Box::pin(polled(&mut recovered, PollingStrategy::offset(2), 1)).await;
    assert_eq!((poll.0, poll.1), (Some(2), 1));
}

async fn assert_install_recheck_refused(
    receiver: &mut IggyPartition<IggyMessageBus>,
    config: &PartitionsConfig,
) {
    use crate::PartitionIoStep;
    use consensus::StateTransferStage;

    assert!(matches!(
        receiver.resume_io(config).await,
        PartitionIoStep::Progress
    ));
    assert!(matches!(
        receiver.resume_io(config).await,
        PartitionIoStep::Pending
    ));
    assert!(receiver.read_history_is_changing());
    assert!(receiver.consensus().is_transferring());
    assert!(!receiver.serves_state_transfer());
    assert!(matches!(
        Box::pin(finish_install_io(receiver)).await,
        Err(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset: 0 })
    ));
    assert!(receiver.fatal().is_some());
    receiver
        .consensus()
        .set_state_transfer_stage(StateTransferStage::Idle);
    assert!(!receiver.serves_state_transfer());
}

async fn drive_through_final_frontier(
    receiver: &mut IggyPartition<IggyMessageBus>,
    config: &PartitionsConfig,
) {
    use crate::{PartitionIoContinuation, PartitionIoStep};

    let mut frontier_writes = 0;
    compio::time::timeout(Duration::from_secs(5), async {
        loop {
            assert!(receiver.read_history_is_changing());
            assert!(receiver.consensus().is_transferring());
            assert!(!receiver.serves_state_transfer());
            match receiver.resume_io(config).await {
                PartitionIoStep::Ready(plan) => {
                    Box::pin(execute_partition_io_plan(receiver, config, plan)).await;
                    if plan.continuation == PartitionIoContinuation::Superblock {
                        frontier_writes += 1;
                        if frontier_writes == 2 {
                            break;
                        }
                    }
                }
                PartitionIoStep::Pending => {
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                PartitionIoStep::Progress => {}
                PartitionIoStep::WireActions(_)
                | PartitionIoStep::Transition(_)
                | PartitionIoStep::PrimaryTransfer(_)
                | PartitionIoStep::ViewApplied { .. }
                | PartitionIoStep::QuarantineFinished(_)
                | PartitionIoStep::TransferReady
                | PartitionIoStep::InstallFinished { .. } => {
                    panic!("install finished before the final frontier write");
                }
            }
        }
    })
    .await
    .unwrap();
}

async fn copy_store_to_filesystem(store: &MemoryStore, root: &Path) -> iggy_object_store::FsStore {
    let target = iggy_object_store::FsStore::new(root);
    for start in ORIGIN_SEALED {
        for object in [SegmentObject::Log, SegmentObject::Index] {
            let key = object_key(start, object);
            let meta = ObjectStore::head(store, &key).await.unwrap();
            let object = ObjectStore::get_range(store, &key, 0..meta.size)
                .await
                .unwrap();
            target
                .put(
                    &key,
                    PutBody::from_bytes(object.bytes),
                    &PutOptions {
                        metadata: meta.metadata,
                        ..PutOptions::default()
                    },
                )
                .await
                .unwrap();
        }
    }
    target
}

fn replace_with_bad_object(root: &Path) {
    let path = root.join(object_key(0, SegmentObject::Log));
    let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
    let mut bytes = std::fs::read(&path).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    let replacement = root.join("replacement");
    std::fs::write(&replacement, bytes).unwrap();
    std::fs::File::open(&replacement)
        .unwrap()
        .set_modified(modified)
        .unwrap();
    std::fs::rename(replacement, path).unwrap();
}

#[compio::test]
async fn given_a_proof_expiring_after_unlink_when_finishing_should_keep_a_recoverable_backup() {
    use crate::io::TransferFileJob;
    use crate::{PartitionIoContinuation, PartitionIoJob, PartitionIoStep};

    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let chain = &offer.chain.as_ref().unwrap().1;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;
    Box::pin(commit_records(&mut receiver, 1, &segment_records(3))).await;
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let log = config.get_messages_path(1, 1, 0, 0);
    let original = std::fs::read(&log).unwrap();
    let clock = Rc::new(InstallClock::default());
    let remote = crate::RemoteSegments::new(Rc::clone(&store) as Rc<dyn RemoteObjects>, layout())
        .with_runtime(Rc::clone(&clock) as Rc<dyn ReadRuntime>);
    receiver.set_remote_segments(Rc::new(remote));
    Box::pin(install_with_chain(&mut receiver, &offer, chain))
        .await
        .unwrap();

    let captured = compio::time::timeout(Duration::from_secs(2), async {
        loop {
            match receiver.resume_io(&config).await {
                PartitionIoStep::Ready(plan) => {
                    assert_eq!(plan.continuation, PartitionIoContinuation::Install);
                    let captured = receiver.capture_io(plan, &config).unwrap().unwrap();
                    if matches!(
                        captured.job,
                        PartitionIoJob::Transfer(TransferFileJob::Backup { begin: false, .. })
                    ) {
                        break captured;
                    }
                    let result = captured.job.execute().await;
                    receiver.accept_io(captured.identity, result).unwrap();
                }
                PartitionIoStep::Pending => {
                    compio::time::sleep(Duration::from_millis(1)).await;
                }
                PartitionIoStep::Progress => {}
                PartitionIoStep::WireActions(_)
                | PartitionIoStep::Transition(_)
                | PartitionIoStep::PrimaryTransfer(_)
                | PartitionIoStep::ViewApplied { .. }
                | PartitionIoStep::QuarantineFinished(_)
                | PartitionIoStep::TransferReady
                | PartitionIoStep::InstallFinished { .. } => {
                    panic!("install ended before backup retirement");
                }
            }
        }
    })
    .await
    .unwrap();
    assert!(!Path::new(&log).exists());
    let backup_log = directory
        .join(".install-backup")
        .join(format!("{:020}.log", 0));
    assert_eq!(std::fs::read(&backup_log).unwrap(), original);
    clock.0.set(Duration::from_secs(120));
    let result = captured.job.execute().await;
    receiver.accept_io(captured.identity, result).unwrap();
    assert!(matches!(
        Box::pin(finish_install_io(&mut receiver)).await,
        Err(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset: 0 })
    ));
    assert!(receiver.fatal().is_some());
    assert_eq!(std::fs::read(&backup_log).unwrap(), original);
    drop(receiver);

    crate::install_backup::recover(&directory).await.unwrap();
    assert_eq!(std::fs::read(&log).unwrap(), original);
    let mut recovered = Box::pin(reboot(&config)).await;
    set_offset_dirs_under(&mut recovered, &directory);
    attach(&mut recovered, store);
    Box::pin(install_with_chain(&mut recovered, &offer, chain))
        .await
        .unwrap();
    Box::pin(finish_install_io(&mut recovered)).await.unwrap();
    assert!(!backup_log.exists());
    let poll = Box::pin(polled(&mut recovered, PollingStrategy::offset(2), 1)).await;
    assert_eq!((poll.0, poll.1), (Some(2), 1));
}

/// A floor advance once matched the segment, and the store has since lost
/// it. The sender still holds the bytes, so they travel, with the advance
/// that lets the receiver evict the segment once the store holds it again.
#[compio::test]
async fn given_a_stored_segment_missing_from_the_store_when_installed_should_keep_its_log() {
    let (origin_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    lose(&store, 4, SegmentObject::Log).await;

    let offer = Box::pin(serve_offer(&mut origin)).await;

    assert_eq!(offered(&offer), [4, 6]);
    let sealed = ORIGIN_SEALED.map(|start| origin.sealed_segment_record(start).unwrap());
    assert_eq!(
        offered_chain(&offer).records,
        [
            ChainRecord::Remote(sealed[0]),
            ChainRecord::Remote(sealed[1]),
            ChainRecord::Sealed(sealed[2]),
            advanced(sealed[2]),
        ]
    );
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;
    attach(&mut receiver, Rc::clone(&store) as Rc<dyn RemoteObjects>);
    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;
    assert_eq!(locations(&receiver), locations(&origin));

    let log = config.get_messages_path(1, 1, 0, 4);
    let directory = config.get_partition_path(1, 1, 0);
    let before = chain_records(Path::new(&directory)).await;
    Box::pin(evict(&mut receiver, 5, KEEP_NOTHING)).await;
    assert!(Path::new(&log).exists(), "keep the transferred local copy");
    assert_eq!(locations(&receiver)[2], SegmentLocation::Local);
    assert_eq!(chain_records(Path::new(&directory)).await, before);
    let poll = Box::pin(polled(&mut receiver, PollingStrategy::offset(4), 2)).await;
    assert_eq!(poll.1, 2);

    let other = vec![0xA5; usize::try_from(sealed[2].size).unwrap()];
    store
        .put(
            &object_key(4, SegmentObject::Log),
            PutBody::from_bytes(other),
            &PutOptions::default(),
        )
        .await
        .unwrap();
    drop(receiver);
    let mut rebooted = Box::pin(reboot(&config)).await;
    attach(&mut rebooted, Rc::clone(&store) as Rc<dyn RemoteObjects>);
    Box::pin(evict(&mut rebooted, 5, KEEP_NOTHING)).await;
    assert!(
        Path::new(&log).exists(),
        "a same-size replacement is not the sealed log"
    );

    lose(&store, 4, SegmentObject::Log).await;
    let upload = SegmentUpload {
        disk_io: origin.disk_io(),
        prefix: PREFIX,
        record: sealed[2],
        log_path: origin_directory
            .path()
            .join(format!("{:020}.log", 4))
            .to_string_lossy()
            .into_owned(),
        index_path: origin_directory
            .path()
            .join(format!("{:020}.index", 4))
            .to_string_lossy()
            .into_owned(),
    };
    Box::pin(upload_segment(&*store, &layout(), &upload))
        .await
        .unwrap();
    Box::pin(evict(&mut rebooted, 5, KEEP_NOTHING)).await;
    assert!(
        !Path::new(&log).exists(),
        "retry once the object matches again"
    );
    assert_eq!(locations(&rebooted)[2], SegmentLocation::Remote);
}

#[compio::test]
async fn given_a_stored_segment_that_differs_in_the_store_when_offering_should_send_its_bytes() {
    let (_origin_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let key = object_key(4, SegmentObject::Log);
    let size = origin.sealed_segment_record(4).unwrap().size;
    let other = vec![0xA5; usize::try_from(size).unwrap()];
    store
        .put(&key, PutBody::from_bytes(other), &PutOptions::default())
        .await
        .unwrap();

    let offer = Box::pin(serve_offer(&mut origin)).await;

    assert_eq!(offered(&offer), [4, 6]);
}

#[compio::test]
async fn given_an_unusable_index_when_rebuilding_an_offer_should_send_and_keep_the_local_log() {
    for filesystem in [false, true] {
        let (directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
        if filesystem {
            let root = tempfile::tempdir().unwrap();
            let fs = Rc::new(copy_store_to_filesystem(&store, root.path()).await);
            attach(&mut origin, fs.clone());
            Box::pin(check_offer_index(&mut origin, directory.path(), &*fs)).await;
        } else {
            Box::pin(check_offer_index(&mut origin, directory.path(), &*store)).await;
        }
    }
}

async fn check_offer_index(
    origin: &mut IggyPartition<IggyMessageBus>,
    directory: &Path,
    store: &impl ObjectStore,
) {
    let healthy = Box::pin(serve_offer(origin)).await;
    assert_eq!(offered(&healthy), [6]);

    let record = origin.sealed_segment_record(4).unwrap();
    let key = object_key(4, SegmentObject::Index);
    let index = ObjectStore::get_range(store, &key, 0..record.size)
        .await
        .unwrap()
        .bytes;
    let mut bad = index.to_vec();
    bad[8] ^= 1;
    store
        .put(&key, PutBody::from_bytes(bad), &PutOptions::default())
        .await
        .unwrap();
    let local = directory.join(format!("{:020}.log", record.start_offset));
    let original = std::fs::read(&local).unwrap();
    for _ in 0..2 {
        let offer = Box::pin(serve_offer(origin)).await;
        assert_eq!(offered(&offer), [4, 6]);
        assert!(
            offered_chain(&offer)
                .records
                .contains(&ChainRecord::Sealed(record))
        );
        Box::pin(evict(origin, record.end_offset, KEEP_NOTHING)).await;
        assert_eq!(std::fs::read(&local).unwrap(), original);
    }

    store
        .put(&key, PutBody::from_bytes(index), &PutOptions::default())
        .await
        .unwrap();
    let repaired = Box::pin(serve_offer(origin)).await;
    assert_eq!(offered(&repaired), [6]);
}

/// The receiver takes the stored front as the front of its log, so the
/// first segment the store lacks ends it, and every segment after it sends
/// its bytes, stored or not.
#[compio::test]
async fn given_a_stored_segment_missing_from_the_store_when_offering_should_send_the_bytes_of_every_segment_after_it()
 {
    let (directory, origin) = Box::pin(tiered_partition(&segment_records(ORIGIN_OPS), 0)).await;
    let mut origin = Box::new(origin);
    confirm(&mut origin, &ORIGIN_SEALED);
    let store = Box::pin(store_sealed(&mut origin, directory.path())).await;
    lose(&store, 2, SegmentObject::Log).await;

    let offer = Box::pin(serve_offer(&mut origin)).await;

    assert_eq!(offered(&offer), [2, 4, 6]);
    let sealed = ORIGIN_SEALED.map(|start| origin.sealed_segment_record(start).unwrap());
    assert_eq!(
        offered_chain(&offer).records,
        [
            ChainRecord::Remote(sealed[0]),
            ChainRecord::Sealed(sealed[1]),
            ChainRecord::Sealed(sealed[2]),
            advanced(sealed[1]),
            advanced(sealed[2]),
        ]
    );
}

/// Both HEADs succeed, but the caller's deadline has elapsed when they return.
struct LateHeads {
    store: Rc<MemoryStore>,
    clock: Rc<InstallClock>,
}

impl RemoteObjects for LateHeads {
    fn head<'a>(
        &'a self,
        key: &'a str,
    ) -> LocalBoxFuture<'a, Result<ObjectMeta, ObjectStoreError>> {
        async move {
            self.clock
                .0
                .set(self.clock.0.get() + Duration::from_secs(6));
            ObjectStore::head(&*self.store, key).await
        }
        .boxed_local()
    }

    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        _range: std::ops::Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        panic!("an expired HEAD cannot start a body check")
    }
}

#[compio::test]
async fn given_late_heads_when_offering_or_evicting_should_supply_the_local_log() {
    let (directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let clock = Rc::new(InstallClock::default());
    origin.set_remote_segments(Rc::new(
        crate::RemoteSegments::new(
            Rc::new(LateHeads {
                store,
                clock: clock.clone(),
            }),
            layout(),
        )
        .with_runtime(clock),
    ));
    let local = directory.path().join(format!("{:020}.log", 4));
    let original = std::fs::read(&local).unwrap();
    let offer = Box::pin(serve_offer(&mut origin)).await;
    assert_eq!(offered(&offer), [4, 6]);
    let floor = origin.sealed_segment_record(4).unwrap().end_offset;
    Box::pin(evict(&mut origin, floor, KEEP_NOTHING)).await;
    assert_eq!(std::fs::read(local).unwrap(), original);
}

/// A store that answers no request.
struct Unreachable;

impl RemoteObjects for Unreachable {
    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        _range: std::ops::Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        async { Err(ObjectStoreError::Unavailable("unreachable".to_owned())) }.boxed_local()
    }

    fn head<'a>(
        &'a self,
        _key: &'a str,
    ) -> LocalBoxFuture<'a, Result<ObjectMeta, ObjectStoreError>> {
        async { Err(ObjectStoreError::Unavailable("unreachable".to_owned())) }.boxed_local()
    }
}

#[compio::test]
async fn given_a_store_that_does_not_answer_when_offering_should_send_the_bytes_on_the_senders_disk()
 {
    let (_origin_directory, mut origin) = Box::pin(tiered_origin()).await;
    attach(&mut origin, Rc::new(Unreachable));

    let offer = Box::pin(serve_offer(&mut origin)).await;

    assert_eq!(
        offered(&offer),
        [4, 6],
        "a segment whose `.log` left the disk still travels as its record"
    );
}

#[compio::test]
async fn given_no_store_to_ask_when_offering_should_send_the_bytes_on_the_senders_disk() {
    let (_directory, origin) = Box::pin(tiered_partition(&segment_records(ORIGIN_OPS), 0)).await;
    let mut origin = Box::new(origin);
    confirm(&mut origin, &ORIGIN_SEALED);

    let offer = Box::pin(serve_offer(&mut origin)).await;

    assert_eq!(offered(&offer), [0, 2, 4, 6]);
}

#[compio::test]
async fn given_an_evicted_prefix_when_checking_a_move_should_hold_until_every_object_is_readable() {
    let (_directory, mut copy, store) = Box::pin(tiered_origin_with_store()).await;
    assert!(copy.handover_scans_evicted_files());
    assert!(copy.handover_store_probe().requires_fresh_check());
    let fs_root = tempfile::tempdir().unwrap();
    let fs = Rc::new(copy_store_to_filesystem(&store, fs_root.path()).await);
    attach(&mut copy, fs.clone());
    assert!(copy.handover_scans_evicted_files());
    let probe = copy.handover_store_probe();
    let mut versions = crate::handover::HandoverVersions::default();
    assert_eq!(probe.check(&mut versions).await, Ok(()));
    let index = object_key(0, SegmentObject::Index);
    assert!(fs.delete(&[index]).await.unwrap().is_complete());
    assert_eq!(probe.check(&mut versions).await, Ok(()));
    assert!(
        probe
            .check_for_cut(&mut versions, std::time::Instant::now)
            .await
            .is_ok()
    );
    replace_with_bad_object(fs_root.path());
    assert_eq!(
        probe.check(&mut versions).await,
        Err(PartitionStoreBlocker::UnreadableSegment { start_offset: 0 })
    );
    attach(&mut copy, store.clone());
    lose(&store, 0, SegmentObject::Index).await;
    assert_eq!(copy.handover_store_check().await, Ok(()));
    attach(&mut copy, Rc::new(Unreachable));
    assert_eq!(
        copy.handover_store_check().await,
        Err(PartitionStoreBlocker::UnreadableSegment { start_offset: 0 })
    );
    attach(&mut copy, store.clone());
    let key = object_key(0, SegmentObject::Log);
    let meta = ObjectStore::head(&*store, &key).await.expect("stored log");
    let bytes = ObjectStore::get_range(&*store, &key, 0..meta.size)
        .await
        .expect("read stored log")
        .bytes;
    lose(&store, 0, SegmentObject::Log).await;
    assert_eq!(
        copy.handover_store_check().await,
        Err(PartitionStoreBlocker::UnreadableSegment { start_offset: 0 })
    );
    store
        .put(
            &key,
            PutBody::from_bytes(bytes),
            &PutOptions {
                metadata: meta.metadata,
                ..PutOptions::default()
            },
        )
        .await
        .expect("restore log");
    assert_eq!(copy.handover_store_check().await, Ok(()));
}

#[compio::test]
async fn given_only_the_index_is_missing_when_publishing_an_offer_should_recheck_the_canonical_log()
{
    let (_root, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    lose(&store, 4, SegmentObject::Index).await;
    let offered_from_log = Box::pin(serve_offer(&mut origin)).await;
    assert_eq!(offered(&offered_from_log), [6]);
    lose(&store, 4, SegmentObject::Log).await;
    origin.clear_state_transfer_offer_cache();
    let offered_from_disk = Box::pin(serve_offer(&mut origin)).await;
    assert_eq!(offered(&offered_from_disk), [4, 6]);
}

/// Each offer build asks the store again: an earlier answer does not outlive
/// the build it was given for.
#[compio::test]
async fn given_an_object_lost_after_an_offer_when_offering_again_should_send_its_bytes() {
    let (_origin_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let first = Box::pin(serve_offer(&mut origin)).await;
    assert_eq!(offered(&first), [6]);
    lose(&store, 4, SegmentObject::Log).await;

    Box::pin(commit_records(
        &mut origin,
        ORIGIN_OPS + 1,
        &segment_records(1),
    ))
    .await;
    let offer = Box::pin(serve_offer(&mut origin)).await;

    assert_eq!(offered(&offer).first(), Some(&4));
}

#[compio::test]
async fn given_an_index_lost_while_pinning_an_offer_should_repin_with_local_bytes() {
    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let config = repair_config();
    assert!(matches!(
        Box::pin(after_store_check(&mut origin, &config)).await,
        Err(PartitionTransferUnavailable::FlushPending)
    ));
    lose(&store, 4, SegmentObject::Index).await;
    Box::pin(settle_partition_io(&mut origin, &config)).await;
    assert!(matches!(
        Box::pin(after_store_check(&mut origin, &config)).await,
        Err(PartitionTransferUnavailable::FlushPending)
    ));
    Box::pin(settle_partition_io(&mut origin, &config)).await;
    let offer = Box::pin(after_store_check(&mut origin, &config))
        .await
        .unwrap();
    assert_eq!(offered(&offer), [4, 6]);
}

/// The shard drops a build nobody pulls any more, and the store's answer
/// with it.
#[compio::test]
async fn given_an_object_lost_during_an_abandoned_build_when_offering_again_should_send_its_bytes()
{
    let (_origin_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let config = repair_config();
    assert!(matches!(
        Box::pin(after_store_check(&mut origin, &config)).await,
        Err(PartitionTransferUnavailable::FlushPending)
    ));
    lose(&store, 4, SegmentObject::Log).await;

    origin.clear_state_transfer_offer_cache();
    let offer = Box::pin(serve_offer(&mut origin)).await;

    assert_eq!(offered(&offer), [4, 6]);
}

struct PausedOfferCheck(RefCell<Option<oneshot::Sender<TierScopeToken>>>);

impl RemoteObjects for PausedOfferCheck {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: std::ops::Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        Unreachable.get_range(key, range)
    }

    fn eviction_heads<'a>(
        &'a self,
        _log: &'a str,
        _index: &'a str,
        _size: u64,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(ObjectMeta, ObjectMeta), ObjectStoreError>> {
        self.0.borrow_mut().take().unwrap().send(scope).unwrap();
        futures::future::pending().boxed_local()
    }
}

#[compio::test]
async fn given_an_offer_verifying_a_remote_object_when_abandoned_should_cancel_the_read() {
    let (_directory, mut origin, store) = Box::pin(tiered_origin_with_store()).await;
    let (started, reading) = oneshot::channel();
    attach(
        &mut origin,
        Rc::new(PausedOfferCheck(RefCell::new(Some(started)))),
    );
    assert!(matches!(
        Box::pin(origin.state_transfer_offer(&repair_config())).await,
        Err(PartitionTransferUnavailable::StoreCheckPending)
    ));
    let scope = compio::time::timeout(Duration::from_secs(2), reading)
        .await
        .unwrap()
        .unwrap();
    origin.clear_state_transfer_offer_cache();
    compio::time::timeout(Duration::from_secs(2), scope.cancelled())
        .await
        .unwrap();
    attach(&mut origin, store);
    let offer = Box::pin(serve_offer(&mut origin)).await;
    assert_eq!(offered(&offer), [6]);
}

/// A rebuilt replica that later leads the partition publishes its manifest.
/// The records of the segments it received no bytes of are all it has to
/// list them, so they have to count as stored without an advance of its own.
#[compio::test]
async fn given_a_tiered_offer_when_installed_should_list_every_stored_segment_in_its_manifest() {
    let (_origin_directory, mut origin) = Box::pin(tiered_origin()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;
    let now = IggyTimestamp::now();
    let stored = origin.manifest(now).unwrap().segments;
    assert_eq!(stored.len(), ORIGIN_SEALED.len());

    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;

    assert_eq!(receiver.manifest(now).unwrap().segments, stored);
    drop(receiver);
    let rebooted = Box::pin(reboot(&config)).await;
    assert_eq!(rebooted.manifest(now).unwrap().segments, stored);
}

/// A segment the store holds behind one it does not hold yet still travels as
/// bytes. A replica rebuilt by a transfer never applies the advances below the
/// floor it starts from, so the proof that the segment is stored has to arrive
/// with the chain, or it would stay on the receiver's disk for good.
#[compio::test]
async fn given_a_stored_segment_behind_an_unstored_one_when_its_chain_is_installed_should_let_the_receiver_evict_it()
 {
    let (_origin_directory, origin) =
        Box::pin(tiered_partition(&segment_records(ORIGIN_OPS), 0)).await;
    let mut origin = Box::new(origin);
    confirm(&mut origin, &[2, 4]);
    let offer = Box::pin(serve_offer(&mut origin)).await;
    assert_eq!(offered(&offer), [0, 2, 4, 6]);
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;
    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;
    assert_eq!(locations(&receiver)[1], SegmentLocation::Local);
    drop(receiver);

    // The proof is in the chain file, so it also survives the restart.
    let mut rebooted = Box::pin(reboot(&config)).await;
    confirm(&mut rebooted, &[0]);
    Box::pin(store_for_eviction(&mut rebooted, &ORIGIN_SEALED)).await;
    Box::pin(evict(&mut rebooted, u64::MAX, KEEP_NOTHING)).await;

    assert_eq!(
        locations(&rebooted)[..3],
        [SegmentLocation::Remote; 3],
        "only the first segment was confirmed after the install"
    );
}

/// The plan is pinned in a turn that can come before the I/O lane records an
/// advance the origin applied. The receiver starts from a floor that covers
/// the advance, so it never applies it again.
#[compio::test]
async fn given_an_advance_not_yet_in_the_chain_when_its_chain_is_installed_should_let_the_receiver_evict_the_segment()
 {
    let (directory, origin) = Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let mut origin = Box::new(origin);
    let advance = Box::pin(advance_over(directory.path(), (0, 1))).await;
    origin.note_tiered_advance(advance);
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;
    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;
    drop(receiver);

    let mut rebooted = Box::pin(reboot(&config)).await;
    Box::pin(store_for_eviction(&mut rebooted, &[0])).await;
    Box::pin(evict(&mut rebooted, u64::MAX, KEEP_NOTHING)).await;

    assert_eq!(locations(&rebooted)[0], SegmentLocation::Remote);
}

/// A rebuilt replica holds the sender's records and front, keeps no bytes of
/// a segment the store holds, and boots back into the same layout.
#[compio::test]
async fn given_a_tiered_offer_when_installed_should_hold_the_senders_chain_and_boot_into_it() {
    let (_origin_directory, mut origin) = Box::pin(tiered_origin()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;

    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;

    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    assert_eq!(extents(&receiver), extents(&origin));
    assert_eq!(receiver.object_prefix(), Some(PREFIX));
    for start_offset in ORIGIN_SEALED {
        assert_eq!(
            receiver.sealed_segment_record(start_offset),
            origin.sealed_segment_record(start_offset)
        );
    }
    for start_offset in ORIGIN_SEALED {
        for extension in ["log", "index"] {
            assert!(
                !directory
                    .join(format!("{start_offset:020}.{extension}"))
                    .exists()
            );
        }
    }
    assert_eq!(
        chain_records(&directory).await,
        offered_chain(&offer).records
    );
    assert_eq!(
        receiver.stats.size_bytes_inconsistent(),
        origin.stats.size_bytes_inconsistent()
    );
    drop(receiver);

    let rebooted = Box::pin(reboot(&config)).await;
    assert_eq!(extents(&rebooted)[..3], extents(&origin)[..3]);
    assert_eq!(locations(&rebooted)[..3], [SegmentLocation::Remote; 3]);
    assert_eq!(rebooted.object_prefix(), Some(PREFIX));
}

/// An eviction whose record is durable but whose `.log` stayed: the segment
/// is still local on the sender. The store holds it, so it travels as its
/// record like any other stored segment.
#[compio::test]
async fn given_an_eviction_cut_short_before_its_unlink_when_offering_should_send_the_segment_as_remote()
 {
    let (directory, origin) = Box::pin(tiered_partition(&segment_records(ORIGIN_OPS), 0)).await;
    let mut origin = Box::new(origin);
    confirm(&mut origin, &ORIGIN_SEALED);
    Box::pin(store_sealed(&mut origin, directory.path())).await;
    let floor = origin.sealed_segment_record(2).unwrap().end_offset;
    let log = directory.path().join(format!("{:020}.log", 2));
    let bytes = std::fs::read(&log).unwrap();
    // Unlinking a directory fails even for root.
    std::fs::remove_file(&log).unwrap();
    std::fs::create_dir(&log).unwrap();
    Box::pin(evict(&mut origin, floor, KEEP_NOTHING)).await;
    std::fs::remove_dir(&log).unwrap();
    std::fs::write(&log, bytes).unwrap();
    let sealed = ORIGIN_SEALED.map(|start| origin.sealed_segment_record(start).unwrap());
    assert_eq!(
        chain_records(directory.path()).await[3..],
        [
            ChainRecord::Remote(sealed[0]),
            ChainRecord::Remote(sealed[1])
        ],
        "the interrupted eviction left its record"
    );
    assert_eq!(
        locations(&origin),
        [
            SegmentLocation::Remote,
            SegmentLocation::Local,
            SegmentLocation::Local,
            SegmentLocation::Local
        ]
    );

    let offer = Box::pin(serve_offer(&mut origin)).await;

    assert_eq!(offered(&offer), [6]);
    assert_eq!(
        offered_chain(&offer).records,
        [
            ChainRecord::Remote(sealed[0]),
            ChainRecord::Remote(sealed[1]),
            ChainRecord::Remote(sealed[2]),
        ]
    );
    let root = tempfile::tempdir().unwrap();
    let (_config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;
    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;
    assert_eq!(extents(&receiver), extents(&origin));
    assert_eq!(locations(&receiver)[..3], [SegmentLocation::Remote; 3]);
}

/// A chain as the file holds it, with a segment's sealed record ahead of its
/// remote one and a segment the trim point retired: the install plants,
/// counts and keeps the latest record of each live segment.
#[compio::test]
async fn given_a_chain_with_superseded_records_when_installed_should_keep_the_latest_of_each() {
    let (_origin_directory, mut origin) = Box::pin(tiered_origin()).await;
    let first_end = origin.sealed_segment_record(0).unwrap().end_offset;
    let retired = origin.sealed_segment_record(0).unwrap();
    Box::pin(origin.remove_sealed_segments_up_to(first_end)).await;
    Box::pin(settle_partition_io(&mut origin, &repair_config())).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let sealed = [2, 4].map(|start| origin.sealed_segment_record(start).unwrap());
    let mut chain = offered_chain(&offer);
    chain.records = vec![
        ChainRecord::Sealed(retired),
        ChainRecord::Sealed(sealed[0]),
        ChainRecord::Remote(retired),
        ChainRecord::Sealed(sealed[1]),
        ChainRecord::TrimPoint(first_end),
        ChainRecord::Remote(sealed[0]),
        ChainRecord::Remote(sealed[1]),
    ];
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;

    Box::pin(install_with_chain(&mut receiver, &offer, &chain.encode()))
        .await
        .unwrap();
    let slots = Rc::default();
    receiver.hold_install_slot(TransferSlot::new(&slots));
    assert_eq!(slots.get(), 1);
    Box::pin(finish_install_io(&mut receiver)).await.unwrap();
    assert_eq!(slots.get(), 0);

    assert_eq!(extents(&receiver), extents(&origin));
    assert_eq!(receiver.chain_trim_point(), Some(first_end));
    assert!(receiver.sealed_segment_record(0).is_none());
    for record in sealed {
        assert_eq!(
            receiver.sealed_segment_record(record.start_offset),
            Some(record)
        );
    }
    assert_eq!(
        receiver.stats.size_bytes_inconsistent(),
        origin.stats.size_bytes_inconsistent()
    );
    assert_eq!(
        receiver.stats.messages_count_inconsistent(),
        origin.stats.messages_count_inconsistent()
    );
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    assert_eq!(chain_records(&directory).await, chain.records);
}

/// The trim point travels, so the receiver's boot accepts the same front.
#[compio::test]
async fn given_a_chain_with_a_trim_point_when_installed_should_keep_it() {
    let (_origin_directory, mut origin) = Box::pin(tiered_origin()).await;
    let first_end = origin.sealed_segment_record(0).unwrap().end_offset;
    Box::pin(origin.remove_sealed_segments_up_to(first_end)).await;
    Box::pin(settle_partition_io(&mut origin, &repair_config())).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    assert_eq!(
        offered_chain(&offer).records.first(),
        Some(&ChainRecord::TrimPoint(first_end))
    );
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(receiver_on_disk(root.path())).await;

    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;

    assert_eq!(receiver.chain_trim_point(), Some(first_end));
    assert_eq!(receiver.log.segments()[0].start_offset, first_end + 1);
    drop(receiver);
    let rebooted = Box::pin(reboot(&config)).await;
    assert_eq!(rebooted.chain_trim_point(), Some(first_end));
}

async fn commit_for_offer(
    donor: &mut IggyPartition<RecordingBus>,
    config: &PartitionsConfig,
    operation: Operation,
) -> Message<PrepareHeader> {
    let op = donor.consensus.sequencer().current_sequence() + 1;
    let request = if operation == Operation::SendMessages {
        history_send_request(donor, op, 0)
    } else {
        assert_eq!(operation, Operation::RollSegment);
        partition_control_request(donor, operation, &[], op)
    };
    Box::pin(donor.on_request(request, None)).await;
    let prepare = retained_prepare(donor, op);
    Box::pin(commit_held_through(donor, config, op)).await;
    Box::pin(donor.flush_committed_messages(config))
        .await
        .unwrap();
    Box::pin(settle_partition_io(donor, config)).await;
    prepare
}

async fn install_and_extend_transferred_seal(root: &Path) -> ! {
    use Operation::{RollSegment, SendMessages};

    let (config, mut donor) = Box::pin(replica_with_prepare_history(&root.join("donor"), 0)).await;
    donor.open_segment_chain(PREFIX).await.unwrap();
    for messages in [6, 3] {
        for _ in 0..messages {
            Box::pin(commit_for_offer(&mut donor, &config, SendMessages)).await;
        }
        Box::pin(commit_for_offer(&mut donor, &config, RollSegment)).await;
    }
    Box::pin(checkpoint(&mut donor, &config)).await;
    Box::pin(donor.remove_sealed_segments_up_to(5)).await;
    Box::pin(settle_partition_io(&mut donor, &config)).await;
    let seal = donor.sealed_segment_record(6).unwrap();
    assert_eq!(seal.end_offset, 8);
    assert_eq!(
        file_len(Path::new(&config.get_messages_path(1, 1, 0, 9))),
        0
    );

    let offer = Box::pin(donor.state_transfer_offer(&config)).await.unwrap();
    assert_eq!(offered(&offer), [6]);
    assert_eq!(
        offered_chain(&offer).records,
        [ChainRecord::TrimPoint(5), ChainRecord::Sealed(seal)]
    );

    let (recv_config, mut receiver) =
        Box::pin(replica_with_prepare_history(&root.join("receiver"), 1)).await;
    let source = &offer.segments[0];
    let mut bytes = std::fs::read(&source.log_path).unwrap();
    bytes.truncate(usize::try_from(source.entry.len).unwrap());
    let staged = receiver
        .spill_transfer_segment(&source.entry, bytes, None)
        .await
        .unwrap();
    Box::pin(receiver.install_state_transfer_with_chain(
        &recv_config,
        offer.commit_op,
        vec![staged],
        &offer.offsets.1,
        offer.chain.as_ref().map(|chain| chain.1.as_slice()),
    ))
    .await
    .unwrap();
    assert_eq!(
        receiver.log.active_segment().start_offset,
        9,
        "install must recreate the empty tail instead of reopening the seal"
    );
    assert!(receiver.log.segments()[0].sealed);
    let log = |offset| recv_config.get_messages_path(1, 1, 0, offset);
    assert_eq!(file_len(Path::new(&log(9))), 0);
    let cursor = receiver
        .persistence
        .as_ref()
        .unwrap()
        .segment_checkpoint()
        .unwrap();
    assert_eq!(
        (cursor.start_offset, cursor.length, cursor.next_offset),
        (9, 0, 9)
    );

    for _ in 9..=11 {
        let prepare = Box::pin(commit_for_offer(&mut donor, &config, SendMessages)).await;
        let op = prepare.header().op;
        Box::pin(receiver.on_replicate(prepare)).await;
        Box::pin(commit_held_through(&mut receiver, &recv_config, op)).await;
        let wal = receiver.persistence.as_ref().unwrap();
        assert_eq!(wal.segment_reference(op).unwrap().start_offset, 9);
    }
    Box::pin(checkpoint(&mut receiver, &recv_config)).await;
    assert_eq!(
        file_len(Path::new(&log(6))),
        seal.size,
        "resuming the log must not extend the sealed file"
    );
    // Reopen in the parent without an orderly writer shutdown.
    std::process::exit(0);
}

#[compio::test]
async fn given_a_transferred_seal_when_resuming_should_keep_its_boundary() {
    const CHILD_ROOT: &str = "IGGY_TEST_TRANSFERRED_SEAL_ROOT";
    const TEST: &str = concat!(
        module_path!(),
        "::given_a_transferred_seal_when_resuming_should_keep_its_boundary"
    );
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        Box::pin(install_and_extend_transferred_seal(Path::new(&root))).await;
    }

    let root = tempfile::tempdir().unwrap();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", TEST.split_once("::").unwrap().1, "--nocapture"])
        .env(CHILD_ROOT, root.path())
        .output()
        .unwrap();
    assert!(
        child.status.success(),
        "writer exited with {}:\n{}",
        child.status,
        String::from_utf8_lossy(&child.stderr)
    );

    let mut config = repair_config();
    config.path_layout.streams_root = root.path().join("donor").to_string_lossy().into_owned();
    let expected: Vec<u8> = [6, 9]
        .into_iter()
        .flat_map(|start| std::fs::read(config.get_messages_path(1, 1, 0, start)).unwrap())
        .collect();
    config.path_layout.streams_root = root.path().join("receiver").to_string_lossy().into_owned();
    let directory = config.get_partition_path(1, 1, 0);
    let namespace = IggyNamespace::new(1, 1, 0);
    let (wal, _) = PartitionPersistence::open(
        &Path::new(&directory).join("prepares-0"),
        namespace.inner(),
        0,
    )
    .await
    .unwrap();
    let cursor = wal.segment_checkpoint().unwrap();
    assert_eq!((cursor.start_offset, cursor.next_offset), (9, 12));
    let recovered = crate::load_tiered_segments(
        &config,
        namespace,
        0,
        config.segment_size,
        true,
        &PartitionStats::default(),
        Some(cursor),
    )
    .await
    .unwrap();
    let bounds: Vec<_> = recovered
        .segments
        .iter()
        .map(|held| {
            let segment = &held.segment;
            (segment.start_offset, segment.end_offset, segment.sealed)
        })
        .collect();
    assert_eq!(bounds, [(6, 8, true), (9, 11, false)]);

    let (mut receiver, _) = recording_partition_at(1, 3);
    receiver.set_partition_dir(directory.clone());
    receiver.log.retire_front().unwrap();
    Box::pin(crate::partition_storage::hydrate_partition_log(
        &mut receiver,
        &directory,
        1,
        1,
        0,
        recovered,
    ))
    .await
    .unwrap();
    receiver.offset.store(11, Ordering::Release);
    receiver.dirty_offset.store(11, Ordering::Relaxed);
    receiver.set_offset_space_used(true);
    assert_eq!(
        Box::pin(polled(&mut receiver, PollingStrategy::offset(6), 6)).await,
        (Some(11), 6, expected)
    );
}

#[compio::test]
async fn given_a_chain_the_receiver_cannot_take_when_installing_should_refuse_it() {
    let (_origin_directory, mut origin) = Box::pin(tiered_origin()).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let chain = offered_chain(&offer);

    let mut torn = chain.encode();
    torn.truncate(torn.len() - 1);
    assert!(matches!(
        Box::pin(refusal(&offer, torn)).await,
        PartitionInstallError::ChainUnreadable
    ));

    let moved = crate::segment_chain::ObjectPrefix {
        partition_id: PREFIX.partition_id + 1,
        ..PREFIX
    };
    let foreign = Chain {
        prefix: moved,
        ..chain.clone()
    };
    assert!(matches!(
        Box::pin(refusal(&offer, foreign.encode())).await,
        PartitionInstallError::ForeignChain { recorded } if recorded == moved
    ));

    let mut mixed = chain.clone();
    if let ChainRecord::Remote(segment) = &mut mixed.records[1] {
        segment.incarnation += 1;
    }
    assert!(matches!(
        Box::pin(refusal(&offer, mixed.encode())).await,
        PartitionInstallError::ForeignChain { recorded } if recorded == PREFIX
    ));

    // Remote segments 0 and 4, with 2 missing between them.
    let mut gapped = chain.clone();
    gapped.records.remove(1);
    if let ChainRecord::Sealed(segment) = gapped.records[1] {
        gapped.records[1] = ChainRecord::Remote(segment);
    }
    gapped.valid_len -= RECORD_SIZE as u64;
    assert!(matches!(
        Box::pin(refusal(&offer, gapped.encode())).await,
        PartitionInstallError::SegmentSetHole {
            previous_end: 1,
            next_start: 4,
        }
    ));

    // Remote segments 0 and 2, with 4 missing before the first local one.
    let mut holed = chain.clone();
    holed.records.remove(2);
    holed.valid_len -= RECORD_SIZE as u64;
    assert!(matches!(
        Box::pin(refusal(&offer, holed.encode())).await,
        PartitionInstallError::SegmentSetHole {
            previous_end: 3,
            next_start: 6,
        }
    ));

    let mut stale_seal = chain.clone();
    let mut seal = *chain.records[0].segment().unwrap();
    seal.start_offset = 6;
    seal.end_offset = 7;
    stale_seal.records.push(ChainRecord::Sealed(seal));
    assert!(matches!(
        Box::pin(refusal(&offer, stale_seal.encode())).await,
        PartitionInstallError::SealedSegmentMismatch {
            start_offset: 6,
            staged_end: 6,
            sealed_end: 7,
        }
    ));

    let mut trimmed = chain;
    trimmed.records.insert(0, ChainRecord::TrimPoint(0));
    trimmed.records.remove(1);
    trimmed.valid_len = (HEADER_SIZE + trimmed.records.len() * RECORD_SIZE) as u64;
    assert!(matches!(
        Box::pin(refusal(&offer, trimmed.encode())).await,
        PartitionInstallError::ChainFrontAboveTrimPoint {
            first_start: 2,
            trim_point: 0,
        }
    ));
}

/// Why a fresh receiver refuses `offer` carrying `chain_bytes`.
async fn refusal(
    offer: &PartitionStateTransferOffer,
    chain_bytes: Vec<u8>,
) -> PartitionInstallError {
    let (_directory, mut receiver) = Box::pin(transfer_receiver_on_disk()).await;
    Box::pin(install_with_chain(&mut receiver, offer, &chain_bytes))
        .await
        .unwrap_err()
}

/// A receiver with a directory, on the same bus as [`tiered_partition`].
async fn transfer_receiver_on_disk() -> (tempfile::TempDir, Box<IggyPartition<IggyMessageBus>>) {
    let config = repair_config();
    let (directory, receiver) = Box::pin(disk_poll_partition_with_replicas(&config, 3)).await;
    let receiver = Box::new(receiver);
    receiver.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    (directory, receiver)
}

/// An origin without a chain offers none, and a receiver with one drops it.
#[compio::test]
async fn given_an_offer_without_a_chain_when_a_tiered_receiver_installs_should_drop_its_chain() {
    let (_origin_directory, origin) =
        Box::pin(partition_with_sealed_segments(&segment_records(ORIGIN_OPS))).await;
    let mut origin = Box::new(origin);
    let offer = Box::pin(serve_offer(&mut origin)).await;
    assert!(offer.chain.is_none());
    drop(origin);
    let (directory, receiver) = Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let mut receiver = Box::new(receiver);

    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;

    assert!(receiver.object_prefix().is_none());
    assert!(!Path::new(&chain_path(&directory.path().to_string_lossy())).exists());
}
