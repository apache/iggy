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

#[cfg(unix)]
use super::linked_append::origin_batch;
#[cfg(unix)]
use super::linked_gap_files::{commit_linked, linked_primary_on_disk};
use super::remote_poll::{attach, layout};
use super::segment_chain::{PREFIX, tiered_partition};
use super::*;
#[cfg(unix)]
use crate::PartitionIoContinuation::{Eviction, RetentionCleanup, RetentionSidecars, Tiering};
#[cfg(unix)]
use crate::PartitionIoStep;
#[cfg(unix)]
use crate::io::RetentionIoResult;
use crate::segment_chain::{
    ChainError, ChainRecord, ObjectPrefix, RECORD_SIZE, append_record, chain_path, read_chain,
};
use crate::segment_recovery::{PartitionRecoveryError, PartitionRecoveryRefusal};
use crate::segment_upload::{SegmentUpload, upload_segment};
use crate::{LocalEnvelope, SegmentEviction, SegmentLocation};
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use iggy_common::{IggyExpiry, IggyTimestamp};
use iggy_object_store::{
    MemoryStore, ObjectMeta, ObjectRange, ObjectStoreError, PutBody, PutOptions, SegmentObject,
};
use std::ops::Range;
use std::time::{Duration, Instant};

/// Every sealed segment is outside an envelope that keeps nothing.
pub(super) const KEEP_NOTHING: LocalEnvelope = LocalEnvelope {
    age: IggyExpiry::NeverExpire,
    size: Some(0),
};

/// Sealed segments of a partition with [`RECEIVER_OPS`] one-message ops.
const SEALED: [u64; 2] = [0, 2];

#[derive(Default)]
struct StalledHeads(Cell<usize>);

impl crate::RemoteObjects for StalledHeads {
    fn head<'a>(
        &'a self,
        _key: &'a str,
    ) -> LocalBoxFuture<'a, Result<ObjectMeta, ObjectStoreError>> {
        self.0.set(self.0.get() + 1);
        futures::future::pending().boxed_local()
    }

    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        _range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        panic!("an eviction probe does not read object bodies");
    }
}

#[compio::test]
async fn given_a_stalled_store_when_evicting_should_leave_the_file_lane_available() {
    let (directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let store = Rc::new(StalledHeads::default());
    attach(&mut partition, Rc::clone(&store) as _);
    confirm(&mut partition, &[0]);
    let config = repair_config();
    let floor = partition.sealed_segment_record(0).unwrap().end_offset;

    Box::pin(partition.evict_segments(IggyTimestamp::now(), floor, KEEP_NOTHING)).await;
    assert!(
        matches!(
            partition.resume_io(&config).await,
            crate::PartitionIoStep::Pending
        ),
        "remote HEADs must not reserve a disk I/O slot"
    );
    for _ in 0..100 {
        if store.0.get() == 2 {
            break;
        }
        compio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    assert_eq!(store.0.get(), 2);

    let before = partition.log.active_segment().end_offset;
    Box::pin(commit_records(
        &mut partition,
        RECEIVER_OPS + 1,
        &segment_records(1),
    ))
    .await;
    let poll = Box::pin(super::peer_log::polled(
        &mut partition,
        iggy_common::PollingStrategy::offset(before + 1),
        1,
    ))
    .await;
    assert_eq!((poll.0, poll.1), (Some(before + 1), 1));
    assert_eq!(store.0.get(), 2, "the same probe is still waiting");
    assert!(log_exists(directory.path(), 0));
}

pub(super) fn confirm<B: MessageBus>(partition: &mut IggyPartition<B>, starts: &[u64]) {
    for start_offset in starts {
        let record = partition.sealed_segment_record(*start_offset).unwrap();
        assert!(partition.confirm_segment_hash(*start_offset, record.end_offset, &record.hash));
    }
}

/// Put the sealed copies in the same store that eviction and polls will use.
pub(super) async fn store_for_eviction<B: MessageBus>(
    partition: &mut IggyPartition<B>,
    starts: &[u64],
) {
    let store = upload_eviction_copies(partition, starts).await;
    attach(partition, store);
}

async fn upload_eviction_copies<B: MessageBus>(
    partition: &IggyPartition<B>,
    starts: &[u64],
) -> Rc<MemoryStore> {
    let store = Rc::new(MemoryStore::new());
    let prefix = partition.object_prefix().unwrap();
    for &start in starts {
        let slot = partition
            .log
            .segments()
            .binary_search_by_key(&start, |segment| segment.start_offset)
            .unwrap();
        let (log_path, index_path) = partition.log.storages()[slot].segment_and_index_paths();
        let upload = SegmentUpload {
            disk_io: partition.disk_io(),
            prefix,
            record: partition.sealed_segment_record(start).unwrap(),
            log_path: log_path.unwrap(),
            index_path: index_path.unwrap(),
        };
        upload_segment(&*store, &layout(), &upload).await.unwrap();
    }
    store
}

/// Replace either object as its final version is checked.
struct EvictionObjects {
    store: Rc<MemoryStore>,
    replace: Cell<Option<SegmentObject>>,
    log_bytes: Cell<u64>,
    archived: Cell<bool>,
    index_reads: Cell<usize>,
    provider_crc: Cell<bool>,
}

impl crate::RemoteObjects for EvictionObjects {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        async move {
            let object = self.store.get_range(key, range).await?;
            if layout()
                .parse_segment_key(key)
                .is_some_and(|key| key.object == SegmentObject::Log)
            {
                if self.archived.get() {
                    return Err(ObjectStoreError::Archived {
                        key: key.to_owned(),
                    });
                }
                self.log_bytes
                    .set(self.log_bytes.get() + object.bytes.len() as u64);
            } else {
                self.index_reads.set(self.index_reads.get() + 1);
            }
            Ok(object)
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
            if let Some(replace) = self.replace.take() {
                let key = match replace {
                    SegmentObject::Log => log,
                    SegmentObject::Index => index,
                };
                let bytes = self.store.get_range(key, 0..u64::MAX).await?.bytes;
                let options = PutOptions {
                    metadata: self.store.head(key).await?.metadata,
                    ..PutOptions::default()
                };
                let _put = iggy_object_store::ObjectStore::put(
                    &*self.store,
                    key,
                    PutBody::from_bytes(bytes),
                    &options,
                )
                .await?;
            }
            futures::future::try_join(self.head(log), self.head(index)).await
        }
        .boxed_local()
    }

    fn head<'a>(
        &'a self,
        key: &'a str,
    ) -> LocalBoxFuture<'a, Result<ObjectMeta, ObjectStoreError>> {
        async move {
            let mut meta = self.store.head(key).await?;
            if layout()
                .parse_segment_key(key)
                .is_some_and(|key| key.object == SegmentObject::Log)
                && !self.provider_crc.get()
            {
                meta.crc32c = None;
            }
            Ok(meta)
        }
        .boxed_local()
    }
}

#[compio::test]
async fn given_a_verified_local_log_when_confirming_eviction_should_probe_readability_and_versions()
{
    let (directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let objects = Rc::new(EvictionObjects {
        store: upload_eviction_copies(&partition, &[0]).await,
        replace: Cell::default(),
        log_bytes: Cell::default(),
        archived: Cell::default(),
        index_reads: Cell::default(),
        provider_crc: Cell::new(true),
    });
    attach(&mut partition, objects.clone());
    objects.archived.set(true);
    assert!(!partition.confirm_isolated_eviction().await);
    objects.archived.set(false);
    for object in SegmentObject::ALL {
        objects.replace.set(Some(object));
        assert!(!partition.confirm_isolated_eviction().await);
    }

    assert!(partition.confirm_isolated_eviction().await);
    assert_eq!(objects.log_bytes.replace(0), 3);
    assert_eq!(objects.index_reads.get(), 4);

    // Without a provider checksum, verify the remote log even with a healthy local copy.
    objects.provider_crc.set(false);
    assert!(partition.confirm_isolated_eviction().await);
    assert!(objects.log_bytes.replace(0) > 1);

    // Local damage outside the indexed headers must also trigger remote verification.
    objects.provider_crc.set(true);
    let path = directory.path().join(format!("{:020}.log", 0));
    let mut bytes = std::fs::read(&path).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(path, bytes).unwrap();
    assert!(partition.confirm_isolated_eviction().await);
    assert!(objects.log_bytes.get() > 1);
}

struct EvictionClock {
    started: Instant,
    elapsed: Cell<Duration>,
}

impl crate::ReadRuntime for EvictionClock {
    fn now(&self) -> Instant {
        self.started + self.elapsed.get()
    }

    fn sleep(&self, duration: Duration) -> LocalBoxFuture<'_, ()> {
        // The first poll makes the simulated five-second timer expire. A
        // longer budget allows the verification to reach six seconds.
        if duration <= Duration::from_secs(5) {
            futures::future::ready(()).boxed_local()
        } else {
            futures::future::pending().boxed_local()
        }
    }

    fn spawn(&self, future: LocalBoxFuture<'static, ()>) {
        compio::runtime::spawn(future).detach();
    }
}

struct SlowVerifiedStore {
    objects: Rc<MemoryStore>,
    clock: Rc<EvictionClock>,
}

impl crate::RemoteObjects for SlowVerifiedStore {
    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        _range: Range<u64>,
    ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
        panic!("only verification should access the store")
    }

    fn indexed_segment_heads<'a>(
        &'a self,
        log_key: &'a str,
        index_key: &'a str,
        _record: &crate::segment_chain::SegmentRecord,
        _progress: iggy_object_store::VerificationProgress,
        _scope: iggy_object_store::TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<Option<(ObjectMeta, ObjectMeta)>, ObjectStoreError>> {
        async move {
            compio::time::sleep(Duration::from_millis(1)).await;
            self.clock
                .elapsed
                .set(self.clock.elapsed.get() + Duration::from_secs(6));
            futures::future::try_join(self.objects.head(log_key), self.objects.head(index_key))
                .await
                .map(Some)
        }
        .boxed_local()
    }

    fn verification_read_budget(&self, _size: u64) -> Duration {
        Duration::from_secs(2)
    }
}

#[compio::test]
async fn given_slow_body_verification_when_confirming_eviction_should_start_fresh_on_completion() {
    let (directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let clock = Rc::new(EvictionClock {
        started: Instant::now(),
        elapsed: Cell::default(),
    });
    let store = SlowVerifiedStore {
        objects: Box::pin(upload_eviction_copies(&partition, &[0])).await,
        clock: Rc::clone(&clock),
    };
    partition.set_remote_segments(Rc::new(
        crate::RemoteSegments::new(Rc::new(store), layout()).with_runtime(clock.clone()),
    ));
    confirm(&mut partition, &[0]);
    let floor = partition.sealed_segment_record(0).unwrap().end_offset;

    Box::pin(evict(&mut partition, floor, KEEP_NOTHING)).await;

    assert_eq!(clock.elapsed.get(), Duration::from_secs(6));
    assert!(!log_exists(directory.path(), 0));
}

pub(super) async fn evict<B: MessageBus>(
    partition: &mut IggyPartition<B>,
    floor: u64,
    envelope: LocalEnvelope,
) -> SegmentEviction {
    let config = repair_config();
    let eviction = Box::pin(partition.evict_segments(IggyTimestamp::now(), floor, envelope)).await;
    Box::pin(settle_eviction_io(partition, &config)).await;
    eviction
}

pub(super) async fn settle_eviction_io<B: MessageBus>(
    partition: &mut IggyPartition<B>,
    config: &PartitionsConfig,
) {
    for _ in 0..100 {
        Box::pin(settle_partition_io(partition, config)).await;
        if partition.eviction_check.is_none() {
            return;
        }
        compio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    panic!("the in-memory store did not answer the eviction check");
}

fn locations<B: MessageBus>(partition: &IggyPartition<B>) -> Vec<SegmentLocation> {
    partition
        .log
        .segments()
        .iter()
        .map(|segment| segment.location)
        .collect()
}

fn log_exists(directory: &Path, start_offset: u64) -> bool {
    directory.join(format!("{start_offset:020}.log")).exists()
}

pub(super) async fn chain_records(directory: &Path) -> Vec<ChainRecord> {
    read_chain(&directory.to_string_lossy())
        .await
        .unwrap()
        .unwrap()
        .records
}

/// A tiered partition under `root`, at the path boot recovery looks in.
pub(super) async fn tiered_partition_on_disk(
    root: &Path,
) -> (PartitionsConfig, IggyPartition<IggyMessageBus>) {
    Box::pin(tiered_partition_on_disk_with(root, RECEIVER_OPS)).await
}

/// [`tiered_partition_on_disk`] that commits `ops` one-message batches.
pub(super) async fn tiered_partition_on_disk_with(
    root: &Path,
    ops: u64,
) -> (PartitionsConfig, IggyPartition<IggyMessageBus>) {
    let mut config = repair_config();
    config.path_layout.streams_root = root.to_string_lossy().into_owned();
    let directory = config.get_partition_path(1, 1, 0);
    std::fs::create_dir_all(&directory).unwrap();
    let mut partition = test_partition_with_replicas(3);
    partition.set_partition_dir(directory);
    partition.log.retire_front().unwrap();
    partition.install_empty_segment(&config, 0).await.unwrap();
    let batch_len = build_segment_record(partition.namespace(), 0).len() as u64;
    let segment_size = IggyByteSize::from(BATCHES_PER_SEGMENT * batch_len);
    partition.runtime_options.segment_size = Some(segment_size);
    partition.log.active_segment_mut().max_size = segment_size;
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    Box::pin(partition.open_segment_chain(PREFIX))
        .await
        .unwrap();
    Box::pin(commit_records(&mut partition, 1, &segment_records(ops))).await;
    (config, partition)
}

/// The partition boot rebuilds from what `config` names on disk.
pub(super) fn reboot(
    config: &PartitionsConfig,
) -> impl Future<Output = IggyPartition<IggyMessageBus>> + '_ {
    reboot_with(config, false)
}

/// [`reboot`] of a topic whose segments are `durable_segments`, as a
/// `persisted` topic's are.
pub(super) fn reboot_with(
    config: &PartitionsConfig,
    durable_segments: bool,
) -> impl Future<Output = IggyPartition<IggyMessageBus>> + '_ {
    reboot_at(config, durable_segments, None)
}

/// [`reboot_with`] that recovers the segments up to the WAL `checkpoint`, as
/// the boot of a replicated topic does.
pub(super) async fn reboot_at(
    config: &PartitionsConfig,
    durable_segments: bool,
    checkpoint: Option<journal::partition_journal::SegmentPosition>,
) -> IggyPartition<IggyMessageBus> {
    let directory = config.get_partition_path(1, 1, 0);
    let recovered = crate::segment_recovery::load_persisted_segments_with_checkpoint(
        config,
        IggyNamespace::new(1, 1, 0),
        config.segment_size,
        durable_segments,
        &PartitionStats::default(),
        checkpoint,
    )
    .await
    .unwrap();
    let mut partition = test_partition_with_replicas(3);
    partition.set_partition_dir(directory.clone());
    partition.log.retire_front().unwrap();
    crate::partition_storage::hydrate_partition_log(&mut partition, &directory, 1, 1, 0, recovered)
        .await
        .unwrap();
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    partition
}

#[cfg(unix)]
#[compio::test]
async fn given_a_trimmed_log_still_on_disk_when_evicting_the_next_segment_should_wait_for_unlink() {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(tiered_partition_on_disk(root.path())).await;
    store_for_eviction(&mut partition, &SEALED).await;
    confirm(&mut partition, &SEALED);
    let first = config.get_messages_path(1, 1, 0, SEALED[0]);
    let next = config.get_messages_path(1, 1, 0, SEALED[1]);
    let backup = Path::new(&first).with_extension("saved");
    std::fs::rename(&first, &backup).unwrap();
    std::fs::create_dir(&first).unwrap();
    Box::pin(partition.remove_sealed_segments_up_to(1)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    assert_eq!(partition.pending_retention_start(), Some(SEALED[0]));
    std::fs::remove_dir(&first).unwrap();
    std::fs::rename(&backup, &first).unwrap();

    Box::pin(evict(&mut partition, 3, KEEP_NOTHING)).await;
    assert!(Path::new(&next).is_file());
    let _recovered = Box::pin(reboot(&config)).await;
    let clock = partition.consensus.tick_clock();
    let deadline = partition.retention_retry_deadline().unwrap();
    assert!(deadline > clock.now());
    while clock.now() < deadline {
        assert!(!partition.needs_io_retry());
        clock.advance();
    }
    assert!(partition.needs_io_retry());
    Box::pin(settle_eviction_io(&mut partition, &config)).await;
    assert!(!Path::new(&first).exists());
    assert!(!Path::new(&next).exists());
    let recovered = Box::pin(reboot(&config)).await;
    assert_eq!(locations(&recovered)[0], SegmentLocation::Remote);
}

#[cfg(unix)]
#[compio::test]
async fn given_a_full_queue_of_slow_sidecar_retries_when_eviction_is_ready_should_yield() {
    Box::pin(slow_sidecar_retries_yield_to(Eviction)).await;
}

#[cfg(unix)]
#[compio::test]
async fn given_a_full_queue_of_slow_sidecar_retries_when_tiering_is_ready_should_yield() {
    Box::pin(slow_sidecar_retries_yield_to(Tiering)).await;
}

#[cfg(unix)]
#[compio::test]
async fn given_slow_log_and_sidecar_retries_when_tiering_is_ready_should_yield() {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(linked_primary_on_disk(root.path())).await;
    let batches = [0, 40, 80].map(|start| origin_batch(start, 2));
    Box::pin(commit_linked(&mut partition, &config, &batches)).await;
    for path in [
        config.get_index_path(1, 1, 0, 0),
        config.get_messages_path(1, 1, 0, 40),
    ] {
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
    }
    Box::pin(partition.remove_sealed_segments_up_to(41)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    let clock = partition.consensus.tick_clock();
    let deadline = partition.retention_retry_deadline().unwrap();
    let backoff = deadline - clock.now();
    assert!(backoff > 0);
    while clock.now() < deadline {
        clock.advance();
    }
    partition.enable_tiering(PREFIX);

    let mut turns = Vec::new();
    for _ in 0..6 {
        let PartitionIoStep::Ready(plan) = partition.resume_io(&config).await else {
            panic!("expected ready work after {turns:?}");
        };
        turns.push(plan.continuation);
        if plan.continuation == Tiering {
            Box::pin(execute_partition_io_plan(&mut partition, &config, plan)).await;
            break;
        }
        Box::pin(execute_slow_retention_retry(
            &mut partition,
            &config,
            plan,
            backoff,
        ))
        .await;
    }
    assert!(
        turns.starts_with(&[RetentionSidecars, RetentionCleanup]),
        "{turns:?}"
    );
    assert!(
        partition.is_tiered(),
        "tiering never opened the chain: {turns:?}"
    );
}

#[cfg(unix)]
async fn slow_sidecar_retries_yield_to(work: crate::PartitionIoContinuation) {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition, retained_start, ticks_per_unlink) =
        Box::pin(fill_sidecar_retry_queue(root.path(), work == Eviction)).await;
    let retained_log = config.get_messages_path(1, 1, 0, retained_start);
    assert!(Path::new(&retained_log).is_file());
    if work == Eviction {
        let end = partition
            .sealed_segment_record(retained_start)
            .unwrap()
            .end_offset;
        store_for_eviction(&mut partition, &[retained_start]).await;
        confirm(&mut partition, &[retained_start]);
        assert_eq!(
            Box::pin(partition.evict_segments(IggyTimestamp::now(), end, KEEP_NOTHING)).await,
            SegmentEviction::default(),
        );
        assert_eq!(partition.maintenance.eviction, Some(end));
        // Fairness is measured once the store has confirmed the evictable copy.
        compio::time::timeout(Duration::from_secs(3), async {
            while !partition.drive_eviction_check() {
                compio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
    } else {
        partition.enable_tiering(PREFIX);
    }

    let mut retries = 0;
    let mut previous = None;
    for _ in 0..2 * RETENTION_SIDECAR_RETRIES_MAX {
        let PartitionIoStep::Ready(plan) = partition.resume_io(&config).await else {
            panic!("the full queue and maintenance should keep the lane ready");
        };
        assert_ne!(
            previous.replace(plan.continuation),
            Some(plan.continuation),
            "due sidecars and ready {work:?} must take turns"
        );
        if plan.continuation == RetentionSidecars {
            let PartitionIoStep::Ready(replanned) = partition.resume_io(&config).await else {
                panic!("sidecar work must stay ready until captured");
            };
            assert_eq!(replanned.continuation, RetentionSidecars);
            Box::pin(execute_slow_retention_retry(
                &mut partition,
                &config,
                replanned,
                ticks_per_unlink,
            ))
            .await;
            retries += 1;
        } else {
            assert_eq!(plan.continuation, work);
            // The first plan may not be captured if the shard has no slot.
            let PartitionIoStep::Ready(replanned) = partition.resume_io(&config).await else {
                panic!("maintenance should stay ready until captured");
            };
            assert_eq!(replanned.continuation, work);
            Box::pin(execute_partition_io_plan(
                &mut partition,
                &config,
                replanned,
            ))
            .await;
            if work == Eviction || partition.sealed_segment_record(retained_start).is_some() {
                break;
            }
        }
    }
    if work == Eviction {
        assert!(
            !Path::new(&retained_log).exists(),
            "eviction did not finish after {retries} failed sidecar retries"
        );
        assert_eq!(
            partition.log.segments()[0].location,
            SegmentLocation::Remote
        );
    } else {
        assert!(
            retries > 1,
            "tiering must span multiple turns with due sidecars"
        );
        assert!(
            partition.sealed_segment_record(retained_start).is_some(),
            "tiering did not finish after {retries} failed sidecar retries"
        );
    }
    assert_eq!(
        partition.maintenance.removing_sidecars.len(),
        RETENTION_SIDECAR_RETRIES_MAX
    );
    assert!(retries > 0, "maintenance must not bypass all sidecar work");
    Box::pin(assert_sidecars_continue(
        &mut partition,
        &config,
        ticks_per_unlink,
    ))
    .await;
}

#[cfg(unix)]
async fn assert_sidecars_continue(
    partition: &mut IggyPartition<IggyMessageBus>,
    config: &PartitionsConfig,
    ticks_per_unlink: u64,
) {
    // The remaining maintenance request has no job left. It must not
    // consume the lane turn that the next due sidecar can use.
    for _ in 0..2 {
        let PartitionIoStep::Ready(plan) = partition.resume_io(config).await else {
            panic!("due sidecars must still run without other ready work");
        };
        assert_eq!(plan.continuation, RetentionSidecars);
        Box::pin(execute_slow_retention_retry(
            partition,
            config,
            plan,
            ticks_per_unlink,
        ))
        .await;
    }
}

#[cfg(unix)]
async fn fill_sidecar_retry_queue(
    root: &Path,
    tiered: bool,
) -> (PartitionsConfig, IggyPartition<IggyMessageBus>, u64, u64) {
    let (config, mut partition) = Box::pin(linked_primary_on_disk(root)).await;
    if tiered {
        Box::pin(partition.open_segment_chain(PREFIX))
            .await
            .unwrap();
    }
    let retained_start = RETENTION_SIDECAR_RETRIES_MAX as u64 * 40;
    let batches: Vec<_> = (0..=retained_start + 40)
        .step_by(40)
        .map(|start| origin_batch(start, 2))
        .collect();
    Box::pin(commit_linked(&mut partition, &config, &batches)).await;
    for start in (0..retained_start).step_by(40) {
        let path = config.get_index_path(1, 1, 0, start);
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
    }
    Box::pin(partition.remove_sealed_segments_up_to(retained_start - 1)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    assert_eq!(
        partition.maintenance.removing_sidecars.len(),
        RETENTION_SIDECAR_RETRIES_MAX
    );

    let clock = partition.consensus.tick_clock();
    let deadline = partition.retention_retry_deadline().unwrap();
    // By the last retry, the first failure must already be due again.
    let ticks_per_unlink =
        (deadline - clock.now()).div_ceil((RETENTION_SIDECAR_RETRIES_MAX - 1) as u64);
    assert!(ticks_per_unlink > 0);
    while clock.now() < deadline {
        clock.advance();
    }
    (config, partition, retained_start, ticks_per_unlink)
}

#[cfg(unix)]
async fn execute_slow_retention_retry(
    partition: &mut IggyPartition<IggyMessageBus>,
    config: &PartitionsConfig,
    plan: crate::PartitionIoPlan,
    ticks_per_unlink: u64,
) {
    let captured = partition.capture_io(plan, config).unwrap().unwrap();
    let crate::PartitionIoJob::Retention(cleanup) = &captured.job else {
        panic!("expected a retention job, got {:?}", plan.continuation);
    };
    let path = cleanup.paths.iter().flatten().next().unwrap();
    let (started, release, finished) = crate::io::test_file_op::hold(path.clone(), 0);
    let mut job = Box::pin(captured.job.execute());
    assert!(matches!(
        futures::future::select(started, job.as_mut()).await,
        futures::future::Either::Left((Ok(()), _))
    ));
    let clock = partition.consensus.tick_clock();
    for _ in 0..ticks_per_unlink {
        clock.advance();
    }
    release.send(()).unwrap();
    finished.await.unwrap();
    let result = job.await;
    assert!(matches!(
        (plan.continuation, &result),
        (
            RetentionSidecars,
            crate::PartitionIoResult::Retention(RetentionIoResult::SidecarsPending)
        ) | (
            RetentionCleanup,
            crate::PartitionIoResult::Retention(RetentionIoResult::LogPending)
        )
    ));
    partition.accept_io(captured.identity, result).unwrap();
    if let Some(gate) = captured.gate {
        gate.release();
    }
}

#[compio::test]
async fn given_confirmed_segments_below_the_floor_when_evicting_should_record_each_and_unlink_its_log()
 {
    let (directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    confirm(&mut partition, &SEALED);
    Box::pin(store_for_eviction(&mut partition, &SEALED)).await;
    let size = partition.stats.size_bytes_inconsistent();
    let sealed = SEALED.map(|start| partition.sealed_segment_record(start).unwrap());

    Box::pin(evict(&mut partition, u64::MAX, KEEP_NOTHING)).await;

    assert_eq!(
        locations(&partition),
        [
            SegmentLocation::Remote,
            SegmentLocation::Remote,
            SegmentLocation::Local
        ]
    );
    for start_offset in SEALED {
        assert!(!log_exists(directory.path(), start_offset));
        assert!(
            directory
                .path()
                .join(format!("{start_offset:020}.index"))
                .exists()
        );
    }
    assert!(log_exists(
        directory.path(),
        partition.log.active_segment().start_offset
    ));
    assert_eq!(
        chain_records(directory.path()).await,
        [
            ChainRecord::Sealed(sealed[0]),
            ChainRecord::Sealed(sealed[1]),
            ChainRecord::Remote(sealed[0]),
            ChainRecord::Remote(sealed[1]),
        ]
    );
    assert_eq!(
        partition.stats.size_bytes_inconsistent(),
        size,
        "an evicted segment still counts toward the partition's size"
    );
    assert!(
        partition.log.storages()[0]
            .segment_and_index_paths()
            .0
            .is_none()
    );
}

#[compio::test]
async fn given_a_floor_inside_the_sealed_run_when_evicting_should_stop_above_it() {
    let (directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    confirm(&mut partition, &SEALED);
    Box::pin(store_for_eviction(&mut partition, &SEALED)).await;
    let floor = partition.sealed_segment_record(0).unwrap().end_offset;

    Box::pin(evict(&mut partition, floor, KEEP_NOTHING)).await;

    assert_eq!(
        locations(&partition),
        [
            SegmentLocation::Remote,
            SegmentLocation::Local,
            SegmentLocation::Local
        ]
    );
    assert!(log_exists(directory.path(), 2));
}

/// A replica whose bytes differ from what the floor names keeps them, and so
/// does every segment behind the first unmatched one.
#[compio::test]
async fn given_a_segment_whose_hash_no_advance_matched_when_evicting_should_stop_at_it() {
    let (directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let first = partition.sealed_segment_record(0).unwrap();
    Box::pin(store_for_eviction(&mut partition, &SEALED)).await;
    assert!(!partition.confirm_segment_hash(0, first.end_offset, &[0; 32]));
    assert!(!partition.confirm_segment_hash(0, first.end_offset + 1, &first.hash));
    confirm(&mut partition, &SEALED[1..]);

    let eviction = Box::pin(evict(&mut partition, u64::MAX, KEEP_NOTHING)).await;

    assert_eq!(eviction, SegmentEviction::default());
    assert!(
        locations(&partition)
            .iter()
            .all(|location| *location == SegmentLocation::Local)
    );
    assert!(log_exists(directory.path(), 0));
    assert_eq!(chain_records(directory.path()).await.len(), 2);
}

#[compio::test]
async fn given_segments_inside_the_local_envelope_when_evicting_should_keep_them() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    confirm(&mut partition, &SEALED);
    let last_sealed = partition.log.segments()[1].size.as_bytes_u64();

    let unbounded = LocalEnvelope {
        age: IggyExpiry::NeverExpire,
        size: None,
    };
    Box::pin(evict(&mut partition, u64::MAX, unbounded)).await;
    assert!(
        locations(&partition)
            .iter()
            .all(|location| *location == SegmentLocation::Local)
    );

    let one_segment = LocalEnvelope {
        age: IggyExpiry::NeverExpire,
        size: Some(last_sealed),
    };
    Box::pin(store_for_eviction(&mut partition, &SEALED)).await;
    Box::pin(evict(&mut partition, u64::MAX, one_segment)).await;
    assert_eq!(
        locations(&partition),
        [
            SegmentLocation::Remote,
            SegmentLocation::Local,
            SegmentLocation::Local
        ]
    );
}

#[compio::test]
async fn given_a_partition_without_a_chain_when_evicting_should_evict_nothing() {
    let (directory, mut partition) = Box::pin(partition_with_sealed_segments(&segment_records(
        RECEIVER_OPS,
    )))
    .await;

    let eviction = Box::pin(evict(&mut partition, u64::MAX, KEEP_NOTHING)).await;

    assert_eq!(eviction, SegmentEviction::default());
    assert!(log_exists(directory.path(), 0));
}

/// A crash between the record's fsync and the unlink: boot keeps the segment
/// local, and the resumed eviction unlinks it without a second record.
#[compio::test]
async fn given_an_eviction_cut_short_after_its_record_when_rebooted_should_resume_without_a_second_record()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, partition) = Box::pin(tiered_partition_on_disk(root.path())).await;
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let first = partition.sealed_segment_record(0).unwrap();
    let path = chain_path(&directory.to_string_lossy());
    let valid_len = std::fs::metadata(&path).unwrap().len();
    append_record(&path, valid_len, &ChainRecord::Remote(first))
        .await
        .unwrap();
    drop(partition);

    let mut partition = Box::pin(reboot(&config)).await;
    assert_eq!(partition.log.segments()[0].location, SegmentLocation::Local);
    assert_eq!(partition.sealed_segment_record(0), Some(first));
    confirm(&mut partition, &[0]);
    Box::pin(store_for_eviction(&mut partition, &[0])).await;
    Box::pin(evict(&mut partition, first.end_offset, KEEP_NOTHING)).await;

    assert_eq!(
        partition.log.segments()[0].location,
        SegmentLocation::Remote
    );
    assert!(!log_exists(&directory, 0));
    assert_eq!(
        std::fs::metadata(&path).unwrap().len(),
        valid_len + RECORD_SIZE as u64,
        "the record a crash left durable is not appended again"
    );
}

/// After an eviction finished, boot serves the segment as remote again.
#[compio::test]
async fn given_an_evicted_segment_when_rebooted_should_keep_it_remote() {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(tiered_partition_on_disk(root.path())).await;
    confirm(&mut partition, &SEALED);
    Box::pin(store_for_eviction(&mut partition, &SEALED)).await;
    Box::pin(evict(&mut partition, u64::MAX, KEEP_NOTHING)).await;
    let before: Vec<_> = partition
        .log
        .segments()
        .iter()
        .map(|segment| (segment.start_offset, segment.end_offset, segment.location))
        .collect();
    drop(partition);

    let partition = Box::pin(reboot(&config)).await;

    let after: Vec<_> = partition
        .log
        .segments()
        .iter()
        .map(|segment| (segment.start_offset, segment.end_offset, segment.location))
        .collect();
    assert_eq!(after, before);
    assert_eq!(partition.object_prefix(), Some(PREFIX));
}

/// Retention raises the trim point before it unlinks, so boot neither refuses
/// the moved front nor brings back the remote segment it removed.
#[compio::test]
async fn given_retention_of_an_evicted_segment_when_rebooted_should_accept_the_new_front() {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(tiered_partition_on_disk(root.path())).await;
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    confirm(&mut partition, &SEALED);
    Box::pin(store_for_eviction(&mut partition, &SEALED)).await;
    let first_end = partition.sealed_segment_record(0).unwrap().end_offset;
    Box::pin(evict(&mut partition, first_end, KEEP_NOTHING)).await;

    Box::pin(partition.remove_sealed_segments_up_to(first_end)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;

    assert_eq!(partition.chain_trim_point(), Some(first_end));
    assert!(partition.sealed_segment_record(0).is_none());
    assert_eq!(
        chain_records(&directory).await.last(),
        Some(&ChainRecord::TrimPoint(first_end))
    );
    assert!(!directory.join(format!("{:020}.index", 0)).exists());
    drop(partition);

    let partition = Box::pin(reboot(&config)).await;
    assert_eq!(partition.log.segments()[0].start_offset, first_end + 1);
    assert_eq!(partition.chain_trim_point(), Some(first_end));
}

/// A boot re-anchor leaves a gap its anchor certifies. Once retention removes
/// the segment before the gap, only the trim point can vouch for the front.
#[compio::test]
async fn given_retention_of_the_segment_before_an_anchored_gap_when_rebooted_should_accept_the_front()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, partition) = Box::pin(tiered_partition_on_disk(root.path())).await;
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let first_end = partition
        .sealed_segment_record(SEALED[0])
        .unwrap()
        .end_offset;
    let planted_start = partition.log.active_segment().start_offset;
    drop(partition);
    for extension in ["log", "index"] {
        std::fs::remove_file(directory.join(format!("{:020}.{extension}", SEALED[1]))).unwrap();
    }
    crate::segment_anchor::write_anchor(
        &directory.to_string_lossy(),
        crate::segment_anchor::SegmentAnchor {
            planted_start,
            sealed_start: SEALED[0],
            sealed_end: first_end,
        },
    )
    .await
    .unwrap();
    // A real lease gap has no seal inside it. The fixture originally wrote
    // messages at SEALED[1], so its second seal also has to go.
    let directory_name = directory.to_string_lossy();
    let chain = read_chain(&directory_name).await.unwrap().unwrap();
    let [ChainRecord::Sealed(first), ChainRecord::Sealed(second)] = chain.records.as_slice() else {
        panic!("expected the two fixture seals");
    };
    assert_eq!([first.start_offset, second.start_offset], SEALED);
    crate::segment_chain::truncate_chain(&directory_name, chain.valid_len - RECORD_SIZE as u64)
        .await
        .unwrap();
    let mut partition = Box::pin(reboot(&config)).await;
    assert_eq!(partition.log.segments().len(), 2);

    Box::pin(partition.remove_sealed_segments_up_to(first_end)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;

    assert_eq!(partition.log.segments().len(), 1);
    assert_eq!(partition.chain_trim_point(), Some(planted_start - 1));
    assert_eq!(
        chain_records(&directory).await.last(),
        Some(&ChainRecord::TrimPoint(planted_start - 1))
    );
    drop(partition);

    let partition = Box::pin(reboot(&config)).await;
    assert_eq!(partition.log.segments()[0].start_offset, planted_start);
    assert_eq!(partition.chain_trim_point(), Some(planted_start - 1));
}

/// A front that the chain records left the disk with neither retention nor
/// an eviction. Served, the copy would record the offset before its new
/// front as the trim point, and its primary would commit it as a
/// truncation that every replica applies.
#[compio::test]
async fn given_a_lost_front_segment_that_the_chain_records_when_rebooted_should_refuse_the_copy() {
    let root = tempfile::tempdir().unwrap();
    let (config, partition) = Box::pin(tiered_partition_on_disk(root.path())).await;
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    assert_eq!(partition.chain_trim_point(), None);
    drop(partition);
    for extension in ["log", "index"] {
        std::fs::remove_file(directory.join(format!("{:020}.{extension}", SEALED[0]))).unwrap();
    }

    let refusal = match Box::pin(offered_truncation(&config)).await {
        Err(PartitionRecoveryError::Refused { reason, .. }) => reason,
        Err(error) => panic!("{error}"),
        Ok(offered) => {
            panic!("boot served the copy, and its primary offers the truncation {offered:?}")
        }
    };
    assert!(
        matches!(
            refusal,
            PartitionRecoveryRefusal::MissingSealedSegment {
                start_offset
            } if start_offset == SEALED[0]
        ),
        "{refusal}"
    );
}

/// The truncation that the primary of the copy boot rebuilds from `config`
/// offers once its chain is complete, or the refusal of the copy.
async fn offered_truncation(
    config: &PartitionsConfig,
) -> Result<Option<u64>, PartitionRecoveryError> {
    drop(
        crate::segment_recovery::load_persisted_segments(
            config,
            IggyNamespace::new(1, 1, 0),
            config.segment_size,
            false,
            &PartitionStats::default(),
        )
        .await?,
    );
    let mut partition = Box::pin(reboot(config)).await;
    partition.enable_tiering(PREFIX);
    Box::pin(settle_partition_io(&mut partition, config)).await;
    Ok(partition.trim_point_to_commit(None))
}

#[compio::test]
async fn given_a_chain_of_another_incarnation_when_adopting_should_refuse_it() {
    let (directory, partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let chain = read_chain(&directory.path().to_string_lossy())
        .await
        .unwrap()
        .unwrap();
    drop(partition);

    let mut other = Box::new(test_partition_with_replicas(3));
    other.set_partition_dir(directory.path().to_string_lossy().into_owned());
    other.set_created_revision(PREFIX.created_revision + 1);
    assert!(matches!(
        other.adopt_segment_chain(&chain),
        Err(ChainError::Prefix { recorded }) if recorded == PREFIX
    ));
    let moved = ObjectPrefix {
        partition_id: PREFIX.partition_id + 1,
        ..PREFIX
    };
    let moved_chain = crate::segment_chain::Chain {
        prefix: moved,
        ..chain
    };
    other.set_created_revision(PREFIX.created_revision);
    assert!(other.adopt_segment_chain(&moved_chain).is_err());
    assert!(other.object_prefix().is_none());
}

/// The backup copies the chain, which grows with the partition, through one
/// buffer the plan has to reserve.
#[compio::test]
async fn given_a_tiered_receiver_when_an_install_backs_up_should_charge_the_copy_buffer() {
    const STEPS_MAX: usize = 128;
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(tiered_partition_with_wal(root.path())).await;
    set_offset_dirs_under(
        &mut partition,
        Path::new(&config.get_partition_path(1, 1, 0)),
    );
    let file_phase_charge = crate::io::file_phase_charge::<PingPongSuperblock>(
        std::iter::once(partition.partition_dir.as_deref())
            .chain(ConsumerKind::ALL.map(|kind| partition.consumer_offsets_dir(kind)))
            .flatten(),
    )
    .unwrap();
    let prepare = checksummed_segment_prepare(1, 0, 0, b"payload");
    let body = prepare.as_slice()[size_of::<PrepareHeader>()..].to_vec();
    let artifact = consensus::StateArtifact::for_bytes(
        consensus::state_manifest::artifact_kind::SEGMENT_LOG,
        0,
        &body,
    );
    let staged = partition
        .spill_transfer_segment(&artifact, body, None)
        .await
        .unwrap();
    let wire = crate::state_transfer::ConsumerOffsetsWire {
        producers: Vec::new(),
        dedup_capacity: consensus::PARTITION_DEDUP_CLIENTS_MAX,
        prepare_checksum: Some(prepare.header().checksum),
        checkpoint_prepare: prepare.as_slice().to_vec(),
        next_offset: 1,
        ..Default::default()
    };
    partition
        .queue_state_transfer_install(1, vec![staged], &wire.encode(), 1)
        .unwrap();
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());

    let mut backups = 0;
    for _ in 0..STEPS_MAX {
        match partition.resume_io(&config).await {
            crate::PartitionIoStep::Ready(plan) => {
                let captured = partition.capture_io(plan, &config).unwrap().unwrap();
                if matches!(
                    captured.job,
                    crate::PartitionIoJob::Transfer(crate::io::TransferFileJob::Backup {
                        begin: true,
                        ..
                    })
                ) {
                    assert_eq!(
                        plan.allocation_charge,
                        file_phase_charge + crate::install_backup::COPY_BUFFER_BYTES
                    );
                    backups += 1;
                }
                let result = captured.job.execute().await;
                partition.accept_io(captured.identity, result).unwrap();
                if let Some(gate) = captured.gate {
                    gate.release();
                }
            }
            crate::PartitionIoStep::Progress => {}
            crate::PartitionIoStep::Pending => {
                persistence
                    .drain_with_timeout(compio::runtime::time::sleep)
                    .await
                    .unwrap();
            }
            crate::PartitionIoStep::InstallFinished { outcome, .. } => {
                outcome.unwrap();
                break;
            }
            crate::PartitionIoStep::WireActions(_)
            | crate::PartitionIoStep::Transition(_)
            | crate::PartitionIoStep::PrimaryTransfer(_)
            | crate::PartitionIoStep::ViewApplied { .. }
            | crate::PartitionIoStep::QuarantineFinished(_)
            | crate::PartitionIoStep::TransferReady => panic!("unexpected install continuation"),
        }
    }
    assert_eq!(backups, 1);
}

/// One-message records per segment of [`tiered_partition_with_wal`].
const WAL_RECORDS_PER_SEGMENT: u64 = 2;

/// A backup with a prepare WAL and a chain under `root`.
pub(super) async fn tiered_partition_with_wal(
    root: &Path,
) -> (PartitionsConfig, IggyPartition<RecordingBus>) {
    let mut config = repair_config();
    config.path_layout.streams_root = root.to_string_lossy().into_owned();
    let directory = config.get_partition_path(1, 1, 0);
    std::fs::create_dir_all(&directory).unwrap();
    let (mut partition, _) = recording_partition_at(1, 3);
    partition.set_partition_dir(directory);
    partition.runtime_options.durability = iggy_common::Durability::Replicated;
    partition.runtime_options.consumer_offset_durability = iggy_common::Durability::Replicated;
    let segment_size = wal_segment_size();
    partition.runtime_options.segment_size = Some(segment_size);
    partition.log.active_segment_mut().max_size = segment_size;
    partition.open_persistence().await.unwrap();
    partition.log.retire_front().unwrap();
    partition.install_empty_segment(&config, 0).await.unwrap();
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    Box::pin(partition.open_segment_chain(PREFIX))
        .await
        .unwrap();
    (config, partition)
}

pub(super) fn wal_segment_size() -> IggyByteSize {
    let record_len = checksummed_segment_prepare(1, 0, 0, b"payload")
        .as_slice()
        .len()
        - size_of::<PrepareHeader>();
    IggyByteSize::from(WAL_RECORDS_PER_SEGMENT * record_len as u64)
}

/// Replicate and commit one record per offset, each as op `offset + 1`.
/// Returns the checksum the next prepare chains to.
pub(super) async fn replicate_offsets(
    partition: &mut IggyPartition<RecordingBus>,
    config: &PartitionsConfig,
    offsets: std::ops::RangeInclusive<u64>,
    mut parent: u128,
) -> u128 {
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    for offset in offsets {
        let op = offset + 1;
        let prepare = checksummed_segment_prepare(op, parent, offset, b"payload");
        parent = prepare.header().checksum;
        let writer = hold_wal_writer(&persistence);
        Box::pin(partition.on_replicate(prepare)).await;
        writer.await;
        Box::pin(commit_on_heartbeat(partition, config, op)).await;
        Box::pin(settle_partition_io(partition, config)).await;
    }
    parent
}

/// Run one WAL checkpoint to its end.
pub(super) async fn checkpoint_wal(
    partition: &mut IggyPartition<RecordingBus>,
    config: &PartitionsConfig,
) {
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    let writer = hold_wal_writer(&persistence);
    partition.checkpoint_persistence(config).await;
    Box::pin(settle_partition_io(partition, config)).await;
    writer.await;
    Box::pin(settle_partition_io(partition, config)).await;
}

/// The WAL links its checkpoint-cursor segment and boot reads it, so a sealed
/// segment the checkpoint has not passed stays until the checkpoint moves on.
#[compio::test]
async fn given_the_wal_checkpoint_in_a_sealed_segment_when_evicting_should_wait_for_it_to_pass() {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(tiered_partition_with_wal(root.path())).await;
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    Box::pin(replicate_offsets(
        &mut partition,
        &config,
        0..=WAL_RECORDS_PER_SEGMENT,
        0,
    ))
    .await;
    let checkpoint = persistence.segment_checkpoint().unwrap();
    assert_eq!(
        checkpoint.start_offset, 0,
        "the checkpoint is in the sealed segment"
    );
    confirm(&mut partition, &[0]);
    Box::pin(store_for_eviction(&mut partition, &[0])).await;

    Box::pin(evict(&mut partition, u64::MAX, KEEP_NOTHING)).await;
    assert_eq!(partition.log.segments()[0].location, SegmentLocation::Local);
    assert!(directory.join(format!("{:020}.log", 0)).is_file());
    assert!(partition.needs_persistence_checkpoint());

    Box::pin(checkpoint_wal(&mut partition, &config)).await;
    let moved = persistence.segment_checkpoint().unwrap();
    assert!(
        moved.start_offset > 0,
        "the checkpoint moved past the sealed segment: {moved:?}"
    );
    Box::pin(evict(&mut partition, u64::MAX, KEEP_NOTHING)).await;
    assert_eq!(
        partition.log.segments()[0].location,
        SegmentLocation::Remote
    );
    assert!(!directory.join(format!("{:020}.log", 0)).exists());
}

/// Boot marks every recovered segment dirty, and a remote one has no `.log`
/// for the checkpoint to sync.
#[compio::test]
async fn given_an_evicted_segment_when_checkpointing_after_a_reboot_should_not_need_its_log() {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(tiered_partition_with_wal(root.path())).await;
    let directory = config.get_partition_path(1, 1, 0);
    let parent = Box::pin(replicate_offsets(
        &mut partition,
        &config,
        0..=WAL_RECORDS_PER_SEGMENT,
        0,
    ))
    .await;
    confirm(&mut partition, &[0]);
    Box::pin(store_for_eviction(&mut partition, &[0])).await;
    partition.persistence.as_ref().unwrap().request_checkpoint();
    Box::pin(checkpoint_wal(&mut partition, &config)).await;
    Box::pin(evict(&mut partition, u64::MAX, KEEP_NOTHING)).await;
    assert_eq!(
        partition.log.segments()[0].location,
        SegmentLocation::Remote
    );
    let uncheckpointed = WAL_RECORDS_PER_SEGMENT + 1;
    Box::pin(replicate_offsets(
        &mut partition,
        &config,
        uncheckpointed..=uncheckpointed,
        parent,
    ))
    .await;
    hold_wal_writer(partition.persistence.as_ref().unwrap()).await;
    drop(partition);

    // The server's order: the WAL is read before recovery cuts the segments
    // back to its checkpoint.
    let wal = Path::new(&directory).join("prepares-0");
    let recovered_wal = PartitionPersistence::open(&wal, IggyNamespace::new(1, 1, 0).inner(), 0)
        .await
        .unwrap();
    let recovered = crate::segment_recovery::load_persisted_segments_with_checkpoint(
        &config,
        IggyNamespace::new(1, 1, 0),
        wal_segment_size(),
        false,
        &PartitionStats::default(),
        recovered_wal.0.segment_checkpoint(),
    )
    .await
    .unwrap();
    let (mut partition, _) = recording_partition_at(1, 3);
    partition.set_partition_dir(directory.clone());
    partition.runtime_options.durability = iggy_common::Durability::Replicated;
    partition.runtime_options.consumer_offset_durability = iggy_common::Durability::Replicated;
    partition.runtime_options.segment_size = Some(wal_segment_size());
    partition.log.retire_front().unwrap();
    crate::partition_storage::hydrate_partition_log(&mut partition, &directory, 1, 1, 0, recovered)
        .await
        .unwrap();
    partition
        .open_persistence_with_recovered(
            journal::partition_journal::PARTITION_WAL_BYTES_MAX,
            std::time::Duration::ZERO,
            Some(recovered_wal),
        )
        .await
        .unwrap();
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    assert_eq!(
        partition.log.segments()[0].location,
        SegmentLocation::Remote
    );
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    let before = persistence.checkpoint_op();
    // Sealing the second segment persisted its commit before the reboot.
    assert_eq!(partition.consensus().commit_max(), uncheckpointed + 1);
    partition.commit_journal(&config).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;

    persistence.request_checkpoint();
    Box::pin(checkpoint_wal(&mut partition, &config)).await;

    assert!(
        persistence.failure().is_none(),
        "{:?}",
        persistence.failure()
    );
    assert!(partition.fatal().is_none(), "{:?}", partition.fatal());
    assert!(persistence.checkpoint_op() > before);
}

/// The record is durable before the unlink, so a failed unlink costs only a
/// retry, which appends nothing.
#[compio::test]
async fn given_an_unlink_failing_after_the_record_when_evicting_should_retry_it_without_a_second_record()
 {
    let (directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    confirm(&mut partition, &SEALED[..1]);
    Box::pin(store_for_eviction(&mut partition, &SEALED[..1])).await;
    let floor = partition.sealed_segment_record(0).unwrap().end_offset;
    let log = directory.path().join(format!("{:020}.log", 0));
    let bytes = std::fs::read(&log).unwrap();
    // Unlinking a directory fails even for root.
    std::fs::remove_file(&log).unwrap();
    std::fs::create_dir(&log).unwrap();

    Box::pin(evict(&mut partition, floor, KEEP_NOTHING)).await;

    assert!(partition.fatal().is_none());
    assert_eq!(partition.log.segments()[0].location, SegmentLocation::Local);
    let records = chain_records(directory.path()).await;
    assert!(
        matches!(records.last(), Some(ChainRecord::Remote(record)) if record.start_offset == 0)
    );

    std::fs::remove_dir(&log).unwrap();
    std::fs::write(&log, bytes).unwrap();
    Box::pin(evict(&mut partition, floor, KEEP_NOTHING)).await;

    assert_eq!(
        partition.log.segments()[0].location,
        SegmentLocation::Remote
    );
    assert!(!log.exists());
    assert_eq!(chain_records(directory.path()).await, records);
}
