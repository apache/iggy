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

//! The upload-first produce path on a shard that hosts a primary which
//! places its batches.

use super::object_deletes::Shared;
use super::segment_uploads::{namespace, pumped, staged_revision, until};
use super::*;
use crate::fresh_writes::{FRESH_PARTITION_PENDING_BYTES_MAX, FRESH_UPLOAD_DEADLINE};
use crate::rewrite_pacing::{BACKLOG_DELAY_MAX, LONG_TERM_BACKLOG_LIMIT};
use crate::{FRESH_OBJECT_BYTES, FRESH_PENDING_BYTES_MAX};
use futures::future::LocalBoxFuture;
use iggy_binary_protocol::placement::{PLACED_BATCH_SIZE, PlacedBatch};
use iggy_object_store::{
    FreshBatch, FreshIndex, FreshObjectHeader, FreshObjectId, FreshPartition, InlineTierExecutor,
    KeyLayout, MemoryStore, ObjectStore, ObjectStoreError, PartitionManifest, PutBody, PutOptions,
    RecordingStore, SealedFreshObject, StoreCall, StoreCalls, TierScopeToken, is_fresh_object,
};
use metadata::stm::store_duties::StoreRelease;

use partitions::{
    ExecutorFreshUploader, ExecutorLongTermWriter, ExecutorManifestPublisher, ExecutorObjects,
    FRESH_DELETES_PER_BATCH, FRESH_OBJECTS_PER_SWEEP, FreshDeleteOutcome, FreshListOutcome,
    FreshListRequest, FreshObjectSweeper, FreshObjectUploader, FreshUploadOutcome,
    MANIFEST_STORE_INTERVAL, ManifestBase, ManifestPublishOutcome, ManifestPublisher,
    RemoteSegments,
};

mod caps;
mod manifests;
mod merges;
mod mode_switches;
mod placing_backups;
mod shard_sweeps;
mod sweeps;
mod upload_slots;
mod uploads;

pub(super) fn layout() -> KeyLayout {
    KeyLayout::new("fresh-test").unwrap()
}

type MemoryUploader = ExecutorFreshUploader<InlineTierExecutor<MemoryStore>>;

/// An interval long enough that the sends a test submits together after an
/// upload share one window.
pub(super) const LONG_INTERVAL: Duration = Duration::from_millis(500);

/// A wait for proof rows longer than any test, so that only the windows a
/// test sends carry them and the store holds no object of rows alone.
pub(super) const NO_CONFIRMATION: Duration = Duration::from_secs(3600);

/// Uploads into a memory store, unless told to refuse.
pub(super) struct TestUploader {
    uploader: MemoryUploader,
    pub(super) refuses: Cell<bool>,
    /// The first attempts that fail, in the order they come.
    pub(super) fails_first: Cell<u32>,
    attempts: Cell<u32>,
    /// What [`FreshObjectUploader::store_retries`] says.
    pub(super) store_retries: Cell<bool>,
}

impl TestUploader {
    pub(super) fn new() -> Rc<Self> {
        Rc::new(Self {
            uploader: ExecutorFreshUploader::new(
                InlineTierExecutor::new(MemoryStore::new()),
                layout(),
            ),
            refuses: Cell::new(false),
            fails_first: Cell::new(0),
            attempts: Cell::new(0),
            store_retries: Cell::new(false),
        })
    }

    pub(super) fn store(&self) -> &MemoryStore {
        self.uploader.executor().store()
    }
}

impl FreshObjectUploader for TestUploader {
    fn upload(
        &self,
        object_id: FreshObjectId,
        bytes: bytes::Bytes,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, FreshUploadOutcome> {
        let attempt = self.attempts.get();
        self.attempts.set(attempt + 1);
        if self.refuses.get() || attempt < self.fails_first.get() {
            Box::pin(std::future::ready(Ok(Err(ObjectStoreError::Unavailable(
                "503".to_owned(),
            )))))
        } else {
            self.uploader.upload(object_id, bytes, scope)
        }
    }

    fn store_retries(&self) -> bool {
        self.store_retries.get()
    }
}

/// A shard whose partition [`namespace`] is a single-replica primary on disk
/// that places its batches.
pub(super) async fn placing_owner(directory: &Path) -> IoTestShard {
    Box::pin(placing_owner_of_topic(
        directory,
        TopicRuntimeOptions::default(),
    ))
    .await
}

/// [`placing_owner`] whose committed topic resolves to the options
/// `committed`. Proof rows wait for the windows of the test's sends, so
/// that the store holds only the objects of those sends.
async fn placing_owner_of_topic(directory: &Path, committed: TopicRuntimeOptions) -> IoTestShard {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner_of_topic(&bus, None, None, None, committed);
    Box::pin(placing(owner, directory)).await
}

/// [`placing_owner`] whose committed topic is a geo topic that sets
/// `durations` for itself.
async fn placing_owner_of_geo_topic(
    directory: &Path,
    durations: iggy_common::GeoTopicDurations,
) -> IoTestShard {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner_of_geo_topic(&bus, durations);
    Box::pin(placing(owner, directory)).await
}

/// `owner` with its partition [`namespace`] a single-replica primary on
/// disk that places its batches.
async fn placing(owner: IoTestShard, directory: &Path) -> IoTestShard {
    let partitions = owner.plane.partitions();
    partitions.set_io_notifier(
        owner.partition_io.notifier(),
        owner.partition_io.limits.bytes_max(),
    );
    let partition = partitions.get_mut_by_ns(&namespace()).unwrap();
    partition.set_runtime_options(TopicRuntimeOptions {
        messages_required_to_save: Some(1),
        places_batches: true,
        ..Default::default()
    });
    attach_segment_files(partition, directory, false).await;
    partition.register_builtin_state_machines().unwrap();
    owner.set_fresh_confirm_after(NO_CONFIRMATION);
    owner
}

/// Make the partition beside [`namespace`] place its batches too.
fn place_other_partition(owner: &IoTestShard) -> IggyNamespace {
    place_partition(owner, IggyNamespace::new(0, 0, 1))
}

/// Make `partition` place its batches.
fn place_partition(owner: &IoTestShard, partition: IggyNamespace) -> IggyNamespace {
    let placing = owner.plane.partitions().get_mut_by_ns(&partition).unwrap();
    placing.set_runtime_options(TopicRuntimeOptions {
        places_batches: true,
        ..Default::default()
    });
    placing.register_builtin_state_machines().unwrap();
    partition
}

/// Make the last partition of the shard a primary in normal status that
/// places its batches and commits nothing: the other replica of its group
/// never answers. Once its pipeline is full, it has no room for a request.
pub(super) fn place_stuck_partition(owner: &IoTestShard) -> IggyNamespace {
    place_partition(owner, stuck_partition(owner))
}

/// Make the last partition of the shard a primary in normal status that
/// commits nothing, as [`place_stuck_partition`] does, without placing its
/// batches.
fn stuck_partition(owner: &IoTestShard) -> IggyNamespace {
    const SILENT_REPLICA: u8 = 1;
    let stuck = IggyNamespace::new(0, 0, 2);
    owner.bus.set_replica_forward_fn(Box::new(|_, _, _| Ok(())));
    connect_replica_on(&owner.bus, SILENT_REPLICA, 1);
    let partitions = owner.plane.partitions();
    partitions.remove(&stuck).unwrap();
    let consensus = VsrConsensus::new(
        1,
        0,
        2,
        stuck.inner(),
        Rc::clone(&owner.bus),
        LocalPipeline::new(),
    );
    consensus.init();
    partitions.insert(
        stuck,
        IggyPartition::with_in_memory_storage(
            Arc::new(PartitionStats::default()),
            consensus,
            IggyByteSize::from(SEGMENT_BYTES),
        ),
    );
    stuck
}

/// Answer the prepares `ops` of `partition` for the replica of its group
/// that never answers by itself.
pub(super) async fn acknowledge(
    owner: &IoTestShard,
    partition: IggyNamespace,
    ops: RangeInclusive<u64>,
) {
    for op in ops {
        let prepare = owner
            .plane
            .partitions()
            .get_by_ns(&partition)
            .unwrap()
            .consensus()
            .with_pipeline(|pipeline| pipeline.entry_by_op(op).unwrap().header);
        let ack = Message::<PrepareOkHeader>::new(size_of::<PrepareOkHeader>()).transmute_header(
            |_, ack: &mut PrepareOkHeader| {
                ack.command = Command::PrepareOk;
                ack.cluster = prepare.cluster;
                ack.replica = 1;
                ack.view = prepare.view;
                ack.op = prepare.op;
                ack.prepare_checksum = prepare.checksum;
                ack.operation = prepare.operation;
                ack.group = prepare.group;
                ack.size = u32::try_from(size_of::<PrepareOkHeader>()).unwrap();
                ack.seal();
            },
        );
        owner.on_message(MessageBag::PrepareOk(ack)).await;
    }
}

/// Submit one send of a message of `payload_len` bytes, as a producer does.
/// Returns where its answer arrives.
pub(super) fn submit_send(
    owner: &IoTestShard,
    request: u64,
    payload_len: usize,
) -> Receiver<Option<Message<GenericHeader>>> {
    submit_send_to(owner, namespace(), request, payload_len)
}

/// [`submit_send`] to `partition`.
pub(super) fn submit_send_to(
    owner: &IoTestShard,
    partition: IggyNamespace,
    request: u64,
    payload_len: usize,
) -> Receiver<Option<Message<GenericHeader>>> {
    submit_request(owner, sized_send_request(partition, request, payload_len))
}

/// Submit `request`, as its producer does. Returns where its answer arrives.
pub(super) fn submit_request(
    owner: &IoTestShard,
    request: Message<RoutedRequestHeader>,
) -> Receiver<Option<Message<GenericHeader>>> {
    let (reply, answer) = channel(1);
    owner.senders[0]
        .try_send(ShardFrame::lifecycle(LifecycleFrame::PartitionSubmit {
            request,
            reply,
            attachment: None,
        }))
        .unwrap();
    answer
}

/// [`submit_send`] that waits for room in the shard's inbox, for a test that
/// submits more sends at once than the inbox holds.
async fn submit_send_when_room(
    owner: &IoTestShard,
    request: u64,
    payload_len: usize,
) -> Receiver<Option<Message<GenericHeader>>> {
    submit_send_to_when_room(owner, namespace(), request, payload_len).await
}

/// [`submit_send_when_room`] to `partition`.
async fn submit_send_to_when_room(
    owner: &IoTestShard,
    partition: IggyNamespace,
    request: u64,
    payload_len: usize,
) -> Receiver<Option<Message<GenericHeader>>> {
    let (reply, answer) = channel(1);
    let mut frame = ShardFrame::lifecycle(LifecycleFrame::PartitionSubmit {
        request: sized_send_request(partition, request, payload_len),
        reply,
        attachment: None,
    });
    loop {
        match owner.senders[0].try_send(frame) {
            Ok(()) => return answer,
            Err(crossfire::TrySendError::Full(refused)) => {
                frame = refused;
                compio::time::sleep(TASK_POLL_INTERVAL).await;
            }
            Err(crossfire::TrySendError::Disconnected(_)) => panic!("the shard's inbox is gone"),
        }
    }
}

/// The status of the answer to a send, once it is there.
pub(super) fn status(answer: &Receiver<Option<Message<GenericHeader>>>) -> u32 {
    answer
        .try_recv()
        .unwrap()
        .unwrap()
        .try_into_typed::<iggy_binary_protocol::ReplyHeader>()
        .unwrap()
        .header()
        .status
}

/// Objects with data this shard stored: every object it stored but those
/// of proof rows alone.
pub(super) fn data_objects_stored(owner: &IoTestShard) -> u64 {
    let metrics = owner.metrics();
    metrics.fresh_uploads_value().0 - metrics.fresh_confirmations_value()
}

/// Ops the partition `partition` committed.
pub(super) fn committed(owner: &IoTestShard, partition: IggyNamespace) -> u64 {
    owner
        .plane
        .partitions()
        .get_by_ns(&partition)
        .unwrap()
        .consensus()
        .commit_min()
}

/// Ops the partition committed and wrote to its segment. Each send is one.
pub(super) fn committed_sends(owner: &IoTestShard) -> u64 {
    let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
    let written = partition.log.active_segment().size.as_bytes_u64() / PLACED_BATCH_SIZE as u64;
    partition.consensus().commit_min().min(written)
}

/// The placed batches the partition's segment holds.
pub(super) fn stored_placed_batches(directory: &Path) -> Vec<PlacedBatch> {
    std::fs::read(directory.join("00000000000000000000.log"))
        .unwrap()
        .chunks(PLACED_BATCH_SIZE)
        .map(|placed| PlacedBatch::decode(placed).unwrap())
        .collect()
}

/// Whether the shard paces the rewrites of `partition`.
fn paced(owner: &IoTestShard, partition: IggyNamespace) -> bool {
    let revision = owner
        .plane
        .partitions()
        .get_by_ns(&partition)
        .unwrap()
        .created_revision();
    owner.rewrite_pacing.borrow().paces(&(partition, revision))
}

/// The whole store of one test: the fresh objects, the long-term segments,
/// and the sweeps, all through one executor.
pub(super) async fn swept_owner(directory: &Path) -> (IoTestShard, super::object_deletes::Shared) {
    with_swept_store(Box::pin(placing_owner(directory)).await)
}

/// Give `owner` the one store of [`swept_owner`].
fn with_swept_store(owner: IoTestShard) -> (IoTestShard, super::object_deletes::Shared) {
    use super::object_deletes::Shared;
    use partitions::{
        ExecutorFreshSweeper, ExecutorLongTermWriter, ExecutorObjects, RemoteSegments,
    };

    let executor = Shared(Rc::new(InlineTierExecutor::new(MemoryStore::new())));
    owner.set_fresh_uploader(Some(Rc::new(ExecutorFreshUploader::new(
        executor.clone(),
        layout(),
    ))));
    owner.set_long_term_writer(Some(Rc::new(ExecutorLongTermWriter::new(
        executor.clone(),
        layout(),
    ))));
    owner.set_fresh_sweeper(Some(Rc::new(ExecutorFreshSweeper::new(
        executor.clone(),
        layout(),
    ))));
    owner
        .plane
        .partitions()
        .set_remote_segments(Rc::new(RemoteSegments::new(
            Rc::new(ExecutorObjects::new(executor.clone())),
            layout(),
        )));
    (owner, executor)
}

/// The ids of the fresh objects the store holds, ascending.
pub(super) fn fresh_objects(store: &MemoryStore) -> Vec<u128> {
    let mut objects: Vec<_> = store
        .keys()
        .iter()
        .filter_map(|key| layout().parse_fresh_key(key))
        .collect();
    objects.sort_unstable();
    objects
}

fn request_test_sweep(owner: &IoTestShard, at: IggyTimestamp) {
    owner.request_sweep_fresh_objects_at(IggyTimestamp::now(), at.as_micros());
}

/// Run one sweep at `now` to the answer of every shard, and let the delete
/// it started end.
pub(super) async fn sweep(owner: &IoTestShard, now: IggyTimestamp) {
    let settled = owner.fresh_sweeps_settled();
    request_test_sweep(owner, now);
    until(owner, |owner| owner.fresh_sweeps_settled() > settled).await;
    // The delete runs inline in the memory store, and its result is one
    // frame behind.
    compio::time::sleep(Duration::from_millis(50)).await;
}

/// A time one grace period and a second after `now`.
pub(super) fn past_grace(now: IggyTimestamp) -> IggyTimestamp {
    let grace = u64::try_from(partitions::FRESH_OBJECT_GRACE.as_micros()).unwrap();
    IggyTimestamp::from(now.as_micros() + grace + 1_000_000)
}

/// Rewrite the committed sends of the partition up to `floor`.
pub(super) async fn rewrite_up_to(owner: &IoTestShard, floor: u64) {
    rewrite_partition_up_to(owner, namespace(), floor).await;
}

/// [`rewrite_up_to`] for `partition`.
async fn rewrite_partition_up_to(owner: &IoTestShard, partition: IggyNamespace, floor: u64) {
    let partitions = owner.plane.partitions();
    let revision = partitions.get_by_ns(&partition).unwrap().created_revision();
    owner.request_rewrite_segments(partition, revision);
    until(owner, |owner| {
        long_term_floor(owner, partition) == Some(floor)
    })
    .await;
}

/// Store the manifest of `partition` in the store of [`swept_owner`], as
/// its primary does once its long-term log changed, and wait until the
/// stored one lists the partition's long-term floor.
pub(super) async fn store_manifest(
    owner: &IoTestShard,
    executor: &Shared,
    partition: IggyNamespace,
) {
    if owner.manifest_publisher().is_none() {
        owner.set_manifest_publisher(Some(Rc::new(ExecutorManifestPublisher::new(
            executor.clone(),
            layout(),
        ))));
    }
    let (revision, floor) = {
        let partitions = owner.plane.partitions();
        let held = partitions.get_by_ns(&partition).unwrap();
        (held.created_revision(), held.long_term_floor())
    };
    let key = layout().manifest_key(&partitions::object_prefix(partition, revision));
    owner.request_publish_manifest(partition, revision, IggyTimestamp::now());
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(stored) = executor.0.store().get_range(&key, 0..u64::MAX).await
            && PartitionManifest::decode(&stored.bytes).is_ok_and(|stored| stored.floor == floor)
        {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no manifest at the floor was stored"
        );
        compio::time::sleep(TASK_POLL_INTERVAL).await;
    }
}

/// The long-term floor of `partition`.
fn long_term_floor(owner: &IoTestShard, partition: IggyNamespace) -> Option<u64> {
    owner
        .plane
        .partitions()
        .get_by_ns(&partition)
        .unwrap()
        .long_term_floor()
}

/// Make the shard lead `count` partitions that place their batches: the
/// fixture's own, and single-replica primaries in memory beside them.
pub(super) fn place_partitions(owner: &IoTestShard, count: usize) -> Vec<IggyNamespace> {
    let partitions = owner.plane.partitions();
    (0..count)
        .map(|partition_id| {
            let partition = IggyNamespace::new(0, 0, partition_id);
            if partition == namespace() {
                return partition;
            }
            if partitions.get_by_ns(&partition).is_none() {
                let consensus = VsrConsensus::new(
                    1,
                    0,
                    1,
                    partition.inner(),
                    Rc::clone(&owner.bus),
                    LocalPipeline::new(),
                );
                consensus.init();
                partitions.insert(
                    partition,
                    IggyPartition::with_in_memory_storage(
                        Arc::new(PartitionStats::default()),
                        consensus,
                        IggyByteSize::from(SEGMENT_BYTES),
                    ),
                );
            }
            place_partition(owner, partition)
        })
        .collect()
}

/// Holds every attempt at an upload until the test settles it, so the test
/// picks the order the uploads end in and which of them the store fails.
pub(super) struct GatedUploader {
    uploader: Rc<MemoryUploader>,
    /// Every attempt in the order it started: its object, and how to end it.
    started: RefCell<
        Vec<(
            FreshObjectId,
            Option<futures::channel::oneshot::Sender<bool>>,
        )>,
    >,
}

impl GatedUploader {
    pub(super) fn new() -> Rc<Self> {
        Rc::new(Self {
            uploader: Rc::new(ExecutorFreshUploader::new(
                InlineTierExecutor::new(MemoryStore::new()),
                layout(),
            )),
            started: RefCell::default(),
        })
    }

    pub(super) fn started(&self) -> usize {
        self.started.borrow().len()
    }

    /// The object of the attempt that started as number `attempt`.
    fn object_id(&self, attempt: usize) -> u128 {
        self.started.borrow()[attempt].0.get()
    }

    /// End the attempt that started as number `attempt`: the store takes the
    /// object, or fails in a way a retry can get past.
    pub(super) fn settle(&self, attempt: usize, stores: bool) {
        let settle = self.started.borrow_mut()[attempt].1.take().unwrap();
        settle.send(stores).unwrap();
    }

    pub(super) fn store(&self) -> &MemoryStore {
        self.uploader.executor().store()
    }

    fn keys(&self) -> Vec<String> {
        self.store().keys()
    }
}

impl FreshObjectUploader for GatedUploader {
    fn upload(
        &self,
        object_id: FreshObjectId,
        bytes: bytes::Bytes,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, FreshUploadOutcome> {
        let (settle, settled) = futures::channel::oneshot::channel();
        self.started.borrow_mut().push((object_id, Some(settle)));
        let uploader = Rc::clone(&self.uploader);
        Box::pin(async move {
            if settled.await == Ok(true) {
                uploader.upload(object_id, bytes, scope).await
            } else {
                Ok(Err(ObjectStoreError::Unavailable("503".to_owned())))
            }
        })
    }
}

/// Merges in a memory store once the test lets them, and counts them.
struct GatedMerger {
    merger: partitions::ExecutorLongTermMerger<super::object_deletes::Shared>,
    /// Whether a merge that starts waits for [`Self::open`].
    closed: Cell<bool>,
    gate: RefCell<Vec<futures::channel::oneshot::Sender<()>>>,
    started: Cell<u32>,
    /// The class of every merge that started, in order.
    classes: RefCell<Vec<iggy_object_store::TierJobClass>>,
}

impl GatedMerger {
    fn new(executor: super::object_deletes::Shared) -> Rc<Self> {
        Rc::new(Self {
            merger: partitions::ExecutorLongTermMerger::new(executor, layout()),
            closed: Cell::new(false),
            gate: RefCell::default(),
            started: Cell::new(0),
            classes: RefCell::default(),
        })
    }

    fn open(&self) {
        self.closed.set(false);
        for waiting in self.gate.borrow_mut().drain(..) {
            let _ = waiting.send(());
        }
    }
}

impl partitions::LongTermMerger for GatedMerger {
    fn merge(
        &self,
        merge: partitions::SegmentMerge,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, partitions::MergeOutcome> {
        self.started.set(self.started.get() + 1);
        self.classes.borrow_mut().push(merge.class);
        let merging = self.merger.merge(merge, scope);
        if !self.closed.get() {
            return merging;
        }
        let (open, opened) = futures::channel::oneshot::channel();
        self.gate.borrow_mut().push(open);
        Box::pin(async move {
            let _ = opened.await;
            merging.await
        })
    }
}

/// An owner that stores, rewrites and merges in one memory store, and the
/// merger it merges with.
async fn merging_owner(directory: &Path) -> (IoTestShard, Rc<GatedMerger>) {
    use super::object_deletes::Shared;
    use partitions::{ExecutorLongTermWriter, ExecutorObjects, RemoteSegments};

    let owner = Box::pin(placing_owner(directory)).await;
    let executor = Shared(Rc::new(InlineTierExecutor::new(MemoryStore::new())));
    owner.set_fresh_uploader(Some(Rc::new(ExecutorFreshUploader::new(
        executor.clone(),
        layout(),
    ))));
    owner.set_long_term_writer(Some(Rc::new(ExecutorLongTermWriter::new(
        executor.clone(),
        layout(),
    ))));
    owner
        .plane
        .partitions()
        .set_remote_segments(Rc::new(RemoteSegments::new(
            Rc::new(ExecutorObjects::new(executor.clone())),
            layout(),
        )));
    let merger = GatedMerger::new(executor);
    owner.set_long_term_merger(Some(merger.clone()));
    (owner, merger)
}

/// Commit the send numbered `request` and wait until a long-term segment
/// of its own holds it.
async fn send_and_rewrite(owner: &IoTestShard, request: u64) {
    use crate::rewrite_pacing::RewriteResult;
    let revision = super::segment_uploads::staged_revision(owner);
    let _answer = submit_send(owner, request, 100);
    until(owner, |owner| committed_sends(owner) == request).await;
    if owner
        .rewrite_pacing
        .borrow()
        .paces(&(namespace(), revision))
    {
        // The wait is longer than a test may take, so the pass is made due
        // after the shortest one.
        owner.rewrite_pacing.borrow_mut().settle(
            (namespace(), revision),
            RewriteResult::Resent,
            owner.bus.monotonic_micros(),
        );
    } else {
        owner.request_rewrite_segments(namespace(), revision);
    }
    until(owner, |owner| {
        long_term_ends(owner).last() == Some(&(request - 1))
    })
    .await;
}

/// The last offset of every long-term segment of the fixture's partition.
fn long_term_ends(owner: &IoTestShard) -> Vec<u64> {
    owner
        .plane
        .partitions()
        .get_by_ns(&namespace())
        .unwrap()
        .long_term_segments()
        .iter()
        .map(|segment| segment.end_offset)
        .collect()
}

/// Commit segments too large to merge after the ones the long-term log of
/// the fixture's partition holds, until it holds `segments`. The store
/// holds the object of none of them.
async fn publish_healthy_segments(owner: &IoTestShard, segments: usize) {
    use iggy_object_store::{ManifestSegment, SEGMENT_HASH_LEN};

    let held = |owner: &IoTestShard| {
        let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
        partition.long_term_segments().len()
    };
    while held(owner) < segments {
        let partition = owner.plane.partitions().get_by_ns(&namespace()).unwrap();
        let next = partition.long_term_floor().map_or(0, |floor| floor + 1);
        let mut sent = 0;
        for offset in (next..).take(segments - held(owner)) {
            let segment = ManifestSegment {
                start_offset: offset,
                end_offset: offset,
                start_timestamp: 0,
                end_timestamp: 0,
                max_timestamp: 0,
                size: partitions::LONG_TERM_MERGE_MIN_BYTES,
                crc32c: 0,
                hash: [0; SEGMENT_HASH_LEN],
            };
            let request = partition
                .publish_segment_request(&segment, 1_000_000 + offset)
                .unwrap();
            let frame = ShardFrame::lifecycle(LifecycleFrame::PartitionSubmit {
                request,
                reply: channel(1).0,
                attachment: None,
            });
            // The inbox is full: the pump takes what it holds first.
            if owner.senders[0].try_send(frame).is_err() {
                break;
            }
            sent += 1;
        }
        let after = held(owner) + sent;
        until(owner, |owner| held(owner) == after).await;
    }
}

/// Starts every rewrite and ends none, so the long-term floor stays where
/// it is and the backlog only grows.
struct HeldWriter;

impl partitions::LongTermWriter for HeldWriter {
    fn write(
        &self,
        _rewrite: partitions::SegmentRewrite,
        _scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, partitions::RewriteOutcome> {
        Box::pin(std::future::pending())
    }
}
