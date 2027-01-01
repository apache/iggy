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

//! A partition that places its batches: its prepares and its segments hold
//! placed batches, and the messages are in the object store.

use super::*;
use iggy_binary_protocol::batch::BatchHeader;
use iggy_binary_protocol::placement::{PLACED_BATCH_SIZE, PlacedBatch, Placement};

mod backlog;
mod both_shapes;
mod bucket_reads;
mod long_term;
mod placement;
mod poll_caps;
mod primacy;
mod primaries;
mod recovery;
mod replicas;
mod rewrites;
mod whole_tail_mark;

/// The placed batch of a one-message batch whose blob is the `index`-th one
/// of the object `7`, with the offsets still to be stamped.
fn placed_record(index: u64) -> (Vec<u8>, Placement) {
    let whole = build_segment_record(IggyNamespace::new(1, 1, 0), 0);
    let mut header = BatchHeader::decode(&whole).unwrap();
    header.batch_checksum = 0;
    let placement = Placement::of(7, index * 4096, &whole[COMMAND_HEADER_SIZE..], 0);
    let mut record = vec![0; PLACED_BATCH_SIZE];
    PlacedBatch::new(header, placement).encode_into(&mut record);
    (record, placement)
}

pub(super) fn placed_records(count: u64) -> (Vec<Vec<u8>>, Vec<Placement>) {
    (0..count).map(placed_record).unzip()
}

async fn placing_partition() -> (tempfile::TempDir, IggyPartition<IggyMessageBus>) {
    let config = repair_config();
    let (directory, mut partition) = Box::pin(disk_poll_partition_with_replicas(&config, 3)).await;
    partition.set_places_batches(true);
    (directory, partition)
}

/// The placed batches a segment file holds, back to back.
fn placed_batches_in(bytes: &[u8]) -> Vec<PlacedBatch> {
    assert_eq!(bytes.len() % PLACED_BATCH_SIZE, 0, "a cut placed batch");
    bytes
        .chunks(PLACED_BATCH_SIZE)
        .map(|placed| PlacedBatch::decode(placed).unwrap())
        .collect()
}

/// A prepare as a backup receives it: the primary stamped the placed batch
/// with the offset and with the prepare's timestamp.
fn stamped_placed_prepare(
    partition: &IggyPartition<IggyMessageBus>,
    op: u64,
    offset: u64,
    record: &[u8],
) -> Message<PrepareHeader> {
    let header_size = std::mem::size_of::<PrepareHeader>();
    let total = header_size + record.len();
    let mut message = Message::<PrepareHeader>::new(total);
    message.as_mut_slice()[header_size..].copy_from_slice(record);
    let message = message.transmute_header(|_, header: &mut PrepareHeader| {
        header.command = Command::Prepare;
        header.partition_incarnation = partition.created_revision();
        header.operation = Operation::SendMessages;
        header.op = op;
        header.timestamp = 1_000 + op;
        header.group = IggyNamespace::new(1, 1, 0).inner();
        header.size = u32::try_from(total).unwrap();
    });
    let (message, ..) =
        server_common::send_messages::stamp_prepare_for_persistence(message, offset, 1_000 + op)
            .unwrap();
    message
}

/// A placing partition under `root`, where boot recovery finds its files,
/// with segments that fit two placed batches and `count` batches committed.
pub(super) async fn placing_partition_on_disk(
    root: &Path,
    count: u64,
) -> (PartitionsConfig, IggyPartition<IggyMessageBus>) {
    let mut config = repair_config();
    config.path_layout.streams_root = root.to_string_lossy().into_owned();
    let directory = config.get_partition_path(1, 1, 0);
    std::fs::create_dir_all(&directory).unwrap();
    let mut partition = test_partition_with_replicas(3);
    partition.set_places_batches(true);
    partition.set_partition_dir(directory);
    partition.log.retire_front().unwrap();
    partition.install_empty_segment(&config, 0).await.unwrap();
    partition.runtime_options.segment_size = Some(placed_segment_size());
    partition.log.active_segment_mut().max_size = placed_segment_size();
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    let (records, _) = placed_records(count);
    Box::pin(commit_records(&mut partition, 1, &records)).await;
    (config, partition)
}

pub(super) fn placed_segment_size() -> IggyByteSize {
    IggyByteSize::from(2 * PLACED_BATCH_SIZE as u64)
}

async fn recover(
    config: &PartitionsConfig,
) -> Result<crate::RecoveredLog, crate::PartitionRecoveryError> {
    crate::load_placed_segments(
        config,
        IggyNamespace::new(1, 1, 0),
        placed_segment_size(),
        &PartitionStats::default(),
        None,
    )
    .await
}

/// The partition [`placing_partition_on_disk`] left under `config`, after a
/// boot that recovers its segments and no WAL, so no commit of what they
/// hold runs again.
pub(super) async fn rebooted_placing_partition(
    config: &PartitionsConfig,
) -> IggyPartition<IggyMessageBus> {
    let directory = config.get_partition_path(1, 1, 0);
    let recovered = Box::pin(recover(config)).await.unwrap();
    let mut partition = test_partition_with_replicas(3);
    partition.set_places_batches(true);
    partition.set_partition_dir(directory.clone());
    partition.runtime_options.segment_size = Some(placed_segment_size());
    partition.log.retire_front().unwrap();
    crate::partition_storage::hydrate_partition_log(&mut partition, &directory, 1, 1, 0, recovered)
        .await
        .unwrap();
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    // The server restores the offsets from the recovered segments.
    let recovered_end = partition.log.active_segment().end_offset;
    partition.offset.store(recovered_end, Ordering::Release);
    partition
        .dirty_offset
        .store(recovered_end, Ordering::Relaxed);
    partition.set_offset_space_used(true);
    partition
}

/// A placing partition whose segments fit two placed batches.
pub(super) async fn placing_partition_of_small_segments()
-> (tempfile::TempDir, IggyPartition<IggyMessageBus>) {
    let (directory, mut partition) = Box::pin(placing_partition()).await;
    partition.runtime_options.segment_size = Some(placed_segment_size());
    partition.log.active_segment_mut().max_size = placed_segment_size();
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    (directory, partition)
}

/// A prepare a primary replicates for a one-message batch it placed in the
/// object store, chained to `parent`.
pub(super) fn placed_segment_prepare(op: u64, parent: u128, offset: u64) -> Message<PrepareHeader> {
    let whole = checksummed_segment_prepare(op, parent, offset, b"payload");
    let header_size = size_of::<PrepareHeader>();
    let batch = BatchHeader::decode(&whole.as_slice()[header_size..]).unwrap();
    let blob = &whole.as_slice()[header_size + COMMAND_HEADER_SIZE..];
    let placed = PlacedBatch::new(batch, Placement::of(7, op * 4096, blob, 0));
    let total = header_size + PLACED_BATCH_SIZE;
    let mut prepare = Message::<PrepareHeader>::new(total);
    placed.encode_into(&mut prepare.as_mut_slice()[header_size..]);
    let template = *whole.header();
    prepare.transmute_header(|_, header: &mut PrepareHeader| {
        *header = template;
        header.size = u32::try_from(total).unwrap();
        header.checksum = header.identity_checksum();
    })
}

/// A backup that places its batches, with a prepare WAL under `root`.
pub(super) async fn placing_backup_with_wal(
    root: &Path,
) -> (PartitionsConfig, IggyPartition<RecordingBus>) {
    let mut config = repair_config();
    config.path_layout.streams_root = root.to_string_lossy().into_owned();
    let directory = config.get_partition_path(1, 1, 0);
    std::fs::create_dir_all(&directory).unwrap();
    let (mut partition, _) = recording_partition_at(1, 3);
    partition.set_places_batches(true);
    partition.set_partition_dir(directory);
    partition.runtime_options.durability = iggy_common::Durability::Replicated;
    partition.runtime_options.consumer_offset_durability = iggy_common::Durability::Replicated;
    partition.runtime_options.segment_size = Some(placed_segment_size());
    partition.log.active_segment_mut().max_size = placed_segment_size();
    partition.open_persistence().await.unwrap();
    partition.log.retire_front().unwrap();
    partition.install_empty_segment(&config, 0).await.unwrap();
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    (config, partition)
}

/// Replicate and commit one placed batch per offset, each as op
/// `offset + 1`. Returns the checksum the next prepare chains to.
pub(super) async fn replicate_placed(
    partition: &mut IggyPartition<RecordingBus>,
    config: &PartitionsConfig,
    offsets: std::ops::RangeInclusive<u64>,
    mut parent: u128,
) -> u128 {
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    for offset in offsets {
        let op = offset + 1;
        let prepare = placed_segment_prepare(op, parent, offset);
        parent = prepare.header().checksum;
        let writer = hold_wal_writer(&persistence);
        Box::pin(partition.on_replicate(prepare)).await;
        writer.await;
        Box::pin(commit_on_heartbeat(partition, config, op)).await;
        Box::pin(settle_partition_io(partition, config)).await;
    }
    parent
}

pub(super) fn stored_offsets(directory: &str) -> Vec<u64> {
    segment_file_bytes(Path::new(directory))
        .iter()
        .flat_map(|bytes| placed_batches_in(bytes))
        .map(|placed| placed.header.base_offset)
        .collect()
}

/// The request the node's upload path hands a partition for a client's send
/// of `count` messages, once their blob is stored.
fn placed_client_request(
    partition: &IggyPartition<IggyMessageBus>,
    request: u64,
    count: u32,
) -> Message<RoutedRequestHeader> {
    let admitted = checksumless_send_request(partition.namespace(), count).transmute_header(
        |mut header, next: &mut RoutedRequestHeader| {
            header.request = request;
            header.metadata_watermark = partition.required_metadata_frontier;
            *next = header;
        },
    );
    let blob = server_common::send_messages::admitted_blob(&admitted).unwrap();
    let placement = Placement::of(7, request * 4096, blob, 0);
    server_common::send_messages::place_request(&admitted, placement).unwrap()
}

/// Store the manifest a pass of `partition` builds at `now`, as a store
/// that takes it does. Returns the manifest, `None` when the pass started no
/// publish.
pub(super) fn store_manifest(
    partition: &mut IggyPartition<IggyMessageBus>,
    now: IggyTimestamp,
) -> Option<iggy_object_store::PartitionManifest> {
    let (id, manifest, _, _scope) = partition.begin_manifest_publish(now)?;
    partition.finish_manifest_publish(
        id,
        &Ok(Ok(crate::ManifestPublished::Stored { etag: None })),
        now,
    );
    Some(manifest)
}

/// A primary alone in its group, so a request commits without a backup.
pub(super) async fn placing_primary() -> (tempfile::TempDir, IggyPartition<IggyMessageBus>) {
    let config = repair_config();
    let (directory, mut partition) = Box::pin(disk_poll_partition_with_replicas(&config, 1)).await;
    partition.set_places_batches(true);
    (directory, partition)
}

/// A store whose every read fails, so a poll that passes must not have read.
struct NoStore;

impl crate::RemoteObjects for NoStore {
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        _range: std::ops::Range<u64>,
    ) -> futures::future::LocalBoxFuture<
        'a,
        Result<iggy_object_store::ObjectRange, iggy_object_store::ObjectStoreError>,
    > {
        Box::pin(std::future::ready(Err(
            iggy_object_store::ObjectStoreError::NotFound {
                key: key.to_owned(),
            },
        )))
    }
}

pub(super) const FRESH_OBJECT: u128 = 0x51;

/// The same batches for two partitions: as whole records, and as placed
/// records whose blobs sit back to back in one fresh object.
pub(super) fn whole_and_placed(count: u64) -> (Vec<Vec<u8>>, Vec<Vec<u8>>, bytes::Bytes) {
    whole_and_placed_in(FRESH_OBJECT, count)
}

/// [`whole_and_placed`] with the blobs in the fresh object `object_id`.
pub(super) fn whole_and_placed_in(
    object_id: u128,
    count: u64,
) -> (Vec<Vec<u8>>, Vec<Vec<u8>>, bytes::Bytes) {
    placed_in(object_id, segment_records(count))
}

/// [`whole_and_placed_in`] for the batches `whole`.
fn placed_in(object_id: u128, whole: Vec<Vec<u8>>) -> (Vec<Vec<u8>>, Vec<Vec<u8>>, bytes::Bytes) {
    let mut object = iggy_object_store::FreshObject::new();
    let placed = whole
        .iter()
        .map(|record| {
            let mut header = BatchHeader::decode(record).unwrap();
            header.batch_checksum = 0;
            let blob = &record[COMMAND_HEADER_SIZE..];
            let placement = Placement::of(object_id, object.push(blob), blob, 0);
            let mut placed = vec![0; PLACED_BATCH_SIZE];
            PlacedBatch::new(header, placement).encode_into(&mut placed);
            placed
        })
        .collect();
    (whole, placed, object.into_bytes())
}

/// A store that holds `object` as the fresh object the placed records name.
pub(super) async fn store_with(object: bytes::Bytes) -> Rc<iggy_object_store::MemoryStore> {
    use iggy_object_store::ObjectStore;
    let store = Rc::new(iggy_object_store::MemoryStore::new());
    store
        .put(
            &super::remote_poll::layout().fresh_key(FRESH_OBJECT),
            iggy_object_store::PutBody::from_bytes(object),
            &iggy_object_store::PutOptions::default(),
        )
        .await
        .unwrap();
    store
}

/// What every poll of [`super::remote_poll::polled_all`] returns from a
/// partition of whole batches that committed `records`.
async fn polls_of_whole_batches(records: &[Vec<u8>]) -> Vec<(Option<u64>, Vec<u8>)> {
    let config = repair_config();
    let (_directory, mut partition) = Box::pin(disk_poll_partition_with_replicas(&config, 3)).await;
    let batch_len = records[0].len() as u64;
    let segment_size = IggyByteSize::from(BATCHES_PER_SEGMENT * batch_len);
    partition.runtime_options.segment_size = Some(segment_size);
    partition.log.active_segment_mut().max_size = segment_size;
    Box::pin(commit_records(&mut partition, 1, records)).await;
    Box::pin(super::remote_poll::polled_all(&mut partition)).await
}

/// A placing partition of small segments that committed `placed`.
async fn placing_partition_with(
    placed: &[Vec<u8>],
) -> (tempfile::TempDir, IggyPartition<IggyMessageBus>) {
    let (directory, mut partition) = Box::pin(placing_partition_of_small_segments()).await;
    Box::pin(commit_records(&mut partition, 1, placed)).await;
    (directory, partition)
}

/// The cache that reads through `cache_bytes` of it go through.
fn read_cache(cache_bytes: usize) -> Rc<crate::ReadCache> {
    crate::ReadCache::new(crate::ReadCacheSettings {
        cache_bytes,
        block_bytes: 256 * 1024,
        read_ahead: 0,
        read_ahead_fetches: 4,
        read_ahead_fetch_bytes: 32 * 1024 * 1024,
    })
}

pub(super) type MemoryWriter =
    crate::ExecutorLongTermWriter<iggy_object_store::InlineTierExecutor<SharedStore>>;

/// A store that the rewrites and the polls of a test both reach.
#[derive(Clone)]
pub(super) struct SharedStore(pub(super) Rc<iggy_object_store::MemoryStore>);

impl iggy_object_store::ObjectStore for SharedStore {
    async fn put(
        &self,
        key: &str,
        body: iggy_object_store::PutBody,
        options: &iggy_object_store::PutOptions,
    ) -> Result<iggy_object_store::PutOutcome, iggy_object_store::ObjectStoreError> {
        self.0.put(key, body, options).await
    }

    async fn get_range(
        &self,
        key: &str,
        range: std::ops::Range<u64>,
    ) -> Result<iggy_object_store::ObjectRange, iggy_object_store::ObjectStoreError> {
        self.0.get_range(key, range).await
    }

    async fn head(
        &self,
        key: &str,
    ) -> Result<iggy_object_store::ObjectMeta, iggy_object_store::ObjectStoreError> {
        self.0.head(key).await
    }

    async fn delete(
        &self,
        keys: &[String],
    ) -> Result<iggy_object_store::DeleteOutcome, iggy_object_store::ObjectStoreError> {
        self.0.delete(keys).await
    }

    async fn delete_if_match(
        &self,
        key: &str,
        etag: &str,
    ) -> Result<(), iggy_object_store::ObjectStoreError> {
        self.0.delete_if_match(key, etag).await
    }

    async fn list(
        &self,
        request: &iggy_object_store::ListRequest<'_>,
    ) -> Result<iggy_object_store::ListPage, iggy_object_store::ObjectStoreError> {
        self.0.list(request).await
    }
}

pub(super) fn writer(store: &Rc<iggy_object_store::MemoryStore>) -> MemoryWriter {
    crate::ExecutorLongTermWriter::new(
        iggy_object_store::InlineTierExecutor::new(SharedStore(Rc::clone(store))),
        super::remote_poll::layout(),
    )
}

/// A primary alone in its group that committed `placed`, whose polls and
/// rewrites read `store`.
pub(super) async fn placing_primary_with(
    placed: &[Vec<u8>],
    store: &Rc<iggy_object_store::MemoryStore>,
) -> (tempfile::TempDir, IggyPartition<IggyMessageBus>) {
    let (directory, mut partition) = Box::pin(placing_primary()).await;
    partition.register_builtin_state_machines().unwrap();
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    super::remote_poll::attach(
        &mut partition,
        Rc::clone(store) as Rc<dyn crate::RemoteObjects>,
    );
    Box::pin(commit_records(&mut partition, 1, placed)).await;
    (directory, partition)
}

/// One pass: plan a rewrite and register what it found as op `op`, run the
/// rewrite, hand its result back, and commit the segment it stored to the
/// long-term log as op `op + 1`.
async fn rewrite_pass(
    partition: &mut IggyPartition<IggyMessageBus>,
    writer: &MemoryWriter,
    op: u64,
) -> Option<iggy_object_store::ManifestSegment> {
    use crate::LongTermWriter;
    let (id, rewrite, scope) =
        Box::pin(begin_registered_rewrite(partition, Registering::AsOp(op))).await?;
    let outcome = writer.write(rewrite, scope).await;
    let segment = partition.finish_segment_rewrite(id, outcome)?;
    assert_eq!(partition.unpublished_segment(), Some(segment));
    commit_published_segment(partition, &segment, op + 1);
    Some(segment)
}

/// How a test commits the registration of the segment a rewrite stores.
#[derive(Clone, Copy)]
pub(super) enum Registering {
    /// Applied to the machines straight away, as this op.
    AsOp(u64),
    /// Through the primary's request path, as the shard sends it.
    Committed,
}

/// Commit `registration` to the long-term log.
pub(super) async fn register_object(
    partition: &mut IggyPartition<IggyMessageBus>,
    registration: &crate::long_term::ObjectRegistration,
    registering: Registering,
) {
    match registering {
        Registering::AsOp(op) => {
            let payload = crate::long_term::RegisterObject(*registration).encode();
            let applied = partition
                .state_machines
                .apply(
                    op,
                    crate::state_machine::MachineCommand {
                        kind: crate::long_term::REGISTER_OBJECT,
                        payload: &payload,
                    },
                )
                .unwrap();
            assert_eq!(applied, crate::state_machine::Applied::Changed);
        }
        Registering::Committed => {
            let request = partition.register_object_request(registration, 90).unwrap();
            Box::pin(commit_long_term_request(partition, request, false)).await;
        }
    }
}

/// Plan the next rewrite, register the segment the plan found, and start
/// the rewrite that the registration lets through. `None` when the
/// partition starts nothing.
pub(super) async fn begin_registered_rewrite(
    partition: &mut IggyPartition<IggyMessageBus>,
    registering: Registering,
) -> Option<(
    u64,
    crate::SegmentRewrite,
    iggy_object_store::TierScopeToken,
)> {
    for _ in 0..3 {
        match partition.begin_segment_rewrite()? {
            crate::RewriteStart::Plan(id, plan) => {
                let outcome = plan.run().await;
                partition.finish_segment_plan(id, outcome, IggyTimestamp::now())?;
            }
            crate::RewriteStart::Register(registration) => {
                Box::pin(register_object(partition, &registration, registering)).await;
            }
            crate::RewriteStart::Rewrite(id, rewrite, scope) => return Some((id, rewrite, scope)),
        }
    }
    panic!("a plan and its registration start the rewrite");
}

/// Plan the next rewrite as if it stopped at `up_to`, as the byte cap stops
/// one, and register the segment it found.
pub(super) async fn plan_up_to(
    partition: &mut IggyPartition<IggyMessageBus>,
    up_to: u64,
    registering: Registering,
) {
    let Some(crate::RewriteStart::Plan(id, mut plan)) = partition.begin_segment_rewrite() else {
        panic!("a pass without a plan starts one");
    };
    plan.up_to = up_to;
    let outcome = plan.run().await;
    let registration = partition
        .finish_segment_plan(id, outcome, IggyTimestamp::now())
        .unwrap();
    Box::pin(register_object(partition, &registration, registering)).await;
}

/// Store the segment of the batches above the long-term floor up to
/// `up_to`, registered through the request path. Its command has yet to
/// commit.
pub(super) async fn store_segment_up_to(
    partition: &mut IggyPartition<IggyMessageBus>,
    store: &Rc<iggy_object_store::MemoryStore>,
    up_to: u64,
) -> iggy_object_store::ManifestSegment {
    use crate::LongTermWriter;
    Box::pin(plan_up_to(partition, up_to, Registering::Committed)).await;
    let (id, rewrite, scope) =
        Box::pin(begin_registered_rewrite(partition, Registering::Committed))
            .await
            .unwrap();
    let outcome = writer(store).write(rewrite, scope).await;
    partition.finish_segment_rewrite(id, outcome).unwrap()
}

/// Commit the command of `segment` to the long-term log as op `op`.
pub(super) fn commit_published_segment(
    partition: &mut IggyPartition<IggyMessageBus>,
    segment: &iggy_object_store::ManifestSegment,
    op: u64,
) {
    let payload = crate::long_term::PublishSegment(*segment).encode();
    let applied = partition
        .state_machines
        .apply(
            op,
            crate::state_machine::MachineCommand {
                kind: crate::long_term::PUBLISH_SEGMENT,
                payload: &payload,
            },
        )
        .unwrap();
    assert_eq!(applied, crate::state_machine::Applied::Changed);
}

pub(super) async fn object_bytes(store: &iggy_object_store::MemoryStore, key: &str) -> Vec<u8> {
    use iggy_object_store::ObjectStore;
    let size = store.head(key).await.unwrap().size;
    store.get_range(key, 0..size).await.unwrap().bytes.to_vec()
}

pub(super) fn long_term_key(
    start_offset: u64,
    end_offset: u64,
    object: iggy_object_store::SegmentObject,
) -> String {
    super::remote_poll::layout().long_term_key(&iggy_object_store::LongTermKey {
        prefix: crate::object_prefix(IggyNamespace::new(1, 1, 0), 0),
        start_offset,
        end_offset,
        object,
    })
}

/// The bytes of the segment a partition of whole batches holds once it
/// committed `records`.
async fn log_of_whole_batches(records: &[Vec<u8>]) -> Vec<u8> {
    let config = repair_config();
    let (directory, mut partition) = Box::pin(disk_poll_partition_with_replicas(&config, 3)).await;
    Box::pin(commit_records(&mut partition, 1, records)).await;
    segment_file_bytes(directory.path()).concat()
}

/// Send the command of `segment` as the primary does, and commit it on the
/// replica as it stands then.
async fn commit_segment_command(
    partition: &mut IggyPartition<IggyMessageBus>,
    segment: &iggy_object_store::ManifestSegment,
    lose_primacy_first: bool,
) {
    let request = partition.publish_segment_request(segment, 1).unwrap();
    Box::pin(commit_long_term_request(
        partition,
        request,
        lose_primacy_first,
    ))
    .await;
    assert_eq!(partition.long_term_segments(), [*segment]);
}

/// Take `request` as the primary does, and commit it on the replica as it
/// stands then.
pub(super) async fn commit_long_term_request(
    partition: &mut IggyPartition<IggyMessageBus>,
    request: Message<RoutedRequestHeader>,
    lose_primacy_first: bool,
) {
    Box::pin(partition.on_request(request, None)).await;
    let head = partition.consensus().sequencer().current_sequence();
    if lose_primacy_first {
        lose_primacy(partition);
    }
    partition.consensus().advance_commit_max(head);
    let config = repair_config();
    for _ in 0..4 {
        Box::pin(partition.commit_journal(&config)).await;
    }
}

/// A leader of three whose long-term log holds the offsets `0`, `1` and
/// `2..=3` as three segments, each committed by its own command.
pub(super) async fn leader_with_three_long_term_segments() -> (
    tempfile::TempDir,
    IggyPartition<IggyMessageBus>,
    [iggy_object_store::ManifestSegment; 3],
) {
    let (_whole, placed, object) = whole_and_placed(4);
    let store = Box::pin(store_with(object)).await;
    let (directory, mut partition) = Box::pin(placing_leader_of_three_with(&placed, &store)).await;
    let mut segments = Vec::new();
    for (request, up_to) in (1..).zip([0, 1, 3]) {
        let segment = Box::pin(store_segment_up_to(&mut partition, &store, up_to)).await;
        let command = partition
            .publish_segment_request(&segment, request)
            .unwrap();
        Box::pin(commit_long_term_request(&mut partition, command, false)).await;
        segments.push(segment);
    }
    assert_eq!(partition.long_term_segments(), segments);
    assert!(partition.take_long_term_changed());
    (directory, partition, segments.try_into().unwrap())
}

/// The segment that holds the bytes of `first` and then of `second`.
pub(super) fn merged_of(
    first: &iggy_object_store::ManifestSegment,
    second: &iggy_object_store::ManifestSegment,
) -> iggy_object_store::ManifestSegment {
    iggy_object_store::ManifestSegment {
        end_offset: second.end_offset,
        end_timestamp: second.end_timestamp,
        max_timestamp: first.max_timestamp.max(second.max_timestamp),
        size: first.size + second.size,
        crc32c: crc32c::crc32c_combine(
            first.crc32c,
            second.crc32c,
            usize::try_from(second.size).unwrap(),
        ),
        hash: [7; iggy_object_store::SEGMENT_HASH_LEN],
        ..*first
    }
}

/// What a reader with nothing but the bucket finds for the partition: the
/// offsets of every batch in the segments its manifest lists, and the bytes
/// of those segments back to back. Each segment and each batch passes the
/// checks a reader can make on its own.
pub(super) async fn read_from_the_bucket_alone(
    store: &iggy_object_store::MemoryStore,
) -> (
    iggy_object_store::PartitionManifest,
    Vec<(u64, u32)>,
    Vec<u8>,
) {
    use iggy_binary_protocol::batch::BATCH_HEADER_SIZE;
    use iggy_object_store::{LongTermKey, PartitionManifest, SegmentObject};

    let layout = super::remote_poll::layout();
    let prefix = crate::object_prefix(IggyNamespace::new(1, 1, 0), 0);
    let manifest = PartitionManifest::decode(
        &Box::pin(object_bytes(store, &layout.manifest_key(&prefix))).await,
    )
    .expect("the manifest decodes");
    let mut batches = Vec::new();
    let mut log = Vec::new();
    for segment in &manifest.segments {
        let key = layout.long_term_key(&LongTermKey {
            prefix: manifest.prefix,
            start_offset: segment.start_offset,
            end_offset: segment.end_offset,
            object: SegmentObject::Log,
        });
        let bytes = Box::pin(object_bytes(store, &key)).await;
        assert_eq!(bytes.len() as u64, segment.size);
        assert_eq!(crc32c::crc32c(&bytes), segment.crc32c);
        let mut rest = bytes.as_slice();
        while rest.len() >= BATCH_HEADER_SIZE {
            let total = BatchHeader::decode(rest).unwrap().total_size();
            let batch = server_common::send_messages::decode_batch_slice(&rest[..total])
                .expect("a batch of a long-term segment passes its checksums");
            batches.push((batch.header.base_offset, batch.header.message_count));
            rest = &rest[total..];
        }
        assert!(rest.is_empty(), "the segment ends with a whole batch");
        assert_eq!(batches.first().map(|first| first.0), Some(0));
        let (last_offset, last_count) = *batches.last().unwrap();
        assert_eq!(last_offset + u64::from(last_count) - 1, segment.end_offset);
        log.extend_from_slice(&bytes);
    }
    (manifest, batches, log)
}

/// Store the partition's manifest, as its publish pass does.
pub(super) async fn publish_manifest(
    partition: &mut IggyPartition<IggyMessageBus>,
    store: &Rc<iggy_object_store::MemoryStore>,
) {
    use crate::ManifestPublisher;
    let publisher = crate::ExecutorManifestPublisher::new(
        iggy_object_store::InlineTierExecutor::new(SharedStore(Rc::clone(store))),
        super::remote_poll::layout(),
    );
    let now = partition.manifest_store_allowed_from(IggyTimestamp::now());
    let (id, manifest, base, scope) = partition
        .begin_manifest_publish(now)
        .expect("the manifest changed");
    let outcome = publisher.publish(manifest, base, scope).await;
    partition.finish_manifest_publish(id, &outcome, now);
}

/// A replica of a group of three that leads view 0 and committed `placed`,
/// whose polls and rewrites read `store`.
pub(super) async fn placing_leader_of_three_with(
    placed: &[Vec<u8>],
    store: &Rc<iggy_object_store::MemoryStore>,
) -> (tempfile::TempDir, IggyPartition<IggyMessageBus>) {
    let (directory, mut partition) = Box::pin(placing_partition()).await;
    partition.register_builtin_state_machines().unwrap();
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    super::remote_poll::attach(
        &mut partition,
        Rc::clone(store) as Rc<dyn crate::RemoteObjects>,
    );
    Box::pin(commit_records(&mut partition, 1, placed)).await;
    assert!(partition.consensus.is_primary());
    (directory, partition)
}

/// Move the partition to the next view this replica does not lead, and then
/// to the next one it leads.
pub(super) fn lose_primacy(partition: &mut IggyPartition<IggyMessageBus>) {
    let view = partition.consensus.view() + 1;
    partition.consensus.set_view(view);
    assert!(!partition.consensus.is_primary());
}

pub(super) fn regain_primacy(partition: &mut IggyPartition<IggyMessageBus>) {
    while !partition.consensus.is_primary() {
        let view = partition.consensus.view() + 1;
        partition.consensus.set_view(view);
        partition.consensus.mark_superblock_durable(view, 0);
    }
}

/// The log objects of long-term segments the store holds.
pub(super) fn long_term_logs(store: &iggy_object_store::MemoryStore) -> usize {
    let layout = super::remote_poll::layout();
    store
        .keys()
        .iter()
        .filter_map(|key| layout.parse_long_term_key(key))
        .filter(|key| key.object == iggy_object_store::SegmentObject::Log)
        .count()
}
