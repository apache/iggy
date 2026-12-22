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

//! Exercise consumer bookmark recovery across simulated power loss.
//!
//! A consumer offset is a bookmark: storing 2 means `Next` starts at message 3.
//! Recovery must preserve bookmark 2 and return messages 3 and 4. A bookmark
//! whose history was lost must not come back under the new history. The tests
//! cover individual consumers, groups, and external groups under both offset
//! policies. An external group is never polled, so its bookmark is read
//! directly.
//!
//! The harness uses production consumer recovery with `SimStorage`, then polls
//! through the real `Next` path. Message recovery is narrower than server boot:
//! a helper replays a durable journal into a new partition. No partition memory
//! survives recovery.

use super::tests::owned_prepare;
use super::{Crash, DiskIo, SimStorage};
use crate::DISK_MODES;
use configs::server::ServerConfig;
use consensus::{LocalPipeline, Sequencer, VsrConsensus};
use futures::executor::block_on;
use iggy_binary_protocol::primitives::partition_history::ConsumerGroupOwner;
use iggy_binary_protocol::requests::partitions::InstallConsumerGroupOwnerRequest;
use iggy_binary_protocol::{Command, Operation, PrepareHeader, RoutedRequestHeader, WireEncode};
use iggy_common::{
    ConsumerKind, Durability, IggyByteSize, PartitionStats, PollingStrategy, TopicRuntimeOptions,
};
use journal::durable_storage::{DurableFile, DurableStorage, OpenMode};
use journal::{DurableAppend, PartitionPrepareJournal};
use message_bus::{AUTO_COMMIT_CLIENT_ID, IggyMessageBus};
use partitions::offset_storage::persist_offset_with_storage;
use partitions::{
    IggyPartition, IggyPartitions, Partition, PartitionPathLayout, PartitionsConfig, PollingArgs,
    PollingConsumer, WalStorage, configure_consumer_offsets_with_storage,
    ensure_initial_segment_with_storage,
};
use server_common::Message;
use server_common::send_messages::decode_batch_slice;
use server_common::sharding::{IggyNamespace, ShardId};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;

const CREATED_REVISION: u64 = 7;
const STORED_OFFSET: u64 = 2;
const CONSUMER_ID: usize = 7;
const GROUP_ID: usize = 9;
const FRESH_MESSAGE_COUNT: u64 = 5;

type TestPartition = IggyPartition<Rc<IggyMessageBus>>;

/// Own the simulated filesystem and configuration, but no live partition state.
///
/// Offset files use the server's directory layout. The separate message journal
/// supplies history for rebuilding each new partition.
struct BookmarkStorageHarness {
    storage: SimStorage,
    config: PartitionsConfig,
    namespace: IggyNamespace,
    /// Policy for consumer offsets; message durability is established by the fixture.
    policy: Durability,
}

impl BookmarkStorageHarness {
    /// Store bookmark 2 for every kind.
    /// All files and their directory entries are durable before the test starts,
    /// including when the selected offset policy does not require an immediate sync.
    async fn with_stored_progress(policy: Durability, disk_io: DiskIo) -> Self {
        let server_config = ServerConfig {
            path: "/bookmarks".to_owned(),
            ..ServerConfig::default()
        };
        let harness = Self {
            storage: SimStorage::new(disk_io),
            config: PartitionsConfig {
                messages_required_to_save: 100,
                size_of_messages_required_to_save: IggyByteSize::from(1024 * 1024),
                disk_io,
                validate_checksum: true,
                segment_size: IggyByteSize::from(1024 * 1024),
                preallocate_segments: false,
                key_context: Arc::default(),
                path_layout: PartitionPathLayout {
                    streams_root: server_config.get_streams_path(),
                },
            },
            namespace: IggyNamespace::new(0, 0, 42),
            policy,
        };
        for kind in ConsumerKind::ALL {
            let directory = harness.offset_directory(kind);
            harness
                .storage
                .create_directories(&directory)
                .await
                .unwrap();
            for ancestor in directory.ancestors() {
                harness.storage.sync_directory(ancestor).await.unwrap();
            }
        }
        harness
            .persist_bookmark(ConsumerKind::Consumer, CONSUMER_ID)
            .await;
        harness
            .persist_bookmark(ConsumerKind::ConsumerGroup, GROUP_ID)
            .await;
        // Kept under the same Iggy group as the group bookmark, as the gateway keys it.
        harness
            .persist_bookmark(ConsumerKind::ExternalGroup, GROUP_ID)
            .await;
        harness
    }

    /// Persist bookmark 2 without adding it to any partition's live offset maps.
    async fn persist_bookmark(&self, kind: ConsumerKind, consumer_id: usize) {
        let directory = self.offset_directory(kind);
        let path = directory.join(consumer_id.to_string());
        persist_offset_with_storage(
            &self.storage,
            path.to_str().unwrap(),
            STORED_OFFSET,
            self.policy.is_persisted(),
        )
        .await
        .unwrap();
        // Establish the same durable input under both policies. The replicated
        // policy does not itself require the cursor write to sync immediately.
        self.storage
            .open(&path, OpenMode::Read)
            .await
            .unwrap()
            .sync()
            .await
            .unwrap();
        self.storage.sync_directory(&directory).await.unwrap();
    }

    /// Journal five messages at offsets 0 through 4 without touching offset directories.
    async fn persist_fresh_history(&self) {
        let mut journal = PartitionPrepareJournal::open_with_storage(
            &self.journal_directory(),
            self.namespace.inner(),
            CREATED_REVISION,
            self.storage.clone(),
        )
        .await
        .unwrap();
        for prepare in fresh_history() {
            journal.append(prepare.into_frozen()).await.unwrap();
        }
        journal.sync().await.unwrap();
        self.storage
            .sync_directory(Path::new(&self.partition_directory()))
            .await
            .unwrap();
    }

    /// Rebuild messages and consumer progress from storage.
    ///
    /// Journal entries are appended and committed into a fresh partition
    /// before the shared server offset loader runs. This supplies real readable
    /// messages for `Next` without claiming to exercise the full server boot path.
    /// The journal must still hold `expected_messages`.
    async fn recover_partition(&self, expected_messages: u64) -> TestPartition {
        let journal = PartitionPrepareJournal::open_with_storage(
            &self.journal_directory(),
            self.namespace.inner(),
            CREATED_REVISION,
            self.storage.clone(),
        )
        .await
        .unwrap();
        let mut partition = self.empty_partition().await;
        for prepare in journal.prepares().await.unwrap() {
            append_committed(&mut partition, prepare, &self.config).await;
        }
        assert_eq!(partition.offset_frontier(), expected_messages);
        // The loader clamps saved progress to the recovered offset space, as server boot does.
        configure_consumer_offsets_with_storage(
            &self.storage,
            &mut partition,
            &self.config,
            self.namespace,
        )
        .await
        .unwrap();
        partition
    }

    /// Poll `Next` for the consumer and group, checking actual offsets and payloads.
    /// This executes and completes real polls with automatic offset commits disabled;
    /// it consumes the partition because completing polls can update live tracking.
    fn poll_next_and_assert_messages(&self, partition: TestPartition, expected_offsets: &[u64]) {
        let partitions = IggyPartitions::new(ShardId::new(0), self.config.clone());
        partitions.insert(self.namespace, partition);
        for consumer in consumers() {
            let plan = partitions
                .build_poll_snapshot(
                    &self.namespace,
                    consumer,
                    &PollingArgs::new(PollingStrategy::next(), 10, false),
                )
                .unwrap();
            assert!(!plan.needs_off_pump_io());
            let completion = partitions
                .complete_poll(&self.namespace, plan.execute_resident())
                .unwrap();
            assert!(completion.replication.is_none());
            let actual_offsets: Vec<_> = completion
                .fragments
                .iter()
                .map(|fragment| {
                    let batch = decode_batch_slice(fragment.as_slice()).unwrap();
                    assert_eq!(batch.message_count(), 1);
                    let message = batch.iter().next().unwrap();
                    let expected_byte = u8::try_from(batch.header.base_offset + 1).unwrap();
                    assert!(message.payload.iter().all(|byte| *byte == expected_byte));
                    batch.header.base_offset
                })
                .collect();
            assert_eq!(
                actual_offsets, expected_offsets,
                "{:?}, {consumer:?}",
                self.policy
            );
        }
    }

    /// Create a partition with no recovered messages or consumer progress.
    /// Its identity matches the durable records so recovery can accept those records.
    async fn empty_partition(&self) -> TestPartition {
        let consensus = VsrConsensus::new(
            1,
            0,
            1,
            self.namespace.inner(),
            Rc::new(IggyMessageBus::new(0)),
            LocalPipeline::new(),
        );
        consensus.init();
        let mut partition = IggyPartition::new(Arc::new(PartitionStats::default()), consensus);
        partition.set_disk_io(self.config.disk_io);
        partition.set_partition_dir(self.partition_directory());
        partition.set_created_revision(CREATED_REVISION);
        partition.set_runtime_options(TopicRuntimeOptions {
            durability: Durability::Replicated,
            consumer_offset_durability: self.policy,
            segment_size: Some(self.config.segment_size),
            preallocate_segments: Some(self.config.preallocate_segments),
            ..TopicRuntimeOptions::default()
        });
        ensure_initial_segment_with_storage(
            &WalStorage::Injected(Rc::new(self.storage.clone())),
            &mut partition,
            &self.config,
            self.namespace,
            true,
            None,
        )
        .await
        .unwrap();
        partition
    }

    /// A group read completes only under the group's installed owner.
    async fn install_group_owner(&self, partition: &mut TestPartition) {
        let installation = InstallConsumerGroupOwnerRequest {
            incarnation: CREATED_REVISION,
            group_id: u64::try_from(GROUP_ID).unwrap(),
            owner: ConsumerGroupOwner {
                client_id: 1,
                session: 1,
                generation: 1,
            },
            metadata_op: 1,
        };
        let body = installation.to_bytes();
        let size = size_of::<RoutedRequestHeader>() + body.len();
        let mut request = Message::<RoutedRequestHeader>::new(size);
        request.as_mut_slice()[size_of::<RoutedRequestHeader>()..].copy_from_slice(&body);
        let request = request.transmute_header(|_, header: &mut RoutedRequestHeader| {
            *header = RoutedRequestHeader {
                command: Command::Request,
                operation: Operation::InstallConsumerGroupOwner,
                size: u32::try_from(size).unwrap(),
                client: AUTO_COMMIT_CLIENT_ID,
                session: 1,
                request: installation.metadata_op,
                group: self.namespace.inner(),
                partition_incarnation: installation.incarnation,
                metadata_watermark: installation.metadata_op,
                ..Default::default()
            };
        });
        partition.on_request(request, None).await;
        let op = partition.consensus().sequencer().current_sequence();
        partition.consensus().advance_commit_max(op);
        partition.commit_journal(&self.config).await;
        assert!(
            partition
                .installed_consumer_group_owner(&installation)
                .is_some()
        );
    }

    fn partition_directory(&self) -> String {
        self.config.get_partition_path(0, 0, 42)
    }

    fn journal_directory(&self) -> PathBuf {
        Path::new(&self.partition_directory()).join("fresh-history")
    }

    fn offset_directory(&self, kind: ConsumerKind) -> PathBuf {
        match kind {
            ConsumerKind::Consumer => self.config.get_consumer_offsets_path(0, 0, 42).into(),
            ConsumerKind::ConsumerGroup => {
                self.config.get_consumer_group_offsets_path(0, 0, 42).into()
            }
            ConsumerKind::ExternalGroup => {
                self.config.get_external_group_offsets_path(0, 0, 42).into()
            }
        }
    }
}

/// Assert bookmark 2 for every kind. The external group is never polled, so its
/// bookmark is read directly rather than through a polling consumer.
fn assert_bookmarks(partition: &TestPartition) {
    for consumer in consumers() {
        assert_eq!(
            partition.get_consumer_offset(consumer),
            Some(STORED_OFFSET),
            "{consumer:?}"
        );
    }
    let group_id = u32::try_from(GROUP_ID).expect("group id fits u32");
    assert_eq!(
        partition.external_group_offset(group_id),
        Some(STORED_OFFSET),
        "external group {group_id}"
    );
}

fn consumers() -> [PollingConsumer; 2] {
    [
        PollingConsumer::Consumer(CONSUMER_ID, 42),
        PollingConsumer::ConsumerGroup(GROUP_ID, 1),
    ]
}

/// Five prepares that hold one message each, at offsets 0 through 4.
fn fresh_history() -> Vec<Message<PrepareHeader>> {
    let mut parent_checksum = 0;
    (0..FRESH_MESSAGE_COUNT)
        .map(|offset| {
            let operation_number = offset + 1;
            // The helper fills the payload with the operation number, allowing
            // polls to verify message contents as well as their offsets.
            let prepare = owned_prepare(operation_number, parent_checksum, offset)
                .transmute_header(|original, header: &mut PrepareHeader| {
                    *header = original;
                    header.partition_incarnation = CREATED_REVISION;
                    header.checksum = header.identity_checksum();
                });
            parent_checksum = prepare.header().checksum;
            prepare
        })
        .collect()
}

async fn append_committed(
    partition: &mut TestPartition,
    prepare: Message<PrepareHeader>,
    config: &PartitionsConfig,
) {
    let operation_number = prepare.header().op;
    partition.append_messages(prepare).await.unwrap();
    partition
        .consensus()
        .sequencer()
        .set_sequence(operation_number);
    partition.consensus().advance_commit_max(operation_number);
    partition.commit_journal(config).await;
    assert!(partition.fatal().is_none());
}

fn recovery_modes() -> impl Iterator<Item = (Durability, DiskIo)> {
    [Durability::Replicated, Durability::Persisted]
        .into_iter()
        .flat_map(|policy| DISK_MODES.map(|disk_io| (policy, disk_io)))
}

/// After power loss, a new partition must load the consumer and group
/// bookmarks from storage. Both saved bookmarks are 2, so Next must
/// return messages 3 and 4.
#[test]
fn given_stored_progress_when_power_is_lost_should_recover_both_consumer_bookmarks() {
    block_on(async {
        for (policy, disk_io) in recovery_modes() {
            let harness = BookmarkStorageHarness::with_stored_progress(policy, disk_io).await;
            harness.persist_fresh_history().await;

            harness.storage.crash(Crash::PowerLoss);
            let mut recovered = Box::pin(harness.recover_partition(FRESH_MESSAGE_COUNT)).await;

            assert_bookmarks(&recovered);
            harness.install_group_owner(&mut recovered).await;
            // Bookmark 2 means the first three messages were already consumed.
            harness.poll_next_and_assert_messages(recovered, &[3, 4]);
        }
    });
}

/// Bookmark 2 points into a history that never reached the disk, so the power loss
/// took it. A bookmark says that message was consumed, so none fits a partition
/// that holds nothing, and `Next` must start at the first message of the new
/// history. The external group bookmark belongs to the external system and stays.
#[test]
fn given_stored_progress_when_history_is_lost_should_poll_new_history_from_its_start() {
    block_on(async {
        for (policy, disk_io) in recovery_modes() {
            let harness = BookmarkStorageHarness::with_stored_progress(policy, disk_io).await;

            harness.storage.crash(Crash::PowerLoss);
            let mut recovered = Box::pin(harness.recover_partition(0)).await;
            for prepare in fresh_history() {
                append_committed(&mut recovered, prepare, &harness.config).await;
            }

            let group_id = u32::try_from(GROUP_ID).expect("group id fits u32");
            assert_eq!(
                recovered.external_group_offset(group_id),
                Some(STORED_OFFSET)
            );
            harness.install_group_owner(&mut recovered).await;
            harness.poll_next_and_assert_messages(recovered, &[0, 1, 2, 3, 4]);
        }
    });
}

/// The removal has to reach the disk. A bookmark that comes back after the next
/// power loss sits inside the new history, and `Next` skips every message below it.
#[test]
fn given_bookmarks_removed_at_recovery_when_power_is_lost_again_should_not_restore_them() {
    block_on(async {
        for (policy, disk_io) in recovery_modes() {
            let harness = BookmarkStorageHarness::with_stored_progress(policy, disk_io).await;
            harness.storage.crash(Crash::PowerLoss);
            drop(Box::pin(harness.recover_partition(0)).await);
            harness.persist_fresh_history().await;

            harness.storage.crash(Crash::PowerLoss);
            let mut recovered = Box::pin(harness.recover_partition(FRESH_MESSAGE_COUNT)).await;

            harness.install_group_owner(&mut recovered).await;
            harness.poll_next_and_assert_messages(recovered, &[0, 1, 2, 3, 4]);
        }
    });
}
