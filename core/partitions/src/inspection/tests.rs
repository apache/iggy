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
use crate::PartitionPathLayout;
use crate::iggy_partition::tests::{build_segment_record, test_partition_with_replicas};
use crate::offset_storage::persist_offset_with_storage;
use crate::state_machine::MACHINE_COMMAND_HEADER_SIZE;
use iggy_binary_protocol::Command;
use iggy_binary_protocol::batch::{BATCH_HEADER_SIZE, BatchHeader};
use iggy_common::IggyByteSize;
use journal::durable_storage::DiskStorage;
use journal::read_only_storage::{PlannedChange, ReadOnlyStorage};
use server_common::iobuf::Owned;
use std::collections::BTreeMap;
use std::sync::Arc;
use tempfile::tempdir;

#[test]
fn given_a_partition_when_listing_its_builtin_machines_should_own_exactly_its_command_kinds() {
    let mut partition = test_partition_with_replicas(1);
    partition
        .register_builtin_state_machines()
        .expect("builtin machines");
    let builtin = builtin_state_machines().expect("builtin registry");

    let disagreeing: Vec<u16> = (0..=u16::MAX)
        .filter(|kind| {
            builtin.owns(CommandKind(*kind)) != partition.state_machines().owns(CommandKind(*kind))
        })
        .collect();

    assert_eq!(disagreeing, Vec::<u16>::new());
}

#[test]
fn given_recovered_commands_when_checking_owners_should_name_each_unknown_or_undecodable_one() {
    let machines = builtin_state_machines().expect("builtin registry");
    let owned = (0..=u16::MAX)
        .find(|kind| machines.owns(CommandKind(*kind)))
        .expect("an owned kind");
    let unknown = (0..=u16::MAX)
        .rev()
        .find(|kind| !machines.owns(CommandKind(*kind)))
        .expect("an unknown kind");
    let mut reserved = command(3, unknown);
    reserved.as_mut_slice()[size_of::<PrepareHeader>() + 2] = 1;
    let prepares = [command(1, owned), command(2, unknown), reserved];

    assert_eq!(
        unowned_commands(&prepares, &machines),
        [
            UnownedCommand {
                op: 2,
                kind: Some(CommandKind(unknown)),
            },
            UnownedCommand { op: 3, kind: None },
        ]
    );
}

#[compio::test]
async fn given_stored_and_torn_offsets_when_inspecting_should_load_them_as_boot_does_and_change_no_byte()
 {
    let directory = tempdir().expect("temporary directory");
    let config = partitions_config(directory.path());
    let namespace = IggyNamespace::new(1, 1, 0);
    let consumers = config.get_consumer_offsets_path(1, 1, 0);
    let groups = config.get_consumer_group_offsets_path(1, 1, 0);
    std::fs::create_dir_all(&consumers).expect("consumers");
    std::fs::create_dir_all(&groups).expect("groups");
    persist_offset_with_storage(&DiskStorage::default(), &format!("{consumers}/7"), 41, true)
        .await
        .expect("consumer offset");
    persist_offset_with_storage(&DiskStorage::default(), &format!("{groups}/3"), 12, true)
        .await
        .expect("group offset");
    std::fs::write(format!("{consumers}/9"), [1, 2, 3]).expect("torn offset");
    let before = every_file(directory.path());
    let storage = ReadOnlyStorage::new(directory.path()).expect("overlay");

    let inspection = inspect_offsets(&storage, &config, namespace, |_| false)
        .await
        .expect("offsets load");

    assert_eq!(
        inspection.positions,
        [
            StoredPosition {
                kind: ConsumerKind::Consumer,
                id: 7,
                offset: 41,
            },
            StoredPosition {
                kind: ConsumerKind::ConsumerGroup,
                id: 3,
                offset: 12,
            },
        ]
    );
    assert_eq!(inspection.external_groups, 0);
    assert_eq!(inspection.emptied_op, 0);
    assert_eq!(inspection.unloaded_consumers, [9]);
    assert!(
        !storage.planned_changes().contains(&PlannedChange::Remove {
            path: PathBuf::from(format!("{consumers}/9")),
        }),
        "{:?}",
        storage.planned_changes()
    );
    assert_eq!(every_file(directory.path()), before);
}

/// The offset files of groups 4 and 5 are torn, and the catalog of the
/// checkpoint retires group 4. Boot removes its file, so its offset bounds
/// no delete and no lost chain.
#[compio::test]
async fn given_a_damaged_offset_file_of_a_retired_group_when_inspecting_should_plan_its_removal_and_leave_it_out_of_the_barrier()
 {
    let directory = tempdir().expect("temporary directory");
    let config = partitions_config(directory.path());
    let namespace = IggyNamespace::new(1, 1, 0);
    let groups = config.get_consumer_group_offsets_path(1, 1, 0);
    std::fs::create_dir_all(&groups).expect("groups");
    persist_offset_with_storage(&DiskStorage::default(), &format!("{groups}/3"), 12, true)
        .await
        .expect("group offset");
    for group_id in [4, 5] {
        std::fs::write(format!("{groups}/{group_id}"), [1, 2, 3]).expect("torn offset");
    }
    let before = every_file(directory.path());
    let storage = ReadOnlyStorage::new(directory.path()).expect("overlay");

    let inspection = inspect_offsets(&storage, &config, namespace, |group_id| group_id == 4)
        .await
        .expect("offsets load");

    assert_eq!(inspection.unloaded_groups, [5]);
    assert_eq!(
        inspection.consumer_barrier(),
        ConsumerBarrier::Unknown {
            lowest_loaded: Some(12)
        }
    );
    assert!(
        storage.planned_changes().contains(&PlannedChange::Remove {
            path: PathBuf::from(format!("{groups}/4")),
        }),
        "{:?}",
        storage.planned_changes()
    );
    assert!(!storage.planned_changes().contains(&PlannedChange::Remove {
        path: PathBuf::from(format!("{groups}/5")),
    }));
    assert_eq!(every_file(directory.path()), before);

    let every_damaged_retired = ReadOnlyStorage::new(directory.path()).expect("overlay");
    let reclaimed = inspect_offsets(&every_damaged_retired, &config, namespace, |group_id| {
        group_id != 3
    })
    .await
    .expect("offsets load");
    assert_eq!(reclaimed.consumer_barrier(), ConsumerBarrier::At(12));
}

#[compio::test]
async fn given_an_emptied_marker_when_a_stored_offset_survives_should_plan_its_removal_only_in_the_overlay()
 {
    let directory = tempdir().expect("temporary directory");
    let config = partitions_config(directory.path());
    let namespace = IggyNamespace::new(1, 1, 0);
    let path = config.get_offsets_path(1, 1, 0);
    let marker = format!("{path}/{EMPTIED_MARKER_FILE}");
    std::fs::create_dir_all(&path).expect("offsets");
    persist_emptied_marker_with_storage(&DiskStorage::default(), &marker, 71)
        .await
        .expect("marker");
    let empty_storage = ReadOnlyStorage::new(directory.path()).expect("overlay");
    let empty = inspect_offsets(&empty_storage, &config, namespace, |_| false)
        .await
        .expect("empty");
    assert_eq!(empty.emptied_op, 71);
    assert_eq!(empty_storage.planned_changes(), Vec::<PlannedChange>::new());

    let groups = config.get_consumer_group_offsets_path(1, 1, 0);
    std::fs::create_dir_all(&groups).expect("groups");
    persist_offset_with_storage(&DiskStorage::default(), &format!("{groups}/2"), 13, true)
        .await
        .expect("group");
    let before = every_file(directory.path());
    let storage = ReadOnlyStorage::new(directory.path()).expect("overlay");
    let recovered = inspect_offsets(&storage, &config, namespace, |_| false)
        .await
        .expect("recovered");
    assert_eq!(recovered.emptied_op, 0);
    assert!(storage.planned_changes().contains(&PlannedChange::Remove {
        path: PathBuf::from(marker)
    }));
    assert_eq!(every_file(directory.path()), before);
}

#[test]
fn given_recovered_prepares_when_inspecting_should_follow_replay_and_skip_the_checkpoint() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let first = prepare(Operation::SendMessages, 4, &[1]);
    let valid = prepare(
        Operation::SendMessages,
        5,
        &build_segment_record(namespace, 13),
    );
    let roll = prepare(Operation::RollSegment, 6, &[]);
    let end = prepared_data_end(
        &[first, valid, roll],
        namespace,
        7,
        4,
        PartitionRuntimeOptions::default(),
        false,
    )
    .expect("replay");
    assert_eq!(end, Some(14));
}

#[test]
fn given_invalid_partition_prepares_when_inspecting_should_report_the_operation_that_failed() {
    let namespace = IggyNamespace::new(1, 1, 0);
    for operation in [
        Operation::CreateStream,
        Operation::RollSegment,
        Operation::InstallConsumerGroupOwner,
        Operation::RetireConsumerGroupOwners,
        Operation::TransitionPartitionHistory,
        Operation::StateMachineCommand,
        Operation::RetireSession,
        Operation::StoreConsumerOffset,
        Operation::DeleteConsumerOffset,
        Operation::SendMessages,
    ] {
        let record = prepare(operation, 9, &[1]);
        let error = prepared_data_end(
            &[record],
            namespace,
            7,
            8,
            PartitionRuntimeOptions::default(),
            false,
        )
        .expect_err("malformed prepare");
        assert_eq!((error.op, error.operation), (9, operation));
    }
}

#[test]
fn given_an_unusable_send_when_inspecting_should_reject_its_body_or_incarnation() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut body = build_segment_record(namespace, 17);
    let validate = |input: &[u8], revision: u64| {
        prepared_data_end(
            &[prepare(Operation::SendMessages, 9, input)],
            namespace,
            revision,
            8,
            PartitionRuntimeOptions::default(),
            false,
        )
    };
    assert!(matches!(
        validate(&body, 6),
        Err(ReplayError {
            source: IggyError::HistoryUnavailable,
            ..
        })
    ));
    let mut header = BatchHeader::decode(&body[..BATCH_HEADER_SIZE]).expect("batch");
    header.message_count = 0;
    header.batch_checksum = header.checksum_for_blob(&body[BATCH_HEADER_SIZE..]);
    header.encode_into(&mut body[..BATCH_HEADER_SIZE]);
    assert!(validate(&body, 7).is_err());
    let mut damaged = build_segment_record(namespace, 18);
    *damaged.last_mut().expect("payload") ^= 1;
    assert!(validate(&damaged, 7).is_err());
}

fn prepare(operation: Operation, op: u64, body: &[u8]) -> Message<PrepareHeader> {
    let length = size_of::<PrepareHeader>() + body.len();
    let mut message = Message::<PrepareHeader>::new(length);
    message.as_mut_slice()[size_of::<PrepareHeader>()..].copy_from_slice(body);
    message.transmute_header(|_, header: &mut PrepareHeader| {
        header.command = Command::Prepare;
        header.operation = operation;
        header.group = IggyNamespace::new(1, 1, 0).inner();
        header.partition_incarnation = 7;
        header.op = op;
        header.size = u32::try_from(length).expect("small prepare");
    })
}

fn partitions_config(root: &Path) -> PartitionsConfig {
    PartitionsConfig {
        messages_required_to_save: 1,
        size_of_messages_required_to_save: IggyByteSize::from(1),
        disk_io: server_common::disk_io::DiskIo::Buffered,
        validate_checksum: true,
        segment_size: IggyByteSize::from(1024 * 1024),
        preallocate_segments: false,
        key_context: Arc::default(),
        path_layout: PartitionPathLayout {
            streams_root: root.join("streams").to_string_lossy().into_owned(),
        },
    }
}

fn command(op: u64, kind: u16) -> Message<PrepareHeader> {
    let length = size_of::<PrepareHeader>() + MACHINE_COMMAND_HEADER_SIZE;
    let mut buffer = Owned::<4096>::zeroed(length);
    buffer.as_mut_slice()[size_of::<PrepareHeader>()..size_of::<PrepareHeader>() + 2]
        .copy_from_slice(&kind.to_le_bytes());
    let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
        &mut buffer.as_mut_slice()[..size_of::<PrepareHeader>()],
    );
    header.command = Command::Prepare;
    header.operation = Operation::StateMachineCommand;
    header.op = op;
    header.size = u32::try_from(length).expect("small prepare");
    Message::try_from(buffer).expect("prepare")
}

fn every_file(directory: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut entries = BTreeMap::new();
    let mut pending = vec![directory.to_owned()];
    while let Some(next) = pending.pop() {
        for entry in std::fs::read_dir(&next).expect("list") {
            let path = entry.expect("entry").path();
            let contents = if path.is_dir() {
                pending.push(path.clone());
                None
            } else {
                Some(std::fs::read(&path).expect("read"))
            };
            let _: Option<Option<Vec<u8>>> = entries.insert(path, contents);
        }
    }
    entries
}
