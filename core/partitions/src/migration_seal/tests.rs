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
use crate::iggy_partition::tests::{
    build_segment_record, checksumless_send_request, poll_read_result,
    test_partition_with_pipeline, test_partition_with_replicas,
};
use crate::release_activation::{
    INITIALIZED_BYTES, InitializedReleaseFloor, RELEASE_ACTIVATION_MACHINE, ReleaseActivation,
};
use crate::state_machine::tests::{commit_all, head, refusal};
use crate::state_machine::{RegistrationError, StateMachineSnapshot};
use crate::{Partition, PollingConsumer};
use consensus::LocalPipeline;
use iggy_binary_protocol::ReplyHeader;
use iggy_common::IggyError;
use message_bus::IggyMessageBus;
use server_common::send_messages::{ChecksumMode, admitted_batch, convert_request_message};
use std::time::Instant;

const OPERATION: u64 = 40;

#[test]
fn given_a_seal_retry_when_applied_should_keep_the_first_prepare() {
    let target = target_of(9, 2, 7);
    let mut machine = MigrationSeal::default();
    assert_eq!(
        machine.apply_prepared(&prepare(&target, 3, 81), seal_command(&target)),
        Applied::Changed
    );
    assert_eq!(
        machine.apply_prepared(&prepare(&target, 4, 99), seal_command(&target)),
        Applied::Refused
    );
    assert_eq!(
        machine.sealed,
        Some(MigrationSealRecord {
            target,
            op: 3,
            checksum: 81
        })
    );
}

#[test]
fn given_another_configuration_when_applying_should_refuse_the_seal() {
    let target = target_of(9, 2, 7);
    let mut machine = MigrationSeal::default();
    let header = PrepareHeader {
        configuration_epoch: 8,
        ..prepare(&target, 3, 81)
    };
    assert_eq!(
        machine.apply_prepared(&header, seal_command(&target)),
        Applied::Refused
    );
    let client_operation = PrepareHeader {
        operation: Operation::SendMessages,
        ..prepare(&target, 3, 81)
    };
    assert_eq!(
        machine.apply_prepared(&client_operation, seal_command(&target)),
        Applied::Refused
    );
    assert!(!machine.holds_state());
}

#[test]
fn given_an_unseal_when_a_stale_seal_or_unseal_arrives_should_refuse_it_below_the_floor() {
    let target = target_of(9, 2, 7);
    let mut machine = MigrationSeal::default();
    assert_eq!(
        machine.apply_prepared(&prepare(&target, 3, 81), seal_command(&target)),
        Applied::Changed
    );
    assert_eq!(
        machine.apply_prepared(&prepare(&target, 4, 82), unseal_command(&target)),
        Applied::Changed
    );
    assert_eq!(machine.sealed, None);
    assert_eq!(machine.floor(), OPERATION);
    assert_eq!(
        machine.apply_prepared(&prepare(&target, 5, 83), seal_command(&target)),
        Applied::Refused,
        "a seal of the aborted attempt is stale"
    );
    assert_eq!(
        machine.apply_prepared(&prepare(&target, 6, 84), unseal_command(&target)),
        Applied::Refused
    );
    let next = MigrationSealTarget {
        operation_id: OPERATION + 10,
        ..target
    };
    assert_eq!(
        machine.apply_prepared(&prepare(&next, 7, 85), seal_command(&next)),
        Applied::Changed,
        "a newer attempt seals again"
    );
}

#[test]
fn given_an_abort_before_the_seal_when_unsealing_should_raise_the_floor() {
    let target = target_of(9, 2, 7);
    let mut machine = MigrationSeal::default();
    assert_eq!(
        machine.apply_prepared(&prepare(&target, 3, 81), unseal_command(&target)),
        Applied::Changed
    );
    assert_eq!(
        machine.unsealed,
        Some(MigrationUnsealRecord {
            operation_id: OPERATION,
            op: 3
        })
    );
    assert_eq!(
        machine.apply_prepared(&prepare(&target, 4, 82), seal_command(&target)),
        Applied::Refused
    );
}

#[test]
fn given_a_snapshot_when_restored_should_replay_the_seal_and_the_floor() {
    let target = target_of(9, 2, 7);
    let mut machine = MigrationSeal::default();
    assert_eq!(
        machine.apply_prepared(&prepare(&target, 3, 81), unseal_command(&target)),
        Applied::Changed
    );
    let next = MigrationSealTarget {
        operation_id: OPERATION + 1,
        ..target
    };
    assert_eq!(
        machine.apply_prepared(&prepare(&next, 4, 82), seal_command(&next)),
        Applied::Changed
    );
    let mut snapshot = Vec::new();
    machine.snapshot_into(&mut snapshot);
    assert_eq!(snapshot.len(), machine.snapshot_size());
    let mut restored = MigrationSeal::default();
    restored.restore(&snapshot).expect("restore");
    assert_eq!(restored.sealed, machine.sealed);
    assert_eq!(restored.unsealed, machine.unsealed);

    let mut stale = snapshot.clone();
    stale[1..9].copy_from_slice(&OPERATION.to_le_bytes());
    assert!(restored.restore(&stale).is_err(), "a seal at the floor");
    assert!(restored.restore(&snapshot[1..]).is_err());
    let mut empty = MigrationSeal::default();
    assert!(empty.restore(&[0; STATE_BYTES]).is_err(), "no flags");
}

#[compio::test]
async fn given_a_committed_send_when_retried_during_coordination_should_replay_its_receipt() {
    let mut partition = Box::new(test_partition_with_replicas(1));
    partition
        .register_builtin_state_machines()
        .expect("register");
    let send = send_request(&partition, 0, 1);
    assert!(
        partition
            .migration_receipt(send.deep_copy())
            .await
            .is_none()
    );
    assert_eq!(head(&partition), 0);
    let (sender, receiver) = consensus::oneshot_channel();
    Box::pin(partition.on_request(send.deep_copy(), Some(sender))).await;
    commit_all(&mut partition).await;
    let receipt = receiver.await.expect("original reply");
    assert_eq!(receipt.header().status, 0);
    assert!(receipt.header().has_committed_result());
    let cached = partition
        .migration_receipt(send.deep_copy())
        .await
        .expect("receipt before the local seal");
    assert_eq!(cached.as_slice(), receipt.as_slice());

    let replay = async |primary: &mut IggyPartition<IggyMessageBus>| {
        let before = head(primary);
        let (retry, result) = consensus::oneshot_channel();
        Box::pin(primary.on_request(send.deep_copy(), Some(retry))).await;
        let reply = result.await.expect("replayed reply");
        assert_eq!(reply.header().status, 0);
        assert_eq!(reply.as_slice(), receipt.as_slice());
        assert_eq!(head(primary), before);
    };
    partition.begin_handover_drain(Instant::now());
    replay(&mut partition).await;
    let fresh = send_request(&partition, 1, 2);
    assert_eq!(
        refusal(&mut partition, fresh).await,
        IggyError::TransientNotAccepted.as_code()
    );
    partition.end_handover_drain();

    let target = partition_target(&partition);
    let seal = partition
        .command_request(MIGRATION_SEAL, &target.encode(), 1)
        .expect("seal request");
    Box::pin(partition.on_request(seal, None)).await;
    assert!(partition.command_in_flight(MIGRATION_SEAL));
    replay(&mut partition).await;
    commit_all(&mut partition).await;
    assert!(partition.migration_seal().is_some());
    replay(&mut partition).await;
}

/// The node's upload path asks for the answer to a copy before it stores the
/// messages, so it must find what the partition itself would answer.
#[compio::test]
async fn given_a_committed_send_when_copied_during_coordination_should_answer_with_its_receipt() {
    let mut partition = sealable_partition(1);
    let send = send_request(&partition, 0, 1);
    let (sender, receiver) = consensus::oneshot_channel();
    Box::pin(partition.on_request(send.deep_copy(), Some(sender))).await;
    commit_all(&mut partition).await;
    let receipt = receiver.await.expect("original reply");
    let send = admitted(&partition, send);
    let fresh = admitted(&partition, send_request(&partition, 1, 2));
    let answers = |primary: &IggyPartition<IggyMessageBus>| {
        let copy = answer_to_copy(primary, &send).expect("answer to the copy");
        assert_eq!(copy.as_slice(), receipt.as_slice());
        assert!(answer_to_copy(primary, &fresh).is_none(), "not a copy");
    };

    partition.begin_handover_drain(Instant::now());
    answers(&partition);
    partition.end_handover_drain();

    let target = partition_target(&partition);
    let seal = partition
        .command_request(MIGRATION_SEAL, &target.encode(), 1)
        .expect("seal request");
    Box::pin(partition.on_request(seal, None)).await;
    commit_all(&mut partition).await;
    assert!(partition.migration_seal().is_some());
    answers(&partition);
}

#[compio::test]
async fn given_a_sealed_partition_when_writing_should_refuse_until_unsealed() {
    let mut partition = sealable_partition(1);
    send(&mut partition, 0, 1).await;
    commit_all(&mut partition).await;
    let target = partition_target(&partition);

    let seal = partition
        .command_request(MIGRATION_SEAL, &target.encode(), 1)
        .expect("seal request");
    Box::pin(partition.on_request(seal, None)).await;
    commit_all(&mut partition).await;
    let sealed = partition.migration_seal().expect("sealed");
    assert_eq!(sealed.target, target);

    let refused = send_request(&partition, 1, 2);
    assert_eq!(
        refusal(&mut partition, refused).await,
        IggyError::ClusterOperationActive.as_code()
    );
    let before = head(&partition);
    let unseal = partition
        .command_request(MIGRATION_UNSEAL, &target.encode(), 2)
        .expect("unseal request");
    Box::pin(partition.on_request(unseal, None)).await;
    commit_all(&mut partition).await;
    assert_eq!(partition.migration_seal(), None);
    assert_eq!(
        partition
            .migration_unsealed()
            .map(|unsealed| unsealed.operation_id),
        Some(OPERATION)
    );
    send(&mut partition, 1, 3).await;
    commit_all(&mut partition).await;
    assert_eq!(head(&partition), before + 2, "the unseal and the send");
}

#[compio::test]
async fn given_a_seal_in_the_pipeline_when_sending_should_refuse_the_send() {
    // Three replicas and no peers, so the seal stays prepared and uncommitted.
    let mut partition = sealable_partition(3);
    let target = partition_target(&partition);
    let seal = partition
        .command_request(MIGRATION_SEAL, &target.encode(), 1)
        .expect("seal request");
    Box::pin(partition.on_request(seal, None)).await;
    assert_eq!(head(&partition), 1);
    assert_eq!(partition.migration_seal(), None);
    let refused = send_request(&partition, 0, 2);
    assert_eq!(
        refusal(&mut partition, refused).await,
        IggyError::ClusterOperationActive.as_code()
    );
    assert_eq!(head(&partition), 1);
}

#[compio::test]
async fn given_a_seal_for_another_configuration_when_requested_should_refuse_it() {
    let mut partition = sealable_partition(1);
    let target = MigrationSealTarget {
        configuration_epoch: partition.consensus().configuration_epoch() + 1,
        ..partition_target(&partition)
    };
    let seal = partition
        .command_request(MIGRATION_SEAL, &target.encode(), 1)
        .expect("seal request");
    assert_eq!(
        refusal(&mut partition, seal).await,
        IggyError::InvalidCommand.as_code()
    );
    assert_eq!(head(&partition), 0);
}

const fn target_of(
    namespace: u64,
    incarnation: u64,
    configuration_epoch: u64,
) -> MigrationSealTarget {
    MigrationSealTarget {
        operation_id: OPERATION,
        namespace,
        incarnation,
        configuration_epoch,
    }
}

fn prepare(target: &MigrationSealTarget, op: u64, checksum: u128) -> PrepareHeader {
    PrepareHeader {
        operation: Operation::StateMachineCommand,
        group: target.namespace,
        partition_incarnation: target.incarnation,
        configuration_epoch: target.configuration_epoch,
        op,
        checksum,
        ..PrepareHeader::default()
    }
}

fn seal_command(target: &MigrationSealTarget) -> MachineCommand<'static> {
    MachineCommand {
        kind: MIGRATION_SEAL,
        payload: Box::leak(Box::new(target.encode())),
    }
}

fn unseal_command(target: &MigrationSealTarget) -> MachineCommand<'static> {
    MachineCommand {
        kind: MIGRATION_UNSEAL,
        payload: Box::leak(Box::new(target.encode())),
    }
}

/// Boxed: a partition is large, and a debug build overflows the test stack.
fn sealable_partition(replicas: u8) -> Box<IggyPartition<IggyMessageBus>> {
    let mut partition = Box::new(test_partition_with_replicas(replicas));
    partition
        .register_state_machine(Box::new(MigrationSeal::default()))
        .expect("register");
    partition
}

fn partition_target(partition: &IggyPartition<IggyMessageBus>) -> MigrationSealTarget {
    MigrationSealTarget {
        operation_id: OPERATION,
        namespace: partition.consensus().group(),
        incarnation: partition.created_revision(),
        configuration_epoch: partition.consensus().configuration_epoch(),
    }
}

fn send_request(
    partition: &IggyPartition<IggyMessageBus>,
    offset: u64,
    client: u128,
) -> Message<RoutedRequestHeader> {
    let namespace = partition.namespace();
    let mut send = checksumless_send_request(namespace, 1);
    send.as_mut_slice()[size_of::<RoutedRequestHeader>()..]
        .copy_from_slice(&build_segment_record(namespace, offset));
    let watermark = partition.required_metadata_frontier;
    send.transmute_header(|mut header, next: &mut RoutedRequestHeader| {
        header.metadata_watermark = watermark;
        header.client = client;
        *next = header;
    })
}

/// What the node's upload path gets from `partition` for `send`, in the
/// admitted form, with the batch header it decoded.
fn answer_to_copy(
    partition: &IggyPartition<IggyMessageBus>,
    send: &Message<RoutedRequestHeader>,
) -> Option<Message<ReplyHeader>> {
    partition.answer_to_copy(send, &admitted_batch(send).expect("one whole batch"))
}

/// `send` in the form in which the partition admits it.
fn admitted(
    partition: &IggyPartition<IggyMessageBus>,
    send: Message<RoutedRequestHeader>,
) -> Message<RoutedRequestHeader> {
    convert_request_message(partition.namespace(), send, ChecksumMode::Skip).expect("admitted form")
}

async fn send(partition: &mut IggyPartition<IggyMessageBus>, offset: u64, client: u128) {
    let request = send_request(partition, offset, client);
    Box::pin(partition.on_request(request, None)).await;
}

#[compio::test]
async fn given_a_queued_seal_when_a_send_arrives_should_refuse_before_a_prepare_slot_opens() {
    let mut partition = Box::new(test_partition_with_pipeline(
        3,
        LocalPipeline::with_capacities(1, 3),
    ));
    partition
        .register_builtin_state_machines()
        .expect("register machines");
    send(&mut partition, 0, 1).await;
    let target = partition_target(&partition);
    let seal = partition
        .command_request(MIGRATION_SEAL, &target.encode(), 2)
        .expect("seal request");
    Box::pin(partition.on_request(seal, None)).await;
    assert_eq!(head(&partition), 1);
    assert!(partition.command_in_flight(MIGRATION_SEAL));
    let refused = send_request(&partition, 1, 3);
    assert_eq!(
        refusal(&mut partition, refused).await,
        IggyError::ClusterOperationActive.as_code()
    );
}

struct FullCheckpoint(usize);

impl PartitionStateMachine for FullCheckpoint {
    fn id(&self) -> MachineId {
        MachineId(90)
    }
    fn command_kinds(&self) -> &[CommandKind] {
        &[]
    }
    fn apply(&mut self, _: u64, _: MachineCommand<'_>) -> Applied {
        Applied::Refused
    }
    fn snapshot_size(&self) -> usize {
        self.0
    }
    fn snapshot_into(&self, out: &mut Vec<u8>) {
        out.resize(out.len() + self.snapshot_size(), 0);
    }
    fn holds_state(&self) -> bool {
        true
    }
    fn restore(&mut self, _: &[u8]) -> Result<(), MachineRestoreError> {
        Ok(())
    }
    fn reset(&mut self) {}
}

#[test]
fn given_no_room_for_an_unseal_when_registering_machines_should_refuse_either_order() {
    let full = || Box::new(FullCheckpoint(SNAPSHOT_BYTES_MAX - 32));
    let mut partition = sealable_partition(1);
    assert!(matches!(
        partition.register_state_machine(full()),
        Err(RegistrationError::SnapshotTooLarge { .. })
    ));
    assert!(partition.migration_seal_checkpoint_fits());

    let mut reverse = Box::new(test_partition_with_replicas(1));
    reverse.register_state_machine(full()).expect("register");
    assert!(matches!(
        reverse.register_state_machine(Box::new(MigrationSeal::default())),
        Err(RegistrationError::SnapshotTooLarge { .. })
    ));
}

#[test]
fn given_room_for_one_barrier_when_admitting_another_should_reserve_the_unseal() {
    let mut partition = Box::new(test_partition_with_replicas(1));
    partition
        .register_builtin_state_machines()
        .expect("builtins");
    partition
        .register_state_machine(Box::new(FullCheckpoint(SNAPSHOT_BYTES_MAX - 160)))
        .expect("register");
    assert!(partition.migration_seal_checkpoint_fits());
    assert!(!partition.release_activation_checkpoint_fits());
    assert!(!partition.import_fence_checkpoint_fits());
}

#[compio::test]
async fn given_a_full_checkpoint_when_restored_should_keep_the_unseal_and_its_floor() {
    let mut partition = sealable_partition(1);
    let framing = StateMachineSnapshot::from_parts(
        0,
        &[
            (MIGRATION_SEAL_MACHINE, &[0; STATE_BYTES]),
            (MachineId(90), &[]),
        ],
    )
    .encoded_size();
    let full = || Box::new(FullCheckpoint(SNAPSHOT_BYTES_MAX - framing));
    partition.register_state_machine(full()).expect("register");
    assert!(partition.migration_seal_checkpoint_fits());
    assert!(!partition.import_fence_checkpoint_fits());
    let target = partition_target(&partition);
    let unseal = partition
        .command_request(MIGRATION_UNSEAL, &target.encode(), 1)
        .expect("unseal");
    Box::pin(partition.on_request(unseal, None)).await;
    commit_all(&mut partition).await;
    let record = partition.migration_unsealed().expect("unseal");
    assert_eq!(
        record,
        MigrationUnsealRecord {
            operation_id: OPERATION,
            op: 1
        }
    );
    assert!(partition.migration_seal_checkpoint_fits());
    let snapshot = partition
        .machines_snapshot_at(record.op)
        .expect("checkpoint")
        .expect("state");
    assert_eq!(snapshot.encoded_size(), SNAPSHOT_BYTES_MAX);
    let mut bytes = Vec::new();
    snapshot.encode_into(&mut bytes);
    let decoded = StateMachineSnapshot::decode(&bytes).expect("bounded snapshot");
    let mut restarted = sealable_partition(1);
    restarted.register_state_machine(full()).expect("register");
    restarted
        .restore_machines(Some(&decoded), record.op)
        .expect("restore");
    assert_eq!(restarted.migration_unsealed(), Some(record));
    let payload = &target.encode();
    for (op, kind) in [(2, MIGRATION_UNSEAL), (3, MIGRATION_SEAL)] {
        let command = MachineCommand { kind, payload };
        assert_eq!(
            restarted
                .state_machines
                .apply_prepared(&prepare(&target, op, 99), command)
                .expect("apply"),
            Applied::Refused
        );
    }
    assert_eq!(restarted.migration_unsealed(), Some(record));
    assert!(restarted.migration_seal().is_none());
}

#[compio::test]
async fn given_a_pending_or_applied_seal_when_a_poll_finishes_should_refuse_automatic_progress() {
    let mut partition = sealable_partition(3);
    let consumer = PollingConsumer::Consumer(7, 0);
    let first = poll_read_result(&partition, consumer, true, Some(0));
    let second = poll_read_result(&partition, consumer, true, Some(0));
    let target = partition_target(&partition);
    let request = partition
        .command_request(MIGRATION_SEAL, &target.encode(), 1)
        .expect("seal");
    Box::pin(partition.on_request(request, None)).await;
    assert!(matches!(
        partition.complete_poll(first),
        Err(IggyError::ClusterOperationActive)
    ));
    commit_all(&mut partition).await;
    assert!(partition.migration_seal().is_some());
    assert!(matches!(
        partition.complete_poll(second),
        Err(IggyError::ClusterOperationActive)
    ));
    assert_eq!(partition.get_consumer_offset(consumer), None);
}

#[test]
fn given_both_seal_and_release_builtins_when_registering_should_reserve_both() {
    let framing = StateMachineSnapshot::from_parts(
        0,
        &[
            (RELEASE_ACTIVATION_MACHINE, &[0; INITIALIZED_BYTES]),
            (MIGRATION_SEAL_MACHINE, &[0; STATE_BYTES]),
            (MachineId(90), &[]),
        ],
    )
    .encoded_size();
    let too_large = SNAPSHOT_BYTES_MAX - framing + 1;

    // Builtins first, then full machine.
    let mut builtins_first = Box::new(test_partition_with_replicas(1));
    builtins_first
        .register_builtin_state_machines()
        .expect("builtins");
    assert!(matches!(
        builtins_first.register_state_machine(Box::new(FullCheckpoint(too_large))),
        Err(RegistrationError::SnapshotTooLarge { .. })
    ));

    // Full machine -> ReleaseActivation -> MigrationSeal.
    let mut release_before_seal = Box::new(test_partition_with_replicas(1));
    release_before_seal
        .register_state_machine(Box::new(FullCheckpoint(too_large)))
        .expect("full");
    release_before_seal
        .register_state_machine(Box::new(ReleaseActivation::default()))
        .expect("release");
    assert!(matches!(
        release_before_seal.register_state_machine(Box::new(MigrationSeal::default())),
        Err(RegistrationError::SnapshotTooLarge { .. })
    ));

    // Full machine -> MigrationSeal -> ReleaseActivation.
    let mut seal_before_release = Box::new(test_partition_with_replicas(1));
    seal_before_release
        .register_state_machine(Box::new(FullCheckpoint(too_large)))
        .expect("full");
    seal_before_release
        .register_state_machine(Box::new(MigrationSeal::default()))
        .expect("seal fits alone");
    assert!(matches!(
        seal_before_release.register_state_machine(Box::new(ReleaseActivation::default())),
        Err(RegistrationError::SnapshotTooLarge { .. })
    ));

    // At the exact boundary, both an inherited release floor and the first unseal fit.
    let mut exact = Box::new(test_partition_with_replicas(1));
    exact.register_builtin_state_machines().expect("builtins");
    exact
        .register_state_machine(Box::new(FullCheckpoint(SNAPSHOT_BYTES_MAX - framing)))
        .expect("exact boundary fits");
    let init = InitializedReleaseFloor {
        generation: 10,
        published_op: 20,
        namespace: exact.consensus().group(),
        incarnation: exact.created_revision(),
        level: 2,
    };
    let mut bytes = Vec::with_capacity(INITIALIZED_BYTES);
    bytes.extend_from_slice(&init.generation.to_le_bytes());
    bytes.extend_from_slice(&init.published_op.to_le_bytes());
    bytes.extend_from_slice(&init.namespace.to_le_bytes());
    bytes.extend_from_slice(&init.incarnation.to_le_bytes());
    bytes.extend_from_slice(&init.level.to_le_bytes());
    exact
        .state_machines
        .machine_mut::<ReleaseActivation>(RELEASE_ACTIVATION_MACHINE)
        .expect("release machine")
        .restore(&bytes)
        .expect("install inherited floor");
    let target = partition_target(&exact);
    assert_eq!(
        exact
            .state_machines
            .apply_prepared(&prepare(&target, 1, 77), unseal_command(&target))
            .expect("apply unseal"),
        Applied::Changed
    );
    let snapshot = exact
        .machines_snapshot_at(1)
        .expect("checkpoint fits")
        .expect("snapshot");
    assert_eq!(snapshot.encoded_size(), SNAPSHOT_BYTES_MAX);
}

#[compio::test]
async fn given_a_full_retry_table_when_sealed_should_return_cluster_operation_active() {
    let mut partition = sealable_partition(1);
    partition.set_dedup_clients_max(1);
    let existing = send_request(&partition, 0, 1);
    let (sender, receiver) = consensus::oneshot_channel();
    Box::pin(partition.on_request(existing.deep_copy(), Some(sender))).await;
    commit_all(&mut partition).await;
    let receipt = receiver.await.expect("committed receipt");
    assert_eq!(receipt.header().status, 0);
    assert!(
        !partition
            .consensus()
            .has_retry_capacity(partition.dedup(), 2)
    );

    let target = partition_target(&partition);
    let seal = partition
        .command_request(MIGRATION_SEAL, &target.encode(), 1)
        .expect("seal");
    Box::pin(partition.on_request(seal, None)).await;
    commit_all(&mut partition).await;

    let fresh = send_request(&partition, 1, 2);
    assert_eq!(
        refusal(&mut partition, fresh.deep_copy()).await,
        IggyError::ClusterOperationActive.as_code()
    );
    assert!(partition.migration_receipt(fresh).await.is_none());

    let cached = partition
        .migration_receipt(existing)
        .await
        .expect("existing client keeps its receipt");
    assert_eq!(cached.as_slice(), receipt.as_slice());
}

#[compio::test]
async fn given_an_in_flight_request_when_retrying_a_committed_receipt_should_return_the_receipt() {
    let mut partition = sealable_partition(3);
    let first = send_request(&partition, 0, 1);
    let (sender, receiver) = consensus::oneshot_channel();
    Box::pin(partition.on_request(first.deep_copy(), Some(sender))).await;
    commit_all(&mut partition).await;
    let receipt = receiver.await.expect("first committed receipt");
    assert_eq!(receipt.header().status, 0);

    // Put request 2 from the same client in flight (3 replicas, no peers -> stays uncommitted).
    let second = send_request(&partition, 1, 1).transmute_header(
        |mut header, next: &mut RoutedRequestHeader| {
            header.request = 2;
            *next = header;
        },
    );
    Box::pin(partition.on_request(second, None)).await;
    assert_eq!(
        partition.consensus().pending_request(1),
        Some((1, 2, Operation::SendMessages))
    );

    let cached = partition
        .migration_receipt(first.deep_copy())
        .await
        .expect("receipt is not hidden by request 2");
    assert_eq!(cached.as_slice(), receipt.as_slice());

    let copy = answer_to_copy(&partition, &admitted(&partition, first.deep_copy()))
        .expect("the upload path finds the receipt too");
    assert_eq!(copy.as_slice(), receipt.as_slice());

    let (retry_sender, retry_receiver) = consensus::oneshot_channel();
    Box::pin(partition.on_request(first, Some(retry_sender))).await;
    let replayed = retry_receiver.await.expect("on_request replays receipt");
    assert_eq!(replayed.as_slice(), receipt.as_slice());
}
