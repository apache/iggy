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

const LAGGING_NONCE: u128 = 0x5eed;

const LAGGING_LOG_VIEW: u32 = 11;

const LAGGING_VIEW: u32 = 58;

const LAGGING_COMMIT_MAX: u64 = 53_052;

const GROUP_VIEW: u32 = 20;

const GROUP_COMMIT: u64 = 55_013;

const GROUP_PRIMARY: u8 = 2;

/// What a partition transfer descriptor answers.
#[derive(Clone, Copy)]
enum DescriptorReply {
    Offer,
    TransientRefusal,
    HardRefusal,
}

/// Replica 0 of three, awaiting a transfer descriptor from `GROUP_PRIMARY`. Its
/// log was last adopted in `LAGGING_LOG_VIEW` while elections nobody heard
/// raised its own view to `LAGGING_VIEW`, so `primary_index(view())` names a
/// different replica than the group's real primary.
fn lagging_replica_awaiting_target(namespace: IggyNamespace) -> CompletionTestShard {
    let owner = lagging_replica_in_cluster(namespace, 3);
    {
        let partitions = owner.plane.partitions();
        let consensus = partitions
            .get_by_ns(&namespace)
            .expect("the fixture registers the partition")
            .consensus();
        assert_ne!(consensus.primary_index(LAGGING_VIEW), GROUP_PRIMARY);
        assert_eq!(consensus.primary_index(GROUP_VIEW), GROUP_PRIMARY);
    }
    owner
}

/// Replica 0 of `replica_count` in the lagging state above, with a transfer
/// session awaiting a descriptor from `GROUP_PRIMARY`.
fn lagging_replica_in_cluster(namespace: IggyNamespace, replica_count: u8) -> CompletionTestShard {
    let bus = Rc::new(IggyMessageBus::new(0));
    let config = partitions_config();
    let metadata = IggyMetadata::new(None, None, None, None, PollTestMetadata::default(), None);
    let (owner, _sender) =
        owner_in_cluster(&bus, config.clone(), namespace, metadata, replica_count);
    let mut consensus = VsrConsensus::new(
        1,
        0,
        replica_count,
        namespace.inner(),
        bus,
        LocalPipeline::new(),
    );
    consensus.init();
    consensus.set_view(LAGGING_VIEW);
    consensus.set_log_view(LAGGING_LOG_VIEW);
    consensus.advance_commit_max(LAGGING_COMMIT_MAX);
    consensus.set_state_transfer_stage(StateTransferStage::AwaitingTarget);
    let mut partition = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        config.segment_size,
    );
    arm_lagging_transfer(
        &mut partition,
        GROUP_PRIMARY,
        owner.plane.partitions().transfer_slot(),
    );
    owner.plane.partitions().insert(namespace, partition);
    owner
}

fn arm_lagging_transfer<B, S>(partition: &mut IggyPartition<B, S>, peer: u8, slot: TransferSlot)
where
    B: message_bus::MessageBus,
    S: journal::superblock::SuperblockStore,
{
    partition.set_transfer(Some(PartitionTransferSession {
        nonce: LAGGING_NONCE,
        peer,
        commit_op: 0,
        artifacts: Vec::new(),
        target_accepted: false,
        hash_seals: false,
        idle_ticks: 0,
        local_writer_wait_ticks: 0,
        spill: None,
        scan: None,
        seed: None,
        pulled_len: 0,
        slot,
    }));
}

/// A descriptor from `GROUP_PRIMARY` at `GROUP_VIEW`: an offer at
/// `GROUP_COMMIT` when `offer` is set, a transient refusal otherwise.
fn group_primary_descriptor(
    namespace: IggyNamespace,
    offer: bool,
) -> Message<StateTransferTargetHeader> {
    let reply = if offer {
        DescriptorReply::Offer
    } else {
        DescriptorReply::TransientRefusal
    };
    lagging_descriptor(namespace, GROUP_PRIMARY, GROUP_VIEW, reply)
}

/// A descriptor answering the lagging replica's transfer session, sent by
/// `replica` at `view`.
fn lagging_descriptor(
    namespace: IggyNamespace,
    replica: u8,
    view: u32,
    reply: DescriptorReply,
) -> Message<StateTransferTargetHeader> {
    let manifest = if matches!(reply, DescriptorReply::Offer) {
        encode_state_manifest(&[StateArtifact::for_bytes(
            artifact_kind::SEGMENT_LOG,
            GROUP_COMMIT,
            b"segment",
        )])
    } else {
        Vec::new()
    };
    let size = size_of::<StateTransferTargetHeader>() + manifest.len();
    let mut message = Message::<StateTransferTargetHeader>::new(size);
    message.as_mut_slice()[size_of::<StateTransferTargetHeader>()..].copy_from_slice(&manifest);
    message.transmute_header(|_, header: &mut StateTransferTargetHeader| {
        header.command = Command::StateTransferTarget;
        header.cluster = 1;
        header.replica = replica;
        header.view = view;
        header.group = namespace.inner();
        header.nonce = LAGGING_NONCE;
        header.size = u32::try_from(size).unwrap();
        header.commit_max = GROUP_COMMIT;
        match reply {
            DescriptorReply::Offer => {
                header.available = 1;
                header.commit_op = GROUP_COMMIT;
            }
            DescriptorReply::TransientRefusal => header.unavailable_transient = 1,
            DescriptorReply::HardRefusal => {}
        }
        header.seal();
    })
}

/// The replica that sends the heartbeats of the unbuilt partitions below.
const UNBUILT_GROUP_PRIMARY: u8 = 1;

/// A shard whose metadata holds `namespace` as committed and whose
/// reconciler has not built it, with the streams revision of that create.
fn owner_with_unbuilt_partition(namespace: IggyNamespace) -> (CompletionTestShard, u64) {
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = owner_with_inbox(&bus, partitions_config(), namespace);
    let streams = owner.plane.metadata().mux_stm.streams();
    streams.seed_namespace(namespace, namespace.inner(), 0);
    let created_revision = streams
        .created_revision_for_namespace(namespace)
        .expect("the seed committed the partition");
    assert_eq!(
        streams.read(|inner| inner.revision),
        created_revision,
        "the create is the last revision bump"
    );
    (owner, created_revision)
}

/// The primary of a new group sends heartbeats before every member has built
/// the partition.
#[compio::test]
async fn given_unbuilt_namespace_when_commit_frame_arrives_should_count_without_warn() {
    let namespace = IggyNamespace::new(0, 0, 0);
    let (owner, created_revision) = owner_with_unbuilt_partition(namespace);

    owner
        .on_commit(&primary_commit_at(
            namespace,
            created_revision,
            UNBUILT_GROUP_PRIMARY,
            0,
            0,
        ))
        .await;

    assert_eq!(owner.metrics().partition_frames_dropped_unbuilt_value(), 1);
}

/// A create stamps its partitions with the streams revision that it sets, so
/// an incarnation above the local revision is a create not applied here yet.
#[compio::test]
async fn given_commit_frame_of_a_newer_incarnation_when_metadata_lags_should_count_without_warn() {
    let (owner, local_revision) = owner_with_unbuilt_partition(IggyNamespace::new(0, 0, 0));
    let not_applied_here = IggyNamespace::new(0, 1, 0);

    owner
        .on_commit(&primary_commit_at(
            not_applied_here,
            local_revision + 1,
            UNBUILT_GROUP_PRIMARY,
            0,
            0,
        ))
        .await;

    assert_eq!(owner.metrics().partition_frames_dropped_unbuilt_value(), 1);
}

/// Local metadata has applied the revision of the frame and holds no such
/// partition: it was deleted, and its frames must stay a warning.
#[compio::test]
async fn given_commit_frame_of_an_applied_revision_when_metadata_lacks_the_namespace_should_not_count_as_unbuilt()
 {
    let committed = IggyNamespace::new(0, 0, 0);
    let (owner, local_revision) = owner_with_unbuilt_partition(committed);
    let deleted = IggyNamespace::new(0, 1, 0);

    for (namespace, incarnation) in [
        (deleted, local_revision),
        (deleted, local_revision - 1),
        (committed, local_revision - 1),
    ] {
        owner
            .on_commit(&primary_commit_at(
                namespace,
                incarnation,
                UNBUILT_GROUP_PRIMARY,
                0,
                0,
            ))
            .await;
    }

    assert_eq!(owner.metrics().partition_frames_dropped_unbuilt_value(), 0);
}

/// Restart the lagging replica's transfer against `peer` after a re-arm.
fn rearm_lagging_transfer_to(owner: &CompletionTestShard, namespace: IggyNamespace, peer: u8) {
    let partitions = owner.plane.partitions();
    let partition = partitions
        .get_mut_by_ns(&namespace)
        .expect("the partition stays registered");
    partition.transfer_rearm = None;
    arm_lagging_transfer(partition, peer, partitions.transfer_slot());
}

/// The peer the lagging replica's next transfer attempt is scheduled against.
fn scheduled_rearm_peer(owner: &CompletionTestShard, namespace: IggyNamespace) -> u8 {
    owner
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .expect("the partition stays registered")
        .transfer_rearm
        .expect("a refusal schedules a re-arm")
        .peer
}

/// A replica that needs partition state transfer cannot finish a view change,
/// and with `persisted` durability it cannot vote in one either, so its own
/// `view` climbs past the group's. Refusing the group primary's offer as "from
/// a replica behind this one" keeps it behind for good.
#[compio::test]
async fn given_the_primary_offer_when_this_replica_ratcheted_its_view_alone_should_accept_it() {
    let namespace = IggyNamespace::new(0, 0, 0);
    let owner = lagging_replica_awaiting_target(namespace);

    owner
        .on_partition_state_transfer_target(&group_primary_descriptor(namespace, true))
        .await;

    let partitions = owner.plane.partitions();
    let session = partitions
        .get_by_ns(&namespace)
        .expect("the partition stays registered")
        .transfer();
    assert!(
        session.is_some_and(|session| session.target_accepted),
        "the group primary's offer holds more committed state than this replica \
         knows, so it must be accepted"
    );
}

/// Only the primary serves a partition transfer, so a transient refusal from
/// it must be retried against it, not against the replica this node's
/// inflated view would name. Its heartbeats carry a view below this replica's,
/// which the partition view filter drops, yet they still name the primary.
#[compio::test]
async fn given_a_transient_refusal_from_the_primary_when_this_replica_ratcheted_its_view_alone_should_retry_the_primary()
 {
    let namespace = IggyNamespace::new(0, 0, 0);
    let owner = lagging_replica_awaiting_target(namespace);
    owner
        .on_commit(&primary_commit(
            namespace,
            GROUP_PRIMARY,
            GROUP_VIEW,
            GROUP_COMMIT,
        ))
        .await;

    owner
        .on_partition_state_transfer_target(&group_primary_descriptor(namespace, false))
        .await;

    assert_eq!(
        scheduled_rearm_peer(&owner, namespace),
        GROUP_PRIMARY,
        "the next request must go to the primary this replica heard from"
    );
}

/// A refusal names no primary: without a heartbeat from the refusing peer,
/// staying on it may spend every round on a backup.
#[compio::test]
async fn given_a_transient_refusal_from_an_unheard_peer_when_lagging_should_rotate_away() {
    let namespace = IggyNamespace::new(0, 0, 0);
    let owner = lagging_replica_awaiting_target(namespace);

    owner
        .on_partition_state_transfer_target(&group_primary_descriptor(namespace, false))
        .await;

    assert_ne!(scheduled_rearm_peer(&owner, namespace), GROUP_PRIMARY);
}

/// A backup can only refuse, so staying on it spends every round on nothing.
#[compio::test]
async fn given_a_transient_refusal_from_a_backup_of_the_group_view_when_lagging_should_rotate_away()
{
    const BACKUP: u8 = 1;
    let namespace = IggyNamespace::new(0, 0, 0);
    let owner = lagging_replica_awaiting_target(namespace);
    assert_ne!(BACKUP, GROUP_PRIMARY);

    owner
        .on_partition_state_transfer_target(&lagging_descriptor(
            namespace,
            BACKUP,
            GROUP_VIEW,
            DescriptorReply::TransientRefusal,
        ))
        .await;

    assert_ne!(scheduled_rearm_peer(&owner, namespace), BACKUP);
}

/// The sender was primary of a view older than the one this replica's log was
/// adopted in, so the group has provably moved past it.
#[compio::test]
async fn given_a_transient_refusal_from_the_primary_of_a_view_below_log_view_when_lagging_should_rotate_away()
 {
    const STALE_VIEW: u32 = 8;
    let namespace = IggyNamespace::new(0, 0, 0);
    let owner = lagging_replica_awaiting_target(namespace);
    let stale_primary = {
        let partitions = owner.plane.partitions();
        let consensus = partitions
            .get_by_ns(&namespace)
            .expect("the fixture registers the partition")
            .consensus();
        assert!(STALE_VIEW < consensus.log_view());
        consensus.primary_index(STALE_VIEW)
    };

    owner
        .on_partition_state_transfer_target(&lagging_descriptor(
            namespace,
            stale_primary,
            STALE_VIEW,
            DescriptorReply::TransientRefusal,
        ))
        .await;

    assert_ne!(scheduled_rearm_peer(&owner, namespace), stale_primary);
}

/// Five replicas, so the primary this replica's inflated view names (3), the
/// group's primary (1) and the failed backup (2) are all distinct. A rotation
/// steered by the inflated view asks replica 3, which can only refuse.
#[compio::test]
async fn given_a_hard_refusal_from_a_backup_when_this_replica_ratcheted_its_view_alone_should_rotate_to_the_group_primary()
 {
    const GROUP_VIEW_OF_FIVE: u32 = 21;
    const FAILED_BACKUP: u8 = 2;
    let namespace = IggyNamespace::new(0, 0, 0);
    let owner = lagging_replica_in_cluster(namespace, 5);
    let group_primary = {
        let partitions = owner.plane.partitions();
        let consensus = partitions
            .get_by_ns(&namespace)
            .expect("the fixture registers the partition")
            .consensus();
        let group_primary = consensus.primary_index(GROUP_VIEW_OF_FIVE);
        let inflated_primary = consensus.primary_index(LAGGING_VIEW);
        assert_eq!(
            HashSet::from([0, group_primary, inflated_primary, FAILED_BACKUP]).len(),
            4
        );
        group_primary
    };
    owner
        .on_commit(&primary_commit(
            namespace,
            group_primary,
            GROUP_VIEW_OF_FIVE,
            GROUP_COMMIT,
        ))
        .await;
    owner
        .on_partition_state_transfer_target(&lagging_descriptor(
            namespace,
            group_primary,
            GROUP_VIEW_OF_FIVE,
            DescriptorReply::TransientRefusal,
        ))
        .await;
    assert_eq!(scheduled_rearm_peer(&owner, namespace), group_primary);
    {
        let partitions = owner.plane.partitions();
        let partition = partitions
            .get_mut_by_ns(&namespace)
            .expect("the partition stays registered");
        partition.transfer_rearm = None;
        arm_lagging_transfer(partition, FAILED_BACKUP, partitions.transfer_slot());
    }

    owner
        .on_partition_state_transfer_target(&lagging_descriptor(
            namespace,
            FAILED_BACKUP,
            GROUP_VIEW_OF_FIVE,
            DescriptorReply::HardRefusal,
        ))
        .await;

    assert_eq!(
        scheduled_rearm_peer(&owner, namespace),
        group_primary,
        "the rotation must follow the primary the group was last heard from"
    );
}

/// A second lagging replica whose view climbed alone to a view it is primary
/// of refuses transiently, stamping that view. Taken as the primary, it would
/// pin every later re-arm to itself.
#[compio::test]
async fn given_a_lagging_peer_refusing_at_its_inflated_view_when_the_group_primary_was_heard_should_rearm_to_the_group_primary()
 {
    const GROUP_VIEW_OF_FIVE: u32 = 21;
    const INFLATED_PEER: u8 = 4;
    const INFLATED_VIEW: u32 = 59;
    const FAILED_BACKUP: u8 = 2;
    let namespace = IggyNamespace::new(0, 0, 0);
    let owner = lagging_replica_in_cluster(namespace, 5);
    let group_primary = {
        let partitions = owner.plane.partitions();
        let consensus = partitions
            .get_by_ns(&namespace)
            .expect("the fixture registers the partition")
            .consensus();
        assert_eq!(consensus.primary_index(INFLATED_VIEW), INFLATED_PEER);
        consensus.primary_index(GROUP_VIEW_OF_FIVE)
    };
    owner
        .on_commit(&primary_commit(
            namespace,
            group_primary,
            GROUP_VIEW_OF_FIVE,
            GROUP_COMMIT,
        ))
        .await;
    rearm_lagging_transfer_to(&owner, namespace, INFLATED_PEER);

    owner
        .on_partition_state_transfer_target(&lagging_descriptor(
            namespace,
            INFLATED_PEER,
            INFLATED_VIEW,
            DescriptorReply::TransientRefusal,
        ))
        .await;
    assert_eq!(scheduled_rearm_peer(&owner, namespace), group_primary);

    rearm_lagging_transfer_to(&owner, namespace, group_primary);
    owner
        .on_partition_state_transfer_target(&lagging_descriptor(
            namespace,
            group_primary,
            GROUP_VIEW_OF_FIVE,
            DescriptorReply::TransientRefusal,
        ))
        .await;
    assert_eq!(scheduled_rearm_peer(&owner, namespace), group_primary);

    rearm_lagging_transfer_to(&owner, namespace, FAILED_BACKUP);
    owner
        .on_partition_state_transfer_target(&lagging_descriptor(
            namespace,
            FAILED_BACKUP,
            GROUP_VIEW_OF_FIVE,
            DescriptorReply::HardRefusal,
        ))
        .await;
    assert_eq!(scheduled_rearm_peer(&owner, namespace), group_primary);
    assert_eq!(
        owner
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .expect("the partition stays registered")
            .consensus()
            .primary_hint(),
        Some(group_primary)
    );
}

/// The primary this replica heard from goes silent. Kept as the hint, it
/// would draw every rotation back to itself, so the ring walk would only ever
/// reach the next replica and never the new primary beyond it.
#[compio::test]
async fn given_the_heard_primary_failing_when_rotating_should_walk_the_ring_to_the_new_primary() {
    const DEAD_PRIMARY_VIEW: u32 = 21;
    const NEW_PRIMARY_VIEW: u32 = 23;
    let namespace = IggyNamespace::new(0, 0, 0);
    let owner = lagging_replica_in_cluster(namespace, 5);
    let (dead_primary, new_primary) = {
        let partitions = owner.plane.partitions();
        let consensus = partitions
            .get_by_ns(&namespace)
            .expect("the fixture registers the partition")
            .consensus();
        (
            consensus.primary_index(DEAD_PRIMARY_VIEW),
            consensus.primary_index(NEW_PRIMARY_VIEW),
        )
    };
    assert_eq!((dead_primary, new_primary), (1, 3));
    owner
        .on_commit(&primary_commit(
            namespace,
            dead_primary,
            DEAD_PRIMARY_VIEW,
            GROUP_COMMIT,
        ))
        .await;

    let mut tried = Vec::new();
    let mut peer = dead_primary;
    for _ in 0..2 {
        rearm_lagging_transfer_to(&owner, namespace, peer);
        {
            let partitions = owner.plane.partitions();
            let partition = partitions
                .get_mut_by_ns(&namespace)
                .expect("the partition stays registered");
            owner
                .abandon_or_rearm_partition_transfer(partition, peer)
                .await;
        }
        peer = scheduled_rearm_peer(&owner, namespace);
        tried.push(peer);
    }

    assert_eq!(tried, vec![2, new_primary]);
}
