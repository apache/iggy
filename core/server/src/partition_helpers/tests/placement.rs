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
use crate::partition_reconciler::incoming_copy;
use metadata::stm::cluster::{MovePhase, MoveRecord, StoredConfiguration};
use partitions::handover::{CONFIRM_GROUP, CUT_GROUP, GroupCut};
use partitions::state_machine::{Applied, MachineCommand, PartitionStateMachine};
use std::collections::BTreeMap;

/// Nodes of the cluster the move fixtures run in: room for a disjoint target.
const MOVE_NODES: u8 = 6;
const INCOMING: u8 = 3;

#[test]
fn given_a_static_group_without_a_move_when_resolving_should_keep_the_derived_voters() {
    let placement = GroupPlacement::from(ReplicaSet::all(REPLICAS));

    assert_eq!(
        resolve(&placement, 1, StorageIncarnation::default()),
        Ok(ResolvedGroup::voter(&placement.committed, None))
    );
    assert_eq!(
        resolve(&placement, 3, StorageIncarnation::default()),
        Err(ConfigurationMismatch::LocalNodeMissing { node: 3 })
    );
}

#[test]
fn given_a_staging_move_when_resolving_should_keep_sources_voting_and_stage_the_incoming_node() {
    let placement = moving(MovePhase::Staging);

    assert_eq!(
        resolve(&placement, 0, incarnation(0)),
        Ok(ResolvedGroup::voter(&placement.committed, None))
    );
    assert!(placement.stages(3));
    assert!(!placement.stages(0));
    let learner = resolve(&placement, 3, incarnation(3)).expect("learner");
    assert_eq!(learner.configuration, placement.committed);
    assert_eq!(learner.view_floor, None);
    assert_eq!(
        learner.learners.as_ref().map(LearnerSet::learners),
        Some(
            &[consensus::Learner {
                node: 3,
                incarnation: incarnation(3),
            }][..]
        )
    );
    assert!(
        resolve(&placement, 3, incarnation(9)).is_err(),
        "an incoming node on another disk is refused"
    );
}

#[test]
fn given_a_committed_cut_when_resolving_should_start_retained_voters_at_the_target_view() {
    let placement = moving(cut_committed());
    let target = placement.transition.expect("transition").0.target;

    for node in [0, 1] {
        assert!(!placement.stages(node));
        assert_eq!(
            resolve(&placement, node, incarnation(node)),
            Ok(ResolvedGroup::voter(&target, Some(TARGET_VIEW)))
        );
    }
    assert_eq!(
        resolve(&placement, 2, incarnation(2)),
        Ok(ResolvedGroup::voter(&placement.committed, None)),
        "a source-only copy keeps the sealed source until its release"
    );
}

#[compio::test]
async fn given_an_interrupted_singleton_move_when_reloading_should_stage_until_the_cut_is_present()
{
    let namespace = IggyNamespace::new(1, 1, 0);
    let metadata = Partition {
        created_op: 7,
        ..Partition::new(0, namespace.inner(), IggyTimestamp::now(), 7, 0)
    };
    for (initialized, tiered_storage, reopened) in [
        (false, false, None),
        (true, false, None),
        (true, true, None),
        (true, true, Some((true, false))),
        (true, true, Some((false, false))),
        (true, true, Some((true, true))),
    ] {
        for cut_committed in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let config = solo_config(&root);
            let partitions = solo_partitions(&config);
            let directory = config.get_partition_path(1, 1, 0);
            std::fs::create_dir_all(&directory).unwrap();
            record_created_revision(&directory, metadata.created_revision)
                .await
                .unwrap();
            if initialized {
                record_partition_initialization(&config, namespace, metadata.created_revision)
                    .await
                    .unwrap();
            }
            if let Some((pending, nonempty)) = reopened {
                mark_history_pending(&config, namespace, metadata.created_revision, pending)
                    .await
                    .unwrap();
                let wal = Path::new(&directory).join("prepares-7");
                let mut journal = journal::PartitionPrepareJournal::open(
                    &wal,
                    namespace.inner(),
                    metadata.created_revision,
                )
                .await
                .unwrap();
                if nonempty {
                    journal
                        .append(send_prepare(&config, 1, 0, 0).into_frozen())
                        .await
                        .unwrap();
                }
            }
            let (loaded, _) = load_partition_or_fence(
                PartitionLoad {
                    config: &config,
                    dates: StorageDates {
                        revision: Some(9),
                        birth: Some(9),
                        incarnation: Some(incarnation(REPLICA)),
                        ..StorageDates::default()
                    },
                    namespace,
                    partition_stats: Arc::new(PartitionStats::default()),
                    release_floor: None,
                    partition_metadata: &metadata,
                    peer_prefix: None,
                    topic_runtime: TopicRuntimeOptions {
                        tiered_storage,
                        ..TopicRuntimeOptions::default()
                    }
                    .into(),
                    cluster_id: CLUSTER,
                    self_replica_id: REPLICA,
                },
                singleton_move(cut_committed),
                Rc::new(IggyMessageBus::new(0)),
                &partitions,
                None,
            )
            .await
            .unwrap();
            assert!(!partitions.is_tombstoned(&namespace));
            let learner = loaded.expect("staging learner");
            assert!(learner.consensus().is_learner());
            if reopened.is_some_and(|(pending, nonempty)| !pending || nonempty) {
                assert!(learner.requires_state_transfer());
                continue;
            }
            assert_eq!(
                learner.consensus().state_transfer_stage(),
                consensus::StateTransferStage::AwaitingTarget
            );
            assert!(!learner.consensus().holds_history_record());
            assert!(!learner.consensus().history_gone());
            assert!(!learner.consensus().recovery_election_allowed());
            assert!(
                history_record_pending(&config, namespace, metadata.created_revision)
                    .await
                    .unwrap()
            );
        }
    }
}

#[compio::test]
async fn given_a_singleton_target_after_cut_when_rebuilding_without_history_should_stage() {
    let namespace = IggyNamespace::new(1, 1, 0);
    for initialized in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        if initialized {
            record_partition_initialization(&config, namespace, 7)
                .await
                .unwrap();
        }
        let result = build_partition_fresh(
            &config,
            StorageDates {
                incarnation: Some(incarnation(REPLICA)),
                ..StorageDates::default()
            },
            &solo_partitions_config(&config),
            FreshPartition {
                namespace,
                stats: Arc::new(PartitionStats::default()),
                created_revision: 7,
                created_op: 7,
                created_at_us: 0,
                runtime_options: TopicRuntimeOptions::default().into(),
                cluster_id: CLUSTER,
                self_replica_id: REPLICA,
            },
            singleton_move(true),
            0,
            Rc::new(IggyMessageBus::new(0)),
        )
        .await;
        let learner = result.expect("incoming singleton");
        assert!(learner.consensus().is_learner());
        assert!(!learner.consensus().recovery_election_allowed());
    }
}

#[compio::test]
async fn given_a_singleton_cut_when_the_wal_matches_should_restore_the_target_as_a_voter() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let namespace = IggyNamespace::new(1, 1, 0);
    let wal = root.path().join("prepares-7");
    let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 7)
        .await
        .unwrap();
    let prepare = send_prepare(&config, 1, 0, 0);
    let checksum = prepare.header().checksum;
    journal.append(prepare.into_frozen()).await.unwrap();
    drop(journal);
    let (persistence, _) = PartitionPersistence::open(&wal, namespace.inner(), 7)
        .await
        .unwrap();
    for (recorded, learner) in [(checksum, false), (checksum ^ 1, true)] {
        let mut placement = singleton_move(true);
        placement.staged_cut = Some(StagedCut {
            operation: 8,
            op: 1,
            checksum: recorded,
        });
        let resolved = resolve(&placement, REPLICA, incarnation(REPLICA)).unwrap();
        let restored = placement.recover_group(resolved, &persistence);
        assert_eq!(restored.learners.is_some(), learner);
        assert_eq!(restored.view_floor, (!learner).then_some(TARGET_VIEW));
    }
}

#[test]
fn given_a_checkpoint_past_the_cut_when_restoring_should_require_the_same_confirmed_move() {
    let placement = singleton_move(true);
    let expected = placement.staged_cut.unwrap();
    let target = placement.transition.unwrap().0.target;
    let cut = GroupCut {
        authorized_op: expected.operation,
        source_epoch: ConfigurationEpoch::STATIC,
        target,
        designated: 0,
    };
    let mut machine = Handover::default();
    assert_eq!(
        machine.apply(
            expected.op,
            MachineCommand {
                kind: CUT_GROUP,
                payload: &cut.encode()
            }
        ),
        Applied::Changed
    );
    assert!(!expected.confirmed_by(&machine, &target));
    assert_eq!(
        machine.apply(
            expected.op + 1,
            MachineCommand {
                kind: CONFIRM_GROUP,
                payload: &cut.confirm().encode()
            }
        ),
        Applied::Changed
    );
    let mut bytes = Vec::new();
    machine.snapshot_into(&mut bytes);
    let mut restored = Handover::default();
    restored.restore(&bytes).unwrap();
    assert!(expected.confirmed_by(&restored, &target));
    assert!(
        !StagedCut {
            operation: expected.operation + 1,
            ..expected
        }
        .confirmed_by(&restored, &target)
    );
    assert!(
        !StagedCut {
            op: expected.op + 1,
            ..expected
        }
        .confirmed_by(&restored, &target)
    );
    assert!(!expected.confirmed_by(&restored, &placement.committed));
}

const TARGET_VIEW: u32 = 7;

fn singleton_move(cut_committed: bool) -> GroupPlacement {
    let target = GroupConfiguration::new(
        ConfigurationEpoch::from(1),
        ReplicaSet::new(&[REPLICA]).unwrap(),
        &[incarnation(REPLICA)],
    )
    .unwrap();
    GroupPlacement {
        committed: GroupConfiguration::derived(ReplicaSet::all(1)),
        staged_cut: cut_committed.then_some(StagedCut {
            operation: 8,
            op: 9,
            checksum: 5,
        }),
        committed_view: None,
        transition: Some((
            AuthorizedTransition {
                target,
                cut_committed,
            },
            cut_committed.then_some(TARGET_VIEW),
        )),
    }
}

fn moving(phase: MovePhase) -> GroupPlacement {
    GroupPlacement::committed(
        &moving_partition(),
        Some(&move_record([0, 1, INCOMING], phase)),
        MOVE_NODES,
    )
    .expect("placement")
}

fn resolve(
    placement: &GroupPlacement,
    node: u8,
    storage: StorageIncarnation,
) -> Result<ResolvedGroup, ConfigurationMismatch> {
    placement.resolve(IggyNamespace::new(1, 1, 0), 5, node, storage, None)
}

fn incarnation(node: u8) -> StorageIncarnation {
    StorageIncarnation::from(u128::from(node) + 100)
}

#[test]
fn given_a_move_in_any_phase_when_a_node_mounts_an_incoming_copy_should_resolve_its_role() {
    let metadata = moving_partition();
    for target in [[0, 1, INCOMING], [INCOMING, 4, 5]] {
        for phase in [
            MovePhase::Staging,
            MovePhase::Cancelling,
            cut_committed(),
            MovePhase::Confirmed {
                cut_op: 9,
                cut_checksum: 5,
                target_view: TARGET_VIEW,
                confirm_op: 10,
            },
            MovePhase::Completed,
            MovePhase::Abandoned,
        ] {
            let record = move_record(target, phase);
            let placement =
                GroupPlacement::committed(&metadata, Some(&record), MOVE_NODES).expect("placement");
            for node in (0..MOVE_NODES).filter(|node| incoming_copy(&record, *node)) {
                assert!(
                    resolve(&placement, node, incarnation(node)).is_ok(),
                    "{phase:?} to {target:?}: placement refuses the incoming copy of node {node}"
                );
            }
        }
    }
}

#[test]
fn given_a_committed_cut_when_an_incoming_copy_restarts_should_stage_only_if_every_voter_leaves() {
    let metadata = moving_partition();
    for target in [[INCOMING, 4, 5], [2, INCOMING, 4], [0, 1, INCOMING]] {
        let record = move_record(target, cut_committed());
        let placement =
            GroupPlacement::committed(&metadata, Some(&record), MOVE_NODES).expect("placement");
        let recorded = RecordedConfiguration {
            group: record.namespace,
            partition_incarnation: record.partition_incarnation,
            configuration: GroupConfiguration::try_from(&record.target).expect("target"),
        };
        for node in target.into_iter().filter(|node| *node >= INCOMING) {
            assert!(placement.stages(node), "node {node}");
            let resolved = resolve(&placement, node, incarnation(node)).expect("incoming copy");
            if target == [INCOMING, 4, 5] {
                assert_eq!(resolved.configuration, placement.committed);
                assert!(resolved.learners.is_some(), "node {node}");
            } else {
                assert_eq!(
                    resolved,
                    ResolvedGroup::voter(&recorded.configuration, Some(TARGET_VIEW)),
                    "the source of {target:?} may miss the votes of the nodes that stay"
                );
            }
            assert_eq!(
                placement.resolve(
                    IggyNamespace::from_raw(record.namespace),
                    record.partition_incarnation,
                    node,
                    incarnation(node),
                    Some(&recorded),
                ),
                Ok(ResolvedGroup::voter(
                    &recorded.configuration,
                    Some(TARGET_VIEW)
                )),
                "node {node} already voted in the target"
            );
        }
    }
}

async fn build_and_reload_incoming_copy(
    reload_phase: MovePhase,
) -> (
    IggyPartitions<Rc<IggyMessageBus>>,
    IggyNamespace,
    Option<IggyPartition<Rc<IggyMessageBus>>>,
) {
    let namespace = IggyNamespace::new(1, 1, 0);
    let metadata = moving_partition();
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let partitions = solo_partitions(&config);
    let dates = || StorageDates {
        revision: Some(9),
        birth: Some(9),
        incarnation: Some(incarnation(INCOMING)),
        ..StorageDates::default()
    };
    let built = build_partition_fresh(
        &config,
        dates(),
        &solo_partitions_config(&config),
        FreshPartition {
            namespace,
            stats: Arc::new(PartitionStats::default()),
            created_revision: metadata.created_revision,
            created_op: metadata.created_op,
            created_at_us: 0,
            runtime_options: TopicRuntimeOptions::default().into(),
            cluster_id: CLUSTER,
            self_replica_id: INCOMING,
        },
        moving(MovePhase::Staging),
        0,
        Rc::new(IggyMessageBus::new(0)),
    )
    .await
    .expect("incoming learner");
    assert!(built.consensus().is_learner());
    assert!(!built.consensus().history_gone());
    drop(built);

    let (loaded, _) = load_partition_or_fence(
        PartitionLoad {
            config: &config,
            dates: dates(),
            namespace,
            partition_stats: Arc::new(PartitionStats::default()),
            release_floor: None,
            partition_metadata: &metadata,
            peer_prefix: None,
            topic_runtime: TopicRuntimeOptions::default().into(),
            cluster_id: CLUSTER,
            self_replica_id: INCOMING,
        },
        moving(reload_phase),
        Rc::new(IggyMessageBus::new(0)),
        &partitions,
        None,
    )
    .await
    .unwrap();
    (partitions, namespace, loaded)
}

#[compio::test]
async fn given_a_cancelling_move_when_its_incoming_copy_reloads_should_keep_staging_it() {
    let (partitions, namespace, loaded) =
        build_and_reload_incoming_copy(MovePhase::Cancelling).await;
    assert!(
        !partitions.is_tombstoned(&namespace),
        "the cut can still win the race, so the copy must survive the cancel"
    );
    assert!(loaded.expect("reloaded copy").consensus().is_learner());
}

#[compio::test]
async fn given_an_unbuilt_incoming_copy_when_reloading_under_partial_cut_committed_should_not_mark_history_gone()
 {
    let (_partitions, _namespace, loaded) = build_and_reload_incoming_copy(cut_committed()).await;
    let reloaded = loaded.expect("reloaded incoming copy");
    let consensus = reloaded.consensus();
    assert!(!consensus.is_learner());
    assert_eq!(consensus.configuration_epoch(), 1);
    assert!(!consensus.holds_history_record());
    assert!(
        !consensus.history_gone(),
        "an unbuilt incoming copy reloading under CutCommitted must not be marked Gone"
    );
}

#[compio::test]
async fn given_refused_staged_singleton_copy_when_reloading_should_rebuild_only_before_entering_target()
 {
    let namespace = IggyNamespace::new(1, 1, 0);
    let metadata = Partition {
        created_op: 7,
        ..Partition::new(0, namespace.inner(), IggyTimestamp::now(), 7, 0)
    };
    for (cut_committed, enter_target) in [(false, false), (true, false), (true, true)] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let partitions = solo_partitions(&config);
        let directory = config.get_partition_path(1, 1, 0);
        std::fs::create_dir_all(&directory).unwrap();
        record_created_revision(&directory, metadata.created_revision)
            .await
            .unwrap();
        record_partition_initialization(&config, namespace, metadata.created_revision)
            .await
            .unwrap();
        // Plant a missing-segment hole over populated messages so recovery refuses the chain.
        let pcfg = partitions.config();
        let seg0 = pcfg.get_messages_path(1, 1, 0, 0);
        let idx0 = pcfg.get_index_path(1, 1, 0, 0);
        let seg5 = pcfg.get_messages_path(1, 1, 0, 5);
        let idx5 = pcfg.get_index_path(1, 1, 0, 5);
        let batch0 = send_prepare(&config, 1, 0, 0);
        let batch5 = send_prepare(&config, 2, 0, 5);
        std::fs::write(&seg0, &batch0.as_slice()[size_of::<PrepareHeader>()..]).unwrap();
        std::fs::write(&idx0, [0u8; 24]).unwrap();
        std::fs::write(&seg5, &batch5.as_slice()[size_of::<PrepareHeader>()..]).unwrap();
        std::fs::write(&idx5, [0u8; 24]).unwrap();

        let placement = singleton_move(cut_committed);
        if enter_target {
            let (superblock, _) =
                journal::superblock::PingPongSuperblock::open_with_latest(Path::new(&directory))
                    .await
                    .unwrap();
            let target = placement.transition.expect("move transition").0.target;
            let state = consensus::VsrState {
                replica_count: target.members().len(),
                configuration: Some(Box::new(consensus::RecordedConfiguration {
                    group: namespace.inner(),
                    partition_incarnation: metadata.created_revision,
                    configuration: target,
                })),
                ..recorded_state(TARGET_VIEW, TARGET_VIEW)
            };
            superblock.write(&state.to_bytes()).await.unwrap();
        }

        let (loaded, _) = load_partition_or_fence(
            PartitionLoad {
                config: &config,
                dates: StorageDates {
                    revision: Some(9),
                    birth: Some(9),
                    incarnation: Some(incarnation(REPLICA)),
                    ..StorageDates::default()
                },
                namespace,
                partition_stats: Arc::new(PartitionStats::default()),
                partition_metadata: &metadata,
                release_floor: None,
                peer_prefix: None,
                topic_runtime: TopicRuntimeOptions::default().into(),
                cluster_id: CLUSTER,
                self_replica_id: REPLICA,
            },
            placement,
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        )
        .await
        .unwrap();

        if enter_target {
            assert!(
                partitions.is_tombstoned(&namespace) && loaded.is_none(),
                "a copy whose superblock already entered the target configuration must stay refused"
            );
        } else {
            assert!(
                !partitions.is_tombstoned(&namespace),
                "cut_committed={cut_committed}: staged singleton copy must rebuild instead of tombstoning"
            );
            let learner = loaded.expect("rebuilt staging learner");
            assert!(learner.consensus().is_learner());
            assert!(learner.requires_state_transfer());
        }
    }
}

#[compio::test]
async fn given_unreadable_superblock_for_staged_singleton_when_reloading_should_return_io_error_without_tombstoning()
 {
    let namespace = IggyNamespace::new(1, 1, 0);
    let metadata = Partition {
        created_op: 7,
        ..Partition::new(0, namespace.inner(), IggyTimestamp::now(), 7, 0)
    };
    for cut_committed in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let partitions = solo_partitions(&config);
        let directory = config.get_partition_path(1, 1, 0);
        let superblock_dir = Path::new(&directory).join("superblock.a");
        std::fs::create_dir_all(&superblock_dir).unwrap();
        std::fs::write(superblock_dir.join("entry"), b"x").unwrap();
        record_created_revision(&directory, metadata.created_revision)
            .await
            .unwrap();
        record_partition_initialization(&config, namespace, metadata.created_revision)
            .await
            .unwrap();

        let result = load_partition_or_fence(
            PartitionLoad {
                config: &config,
                dates: StorageDates {
                    revision: Some(9),
                    birth: Some(9),
                    incarnation: Some(incarnation(REPLICA)),
                    ..StorageDates::default()
                },
                namespace,
                partition_stats: Arc::new(PartitionStats::default()),
                partition_metadata: &metadata,
                release_floor: None,
                peer_prefix: None,
                topic_runtime: TopicRuntimeOptions::default().into(),
                cluster_id: CLUSTER,
                self_replica_id: REPLICA,
            },
            singleton_move(cut_committed),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        )
        .await;

        assert!(
            matches!(result, Err(ServerError::PartitionSuperblockIo { .. })),
            "cut_committed={cut_committed}: expected PartitionSuperblockIo, got {result:?}"
        );
        assert!(
            !partitions.is_tombstoned(&namespace),
            "cut_committed={cut_committed}: unreadable superblock on a staged singleton must not tombstone"
        );
    }
}

#[compio::test]
async fn given_leftover_removing_dir_next_to_live_copy_when_loading_should_sweep_and_load() {
    let root = tempfile::tempdir().unwrap();
    let removing = Box::pin(load_next_to_removing_dir(&root, |_| {})).await;
    assert!(
        !removing.exists(),
        "loading the live copy should sweep the leftover .removing directory"
    );
}

#[compio::test]
async fn given_unremovable_removing_dir_next_to_live_copy_when_loading_should_keep_it_and_load() {
    const NO_REMOVALS: u32 = 0o500;
    let root = tempfile::tempdir().unwrap();
    // Root ignores the mode, so nothing would fail the sweep.
    let probe = root.path().join("probe");
    std::fs::create_dir(&probe).unwrap();
    std::fs::write(probe.join("file"), b"probe").unwrap();
    std::fs::set_permissions(&probe, Permissions::from_mode(NO_REMOVALS)).unwrap();
    let blocked = std::fs::remove_file(probe.join("file")).is_err();
    std::fs::set_permissions(&probe, Permissions::from_mode(0o700)).unwrap();
    if !blocked {
        return;
    }

    let removing = Box::pin(load_next_to_removing_dir(&root, |removing| {
        std::fs::set_permissions(removing, Permissions::from_mode(NO_REMOVALS)).unwrap();
    }))
    .await;
    let kept = removing.join("stale.log").exists();
    std::fs::set_permissions(&removing, Permissions::from_mode(0o700)).unwrap();
    assert!(kept, "the sweep must fail for the load to continue past it");
}

/// Load a live copy next to a leftover `.removing` directory that `prepare`
/// saw last. Returns the path of that directory.
async fn load_next_to_removing_dir(
    root: &tempfile::TempDir,
    prepare: impl FnOnce(&Path),
) -> PathBuf {
    let config = solo_config(root);
    let namespace = IggyNamespace::new(1, 1, 0);
    let metadata = Partition {
        created_op: 7,
        ..Partition::new(0, namespace.inner(), IggyTimestamp::now(), 7, 0)
    };
    let dates = StorageDates {
        revision: Some(5),
        birth: Some(5),
        incarnation: Some(incarnation(0)),
        ..StorageDates::default()
    };
    let placement = GroupPlacement::from(ReplicaSet::all(1));

    // Build a real live copy on disk first.
    let built = build_partition_fresh(
        &config,
        dates,
        &solo_partitions_config(&config),
        FreshPartition {
            namespace,
            stats: Arc::new(PartitionStats::default()),
            created_revision: metadata.created_revision,
            created_op: metadata.created_op,
            created_at_us: 0,
            runtime_options: TopicRuntimeOptions::default().into(),
            cluster_id: CLUSTER,
            self_replica_id: 0,
        },
        placement,
        0,
        Rc::new(IggyMessageBus::new(0)),
    )
    .await
    .expect("initial partition build");
    drop(built);

    // Plant a leftover `.removing` sibling next to the live copy and reload.
    let directory = config.get_partition_path(1, 1, 0);
    let removing = PathBuf::from(format!("{directory}.removing"));
    std::fs::create_dir_all(&removing).unwrap();
    std::fs::write(removing.join("stale.log"), b"leftover").unwrap();
    prepare(&removing);

    let reloaded_partitions = solo_partitions(&config);
    let (loaded, _) = load_partition_or_fence(
        PartitionLoad {
            config: &config,
            dates,
            namespace,
            partition_stats: Arc::new(PartitionStats::default()),
            partition_metadata: &metadata,
            release_floor: None,
            peer_prefix: None,
            topic_runtime: TopicRuntimeOptions::default().into(),
            cluster_id: CLUSTER,
            self_replica_id: 0,
        },
        placement,
        Rc::new(IggyMessageBus::new(0)),
        &reloaded_partitions,
        None,
    )
    .await
    .expect("live partition copy must load cleanly alongside a leftover .removing directory");

    assert!(loaded.is_some());
    assert!(!reloaded_partitions.is_tombstoned(&namespace));
    removing
}

/// Partition 1/1/0 committed on nodes 0, 1 and 2 at epoch 0.
fn moving_partition() -> Partition {
    Partition {
        created_op: 7,
        members: Some(ReplicaSet::new(&[0, 1, 2]).expect("source")),
        ..Partition::new(
            0,
            IggyNamespace::new(1, 1, 0).inner(),
            IggyTimestamp::now(),
            7,
            0,
        )
    }
}

fn cut_committed() -> MovePhase {
    MovePhase::CutCommitted {
        cut_op: 9,
        cut_checksum: 5,
        cut_view: 1,
        target_view: TARGET_VIEW,
    }
}

/// A move of [`moving_partition`] to `target`, with the disks of
/// [`incarnation`].
fn move_record(target: [u8; 3], phase: MovePhase) -> MoveRecord {
    MoveRecord {
        operation_id: 8,
        request_id: 1,
        namespace: IggyNamespace::new(1, 1, 0).inner(),
        partition_incarnation: 7,
        source: StoredConfiguration {
            epoch: 0,
            members: vec![0, 1, 2],
            incarnations: Vec::new(),
        },
        target: StoredConfiguration {
            epoch: 1,
            members: target.to_vec(),
            incarnations: target.iter().copied().map(incarnation).collect(),
        },
        primary_node: target[0],
        phase,
        acked_nodes: 0,
        released_nodes: 0,
        store_checks: BTreeMap::new(),
        waived_nodes: 0,
        abandonment: None,
        retained_donors: BTreeMap::new(),
        superseded_by: None,
        created_at_us: 0,
        updated_op: 0,
        staged_nodes: 0,
    }
}
