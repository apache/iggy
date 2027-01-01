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

/// A transition report carrying `body`, stamped with `commit`.
fn make_report_prepare(op: u64, commit: u64, body: &[u8]) -> Message<PrepareHeader> {
    let total_size = HEADER_SIZE + body.len();
    let mut buffer = Owned::<4096>::zeroed(total_size);
    buffer.as_mut_slice()[HEADER_SIZE..].copy_from_slice(body);
    let checksum_body = u128::from(iggy_common::calculate_checksum(
        &buffer.as_slice()[HEADER_SIZE..],
    ));
    let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
        &mut buffer.as_mut_slice()[..HEADER_SIZE],
    );
    header.size = u32::try_from(total_size).expect("size");
    header.command = Command::Prepare;
    header.op = op;
    header.commit = commit;
    header.operation = Operation::ReportClusterTransition;
    header.retry_capacity = u32::try_from(consensus::CLIENTS_TABLE_MAX).expect("capacity");
    header.checksum_body = checksum_body;
    Message::try_from(buffer).expect("prepare")
}

#[compio::test]
async fn given_a_bootstrap_record_when_recovering_should_vote_in_its_configuration_whatever_the_roster()
 {
    let source = configuration(1, &[0, 7, 31]);
    let target = configuration(2, &[0, 7]);
    let bootstrap = MetadataBootstrap {
        cluster: CLUSTERED.cluster,
        node: 7,
        operation_id: 20,
        source,
        target,
        primary: 7,
        phase: consensus::BootstrapPhase::Confirmed {
            cut_op: 30,
            target_view: 5,
            confirm_op: 31,
        },
        directory_revision: 20,
        endpoints: Vec::new(),
    };
    let recorded = |configuration: GroupConfiguration, replica_count: u8| VsrState {
        replica_id: 7,
        replica_count,
        configuration: Some(Box::new(RecordedConfiguration {
            group: METADATA_GROUP,
            partition_incarnation: 0,
            configuration,
        })),
        ..vsr_state_with_checkpoint(0, 0)
    };
    let identity = |storage: u128| {
        MetadataRecoveryIdentity::Bootstrapped(Box::new(BootstrappedIdentity {
            // A stale roster of three static nodes counts nothing here.
            identity: ReplicaIdentity {
                replica_id: 7,
                replica_count: 2,
                ..CLUSTERED
            },
            storage: StorageIncarnation::from(storage),
            bootstrap: bootstrap.clone(),
        }))
    };
    let cases = [
        (
            recorded(target, 2),
            107,
            Some(MetadataRestore::Voter {
                configuration: target,
                entry_view: None,
            }),
        ),
        (
            recorded(source, 3),
            107,
            Some(MetadataRestore::Voter {
                configuration: target,
                entry_view: Some(5),
            }),
        ),
        (recorded(target, 2), 999, None),
    ];

    for (state, storage, expected) in cases {
        let dir = tempdir().unwrap();
        let metadata_dir = dir.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).unwrap();
        {
            let superblock = PingPongSuperblock::open(&metadata_dir).await.unwrap();
            superblock.write(&state.to_bytes()).await.unwrap();
        }

        let result = recover::<TestStm>(
            dir.path(),
            identity(storage),
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            |_| {},
            ChangeLogCapacities::default(),
        )
        .await;
        match (result, expected) {
            (Ok(recovered), Some(expected)) => assert_eq!(recovered.restore, expected),
            (Err(RecoveryError::SuperblockIdentityMismatch { field, .. }), None) => {
                assert_eq!(field, IdentityField::StorageIncarnation);
            }
            (Err(other), _) => panic!("unexpected refusal {other}"),
            (Ok(recovered), None) => {
                panic!("a stale disk restored as {:?}", recovered.restore)
            }
        }
    }
}

fn configuration(epoch: u64, nodes: &[u8]) -> GroupConfiguration {
    let incarnations: Vec<_> = nodes
        .iter()
        .map(|node| StorageIncarnation::from(u128::from(*node) + 100))
        .collect();
    GroupConfiguration::new(
        ConfigurationEpoch::from(epoch),
        ReplicaSet::new(nodes).expect("members"),
        &incarnations,
    )
    .expect("configuration")
}

/// Node 0 of the source 0, 1, 2 at epoch 1, entering the target 0, 1 at
/// epoch 2 after the cut at op 2, with a superblock that names the source.
fn cut_bootstrap() -> (MetadataBootstrap, VsrState) {
    let source = configuration(1, &[0, 1, 2]);
    let bootstrap = MetadataBootstrap {
        cluster: CLUSTERED.cluster,
        node: 0,
        operation_id: 20,
        source,
        target: configuration(2, &[0, 1]),
        primary: 0,
        phase: consensus::BootstrapPhase::Cut {
            cut_op: 2,
            cut_view: 4,
            target_view: 5,
        },
        directory_revision: 20,
        endpoints: Vec::new(),
    };
    let state = VsrState {
        configuration: Some(Box::new(RecordedConfiguration {
            group: METADATA_GROUP,
            partition_incarnation: 0,
            configuration: source,
        })),
        ..vsr_state_with_checkpoint(0, 0)
    };
    (bootstrap, state)
}

#[compio::test]
async fn given_a_wal_past_the_cut_when_recovering_an_entering_node_should_replay_only_its_verified_configuration()
 {
    for (snapshot_op, cut_view, entered) in
        [(0, 4, true), (3, 4, true), (0, 4, false), (0, 3, false)]
    {
        let (bootstrap, state) = cut_bootstrap();
        let dir = tempdir().expect("directory");
        let metadata_dir = dir.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).expect("metadata directory");
        {
            let superblock = PingPongSuperblock::open(&metadata_dir)
                .await
                .expect("superblock");
            superblock
                .write(&state.to_bytes())
                .await
                .expect("superblock write");
            if snapshot_op > 0 {
                protected_snapshot(snapshot_op)
                    .persist(&metadata_dir.join("snapshot.bin"))
                    .await
                    .expect("snapshot");
            }
            let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), snapshot_op)
                .await
                .expect("journal");
            if snapshot_op == 0 {
                let cut = ReportClusterTransitionRequest::MetadataCut {
                    operation_id: 20,
                    source_epoch: 1,
                    target_digest: bootstrap.target_digest(),
                    cut_view,
                }
                .to_bytes();
                journal.append(make_prepare(1, 32)).await.expect("op 1");
                journal
                    .append(make_report_prepare(2, 1, &cut))
                    .await
                    .expect("cut");
                let mut next = make_prepare_with_commit(3, 1, 32);
                if entered {
                    bytemuck::checked::from_bytes_mut::<PrepareHeader>(
                        &mut next.as_mut_slice()[..HEADER_SIZE],
                    )
                    .configuration_epoch = 2;
                }
                journal.append(next).await.expect("op 3");
            }
            let mut last = make_prepare_with_commit(4, if entered { 3 } else { 1 }, 32);
            if entered {
                // Only the target prepares past the cut, so a source entry
                // there is dead and the boot drops it.
                bytemuck::checked::from_bytes_mut::<PrepareHeader>(
                    &mut last.as_mut_slice()[..HEADER_SIZE],
                )
                .configuration_epoch = 2;
            }
            journal.append(last).await.expect("op 4");
            journal.storage_ref().fsync().await.expect("fsync");
        }
        let result = recover::<TestStm>(
            dir.path(),
            MetadataRecoveryIdentity::Bootstrapped(Box::new(BootstrappedIdentity {
                identity: CLUSTERED,
                storage: StorageIncarnation::from(100),
                bootstrap: bootstrap.clone(),
            })),
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            |_| {},
            ChangeLogCapacities::default(),
        )
        .await;
        if cut_view == 3 {
            assert!(matches!(
                result,
                Err(RecoveryError::MetadataTerminalMismatch { .. })
            ));
        } else {
            let recovered = result.expect("valid cut");
            assert_eq!(
                recovered.restore,
                MetadataRestore::Voter {
                    configuration: bootstrap.target,
                    entry_view: (!entered).then_some(5)
                }
            );
            assert_eq!(
                recovered.last_journaled_op,
                Some(if entered { 4 } else { 2 })
            );
            if !entered {
                assert_eq!(recovered.last_applied_op, Some(2));
            }
        }
    }
}

/// The source changed its view past the view of the target before this node
/// entered. Its log then has to claim the view of the target, or it outranks
/// the logs of the other target voters in a view change.
#[compio::test]
async fn given_a_target_entry_under_a_source_record_when_recovering_should_finish_the_entry_at_the_target_view()
 {
    const CUT_OP: u64 = 2;
    const TARGET_VIEW: u32 = 5;
    const SOURCE_VIEW: u32 = 7;
    for later_view_entry in [false, true] {
        let (bootstrap, state) = cut_bootstrap();
        let target = bootstrap.target;
        let dir = tempdir().expect("directory");
        let metadata_dir = dir.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).expect("metadata directory");
        let mut cut_checksum = 0;
        {
            let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
                .await
                .expect("journal");
            let cut = ReportClusterTransitionRequest::MetadataCut {
                operation_id: 20,
                source_epoch: 1,
                target_digest: bootstrap.target_digest(),
                cut_view: 4,
            }
            .to_bytes();
            let mut prepares = vec![
                make_prepare(1, 32),
                make_report_prepare(CUT_OP, 1, &cut),
                make_prepare_with_commit(3, CUT_OP, 32),
            ];
            if later_view_entry {
                prepares.push(make_prepare_with_commit(4, CUT_OP, 32));
            }
            for mut prepare in prepares {
                let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
                    &mut prepare.as_mut_slice()[..HEADER_SIZE],
                );
                (header.view, header.configuration_epoch) = match header.op {
                    // Resent in the last view of the source.
                    ..CUT_OP => (SOURCE_VIEW, 1),
                    CUT_OP => (4, 1),
                    3 => (TARGET_VIEW, 2),
                    _ => (TARGET_VIEW + 1, 2),
                };
                if header.op == CUT_OP {
                    cut_checksum = header.checksum;
                }
                journal.append(prepare).await.expect("append");
            }
            journal.storage_ref().fsync().await.expect("fsync");
            let superblock = PingPongSuperblock::open(&metadata_dir)
                .await
                .expect("superblock");
            let source_record = VsrState {
                view: SOURCE_VIEW,
                log_view: SOURCE_VIEW,
                commit_max: CUT_OP,
                ..state
            }
            .with_history_certificate(Some(HistoryCertificate::new(
                SOURCE_VIEW,
                CUT_OP,
                cut_checksum,
            )));
            superblock
                .write(&source_record.to_bytes())
                .await
                .expect("superblock write");
        }
        let identity = MetadataRecoveryIdentity::Bootstrapped(Box::new(BootstrappedIdentity {
            identity: CLUSTERED,
            storage: StorageIncarnation::from(100),
            bootstrap,
        }));
        let entered = MetadataRestore::Voter {
            configuration: target,
            entry_view: None,
        };

        let inspection = inspect_recovery::<TestStm>(
            dir.path(),
            identity.clone(),
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            ChangeLogCapacities::default(),
        )
        .await
        .expect("inspection");
        assert_eq!(inspection.restore, entered);
        let recovered = recover::<TestStm>(
            dir.path(),
            identity,
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            |_| {},
            ChangeLogCapacities::default(),
        )
        .await
        .expect("recovery");

        assert_eq!(recovered.restore, entered);
        assert_eq!(
            recovered.history,
            HistoryRecovery::Certified {
                view: TARGET_VIEW,
                truncate_from: later_view_entry.then_some(4),
            }
        );
        assert_eq!(recovered.last_journaled_op, Some(3));
        let durable = decode_superblock(recovered.superblock.read_latest().await, &metadata_dir)
            .expect("readable superblock")
            .expect("record");
        assert_eq!((durable.view, durable.log_view), (TARGET_VIEW, TARGET_VIEW));
        assert_eq!(
            durable
                .configuration
                .as_ref()
                .map(|recorded| recorded.configuration),
            Some(target)
        );
        assert_eq!(recovered.recovered_state, Some(durable));
    }
}

/// A checkpoint of the target past the cut proves the entry of a node whose
/// WAL still holds a source entry above it. The boot that finishes the entry
/// cuts that entry, and so does the next boot when the first one stopped
/// between the record of the entry and the cut.
#[compio::test]
async fn given_a_source_entry_past_a_target_checkpoint_when_recovering_should_cut_it_on_every_boot()
{
    const CHECKPOINT_OP: u64 = 3;
    const DEAD_OP: u64 = 4;
    for interrupted in [false, true] {
        let (bootstrap, state) = cut_bootstrap();
        let dir = tempdir().expect("directory");
        let metadata_dir = dir.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).expect("metadata directory");
        {
            protected_snapshot(CHECKPOINT_OP)
                .persist(&metadata_dir.join("snapshot.bin"))
                .await
                .expect("snapshot");
            let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), CHECKPOINT_OP)
                .await
                .expect("journal");
            let mut dead = make_prepare_with_commit(DEAD_OP, CHECKPOINT_OP, 32);
            bytemuck::checked::from_bytes_mut::<PrepareHeader>(
                &mut dead.as_mut_slice()[..HEADER_SIZE],
            )
            .configuration_epoch = 1;
            journal.append(dead).await.expect("source entry");
            journal.storage_ref().fsync().await.expect("fsync");
            let record = if interrupted {
                let (_, checksum) = load_snapshot(&metadata_dir).expect("snapshot");
                bootstrap
                    .interrupted_entry(
                        Some(&state),
                        (CHECKPOINT_OP, checksum),
                        &journal.iter_headers_from(CHECKPOINT_OP),
                    )
                    .expect("the checkpoint proves the entry")
            } else {
                state
            };
            PingPongSuperblock::open(&metadata_dir)
                .await
                .expect("superblock")
                .write(&record.to_bytes())
                .await
                .expect("superblock write");
        }
        let identity = MetadataRecoveryIdentity::Bootstrapped(Box::new(BootstrappedIdentity {
            identity: CLUSTERED,
            storage: StorageIncarnation::from(100),
            bootstrap,
        }));

        let inspection = inspect_recovery::<TestStm>(
            dir.path(),
            identity.clone(),
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            ChangeLogCapacities::default(),
        )
        .await
        .expect("inspection");
        assert_eq!(
            inspection.truncate_from,
            Some(DEAD_OP),
            "interrupted {interrupted}"
        );
        let recovered = recover::<TestStm>(
            dir.path(),
            identity,
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            |_| {},
            ChangeLogCapacities::default(),
        )
        .await
        .expect("recovery");

        assert_eq!(
            recovered.last_journaled_op, None,
            "interrupted {interrupted}"
        );
        assert!(
            recovered
                .recovered_state
                .as_ref()
                .is_some_and(|recorded| recorded.storage_recovering),
            "interrupted {interrupted}"
        );
    }
}

#[test]
fn given_a_learner_that_the_cut_does_not_name_when_its_disk_is_past_the_cut_should_follow_the_target()
 {
    let (bootstrap, _) = cut_bootstrap();
    let learner = Learner {
        node: 4,
        incarnation: StorageIncarnation::from(104),
    };
    let bootstrapped = BootstrappedIdentity {
        identity: ReplicaIdentity {
            replica_id: 4,
            replica_count: 1,
            ..CLUSTERED
        },
        storage: learner.incarnation,
        bootstrap: MetadataBootstrap {
            node: 4,
            ..bootstrap.clone()
        },
    };
    assert!(!bootstrapped.is_solo(), "a learner is no sole voter");
    assert!(
        BootstrappedIdentity {
            identity: ReplicaIdentity {
                replica_count: 1,
                ..CLUSTERED
            },
            ..bootstrapped.clone()
        }
        .is_solo()
    );

    let identity = MetadataRecoveryIdentity::Bootstrapped(Box::new(bootstrapped));
    for (snapshot_op, wal_epoch, followed) in [
        (2, None, bootstrap.source),
        (3, None, bootstrap.target),
        (2, Some(bootstrap.source.epoch()), bootstrap.source),
        (2, Some(bootstrap.target.epoch()), bootstrap.target),
    ] {
        let header = wal_epoch.map(|epoch| PrepareHeader {
            op: snapshot_op + 1,
            configuration_epoch: u64::from(epoch),
            ..PrepareHeader::default()
        });
        let mut restore = MetadataRestore::Learner {
            source: bootstrap.source,
            learner,
            target_epoch: bootstrap.target.epoch(),
        };
        restore_learner(&mut restore, &identity, snapshot_op, header.as_slice());
        assert_eq!(
            restore,
            MetadataRestore::Learner {
                source: followed,
                learner,
                target_epoch: bootstrap.target.epoch(),
            },
            "snapshot at op {snapshot_op}, WAL epoch {wal_epoch:?}"
        );
    }
}

#[test]
fn given_an_admitted_learner_when_restoring_should_check_the_group_without_granting_a_vote() {
    let identity = ReplicaIdentity {
        replica_id: 3,
        ..CLUSTERED
    };
    let mut state = VsrState {
        replica_id: 3,
        ..vsr_state_with_checkpoint(0, 0)
    };
    let dir = Path::new("metadata");
    assert!(verify_configuration(&state, identity, true, dir).is_ok());
    assert!(matches!(
        verify_configuration(&state, identity, false, dir),
        Err(RecoveryError::SuperblockIdentityMismatch {
            field: IdentityField::ReplicaId,
            ..
        })
    ));
    state.configuration = Some(Box::new(RecordedConfiguration {
        group: 7,
        partition_incarnation: 0,
        configuration: GroupConfiguration::derived(ReplicaSet::all(3)),
    }));
    assert!(matches!(
        verify_configuration(&state, identity, true, dir),
        Err(RecoveryError::SuperblockIdentityMismatch {
            field: IdentityField::ConfigurationGroup,
            ..
        })
    ));
}

#[compio::test]
async fn given_a_bootstrap_record_when_inspecting_should_resolve_the_role_and_prefix_that_recovery_resolves()
 {
    let (entering, state) = cut_bootstrap();
    let target = entering.target;
    let retiring = MetadataBootstrap {
        node: 2,
        ..entering.clone()
    };
    for (bootstrap, entered, expected) in [
        (
            entering.clone(),
            true,
            MetadataRestore::Voter {
                configuration: target,
                entry_view: None,
            },
        ),
        (
            entering,
            false,
            MetadataRestore::Voter {
                configuration: target,
                entry_view: Some(5),
            },
        ),
        (retiring, false, MetadataRestore::Retiring),
    ] {
        let node = bootstrap.node;
        let dir = tempdir().expect("directory");
        let metadata_dir = dir.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).expect("metadata directory");
        {
            let superblock = PingPongSuperblock::open(&metadata_dir)
                .await
                .expect("superblock");
            let state = VsrState {
                replica_id: node,
                commit_max: 4,
                ..state.clone()
            };
            superblock
                .write(&state.to_bytes())
                .await
                .expect("superblock write");
            let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
                .await
                .expect("journal");
            let cut = ReportClusterTransitionRequest::MetadataCut {
                operation_id: 20,
                source_epoch: 1,
                target_digest: bootstrap.target_digest(),
                cut_view: 4,
            }
            .to_bytes();
            journal.append(make_prepare(1, 32)).await.expect("op 1");
            journal
                .append(make_report_prepare(2, 1, &cut))
                .await
                .expect("cut");
            let mut next = make_prepare_with_commit(3, 1, 32);
            if entered {
                bytemuck::checked::from_bytes_mut::<PrepareHeader>(
                    &mut next.as_mut_slice()[..HEADER_SIZE],
                )
                .configuration_epoch = 2;
            }
            journal.append(next).await.expect("op 3");
            journal
                .append(make_prepare_with_commit(4, if entered { 3 } else { 1 }, 32))
                .await
                .expect("op 4");
            journal.storage_ref().fsync().await.expect("fsync");
        }
        let identity = MetadataRecoveryIdentity::Bootstrapped(Box::new(BootstrappedIdentity {
            identity: ReplicaIdentity {
                replica_id: node,
                ..CLUSTERED
            },
            storage: StorageIncarnation::from(100 + u128::from(node)),
            bootstrap,
        }));

        let inspection = inspect_recovery::<TestStm>(
            dir.path(),
            identity.clone(),
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            ChangeLogCapacities::default(),
        )
        .await
        .expect("inspection");
        let recovered = recover::<TestStm>(
            dir.path(),
            identity,
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            |_| {},
            ChangeLogCapacities::default(),
        )
        .await
        .expect("recovery");
        assert_eq!(inspection.restore, expected, "node {node}");
        assert_eq!(recovered.restore, expected, "node {node}");
        assert_eq!(inspection.last_journaled_op, recovered.last_journaled_op);
        assert_eq!(
            Some(inspection.applied_op),
            recovered.last_applied_op,
            "node {node}"
        );
    }
}
