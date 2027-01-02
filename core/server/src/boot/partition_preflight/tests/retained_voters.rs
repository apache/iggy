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

/// The first view of the target group of [`retained_voter`].
const TARGET_VIEW: u32 = 2;
/// A view that the source group of [`retained_voter`] reached after the
/// cut, above [`TARGET_VIEW`].
const SOURCE_VIEW: u32 = 4;
/// The nodes of the cluster of [`retained_voter`].
const NODES: u8 = 4;
/// Rounds a booted copy gets to certify its WAL and write its superblock.
const PERSIST_ATTEMPTS: usize = 1_000;

/// A retained voter of a move writes the first view of the target group
/// into its WAL before its superblock, which still holds the higher view
/// of the source group after a crash between the two writes.
#[compio::test]
async fn given_a_retained_voter_that_crashed_entering_the_target_when_its_superblock_holds_the_source_view_should_accept_the_wal()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, copy, dates) = retained_voter(root.path()).await;
    let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
    let preflight = Preflight {
        config: &config,
        topology: &topology,
        dates,
        store: None,
    };
    let path = preflight.partition_directory(copy.namespace);
    let source = source_superblock(topology.cluster_id);
    crash_entering_target(&path, &copy, &source, TARGET_VIEW).await;
    let mut machines = builtin_state_machines().unwrap();
    match preflight.inspect_copy(&copy, &mut machines).await {
        Ok(Verdict::Intact(_) | Verdict::Repairable(..)) => {}
        Ok(Verdict::AwaitingHistory(reason)) | Err(reason) => {
            panic!("the WAL of the target group was refused: {reason}")
        }
        Ok(_) => panic!("the copy was not judged on its WAL"),
    }

    // A superblock of the target group orders its views against the WAL.
    let movement = copy.movement.as_ref().unwrap();
    let target = VsrState {
        configuration: Some(Box::new(RecordedConfiguration {
            group: copy.namespace.inner(),
            partition_incarnation: copy.metadata.created_revision,
            configuration: GroupConfiguration::try_from(&movement.target).unwrap(),
        })),
        ..source
    };
    PingPongSuperblock::open(&path)
        .await
        .unwrap()
        .write(&target.to_bytes())
        .await
        .unwrap();
    assert!(matches!(
        preflight.inspect_copy(&copy, &mut machines).await,
        Ok(Verdict::AwaitingHistory(
            RefusalReason::UncertifiedHistory {
                required: SOURCE_VIEW
            }
        ))
    ));
}

/// The superblock of a retained voter that crashed entering the target
/// also holds the view that it adopted in the source group. That view
/// lies above the target view, so a record of the target group that kept
/// it would not decode, and the next boot would refuse the copy that the
/// preflight accepted.
#[compio::test]
async fn given_a_retained_voter_that_crashed_entering_the_target_when_booting_twice_should_load_the_copy_the_preflight_accepts()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, copy, dates) = retained_voter(root.path()).await;
    let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
    let preflight = Preflight {
        config: &config,
        topology: &topology,
        dates,
        store: None,
    };
    let namespace = copy.namespace;
    let path = preflight.partition_directory(namespace);
    let source = VsrState {
        adopted_view: Some(AdoptedView {
            view: SOURCE_VIEW,
            group: namespace.inner(),
            partition_incarnation: copy.metadata.created_revision,
            op_head: 0,
            commit_max: 0,
            headers: Vec::new(),
        }),
        ..source_superblock(topology.cluster_id)
    };
    crash_entering_target(&path, &copy, &source, TARGET_VIEW).await;
    mark_initialized(&preflight, &copy).await;
    let mut machines = builtin_state_machines().unwrap();
    for boot in 1..=2 {
        let loaded = boot_retained_voter(&preflight, &copy, &mut machines, boot).await;
        assert_eq!(loaded.consensus().adopted_view_head(), None, "boot {boot}");
        assert!(loaded.persist_superblock_if_needed().await, "boot {boot}");
    }
    let identity = ReplicaIdentity {
        cluster: topology.cluster_id,
        replica_id: 0,
        replica_count: 3,
    };
    let (_, recorded) = open_partition_superblock(&path.to_string_lossy(), identity, 0)
        .await
        .unwrap();
    let recorded = recorded.unwrap();
    assert_eq!(recorded.adopted_view, None);
    assert_eq!(
        (recorded.view, recorded.log_view),
        (TARGET_VIEW, TARGET_VIEW)
    );
    assert_eq!(
        recorded
            .configuration
            .map(|record| record.configuration.epoch()),
        Some(ConfigurationEpoch::from(1))
    );
}

/// A retained voter that crashed entering the target before its WAL
/// certified the target view keeps the certificate of a source view above
/// it. Restored there, the copy would ignore the primary of the target
/// view and rank the source log above the target's in a view change.
#[compio::test]
async fn given_a_retained_voter_whose_wal_certifies_a_source_view_above_the_target_when_booting_should_restore_the_target_view()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, copy, dates) = retained_voter(root.path()).await;
    let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
    let preflight = Preflight {
        config: &config,
        topology: &topology,
        dates,
        store: None,
    };
    let path = preflight.partition_directory(copy.namespace);
    let source = source_superblock(topology.cluster_id);
    crash_entering_target(&path, &copy, &source, SOURCE_VIEW).await;
    mark_initialized(&preflight, &copy).await;
    boot_twice_at(&preflight, &copy, (TARGET_VIEW, TARGET_VIEW)).await;
    assert_eq!(certified_view(&path, &copy).await, Some(TARGET_VIEW));
}

/// A retained voter that adopted a log of the source group and crashed
/// entering the target before its WAL held all of that log. Its WAL may
/// end below the cut, so a log view claimed for it could rank it above
/// every complete log of the target in a view change.
#[compio::test]
async fn given_a_retained_voter_whose_wal_ends_below_the_log_it_adopted_in_the_source_when_booting_should_claim_no_log_view()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, copy, dates) = retained_voter(root.path()).await;
    let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
    let preflight = Preflight {
        config: &config,
        topology: &topology,
        dates,
        store: None,
    };
    let path = preflight.partition_directory(copy.namespace);
    let source = adopted_beyond_the_wal(&copy, topology.cluster_id);
    crash_entering_target(&path, &copy, &source, SOURCE_VIEW).await;
    mark_initialized(&preflight, &copy).await;
    boot_twice_at(&preflight, &copy, (TARGET_VIEW, 0)).await;
    assert_eq!(certified_view(&path, &copy).await, Some(0));
}

/// As above, after a crash between the WAL that certified no log view
/// and the superblock of the target. The WAL certifies a view below the
/// creation view, which boot accepts, since it claims no log view for
/// the copy whatever its WAL certifies.
#[compio::test]
async fn given_a_retained_voter_whose_wal_certifies_no_view_below_the_log_it_adopted_when_checking_should_accept_the_wal()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, mut copy, dates) = retained_voter(root.path()).await;
    copy.metadata.created_view = 1;
    let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
    let preflight = Preflight {
        config: &config,
        topology: &topology,
        dates,
        store: None,
    };
    let path = preflight.partition_directory(copy.namespace);
    let source = adopted_beyond_the_wal(&copy, topology.cluster_id);
    crash_entering_target(&path, &copy, &source, 0).await;
    mark_initialized(&preflight, &copy).await;
    boot_twice_at(&preflight, &copy, (TARGET_VIEW, 0)).await;
}

/// A retained voter without a superblock whose WAL certifies a view of
/// the source group above the target view. No record orders that view
/// against the target, so it must not restore it.
#[compio::test]
async fn given_a_retained_voter_without_a_superblock_whose_wal_certifies_a_source_view_when_booting_should_restore_the_target_view()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, copy, dates) = retained_voter(root.path()).await;
    let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
    let preflight = Preflight {
        config: &config,
        topology: &topology,
        dates,
        store: None,
    };
    let path = preflight.partition_directory(copy.namespace);
    fs::create_dir_all(&path).unwrap();
    certify_wal(&path, &copy, SOURCE_VIEW).await;
    mark_initialized(&preflight, &copy).await;
    boot_twice_at(&preflight, &copy, (TARGET_VIEW, TARGET_VIEW)).await;
}

/// A retained voter that recorded the target view while the log of that
/// view was unproven, so its WAL still certifies a view of the source
/// group above it. No prepare of the target reaches that view.
#[compio::test]
async fn given_a_target_record_below_a_source_view_of_the_wal_when_booting_should_restore_the_recorded_view()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, copy, dates) = retained_voter(root.path()).await;
    let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
    let preflight = Preflight {
        config: &config,
        topology: &topology,
        dates,
        store: None,
    };
    let path = preflight.partition_directory(copy.namespace);
    let movement = copy.movement.as_ref().unwrap();
    let target = VsrState {
        view: TARGET_VIEW,
        log_view: TARGET_VIEW,
        configuration: Some(Box::new(RecordedConfiguration {
            group: copy.namespace.inner(),
            partition_incarnation: copy.metadata.created_revision,
            configuration: GroupConfiguration::try_from(&movement.target).unwrap(),
        })),
        ..source_superblock(topology.cluster_id)
    };
    crash_entering_target(&path, &copy, &target, SOURCE_VIEW).await;
    mark_initialized(&preflight, &copy).await;
    boot_twice_at(&preflight, &copy, (TARGET_VIEW, TARGET_VIEW)).await;
}

/// Boot `copy` of node 0 of [`retained_voter`] twice, as
/// [`boot_retained_voter`] does, and expect each boot to restore
/// `(view, log_view)` and to persist its superblock.
async fn boot_twice_at(preflight: &Preflight<'_>, copy: &OwnedCopy, views: (u32, u32)) {
    let mut machines = builtin_state_machines().unwrap();
    for boot in 1..=2 {
        let loaded = boot_retained_voter(preflight, copy, &mut machines, boot).await;
        let consensus = loaded.consensus();
        assert_eq!(
            (consensus.view(), consensus.log_view()),
            views,
            "boot {boot}"
        );
        let mut persisted = false;
        for _ in 0..PERSIST_ATTEMPTS {
            persisted = loaded.persist_superblock_if_needed().await;
            if persisted {
                break;
            }
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(persisted, "boot {boot}");
    }
}

/// The view that the WAL of `copy` in `path` certifies.
async fn certified_view(path: &Path, copy: &OwnedCopy) -> Option<u32> {
    let (wal, _) = PartitionPersistence::open(
        &path.join(format!("prepares-{}", copy.metadata.created_revision)),
        copy.namespace.inner(),
        copy.metadata.created_revision,
    )
    .await
    .unwrap();
    wal.certified_log_view()
}

/// The superblock of node 0 of [`retained_voter`] at [`SOURCE_VIEW`],
/// which adopted a log of the source group whose head op 1 lies above
/// the WAL that [`crash_entering_target`] leaves.
fn adopted_beyond_the_wal(copy: &OwnedCopy, cluster: u128) -> VsrState {
    VsrState {
        adopted_view: Some(AdoptedView {
            view: SOURCE_VIEW,
            group: copy.namespace.inner(),
            partition_incarnation: copy.metadata.created_revision,
            op_head: 1,
            commit_max: 0,
            headers: Vec::new(),
        }),
        ..source_superblock(cluster)
    }
}

/// Node 0 of a cluster of [`NODES`], the copy of 1/1/0 that it keeps as a
/// voter when the partition moves from nodes 0, 1 and 2 to nodes 0, 1 and
/// 3, and the storage dates of its disk. The cut of the move committed the
/// target group to start at [`TARGET_VIEW`].
async fn retained_voter(root: &Path) -> (ServerConfig, OwnedCopy, StorageDates) {
    let mut config: ServerConfig = toml::from_str(include_str!("../../../../config.toml")).unwrap();
    config.cluster.enabled = true;
    config.path = root.display().to_string();
    for replica_id in 2..NODES {
        let mut node = config.cluster.nodes[1].clone();
        node.replica_id = replica_id;
        config.cluster.nodes.push(node);
    }
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut metadata = Partition::new(0, namespace.inner(), IggyTimestamp::from(1), 4, 0);
    metadata.members = Some(ReplicaSet::new(&[0, 1, 2]).unwrap());
    let target = StoredConfiguration {
        epoch: 1,
        members: vec![0, 1, 3],
        incarnations: [1u128, 2, 4].map(StorageIncarnation::from).to_vec(),
    };
    let mut dates = StorageDates::read(&config.get_system_path()).await.unwrap();
    dates.incarnation = Some(target.incarnations[0]);
    let movement = MoveRecord {
        operation_id: 8,
        request_id: 1,
        namespace: namespace.inner(),
        partition_incarnation: metadata.created_revision,
        source: StoredConfiguration {
            epoch: 0,
            members: vec![0, 1, 2],
            incarnations: Vec::new(),
        },
        target,
        primary_node: 0,
        phase: MovePhase::CutCommitted {
            cut_op: 0,
            cut_checksum: 0,
            cut_view: 0,
            target_view: TARGET_VIEW,
        },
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
    };
    let copy = OwnedCopy {
        namespace,
        metadata,
        runtime: TopicRuntimeOptions::default().into(),
        linked: false,
        peer_prefix: None,
        movement: Some(movement),
        release_floor: None,
    };
    (config, copy, dates)
}

/// The superblock of node 0 of [`retained_voter`] at [`SOURCE_VIEW`] of
/// the source group, which as a static group records no configuration.
const fn source_superblock(cluster: u128) -> VsrState {
    VsrState {
        cluster,
        replica_id: 0,
        replica_count: 3,
        view: SOURCE_VIEW,
        log_view: SOURCE_VIEW,
        commit_max: 0,
        checkpoint_op: 0,
        checkpoint_checksum: 0,
        offset_frontier: 0,
        offset_reserved: 0,
        adopted_view: None,
        storage_recovering: false,
        configuration: None,
    }
}

/// Leave in `path` what a crash leaves of `copy` in node 0 of
/// [`retained_voter`] while it entered the target: its superblock still
/// holds `source`, and its WAL certifies `wal_view`, [`TARGET_VIEW`] once
/// it certified the target and a view of the source before.
async fn crash_entering_target(path: &Path, copy: &OwnedCopy, source: &VsrState, wal_view: u32) {
    fs::create_dir_all(path).unwrap();
    PingPongSuperblock::open(path)
        .await
        .unwrap()
        .write(&source.to_bytes())
        .await
        .unwrap();
    certify_wal(path, copy, wal_view).await;
}

/// Leave an empty WAL of `copy` in `path` that certifies `view`.
async fn certify_wal(path: &Path, copy: &OwnedCopy, view: u32) {
    let created_revision = copy.metadata.created_revision;
    PartitionPrepareJournal::open(
        &path.join(format!("prepares-{created_revision}")),
        copy.namespace.inner(),
        created_revision,
    )
    .await
    .unwrap()
    .certify_log_view(view, 0, 0)
    .await
    .unwrap();
}

/// Record `copy` as initialized, outside its directory and in it, as the
/// boot that built it did.
async fn mark_initialized(preflight: &Preflight<'_>, copy: &OwnedCopy) {
    let created_revision = copy.metadata.created_revision;
    let initialized =
        partition_initialization_path(&preflight.config.get_system_path(), copy.namespace);
    let path = preflight.partition_directory(copy.namespace);
    for directory in [initialized, path.to_string_lossy().into_owned()] {
        fs::create_dir_all(&directory).unwrap();
        write_revision_record(&directory, CREATED_REVISION_FILE, created_revision)
            .await
            .unwrap();
    }
}

/// Check `copy` of node 0 of [`retained_voter`] as the storage preflight
/// does, then load it as `boot` of the server does. Either refusing the
/// copy fails the test.
async fn boot_retained_voter(
    preflight: &Preflight<'_>,
    copy: &OwnedCopy,
    machines: &mut StateMachines,
    boot: u8,
) -> IggyPartition<Rc<IggyMessageBus>> {
    match preflight.inspect_copy(copy, machines).await {
        Ok(Verdict::Intact(_) | Verdict::Repairable(..)) => {}
        Ok(Verdict::AwaitingHistory(reason)) | Err(reason) => {
            panic!("boot {boot}: the preflight refused the copy: {reason}")
        }
        Ok(_) => panic!("boot {boot}: the copy was not judged on its files"),
    }
    let partitions = IggyPartitions::new(
        ShardId::new(0),
        preflight.partitions_config(&copy.runtime.topic),
    );
    let (loaded, _) = load_partition_or_fence(
        PartitionLoad {
            config: preflight.config,
            dates: preflight.dates,
            namespace: copy.namespace,
            partition_stats: Arc::default(),
            partition_metadata: &copy.metadata,
            release_floor: copy.release_floor,
            peer_prefix: copy.peer_prefix,
            topic_runtime: copy.runtime,
            cluster_id: preflight.topology.cluster_id,
            self_replica_id: 0,
        },
        GroupPlacement::committed(&copy.metadata, copy.movement.as_ref(), NODES).unwrap(),
        Rc::new(IggyMessageBus::new(0)),
        &partitions,
        None,
    )
    .await
    .unwrap_or_else(|error| panic!("boot {boot} refused the copy: {error}"));
    loaded.unwrap_or_else(|| panic!("boot {boot} fenced the copy"))
}
