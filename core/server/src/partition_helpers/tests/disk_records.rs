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

#[compio::test]
async fn given_a_local_wal_when_opening_should_distinguish_absent_unmarked_and_foreign_copies() {
    const REVISION: u64 = 4;
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let namespace = IggyNamespace::new(1, 1, 0);
    let directory = config.get_partition_path(1, 1, 0);
    let bus = IggyMessageBus::new(0);
    let boot = LocalPartitionBoot {
        peer_prefix: None,
        storage: &WalStorage::new(config.partition.disk_io),
        config: &solo_partitions_config(&config),
        limits: &config.partition,
        namespace,
        metadata: &Partition::new(0, namespace.inner(), IggyTimestamp::now(), REVISION, 0),
        release_floor: None,
        node: REPLICA,
        placement: ReplicaSet::all(REPLICAS).into(),
        first_initialization: false,
        runtime: TopicRuntimeOptions::default(),
    };
    assert!(boot.open_wal(&bus, None).await.unwrap().is_none());
    drop(build_incarnation(&config, REVISION, 0).await);
    let marker = Path::new(&directory).join(partitions::CREATED_REVISION_FILE);
    std::fs::remove_file(marker).unwrap();
    let (writer, _) = boot
        .open_wal(&bus, None)
        .await
        .unwrap()
        .unwrap()
        .persistence;
    assert!(writer.recovered_frontier());
    drop(writer);
    assert_eq!(
        partitions::read_created_revision(&directory).await.unwrap(),
        Some(REVISION)
    );

    record_created_revision(&directory, REVISION + 1)
        .await
        .unwrap();
    assert!(matches!(
        boot.open_wal(&bus, None).await,
        Err(ServerError::PartitionCreatedRevisionIo { .. })
    ));
    assert_eq!(
        partitions::read_created_revision(&directory).await.unwrap(),
        Some(REVISION + 1)
    );
}

#[compio::test]
async fn given_no_recorded_revision_when_loading_should_record_the_committed_one() {
    const CREATED_REVISION: u64 = 4;
    for directory_exists in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let directory = config.get_partition_path(1, 1, 0);
        if directory_exists {
            // What an older server leaves: the same files, no marker.
            drop(build_incarnation(&config, CREATED_REVISION, 0).await);
            std::fs::remove_file(Path::new(&directory).join(partitions::CREATED_REVISION_FILE))
                .unwrap();
        }
        let partitions = solo_partitions(&config);

        assert!(
            load_incarnation(&config, &partitions, CREATED_REVISION, 0)
                .await
                .is_some()
        );
        assert_eq!(
            partitions::read_created_revision(&directory).await.unwrap(),
            Some(CREATED_REVISION)
        );
    }
}

#[compio::test]
async fn given_unreadable_recorded_revision_when_loading_should_tombstone_in_place() {
    const CREATED_REVISION: u64 = 1;
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let directory = config.get_partition_path(1, 1, 0);
    drop(build_incarnation(&config, CREATED_REVISION, 0).await);
    let marker = Path::new(&directory).join(partitions::CREATED_REVISION_FILE);
    std::fs::write(&marker, [0u8; 3]).unwrap();
    let partitions = solo_partitions(&config);

    assert!(
        load_incarnation(&config, &partitions, CREATED_REVISION, 0)
            .await
            .is_none()
    );
    assert!(partitions.is_tombstoned(&IggyNamespace::new(1, 1, 0)));
    assert_eq!(std::fs::read(&marker).unwrap(), [0u8; 3]);
    assert!(Path::new(&solo_partitions_config(&config).get_messages_path(1, 1, 0, 0)).exists());
}

#[compio::test]
async fn given_a_flipped_bit_in_the_recorded_revision_when_loading_should_tombstone_in_place() {
    const CREATED_REVISION: u64 = 3;
    for checked in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let directory = config.get_partition_path(1, 1, 0);
        drop(build_incarnation(&config, CREATED_REVISION, 0).await);
        let marker = Path::new(&directory).join(partitions::CREATED_REVISION_FILE);
        let mut damaged = std::fs::read(&marker).unwrap();
        if !checked {
            damaged.truncate(size_of::<u64>());
        }
        // 3 now reads as 1, an incarnation older than the committed one.
        damaged[0] ^= 0b10;
        std::fs::write(&marker, &damaged).unwrap();
        let partitions = solo_partitions(&config);

        assert!(
            load_incarnation(&config, &partitions, CREATED_REVISION, 0)
                .await
                .is_none(),
            "checked={checked}"
        );
        assert!(partitions.is_tombstoned(&IggyNamespace::new(1, 1, 0)));
        assert_eq!(std::fs::read(&marker).unwrap(), damaged);
        assert!(Path::new(&solo_partitions_config(&config).get_messages_path(1, 1, 0, 0)).exists());
    }
}

#[compio::test]
async fn given_revision_records_without_a_checksum_when_the_partition_loads_should_add_it() {
    const CREATED_REVISION: u64 = 3;
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    drop(build_incarnation(&config, CREATED_REVISION, 0).await);
    let records = [
        config.get_partition_path(1, 1, 0),
        partition_initialization_path(&config.get_system_path(), IggyNamespace::new(1, 1, 0)),
    ]
    .map(|directory| Path::new(&directory).join(partitions::CREATED_REVISION_FILE));
    let read = || {
        records
            .each_ref()
            .map(|record| std::fs::read(record).unwrap())
    };
    let written_by_this_build = read();
    for record in &records {
        std::fs::write(record, CREATED_REVISION.to_le_bytes()).unwrap();
    }

    assert!(
        load_incarnation(&config, &solo_partitions(&config), CREATED_REVISION, 0)
            .await
            .is_some()
    );

    assert_eq!(read(), written_by_this_build);
}

#[compio::test]
async fn given_a_damaged_recovery_fence_when_loading_should_keep_the_partition_behind_it() {
    const CREATED_REVISION: u64 = 3;
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let directory = config.get_partition_path(1, 1, 0);
    drop(build_incarnation(&config, CREATED_REVISION, 0).await);
    partitions::state_transfer::mark_materialization_missing(&directory, CREATED_REVISION)
        .await
        .unwrap();
    let fence = Path::new(&directory).join("materialization.missing");
    let mut damaged = std::fs::read(&fence).unwrap();
    damaged[0] ^= 0b10;
    std::fs::write(&fence, damaged).unwrap();
    let partitions = solo_partitions(&config);

    let partition = load_incarnation(&config, &partitions, CREATED_REVISION, 0)
        .await
        .expect("the partition recovers from its peers");

    assert!(partition.requires_state_transfer());
}

#[compio::test]
async fn given_a_damaged_history_mark_when_loading_should_tombstone_in_place() {
    const CREATED_REVISION: u64 = 3;
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let namespace = IggyNamespace::new(1, 1, 0);
    drop(build_incarnation(&config, CREATED_REVISION, 0).await);
    let directory = partition_initialization_path(&config.get_system_path(), namespace);
    partitions::write_revision_record(&directory, HISTORY_PENDING_FILE, CREATED_REVISION)
        .await
        .unwrap();
    let mark = Path::new(&directory).join(HISTORY_PENDING_FILE);
    let mut damaged = std::fs::read(&mark).unwrap();
    // 3 now reads as 1, the mark of an older incarnation, which says nothing
    // about this copy.
    damaged[0] ^= 0b10;
    std::fs::write(&mark, &damaged).unwrap();
    let partitions = solo_partitions(&config);

    assert!(
        load_incarnation(&config, &partitions, CREATED_REVISION, 0)
            .await
            .is_none()
    );
    assert!(partitions.is_tombstoned(&namespace));
    assert_eq!(std::fs::read(&mark).unwrap(), damaged);
}

#[compio::test]
async fn given_a_failed_hierarchy_sync_when_loading_should_leave_the_directory_unmarked() {
    const CREATED_REVISION: u64 = 1;
    const NOT_LISTABLE: u32 = 0o300;
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let directory = config.get_partition_path(1, 1, 0);
    let parent = Path::new(&directory)
        .parent()
        .expect("a partition directory has a parent");
    std::fs::create_dir_all(parent).unwrap();
    let mode = std::fs::metadata(parent).unwrap().permissions().mode();
    std::fs::set_permissions(parent, Permissions::from_mode(NOT_LISTABLE)).unwrap();
    // Root opens the directory anyway, so nothing would fail its sync.
    let blocked = std::fs::read_dir(parent).is_err();
    let partitions = solo_partitions(&config);

    let failed = try_load_incarnation(&config, &partitions, CREATED_REVISION, 0).await;
    let marker = partitions::read_created_revision(&directory).await.unwrap();
    std::fs::set_permissions(parent, Permissions::from_mode(mode)).unwrap();
    if !blocked {
        return;
    }

    assert!(failed.is_err(), "the parent directory cannot be synced");
    assert_eq!(
        marker, None,
        "a marker must prove that the hierarchy sync finished"
    );
    assert!(
        load_incarnation(&config, &partitions, CREATED_REVISION, 0)
            .await
            .is_some(),
        "the retry repeats the sync"
    );
    assert_eq!(
        partitions::read_created_revision(&directory).await.unwrap(),
        Some(CREATED_REVISION)
    );
}
