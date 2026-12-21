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
async fn given_fresh_partition_dir_when_superblock_opened_should_yield_no_state() {
    let root = tempfile::tempdir().expect("tempdir");
    // A not-yet-materialized directory must open as fresh, not error: the
    // helper creates it, since a follower can reach load before its first
    // segment write.
    let (_store, recovered) = open_partition_superblock(&partition_dir(&root), test_identity(), 0)
        .await
        .expect("open a fresh partition superblock");
    assert!(
        recovered.is_none(),
        "an empty superblock is a fresh group, never an error"
    );
}

#[compio::test]
async fn given_recorded_view_when_superblock_reopened_should_recover_state() {
    for (view, log_view, created_view) in [(3, 2, 2), (2, 0, 2), (0, 0, 0)] {
        let root = tempfile::tempdir().expect("tempdir");
        let dir = partition_dir(&root);
        let (store, recovered) = open_partition_superblock(&dir, test_identity(), created_view)
            .await
            .expect("first open");
        assert!(recovered.is_none());
        let state = recorded_state(view, log_view);
        store
            .write(&state.to_bytes())
            .await
            .expect("record the advanced view");
        drop(store);

        let (_store, recovered) = open_partition_superblock(&dir, test_identity(), created_view)
            .await
            .expect("reopen after a restart");
        assert_eq!(
            recovered,
            Some(state),
            "a restarted partition must recover exactly its recorded state"
        );
    }
}

#[compio::test]
async fn given_a_configured_record_when_a_crash_hits_each_publish_boundary_should_resolve_one_generation_or_refuse()
 {
    let namespace = IggyNamespace::new(1, 1, 0);
    let incarnations: Vec<_> = (0..3)
        .map(|node| StorageIncarnation::from(100 + node))
        .collect();
    let static_record = recorded_state(1, 1);
    let configured = VsrState {
        configuration: Some(Box::new(RecordedConfiguration {
            group: namespace.inner(),
            partition_incarnation: 0,
            configuration: GroupConfiguration::new(
                ConfigurationEpoch::from(1),
                ReplicaSet::all(REPLICAS),
                &incarnations,
            )
            .expect("configuration"),
        })),
        ..recorded_state(2, 2)
    };
    let root = tempfile::tempdir().expect("tempdir");
    let dir = partition_dir(&root);
    let (store, _) = open_partition_superblock(&dir, test_identity(), 0)
        .await
        .expect("first open");
    store
        .write(&static_record.to_bytes())
        .await
        .expect("static record");
    drop(store);

    // Before the rename only a temporary file holds the configured record.
    std::fs::write(
        Path::new(&dir).join("superblock.b.tmp"),
        &configured.to_bytes()[..40],
    )
    .expect("torn temporary file");
    let (store, recovered) = open_partition_superblock(&dir, test_identity(), 0)
        .await
        .expect("reopen after a crash before the rename");
    assert_eq!(recovered.as_ref(), Some(&static_record));
    assert!(!Path::new(&dir).join("superblock.b.tmp").exists());

    // After the rename the configured record is the one generation, and
    // the static assignment refuses to vote under it.
    store
        .write(&configured.to_bytes())
        .await
        .expect("configured record");
    drop(store);
    let (_, recovered) = open_partition_superblock(&dir, test_identity(), 0)
        .await
        .expect("reopen after the rename");
    assert_eq!(recovered.as_ref(), Some(&configured));
    assert!(matches!(
        validate_recorded_group(
            &dir,
            recovered.as_ref(),
            namespace,
            0,
            REPLICA,
            None,
            &GroupPlacement::from(ReplicaSet::all(REPLICAS)),
        ),
        Err(ServerError::PartitionSuperblockIdentityMismatch {
            field: IdentityField::ConfigurationEpoch,
            ..
        })
    ));

    // A newest slot that no longer verifies never falls back to the older one.
    let newest = Path::new(&dir).join("superblock.b");
    let mut bytes = std::fs::read(&newest).expect("newest slot");
    let last = bytes.len() - 1;
    bytes[last] ^= 1;
    std::fs::write(&newest, bytes).expect("corrupt the newest slot");
    assert!(matches!(
        open_partition_superblock(&dir, test_identity(), 0).await,
        Err(ServerError::PartitionSuperblockUnverifiable { .. })
    ));
}

#[compio::test]
async fn given_foreign_cluster_record_when_superblock_opened_should_refuse_boot() {
    let root = tempfile::tempdir().expect("tempdir");
    let dir = partition_dir(&root);
    let (store, _) = open_partition_superblock(&dir, test_identity(), 0)
        .await
        .expect("first open");
    let foreign = VsrState {
        cluster: CLUSTER + 1,
        ..recorded_state(1, 1)
    };
    store
        .write(&foreign.to_bytes())
        .await
        .expect("record a foreign identity");
    drop(store);

    let refused = open_partition_superblock(&dir, test_identity(), 0).await;

    match refused {
        Err(ServerError::PartitionSuperblockIdentityMismatch { field, .. }) => {
            assert_eq!(field, IdentityField::Cluster);
        }
        Err(other) => panic!("expected an identity mismatch, got {other}"),
        Ok(_) => panic!("a copied or misplaced partition directory must refuse boot"),
    }
}
