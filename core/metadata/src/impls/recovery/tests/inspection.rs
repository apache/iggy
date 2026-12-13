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
use crate::stm::cluster::ClusterState;
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use std::collections::BTreeMap;

type ClusterStm = MuxStateMachine<iggy_common::variadic!(Users, Streams)>;

const DISK_0: u128 = 0x10;
const DISK_1: u128 = 0x11;
const DISK_2: u128 = 0x12;

#[compio::test]
async fn given_bindings_committed_only_in_the_wal_when_inspecting_should_apply_them_and_leave_the_unproven_suffix()
 {
    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();
    journal_bindings(
        &metadata_dir,
        0,
        &[(0, DISK_0, 0), (1, DISK_1, 1), (2, DISK_2, 2)],
    )
    .await;
    let before = every_file(dir.path());

    let inspection = inspect::<ClusterStm>(dir.path(), CLUSTERED).await.unwrap();
    assert_eq!(bindings(&inspection.mux_stm), [(0, DISK_0), (1, DISK_1)]);
    assert_eq!(inspection.applied_op, 2);
    assert_eq!(inspection.last_journaled_op, Some(3));
    assert_eq!(inspection.restore, MetadataRestore::Static);
    assert_eq!(every_file(dir.path()), before);

    // A superblock that claims op 3 committed does not prove its prepare.
    let superblock = PingPongSuperblock::open(&metadata_dir).await.unwrap();
    let mut state = vsr_state_with_checkpoint(0, 0);
    state.commit_max = 3;
    superblock.write(&state.to_bytes()).await.unwrap();
    let before = every_file(dir.path());
    let inspection = inspect::<ClusterStm>(dir.path(), CLUSTERED).await.unwrap();
    assert_eq!(bindings(&inspection.mux_stm), [(0, DISK_0), (1, DISK_1)]);
    assert_eq!(inspection.applied_op, 2);
    assert_eq!(every_file(dir.path()), before);

    state.commit_max = 4;
    superblock.write(&state.to_bytes()).await.unwrap();
    drop(superblock);
    let before = every_file(dir.path());
    assert!(matches!(
        inspect::<ClusterStm>(dir.path(), CLUSTERED).await,
        Err(RecoveryError::Journal(JournalError::Io(ref error)))
            if error.to_string().contains("through op 4")
    ));
    assert_eq!(every_file(dir.path()), before);
}

#[compio::test]
async fn given_a_binding_only_prepared_in_the_wal_when_inspecting_should_not_apply_it() {
    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();
    journal_bindings(&metadata_dir, 0, &[(0, DISK_0, 0)]).await;

    let inspection = inspect::<ClusterStm>(dir.path(), CLUSTERED).await.unwrap();
    assert_eq!(bindings(&inspection.mux_stm), []);
    assert_eq!(inspection.applied_op, 0);
    assert_eq!(inspection.last_journaled_op, Some(1));
}

#[compio::test]
async fn given_a_checkpoint_and_a_committed_tail_when_inspecting_should_apply_the_tail_over_the_snapshot()
 {
    const SNAPSHOT_OP: u64 = 2;
    for (tail, expected) in [
        (
            &[(1, DISK_1, SNAPSHOT_OP), (2, DISK_2, SNAPSHOT_OP + 1)][..],
            &[(0, DISK_0), (1, DISK_1)][..],
        ),
        (&[(1, DISK_1, SNAPSHOT_OP)][..], &[(0, DISK_0)][..]),
    ] {
        let dir = tempdir().unwrap();
        let metadata_dir = dir.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).unwrap();
        let mut cluster = ClusterState {
            revision: 1,
            ..ClusterState::default()
        };
        let _: Option<StorageIncarnation> = cluster
            .static_bindings
            .insert(0, StorageIncarnation::from(DISK_0));
        let mut snapshot = protected_snapshot(SNAPSHOT_OP);
        snapshot.snapshot_mut().users = Some(Users::default().to_snapshot());
        snapshot.snapshot_mut().streams = Some(StreamsSnapshot {
            lifecycle_intents: BTreeMap::default(),
            retired_origins: BTreeMap::default(),
            cluster,
            segments: Vec::new(),
            predecessors: std::collections::BTreeSet::new(),
            items: Vec::new(),
            revision: 0,
            namespace_revision: 0,
        });
        snapshot
            .persist(&metadata_dir.join("snapshot.bin"))
            .await
            .unwrap();
        journal_bindings(&metadata_dir, SNAPSHOT_OP, tail).await;
        let before = every_file(dir.path());

        let inspection = inspect::<ClusterStm>(dir.path(), CLUSTERED).await.unwrap();
        assert_eq!(bindings(&inspection.mux_stm), expected);
        assert_eq!(
            inspection.applied_op,
            SNAPSHOT_OP + u64::try_from(expected.len()).unwrap() - 1
        );
        assert_eq!(
            inspection.last_journaled_op,
            Some(SNAPSHOT_OP + u64::try_from(tail.len()).unwrap())
        );
        assert_eq!(every_file(dir.path()), before);
    }
}

#[compio::test]
async fn given_entries_of_a_view_it_never_proved_when_inspecting_should_leave_them_out_without_truncating_the_wal()
 {
    const CERTIFIED_VIEW: u32 = 5;
    const ADOPTED_VIEW: u32 = 7;
    const BINDING: u64 = 2;
    const HEAD: u64 = 4;
    for (view, kept) in [(ADOPTED_VIEW, BINDING), (CERTIFIED_VIEW, HEAD)] {
        let dir = tempdir().unwrap();
        let metadata_dir = dir.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).unwrap();
        let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
            .await
            .unwrap();
        let mut parent = 0;
        let mut binding = None;
        for op in 1..=HEAD {
            let prepare = make_chained_prepare(op, op, parent);
            parent = prepare.header().checksum;
            if op == BINDING {
                binding = Some(HistoryCertificate::new(CERTIFIED_VIEW, op, parent));
            }
            journal.append(prepare).await.unwrap();
        }
        journal.storage_ref().fsync().await.unwrap();
        drop(journal);
        let state = VsrState {
            view,
            log_view: view,
            commit_max: kept,
            ..vsr_state_with_checkpoint(0, 0)
        }
        .with_history_certificate(binding);
        let superblock = PingPongSuperblock::open(&metadata_dir).await.unwrap();
        superblock.write(&state.to_bytes()).await.unwrap();
        drop(superblock);
        let before = every_file(dir.path());

        let inspection = inspect::<TestStm>(dir.path(), CLUSTERED).await.unwrap();
        assert_eq!(every_file(dir.path()), before, "view {view}");
        let recovered = recover::<TestStm>(
            dir.path(),
            CLUSTERED,
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            |_| {},
            ChangeLogCapacities::default(),
        )
        .await
        .unwrap();
        assert_eq!(inspection.applied_op, kept, "view {view}");
        assert_eq!(Some(inspection.applied_op), recovered.last_applied_op);
        assert_eq!(inspection.last_journaled_op, recovered.last_journaled_op);
        assert_eq!(recovered.journal.last_op(), Some(kept), "view {view}");
    }
}

#[compio::test]
async fn given_a_journal_only_identity_when_preflighting_should_read_the_committed_first_checksum()
{
    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir(&metadata_dir).unwrap();
    let path = metadata_dir.join(METADATA_JOURNAL_FILE);
    let first = make_chained_prepare(1, 0, 0);
    let checksum = first.header().checksum;
    let journal = PrepareJournal::open(&path, 0).await.unwrap();
    journal.append(first).await.unwrap();
    journal.storage_ref().fsync().await.unwrap();
    drop(journal);
    let solo = inspect::<TestStm>(dir.path(), SOLO).await.unwrap();
    assert!(solo.snapshot.is_none());
    assert_eq!(solo.log_id, Some(checksum));
    let clustered = inspect::<TestStm>(dir.path(), CLUSTERED).await.unwrap();
    assert_eq!(clustered.log_id, None);
    let journal = PrepareJournal::open(&path, 0).await.unwrap();
    journal
        .append(make_chained_prepare(2, 1, checksum))
        .await
        .unwrap();
    journal.storage_ref().fsync().await.unwrap();
    drop(journal);
    let clustered = inspect::<TestStm>(dir.path(), CLUSTERED).await.unwrap();
    assert_eq!(clustered.log_id, Some(checksum));
}

#[compio::test]
async fn given_a_wal_missing_a_whole_committed_prepare_when_preflighting_should_refuse_without_repairing_it()
 {
    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir(&metadata_dir).unwrap();
    let wal = metadata_dir.join(METADATA_JOURNAL_FILE);
    let journal = PrepareJournal::open(&wal, 0).await.unwrap();
    journal.append(make_prepare(1, 32)).await.unwrap();
    journal.storage_ref().fsync().await.unwrap();
    drop(journal);
    let before = std::fs::read(&wal).unwrap();
    let superblock = PingPongSuperblock::open(&metadata_dir).await.unwrap();
    let mut state = vsr_state_with_checkpoint(0, 0);
    state.commit_max = 1;
    superblock.write(&state.to_bytes()).await.unwrap();
    assert!(
        inspect::<TestStm>(dir.path(), CLUSTERED)
            .await
            .unwrap()
            .snapshot
            .is_none()
    );

    state.commit_max = 2;
    superblock.write(&state.to_bytes()).await.unwrap();
    drop(superblock);
    let result = inspect::<TestStm>(dir.path(), CLUSTERED).await;
    assert!(
        matches!(result, Err(RecoveryError::Journal(JournalError::Io(ref error)))
        if error.kind() == std::io::ErrorKind::InvalidData && error.to_string().contains("through op 2"))
    );
    assert_eq!(std::fs::read(wal).unwrap(), before);
}

/// Inspect the replica in `dir` as preflight does.
async fn inspect<M>(
    dir: &Path,
    identity: ReplicaIdentity,
) -> Result<RecoveryInspection<M>, RecoveryError>
where
    M: StateMachine<Input = Message<PrepareHeader>, Error = IggyError>
        + GatedApply
        + RestoreSnapshot<MetadataSnapshot>
        + Default,
{
    inspect_recovery::<M>(
        dir,
        identity.into(),
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        ChangeLogCapacities::default(),
    )
    .await
}

/// Journal one chained static disk binding per `(slot, disk, commit)` above `snapshot_op`.
async fn journal_bindings(metadata_dir: &Path, snapshot_op: u64, bindings: &[(u8, u128, u64)]) {
    let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), snapshot_op)
        .await
        .unwrap();
    let mut parent = 0;
    for (op, (slot, disk, commit)) in (snapshot_op + 1..).zip(bindings) {
        let body = ReportClusterTransitionRequest::BindStaticDisk {
            slot: *slot,
            incarnation: *disk,
        }
        .to_bytes();
        let mut prepare = make_prepare_with_commit(op, *commit, body.len());
        prepare.as_mut_slice()[HEADER_SIZE..].copy_from_slice(&body);
        let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
            &mut prepare.as_mut_slice()[..HEADER_SIZE],
        );
        header.operation = Operation::ReportClusterTransition;
        header.timestamp = op;
        header.parent = parent;
        header.checksum_body = u128::from(iggy_common::calculate_checksum(&body));
        header.checksum = header.identity_checksum();
        parent = header.checksum;
        journal.append(prepare).await.unwrap();
    }
    journal.storage_ref().fsync().await.unwrap();
}

/// The static disk bindings `mux_stm` holds, in slot order.
fn bindings(mux_stm: &ClusterStm) -> Vec<(u8, u128)> {
    mux_stm.streams().read(|inner| {
        inner
            .cluster
            .static_bindings
            .iter()
            .map(|(slot, disk)| (*slot, u128::from(*disk)))
            .collect()
    })
}

/// Every directory and file under `directory`, each file with its bytes.
fn every_file(directory: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut entries = BTreeMap::new();
    let mut pending = vec![directory.to_owned()];
    while let Some(next) = pending.pop() {
        for entry in std::fs::read_dir(&next).unwrap() {
            let path = entry.unwrap().path();
            let contents = if path.is_dir() {
                pending.push(path.clone());
                None
            } else {
                Some(std::fs::read(&path).unwrap())
            };
            let _: Option<Option<Vec<u8>>> = entries.insert(path, contents);
        }
    }
    entries
}
