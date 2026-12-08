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

//! What recovery tells the operator and its caller: the warnings it logs,
//! the text of its errors and the ops it reports.

use super::*;
use server_common::tracing_capture::{LoggedEvent, logged_events_while};

/// Journals ops 1 to 3 as `recover_journal_only` does, so replay applies
/// ops 1 and 2 and the WAL proves commit 2. The first `unsealed` ops have
/// no body checksum, as a build from before sealing wrote them.
#[allow(clippy::future_not_send)]
async fn journal_ops_one_to_three(metadata_dir: &Path, unsealed: u64) {
    let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
        .await
        .unwrap();
    for op in 1..=3 {
        let mut prepare = make_prepare(op, 32);
        if op <= unsealed {
            bytemuck::checked::from_bytes_mut::<PrepareHeader>(
                &mut prepare.as_mut_slice()[..HEADER_SIZE],
            )
            .checksum_body = 0;
        }
        journal.append(prepare).await.unwrap();
    }
    journal.storage_ref().fsync().await.unwrap();
}

/// The operator learns only from this warning that recovery replayed bodies
/// that no checksum vouches for.
#[compio::test]
async fn given_unsealed_wal_entries_when_recovering_should_warn_with_their_count() {
    const UNSEALED_WARNING: &str = "metadata WAL holds entries without a body checksum; \
         replayed unverified (the writer did not seal the frame)";
    for (unsealed, warned_count) in [(0, None), (1, Some("1"))] {
        let dir = tempdir().unwrap();
        let metadata_dir = dir.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).unwrap();
        journal_ops_one_to_three(&metadata_dir, unsealed).await;

        let (recovered, events) = logged_events_while(recover::<TestStm>(
            dir.path(),
            CLUSTERED,
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            |_| {},
            ChangeLogCapacities::default(),
        ))
        .await;

        assert_eq!(
            recovered.unwrap().last_applied_op,
            Some(2),
            "unsealed {unsealed}"
        );
        let warnings: Vec<_> = events
            .into_iter()
            .filter(|event| event.field("message") == Some(UNSEALED_WARNING))
            .collect();
        let expected: Vec<_> = warned_count
            .map(|count| LoggedEvent {
                target: "metadata::impls::recovery",
                level: tracing::Level::WARN,
                fields: vec![
                    ("message", UNSEALED_WARNING.to_owned()),
                    (
                        "path",
                        metadata_dir.join("journal.wal").display().to_string(),
                    ),
                    ("unsealed_entries", count.to_owned()),
                ],
            })
            .into_iter()
            .collect();
        assert_eq!(warnings, expected, "unsealed {unsealed}");
    }
}

/// The WAL proves only the commit points its prepares carry, which trail
/// the cluster's on a healthy node. So only a durable `commit_max` above
/// that proof is a gap worth a warning.
#[compio::test]
async fn given_a_durable_commit_max_when_recovering_should_warn_only_above_what_the_wal_proves() {
    const GAP_WARNING: &str = "superblock records a commit point above what this replica's \
         WAL can prove; the gap re-commits from the cluster, or needs state transfer if it \
         does not";
    const WAL_PROVEN: u64 = 2;
    for (commit_max, warned) in [(1, false), (2, false), (3, true)] {
        let dir = tempdir().unwrap();
        let metadata_dir = dir.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).unwrap();
        journal_ops_one_to_three(&metadata_dir, 0).await;
        let state = VsrState {
            view: 0,
            log_view: 0,
            commit_max,
            ..vsr_state_with_checkpoint(0, 0)
        };
        PingPongSuperblock::open(&metadata_dir)
            .await
            .unwrap()
            .write(&state.to_bytes())
            .await
            .unwrap();

        let (recovered, events) = logged_events_while(recover::<TestStm>(
            dir.path(),
            CLUSTERED,
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            |_| {},
            ChangeLogCapacities::default(),
        ))
        .await;

        let recovered = recovered.unwrap();
        assert_eq!(
            recovered.last_applied_op,
            Some(WAL_PROVEN),
            "commit_max {commit_max}"
        );
        assert_eq!(
            recovered.recovered_state.map(|state| state.commit_max),
            Some(commit_max)
        );
        let warnings: Vec<_> = events
            .into_iter()
            .filter(|event| event.field("message") == Some(GAP_WARNING))
            .collect();
        let expected: Vec<_> = warned
            .then(|| LoggedEvent {
                target: "metadata::impls::recovery",
                level: tracing::Level::WARN,
                fields: vec![
                    ("durable_commit_max", commit_max.to_string()),
                    ("message", GAP_WARNING.to_owned()),
                    ("snapshot_op", "0".to_owned()),
                    ("wal_commit_watermark", WAL_PROVEN.to_string()),
                ],
            })
            .into_iter()
            .collect();
        assert_eq!(warnings, expected, "commit_max {commit_max}");
    }
}

#[test]
fn given_each_identity_field_when_displayed_should_name_it_for_the_operator() {
    let fields = [
        (IdentityField::Cluster, "cluster"),
        (IdentityField::ReplicaId, "replica_id"),
        (IdentityField::ReplicaCount, "replica_count"),
        (IdentityField::ConfigurationOrder, "configuration order"),
        (IdentityField::ConfigurationEpoch, "configuration_epoch"),
        (IdentityField::ConfigurationGroup, "configuration group"),
        (
            IdentityField::ConfigurationPartitionIncarnation,
            "configuration partition_incarnation",
        ),
        (
            IdentityField::ConfigurationMembers,
            "configuration member mask",
        ),
    ];
    for (field, name) in fields {
        assert_eq!(field.to_string(), name);
    }
}

#[test]
fn given_recovery_errors_when_reported_should_name_the_cause_and_keep_the_source() {
    let foreign = RecoveryError::SuperblockIdentityMismatch {
        dir: PathBuf::from("/data/metadata"),
        field: IdentityField::ReplicaCount,
        expected: 3,
        found: 5,
    };
    let message = foreign.to_string();
    assert!(
        message.starts_with(
            "superblock replica_count in /data/metadata is 5 but this replica is configured with 3"
        ),
        "{message}"
    );
    assert!(std::error::Error::source(&foreign).is_none());

    let io = RecoveryError::Io(std::io::Error::other("disk gone"));
    assert_eq!(io.to_string(), "recovery I/O error: disk gone");
    assert_eq!(
        std::error::Error::source(&io).map(ToString::to_string),
        Some("disk gone".to_owned())
    );
}

#[test]
fn given_mismatched_voters_when_converted_should_report_each_set_as_a_node_bit_mask() {
    let voters = |nodes: &[u8]| ReplicaSet::new(nodes).unwrap();
    let mismatch = IdentityMismatch::from(ConfigurationMismatch::Members {
        expected: voters(&[0, 1, 2]),
        recorded: voters(&[0, 1, 5]),
    });
    assert_eq!(
        mismatch,
        IdentityMismatch {
            field: IdentityField::ConfigurationMembers,
            expected: 0b111,
            found: 0b10_0011,
        }
    );
}

#[test]
fn given_no_header_at_the_snapshot_op_when_selecting_the_replay_prefix_should_not_chain_to_an_older_op()
 {
    let older = *make_chained_prepare(3, 3, 0).header();
    let at_snapshot = *make_chained_prepare(5, 5, 0).header();
    let first = *make_chained_prepare(6, 6, 0xfeed).header();
    let second = *make_chained_prepare(7, 7, first.checksum).header();
    let ops = |prefix: &ReplayPrefix<'_>| {
        prefix
            .headers
            .iter()
            .map(|header| header.op)
            .collect::<Vec<_>>()
    };

    let without_snapshot_op = [older, first, second];
    let prefix = replay_prefix(&without_snapshot_op, 5, false);
    assert_eq!(ops(&prefix), [6, 7]);
    assert_eq!(prefix.chain_break_op, None);
    assert_eq!(prefix.commit_watermark, 7);

    let with_snapshot_op = [older, at_snapshot, first, second];
    let prefix = replay_prefix(&with_snapshot_op, 5, false);
    assert!(ops(&prefix).is_empty(), "op 6 does not chain to op 5");
    assert_eq!(prefix.chain_break_op, Some(6));
    assert_eq!(prefix.commit_watermark, 5);
}

#[compio::test]
async fn given_a_journal_ending_at_the_snapshot_op_when_recovering_should_report_no_journaled_op() {
    for (last_op, last_journaled_op) in [(3, None), (4, Some(4))] {
        let dir = tempdir().unwrap();
        let metadata_dir = dir.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).unwrap();
        protected_snapshot(3)
            .persist(&metadata_dir.join("snapshot.bin"))
            .await
            .unwrap();
        {
            let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
                .await
                .unwrap();
            for op in 1..=last_op {
                journal.append(make_prepare(op, 32)).await.unwrap();
            }
            journal.storage_ref().fsync().await.unwrap();
        }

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
        assert_eq!(recovered.journal.last_op(), Some(last_op));
        assert_eq!(
            recovered.last_journaled_op, last_journaled_op,
            "journal up to op {last_op}"
        );
    }
}
