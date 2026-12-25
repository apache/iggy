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
use crate::vsr_dispatch::dispatch_vsr_actions;
use consensus::FatalReason;
use std::fs::Permissions;
use std::os::unix::fs::PermissionsExt;
use std::process::{Command as Process, Stdio};

const CHILD_ENV: &str = "IGGY_SHARD_POISONED_JOURNAL_CHILD";

/// The index of a poisoned journal still answers, so each step that sends on
/// its word must stop the process instead. A primary would otherwise feed the
/// timers of its backups while every write fails, and a backup would vouch for
/// entries it cannot read back.
#[compio::test]
async fn given_a_poisoned_metadata_journal_when_a_step_would_act_on_it_should_stop_the_process() {
    if let Ok(step) = std::env::var(CHILD_ENV) {
        Box::pin(act_on_a_poisoned_journal(&step)).await;
        return;
    }
    if !directory_can_refuse_reads() {
        return;
    }
    for step in [
        "tick",
        "suffix",
        "retransmit",
        "adopted view",
        "progress",
        "repair",
        "pipeline",
        "poisoned_append",
    ] {
        let child = Process::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "partition_io::tests::poisoned_journal::given_a_poisoned_metadata_journal_when_a_step_would_act_on_it_should_stop_the_process",
            ])
            .env(CHILD_ENV, step)
            .stdin(Stdio::null())
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&child.stderr);
        assert_eq!(
            child.status.code(),
            Some(i32::from(
                FatalReason::MetadataJournalPoisoned.exit_status()
            )),
            "{step}: {stderr}"
        );
        assert!(
            stderr.contains("drain: parent dir fsync")
                && stderr.contains("metadata.wal")
                && stderr.contains("Permission denied"),
            "{step}: expected poison stage, WAL path, and io::Error in stderr: {stderr}"
        );
    }
}

/// Backup 1 of view 0 holds op 1, and its WAL trim fails after the rename.
async fn act_on_a_poisoned_journal(step: &str) {
    let directory = tempfile::tempdir().unwrap();
    let bus = Rc::new(IggyMessageBus::new(0));
    bus.set_replica_forward_fn(Box::new(|_, _, _| Ok(())));
    connect_replica_on(&bus, 0, 1);
    let (mut owner, _sender) = test_owner(&bus, None);
    let consensus = VsrConsensus::new(
        1,
        1,
        3,
        METADATA_GROUP,
        Rc::clone(&bus),
        LocalPipeline::new(),
    );
    consensus.init();
    let journal = PrepareJournal::open(&directory.path().join("metadata.wal"), 0)
        .await
        .unwrap();
    let prepare = metadata_prepares(1, 0).remove(0);
    journal.append(prepare.clone()).await.unwrap();
    consensus.sequencer().set_sequence(1);
    let mode = std::fs::metadata(directory.path()).unwrap().permissions();
    std::fs::set_permissions(directory.path(), Permissions::from_mode(0o300)).unwrap();
    journal.drain(1..=1).await.unwrap_err();
    std::fs::set_permissions(directory.path(), mode).unwrap();
    assert!(journal.poison_reason().is_some());
    owner.plane.inner_mut().0.consensus = Some(consensus);
    owner.plane.inner_mut().0.journal = Some(journal);
    let metadata = &owner.plane.inner().0;
    let consensus = metadata.consensus.as_ref().unwrap();
    let journal = metadata.journal.as_ref();

    match step {
        "tick" => owner.tick_metadata().await,
        "suffix" => crate::refresh_metadata_dvc_suffix(consensus, journal),
        "retransmit" => metadata.on_replicate(prepare).await,
        "progress" => {
            let probe = Message::<iggy_binary_protocol::PrepareProgressHeader>::new(size_of::<
                iggy_binary_protocol::PrepareProgressHeader,
            >(
            ))
            .transmute_header(
                |_, header: &mut iggy_binary_protocol::PrepareProgressHeader| {
                    header.command = Command::PrepareProgress;
                    header.cluster = 1;
                    header.replica = 0;
                    header.view = 0;
                    header.group = METADATA_GROUP;
                    header.kind = iggy_binary_protocol::PrepareProgressHeader::PROBE;
                    header.nonce = 1;
                    header.size =
                        u32::try_from(size_of::<iggy_binary_protocol::PrepareProgressHeader>())
                            .unwrap();
                },
            );
            owner.on_prepare_progress(&probe).await;
        }
        "repair" => {
            let request = Message::<iggy_binary_protocol::RequestPreparesHeader>::new(size_of::<
                iggy_binary_protocol::RequestPreparesHeader,
            >(
            ))
            .transmute_header(
                |_, header: &mut iggy_binary_protocol::RequestPreparesHeader| {
                    header.command = Command::RequestPrepares;
                    header.cluster = 1;
                    header.replica = 0;
                    header.view = 0;
                    header.group = METADATA_GROUP;
                    header.from_op = 1;
                    header.to_op = 1;
                    header.nonce = 1;
                    header.size =
                        u32::try_from(size_of::<iggy_binary_protocol::RequestPreparesHeader>())
                            .unwrap();
                },
            );
            owner.on_request_prepares(&request).await;
        }
        "pipeline" => {
            let rebuild = VsrAction::RebuildPipeline {
                from_op: 1,
                to_op: 1,
            };
            dispatch_vsr_actions(consensus, journal, &[rebuild]).await;
        }
        "poisoned_append" => Box::pin(act_on_poisoned_primary_append()).await,
        _ => {
            let acks = VsrAction::SendPrepareOk {
                view: 0,
                from_op: 1,
                to_op: 1,
                target: 0,
                group: METADATA_GROUP,
            };
            dispatch_vsr_actions(consensus, journal, &[acks]).await;
        }
    }
}

/// Primary with two pipelined prepares where op 2 passes `screen_prepare` while
/// the journal is healthy, then hits a poisoned journal at `append` while op 3
/// already advanced the sequencer: `hand_back_failed_append` must exit with
/// status 5 (`MetadataJournalPoisoned`), not status 2 (`Overtaken`).
async fn act_on_poisoned_primary_append() {
    let primary_dir = tempfile::tempdir().unwrap();
    let primary_bus = Rc::new(IggyMessageBus::new(0));
    primary_bus.set_replica_forward_fn(Box::new(|_, _, _| Ok(())));
    let (mut primary_owner, _sender) = test_owner(&primary_bus, None);
    let primary_consensus = VsrConsensus::new(
        1,
        0,
        3,
        METADATA_GROUP,
        Rc::clone(&primary_bus),
        LocalPipeline::new(),
    );
    primary_consensus.init();
    let primary_journal = PrepareJournal::open(&primary_dir.path().join("metadata.wal"), 0)
        .await
        .unwrap();
    let mut prepares = metadata_prepares(3, 0);
    let op_1 = prepares.remove(0);
    let op_2 = prepares.remove(0);
    let op_3 = prepares.remove(0);
    primary_journal.append(op_1).await.unwrap();
    primary_consensus.sequencer().set_sequence(1);
    primary_consensus.pipeline_message(PlaneKind::Metadata, &op_2);
    primary_owner.plane.inner_mut().0.consensus = Some(primary_consensus);
    primary_owner.plane.inner_mut().0.journal = Some(primary_journal);
    let primary_metadata = &primary_owner.plane.inner().0;
    let gate = primary_metadata.hold_journal_writes().await;
    let mut replicate = std::pin::pin!(primary_metadata.on_replicate(op_2));
    assert!(
        futures::poll!(&mut replicate).is_pending(),
        "op 2 must pass screen_prepare and park on journal_gate"
    );
    // Advance the sequencer with op 3 after op 2 passed preflight.
    primary_metadata
        .consensus
        .as_ref()
        .unwrap()
        .pipeline_message(PlaneKind::Metadata, &op_3);
    let mode = std::fs::metadata(primary_dir.path()).unwrap().permissions();
    std::fs::set_permissions(primary_dir.path(), Permissions::from_mode(0o300)).unwrap();
    primary_metadata
        .journal
        .as_ref()
        .unwrap()
        .drain(1..=1)
        .await
        .unwrap_err();
    std::fs::set_permissions(primary_dir.path(), mode).unwrap();
    assert!(
        primary_metadata
            .journal
            .as_ref()
            .unwrap()
            .poison_reason()
            .is_some()
    );
    drop(gate);
    replicate.await;
}

/// Root reads a directory whatever its mode, and then nothing fails here.
fn directory_can_refuse_reads() -> bool {
    let directory = tempfile::tempdir().unwrap();
    std::fs::set_permissions(directory.path(), Permissions::from_mode(0o300)).unwrap();
    let refuses = std::fs::read_dir(directory.path()).is_err();
    std::fs::set_permissions(directory.path(), Permissions::from_mode(0o700)).unwrap();
    refuses
}
