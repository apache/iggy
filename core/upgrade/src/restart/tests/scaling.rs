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
use crate::cluster_control::Credentials;
use crate::journal::StepNumber;
use crate::supervisor::SlotLaunch;
use std::time::Duration;

#[tokio::test]
async fn given_a_restore_interrupted_after_scaling_when_resuming_should_finish_only_the_scaled_set()
{
    for (scaled, absent) in [(&[0_u8, 2][..], Some(1_u8)), (&[0, 1, 2, 3][..], None)] {
        verify_interrupted_scaled_restore(scaled, absent).await;
    }
}

fn prepare_scaled_backup(
    root: &Path,
    scaled: &[u8],
) -> (
    CoordinatedPlan,
    BTreeMap<NodeSlot, BackupCopy>,
    RecoveryRecord,
) {
    let mut plan = restart_plan(&World::new());
    let template = plan.slots.get(&NodeSlot(0)).expect("slot 0").clone();
    plan.slots = BTreeMap::new();
    let mut copies = BTreeMap::new();
    let mut selections = BTreeMap::new();
    for slot in scaled.iter().copied().map(NodeSlot) {
        let live = root.join(format!("node-{}", slot.0));
        fs::create_dir(&live).expect("live disk");
        fs::write(live.join("record"), b"cutoff").expect("record");
        for file in ["metadata.formation", "metadata.bootstrap", "join.record"] {
            fs::write(live.join(file), format!("{file} of {}", slot.0)).expect("membership");
        }
        let backup = root.join(format!("backup-{}", slot.0));
        let staged = staging::stage(
            &StagingRequest {
                source: live.clone(),
                generation: backup.clone(),
                reserve: 0,
                quota: None,
            },
            |_| ControlFlow::Continue(()),
        )
        .expect("backup");
        let planned = PlannedSlot {
            data_directory: live.clone(),
            root: RootIdentity {
                node: slot.0,
                disk: DiskIncarnation(u128::from(slot.0) + 1),
                ..template.root
            },
            process: None,
            ..template.clone()
        };
        let _selected = selections.insert(
            slot,
            SlotSelection {
                root: planned.root,
                configuration: planned.source_configuration,
                data_directory: live.clone(),
            },
        );
        let _planned = plan.slots.insert(slot, planned);
        let _copied = copies.insert(
            slot,
            BackupCopy {
                source: live,
                generation: backup,
                manifest: staged.digest,
                bytes: staged.manifest.bytes,
            },
        );
    }
    let point = recovery_point(&copies, &[]);
    let record = RecoveryRecord {
        canaries_verified: true,
        generation: PlanGeneration(1),
        backup: BackupRecord {
            slots: copies.clone(),
            recovery_point: point,
            object_stores: Vec::new(),
        },
        cutoff: Ledger::default(),
        build: source(),
        slots: selections,
        slot_copies: BTreeMap::new(),
    };
    plan.kind = CoordinatedKind::Restore;
    plan.recovery = Some(record.clone());
    plan.assessment = None;
    (plan, copies, record)
}

async fn verify_interrupted_scaled_restore(scaled: &[u8], absent: Option<u8>) {
    let root = TempDir::new().expect("root");
    let outside = absent.map(|slot| {
        let directory = root.path().join(format!("node-{slot}"));
        fs::create_dir(&directory).expect("removed disk");
        fs::write(directory.join("record"), b"removed voter").expect("removed record");
        directory
    });
    let (plan, copies, record) = prepare_scaled_backup(root.path(), scaled);
    let point = record.backup.recovery_point;
    let journal_path = root.path().join("journal");
    let (mut owner, _) = ControlJournal::open(&journal_path).expect("journal");
    let generation = owner.accept_plan(point, plan).expect("accept");
    let first = NodeSlot(scaled[0]);
    let _intent = owner
        .append(JournalEntry::StepIntended(StepIntent {
            generation,
            step: StepNumber(1),
            request: RequestKey(1),
            expected: ExpectedPrior::default(),
            target: StepTarget {
                slot: first,
                disk: DiskIncarnation(1),
                boot: None,
            },
            effect: IntendedEffect::Coordinated(CoordinatedEffect::RestoreSet { backup: point }),
        }))
        .expect("restore intent");
    for copy in copies.values() {
        fs::write(copy.source.join("record"), b"later").expect("later write");
        fs::write(copy.source.join("join.record"), b"rejoined").expect("later join");
    }
    let installed = &copies[&first];
    let swap = local::stage_swap(
        &installed.generation,
        installed.manifest,
        &installed.source,
        generation,
        0,
    )
    .expect("stage the first slot");
    let _kept = swap.install(|| Ok(())).expect("install the first slot");
    let interrupted = &copies[&NodeSlot(scaled[1])];
    let _prepared = local::stage_swap(
        &interrupted.generation,
        interrupted.manifest,
        &interrupted.source,
        generation,
        0,
    )
    .expect("stage the second slot");
    fs::rename(
        &interrupted.source,
        swapped(&interrupted.source, "superseded"),
    )
    .expect("first rename");
    drop(owner);
    let state = ControlJournal::<CoordinatedPlan>::inspect(&journal_path).expect("inspect");
    let open = state.open_plan().expect("open restore");

    let mut executor =
        LocalRestartExecutor::resume(scaled_settings(&copies), open).expect("resume");
    let outcome = executor
        .restore(&open.plan, generation, &record)
        .await
        .expect("finish the restore");

    assert_restored_set(&copies, &outcome.superseded, outside.as_deref(), scaled);
}

fn assert_restored_set(
    copies: &BTreeMap<NodeSlot, BackupCopy>,
    superseded: &BTreeMap<NodeSlot, PathBuf>,
    outside: Option<&Path>,
    scaled: &[u8],
) {
    assert_eq!(
        superseded.keys().copied().collect::<Vec<_>>(),
        copies.keys().copied().collect::<Vec<_>>(),
        "{scaled:?}"
    );
    for (slot, copy) in copies {
        assert_eq!(
            fs::read(copy.source.join("record")).expect("restored"),
            b"cutoff",
            "{slot} of {scaled:?}"
        );
        for file in ["metadata.formation", "metadata.bootstrap", "join.record"] {
            assert_eq!(
                fs::read_to_string(copy.source.join(file)).expect("membership"),
                format!("{file} of {}", slot.0),
                "{scaled:?}"
            );
        }
        let (staged, kept) = (
            swapped(&copy.source, "restore"),
            swapped(&copy.source, "superseded"),
        );
        assert_eq!(
            fs::read(kept.join("record")).expect("superseded"),
            b"later",
            "{slot} of {scaled:?}"
        );
        assert!(!staged.exists(), "{slot} left its staged copy");
        assert_eq!(superseded[slot], kept);
    }
    if let Some(directory) = outside {
        assert_eq!(
            fs::read(directory.join("record")).expect("removed disk"),
            b"removed voter"
        );
        assert!(
            !swapped(directory, "restore").exists() && !swapped(directory, "superseded").exists()
        );
    }
}

fn swapped(directory: &Path, role: &str) -> PathBuf {
    directory.with_extension(format!("{role}-g1"))
}

fn scaled_settings(copies: &BTreeMap<NodeSlot, BackupCopy>) -> RestartSettings {
    RestartSettings {
        launches: copies
            .iter()
            .map(|(slot, copy)| SlotLaunch {
                slot: *slot,
                executable: source().executable,
                data_directory: copy.source.clone(),
                working_directory: copy.source.clone(),
                log_file: copy.source.with_extension("log"),
                environment: BTreeMap::new(),
                arguments: Vec::new(),
                configuration: None,
            })
            .collect(),
        endpoints: Vec::new(),
        credentials: Credentials::new(String::new(), String::new()),
        grace: Duration::from_secs(1),
        call_timeout: Duration::from_secs(1),
        restart_policies_disabled: true,
        poll_interval: Duration::from_millis(10),
        boot_budget: Duration::from_secs(1),
    }
}
