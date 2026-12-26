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

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use futures::executor::block_on;
use journal::durable_storage::{DurableFile, DurableStorage, OpenMode};
use server::storage_identity;
use tempfile::TempDir;
use upgrade::ids::{Digest, DiskIncarnation, NodeSlot, PlanGeneration};
use upgrade::selection::{
    DiskSet, Reconciliation, RootIdentity, STORAGE_IDENTITY_FILE, Selection, SelectionEpoch,
    SelectionError, SelectorIo, SlotSelection, TEMPORARY_SUFFIX, check, reconcile, selector_path,
};

use crate::storage::{Crash, FaultMode, SimStorage, StorageOperation};

const SLOTS: u8 = 3;
const CLUSTER: u128 = 0x0C1C_0901;

/// Each slot keeps its selector on its own volume. Every file operation of
/// the update to a new selection fails in turn, before or after its effect,
/// torn or silently torn where it writes, then every machine stops by a
/// process crash or a power loss. A second failure hits the recovering
/// reconciliation, and another stop follows it. A slot may start only on a
/// whole selector, the old or the new one, and a final reconciliation
/// brings every slot to the new selection.
#[test]
fn given_selectors_on_separate_volumes_when_any_update_operation_fails_and_machines_stop_should_start_only_whole_selectors()
 {
    for fixture in [Fixture::new(), Fixture::restored()] {
        let traces = fixture.clean_update_traces();
        let mut counts = SweepCounts::default();
        for (volume, trace) in traces.iter().enumerate() {
            for (cut, operation) in trace.iter().enumerate() {
                for mode in modes_for(*operation) {
                    for crash in [Crash::Process, Crash::PowerLoss] {
                        let first = Failure {
                            volume,
                            cut,
                            operation: *operation,
                            mode: mode.clone(),
                            crash,
                        };
                        fixture.sweep_first_failure(&first, &mut counts);
                    }
                }
            }
        }

        for operation in [
            StorageOperation::Write,
            StorageOperation::FileSync,
            StorageOperation::Rename,
            StorageOperation::DirectorySync,
            StorageOperation::Unlink,
        ] {
            assert!(
                counts
                    .failed
                    .get(&format!("{operation:?}"))
                    .copied()
                    .unwrap_or(0)
                    > 0,
                "no failure hit a {operation:?}: {counts:?}"
            );
        }
        assert!(counts.second_failures > 0, "{counts:?}");
        assert!(counts.torn_selectors_refused > 0, "{counts:?}");
    }
}

/// Without the directory sync the rename that publishes a selector is not
/// durable, so a power loss after a reported success puts the old selector
/// back, which the sweep's check reports.
#[test]
fn given_a_selector_update_without_its_directory_sync_when_power_is_lost_should_report_a_lost_selector()
 {
    let fixture = Fixture::new();
    let volumes = fixture.reconciled_older();
    let mut unsafe_volumes = Unguarded {
        volumes: &volumes,
        skip_directory_sync: true,
        skip_file_sync: false,
    };
    reconcile(
        Some(&fixture.newer),
        &fixture.directories(),
        &mut unsafe_volumes,
    )
    .expect("the update reports success");
    volumes.crash(Crash::PowerLoss);

    let lost = fixture.assert_whole_selectors(&volumes, [Expected::Newer; 3], None);

    assert_eq!(
        lost,
        Err(SweepViolation::ReconciledSelectorLost { slot: NodeSlot(0) })
    );
}

/// Without the file sync the selector's bytes stay in the cache under the
/// durable rename, so a power loss leaves a selector that does not decode.
#[test]
fn given_a_selector_update_without_its_file_sync_when_power_is_lost_should_report_a_lost_selector()
{
    let fixture = Fixture::new();
    let volumes = fixture.reconciled_older();
    let mut unsafe_volumes = Unguarded {
        volumes: &volumes,
        skip_directory_sync: false,
        skip_file_sync: true,
    };
    reconcile(
        Some(&fixture.newer),
        &fixture.directories(),
        &mut unsafe_volumes,
    )
    .expect("the update reports success");
    volumes.crash(Crash::PowerLoss);

    let lost = fixture.assert_whole_selectors(&volumes, [Expected::Newer; 3], None);

    assert_eq!(
        lost,
        Err(SweepViolation::ReconciledSelectorLost { slot: NodeSlot(0) })
    );
}

#[test]
fn given_a_torn_lower_slot_selector_when_reconciling_an_older_epoch_should_refuse_without_writing()
{
    let fixture = Fixture::new();
    let traces = fixture.clean_update_traces();
    for torn_volume in [0usize, 2usize] {
        let write_cut = traces[torn_volume]
            .iter()
            .position(|operation| *operation == StorageOperation::Write)
            .expect("selector write");
        let volumes = fixture.reconciled_older();
        volumes.storages[torn_volume].fail_at(write_cut, FaultMode::SilentTornWrite);
        reconcile(
            Some(&fixture.newer),
            &fixture.directories(),
            &mut Volumes::view(&volumes),
        )
        .expect("silent tear succeeds during epoch 2 reconcile");

        let before: Vec<Option<Vec<u8>>> = (0..SLOTS)
            .map(|slot| {
                let path = selector_path(&fixture.directories()[&NodeSlot(slot)]);
                Volumes::view(&volumes)
                    .read(&path)
                    .expect("read selector before")
            })
            .collect();
        volumes.clear_traces();

        let refused = reconcile(
            Some(&fixture.older),
            &fixture.directories(),
            &mut Volumes::view(&volumes),
        );

        assert!(
            matches!(
                refused,
                Err(SelectionError::Contradiction(
                    upgrade::selection::Contradiction::NewerSelector {
                        found: 2,
                        recorded: 1,
                        ..
                    }
                ))
            ),
            "torn volume {torn_volume}: {refused:?}"
        );
        for slot in 0..SLOTS {
            let path = selector_path(&fixture.directories()[&NodeSlot(slot)]);
            let after = Volumes::view(&volumes)
                .read(&path)
                .expect("read selector after");
            assert_eq!(
                after,
                before[usize::from(slot)],
                "torn volume {torn_volume}, slot {slot} was modified on refusal"
            );
            assert!(
                check(
                    Some(&fixture.older),
                    NodeSlot(slot),
                    fixture.older.build,
                    &mut Volumes::view(&volumes),
                )
                .is_err(),
                "torn volume {torn_volume}, slot {slot} admitted the older build"
            );
        }
    }
}

#[derive(Debug)]
struct Failure {
    volume: usize,
    cut: usize,
    operation: StorageOperation,
    mode: FaultMode,
    crash: Crash,
}

#[derive(Debug, Default)]
struct SweepCounts {
    failed: BTreeMap<String, usize>,
    second_failures: usize,
    torn_selectors_refused: usize,
}

/// What a slot must hold after a stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Expected {
    /// Its update completed.
    Newer,
    /// Its update never started.
    Older,
    /// Its update failed part way.
    Either,
}

#[derive(Debug, PartialEq, Eq)]
enum SweepViolation {
    /// A slot whose update completed lost the new selector.
    ReconciledSelectorLost { slot: NodeSlot },
    /// A slot's selector is neither the old nor the new one, and no silent
    /// tear explains it.
    NoWholeSelector { slot: NodeSlot },
    /// A slot after the failed one moved before its turn.
    SkippedAhead { slot: NodeSlot },
}

struct Fixture {
    _identities: TempDir,
    root: PathBuf,
    older: Selection,
    newer: Selection,
}

/// One simulated disk per slot, holding the directory of its selector.
struct Volumes {
    storages: Vec<SimStorage>,
    parents: Vec<PathBuf>,
}

/// The volumes with a durability step left out.
struct Unguarded<'a> {
    volumes: &'a Volumes,
    skip_directory_sync: bool,
    skip_file_sync: bool,
}

impl Fixture {
    fn new() -> Self {
        let identities = TempDir::new().expect("identity root");
        let root = identities.path().to_path_buf();
        for slot in 0..SLOTS {
            let directory = data_directory(&root, slot);
            fs::create_dir_all(&directory).expect("data directory");
            fs::write(
                directory.join(STORAGE_IDENTITY_FILE),
                identity_bytes(slot, DiskIncarnation(u128::from(slot) + 1)),
            )
            .expect("identity");
        }
        let older = selection(&root, 1, b"source");
        let newer = selection(&root, 2, b"target");
        Self {
            _identities: identities,
            root,
            older,
            newer,
        }
    }

    fn restored() -> Self {
        let mut fixture = Self::new();
        fixture.newer.disks = DiskSet::Restored {
            backup: Digest::of(b"backup"),
        };
        for (slot, choice) in &mut fixture.newer.slots {
            choice
                .data_directory
                .set_file_name(format!("restored-{}", slot.0));
            choice.root.disk = DiskIncarnation(u128::from(slot.0) + 101);
            fs::create_dir_all(&choice.data_directory).expect("restored disk");
            fs::write(
                choice.data_directory.join(STORAGE_IDENTITY_FILE),
                identity_bytes(slot.0, choice.root.disk),
            )
            .expect("restored identity");
        }
        fixture
    }

    fn directories(&self) -> BTreeMap<NodeSlot, PathBuf> {
        self.newer
            .slots
            .iter()
            .map(|(slot, choice)| (*slot, choice.data_directory.clone()))
            .collect()
    }

    /// Fresh volumes holding the older selection, durably.
    fn reconciled_older(&self) -> Volumes {
        let volumes = Volumes::new(&self.root);
        let older_directories = self
            .older
            .slots
            .iter()
            .map(|(slot, choice)| (*slot, choice.data_directory.clone()))
            .collect();
        reconcile(
            Some(&self.older),
            &older_directories,
            &mut Volumes::view(&volumes),
        )
        .expect("the older selection reconciles");
        volumes.clear_traces();
        volumes
    }

    fn clean_update_traces(&self) -> Vec<Vec<StorageOperation>> {
        let volumes = self.reconciled_older();
        reconcile(
            Some(&self.newer),
            &self.directories(),
            &mut Volumes::view(&volumes),
        )
        .expect("the clean update reconciles");
        volumes.storages.iter().map(SimStorage::trace).collect()
    }

    fn sweep_first_failure(&self, first: &Failure, counts: &mut SweepCounts) {
        *counts
            .failed
            .entry(format!("{:?}", first.operation))
            .or_default() += 1;
        let (volumes, torn, expected) = self.fail_update(first);
        self.assert_whole_selectors(&volumes, expected, torn)
            .unwrap_or_else(|violation| panic!("{first:?}: {violation:?}"));
        if let Some(slot) = torn {
            assert!(
                check(
                    Some(&self.newer),
                    slot,
                    self.newer.build,
                    &mut Volumes::view(&volumes)
                )
                .is_err(),
                "{first:?}: a torn selector allowed a launch on {slot:?}"
            );
            counts.torn_selectors_refused += 1;
        }

        let image = volumes.fork();
        volumes.clear_traces();
        let _: Result<Reconciliation, SelectionError> = reconcile(
            Some(&self.newer),
            &self.directories(),
            &mut Volumes::view(&volumes),
        );
        let recovery = volumes.storages[first.volume].trace();
        for (second_cut, second_operation) in recovery.iter().enumerate() {
            for mode in [FaultMode::Before, FaultMode::TornWrite] {
                let retry = image.fork();
                retry.clear_traces();
                retry.storages[first.volume].fail_at(second_cut, mode.clone());
                let retried = reconcile(
                    Some(&self.newer),
                    &self.directories(),
                    &mut Volumes::view(&retry),
                );
                let retry_wrote = retry.any_mutation_attempted();
                retry.crash(Crash::PowerLoss);
                let after_failure = if retried.is_ok() {
                    [Expected::Newer; 3]
                } else if !retry_wrote {
                    expected
                } else {
                    std::array::from_fn(|index| match index.cmp(&first.volume) {
                        std::cmp::Ordering::Less => Expected::Newer,
                        std::cmp::Ordering::Equal => Expected::Either,
                        std::cmp::Ordering::Greater => expected[index],
                    })
                };
                self.assert_whole_selectors(&retry, after_failure, torn)
                    .unwrap_or_else(|violation| {
                        panic!(
                            "{first:?}, second failure at {second_cut} {second_operation:?} {mode:?}: {violation:?}"
                        )
                    });
                *counts
                    .failed
                    .entry(format!("{second_operation:?}"))
                    .or_default() += 1;
                counts.second_failures += 1;

                let converged = reconcile(
                    Some(&self.newer),
                    &self.directories(),
                    &mut Volumes::view(&retry),
                )
                .unwrap_or_else(|error| panic!("{first:?}, second {second_cut}: {error}"));
                assert_eq!(
                    converged.rewritten.len() + converged.matched.len(),
                    usize::from(SLOTS)
                );
                for slot in 0..SLOTS {
                    check(
                        Some(&self.newer),
                        NodeSlot(slot),
                        self.newer.build,
                        &mut Volumes::view(&retry),
                    )
                    .unwrap_or_else(|error| {
                        panic!("{first:?}, second {second_cut}, slot {slot}: {error}")
                    });
                }
                assert!(
                    !retry.holds_temporary_files(),
                    "{first:?}, second {second_cut}: a temporary selector survived"
                );
            }
        }
    }

    /// Run the update with `first` injected, then stop every machine. Returns
    /// the volumes, the slot whose selector a silent tear published and what
    /// each slot must hold.
    fn fail_update(&self, first: &Failure) -> (Volumes, Option<NodeSlot>, [Expected; 3]) {
        let volumes = self.reconciled_older();
        volumes.storages[first.volume].fail_at(first.cut, first.mode.clone());
        let outcome = reconcile(
            Some(&self.newer),
            &self.directories(),
            &mut Volumes::view(&volumes),
        );
        let wrote = volumes.any_mutation_attempted();
        volumes.crash(first.crash);
        let slot = NodeSlot(u8::try_from(first.volume).expect("slot fits"));
        let torn = (first.mode == FaultMode::SilentTornWrite
            && first.operation == StorageOperation::Write
            && outcome.is_ok())
        .then_some(slot);
        let expected = if outcome.is_ok() {
            std::array::from_fn(|index| {
                if index == first.volume && torn.is_some() {
                    Expected::Either
                } else {
                    Expected::Newer
                }
            })
        } else if !wrote {
            [Expected::Older; 3]
        } else {
            std::array::from_fn(|index| match index.cmp(&first.volume) {
                std::cmp::Ordering::Less => Expected::Newer,
                std::cmp::Ordering::Equal => Expected::Either,
                std::cmp::Ordering::Greater => Expected::Older,
            })
        };
        (volumes, torn, expected)
    }

    /// Each slot holds what `expected` names, and a slot whose update failed
    /// part way holds the old or the new selector whole. Only a silent tear
    /// leaves it with neither.
    fn assert_whole_selectors(
        &self,
        volumes: &Volumes,
        expected: [Expected; 3],
        torn: Option<NodeSlot>,
    ) -> Result<(), SweepViolation> {
        for (slot, expected) in (0..SLOTS).map(NodeSlot).zip(expected) {
            let older = check(
                Some(&self.older),
                slot,
                self.older.build,
                &mut Volumes::view(volumes),
            )
            .is_ok();
            let newer = check(
                Some(&self.newer),
                slot,
                self.newer.build,
                &mut Volumes::view(volumes),
            )
            .is_ok();
            if self.newer.disks != self.older.disks {
                let mut mixed = self.newer.clone();
                mixed.slots.insert(slot, self.older.slots[&slot].clone());
                assert!(
                    check(
                        Some(&mixed),
                        slot,
                        self.newer.build,
                        &mut Volumes::view(volumes)
                    )
                    .is_err()
                );
                if newer {
                    let chosen = &self.newer.slots[&slot];
                    let path = chosen.data_directory.join(STORAGE_IDENTITY_FILE);
                    fs::write(
                        &path,
                        identity_bytes(slot.0, self.older.slots[&slot].root.disk),
                    )
                    .unwrap();
                    assert!(
                        check(
                            Some(&self.newer),
                            slot,
                            self.newer.build,
                            &mut Volumes::view(volumes)
                        )
                        .is_err()
                    );
                    fs::write(path, identity_bytes(slot.0, chosen.root.disk)).unwrap();
                }
            }
            match expected {
                Expected::Newer if !newer => {
                    return Err(SweepViolation::ReconciledSelectorLost { slot });
                }
                Expected::Older if newer => return Err(SweepViolation::SkippedAhead { slot }),
                Expected::Older if !older => return Err(SweepViolation::NoWholeSelector { slot }),
                Expected::Either if !older && !newer && torn != Some(slot) => {
                    return Err(SweepViolation::NoWholeSelector { slot });
                }
                Expected::Newer | Expected::Older | Expected::Either => {}
            }
        }
        Ok(())
    }
}

impl Volumes {
    fn fork(&self) -> Self {
        Self {
            storages: self.storages.iter().map(SimStorage::fork).collect(),
            parents: self.parents.clone(),
        }
    }

    fn new(root: &Path) -> Self {
        let parents: Vec<PathBuf> = (0..SLOTS)
            .map(|slot| {
                data_directory(root, slot)
                    .parent()
                    .expect("a data directory has a parent")
                    .to_path_buf()
            })
            .collect();
        let storages = parents
            .iter()
            .map(|parent| {
                let storage = SimStorage::default();
                block_on(async {
                    storage.create_directories(parent).await?;
                    let mut directory = PathBuf::from("/");
                    storage.sync_directory(&directory).await?;
                    for component in parent.components().skip(1) {
                        directory.push(component);
                        storage.sync_directory(&directory).await?;
                    }
                    io::Result::Ok(())
                })
                .expect("the volume holds the selector directory");
                storage
            })
            .collect();
        Self { storages, parents }
    }

    /// The same volumes, as the I/O of one reconciliation.
    const fn view(volumes: &Self) -> Unguarded<'_> {
        Unguarded {
            volumes,
            skip_directory_sync: false,
            skip_file_sync: false,
        }
    }

    fn storage(&self, path: &Path) -> &SimStorage {
        let index = self
            .parents
            .iter()
            .position(|parent| path.starts_with(parent))
            .expect("every selector path lies on a volume");
        &self.storages[index]
    }

    fn clear_traces(&self) {
        for storage in &self.storages {
            storage.clear_trace();
        }
    }

    fn any_mutation_attempted(&self) -> bool {
        self.storages.iter().any(|storage| {
            storage.trace().iter().any(|operation| {
                matches!(
                    operation,
                    StorageOperation::Write
                        | StorageOperation::FileSync
                        | StorageOperation::Rename
                        | StorageOperation::DirectorySync
                        | StorageOperation::Unlink
                )
            })
        })
    }

    fn crash(&self, crash: Crash) {
        for storage in &self.storages {
            storage.crash(crash);
        }
    }

    fn holds_temporary_files(&self) -> bool {
        self.parents.iter().enumerate().any(|(slot, parent)| {
            ["slot", "restored"].iter().any(|prefix| {
                let mut name =
                    selector_path(&parent.join(format!("{prefix}-{slot}"))).into_os_string();
                name.push(TEMPORARY_SUFFIX);
                block_on(self.storages[slot].exists(Path::new(&name))).unwrap_or(true)
            })
        })
    }
}

impl SelectorIo for Unguarded<'_> {
    fn read(&mut self, path: &Path) -> io::Result<Option<Vec<u8>>> {
        let storage = self.volumes.storage(path);
        block_on(async {
            if !storage.exists(path).await? {
                return Ok(None);
            }
            let file = storage.open(path, OpenMode::Read).await?;
            let length = usize::try_from(file.length().await?).map_err(io::Error::other)?;
            file.read(0, length).await.map(Some)
        })
    }

    fn write_synced(&mut self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        let storage = self.volumes.storage(path);
        block_on(async {
            let mut file = storage.open(path, OpenMode::Create).await?;
            file.write(0, bytes.to_vec()).await?;
            if self.skip_file_sync {
                return Ok(());
            }
            file.sync().await
        })
    }

    fn rename(&mut self, from: &Path, to: &Path) -> io::Result<()> {
        block_on(self.volumes.storage(to).rename(from, to))
    }

    fn sync_directory(&mut self, directory: &Path) -> io::Result<()> {
        if self.skip_directory_sync {
            return Ok(());
        }
        block_on(self.volumes.storage(directory).sync_directory(directory))
    }

    fn remove(&mut self, path: &Path) -> io::Result<()> {
        block_on(self.volumes.storage(path).remove_file(path))
    }
}

/// Write and read fail in every mode that applies to them. Any other
/// operation fails before or after its effect.
pub fn modes_for(operation: StorageOperation) -> Vec<FaultMode> {
    if operation == StorageOperation::Write {
        vec![
            FaultMode::Before,
            FaultMode::After,
            FaultMode::TornWrite,
            FaultMode::SilentTornWrite,
        ]
    } else {
        vec![FaultMode::Before, FaultMode::After]
    }
}

fn data_directory(root: &Path, slot: u8) -> PathBuf {
    root.join(format!("volume-{slot}"))
        .join(format!("slot-{slot}"))
}

fn selection(root: &Path, epoch: u64, build: &[u8]) -> Selection {
    Selection {
        epoch: SelectionEpoch(epoch),
        plan: PlanGeneration(epoch),
        disks: DiskSet::Original,
        build: Digest::of(build),
        slots: (0..SLOTS)
            .map(|slot| {
                (
                    NodeSlot(slot),
                    SlotSelection {
                        data_directory: data_directory(root, slot),
                        root: RootIdentity {
                            cluster: CLUSTER,
                            node: slot,
                            disk: DiskIncarnation(u128::from(slot) + 1),
                        },
                        configuration: Digest::of(b"configuration"),
                    },
                )
            })
            .collect(),
    }
}

fn identity_bytes(slot: u8, disk: DiskIncarnation) -> Vec<u8> {
    storage_identity::encode(CLUSTER, slot, disk.0.into()).to_vec()
}
