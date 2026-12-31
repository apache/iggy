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
use tempfile::TempDir;

const CLUSTER: u128 = 0x00c1_0573;
const SLOTS: u8 = 3;
const MUTATIONS_PER_SLOT: usize = 3;

#[test]
fn given_no_selectors_when_reconciling_should_write_each_by_a_synchronized_rename() {
    let fixture = Fixture::new();
    let selection = fixture.selection(2, Digest::of(b"target"));
    let mut io = FaultyIo::healthy();

    let reconciled =
        reconcile(Some(&selection), &fixture.directories(), &mut io).expect("reconcile");

    assert_eq!(reconciled.rewritten, slots());
    assert_eq!(
        io.mutations[..MUTATIONS_PER_SLOT],
        ["write .selector.tmp", "rename .selector", "sync directory"]
    );
    for slot in slots() {
        check(Some(&selection), slot, selection.build, &mut FileSelectors).expect("started");
    }
}

#[test]
fn given_a_rename_without_sync_when_reconciling_should_retry_the_parent_sync() {
    let fixture = Fixture::new();
    let selection = fixture.selection(2, Digest::of(b"target"));
    let directories = fixture.directories();
    let mut first = FaultyIo::failing_at(2);
    assert!(reconcile(Some(&selection), &directories, &mut first).is_err());

    let mut retry = FaultyIo::failing_at(0);
    assert!(reconcile(Some(&selection), &directories, &mut retry).is_err());
    assert_eq!(retry.mutations, ["sync directory"]);
}

#[test]
fn given_a_crash_at_any_selector_write_when_reconciling_again_should_converge() {
    for fault in 0..usize::from(SLOTS) * MUTATIONS_PER_SLOT {
        let fixture = Fixture::new();
        let selection = fixture.selection(2, Digest::of(b"target"));

        let crashed = reconcile(
            Some(&selection),
            &fixture.directories(),
            &mut FaultyIo::failing_at(fault),
        );
        let gate_after_crash: Vec<bool> = slots()
            .into_iter()
            .map(|slot| check(Some(&selection), slot, selection.build, &mut FileSelectors).is_ok())
            .collect();
        let resumed = reconcile(Some(&selection), &fixture.directories(), &mut FileSelectors)
            .expect("resume");

        assert!(
            matches!(crashed, Err(SelectionError::Io { .. })),
            "fault {fault}: {crashed:?}"
        );
        let failed_slot = fault / MUTATIONS_PER_SLOT;
        for (index, started) in gate_after_crash.iter().enumerate() {
            if index < failed_slot {
                assert!(started, "fault {fault} closed the reconciled slot {index}");
            }
            if index > failed_slot {
                assert!(
                    !started,
                    "fault {fault} opened the unreconciled slot {index}"
                );
            }
        }
        assert_eq!(
            resumed.rewritten.len() + resumed.matched.len(),
            usize::from(SLOTS)
        );
        for slot in slots() {
            check(Some(&selection), slot, selection.build, &mut FileSelectors)
                .unwrap_or_else(|error| panic!("fault {fault}, {slot}: {error}"));
        }
        fixture.assert_no_temporary_files();
    }
}

#[test]
fn given_a_second_failure_during_reconciliation_when_retrying_should_keep_unreconciled_slots_stopped()
 {
    let fixture = Fixture::new();
    let older = fixture.selection(1, Digest::of(b"source"));
    let newer = fixture.selection(2, Digest::of(b"target"));
    let _: Reconciliation =
        reconcile(Some(&older), &fixture.directories(), &mut FileSelectors).expect("older");

    let first = reconcile(
        Some(&newer),
        &fixture.directories(),
        &mut FaultyIo::failing_at(1),
    );
    let second = reconcile(
        Some(&newer),
        &fixture.directories(),
        &mut FaultyIo::failing_at(MUTATIONS_PER_SLOT),
    );
    let gates: Vec<Result<(), SelectionError>> = slots()
        .into_iter()
        .map(|slot| check(Some(&newer), slot, newer.build, &mut FileSelectors))
        .collect();
    let old_build_gate = check(Some(&newer), NodeSlot(2), older.build, &mut FileSelectors);
    let third = reconcile(Some(&newer), &fixture.directories(), &mut FileSelectors).expect("third");

    assert!(matches!(first, Err(SelectionError::Io { .. })), "{first:?}");
    assert!(
        matches!(second, Err(SelectionError::Io { .. })),
        "{second:?}"
    );
    assert!(gates[0].is_ok(), "{:?}", gates[0]);
    assert!(
        matches!(
            gates[1],
            Err(SelectionError::Contradiction(Contradiction::SelectorStale(
                NodeSlot(1)
            )))
        ),
        "{:?}",
        gates[1]
    );
    assert!(
        matches!(
            old_build_gate,
            Err(SelectionError::Contradiction(
                Contradiction::BuildNotSelected { .. }
            ))
        ),
        "{old_build_gate:?}"
    );
    assert_eq!(third.matched, vec![NodeSlot(0)]);
    assert_eq!(third.rewritten, vec![NodeSlot(1), NodeSlot(2)]);
}

#[test]
fn given_a_changed_deployment_when_reconciling_should_refuse_before_writing() {
    let fixture = Fixture::new();
    let selection = fixture.selection(2, Digest::of(b"target"));
    let mut directories = fixture.directories();
    directories
        .get_mut(&NodeSlot(2))
        .expect("slot")
        .push("other");
    let mut io = FaultyIo::healthy();
    assert_eq!(
        check_directories(&selection.slots, &directories),
        Err(Contradiction::DeploymentChanged)
    );
    assert_eq!(
        check_directories(&selection.slots, &BTreeMap::new()),
        Err(Contradiction::DeploymentChanged)
    );
    assert!(check_directories(&selection.slots, &fixture.directories()).is_ok());
    assert!(reconcile(Some(&selection), &directories, &mut io).is_err());
    assert_eq!(io.mutations, Vec::<String>::new());
}

#[test]
fn given_a_selector_without_a_journal_record_when_reconciling_should_refuse() {
    let fixture = Fixture::new();
    let selection = fixture.selection(1, Digest::of(b"source"));
    let _: Reconciliation =
        reconcile(Some(&selection), &fixture.directories(), &mut FileSelectors).expect("write");

    let refused = reconcile(None, &fixture.directories(), &mut FileSelectors);
    let gate = check(None, NodeSlot(0), selection.build, &mut FileSelectors);

    assert!(
        matches!(
            refused,
            Err(SelectionError::Contradiction(
                Contradiction::SelectorWithoutRecord {
                    slot: NodeSlot(0),
                    ..
                }
            ))
        ),
        "{refused:?}"
    );
    assert!(gate.is_err(), "{gate:?}");
}

#[test]
fn given_a_newer_or_conflicting_selector_when_reconciling_should_refuse_without_writing() {
    let fixture = Fixture::new();
    let newer = fixture.selection(3, Digest::of(b"target"));
    let recorded = fixture.selection(2, Digest::of(b"source"));
    let other = Fixture::new();
    let conflicting = other.selection(2, Digest::of(b"other"));
    let _: Reconciliation =
        reconcile(Some(&newer), &fixture.directories(), &mut FileSelectors).expect("newer");

    let behind = reconcile(Some(&recorded), &fixture.directories(), &mut FileSelectors);
    let _: Reconciliation =
        reconcile(Some(&conflicting), &other.directories(), &mut FileSelectors).expect("write");
    let rebound = other.selection(2, Digest::of(b"source"));
    let conflict = reconcile(Some(&rebound), &other.directories(), &mut FileSelectors);

    assert!(
        matches!(
            behind,
            Err(SelectionError::Contradiction(
                Contradiction::NewerSelector {
                    found: 3,
                    recorded: 2,
                    ..
                }
            ))
        ),
        "{behind:?}"
    );
    assert!(
        matches!(
            conflict,
            Err(SelectionError::Contradiction(
                Contradiction::ConflictingSelector { epoch: 2, .. }
            ))
        ),
        "{conflict:?}"
    );
    check(Some(&newer), NodeSlot(0), newer.build, &mut FileSelectors).expect("untouched");
}

#[test]
fn given_a_lower_slot_behind_and_a_higher_slot_ahead_when_reconciling_should_refuse_without_writing_any_slot()
 {
    let fixture = Fixture::new();
    let older = fixture.selection(1, Digest::of(b"source"));
    let newer = fixture.selection(2, Digest::of(b"target"));
    let _: Reconciliation =
        reconcile(Some(&newer), &fixture.directories(), &mut FileSelectors).expect("epoch 2");

    // Tear slot 0's selector so it reads as absent while slots 1 and 2 hold epoch 2.
    let slot0_path = selector_path(&fixture.directories()[&NodeSlot(0)]);
    let torn = b"torn-selector-bytes";
    fs::write(&slot0_path, torn).expect("tear slot 0");
    let mut io = FaultyIo::healthy();

    let refused = reconcile(Some(&older), &fixture.directories(), &mut io);

    assert!(
        matches!(
            refused,
            Err(SelectionError::Contradiction(
                Contradiction::NewerSelector {
                    slot: NodeSlot(1),
                    found: 2,
                    recorded: 1,
                }
            ))
        ),
        "{refused:?}"
    );
    assert!(
        io.mutations.is_empty(),
        "refused reconcile mutated selectors: {:?}",
        io.mutations
    );
    assert_eq!(fs::read(&slot0_path).expect("slot 0 bytes"), torn);
    assert!(check(Some(&older), NodeSlot(0), older.build, &mut FileSelectors).is_err());

    // Also cover a lower slot behind and a higher slot conflicting on the same epoch.
    let conflict_fixture = Fixture::new();
    let first = conflict_fixture.selection(2, Digest::of(b"first"));
    let second = conflict_fixture.selection(2, Digest::of(b"second"));
    let _: Reconciliation = reconcile(
        Some(&first),
        &conflict_fixture.directories(),
        &mut FileSelectors,
    )
    .expect("first epoch 2");
    let conflict_slot0 = selector_path(&conflict_fixture.directories()[&NodeSlot(0)]);
    fs::remove_file(&conflict_slot0).expect("remove slot 0");
    let mut conflict_io = FaultyIo::healthy();

    let conflict = reconcile(
        Some(&second),
        &conflict_fixture.directories(),
        &mut conflict_io,
    );

    assert!(
        matches!(
            conflict,
            Err(SelectionError::Contradiction(
                Contradiction::ConflictingSelector {
                    slot: NodeSlot(1),
                    epoch: 2,
                }
            ))
        ),
        "{conflict:?}"
    );
    assert!(
        conflict_io.mutations.is_empty(),
        "conflicting reconcile mutated selectors: {:?}",
        conflict_io.mutations
    );
    assert!(!conflict_slot0.exists());
}

#[test]
fn given_a_torn_or_older_selector_when_reconciling_should_replace_it() {
    let fixture = Fixture::new();
    let older = fixture.selection(1, Digest::of(b"source"));
    let selection = fixture.selection(2, Digest::of(b"target"));
    let _: Reconciliation =
        reconcile(Some(&older), &fixture.directories(), &mut FileSelectors).expect("older");
    let torn = selector_path(&fixture.directory(NodeSlot(0)));
    let length = fs::metadata(&torn).expect("selector").len();
    OpenOptions::new()
        .write(true)
        .open(&torn)
        .expect("open")
        .set_len(length / 2)
        .expect("tear");

    let reconciled =
        reconcile(Some(&selection), &fixture.directories(), &mut FileSelectors).expect("reconcile");

    assert_eq!(reconciled.rewritten, slots());
    check(
        Some(&selection),
        NodeSlot(0),
        selection.build,
        &mut FileSelectors,
    )
    .expect("started");
}

#[test]
fn given_another_disk_under_a_slot_when_reconciling_or_starting_should_refuse() {
    let fixture = Fixture::new();
    let selection = fixture.selection(2, Digest::of(b"target"));
    let _: Reconciliation =
        reconcile(Some(&selection), &fixture.directories(), &mut FileSelectors).expect("write");
    write_identity(&fixture.directory(NodeSlot(1)), 1, 0xbad);
    let mut corrupt = identity_bytes(2, 3);
    corrupt[30] ^= 1;
    fs::write(
        fixture.directory(NodeSlot(2)).join(STORAGE_IDENTITY_FILE),
        corrupt,
    )
    .expect("write");

    let reconciled = reconcile(Some(&selection), &fixture.directories(), &mut FileSelectors);
    let replaced = check(
        Some(&selection),
        NodeSlot(1),
        selection.build,
        &mut FileSelectors,
    );
    let damaged = check(
        Some(&selection),
        NodeSlot(2),
        selection.build,
        &mut FileSelectors,
    );
    fs::remove_file(fixture.directory(NodeSlot(2)).join(STORAGE_IDENTITY_FILE)).expect("remove");
    let missing = check(
        Some(&selection),
        NodeSlot(2),
        selection.build,
        &mut FileSelectors,
    );

    assert!(
        matches!(
            reconciled,
            Err(SelectionError::Contradiction(Contradiction::RootChanged {
                slot: NodeSlot(1),
                ..
            }))
        ),
        "{reconciled:?}"
    );
    assert!(
        matches!(&replaced, Err(SelectionError::Contradiction(Contradiction::RootChanged { found, .. })) if found.disk == DiskIncarnation(0xbad)),
        "{replaced:?}"
    );
    assert!(
        matches!(damaged, Err(SelectionError::CorruptIdentity(_))),
        "{damaged:?}"
    );
    assert!(
        matches!(missing, Err(SelectionError::MissingIdentity(_))),
        "{missing:?}"
    );
}

fn assert_no_mutations(io: &FaultyIo) {
    assert!(
        io.mutations.is_empty(),
        "inspect wrote selectors: {:?}",
        io.mutations
    );
}

#[test]
fn given_a_selector_without_a_record_or_a_moved_directory_when_inspecting_should_report_without_writing()
 {
    // A selector exists but the journal records no selection.
    let orphan = Fixture::new();
    let recorded = orphan.selection(1, Digest::of(b"source"));
    let _: Reconciliation =
        reconcile(Some(&recorded), &orphan.directories(), &mut FileSelectors).expect("write");
    let mut orphan_io = FaultyIo::healthy();
    let without_record = inspect(None, &orphan.directories(), &mut orphan_io);
    assert!(
        matches!(
            without_record,
            Err(SelectionError::Contradiction(
                Contradiction::SelectorWithoutRecord {
                    slot: NodeSlot(0),
                    ..
                }
            ))
        ),
        "{without_record:?}"
    );
    assert_no_mutations(&orphan_io);

    // No selectors and no record inspects clean.
    let empty = Fixture::new();
    let mut empty_io = FaultyIo::healthy();
    inspect(None, &empty.directories(), &mut empty_io).expect("no selectors, no record");
    assert_no_mutations(&empty_io);

    // A relocated data directory.
    let moved = Fixture::new();
    let selection = moved.selection(2, Digest::of(b"target"));
    let mut directories = moved.directories();
    directories
        .get_mut(&NodeSlot(2))
        .expect("slot")
        .push("other");
    let mut moved_io = FaultyIo::healthy();
    let deployment = inspect(Some(&selection), &directories, &mut moved_io);
    assert!(
        matches!(
            deployment,
            Err(SelectionError::Contradiction(
                Contradiction::DeploymentChanged
            ))
        ),
        "{deployment:?}"
    );
    assert_no_mutations(&moved_io);
}

#[test]
fn given_a_changed_disk_or_newer_or_conflicting_selector_when_inspecting_should_report_without_writing()
 {
    // A disk under a slot reports another identity.
    let disk = Fixture::new();
    let disk_selection = disk.selection(2, Digest::of(b"target"));
    write_identity(&disk.directory(NodeSlot(1)), 1, 0xbad);
    let mut disk_io = FaultyIo::healthy();
    let root = inspect(Some(&disk_selection), &disk.directories(), &mut disk_io);
    assert!(
        matches!(
            &root,
            Err(SelectionError::Contradiction(Contradiction::RootChanged {
                slot: NodeSlot(1),
                found,
                ..
            })) if found.disk == DiskIncarnation(0xbad)
        ),
        "{root:?}"
    );
    assert_no_mutations(&disk_io);

    // A selector of a newer epoch than the inspected selection.
    let newer_fixture = Fixture::new();
    let newer = newer_fixture.selection(3, Digest::of(b"target"));
    let older = newer_fixture.selection(2, Digest::of(b"source"));
    let _: Reconciliation = reconcile(
        Some(&newer),
        &newer_fixture.directories(),
        &mut FileSelectors,
    )
    .expect("newer");
    let mut newer_io = FaultyIo::healthy();
    let behind = inspect(Some(&older), &newer_fixture.directories(), &mut newer_io);
    assert!(
        matches!(
            behind,
            Err(SelectionError::Contradiction(
                Contradiction::NewerSelector {
                    found: 3,
                    recorded: 2,
                    ..
                }
            ))
        ),
        "{behind:?}"
    );
    assert_no_mutations(&newer_io);

    // A selector of the same epoch naming another selection.
    let conflict_fixture = Fixture::new();
    let first = conflict_fixture.selection(2, Digest::of(b"first"));
    let second = conflict_fixture.selection(2, Digest::of(b"second"));
    let _: Reconciliation = reconcile(
        Some(&first),
        &conflict_fixture.directories(),
        &mut FileSelectors,
    )
    .expect("first");
    let mut conflict_io = FaultyIo::healthy();
    let conflict = inspect(
        Some(&second),
        &conflict_fixture.directories(),
        &mut conflict_io,
    );
    assert!(
        matches!(
            conflict,
            Err(SelectionError::Contradiction(
                Contradiction::ConflictingSelector { epoch: 2, .. }
            ))
        ),
        "{conflict:?}"
    );
    assert_no_mutations(&conflict_io);
}

#[test]
fn given_torn_older_matching_or_damaged_state_when_inspecting_should_pass_or_report_the_disk() {
    let fixture = Fixture::new();
    let older = fixture.selection(1, Digest::of(b"source"));
    let selection = fixture.selection(2, Digest::of(b"target"));
    let _: Reconciliation =
        reconcile(Some(&older), &fixture.directories(), &mut FileSelectors).expect("older");

    // A matching selector inspects clean.
    let mut matched_io = FaultyIo::healthy();
    inspect(Some(&older), &fixture.directories(), &mut matched_io).expect("matching");
    assert_no_mutations(&matched_io);

    // An older selector is replaceable, not a contradiction.
    let mut older_io = FaultyIo::healthy();
    inspect(Some(&selection), &fixture.directories(), &mut older_io).expect("older selector");
    assert_no_mutations(&older_io);

    // A torn selector reads as absent and is left untouched.
    let torn = selector_path(&fixture.directory(NodeSlot(0)));
    let bytes = b"torn-selector-bytes";
    fs::write(&torn, bytes).expect("tear");
    let mut torn_io = FaultyIo::healthy();
    inspect(Some(&selection), &fixture.directories(), &mut torn_io).expect("torn selector");
    assert_no_mutations(&torn_io);
    assert_eq!(fs::read(&torn).expect("torn bytes"), bytes);

    // A corrupt identity under a slot reports the disk fault.
    let mut corrupt = identity_bytes(1, 2);
    corrupt[30] ^= 1;
    fs::write(
        fixture.directory(NodeSlot(1)).join(STORAGE_IDENTITY_FILE),
        corrupt,
    )
    .expect("corrupt");
    let mut corrupt_io = FaultyIo::healthy();
    let damaged = inspect(Some(&selection), &fixture.directories(), &mut corrupt_io);
    assert!(
        matches!(damaged, Err(SelectionError::CorruptIdentity(_))),
        "{damaged:?}"
    );
    assert_no_mutations(&corrupt_io);

    // A missing identity reports the disk fault.
    fs::remove_file(fixture.directory(NodeSlot(1)).join(STORAGE_IDENTITY_FILE)).expect("remove");
    let mut missing_io = FaultyIo::healthy();
    let missing = inspect(Some(&selection), &fixture.directories(), &mut missing_io);
    assert!(
        matches!(missing, Err(SelectionError::MissingIdentity(_))),
        "{missing:?}"
    );
    assert_no_mutations(&missing_io);
}

struct Fixture {
    root: TempDir,
}

/// Fails the `fail_at`th mutation, leaving half a file behind when it is a write.
struct FaultyIo {
    fail_at: Option<usize>,
    mutations: Vec<String>,
}

impl Fixture {
    fn new() -> Self {
        let root = TempDir::new().expect("root");
        let fixture = Self { root };
        for slot in slots() {
            let directory = fixture.directory(slot);
            fs::create_dir_all(&directory).expect("data directory");
            write_identity(&directory, slot.0, u128::from(slot.0) + 1);
        }
        fixture
    }

    fn directory(&self, slot: NodeSlot) -> PathBuf {
        self.root.path().join(format!("node-{}", slot.0))
    }

    fn directories(&self) -> BTreeMap<NodeSlot, PathBuf> {
        slots()
            .into_iter()
            .map(|slot| (slot, self.directory(slot)))
            .collect()
    }

    fn selection(&self, epoch: u64, build: Digest) -> Selection {
        Selection {
            epoch: SelectionEpoch(epoch),
            plan: PlanGeneration(epoch),
            disks: DiskSet::Original,
            build,
            slots: slots()
                .into_iter()
                .map(|slot| {
                    (
                        slot,
                        SlotSelection {
                            data_directory: self.directory(slot),
                            root: RootIdentity {
                                cluster: CLUSTER,
                                node: slot.0,
                                disk: DiskIncarnation(u128::from(slot.0) + 1),
                            },
                            configuration: Digest::of(b"configuration"),
                        },
                    )
                })
                .collect(),
        }
    }

    fn assert_no_temporary_files(&self) {
        let leftovers: Vec<_> = fs::read_dir(self.root.path())
            .expect("list")
            .filter_map(Result::ok)
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .filter(|name| name.ends_with(TEMPORARY_SUFFIX))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
    }
}

impl FaultyIo {
    const fn healthy() -> Self {
        Self {
            fail_at: None,
            mutations: Vec::new(),
        }
    }

    const fn failing_at(mutation: usize) -> Self {
        Self {
            fail_at: Some(mutation),
            mutations: Vec::new(),
        }
    }

    fn record(&mut self, operation: String) -> io::Result<()> {
        let failing = self.fail_at == Some(self.mutations.len());
        self.mutations.push(operation);
        if failing {
            Err(io::Error::other("injected crash"))
        } else {
            Ok(())
        }
    }
}

impl SelectorIo for FaultyIo {
    fn read(&mut self, path: &Path) -> io::Result<Option<Vec<u8>>> {
        FileSelectors.read(path)
    }

    fn write_synced(&mut self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        let suffix = suffix_of(path);
        if let Err(error) = self.record(format!("write {suffix}")) {
            fs::write(path, &bytes[..bytes.len() / 2])?;
            return Err(error);
        }
        FileSelectors.write_synced(path, bytes)
    }

    fn rename(&mut self, from: &Path, to: &Path) -> io::Result<()> {
        self.record(format!("rename {}", suffix_of(to)))?;
        FileSelectors.rename(from, to)
    }

    fn sync_directory(&mut self, directory: &Path) -> io::Result<()> {
        self.record("sync directory".to_owned())?;
        FileSelectors.sync_directory(directory)
    }

    fn remove(&mut self, path: &Path) -> io::Result<()> {
        self.record(format!("remove {}", suffix_of(path)))?;
        FileSelectors.remove(path)
    }
}

fn slots() -> Vec<NodeSlot> {
    (0..SLOTS).map(NodeSlot).collect()
}

fn suffix_of(path: &Path) -> String {
    let name = path
        .file_name()
        .map_or_else(String::new, |name| name.to_string_lossy().into_owned());
    name.find('.')
        .map_or_else(String::new, |dot| name[dot..].to_owned())
}

fn write_identity(directory: &Path, node: u8, disk: u128) {
    fs::write(
        directory.join(STORAGE_IDENTITY_FILE),
        identity_bytes(node, disk),
    )
    .expect("identity");
}

fn identity_bytes(node: u8, disk: u128) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(IDENTITY_LENGTH);
    bytes.extend_from_slice(&IDENTITY_MAGIC.to_le_bytes());
    bytes.extend_from_slice(&IDENTITY_VERSION.to_le_bytes());
    bytes.extend_from_slice(&CLUSTER.to_le_bytes());
    bytes.push(node);
    bytes.extend_from_slice(&disk.to_le_bytes());
    let checksum = calculate_checksum(&bytes);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    bytes
}

#[test]
fn given_a_changed_launch_when_authorizing_a_start_should_refuse_configuration_drift() {
    let fixture = Fixture::new();
    let selection = fixture.selection(2, Digest::of(b"target"));
    let _outcome = reconcile(Some(&selection), &fixture.directories(), &mut FileSelectors).unwrap();
    let slot = NodeSlot(1);
    let error = selection
        .check_launch(
            slot,
            selection.build,
            Digest::of(b"other config"),
            &mut FileSelectors,
        )
        .unwrap_err();
    assert!(
        matches!(error,SelectionError::Contradiction(Contradiction::ConfigurationChanged(changed)) if changed==slot)
    );
    selection
        .check_launch(
            slot,
            selection.build,
            selection.slots[&slot].configuration,
            &mut FileSelectors,
        )
        .unwrap();
}

#[cfg(target_os = "linux")]
mod completed_roll {
    use super::*;
    use crate::catalog::candidate_identity;
    use crate::cluster_control::{ReleaseState, RequestKey};
    use crate::ids::BootIdentity;
    use crate::journal::{
        ControlJournal, ExpectedPrior, IntendedEffect, JournalEntry, StepIntent, StepNumber,
        StepOutcome, StepTarget,
    };
    use crate::release::ActivationLevel;
    use crate::restart::CoordinatedPlan;
    use crate::rolling::RollingPlan;
    use crate::supervisor::{
        KernelBoot, ProcessId, ProcessIdentity, SelectedExecutable, SlotLaunch, StartTicks,
        Supervisor,
    };

    const INITIAL: ReleaseState = ReleaseState {
        activation_level: ActivationLevel(1),
        pending_activation: None,
        replica_auth: false,
    };

    #[test]
    fn given_a_completed_roll_when_a_process_exited_before_selection_should_recover_from_started_entries()
     {
        let fixture = Fixture::new();
        let selection = fixture.selection(1, Digest::of(b"old"));
        let path = fixture.root.path().join("coordinated");
        let (mut owner, _) = ControlJournal::<CoordinatedPlan>::open(&path).unwrap();
        let mut state = owner.state().clone();
        state.selection = Some(selection.clone());
        owner.publish_checkpoint(state).unwrap();

        let build = Digest::of(b"selected");
        let identity = candidate_identity().unwrap();
        let executable = fixture.root.path().join("server");
        let launch = |slot| SlotLaunch {
            slot,
            executable: executable.clone(),
            data_directory: fixture.directory(slot),
            configuration: None,
            arguments: Vec::new(),
            environment: BTreeMap::new(),
            working_directory: fixture.directory(slot),
            log_file: fixture.root.path().join("log"),
        };
        let supervisor = Supervisor::new(slots().into_iter().map(launch)).unwrap();
        let roll = RollingPlan {
            release_state: INITIAL,
            lifetime: Some(crate::ids::ClusterLifetime(1)),
            selection_epoch: Some(selection.epoch),
            id: None,
            source: identity.key.clone(),
            target: SelectedExecutable {
                path: executable,
                digest: build,
                identity,
            },
            order: slots(),
            voters: slots().into_iter().collect(),
            disks: selection
                .slots
                .iter()
                .map(|(slot, choice)| (*slot, choice.root.disk))
                .collect(),
            processes: BTreeMap::new(),
        };
        let (mut journal, _) = ControlJournal::open(&fixture.root.path().join("rolling")).unwrap();
        let generation = journal.accept_plan(Digest::of(b"plan"), roll).unwrap();
        for slot in slots() {
            let step = StepNumber(u64::from(slot.0) + 1);
            let process = ProcessIdentity {
                slot,
                pid: ProcessId(u32::from(slot.0) + 1),
                start: StartTicks(1),
                kernel_boot: KernelBoot(1),
                boot: BootIdentity(u128::from(step.0)),
                executable: build,
                configuration: Digest::of(b"new"),
            };
            let _intent = journal
                .append(JournalEntry::StepIntended(StepIntent {
                    generation,
                    step,
                    request: RequestKey(u128::from(step.0)),
                    expected: ExpectedPrior::default(),
                    target: StepTarget {
                        slot,
                        disk: selection.slots[&slot].root.disk,
                        boot: None,
                    },
                    effect: IntendedEffect::StartProcess { executable: build },
                }))
                .unwrap();
            let _result = journal
                .append(JournalEntry::StepFinished {
                    generation,
                    step,
                    outcome: StepOutcome::Started {
                        process,
                        reconciled: false,
                    },
                })
                .unwrap();
        }
        let _done = journal
            .append(JournalEntry::PlanCompleted { generation })
            .unwrap();
        let finished = journal.state().latest_plan().unwrap();
        owner.record_roll(finished, &supervisor).unwrap();
        owner.record_roll(finished, &supervisor).unwrap();
        let selected = owner.state().selection.clone().unwrap();
        assert_eq!(selected.epoch, SelectionEpoch(2));
        for slot in slots() {
            selected
                .check_launch(slot, build, Digest::of(b"new"), &mut FileSelectors)
                .unwrap();
        }
        let mut next = owner.state().pruned();
        let mut newer = fixture.selection(3, Digest::of(b"new coordinated restart"));
        newer.plan = PlanGeneration(2);
        next.selection = Some(newer.clone());
        owner.publish_checkpoint(next).unwrap();
        assert!(owner.record_roll(finished, &supervisor).is_err());
        assert_eq!(owner.state().selection.as_ref(), Some(&newer));
    }
}
