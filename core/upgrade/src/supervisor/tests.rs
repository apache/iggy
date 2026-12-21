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
use crate::catalog::candidate_identity;
#[cfg(target_os = "linux")]
use crate::catalog::historical_identities;
use crate::release::ReportedIdentity;
#[cfg(target_os = "linux")]
use rustix::process::Gid;
use std::os::unix::fs::PermissionsExt;
#[cfg(target_os = "linux")]
use std::process::ExitStatus;
use tempfile::TempDir;

const SHELL: &str = "/bin/sh";
const SLEEP_SCRIPT: &str = "(cd / && exec sleep 600) & pid=$!; trap 'kill $pid 2>/dev/null; wait $pid; exit 0' TERM INT; wait $pid";
const TEXT_BUSY: i32 = 26;

fn sleep_arguments() -> Vec<String> {
    vec!["-c".to_owned(), SLEEP_SCRIPT.to_owned()]
}

#[cfg(target_os = "linux")]
#[test]
fn given_a_configured_slot_when_starting_should_prove_the_process_and_stop_it_gracefully() {
    let root = TempDir::new().expect("root");
    let mut supervisor = supervisor(root.path(), &[1]);
    let expected = digest_file(Path::new(SHELL)).expect("digest");

    let started = supervisor
        .start(NodeSlot(1), Path::new(SHELL), expected)
        .expect("start");
    let occupants = supervisor.occupants(NodeSlot(1)).expect("occupants");
    let launch = supervisor.launch(NodeSlot(1)).unwrap();
    verify_inherited_lease(launch, &started).unwrap();
    for stale in [
        ProcessIdentity {
            start: StartTicks(started.start.0 + 1),
            ..started
        },
        ProcessIdentity {
            kernel_boot: KernelBoot(0),
            ..started
        },
    ] {
        assert!(verify_inherited_lease(launch, &stale).is_err());
    }
    let report = supervisor
        .stop(&started, Duration::from_secs(10))
        .expect("stop");

    assert_eq!(started.executable, expected);
    assert_eq!(
        started.configuration,
        supervisor
            .configuration_digest(NodeSlot(1))
            .expect("configuration")
    );
    assert_eq!(started.kernel_boot, kernel_boot().expect("kernel boot"));
    assert_eq!(
        started.boot,
        boot_identity(started.kernel_boot, started.pid, started.start)
    );
    assert_eq!(occupants, vec![started]);
    assert!(!report.forced);
    assert_eq!(
        supervisor.probe(&started).expect("probe"),
        ProcessState::Exited
    );
    assert!(
        supervisor
            .occupants(NodeSlot(1))
            .expect("occupants")
            .is_empty(),
        "the volume is free"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn given_a_recorded_lifetime_that_no_longer_matches_when_stopping_should_never_signal_the_occupant()
{
    let root = TempDir::new().expect("root");
    let mut supervisor = supervisor(root.path(), &[1]);
    let expected = digest_file(Path::new(SHELL)).expect("digest");
    let running = supervisor
        .start(NodeSlot(1), Path::new(SHELL), expected)
        .expect("start");
    let reused_pid = ProcessIdentity {
        start: StartTicks(running.start.0.saturating_sub(1)),
        boot: boot_identity(
            running.kernel_boot,
            running.pid,
            StartTicks(running.start.0.saturating_sub(1)),
        ),
        ..running
    };
    let other_machine_boot = ProcessIdentity {
        kernel_boot: KernelBoot(running.kernel_boot.0 ^ 1),
        boot: BootIdentity(running.boot.0 ^ 1),
        ..running
    };

    let stale = supervisor.signal_stop(&reused_pid).expect("stale stop");
    let rebooted = supervisor.kill(&other_machine_boot).expect("stale kill");

    assert_eq!(stale, ProcessState::Exited);
    assert_eq!(rebooted, ProcessState::Exited);
    assert_eq!(
        supervisor.probe(&running).expect("probe"),
        ProcessState::Running
    );
    let _: StopReport = supervisor
        .stop(&running, Duration::from_secs(10))
        .expect("stop");
}

#[cfg(target_os = "linux")]
#[test]
fn given_a_new_supervisor_after_a_lost_stop_reply_when_reconciling_should_prove_the_lifetime_again()
{
    let root = TempDir::new().expect("root");
    let mut first = supervisor(root.path(), &[1]);
    let expected = digest_file(Path::new(SHELL)).expect("digest");
    let running = first
        .start(NodeSlot(1), Path::new(SHELL), expected)
        .expect("start");
    let mut restarted = supervisor(root.path(), &[1]);

    let adopted = restarted.probe(&running).expect("probe");
    let report = restarted
        .stop(&running, Duration::from_secs(10))
        .expect("stop");
    let after = restarted.probe(&running).expect("probe again");

    assert_eq!(adopted, ProcessState::Running);
    assert!(!report.forced);
    assert_eq!(after, ProcessState::Exited);
    assert!(
        first
            .wait_exit(&running, Duration::from_secs(10))
            .expect("reap")
    );
    assert!(
        restarted
            .occupants(NodeSlot(1))
            .expect("occupants")
            .is_empty(),
        "the volume is free"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn given_another_executable_or_a_held_volume_when_starting_should_refuse_before_any_spawn() {
    let root = TempDir::new().expect("root");
    let mut supervisor = supervisor(root.path(), &[1]);
    let expected = digest_file(Path::new(SHELL)).expect("digest");
    let volume = supervisor
        .launch(NodeSlot(1))
        .expect("launch")
        .data_directory
        .clone();
    let mut foreign = Command::new("/bin/sleep")
        .arg("600")
        .current_dir(&volume)
        .spawn()
        .expect("foreign process");
    let foreign_pid = foreign.id();

    let held = supervisor.start(NodeSlot(1), Path::new(SHELL), expected);
    foreign.kill().expect("kill foreign");
    let _: ExitStatus = foreign.wait().expect("reap foreign");

    assert!(
        matches!(&held, Err(SupervisorError::VolumeHeld { pids, .. }) if pids.contains(&foreign_pid)),
        "{held:?}"
    );
    let mismatch = supervisor.start(NodeSlot(1), Path::new(SHELL), Digest::of(b"another build"));
    assert!(
        matches!(mismatch, Err(SupervisorError::ExecutableMismatch { .. })),
        "{mismatch:?}"
    );
    assert!(
        supervisor
            .occupants(NodeSlot(1))
            .expect("occupants")
            .is_empty(),
        "the volume is free"
    );
}

#[test]
fn given_an_executable_that_reports_the_right_build_when_its_bytes_differ_should_be_caught_by_the_digest()
 {
    let root = TempDir::new().expect("root");
    let reported = serde_json::to_string(&reported_candidate()).expect("identity");
    let selected = script(root.path(), "selected", &reported, "");
    let impostor = script(root.path(), "impostor", &reported, "# another build\n");

    let selected_identity = identify(&selected);
    let impostor_identity = identify(&impostor);

    assert_eq!(
        selected_identity.release,
        candidate_identity().expect("candidate")
    );
    assert_eq!(impostor_identity.release, selected_identity.release);
    assert_ne!(impostor_identity.digest, selected_identity.digest);
}

#[test]
fn given_an_executable_without_a_build_identity_when_identifying_should_refuse() {
    let root = TempDir::new().expect("root");
    let silent = script(root.path(), "silent", "not an identity", "");

    let refused = loop {
        match Supervisor::executable_identity(&silent) {
            Err(SupervisorError::Spawn { source, .. })
                if source.raw_os_error() == Some(TEXT_BUSY) => {}
            other => break other,
        }
    };

    assert!(
        matches!(refused, Err(SupervisorError::BuildIdentity { .. })),
        "{refused:?}"
    );
}

#[test]
fn given_nested_or_relative_paths_when_configuring_should_refuse() {
    let root = TempDir::new().expect("root");
    let outer = launch(root.path(), 1);
    let inner = SlotLaunch {
        slot: NodeSlot(2),
        data_directory: outer.data_directory.join("nested"),
        ..launch(root.path(), 2)
    };
    let relative = SlotLaunch {
        executable: PathBuf::from("sleep"),
        ..launch(root.path(), 3)
    };

    fs::create_dir_all(&inner.data_directory).unwrap();
    let nested = Supervisor::new([outer, inner]);
    let unanchored = Supervisor::new([relative]);

    assert!(
        matches!(nested, Err(SupervisorError::OverlappingVolumes { .. })),
        "{nested:?}"
    );
    assert!(
        matches!(unanchored, Err(SupervisorError::NotAbsolute(_))),
        "{unanchored:?}"
    );
}

#[cfg(not(target_os = "linux"))]
#[test]
fn given_a_non_linux_host_when_creating_a_supervisor_should_refuse_process_control() {
    assert!(matches!(
        Supervisor::new([]),
        Err(SupervisorError::Io { source, .. }) if source.kind() == io::ErrorKind::Unsupported
    ));
}

#[cfg(target_os = "linux")]
fn supervisor(root: &Path, slots: &[u8]) -> Supervisor {
    Supervisor::new(slots.iter().map(|slot| launch(root, *slot))).expect("supervisor")
}

fn launch(root: &Path, slot: u8) -> SlotLaunch {
    let data_directory = root.join(format!("node-{slot}"));
    fs::create_dir_all(&data_directory).expect("data directory");
    SlotLaunch {
        slot: NodeSlot(slot),
        executable: PathBuf::from(SHELL),
        data_directory: data_directory.clone(),
        configuration: None,
        arguments: sleep_arguments(),
        environment: BTreeMap::from([(
            "IGGY_PATH".to_owned(),
            data_directory.display().to_string(),
        )]),
        working_directory: data_directory,
        log_file: root.join(format!("node-{slot}.log")),
    }
}

fn reported_candidate() -> ReportedIdentity {
    let candidate = candidate_identity().expect("candidate");
    ReportedIdentity {
        format: 3,
        server: candidate.key.server.to_string(),
        replica_wire_revision: candidate.key.wire.0,
        protocol_minimum: candidate.protocol.minimum,
        protocol_maximum: candidate.protocol.maximum,
        storage_marker: candidate.storage_marker.0,
        snapshot_min_readable: candidate.snapshots.min_readable,
        snapshot_written: candidate.snapshots.written,
        snapshot_activated: candidate.snapshots.activated,
        snapshot_migration: candidate.snapshots.migration,
        checkpoint_min_readable: candidate.checkpoints.min_readable,
        checkpoint_written: candidate.checkpoints.written,
        checkpoint_activated: candidate.checkpoints.activated,
        checkpoint_linked: candidate.checkpoints.linked,
        compatible_releases: candidate.compatible_releases.clone(),
        activation_level: candidate.activation_level.0,
        client_table_magic: candidate.client_table_magic,
        state_manifest_magic: candidate.state_manifest_magic,
        exporter: candidate.exporter,
        importer: candidate.importer,
    }
}

/// An executable shell script that prints `line` for any argument.
fn script(directory: &Path, name: &str, line: &str, extra: &str) -> PathBuf {
    let path = directory.join(name);
    fs::write(
        &path,
        format!("#!/bin/sh\n{extra}printf '%s\\n' '{line}'\n"),
    )
    .expect("script");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("permissions");
    path
}

/// The identity of `path`, retried while a concurrent fork still holds its write descriptor.
fn identify(path: &Path) -> ExecutableIdentity {
    loop {
        match Supervisor::executable_identity(path) {
            Err(SupervisorError::Spawn { source, .. })
                if source.raw_os_error() == Some(TEXT_BUSY) => {}
            other => return other.expect("identity"),
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn given_an_unreaped_server_when_checking_volume_holders_should_ignore_its_closed_descriptors() {
    let root = TempDir::new().expect("root");
    let supervisor = supervisor(root.path(), &[1]);
    let executable = root.path().join("iggy-server");
    let _: u64 = fs::copy(SHELL, &executable).expect("executable");
    let mut child = Command::new(&executable)
        .args(sleep_arguments())
        .spawn()
        .expect("child");
    let pid = ProcessId(child.id());
    let descriptor = pidfd_of(pid).expect("pidfd");
    let live = inaccessible_server(pid, Path::new(SHELL));
    child.kill().expect("kill");
    assert!(wait_readable(&descriptor, Duration::from_secs(10), pid).expect("exit"));
    let zombie = inaccessible_server(pid, Path::new(SHELL));
    let holders = supervisor.volume_holders(NodeSlot(1));
    let _: ExitStatus = child.wait().expect("reap");
    assert!(live.expect("live server must block"));
    assert!(!zombie.expect("zombie must not block"));
    assert_eq!(holders.expect("holders"), Vec::<ProcessId>::new());
}

#[cfg(target_os = "linux")]
#[test]
fn given_an_unlisted_iggy_setting_when_observing_a_running_launch_should_refuse_drift() {
    let root = TempDir::new().expect("root");
    let desired = launch(root.path(), 1);
    let mut actual = desired.clone();
    let _extra = actual
        .environment
        .insert("IGGY_CLUSTER_ENABLED".to_owned(), "true".to_owned());
    let mut supervisor = Supervisor::new([actual]).expect("supervisor");
    let running = supervisor
        .start(
            NodeSlot(1),
            Path::new(SHELL),
            digest_file(Path::new(SHELL)).expect("digest"),
        )
        .expect("start");
    let observed = observed_configuration(&desired, running.pid).expect("observation");
    let _report = supervisor
        .stop(&running, Duration::from_secs(10))
        .expect("stop");
    assert_eq!(observed, None);
}

#[test]
fn given_rotated_encryption_keys_when_digesting_a_launch_should_omit_their_values() {
    let root = TempDir::new().expect("root");
    let mut settings = launch(root.path(), 1);
    let first = Supervisor::launch_digest(&settings).expect("first");
    for name in ["IGGY_ENCRYPTION_KEY", "IGGY_ENCRYPTION_PREVIOUS_KEYS"] {
        let _prior = settings
            .environment
            .insert(name.to_owned(), "ignored".to_owned());
        assert_eq!(
            Supervisor::launch_digest(&settings).expect("rotated"),
            first
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn given_a_foreign_holder_when_observing_the_volume_should_name_its_pid_and_command() {
    let root = TempDir::new().expect("root");
    let supervisor = supervisor(root.path(), &[1]);
    let launch = supervisor.launch(NodeSlot(1)).expect("launch");
    let mut foreign = Command::new("/bin/sleep")
        .arg("10")
        .current_dir(&launch.data_directory)
        .spawn()
        .expect("child");
    let pid = foreign.id();
    let result = supervisor.occupants(NodeSlot(1));
    foreign.kill().expect("kill");
    let _exit = foreign.wait().expect("reap");
    assert!(
        matches!(result,Err(SupervisorError::ForeignOccupant {pid: holder, ref command, ..}) if holder==pid && command=="sleep"),
        "{result:?}"
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn given_a_held_lease_when_starting_should_refuse_before_running_the_identity_probe() {
    let root = TempDir::new().expect("root");
    let supervisor = supervisor(root.path(), &[1]);
    let launch = supervisor.launch(NodeSlot(1)).expect("launch");
    let _lease = lock_volume(launch, NodeSlot(1)).expect("lease");
    let path = root.path().join("unreadable");
    let selected = SelectedExecutable {
        path,
        digest: Digest::of(b"missing"),
        identity: candidate_identity().expect("identity"),
    };
    let mut executor = LocalExecutor::new(
        supervisor,
        Duration::from_secs(2),
        Duration::from_millis(10),
    );
    let refused = executor
        .start(
            NodeSlot(1),
            &selected,
            Digest::of(b"launch"),
            DiskIncarnation(1),
        )
        .await;
    assert!(
        matches!(
            refused,
            Err(ExecutorError::Refused {
                kind: ExecutorRefusal::VolumeHeld,
                ..
            })
        ),
        "{refused:?}"
    );
}

#[test]
fn given_resource_exhaustion_or_a_failed_stop_when_classifying_should_preserve_recovery_advice() {
    for code in [
        rustix::io::Errno::MFILE,
        rustix::io::Errno::NFILE,
        rustix::io::Errno::NOMEM,
    ] {
        let error = SupervisorError::Wait {
            pid: 123,
            source: code.into(),
        };
        assert!(matches!(
            ExecutorError::from(error),
            ExecutorError::Uncertain(_)
        ));
    }
    let failure = SupervisorError::StopFailed {
        slot: NodeSlot(1),
        pid: 123,
    };
    assert!(matches!(
        ExecutorError::from(failure),
        ExecutorError::Refused {
            kind: ExecutorRefusal::StopFailed,
            ..
        }
    ));
}

#[test]
fn given_large_probe_output_or_a_descendant_with_stdout_when_reading_should_finish_before_the_deadline()
 {
    let root = TempDir::new().expect("root");
    let reported = serde_json::to_string(&reported_candidate()).expect("report");
    for extra in [
        "head -c 131072 /dev/zero | tr '\\0' 'x'\necho\n",
        "sleep 3 &\n",
    ] {
        let path = script(root.path(), "probe", &reported, extra);
        let start = Instant::now();
        let data = identify(&path);
        assert_eq!(data.release, candidate_identity().expect("identity"));
        assert!(start.elapsed() < Duration::from_secs(3));
    }
}

#[test]
fn given_a_silent_probe_when_the_deadline_expires_should_kill_and_reap_the_child() {
    let root = TempDir::new().expect("root");
    let path = script(root.path(), "silent", "", "exec sleep 10\n");
    let result = loop {
        match Supervisor::report_identity(&path, None, Duration::from_millis(100)) {
            Err(SupervisorError::Spawn { source, .. })
                if source.raw_os_error() == Some(TEXT_BUSY) => {}
            other => break other,
        }
    };
    assert!(
        matches!(
            result,
            Err(SupervisorError::BuildIdentity {
                detail: BuildIdentityError::Timeout,
                ..
            })
        ),
        "{result:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn given_a_destructive_flag_when_configuring_the_supervisor_should_refuse_the_launch() {
    let root = TempDir::new().unwrap();
    for arguments in [
        &["-f"][..],
        &["--fresh"],
        &["--lost-voter", "2"],
        &["--lost-voter=2"],
    ] {
        let mut settings = launch(root.path(), 1);
        settings
            .arguments
            .extend(arguments.iter().map(|arg| (*arg).to_owned()));
        assert!(
            matches!(
                Supervisor::new([settings]),
                Err(SupervisorError::FreshStart(_) | SupervisorError::LostVoter(_))
            ),
            "{arguments:?}"
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn given_two_config_paths_when_observing_the_process_should_refuse_the_substitution() {
    let root = TempDir::new().unwrap();
    let mut desired = launch(root.path(), 1);
    let mut actual = desired.clone();
    for (settings, name) in [(&mut desired, "expected"), (&mut actual, "running")] {
        let path = root.path().join(name);
        fs::write(&path, "same contents").unwrap();
        let _old = settings
            .environment
            .insert("IGGY_CONFIG_PATH".into(), path.display().to_string());
        settings.configuration = Some(path);
    }
    let mut supervisor = Supervisor::new([actual]).unwrap();
    let running = supervisor
        .start(
            NodeSlot(1),
            Path::new(SHELL),
            digest_file(Path::new(SHELL)).unwrap(),
        )
        .unwrap();
    let observed = observed_configuration(&desired, running.pid).unwrap();
    let _report = supervisor.stop(&running, Duration::from_secs(10)).unwrap();
    assert_eq!(observed, None);
}

#[cfg(target_os = "linux")]
#[test]
fn given_changed_launch_arguments_or_a_missing_disk_when_starting_should_refuse_before_spawn() {
    let root = TempDir::new().unwrap();
    let mut settings = launch(root.path(), 1);
    let configuration = Supervisor::launch_digest(&settings).unwrap();
    settings.arguments.push("changed".into());
    let reported = serde_json::to_string(&reported_candidate()).unwrap();
    let selected = identify(&script(root.path(), "selected", &reported, ""));
    let supervisor = Supervisor::new([settings]).unwrap();
    let start = |expected| {
        supervisor.start_process(
            NodeSlot(1),
            &selected.path,
            selected.digest,
            Some(PlannedLaunch {
                identity: &selected.release,
                timeout: Duration::from_secs(3),
                configuration: expected,
                disk: DiskIncarnation(40),
            }),
        )
    };
    assert!(matches!(
        start(configuration),
        Err(SupervisorError::ConfigurationChanged(NodeSlot(1)))
    ));
    let current = supervisor.configuration_digest(NodeSlot(1)).unwrap();
    assert!(matches!(
        start(current),
        Err(SupervisorError::DiskIdentity(
            SelectionError::MissingIdentity(_)
        ))
    ));
}

#[cfg(target_os = "linux")]
#[test]
fn given_no_declared_path_when_starting_should_pin_the_disk_and_recover_its_identity() {
    let root = TempDir::new().unwrap();
    let mut launch = launch(root.path(), 1);
    launch.environment.clear();
    let expected = format!("IGGY_PATH={}", launch.data_directory.display());
    let mut supervisor = Supervisor::new([launch.clone()]).unwrap();
    let running = supervisor
        .start(
            launch.slot,
            &launch.executable,
            digest_file(&launch.executable).unwrap(),
        )
        .unwrap();
    let vars = fs::read(proc_path(running.pid, "environ")).unwrap();
    let occupants = Supervisor::new([launch]).unwrap().occupants(running.slot);
    let _stop = supervisor.stop(&running, Duration::from_secs(5)).unwrap();
    assert!(
        vars.split(|byte| *byte == 0)
            .any(|entry| entry == expected.as_bytes())
    );
    assert_eq!(occupants.unwrap(), [running]);
}

#[test]
fn given_implicit_launch_files_when_digesting_should_detect_effective_nonsecret_changes() {
    let root = TempDir::new().unwrap();
    let launch = launch(root.path(), 1);
    let digest = || Supervisor::launch_digest(&launch).unwrap();
    let original = digest();
    let directory = root.path().join("core/server");
    fs::create_dir_all(&directory).unwrap();
    let config = directory.join("config.toml");
    fs::write(&config, "path='one'").unwrap();
    let configured = digest();
    assert_ne!(original, configured);
    fs::write(&config, "path='two'").unwrap();
    assert_ne!(configured, digest());
    let file = root.path().join(".env");
    fs::write(
        &file,
        "IGGY_TIERED_STORAGE_PATH=/data\nIGGY_ROOT_PASSWORD=before",
    )
    .unwrap();
    let first = digest();
    fs::write(
        &file,
        "IGGY_TIERED_STORAGE_PATH=/data\nIGGY_ROOT_PASSWORD=after\nIGGY_PATH=ignored",
    )
    .unwrap();
    assert_eq!(first, digest());
    fs::write(&file, "IGGY_TIERED_STORAGE_PATH=/other").unwrap();
    assert_ne!(first, digest());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn given_a_changed_executable_or_environment_when_verifying_a_stop_should_refuse_drift() {
    let root = TempDir::new().unwrap();
    let mut launch = launch(root.path(), 1);
    let slot = launch.slot;
    let _old = launch
        .environment
        .insert("IGGY_ENV_PATH".to_owned(), "launch.env".to_owned());
    let file = launch.working_directory.join("launch.env");
    fs::write(&file, "IGGY_TIERED_STORAGE_PATH=/data").unwrap();
    let supervisor = Supervisor::new([launch]).unwrap();
    let configuration = supervisor.configuration_digest(slot).unwrap();
    let executor = LocalExecutor::new(
        supervisor,
        Duration::from_secs(2),
        Duration::from_millis(10),
    );
    let path = root.path().join("target");
    fs::write(&path, "selected").unwrap();
    let selected = SelectedExecutable {
        digest: digest_file(&path).unwrap(),
        path,
        identity: candidate_identity().unwrap(),
    };
    executor
        .verify_launch(slot, &selected, configuration)
        .await
        .unwrap();
    fs::write(&file, "IGGY_TIERED_STORAGE_PATH=/other").unwrap();
    assert!(matches!(
        executor.verify_launch(slot, &selected, configuration).await,
        Err(ExecutorError::Refused {
            kind: ExecutorRefusal::ConfigurationChanged,
            ..
        })
    ));
    fs::write(&selected.path, "changed").unwrap();
    assert!(matches!(
        executor.verify_launch(slot, &selected, configuration).await,
        Err(ExecutorError::Refused {
            kind: ExecutorRefusal::ExecutableChanged,
            ..
        })
    ));
}

#[test]
fn given_proc_comm_when_checking_inaccessible_holders_should_match_exact_kernel_bytes() {
    let standard = Path::new("/usr/bin/iggy-server");
    assert!(!server_name(b"iggy\n", standard));
    assert!(!server_name(b"iggy-server \n", standard));
    assert!(server_name(b"iggy-server\n", standard));
    let long = Path::new("12345678901234海");
    let bytes = long.as_os_str().as_encoded_bytes();
    assert!(server_name(&bytes[..15], long));
    assert!(!server_name(&bytes[..14], long));
}

#[cfg(target_os = "linux")]
#[test]
fn given_a_sealed_executable_when_the_source_is_replaced_should_run_only_the_pinned_bytes() {
    let root = TempDir::new().unwrap();
    let path = script(root.path(), "selected", "original", "");
    let digest = digest_file(&path).unwrap();
    let image = ExecutableImage::load(&path, Some(digest)).unwrap();
    fs::write(&path, b"#!/bin/sh\necho changed\n").unwrap();
    let replacement = script(root.path(), "other", "other", "");
    fs::rename(replacement, &path).unwrap();
    assert!(fs::write(&image.path, b"invalid").is_err());
    let output = Command::new(&image.path).output().unwrap();
    assert!(output.status.success());
    assert_eq!(output.stdout, b"original\n");
    assert!(matches!(
        ExecutableImage::load(&path, Some(digest)),
        Err(SupervisorError::ExecutableMismatch { .. })
    ));
}

#[cfg(target_os = "linux")]
#[test]
fn given_a_reported_identity_when_declaring_another_release_should_refuse_it() {
    let root = TempDir::new().unwrap();
    let reported = serde_json::to_string(&reported_candidate()).unwrap();
    let path = script(root.path(), "candidate", &reported, "");
    let digest = digest_file(&path).unwrap();
    let expected = candidate_identity().unwrap();
    Supervisor::check_declared(&path, digest, &expected).unwrap();
    let other = historical_identities().unwrap().remove(0);
    assert!(matches!(
        Supervisor::check_declared(&path, digest, &other),
        Err(SupervisorError::BuildIdentity {
            detail: BuildIdentityError::Changed,
            ..
        })
    ));
    let invalid = script(root.path(), "invalid", "bad json", "");
    assert!(Supervisor::check_declared(&invalid, digest_file(&invalid).unwrap(), &other).is_err());
}

#[cfg(target_os = "linux")]
#[test]
fn given_planned_service_credentials_when_a_process_runs_with_another_uid_gid_or_group_list_should_refuse_its_identity()
 {
    let root = TempDir::new().expect("root");
    let planned = ServiceCredentials::planned(&launch(root.path(), 1)).expect("credentials");
    let mut child = Command::new("/bin/sleep").arg("60").spawn().expect("child");
    let pid = ProcessId(child.id());
    let verified = planned.verify(pid, NodeSlot(1));
    let foreign_group = (1..=u32::MAX)
        .find(|group| !planned.groups.contains(group) && *group != planned.gid)
        .expect("an unused group");
    let mut variants = vec![
        ServiceCredentials {
            uid: planned.uid.wrapping_add(1),
            gid: planned.gid,
            groups: planned.groups.clone(),
        },
        ServiceCredentials {
            uid: planned.uid,
            gid: planned.gid.wrapping_add(1),
            groups: planned.groups.clone(),
        },
        ServiceCredentials {
            uid: planned.uid,
            gid: planned.gid,
            groups: planned
                .groups
                .iter()
                .copied()
                .chain([foreign_group])
                .collect(),
        },
    ];
    if let Some(dropped) = planned.groups.iter().next() {
        let mut groups = planned.groups.clone();
        let _removed = groups.remove(dropped);
        variants.push(ServiceCredentials {
            uid: planned.uid,
            gid: planned.gid,
            groups,
        });
    }
    let refusals: Vec<_> = variants
        .iter()
        .map(|credentials| credentials.verify(pid, NodeSlot(1)))
        .collect();
    child.kill().expect("kill");
    let _status = child.wait().expect("reap");

    assert!(verified.is_ok(), "{verified:?}");
    for (credentials, refusal) in variants.iter().zip(refusals) {
        assert!(
            matches!(refusal, Err(SupervisorError::IdentityMismatch { slot: NodeSlot(1), pid: refused }) if refused == pid.0),
            "{credentials:?} was accepted: {refusal:?}"
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn given_a_data_directory_of_another_user_when_planning_without_root_should_refuse_the_launch() {
    let root = TempDir::new().expect("root");
    let mut foreign = launch(root.path(), 1);
    foreign.data_directory = PathBuf::from("/");
    let owner = fs::metadata("/").expect("root directory");
    if geteuid().as_raw() == 0 || owner.uid() == geteuid().as_raw() {
        return;
    }

    let planned = ServiceCredentials::planned(&foreign);

    assert!(
        matches!(
            planned,
            Err(SupervisorError::ConfigurationChanged(NodeSlot(1)))
        ),
        "{planned:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn given_a_supervised_start_when_inspecting_the_child_should_keep_the_planned_service_groups() {
    let root = TempDir::new().expect("root");
    let mut supervisor = supervisor(root.path(), &[1]);
    let expected = digest_file(Path::new(SHELL)).expect("digest");
    let planned = ServiceCredentials::planned(supervisor.launch(NodeSlot(1)).expect("launch"))
        .expect("credentials");

    let started = supervisor
        .start(NodeSlot(1), Path::new(SHELL), expected)
        .expect("start");
    let status = fs::read_to_string(proc_path(started.pid, "status")).expect("status");
    let report = supervisor
        .stop(&started, Duration::from_secs(10))
        .expect("stop");

    let groups: BTreeSet<u32> = status
        .lines()
        .find_map(|line| line.strip_prefix("Groups:"))
        .expect("groups line")
        .split_whitespace()
        .map(|group| group.parse().expect("group id"))
        .collect();
    let own: BTreeSet<u32> = getgroups()
        .expect("own groups")
        .into_iter()
        .map(Gid::as_raw)
        .collect();
    assert_eq!(groups, planned.groups);
    assert_eq!(groups, own);
    assert!(!report.forced);
}

#[cfg(target_os = "linux")]
#[test]
fn given_a_legacy_executable_without_identity_reporting_when_declared_should_accept_only_the_proven_legacy_shape()
 {
    let root = TempDir::new().expect("root");
    let legacy_identity = historical_identities()
        .expect("catalog")
        .into_iter()
        .find(|identity| identity.key.wire.0 < 18)
        .expect("a legacy release");
    let version = legacy_identity.key.server.to_string();
    let help = "--replica-id <ID> --storage-preflight";
    let accepted = legacy(root.path(), "legacy", 2, help, 0, &version);
    let cases = [
        (
            "reports an exit other than an unknown flag",
            legacy(root.path(), "exit-one", 1, help, 0, &version),
        ),
        (
            "advertises the identity flag",
            legacy(
                root.path(),
                "advertises",
                2,
                "--replica-id --storage-preflight --build-identity",
                0,
                &version,
            ),
        ),
        (
            "lacks the preflight interface",
            legacy(
                root.path(),
                "no-preflight",
                2,
                "--replica-id <ID>",
                0,
                &version,
            ),
        ),
        (
            "reports another version",
            legacy(root.path(), "other-version", 2, help, 0, "0.0.1"),
        ),
        (
            "fails its version probe",
            legacy(root.path(), "failed-version", 2, help, 1, &version),
        ),
    ];

    declare(&accepted, &legacy_identity).expect("the proven legacy shape");
    let modern = candidate_identity().expect("candidate");
    assert!(
        declare(&accepted, &modern).is_err(),
        "a release that reports its identity has no legacy exception"
    );
    for (case, path) in cases {
        assert!(
            declare(&path, &legacy_identity).is_err(),
            "a legacy executable that {case} was accepted"
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn given_a_declared_build_when_its_bytes_change_afterwards_should_refuse_the_stale_evidence_before_spawn()
 {
    let root = TempDir::new().expect("root");
    let legacy_identity = historical_identities()
        .expect("catalog")
        .into_iter()
        .find(|identity| identity.key.wire.0 < 18)
        .expect("a legacy release");
    let version = legacy_identity.key.server.to_string();
    let path = legacy(
        root.path(),
        "declared",
        2,
        "--replica-id --storage-preflight",
        0,
        &version,
    );
    let pinned = digest_file(&path).expect("digest");
    declare(&path, &legacy_identity).expect("declared");
    let replacement = legacy(
        root.path(),
        "replacement",
        2,
        "--replica-id --storage-preflight --unrelated",
        0,
        &version,
    );
    fs::rename(&replacement, &path).expect("replace");
    let mut supervisor = supervisor(root.path(), &[1]);

    let stale = Supervisor::check_declared(&path, pinned, &legacy_identity);
    let started = supervisor.start(NodeSlot(1), &path, pinned);

    assert!(
        matches!(stale, Err(SupervisorError::ExecutableMismatch { expected, .. }) if expected == pinned),
        "{stale:?}"
    );
    assert!(
        matches!(started, Err(SupervisorError::ExecutableMismatch { expected, .. }) if expected == pinned),
        "{started:?}"
    );
    assert!(
        supervisor
            .occupants(NodeSlot(1))
            .expect("occupants")
            .is_empty(),
        "nothing was spawned on stale evidence"
    );
}

/// A server that predates `--build-identity`: clap exits `identity_exit` for the unknown flag.
#[cfg(target_os = "linux")]
fn legacy(
    directory: &Path,
    name: &str,
    identity_exit: u8,
    help: &str,
    version_exit: u8,
    version: &str,
) -> PathBuf {
    let path = directory.join(name);
    fs::write(
        &path,
        format!(
            "#!/bin/sh\ncase \"$1\" in\n--build-identity) exit {identity_exit} ;;\n--help) printf '%s\\n' 'Usage: iggy-server [OPTIONS]' '{help}' ; exit 0 ;;\n--version) printf '%s\\n' 'iggy-server {version}' ; exit {version_exit} ;;\nesac\nexit 1\n"
        ),
    )
    .expect("script");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("permissions");
    path
}

/// Check a declaration, retried while a concurrent fork still holds the script's write descriptor.
#[cfg(target_os = "linux")]
fn declare(path: &Path, identity: &ReleaseIdentity) -> Result<(), SupervisorError> {
    let digest = digest_file(path).expect("digest");
    loop {
        match Supervisor::check_declared(path, digest, identity) {
            Err(SupervisorError::Spawn { source, .. })
                if source.raw_os_error() == Some(TEXT_BUSY) => {}
            other => return other,
        }
    }
}
