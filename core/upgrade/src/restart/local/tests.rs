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
use crate::cluster_control::{ControlError, ControlFailure};
use crate::release::ActivationLevel;
use std::os::unix::fs::symlink;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tempfile::TempDir;

#[test]
fn given_an_implicit_configuration_when_cloning_should_pin_the_live_choice() {
    let root = TempDir::new().unwrap();
    let data = root.path().join("node");
    let rehearsal = root.path().join("rehearsal");
    fs::create_dir(&data).unwrap();
    fs::create_dir_all(rehearsal.join("core/server")).unwrap();
    fs::write(
        rehearsal.join("core/server/config.toml"),
        "[tiered_storage]\nbackend='fs'\npath='/production'",
    )
    .unwrap();
    let build = PinnedBuild {
        executable: root.path().join("server"),
        digest: Digest::of(b"target"),
        identity: crate::catalog::candidate_identity().unwrap(),
        proof: IdentityProof::Reported,
        configuration: None,
    };
    let launch = SlotLaunch {
        slot: NodeSlot(0),
        executable: build.executable.clone(),
        data_directory: data.clone(),
        working_directory: data,
        log_file: root.path().join("log"),
        environment: BTreeMap::from([
            (DATA_PATH_VARIABLE.into(), ".".into()),
            ("IGGY_LOGGING_PATH".into(), "/production/logs".into()),
        ]),
        configuration: None,
        arguments: Vec::new(),
    };
    let base = [launch];
    let embedded = clone_launches(&base, &build, &rehearsal).unwrap();
    assert_eq!(embedded[0].environment[CONFIG_PATH_VARIABLE], "/dev/null");
    assert_eq!(
        Path::new(&embedded[0].environment["IGGY_LOGGING_PATH"]),
        rehearsal.join("logs-0")
    );
    fs::create_dir_all(root.path().join("core/server")).unwrap();
    let live = root.path().join("core/server/config.toml");
    fs::write(&live, "[tiered_storage]\nbackend='fs'\npath='/planned'").unwrap();
    let clones = clone_launches(&base, &build, &rehearsal).unwrap();
    assert_eq!(
        Path::new(&clones[0].environment[CONFIG_PATH_VARIABLE]),
        live
    );
    assert_eq!(
        store::configured_store(&clones[0])
            .unwrap()
            .unwrap()
            .directory,
        PathBuf::from("/planned/iggy")
    );
}

#[test]
fn given_a_new_boot_when_waiting_for_the_wire_revision_should_ignore_the_previous_boot() {
    let directory = TempDir::new().expect("log directory");
    let log = directory.path().join("server.log");
    let previous = format!(
        "{WIRE_LOG_FIELD}15\n{BOOT_LOG_BOUNDARY}\n{}",
        ".".repeat(65_536)
    );
    fs::write(&log, &previous).expect("old boot");
    assert_eq!(logged_wire(&log), None);
    fs::write(&log, format!("{previous}\n{WIRE_LOG_FIELD}1")).expect("unterminated digits");
    assert_eq!(logged_wire(&log), None);
    fs::write(&log, format!("{previous}\n{WIRE_LOG_FIELD}16\n")).expect("new boot");
    assert_eq!(logged_wire(&log), Some(16));
}

#[test]
fn given_a_selected_child_when_adopting_should_wait_only_for_a_missing_wire_revision() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("server.log");
    fs::write(&path, BOOT_LOG_BOUNDARY).unwrap();
    let log = fs::metadata(&path).unwrap();
    let other = tempfile::tempfile().unwrap().metadata().unwrap();
    let check = |state| {
        verify_boot_identity(NodeSlot(2), &log, &log, logged_wire(&path), 20, || {
            Ok(state)
        })
    };
    assert!(matches!(
        check(ProcessState::Running),
        Err(ExecutorError::Uncertain(_))
    ));
    let wrong_stdout = verify_boot_identity(NodeSlot(2), &log, &other, None, 20, || {
        panic!("a different stdout must refuse adoption before probing the child")
    });
    for result in [wrong_stdout, check(ProcessState::Exited)] {
        assert!(matches!(
            result,
            Err(ExecutorError::Refused {
                kind: ExecutorRefusal::IdentityMismatch,
                ..
            })
        ));
    }
    fs::write(&path, format!("{BOOT_LOG_BOUNDARY}\n{WIRE_LOG_FIELD}19\n")).unwrap();
    assert!(matches!(
        check(ProcessState::Running),
        Err(ExecutorError::Refused {
            kind: ExecutorRefusal::IdentityMismatch,
            ..
        })
    ));
    fs::write(&path, format!("{BOOT_LOG_BOUNDARY}\n{WIRE_LOG_FIELD}20\n")).unwrap();
    check(ProcessState::Running).expect("matching boot");
}

#[test]
fn given_a_linked_parent_when_validating_a_restore_should_accept_the_original_disk() {
    let root = TempDir::new().unwrap();
    let data = root.path().join("data");
    let alias = root.path().join("alias");
    fs::create_dir(&data).unwrap();
    fs::create_dir(data.join("node")).unwrap();
    symlink(&data, &alias).unwrap();
    let copy = back_up_tree(&alias.join("node"), &root.path().join("backup"), 0).unwrap();
    let slots = BTreeMap::from([(NodeSlot(0), copy)]);
    let record = BackupRecord {
        recovery_point: recovery_point(&slots, &[]),
        slots,
        object_stores: Vec::new(),
    };
    validate_swaps(&record, 0).unwrap();
    let link = root.path().join("live");
    symlink(data.join("node"), &link).unwrap();
    let mut linked = record;
    let linked_copy = linked.slots.get_mut(&NodeSlot(0)).unwrap();
    linked_copy.source.clone_from(&link);
    assert!(
        stage_swap(
            &linked_copy.generation,
            linked_copy.manifest,
            &link,
            PlanGeneration(1),
            0
        )
        .is_err()
    );
    assert!(matches!(
        validate_swaps(&linked, 0),
        Err(RestartError::InvalidPlan(_))
    ));
}

#[test]
fn given_hostnames_or_geo_peers_when_cloning_should_replace_the_roster_or_refuse() {
    let root = TempDir::new().unwrap();
    let config = root.path().join("config.toml");
    fs::write(
        &config,
        "[[cluster.nodes]]\nname='file'\nreplica_id=0\nhostname='node.local'\nrack='rack-a'",
    )
    .unwrap();
    let mut launch = SlotLaunch {
        slot: NodeSlot(0),
        executable: root.path().join("server"),
        data_directory: root.path().to_owned(),
        working_directory: root.path().to_owned(),
        log_file: root.path().join("log"),
        environment: BTreeMap::new(),
        configuration: Some(config.clone()),
        arguments: Vec::new(),
    };
    let (ports, _listeners) = reserve_ports([NodeSlot(0)].into_iter()).unwrap();
    isolate_nodes(&mut launch, &ports, None).unwrap();
    assert_eq!(launch.environment["IGGY_CLUSTER_NODES_0_NAME"], "file");
    assert_eq!(launch.environment["IGGY_CLUSTER_NODES_0_RACK"], "rack-a");
    let _removed = launch.environment.remove("IGGY_CLUSTER_NODES_0_IP");
    let _hostname = launch.environment.insert(
        "IGGY_CLUSTER_NODES_0_HOSTNAME".to_owned(),
        "node.local".to_owned(),
    );
    isolate_nodes(&mut launch, &ports, None).unwrap();
    assert!(
        !launch
            .environment
            .contains_key("IGGY_CLUSTER_NODES_0_HOSTNAME")
    );
    assert_eq!(launch.environment["IGGY_CLUSTER_NODES_0_IP"], "127.0.0.1");
    let _peer = launch.environment.insert(
        "IGGY_GEO_PEERS_0_LINK_ADDRESS".to_owned(),
        "remote".to_owned(),
    );
    assert!(isolate_nodes(&mut launch, &ports, None).is_err());
    let _removed_peer = launch.environment.remove("IGGY_GEO_PEERS_0_LINK_ADDRESS");
    fs::write(&config, "[[geo.peers]]\nname='remote'").unwrap();
    assert!(isolate_nodes(&mut launch, &ports, None).is_err());
}

#[tokio::test]
async fn given_a_file_job_failure_when_aborting_should_drain_in_flight_workers() {
    let completed = Arc::new(AtomicUsize::new(0));
    let jobs = (0..COPY_WORKERS)
        .map(|index| (index, Arc::clone(&completed)))
        .collect();
    let result = run_file_jobs(jobs, |(index, counter)| {
        if index == 0 {
            return Err(unavailable("worker stopped".to_owned()));
        }
        let _count = counter.fetch_add(1, Ordering::Relaxed);
        Ok(index)
    })
    .await;
    assert!(result.is_err());
    assert_eq!(completed.load(Ordering::Relaxed), COPY_WORKERS - 1);
}

#[test]
fn given_changed_backup_bytes_when_staging_a_restore_should_refuse_before_replacing_the_disk() {
    let root = TempDir::new().unwrap();
    let data = root.path().join("data");
    let backup = root.path().join("backup");
    fs::create_dir(&data).unwrap();
    fs::write(data.join("wal"), b"before").unwrap();
    let copy = back_up_tree(&data, &backup, 0).unwrap();
    fs::write(backup.join("wal"), b"change").unwrap();
    let restore = stage_swap(&backup, copy.manifest, &data, PlanGeneration(1), 0);
    assert!(matches!(restore, Err(ExecutorError::Refused { .. })));
    assert_eq!(fs::read(data.join("wal")).unwrap(), b"before");
}

#[test]
fn given_extra_staged_files_when_resuming_should_refuse_before_a_swap() {
    let root = TempDir::new().unwrap();
    let data = root.path().join("data");
    let backup = root.path().join("backup");
    fs::create_dir(&data).unwrap();
    fs::write(data.join("wal"), b"before").unwrap();
    let copy = back_up_tree(&data, &backup, 0).unwrap();
    let prepare = || stage_swap(&backup, copy.manifest, &data, PlanGeneration(1), 0);
    let swap = prepare().unwrap();
    fs::write(swap.staged.join("extra"), b"unexpected").unwrap();
    assert!(prepare().is_err());
    assert_eq!(fs::read(data.join("wal")).unwrap(), b"before");
    assert!(!swap.kept.exists());
}

#[test]
fn given_a_recreated_target_when_installing_should_preserve_both_directories() {
    let root = TempDir::new().unwrap();
    let target = root.path().join("data");
    let backup = root.path().join("backup");
    fs::create_dir(&target).unwrap();
    fs::write(target.join("wal"), b"cutoff").unwrap();
    let copy = back_up_tree(&target, &backup, 0).unwrap();
    fs::write(target.join("wal"), b"later").unwrap();
    let prepare = || stage_swap(&backup, copy.manifest, &target, PlanGeneration(1), 0);
    let swap = prepare().unwrap();
    let kept = swap.kept.clone();
    let staged = swap.staged.clone();
    fs::rename(&target, &kept).unwrap();
    fs::create_dir(&target).unwrap();
    assert!(swap.install(|| Ok(())).is_err());
    assert!(prepare().is_err());
    assert_eq!(fs::read(kept.join("wal")).unwrap(), b"later");
    assert_eq!(fs::read(staged.join("wal")).unwrap(), b"cutoff");
    assert!(!target.join("wal").exists());
    fs::write(target.join("unexpected"), b"foreign").unwrap();
    assert!(prepare().is_err());
    fs::remove_dir_all(&target).unwrap();
    for _ in 0..2 {
        assert_eq!(prepare().unwrap().install(|| Ok(())).unwrap(), kept);
    }
    assert_eq!(fs::read(target.join("wal")).unwrap(), b"cutoff");
}

#[test]
fn given_staged_corruption_when_installing_should_keep_the_original() {
    let root = TempDir::new().unwrap();
    let target = root.path().join("data");
    fs::create_dir(&target).unwrap();
    fs::write(target.join("wal"), b"cutoff").unwrap();
    let backup = root.path().join("backup");
    let copy = back_up_tree(&target, &backup, 0).unwrap();
    fs::write(target.join("wal"), b"later").unwrap();
    let swap = stage_swap(&backup, copy.manifest, &target, PlanGeneration(1), 0).unwrap();
    fs::write(swap.staged.join("wal"), b"change").unwrap();
    assert!(swap.install(|| Ok(())).is_err());
    assert_eq!(fs::read(target.join("wal")).unwrap(), b"later");
}

#[test]
fn given_conflicting_settings_when_rehearsing_should_honor_the_child_environment() {
    let root = TempDir::new().unwrap();
    let config = root.path().join("config.toml");
    fs::write(
        &config,
        "[[cluster.nodes]]\nname='file'\nreplica_id=0\n[tcp.tls]\nenabled=true",
    )
    .unwrap();
    fs::write(root.path().join(".env"), "IGGY_PATH=wrong\nIGGY_TCP_TLS_ENABLED=false\nIGGY_TCP_TLS_ENABLED=true\nIGGY_TELEMETRY_ENABLED=true\n").unwrap();
    let mut launch = SlotLaunch {
        slot: NodeSlot(0),
        executable: root.path().join("server"),
        data_directory: root.path().to_owned(),
        working_directory: root.path().to_owned(),
        log_file: root.path().join("log"),
        environment: BTreeMap::new(),
        configuration: Some(config),
        arguments: Vec::new(),
    };
    let (ports, _listeners) = reserve_ports([NodeSlot(0)].into_iter()).unwrap();
    let mut clone = launch.clone();
    resolve_environment(&mut clone).unwrap();
    assert_eq!(clone.environment["IGGY_TCP_TLS_ENABLED"], "false");
    assert_eq!(clone.environment["IGGY_TELEMETRY_ENABLED"], "true");
    isolate_nodes(&mut clone, &ports, None).unwrap();
    assert_eq!(clone.environment["IGGY_TELEMETRY_ENABLED"], "false");
    assert!(launch.environment.is_empty());
    let _explicit = launch
        .environment
        .insert("IGGY_TCP_TLS_ENABLED".to_owned(), "true".to_owned());
    resolve_environment(&mut launch).unwrap();
    assert!(isolate_nodes(&mut launch, &ports, None).is_err());
    let _default = launch.environment.remove("IGGY_TCP_TLS_ENABLED");
    assert!(isolate_nodes(&mut launch, &ports, None).is_err());
}

fn tcp_tls_launch(root: &TempDir, name: &str, client_auth_mode: Option<&str>) -> SlotLaunch {
    let config = root.path().join(format!("{name}.toml"));
    let client_auth = client_auth_mode.map_or_else(String::new, |mode| {
        format!("[tcp.tls.client_auth]\nmode='{mode}'\nca_file='ca.pem'\n")
    });
    fs::write(&config, format!("[tcp.tls]\nenabled=true\n{client_auth}")).unwrap();
    fs::write(root.path().join("ca.pem"), "").unwrap();
    SlotLaunch {
        slot: NodeSlot(0),
        executable: root.path().join("server"),
        data_directory: root.path().to_owned(),
        working_directory: root.path().to_owned(),
        log_file: root.path().join("log"),
        environment: BTreeMap::new(),
        configuration: Some(config),
        arguments: Vec::new(),
    }
}

fn tcp_tls_endpoint() -> ClusterEndpoint {
    ClusterEndpoint {
        slot: NodeSlot(0),
        tcp: "127.0.0.1:8090".to_owned(),
        http: None,
        metrics_path: String::new(),
        tcp_tls: Some(TlsSettings {
            server_name: "localhost".to_owned(),
            ca_file: None,
        }),
        http_tls: None,
    }
}

fn transports_pass(launch: &SlotLaunch) -> bool {
    let config = launch_config(launch).unwrap();
    check_transports(launch, &config, Some(&tcp_tls_endpoint())).is_ok()
}

#[test]
fn given_a_restart_that_only_changes_the_client_auth_mode_when_checking_transports_should_refuse_required()
 {
    let root = TempDir::new().unwrap();

    let source = tcp_tls_launch(&root, "source", None);
    let optional = tcp_tls_launch(&root, "optional", Some("optional"));
    let disabled = tcp_tls_launch(&root, "disabled", Some("disabled"));
    assert!(transports_pass(&source));
    assert!(transports_pass(&optional));
    assert!(transports_pass(&disabled));

    let target = tcp_tls_launch(&root, "required", Some("required"));
    assert!(
        !transports_pass(&target),
        "a target that requires client certificates must be refused before any voter stops"
    );
}

#[test]
fn given_a_client_auth_mode_in_the_environment_when_checking_transports_should_prefer_it_to_the_file()
 {
    let root = TempDir::new().unwrap();

    let mut required_by_environment = tcp_tls_launch(&root, "disabled", Some("disabled"));
    let _disabled_in_file = required_by_environment.environment.insert(
        "IGGY_TCP_TLS_CLIENT_AUTH_MODE".to_owned(),
        "required".to_owned(),
    );
    assert!(!transports_pass(&required_by_environment));

    let mut disabled_by_environment = tcp_tls_launch(&root, "required", Some("required"));
    let _required_in_file = disabled_by_environment.environment.insert(
        "IGGY_TCP_TLS_CLIENT_AUTH_MODE".to_owned(),
        "disabled".to_owned(),
    );
    assert!(transports_pass(&disabled_by_environment));
}

fn transports_refusal(launch: &SlotLaunch, endpoint: Option<&ClusterEndpoint>) -> String {
    let config = launch_config(launch).unwrap();
    check_transports(launch, &config, endpoint)
        .unwrap_err()
        .to_string()
}

#[test]
fn given_a_checked_client_auth_mode_without_a_usable_ca_file_when_checking_transports_should_refuse()
 {
    let root = TempDir::new().unwrap();
    let endpoint = tcp_tls_endpoint();

    let mut blank = tcp_tls_launch(&root, "blank", Some("optional"));
    blank.environment.extend([(
        "IGGY_TCP_TLS_CLIENT_AUTH_CA_FILE".to_owned(),
        "  ".to_owned(),
    )]);
    assert!(
        transports_refusal(&blank, Some(&endpoint))
            .contains("without a tcp.tls.client_auth.ca_file")
    );

    let mut missing = tcp_tls_launch(&root, "missing", Some("optional"));
    missing.environment.extend([(
        "IGGY_TCP_TLS_CLIENT_AUTH_CA_FILE".to_owned(),
        "absent.pem".to_owned(),
    )]);
    assert!(
        transports_refusal(&missing, Some(&endpoint)).contains("cannot read the client CA file")
    );

    fs::create_dir(root.path().join("directory.pem")).unwrap();
    let mut directory = tcp_tls_launch(&root, "directory", Some("optional"));
    directory.environment.extend([(
        "IGGY_TCP_TLS_CLIENT_AUTH_CA_FILE".to_owned(),
        "directory.pem".to_owned(),
    )]);
    assert!(
        transports_refusal(&directory, Some(&endpoint)).contains("cannot read the client CA file")
    );

    let mut elsewhere = tcp_tls_launch(&root, "elsewhere", Some("optional"));
    let other = TempDir::new().unwrap();
    elsewhere.working_directory = other.path().to_owned();
    assert!(
        transports_refusal(&elsewhere, Some(&endpoint)).contains("cannot read the client CA file"),
        "a relative file is read from the slot's own working directory"
    );
}

#[test]
fn given_a_flag_the_server_cannot_read_when_checking_transports_should_refuse() {
    let root = TempDir::new().unwrap();

    for (name, value) in [
        ("IGGY_TCP_TLS_ENABLED", "1"),
        ("IGGY_HTTP_TLS_ENABLED", "yes"),
        ("IGGY_TCP_ENABLED", " true"),
    ] {
        let mut launch = tcp_tls_launch(&root, "optional", Some("optional"));
        launch
            .environment
            .extend([(name.to_owned(), value.to_owned())]);
        assert!(
            transports_refusal(&launch, Some(&tcp_tls_endpoint()))
                .contains("must be true or false"),
            "{name} = {value:?} stops the server from booting"
        );
    }

    let mut upper = tcp_tls_launch(&root, "optional", Some("optional"));
    upper
        .environment
        .extend([("IGGY_TCP_TLS_ENABLED".to_owned(), "TRUE".to_owned())]);
    assert!(transports_pass(&upper), "the server reads true in any case");
}

#[test]
fn given_a_checked_client_auth_mode_without_tcp_tls_when_checking_transports_should_refuse() {
    let root = TempDir::new().unwrap();

    let plain = root.path().join("plain.toml");
    fs::write(
        &plain,
        "[tcp.tls]\nenabled=false\n[tcp.tls.client_auth]\nmode='optional'\nca_file='ca.pem'\n",
    )
    .unwrap();
    fs::write(root.path().join("ca.pem"), "").unwrap();
    let mut without_tls = tcp_tls_launch(&root, "unused", None);
    without_tls.configuration = Some(plain);
    assert!(
        transports_refusal(&without_tls, None).contains("needs TCP and TCP TLS to be enabled"),
        "plain TCP is the cluster's own shape here, so only the server's boot rule can refuse"
    );

    let mut without_tcp = tcp_tls_launch(&root, "without-tcp", Some("optional"));
    without_tcp
        .environment
        .extend([("IGGY_TCP_ENABLED".to_owned(), "false".to_owned())]);
    assert!(
        transports_refusal(&without_tcp, Some(&tcp_tls_endpoint()))
            .contains("needs TCP and TCP TLS to be enabled")
    );

    let mut unknown = tcp_tls_launch(&root, "unknown", Some("sometimes"));
    unknown.environment.clear();
    assert!(
        transports_refusal(&unknown, Some(&tcp_tls_endpoint()))
            .contains("not disabled, optional or required")
    );
}

#[test]
fn given_an_empty_client_auth_mode_in_the_environment_when_checking_transports_should_read_the_file()
 {
    let root = TempDir::new().unwrap();

    let mut launch = tcp_tls_launch(&root, "required", Some("required"));
    let _empty = launch
        .environment
        .insert("IGGY_TCP_TLS_CLIENT_AUTH_MODE".to_owned(), String::new());
    assert!(
        !transports_pass(&launch),
        "the server skips an empty variable, so the file still requires certificates"
    );
}

#[test]
fn given_an_empty_tls_switch_in_the_environment_when_checking_transports_should_read_the_file() {
    let root = TempDir::new().unwrap();
    let tls_off = root.path().join("tls-off.toml");
    fs::write(&tls_off, "[tcp.tls]\nenabled=false\n").unwrap();
    let mut launch = tcp_tls_launch(&root, "unused", None);
    launch.configuration = Some(tls_off);
    let _empty = launch
        .environment
        .insert("IGGY_TCP_TLS_ENABLED".to_owned(), String::new());

    let config = launch_config(&launch).unwrap();
    assert!(
        check_transports(&launch, &config, None).is_ok(),
        "the server skips an empty variable, so TLS stays off as the file says"
    );
}

#[test]
fn given_no_client_certificate_checks_when_cloning_should_not_add_a_ca_file_variable() {
    let root = TempDir::new().unwrap();
    let rehearsal = root.path().join("rehearsal");
    let build = PinnedBuild {
        executable: root.path().join("server"),
        digest: Digest::of(b"target"),
        identity: crate::catalog::candidate_identity().unwrap(),
        proof: IdentityProof::Reported,
        configuration: None,
    };
    let tls_off = root.path().join("tls-off.toml");
    fs::write(
        &tls_off,
        "[tcp.tls]\nenabled=false\n[tcp.tls.client_auth]\nmode='optional'\nca_file='ca.pem'\n",
    )
    .unwrap();

    let mut disabled = tcp_tls_launch(&root, "disabled", Some("disabled"));
    let mut omitted = tcp_tls_launch(&root, "omitted", None);
    let mut without_tls = tcp_tls_launch(&root, "unused", None);
    without_tls.configuration = Some(tls_off);
    omitted.environment.extend([(
        "IGGY_TCP_TLS_CLIENT_AUTH_CA_FILE".to_owned(),
        "ca.pem".to_owned(),
    )]);
    for launch in [&mut disabled, &mut omitted, &mut without_tls] {
        launch.environment.extend([(
            DATA_PATH_VARIABLE.to_owned(),
            root.path().display().to_string(),
        )]);
    }

    let clones = clone_launches(&[disabled, omitted, without_tls], &build, &rehearsal).unwrap();
    assert!(
        !clones[0]
            .environment
            .contains_key("IGGY_TCP_TLS_CLIENT_AUTH_CA_FILE"),
        "mode disabled never reads the file"
    );
    assert_eq!(
        clones[1].environment["IGGY_TCP_TLS_CLIENT_AUTH_CA_FILE"], "ca.pem",
        "an operator's own value stays untouched when nothing checks certificates"
    );
    assert!(
        !clones[2]
            .environment
            .contains_key("IGGY_TCP_TLS_CLIENT_AUTH_CA_FILE"),
        "with TCP TLS off the variable is unknown to the server"
    );
}

#[test]
fn given_a_relative_client_auth_ca_file_when_cloning_should_pass_an_absolute_path() {
    let root = TempDir::new().unwrap();
    let rehearsal = root.path().join("rehearsal");
    let build = PinnedBuild {
        executable: root.path().join("server"),
        digest: Digest::of(b"target"),
        identity: crate::catalog::candidate_identity().unwrap(),
        proof: IdentityProof::Reported,
        configuration: None,
    };

    let mut from_file = tcp_tls_launch(&root, "optional", Some("optional"));
    from_file.environment.extend([(
        DATA_PATH_VARIABLE.to_owned(),
        root.path().display().to_string(),
    )]);
    let clones_from_file = clone_launches(&[from_file], &build, &rehearsal).unwrap();
    assert_eq!(
        Path::new(&clones_from_file[0].environment["IGGY_TCP_TLS_CLIENT_AUTH_CA_FILE"]),
        root.path().join("ca.pem"),
        "the clone runs in its own directory and must not look for the file there"
    );

    let mut from_environment = tcp_tls_launch(&root, "optional", Some("optional"));
    from_environment.environment.extend([(
        DATA_PATH_VARIABLE.to_owned(),
        root.path().display().to_string(),
    )]);
    from_environment.environment.extend([(
        "IGGY_TCP_TLS_CLIENT_AUTH_CA_FILE".to_owned(),
        "certs/other.pem".to_owned(),
    )]);
    let clones_from_environment = clone_launches(&[from_environment], &build, &rehearsal).unwrap();
    assert_eq!(
        Path::new(&clones_from_environment[0].environment["IGGY_TCP_TLS_CLIENT_AUTH_CA_FILE"]),
        root.path().join("certs/other.pem")
    );

    let mut absolute = tcp_tls_launch(&root, "optional", Some("optional"));
    absolute.environment.extend([(
        DATA_PATH_VARIABLE.to_owned(),
        root.path().display().to_string(),
    )]);
    absolute.environment.extend([(
        "IGGY_TCP_TLS_CLIENT_AUTH_CA_FILE".to_owned(),
        "/etc/iggy/ca.pem".to_owned(),
    )]);
    let clones_from_absolute = clone_launches(&[absolute], &build, &rehearsal).unwrap();
    assert_eq!(
        clones_from_absolute[0].environment["IGGY_TCP_TLS_CLIENT_AUTH_CA_FILE"],
        "/etc/iggy/ca.pem"
    );
}

const LEVEL_ONE: ReleaseState = ReleaseState {
    activation_level: ActivationLevel(1),
    pending_activation: None,
    replica_auth: false,
};

/// A failed read must not sleep a poll interval past the budget and then
/// accept the answer that arrives after it.
#[tokio::test(start_paused = true)]
async fn given_a_failed_release_read_when_the_poll_interval_outlasts_the_budget_should_refuse_the_late_answer()
 {
    let started = Instant::now();
    let reads = AtomicUsize::new(0);

    let read = read_release_within(
        started + Duration::from_secs(1),
        Duration::from_secs(30),
        || {
            let attempt = reads.fetch_add(1, Ordering::SeqCst);
            async move {
                if attempt == 0 {
                    Err(RestartError::Request(ControlError::NoPrimary(
                        ControlFailure::NoEndpoint,
                    )))
                } else {
                    Ok(LEVEL_ONE)
                }
            }
        },
    )
    .await;

    assert!(read.is_err(), "{read:?}");
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    assert_eq!(started.elapsed(), Duration::from_secs(1));
}

/// A read that never answers ends at the same deadline.
#[tokio::test(start_paused = true)]
async fn given_a_release_read_that_never_answers_when_reading_should_refuse_at_the_deadline() {
    let started = Instant::now();

    let read = read_release_within(
        started + Duration::from_secs(1),
        Duration::from_millis(100),
        std::future::pending,
    )
    .await;

    assert!(read.is_err(), "{read:?}");
    assert_eq!(started.elapsed(), Duration::from_secs(1));
}
