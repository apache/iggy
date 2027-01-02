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

use super::observation::set_release_state;
use super::{
    CONFIG_PATH_VARIABLE, DATA_PATH_VARIABLE, IdentityProof, Ledger, LedgerCheck,
    LocalRestartExecutor, MetadataPosition, Observation, Observations, PinnedBuild,
    clone_preflight,
};
use crate::catalog::{candidate_identity, historical_identities};
use crate::cluster_control::ClusterControl;
use crate::cluster_control::fake::FakeWorld;
use crate::ids::NodeSlot;
use crate::release::ReleaseKey;
use crate::supervisor::{ProcessIdentity, SlotLaunch, Supervisor, digest_file};
use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tempfile::TempDir;

const SHELL: &str = "/bin/sh";
const SLEEP_SCRIPT: &str = "(cd / && exec sleep 600) & pid=$!; trap 'kill $pid 2>/dev/null; wait $pid; exit 0' TERM INT; wait $pid";

#[tokio::test]
async fn given_a_slot_that_regresses_after_a_good_pass_when_observing_the_set_should_keep_it_pending()
 {
    let root = TempDir::new().expect("root");
    let launches: Vec<SlotLaunch> = (1..=3)
        .map(|slot| {
            let data_directory = root.path().join(format!("node-{slot}"));
            fs::create_dir_all(&data_directory).expect("data directory");
            SlotLaunch {
                slot: NodeSlot(slot),
                executable: PathBuf::from(SHELL),
                data_directory: data_directory.clone(),
                configuration: None,
                arguments: vec!["-c".to_owned(), SLEEP_SCRIPT.to_owned()],
                environment: BTreeMap::from([(
                    DATA_PATH_VARIABLE.to_owned(),
                    data_directory.display().to_string(),
                )]),
                working_directory: data_directory,
                log_file: root.path().join(format!("node-{slot}.log")),
            }
        })
        .collect();
    let mut supervisor = Supervisor::new(launches.clone()).expect("supervisor");
    let executable = digest_file(Path::new(SHELL)).expect("digest");
    let processes: BTreeMap<NodeSlot, ProcessIdentity> = launches
        .iter()
        .map(|launch| {
            let process = supervisor
                .start(launch.slot, Path::new(SHELL), executable)
                .expect("start");
            (launch.slot, process)
        })
        .collect();
    let mut observed = Observations::default();
    observed.existing.extend(processes.keys().copied());
    let world = FakeWorld::new(3, executable, BTreeMap::new());
    let release = world.state().release;
    let build = PinnedBuild {
        executable: PathBuf::from(SHELL),
        digest: executable,
        identity: candidate_identity().expect("candidate"),
        proof: IdentityProof::Reported,
        configuration: None,
    };
    let mut passes = Vec::new();

    for untrusted_log in [0, 1, 0] {
        world
            .state()
            .nodes
            .get_mut(&NodeSlot(3))
            .expect("slot 3")
            .untrusted_log = untrusted_log;
        let observation = LocalRestartExecutor::observe_set(
            &world,
            &mut supervisor,
            &launches,
            &build,
            &processes,
            &observed,
        )
        .await;
        passes.push(match observation {
            Ok(Some(read)) if read == release => "ready".to_owned(),
            Ok(read) => format!("ready with release {read:?}"),
            Err(Observation::Pending(detail)) => format!("pending: {detail}"),
            Err(Observation::Fatal(detail)) => format!("fatal: {detail}"),
        });
    }
    for process in processes.values() {
        let _report = supervisor
            .stop(process, Duration::from_secs(10))
            .expect("stop");
    }

    assert_eq!(passes[0], "ready", "{passes:?}");
    assert!(
        passes[1].starts_with("pending: node 3 has unsettled partition copies"),
        "{passes:?}"
    );
    assert_eq!(passes[2], "ready", "{passes:?}");
}

#[tokio::test]
async fn given_voters_on_bound_disks_when_reading_the_release_state_of_a_started_set_should_read_it_only_from_revision_18()
 {
    let executable = digest_file(Path::new(SHELL)).expect("digest");
    let world = FakeWorld::new(3, executable, BTreeMap::new());
    let members = world.members().await.expect("members");
    assert!(members.members.iter().all(|member| member.disk.0 != 0));
    let release = world.state().release;
    let catalog = historical_identities().expect("catalog");
    let line = |server: &str, wire| {
        let key = ReleaseKey::parse(server, wire).expect("release key");
        catalog
            .iter()
            .find(|identity| identity.key == key)
            .cloned()
            .expect("catalog line")
    };
    let builds = [
        (line("0.10.1-edge.4", 15), IdentityProof::Declared, None),
        (line("0.10.1-edge.4", 16), IdentityProof::Declared, None),
        (line("0.10.1-edge.10", 17), IdentityProof::Declared, None),
        (
            line("0.10.1-edge.11", 18),
            IdentityProof::Declared,
            Some(release),
        ),
        (
            candidate_identity().expect("candidate"),
            IdentityProof::Reported,
            Some(release),
        ),
    ];

    for (identity, proof, expected) in builds {
        let key = identity.key.clone();
        let build = PinnedBuild {
            executable: PathBuf::from(SHELL),
            digest: executable,
            identity,
            proof,
            configuration: None,
        };
        let read = set_release_state(&world, &build, &members)
            .await
            .expect("release state");
        assert_eq!(read, expected, "{key:?}");
    }
}

#[tokio::test]
async fn given_two_clone_sets_when_rehearsing_should_only_preflight_the_source() {
    let root = TempDir::new().expect("root");
    let launch = |slot, op| SlotLaunch {
        slot: NodeSlot(slot),
        executable: PathBuf::from(SHELL),
        data_directory: root.path().to_owned(),
        working_directory: root.path().to_owned(),
        log_file: root.path().join("log"),
        environment: BTreeMap::new(),
        configuration: None,
        arguments: vec![
            "-c".to_owned(),
            "printf '%s\\n' \"$1\"".to_owned(),
            "sh".to_owned(),
            format!("preflight passed, applied op {op}"),
        ],
    };
    let mut launches = [launch(0, 9), launch(1, 21), launch(2, 4)];
    let budget = Duration::from_secs(5);
    let planned_copies = BTreeMap::new();
    let expected = digest_file(&launches[0].executable).expect("digest");
    let metadata = clone_preflight(
        &launches,
        &planned_copies,
        LedgerCheck::Stable,
        budget,
        expected,
        None,
    )
    .await
    .expect("source preflight");
    assert_eq!(metadata, MetadataPosition(21));
    launches[0].executable = root.path().join("absent");
    let target = LedgerCheck::Exact(&Ledger::default());
    let _position = clone_preflight(&launches, &planned_copies, target, budget, expected, None)
        .await
        .expect("target skips clone preflight");
    assert!(
        clone_preflight(
            &launches,
            &planned_copies,
            LedgerCheck::Stable,
            budget,
            expected,
            None,
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn given_a_historical_source_without_applied_op_when_rehearsing_should_audit_applied_frontier()
 {
    let root = TempDir::new().expect("root");
    let write_script = |name: &str, body: &str| {
        let path = root.path().join(name);
        fs::write(&path, body).expect("write script");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("chmod");
        let digest = digest_file(&path).expect("digest");
        (path, digest)
    };
    let (source, source_digest) = write_script(
        "historical-source",
        r#"#!/bin/sh
test "$IGGY_MEMORY_POOL_ENABLED" = false || exit 1
grep -Fq '[memory_pool]' "$IGGY_CONFIG_PATH" || exit 1
echo 'Local metadata preflight passed. Replica 0, storage marker 1, checkpoint op 0.'
"#,
    );
    let (auditor, auditor_digest) = write_script(
        "candidate-auditor",
        r#"#!/bin/sh
test -z "$IGGY_MEMORY_POOL_ENABLED" || exit 1
grep -Fq '[metadata]' "$IGGY_CONFIG_PATH" || exit 1
if grep -Fq '[memory_pool]' "$IGGY_CONFIG_PATH"; then exit 1; fi
echo "Local storage preflight passed. Replica $IGGY_TEST_SLOT, storage marker 1, checkpoint op 0, applied op $IGGY_TEST_OP."
"#,
    );
    let path = root.path().join("source.toml");
    let original = "[metadata]\njournal_slots = 1024\n[memory_pool]\nenabled = true\n";
    fs::write(&path, original).expect("historical config");
    let launches: Vec<SlotLaunch> = [(0, 12), (1, 17), (2, 15)]
        .into_iter()
        .map(|(slot, op)| SlotLaunch {
            slot: NodeSlot(slot),
            executable: source.clone(),
            data_directory: root.path().to_owned(),
            working_directory: root.path().to_owned(),
            log_file: root.path().join(format!("node-{slot}.log")),
            environment: BTreeMap::from([
                ("IGGY_TEST_SLOT".to_owned(), slot.to_string()),
                ("IGGY_TEST_OP".to_owned(), op.to_string()),
                (CONFIG_PATH_VARIABLE.into(), path.display().to_string()),
                ("IGGY_MEMORY_POOL_ENABLED".into(), "false".into()),
            ]),
            configuration: Some(path.clone()),
            arguments: Vec::new(),
        })
        .collect();
    let planned_copies = BTreeMap::new();
    let budget = Duration::from_secs(5);
    let metadata = clone_preflight(
        &launches,
        &planned_copies,
        LedgerCheck::Stable,
        budget,
        source_digest,
        Some((auditor, auditor_digest)),
    )
    .await
    .expect("audited frontier");
    assert_eq!(metadata, MetadataPosition(17));
    assert_eq!(fs::read_to_string(path).unwrap(), original);
}
