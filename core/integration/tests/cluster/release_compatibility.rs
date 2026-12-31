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

#![cfg(target_os = "linux")]

use integration::harness::{ServerHandle, TestHarness, TestServerConfig};
use serial_test::parallel;
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::time::Duration;
use tokio::time::{Instant, sleep};

pub struct ServerBuild {
    pub(super) executable: String,
    config: String,
}

impl ServerBuild {
    pub(crate) fn from_env(side: &str) -> Self {
        let path = |kind| {
            let name = format!("AUDIT_{side}_{kind}");
            let value = std::env::var(&name).unwrap_or_else(|_| panic!("missing {name}"));
            assert!(
                Path::new(&value).is_absolute() && Path::new(&value).is_file(),
                "{name} must point to an existing absolute file: {value}"
            );
            value
        };
        Self {
            executable: path("SERVER"),
            config: path("CONFIG"),
        }
    }

    pub(crate) fn select(&self, server: &mut ServerHandle) {
        server.set_executable_path(Some(self.executable.clone()));
        server.add_env("IGGY_CONFIG_PATH", self.config.clone());
    }

    pub(crate) fn assert_running(&self, server: &ServerHandle, slot: usize) {
        let pid = server.process_id().expect("server process");
        let actual = fs::read_link(format!("/proc/{pid}/exe")).expect("running executable");
        let expected = fs::canonicalize(&self.executable).expect("fixture executable");
        assert_eq!(actual, expected, "wrong executable for slot {slot}");
    }

    /// Run this build's preflight on a stopped `server` selected for this
    /// build, after checking that it reads this build's configuration.
    pub(crate) fn storage_preflight(
        &self,
        server: &ServerHandle,
        slot: usize,
        overrides: &HashMap<String, String>,
    ) -> std::process::Output {
        assert_eq!(
            server
                .preflight_envs(overrides)
                .get("IGGY_CONFIG_PATH")
                .map(String::as_str),
            Some(self.config.as_str()),
            "slot {slot} must preflight with the configuration of its next boot"
        );
        server
            .storage_preflight(Path::new(&self.executable), slot, overrides)
            .expect("run the storage preflight")
    }

    pub(crate) fn assert_distinct(&self, other: &Self) {
        assert_ne!(
            fs::canonicalize(&self.executable).unwrap(),
            fs::canonicalize(&other.executable).unwrap(),
            "the two builds must have different executables"
        );
    }
}

pub(super) fn assert_stopped_cleanly(server: &ServerHandle) {
    let stopped = server.last_stop().expect("stop outcome");
    assert!(!stopped.killed_after_timeout && stopped.wait_error.is_none());
    assert!(stopped.exit_status.expect("server exit status").success());
}

#[tokio::test]
#[parallel]
#[ignore = "requires two historical server builds"]
async fn given_authenticated_replica_links_when_revisions_differ_should_reject_both_slot_assignments()
 {
    let old = ServerBuild::from_env("OLD");
    let new = ServerBuild::from_env("NEW");
    old.assert_distinct(&new);
    let [old_revision, new_revision] = [("AUDIT_OLD_REVISION", 10), ("AUDIT_NEW_REVISION", 12)]
        .map(|(key, default)| {
            std::env::var(key).map_or(default, |value| value.parse::<u32>().expect(key))
        });
    assert_ne!(old_revision, new_revision);
    for (revisions, builds) in [
        ([old_revision, old_revision], [&old, &old]),
        ([new_revision, new_revision], [&new, &new]),
        ([old_revision, new_revision], [&old, &new]),
        ([new_revision, old_revision], [&new, &old]),
    ] {
        check_replica_links(revisions, builds).await;
    }
}

async fn check_replica_links(revisions: [u32; 2], builds: [&ServerBuild; 2]) {
    const INSTALLED: &str = "replica link installed";
    const REJECTED: &str = "incompatible_build";

    let settings = HashMap::from([
        ("IGGY_SHARDING_CPU_ALLOCATION".to_owned(), "2".to_owned()),
        ("IGGY_CLUSTER_AUTH_ENABLED".to_owned(), "true".to_owned()),
        (
            "IGGY_CLUSTER_AUTH_SHARED_SECRET".to_owned(),
            "release-compatibility-test-secret-0123456789abcdef".to_owned(),
        ),
        (
            "IGGY_CLUSTER_COORDINATOR_REPLICA_CONNECTIONS_PER_PEER".to_owned(),
            "1".to_owned(),
        ),
    ]);
    let mut harness = TestHarness::builder()
        .cluster_nodes(2)
        .server(TestServerConfig::builder().extra_envs(settings).build())
        .build()
        .unwrap();
    for (slot, build) in builds.into_iter().enumerate() {
        build.select(harness.node_mut(slot));
        harness.start_node(slot).expect("spawn replica");
        build.assert_running(harness.node(slot), slot);
    }

    let mixed = revisions[0] != revisions[1];
    let expected = if mixed { REJECTED } else { INSTALLED };
    let forbidden = if mixed { INSTALLED } else { REJECTED };
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        for (slot, node) in harness.all_servers().iter().enumerate() {
            assert!(
                !node.stdout_contains(forbidden),
                "revision slots {revisions:?}: slot {slot} reported {forbidden}"
            );
        }
        let missing = harness
            .all_servers()
            .iter()
            .position(|node| !node.stdout_contains(expected));
        let Some(slot) = missing else { break };
        assert!(
            Instant::now() < deadline,
            "revision slots {revisions:?}: slot {slot} did not report {expected}"
        );
        sleep(Duration::from_millis(100)).await;
    }
    harness.stop_all_at_once().await.unwrap();
    for (slot, node) in harness.all_servers().iter().enumerate() {
        assert_stopped_cleanly(node);
        assert!(
            node.stdout_contains(&format!("replica_wire_revision={}", revisions[slot])),
            "slot {slot} did not boot with replica revision {}",
            revisions[slot]
        );
        assert!(
            !node.stdout_contains(forbidden),
            "revision slots {revisions:?}: slot {slot} reported {forbidden} before shutdown"
        );
        println!("revision slots {revisions:?}: slot {slot} reported {expected}");
    }
}
