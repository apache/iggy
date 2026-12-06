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

//! Boot of a server with the shared memory link on.
//!
//! iceoryx2 sets the umask of the whole process to `0177` while it binds
//! the socket of a listener. Two binds at the same time leave that umask in
//! the process, and a directory created during a bind has no search bit.
//! The server binds one listener for each shard, so it must end its boot
//! with the umask that it started with and with directories it can enter.

use integration::harness::{TestBinary, TestHarness, TestServerConfig, resolve_config_paths};
use serial_test::parallel;
use std::collections::HashMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

/// More than one peer, so the binds of the shards can meet.
const SHARDS: &str = "0..4";
const OWNER_SEARCH: u32 = 0o100;

#[tokio::test]
#[parallel]
async fn given_the_shared_memory_link_when_the_server_boots_should_keep_its_umask() {
    // The name is part of a key that the whole host shares.
    let name = format!("boot-{}", std::process::id());
    let overrides = HashMap::from([
        ("ipc.enabled".to_owned(), "true".to_owned()),
        ("ipc.name".to_owned(), name),
        ("sharding.cpu_allocation".to_owned(), SHARDS.to_owned()),
    ]);
    let envs = resolve_config_paths(&overrides).expect("the [ipc] keys exist");
    let mut harness = TestHarness::builder()
        .cluster_nodes(1)
        .server(TestServerConfig::builder().extra_envs(envs).build())
        .build()
        .unwrap();

    harness.start().await.expect("the server boots");

    let server = harness.server();
    let pid = server.pid().expect("the server runs");
    assert_eq!(
        umask_of(pid),
        umask_of(std::process::id()),
        "the server inherits the umask of this test and must keep it"
    );
    assert_owner_can_enter(&server.data_path());
}

fn umask_of(pid: u32) -> String {
    fs::read_to_string(format!("/proc/{pid}/status"))
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("Umask:"))
        .expect("the kernel reports the umask")
        .trim()
        .to_owned()
}

fn assert_owner_can_enter(directory: &Path) {
    let mode = fs::metadata(directory).unwrap().permissions().mode();
    assert_ne!(
        mode & OWNER_SEARCH,
        0,
        "{} has mode {mode:o}",
        directory.display()
    );
    for entry in fs::read_dir(directory).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_dir() {
            assert_owner_can_enter(&entry.path());
        }
    }
}
