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

//! The server binary reports the identity the upgrade catalog expects of the candidate.

#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "a test fails loudly on a missing binary or a malformed identity"
)]

use server::build_identity::BuildIdentity;
use std::env;
use std::path::PathBuf;
use std::process::Command;
use upgrade::catalog::candidate_identity;
use upgrade::release::{ReleaseIdentity, ReportedIdentity};

#[test]
fn given_the_built_server_when_reporting_identity_should_match_the_candidate_catalog() {
    let server = server_executable();
    let output = Command::new(&server)
        .arg("--build-identity")
        .env_clear()
        .output()
        .expect("run iggy-server --build-identity");
    assert!(output.status.success(), "{output:?}");
    let reported: ReportedIdentity =
        serde_json::from_slice(&output.stdout).expect("one JSON identity line");

    let reported = ReleaseIdentity::try_from(reported).expect("a parsable identity");

    assert_eq!(reported, candidate_identity().expect("catalog"));
}

/// The server the workspace built next to this test, as the integration harness finds it.
fn server_executable() -> PathBuf {
    if let Some(path) = env::var_os("CARGO_BIN_EXE_iggy-server") {
        return PathBuf::from(path);
    }
    let file_name = format!("iggy-server{}", env::consts::EXE_SUFFIX);
    let test_binary = env::current_exe().expect("test executable path");
    test_binary
        .ancestors()
        .map(|directory| directory.join(&file_name))
        .find(|candidate| candidate.is_file())
        .unwrap_or_else(|| {
            panic!(
                "no {file_name} next to {}, run cargo build --bin iggy-server first",
                test_binary.display()
            )
        })
}

#[test]
fn given_the_current_server_when_reading_its_identity_should_match_the_catalog_in_process() {
    let reported: ReportedIdentity =
        serde_json::from_str(&BuildIdentity::current().to_string()).expect("server identity");
    assert_eq!(
        ReleaseIdentity::try_from(reported).expect("reported version"),
        candidate_identity().expect("catalog")
    );
}
