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

//! Runs a test alone in a child process of the test binary. A test that
//! changes or reads process-wide state, such as a resource limit or
//! [`DISK_USAGE`](server_common::DISK_USAGE), needs it when the tests run as
//! threads of one process.

use std::process::{Command, Stdio};

const CHILD_ENV: &str = "IGGY_JOURNAL_TEST_ALONE";
/// libtest also exits with success when `--exact` matches no test, so a
/// stale path must not pass as a passed test.
const ONE_TEST_PASSED: &str = "test result: ok. 1 passed;";

/// Whether the caller runs alone in its own process. If not, this runs the
/// test at `test_path` in a child process, panics unless it passed there,
/// and returns `false`.
pub fn in_own_process(test_path: &str) -> bool {
    if std::env::var_os(CHILD_ENV).is_some() {
        return true;
    }
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test_path])
        .env(CHILD_ENV, "1")
        .stdin(Stdio::null())
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&child.stdout);
    assert!(
        child.status.success() && stdout.contains(ONE_TEST_PASSED),
        "{test_path} did not pass alone:\n{stdout}\n{}",
        String::from_utf8_lossy(&child.stderr)
    );
    false
}
