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

//! The umask of each binary that the harness starts.
//!
//! A client that moves a connection to the shared memory link binds a socket,
//! and iceoryx2 sets the umask of the whole process to `0177` for that bind.
//! A child started in that moment keeps `0177` for its life, and a server
//! with it cannot enter its own data directory.

use std::fs;
use std::os::unix::process::CommandExt;
use std::process::Command;
use std::sync::OnceLock;
use tracing::warn;

const PROC_STATUS_PATH: &str = "/proc/self/status";
const UMASK_FIELD: &str = "Umask:";
const OCTAL_RADIX: u32 = 8;

/// `None` when `/proc` did not report the umask.
static CAPTURED_UMASK: OnceLock<Option<libc::mode_t>> = OnceLock::new();

/// Reads the umask of this process. Only the first call in a process reads
/// it. A harness calls it when it is built, before its binaries start and
/// before its clients exist.
///
/// `umask()` can only read the value by writing one, and that write races
/// with a bind, so the value comes from `/proc`.
pub(crate) fn capture() {
    // One read is enough: only tests marked serial create clients with the
    // link, and each of them builds its harness before its first client, so
    // the first harness of a process is built while no bind runs.
    CAPTURED_UMASK.get_or_init(|| {
        let umask = read_umask();
        if umask.is_none() {
            warn!(
                "{PROC_STATUS_PATH} reports no umask, so each binary that the harness starts gets the umask of this process at that moment"
            );
        }
        umask
    });
}

/// Makes the child of `command` start with the captured umask, not with the
/// umask of this process at the moment of the start. Without a captured
/// umask, `command` stays as it is.
pub(crate) fn inherit(command: &mut Command) {
    let Some(umask) = CAPTURED_UMASK.get().copied().flatten() else {
        return;
    };
    let hook = move || {
        // SAFETY: `umask` takes a plain mode value, has no precondition and
        // cannot fail.
        unsafe { libc::umask(umask) };
        Ok(())
    };
    // SAFETY: the hook runs in the forked child before `exec`, where only
    // async-signal-safe calls are sound. `umask` is one, and the hook touches
    // nothing but its own copy of `umask`.
    unsafe { command.pre_exec(hook) };
}

fn read_umask() -> Option<libc::mode_t> {
    fs::read_to_string(PROC_STATUS_PATH)
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix(UMASK_FIELD))
        .and_then(|value| libc::mode_t::from_str_radix(value.trim(), OCTAL_RADIX).ok())
}
