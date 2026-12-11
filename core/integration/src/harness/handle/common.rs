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

//! Process helpers that the handles of the harness share: binary lookup, log
//! capture, liveness checks and the SIGTERM then SIGKILL stop.

use std::env;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::thread;
use std::time::{Duration, Instant};

use crate::harness::error::TestBinaryError;

/// How many health probes a handle sends before it gives up. The MCP handle
/// uses three times as many.
pub const DEFAULT_HEALTH_CHECK_RETRIES: u32 = 1000;
/// The pause between two health probes, in milliseconds.
pub const DEFAULT_HEALTH_CHECK_INTERVAL_MS: u64 = 20;
/// How long a graceful stop waits after SIGTERM before it sends SIGKILL.
pub const SIGTERM_TIMEOUT: Duration = Duration::from_secs(5);
const SIGKILL_POLL_INTERVAL: Duration = Duration::from_millis(50);
const CARGO_BIN_EXE_PREFIX: &str = "CARGO_BIN_EXE_";

/// Returns the path of a binary that cargo built for the running test.
///
/// Cargo sets `CARGO_BIN_EXE_<name>` only for binaries of the test's own package. A binary of
/// another package is looked up in every ancestor directory of the test binary: cargo puts final
/// binaries in `target/<profile>/` and test binaries below it, at a depth that changes between
/// cargo versions (`deps/` before 1.100, `build/<package>/<hash>/out/` since then).
///
/// # Errors
///
/// When the path of the test binary cannot be read, or no ancestor directory
/// holds the binary ([`io::ErrorKind::NotFound`]).
pub fn cargo_bin_path(name: &str) -> io::Result<PathBuf> {
    if let Some(path) = env::var_os(format!("{CARGO_BIN_EXE_PREFIX}{name}")) {
        return Ok(PathBuf::from(path));
    }
    let file_name = format!("{name}{}", env::consts::EXE_SUFFIX);
    let test_binary = env::current_exe()?;
    test_binary
        .ancestors()
        .map(|directory| directory.join(&file_name))
        .find(|candidate| candidate.is_file())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "no {file_name} in any parent directory of {}, run `cargo build --bin {name}` first",
                    test_binary.display()
                ),
            )
        })
}

/// [`cargo_bin_path`] as a command, with the error that a failed start reports.
pub(crate) fn cargo_bin_command(name: &str) -> Result<Command, TestBinaryError> {
    cargo_bin_path(name)
        .map(Command::new)
        .map_err(|source| TestBinaryError::ProcessSpawn {
            binary: name.to_string(),
            source,
        })
}

/// Collect stdout and stderr logs from file paths.
#[must_use]
pub fn collect_logs(
    stdout_path: &Option<PathBuf>,
    stderr_path: &Option<PathBuf>,
) -> (String, String) {
    read_logs(stdout_path.as_deref(), stderr_path.as_deref())
}

/// [`collect_logs`] over borrowed paths.
pub(crate) fn read_logs(
    stdout_path: Option<&Path>,
    stderr_path: Option<&Path>,
) -> (String, String) {
    let stdout = stdout_path
        .and_then(|p| fs::read_to_string(p).ok())
        .unwrap_or_else(|| "[No stdout log]".to_string());

    let stderr = stderr_path
        .and_then(|p| fs::read_to_string(p).ok())
        .unwrap_or_else(|| "[No stderr log]".to_string());

    (stdout, stderr)
}

/// The binary's stderr content when it contains a panic report.
///
/// A dead async task leaves the process alive and every assertion green, so
/// without this check a test can pass over a server whose consensus pump
/// panicked; the report also drowns at the tail of the full log dump. Stderr
/// is quiet in normal operation, so returning it whole keeps the decisive
/// lines together with any abort context around them.
#[must_use]
pub fn stderr_panic_report(stderr_path: &Option<PathBuf>) -> Option<String> {
    let stderr = stderr_path
        .as_ref()
        .and_then(|p| fs::read_to_string(p).ok())?;
    let mut panics = stderr.lines().filter(|line| line.contains("panicked at"));
    if panics.any(|line| !is_blocking_pool_dispatch(line)) {
        Some(stderr.trim().to_string())
    } else {
        None
    }
}

/// Whether a panic came from dispatching work to compio's blocking pool.
///
/// The runtime catches these and hands them to the awaiting caller as an
/// error, so they cannot leave a dead task behind, which is the only thing
/// the check above exists for. Segment preallocation dispatches `fallocate`
/// to that pool while the shard proactors run with it disabled, so every
/// segment creation prints one and then falls back to buffered allocation.
fn is_blocking_pool_dispatch(panic_line: &str) -> bool {
    panic_line.contains("asyncify.rs")
}

/// Dump logs to stderr if we're panicking (for Drop impls).
pub fn dump_logs_on_panic(
    binary_name: &str,
    stdout_path: &Option<PathBuf>,
    stderr_path: &Option<PathBuf>,
) {
    if std::thread::panicking() {
        let (stdout, stderr) = collect_logs(stdout_path, stderr_path);
        eprintln!("{binary_name} stdout:\n{stdout}");
        eprintln!("{binary_name} stderr:\n{stderr}");
    }
}

/// Check if a process is alive by PID.
#[cfg(target_os = "linux")]
#[must_use]
pub fn is_process_alive(pid: u32) -> bool {
    let stat_path = format!("/proc/{pid}/stat");
    fs::read_to_string(&stat_path).is_ok_and(|content| {
        content.rfind(')').is_some_and(|state_start| {
            let state = content[state_start + 1..].trim().chars().next();
            !matches!(state, Some('Z' | 'X'))
        })
    })
}

/// Checks whether the caller can signal the process without sending a signal.
#[cfg(all(unix, not(target_os = "linux")))]
#[must_use]
#[expect(
    unsafe_code,
    reason = "`kill` with signal 0 takes only integers and sends no signal: it only checks that the process exists"
)]
pub fn is_process_alive(pid: u32) -> bool {
    unsafe { libc::kill(pid as libc::pid_t, 0) == 0 }
}

/// Reap a dead child by PID and describe how it exited.
///
/// The description names the exit code, or the terminating signal and
/// whether a core was dumped. `waitpid` only succeeds from the spawning
/// process; returns None when the child is still running or was already
/// reaped by another waiter.
#[cfg(unix)]
#[must_use]
#[expect(
    unsafe_code,
    reason = "`status` is a live local, so `waitpid` writes its result through a valid pointer"
)]
pub fn reap_exit_status(pid: u32) -> Option<String> {
    let mut status: libc::c_int = 0;
    let reaped = unsafe { libc::waitpid(pid as libc::pid_t, &raw mut status, libc::WNOHANG) };
    if reaped != pid as libc::pid_t {
        return None;
    }
    if libc::WIFEXITED(status) {
        return Some(format!("exited with code {}", libc::WEXITSTATUS(status)));
    }
    if libc::WIFSIGNALED(status) {
        return Some(format!(
            "killed by signal {} (core dumped: {})",
            libc::WTERMSIG(status),
            libc::WCOREDUMP(status)
        ));
    }
    Some(format!("unrecognized wait status {status}"))
}

/// A child after [`graceful_kill`], ready for final cleanup
/// (`wait_with_output`).
pub struct GracefulKill {
    /// The child after the stop. `wait_with_output` waits for it, reaps it and
    /// reads its pipes.
    pub child: Child,
    /// The child outlived the SIGTERM grace period and got SIGKILL.
    pub killed_after_timeout: bool,
    /// Polling the child failed, so whether it exited inside the grace is
    /// unknown.
    pub wait_error: Option<io::ErrorKind>,
}

/// Gracefully stop a child process: SIGTERM, wait up to
/// [`SIGTERM_TIMEOUT`], then SIGKILL.
#[must_use]
pub fn graceful_kill(child: Child) -> GracefulKill {
    send_sigterm(&child);
    wait_or_kill(child, Instant::now() + SIGTERM_TIMEOUT)
}

/// The first half of [`graceful_kill`], for callers that signal several
/// processes before waiting for any of them.
#[expect(
    unsafe_code,
    reason = "`kill` takes only integers and touches no memory of this process"
)]
pub fn send_sigterm(child: &Child) {
    unsafe {
        libc::kill(child.id() as libc::pid_t, libc::SIGTERM);
    }
}

/// The second half of [`graceful_kill`]: wait for a child that already got
/// SIGTERM until `deadline`, then SIGKILL it.
#[must_use]
pub fn wait_or_kill(mut child: Child, deadline: Instant) -> GracefulKill {
    // Polls once even past the deadline: a caller that waited for other
    // children first may reach this one after it already exited in time.
    loop {
        match child.try_wait() {
            Ok(None) if Instant::now() < deadline => thread::sleep(SIGKILL_POLL_INTERVAL),
            Ok(None) => break,
            Ok(Some(_)) => {
                return GracefulKill {
                    child,
                    killed_after_timeout: false,
                    wait_error: None,
                };
            }
            Err(error) => {
                return GracefulKill {
                    child,
                    killed_after_timeout: false,
                    wait_error: Some(error.kind()),
                };
            }
        }
    }

    #[expect(
        unsafe_code,
        reason = "`kill` takes only integers and touches no memory of this process"
    )]
    unsafe {
        libc::kill(child.id() as libc::pid_t, libc::SIGKILL);
    }

    GracefulKill {
        child,
        killed_after_timeout: true,
        wait_error: None,
    }
}
