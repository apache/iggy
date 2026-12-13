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

use crate::ids::{BootIdentity, Digest, NodeSlot};
use crate::release::{ReleaseIdentity, ReportedIdentity};
use async_trait::async_trait;
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::process::Signal;
#[cfg(target_os = "linux")]
use rustix::process::{Pid, PidfdFlags, pidfd_open, pidfd_send_signal};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::fd::OwnedFd;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// The kernel's identity of the current machine boot.
pub const KERNEL_BOOT_ID_PATH: &str = "/proc/sys/kernel/random/boot_id";
/// The flag that makes `iggy-server` print its build identity and exit.
pub const BUILD_IDENTITY_FLAG: &str = "--build-identity";
/// The index of `starttime` among the `/proc/<pid>/stat` fields after the command name.
const STAT_START_INDEX: usize = 19;
const BOOT_DOMAIN: &[u8] = b"iggy-upgrade boot identity";

/// An operating system process id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ProcessId(pub u32);

/// The start time of a process in clock ticks since the machine booted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct StartTicks(pub u64);

/// The kernel's random identity of one machine boot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct KernelBoot(pub u128);

/// The proven identity of one process lifetime on a slot.
///
/// A pid alone can be reused. The pid, its start time and the machine boot
/// together name one lifetime, and the supervisor signals only through a
/// pidfd opened before that identity was checked again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessIdentity {
    /// The slot the process serves.
    pub slot: NodeSlot,
    /// The process id.
    pub pid: ProcessId,
    /// The start time of the process.
    pub start: StartTicks,
    /// The machine boot the process runs in.
    pub kernel_boot: KernelBoot,
    /// The boot identity derived from the three above.
    pub boot: BootIdentity,
    /// The digest of the executable the process runs.
    pub executable: Digest,
    /// The digest of the configuration the slot launches with.
    pub configuration: Digest,
}

/// How the supervisor launches one slot: exactly these files, arguments and variables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotLaunch {
    /// The slot.
    pub slot: NodeSlot,
    /// The absolute path of the executable the slot runs now.
    pub executable: PathBuf,
    /// The absolute path of the slot's data directory, its volume.
    pub data_directory: PathBuf,
    /// The configuration file the environment names, digested with the launch.
    pub configuration: Option<PathBuf>,
    /// The arguments, `--replica-id` included.
    pub arguments: Vec<String>,
    /// The whole environment. Nothing is inherited.
    pub environment: BTreeMap<String, String>,
    /// The working directory of the process.
    pub working_directory: PathBuf,
    /// The file that receives the process output.
    pub log_file: PathBuf,
}

/// An executable as its bytes and its own report identify it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutableIdentity {
    /// The path.
    pub path: PathBuf,
    /// The digest of its bytes.
    pub digest: Digest,
    /// What `--build-identity` reported.
    pub release: ReleaseIdentity,
}

/// The executable a plan selected, pinned by its bytes and its own report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SelectedExecutable {
    /// The absolute path.
    pub path: PathBuf,
    /// The digest of its bytes when the plan was made.
    pub digest: Digest,
    /// What it reported when the plan was made.
    pub identity: ReleaseIdentity,
}

/// What became of a recorded process lifetime.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
#[strum(serialize_all = "snake_case")]
pub enum ProcessState {
    /// The same lifetime still runs.
    Running,
    /// The lifetime ended. Its pid may now belong to another process.
    Exited,
}

/// How a stop ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StopReport {
    /// Whether the grace period ran out and the process was killed.
    pub forced: bool,
}

/// What the supervisor refused, by kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
#[strum(serialize_all = "snake_case")]
pub enum ExecutorRefusal {
    /// The process no longer matches the recorded lifetime, so it is never signaled.
    IdentityMismatch,
    /// Another process still uses the slot's data directory.
    VolumeHeld,
    /// The executable bytes or identity differ from the plan.
    ExecutableChanged,
    /// The executable did not start.
    StartFailed,
    /// The supervisor cannot observe or act on the machine.
    Unavailable,
}

/// A supervisor that cannot act.
#[derive(Debug, thiserror::Error)]
pub enum SupervisorError {
    /// A file or process operation failed.
    #[error("cannot use {path}: {source}")]
    Io {
        /// The path.
        path: PathBuf,
        /// The cause.
        #[source]
        source: io::Error,
    },
    /// A configured path is relative.
    #[error("the path {0} must be absolute")]
    NotAbsolute(PathBuf),
    /// No launch is configured for the slot.
    #[error("no launch is configured for {0}")]
    UnknownSlot(NodeSlot),
    /// Two slots share a data directory.
    #[error("the data directories {first} and {second} overlap")]
    OverlappingVolumes {
        /// One directory.
        first: PathBuf,
        /// The other.
        second: PathBuf,
    },
    /// The supervisor already holds a running process for the slot.
    #[error("{slot} already runs as process {pid}")]
    AlreadyRunning {
        /// The slot.
        slot: NodeSlot,
        /// Its process.
        pid: u32,
    },
    /// The executable bytes differ from the expected digest.
    #[error("the executable {path} has digest {found}, the plan expects {expected}")]
    ExecutableMismatch {
        /// The executable.
        path: PathBuf,
        /// The digest the plan expects.
        expected: Digest,
        /// The digest found.
        found: Digest,
    },
    /// The executable did not report a usable build identity.
    #[error("the executable {path} reported no build identity: {detail}")]
    BuildIdentity {
        /// The executable.
        path: PathBuf,
        /// What went wrong.
        detail: String,
    },
    /// The process no longer matches the recorded lifetime.
    #[error("process {pid} of {slot} no longer matches the recorded boot and is never signaled")]
    IdentityMismatch {
        /// The slot.
        slot: NodeSlot,
        /// The pid.
        pid: u32,
    },
    /// Other processes still use the data directory.
    #[error("processes {pids:?} still use the data directory of {slot}")]
    VolumeHeld {
        /// The slot.
        slot: NodeSlot,
        /// The processes.
        pids: Vec<u32>,
    },
    /// The executable could not be spawned.
    #[error("cannot start {path}: {source}")]
    Spawn {
        /// The executable.
        path: PathBuf,
        /// The cause.
        #[source]
        source: io::Error,
    },
    /// A signal could not be delivered.
    #[error("cannot signal process {pid}: {source}")]
    Signal {
        /// The pid.
        pid: u32,
        /// The cause.
        #[source]
        source: io::Error,
    },
    /// The process did not exit even after it was killed.
    #[error("process {pid} of {slot} did not exit")]
    StopFailed {
        /// The slot.
        slot: NodeSlot,
        /// The pid.
        pid: u32,
    },
    /// A kernel file had an unexpected format.
    #[error("cannot parse {0}")]
    Parse(PathBuf),
}

/// An executor action that failed, with whether its effect may have happened.
#[derive(Debug, thiserror::Error)]
pub enum ExecutorError {
    /// The action was refused or failed before any effect.
    #[error("{kind}: {detail}")]
    Refused {
        /// What kind of refusal.
        kind: ExecutorRefusal,
        /// Human context without secrets.
        detail: String,
    },
    /// The action may have taken effect, so it must be reconciled.
    #[error("the outcome is unknown: {0}")]
    Uncertain(String),
}

/// The process control the rolling controller needs, one slot at a time.
#[async_trait]
pub trait SlotExecutor: Send + Sync {
    /// Prove `recorded` again. A lifetime that cannot be proven reads as exited.
    async fn probe(&mut self, recorded: &ProcessIdentity) -> Result<ProcessState, ExecutorError>;
    /// Stop exactly `recorded`, gracefully first, and wait until it exited.
    async fn stop(&mut self, recorded: &ProcessIdentity) -> Result<StopReport, ExecutorError>;
    /// Every process that uses the data directory of `slot`, identified.
    async fn occupants(&mut self, slot: NodeSlot) -> Result<Vec<ProcessIdentity>, ExecutorError>;
    /// Start `slot` on its own disk with `selected`, after proving its bytes
    /// and its reported identity are still the ones the plan selected.
    async fn start(
        &mut self,
        slot: NodeSlot,
        selected: &SelectedExecutable,
    ) -> Result<ProcessIdentity, ExecutorError>;
    /// The build identity the running image of `process` reports.
    async fn release_of(
        &mut self,
        process: &ProcessIdentity,
    ) -> Result<ReleaseIdentity, ExecutorError>;
}

/// The Linux local executor of exactly the configured processes and volumes.
#[derive(Debug)]
pub struct Supervisor {
    launches: BTreeMap<NodeSlot, SlotLaunch>,
    held: BTreeMap<NodeSlot, Held>,
    kernel_boot: KernelBoot,
}

#[derive(Debug)]
struct Held {
    identity: ProcessIdentity,
    pidfd: OwnedFd,
    child: Option<Child>,
}

impl Supervisor {
    /// A supervisor of `launches`.
    ///
    /// # Errors
    /// Returns [`SupervisorError::NotAbsolute`] for a relative path,
    /// [`SupervisorError::OverlappingVolumes`] when two data directories
    /// nest, or the failure to read the machine boot.
    pub fn new(launches: impl IntoIterator<Item = SlotLaunch>) -> Result<Self, SupervisorError> {
        let mut by_slot = BTreeMap::new();
        for launch in launches {
            for path in [
                &launch.executable,
                &launch.data_directory,
                &launch.working_directory,
                &launch.log_file,
            ]
            .into_iter()
            .chain(launch.configuration.as_ref())
            {
                if !path.is_absolute() {
                    return Err(SupervisorError::NotAbsolute(path.clone()));
                }
            }
            let launch = SlotLaunch {
                data_directory: canonical(&launch.data_directory),
                ..launch
            };
            let _: Option<SlotLaunch> = by_slot.insert(launch.slot, launch);
        }
        let directories: Vec<&PathBuf> = by_slot
            .values()
            .map(|launch| &launch.data_directory)
            .collect();
        for (index, first) in directories.iter().enumerate() {
            for second in directories.iter().skip(index.saturating_add(1)) {
                if first.starts_with(second) || second.starts_with(first) {
                    return Err(SupervisorError::OverlappingVolumes {
                        first: (*first).clone(),
                        second: (*second).clone(),
                    });
                }
            }
        }
        Ok(Self {
            launches: by_slot,
            held: BTreeMap::new(),
            kernel_boot: kernel_boot()?,
        })
    }

    /// The launch configured for `slot`.
    ///
    /// # Errors
    /// Returns [`SupervisorError::UnknownSlot`] for an unconfigured slot.
    pub fn launch(&self, slot: NodeSlot) -> Result<&SlotLaunch, SupervisorError> {
        self.launches
            .get(&slot)
            .ok_or(SupervisorError::UnknownSlot(slot))
    }

    /// Every configured slot.
    pub fn slots(&self) -> impl Iterator<Item = NodeSlot> + '_ {
        self.launches.keys().copied()
    }

    /// The digest of the launch inputs of `slot`: configuration file bytes,
    /// arguments, environment and working directory. Secrets enter only the digest.
    ///
    /// # Errors
    /// Returns the failure to read the configuration file.
    pub fn configuration_digest(&self, slot: NodeSlot) -> Result<Digest, SupervisorError> {
        let launch = self.launch(slot)?;
        let file = launch
            .configuration
            .as_deref()
            .map(digest_file)
            .transpose()?;
        let inputs = LaunchDigestInputs {
            configuration: file,
            arguments: &launch.arguments,
            environment: &launch.environment,
            working_directory: &launch.working_directory,
        };
        serde_json::to_vec(&inputs)
            .map(|bytes| Digest::of(&bytes))
            .map_err(|_| SupervisorError::Parse(launch.working_directory.clone()))
    }

    /// Start `slot` with `executable`, whose bytes must have `expected`, on its own disk.
    ///
    /// # Errors
    /// Returns [`SupervisorError::AlreadyRunning`] or
    /// [`SupervisorError::VolumeHeld`] when the slot is busy,
    /// [`SupervisorError::ExecutableMismatch`] when the file or the running
    /// image has other bytes, or the spawn failure.
    pub fn start(
        &mut self,
        slot: NodeSlot,
        executable: &Path,
        expected: Digest,
    ) -> Result<ProcessIdentity, SupervisorError> {
        if let Some(held) = self.held.get_mut(&slot)
            && !exited(held)?
        {
            return Err(SupervisorError::AlreadyRunning {
                slot,
                pid: held.identity.pid.0,
            });
        }
        let _: Option<Held> = self.held.remove(&slot);
        let holders = self.volume_holders(slot)?;
        if !holders.is_empty() {
            return Err(SupervisorError::VolumeHeld {
                slot,
                pids: holders.iter().map(|pid| pid.0).collect(),
            });
        }
        let found = digest_file(executable)?;
        if found != expected {
            return Err(SupervisorError::ExecutableMismatch {
                path: executable.to_path_buf(),
                expected,
                found,
            });
        }
        let configuration = self.configuration_digest(slot)?;
        let launch = self.launch(slot)?;
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&launch.log_file)
            .map_err(io_at(&launch.log_file))?;
        let log_copy = log.try_clone().map_err(io_at(&launch.log_file))?;
        let mut command = Command::new(executable);
        let _: &mut Command = command
            .args(&launch.arguments)
            .env_clear()
            .envs(&launch.environment)
            .current_dir(&launch.working_directory)
            .stdin(Stdio::null())
            .stdout(log)
            .stderr(log_copy)
            .process_group(0);
        let mut child = command.spawn().map_err(|source| SupervisorError::Spawn {
            path: executable.to_path_buf(),
            source,
        })?;
        let pid = ProcessId(child.id());
        let held = match self.prove_child(slot, &child, configuration) {
            Ok(identity) if identity.executable == expected => pidfd_of(pid).map(|pidfd| Held {
                identity,
                pidfd,
                child: None,
            }),
            Ok(identity) => Err(SupervisorError::ExecutableMismatch {
                path: executable.to_path_buf(),
                expected,
                found: identity.executable,
            }),
            Err(error) => Err(error),
        };
        match held {
            Ok(held) => {
                let identity = held.identity;
                let _: Option<Held> = self.held.insert(
                    slot,
                    Held {
                        child: Some(child),
                        ..held
                    },
                );
                tracing::info!(
                    slot = slot.0,
                    pid = pid.0,
                    boot = %identity.boot.0,
                    "The supervisor started {slot} as process {} with executable {}.",
                    pid.0,
                    identity.executable
                );
                Ok(identity)
            }
            Err(error) => {
                // Our own unreaped child cannot have its pid reused, so killing it is exact.
                if let Err(kill) = child.kill().and_then(|()| child.wait().map(|_| ())) {
                    tracing::warn!(
                        slot = slot.0,
                        pid = pid.0,
                        "The unproven process {} of {slot} could not be removed: {kill}.",
                        pid.0
                    );
                }
                Err(error)
            }
        }
    }

    /// Prove `recorded` again and hold its pidfd. A lifetime that cannot be
    /// proven reads as exited, so the supervisor never signals its pid.
    ///
    /// # Errors
    /// Returns the failure to read the process tables.
    pub fn probe(&mut self, recorded: &ProcessIdentity) -> Result<ProcessState, SupervisorError> {
        if let Some(held) = self.held.get_mut(&recorded.slot)
            && held.identity.boot == recorded.boot
        {
            if exited(held)? {
                let _: Option<Held> = self.held.remove(&recorded.slot);
                return Ok(ProcessState::Exited);
            }
            return Ok(ProcessState::Running);
        }
        if recorded.kernel_boot != self.kernel_boot {
            return Ok(ProcessState::Exited);
        }
        // Opened before the identity check, so the pidfd names the lifetime the check proves.
        let Ok(pidfd) = pidfd_of(recorded.pid) else {
            return Ok(ProcessState::Exited);
        };
        match stat_of(recorded.pid) {
            Some(stat) if stat.start == recorded.start && !stat.zombie => {}
            Some(_) | None => return Ok(ProcessState::Exited),
        }
        let _: Option<Held> = self.held.insert(
            recorded.slot,
            Held {
                identity: *recorded,
                pidfd,
                child: None,
            },
        );
        Ok(ProcessState::Running)
    }

    /// Send a graceful stop to exactly `recorded`.
    ///
    /// # Errors
    /// Returns [`SupervisorError::IdentityMismatch`] when the lifetime cannot
    /// be proven, so nothing is signaled, or the signal failure.
    pub fn signal_stop(
        &mut self,
        recorded: &ProcessIdentity,
    ) -> Result<ProcessState, SupervisorError> {
        self.signal(recorded, Signal::TERM)
    }

    /// Kill exactly `recorded` after its grace period ran out.
    ///
    /// # Errors
    /// As for [`Self::signal_stop`].
    pub fn kill(&mut self, recorded: &ProcessIdentity) -> Result<ProcessState, SupervisorError> {
        self.signal(recorded, Signal::KILL)
    }

    /// Whether `recorded` exited, waiting at most `timeout`. Reaps an own child.
    ///
    /// # Errors
    /// Returns the failure to poll the process.
    pub fn wait_exit(
        &mut self,
        recorded: &ProcessIdentity,
        timeout: Duration,
    ) -> Result<bool, SupervisorError> {
        let Some(held) = self
            .held
            .get_mut(&recorded.slot)
            .filter(|held| held.identity.boot == recorded.boot)
        else {
            return Ok(self.probe(recorded)? == ProcessState::Exited);
        };
        let ended = wait_readable(&held.pidfd, timeout, recorded.pid)? || exited(held)?;
        if ended {
            let _: bool = exited(held)?;
            let _: Option<Held> = self.held.remove(&recorded.slot);
        }
        Ok(ended)
    }

    /// Stop exactly `recorded`: a graceful signal, `grace` to exit, then a kill.
    ///
    /// # Errors
    /// As for [`Self::signal_stop`], or [`SupervisorError::StopFailed`].
    pub fn stop(
        &mut self,
        recorded: &ProcessIdentity,
        grace: Duration,
    ) -> Result<StopReport, SupervisorError> {
        if self.signal_stop(recorded)? == ProcessState::Exited || self.wait_exit(recorded, grace)? {
            return Ok(StopReport { forced: false });
        }
        tracing::warn!(
            slot = recorded.slot.0,
            pid = recorded.pid.0,
            "Process {} of {} did not exit within its grace period and is killed.",
            recorded.pid.0,
            recorded.slot
        );
        if self.kill(recorded)? == ProcessState::Exited || self.wait_exit(recorded, grace)? {
            return Ok(StopReport { forced: true });
        }
        Err(SupervisorError::StopFailed {
            slot: recorded.slot,
            pid: recorded.pid.0,
        })
    }

    /// Every process that uses the data directory of `slot`, identified.
    ///
    /// # Errors
    /// Returns the failure to read the process tables.
    pub fn occupants(&self, slot: NodeSlot) -> Result<Vec<ProcessIdentity>, SupervisorError> {
        let configuration = self.configuration_digest(slot)?;
        let mut identities = Vec::new();
        for pid in self.volume_holders(slot)? {
            if let Some(identity) = self.identify(slot, pid, configuration) {
                identities.push(identity);
            }
        }
        Ok(identities)
    }

    /// The processes whose working directory, executable or open files lie
    /// in the data directory of `slot`. Processes of other users are not visible.
    ///
    /// # Errors
    /// Returns the failure to list the process table.
    pub fn volume_holders(&self, slot: NodeSlot) -> Result<Vec<ProcessId>, SupervisorError> {
        let volume = &self.launch(slot)?.data_directory;
        let own = std::process::id();
        let proc_root = Path::new("/proc");
        let mut holders = Vec::new();
        for entry in fs::read_dir(proc_root).map_err(io_at(proc_root))? {
            let Ok(entry) = entry else { continue };
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse::<u32>().ok())
                .filter(|pid| *pid != own)
            else {
                continue;
            };
            let base = entry.path();
            let uses =
                |link: &Path| fs::read_link(link).is_ok_and(|target| target.starts_with(volume));
            let in_volume = uses(&base.join("cwd"))
                || fs::read_dir(base.join("fd")).is_ok_and(|descriptors| {
                    descriptors
                        .filter_map(Result::ok)
                        .any(|descriptor| uses(&descriptor.path()))
                });
            if in_volume && stat_of(ProcessId(pid)).is_some_and(|stat| !stat.zombie) {
                holders.push(ProcessId(pid));
            }
        }
        Ok(holders)
    }

    /// Run `executable --build-identity` and digest its bytes. The digest
    /// catches another executable that reports the same identity.
    ///
    /// # Errors
    /// Returns [`SupervisorError::BuildIdentity`] when the executable reports
    /// nothing usable, or the failure to read it.
    pub fn executable_identity(executable: &Path) -> Result<ExecutableIdentity, SupervisorError> {
        if !executable.is_absolute() {
            return Err(SupervisorError::NotAbsolute(executable.to_path_buf()));
        }
        let digest = digest_file(executable)?;
        let output = Command::new(executable)
            .arg(BUILD_IDENTITY_FLAG)
            .env_clear()
            .stdin(Stdio::null())
            .output()
            .map_err(|source| SupervisorError::Spawn {
                path: executable.to_path_buf(),
                source,
            })?;
        let refuse = |detail: String| SupervisorError::BuildIdentity {
            path: executable.to_path_buf(),
            detail,
        };
        if !output.status.success() {
            return Err(refuse(format!("exit status {}", output.status)));
        }
        let text = String::from_utf8_lossy(&output.stdout);
        let line = text
            .lines()
            .map(str::trim)
            .find(|line| line.starts_with('{'))
            .ok_or_else(|| refuse("no JSON line".to_owned()))?;
        let reported: ReportedIdentity =
            serde_json::from_str(line).map_err(|error| refuse(error.to_string()))?;
        let release =
            ReleaseIdentity::try_from(reported).map_err(|error| refuse(error.to_string()))?;
        if digest_file(executable)? != digest {
            return Err(refuse("the file changed while it reported".to_owned()));
        }
        Ok(ExecutableIdentity {
            path: executable.to_path_buf(),
            digest,
            release,
        })
    }

    fn signal(
        &mut self,
        recorded: &ProcessIdentity,
        signal: Signal,
    ) -> Result<ProcessState, SupervisorError> {
        if self.probe(recorded)? == ProcessState::Exited {
            return Ok(ProcessState::Exited);
        }
        let held = self
            .held
            .get(&recorded.slot)
            .ok_or(SupervisorError::IdentityMismatch {
                slot: recorded.slot,
                pid: recorded.pid.0,
            })?;
        match pidfd_send_signal(&held.pidfd, signal) {
            Ok(()) => Ok(ProcessState::Running),
            Err(rustix::io::Errno::SRCH) => Ok(ProcessState::Exited),
            Err(error) => Err(SupervisorError::Signal {
                pid: recorded.pid.0,
                source: error.into(),
            }),
        }
    }

    fn prove_child(
        &self,
        slot: NodeSlot,
        child: &Child,
        configuration: Digest,
    ) -> Result<ProcessIdentity, SupervisorError> {
        let pid = ProcessId(child.id());
        self.identify(slot, pid, configuration)
            .ok_or_else(|| SupervisorError::Parse(proc_path(pid, "stat")))
    }

    /// The identity of `pid` now, `None` when it already exited.
    fn identify(
        &self,
        slot: NodeSlot,
        pid: ProcessId,
        configuration: Digest,
    ) -> Option<ProcessIdentity> {
        let stat = stat_of(pid).filter(|stat| !stat.zombie)?;
        let executable = digest_file(&proc_path(pid, "exe")).ok()?;
        if stat_of(pid).is_none_or(|again| again.start != stat.start) {
            return None;
        }
        Some(ProcessIdentity {
            slot,
            pid,
            start: stat.start,
            kernel_boot: self.kernel_boot,
            boot: boot_identity(self.kernel_boot, pid, stat.start),
            executable,
            configuration,
        })
    }
}

/// The supervisor behind the controller's executor interface.
#[derive(Debug)]
pub struct LocalExecutor {
    supervisor: Supervisor,
    grace: Duration,
    poll_interval: Duration,
}

impl LocalExecutor {
    /// An executor over `supervisor` that waits `grace` for a graceful exit.
    #[must_use]
    pub const fn new(supervisor: Supervisor, grace: Duration, poll_interval: Duration) -> Self {
        Self {
            supervisor,
            grace,
            poll_interval,
        }
    }

    /// The supervisor.
    #[must_use]
    pub const fn supervisor(&self) -> &Supervisor {
        &self.supervisor
    }

    /// The supervisor, to stop or start slots outside a plan.
    pub const fn supervisor_mut(&mut self) -> &mut Supervisor {
        &mut self.supervisor
    }
}

#[async_trait]
impl SlotExecutor for LocalExecutor {
    async fn probe(&mut self, recorded: &ProcessIdentity) -> Result<ProcessState, ExecutorError> {
        Ok(self.supervisor.probe(recorded)?)
    }

    async fn stop(&mut self, recorded: &ProcessIdentity) -> Result<StopReport, ExecutorError> {
        if self.supervisor.signal_stop(recorded)? == ProcessState::Exited {
            return Ok(StopReport { forced: false });
        }
        let mut forced = false;
        let mut deadline = Instant::now() + self.grace;
        loop {
            if self.supervisor.wait_exit(recorded, Duration::ZERO)? {
                return Ok(StopReport { forced });
            }
            if Instant::now() >= deadline {
                if forced {
                    return Err(SupervisorError::StopFailed {
                        slot: recorded.slot,
                        pid: recorded.pid.0,
                    }
                    .into());
                }
                tracing::warn!(
                    slot = recorded.slot.0,
                    pid = recorded.pid.0,
                    "Process {} of {} did not exit within its grace period and is killed.",
                    recorded.pid.0,
                    recorded.slot
                );
                let _: ProcessState = self.supervisor.kill(recorded)?;
                forced = true;
                deadline = Instant::now() + self.grace;
            }
            tokio::time::sleep(self.poll_interval).await;
        }
    }

    async fn occupants(&mut self, slot: NodeSlot) -> Result<Vec<ProcessIdentity>, ExecutorError> {
        Ok(self.supervisor.occupants(slot)?)
    }

    async fn start(
        &mut self,
        slot: NodeSlot,
        selected: &SelectedExecutable,
    ) -> Result<ProcessIdentity, ExecutorError> {
        let reported = Supervisor::executable_identity(&selected.path)?;
        if (reported.digest, &reported.release) != (selected.digest, &selected.identity) {
            return Err(SupervisorError::ExecutableMismatch {
                path: selected.path.clone(),
                expected: selected.digest,
                found: reported.digest,
            }
            .into());
        }
        Ok(self
            .supervisor
            .start(slot, &selected.path, selected.digest)?)
    }

    async fn release_of(
        &mut self,
        process: &ProcessIdentity,
    ) -> Result<ReleaseIdentity, ExecutorError> {
        if self.supervisor.probe(process)? == ProcessState::Exited {
            return Err(SupervisorError::IdentityMismatch {
                slot: process.slot,
                pid: process.pid.0,
            }
            .into());
        }
        let reported = Supervisor::executable_identity(&proc_path(process.pid, "exe"))?;
        if reported.digest != process.executable {
            return Err(SupervisorError::ExecutableMismatch {
                path: proc_path(process.pid, "exe"),
                expected: process.executable,
                found: reported.digest,
            }
            .into());
        }
        Ok(reported.release)
    }
}

impl From<SupervisorError> for ExecutorError {
    fn from(error: SupervisorError) -> Self {
        let kind = match &error {
            SupervisorError::IdentityMismatch { .. } => ExecutorRefusal::IdentityMismatch,
            SupervisorError::VolumeHeld { .. } | SupervisorError::AlreadyRunning { .. } => {
                ExecutorRefusal::VolumeHeld
            }
            SupervisorError::ExecutableMismatch { .. } | SupervisorError::BuildIdentity { .. } => {
                ExecutorRefusal::ExecutableChanged
            }
            SupervisorError::Spawn { .. } => ExecutorRefusal::StartFailed,
            SupervisorError::Io { .. }
            | SupervisorError::NotAbsolute(_)
            | SupervisorError::UnknownSlot(_)
            | SupervisorError::OverlappingVolumes { .. }
            | SupervisorError::Signal { .. }
            | SupervisorError::StopFailed { .. }
            | SupervisorError::Parse(_) => ExecutorRefusal::Unavailable,
        };
        Self::Refused {
            kind,
            detail: error.to_string(),
        }
    }
}

#[derive(Serialize)]
struct LaunchDigestInputs<'launch> {
    configuration: Option<Digest>,
    arguments: &'launch [String],
    environment: &'launch BTreeMap<String, String>,
    working_directory: &'launch Path,
}

#[derive(Debug, Clone, Copy)]
struct Stat {
    start: StartTicks,
    zombie: bool,
}

/// The digest of the bytes of `path`, streamed.
///
/// # Errors
/// Returns the failure to read the file.
pub fn digest_file(path: &Path) -> Result<Digest, SupervisorError> {
    let file = File::open(path).map_err(io_at(path))?;
    let mut hasher = blake3::Hasher::new();
    let _: &mut blake3::Hasher = hasher.update_reader(file).map_err(io_at(path))?;
    Ok(Digest(*hasher.finalize().as_bytes()))
}

/// The boot identity of one process lifetime.
#[must_use]
pub fn boot_identity(kernel_boot: KernelBoot, pid: ProcessId, start: StartTicks) -> BootIdentity {
    let mut hasher = blake3::Hasher::new();
    let _: &mut blake3::Hasher = hasher
        .update(BOOT_DOMAIN)
        .update(&kernel_boot.0.to_le_bytes())
        .update(&pid.0.to_le_bytes())
        .update(&start.0.to_le_bytes());
    let digest = hasher.finalize();
    let mut low = [0_u8; 16];
    low.copy_from_slice(&digest.as_bytes()[..16]);
    BootIdentity(u128::from_le_bytes(low))
}

/// The machine boot this supervisor runs in.
///
/// # Errors
/// Returns the failure to read or parse the kernel's boot id.
pub fn kernel_boot() -> Result<KernelBoot, SupervisorError> {
    if cfg!(not(target_os = "linux")) {
        return Err(unsupported_platform());
    }
    let path = Path::new(KERNEL_BOOT_ID_PATH);
    let text = fs::read_to_string(path).map_err(io_at(path))?;
    let hex: String = text
        .trim()
        .chars()
        .filter(|character| *character != '-')
        .collect();
    u128::from_str_radix(&hex, 16)
        .map(KernelBoot)
        .map_err(|_| SupervisorError::Parse(path.to_path_buf()))
}

fn stat_of(pid: ProcessId) -> Option<Stat> {
    let text = fs::read_to_string(proc_path(pid, "stat")).ok()?;
    let after_name = text.get(text.rfind(')')?.saturating_add(1)..)?;
    let mut fields = after_name.split_whitespace();
    let state = fields.next()?;
    let start = fields
        .nth(STAT_START_INDEX.saturating_sub(1))?
        .parse()
        .ok()?;
    Some(Stat {
        start: StartTicks(start),
        zombie: state == "Z" || state == "X",
    })
}

fn unsupported_platform() -> SupervisorError {
    SupervisorError::Io {
        path: PathBuf::from(KERNEL_BOOT_ID_PATH),
        source: io::Error::new(
            io::ErrorKind::Unsupported,
            "local process supervision requires Linux",
        ),
    }
}

#[cfg(not(target_os = "linux"))]
const fn pidfd_send_signal(_pidfd: &OwnedFd, _signal: Signal) -> rustix::io::Result<()> {
    Err(rustix::io::Errno::NOSYS)
}

#[cfg(not(target_os = "linux"))]
fn pidfd_of(_pid: ProcessId) -> Result<OwnedFd, SupervisorError> {
    Err(unsupported_platform())
}

#[cfg(target_os = "linux")]
fn pidfd_of(pid: ProcessId) -> Result<OwnedFd, SupervisorError> {
    let raw = i32::try_from(pid.0).map_err(|_| SupervisorError::Parse(proc_path(pid, "stat")))?;
    let pid_handle =
        Pid::from_raw(raw).ok_or_else(|| SupervisorError::Parse(proc_path(pid, "stat")))?;
    pidfd_open(pid_handle, PidfdFlags::empty()).map_err(|error| SupervisorError::Signal {
        pid: pid.0,
        source: error.into(),
    })
}

/// Whether the process behind `pidfd` exited within `timeout`.
fn wait_readable(
    pidfd: &OwnedFd,
    timeout: Duration,
    pid: ProcessId,
) -> Result<bool, SupervisorError> {
    let timespec =
        Timespec::try_from(timeout).map_err(|_| SupervisorError::Parse(proc_path(pid, "stat")))?;
    let mut descriptors = [PollFd::new(pidfd, PollFlags::IN)];
    match poll(&mut descriptors, Some(&timespec)) {
        Ok(ready) => Ok(ready > 0),
        Err(rustix::io::Errno::INTR) => Ok(false),
        Err(error) => Err(SupervisorError::Signal {
            pid: pid.0,
            source: error.into(),
        }),
    }
}

/// Whether the held process exited, reaping it when it is our child.
fn exited(held: &mut Held) -> Result<bool, SupervisorError> {
    if let Some(child) = held.child.as_mut() {
        return child
            .try_wait()
            .map(|status| status.is_some())
            .map_err(|source| SupervisorError::Signal {
                pid: held.identity.pid.0,
                source,
            });
    }
    wait_readable(&held.pidfd, Duration::ZERO, held.identity.pid)
}

fn proc_path(pid: ProcessId, leaf: &str) -> PathBuf {
    Path::new("/proc").join(pid.0.to_string()).join(leaf)
}

fn canonical(path: &Path) -> PathBuf {
    fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

fn io_at(path: &Path) -> impl FnOnce(io::Error) -> SupervisorError + '_ {
    move |source| SupervisorError::Io {
        path: path.to_path_buf(),
        source,
    }
}

#[cfg(test)]
mod tests;
