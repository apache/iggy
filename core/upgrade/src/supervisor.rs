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

use crate::ids::{BootIdentity, Digest, DiskIncarnation, NodeSlot};
use crate::release::{IdentityError, ReleaseIdentity};
use crate::selection::{self, SelectionError};
use async_trait::async_trait;
use rustix::event::{PollFd, PollFlags, Timespec, poll};
#[cfg(target_os = "linux")]
use rustix::fs::{MemfdFlags, SealFlags, fcntl_add_seals, memfd_create};
#[cfg(target_os = "linux")]
use rustix::process::{Pid, PidfdFlags, pidfd_open, pidfd_send_signal};
use rustix::process::{Signal, getegid, geteuid, getgroups};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use std::os::fd::OwnedFd;
#[cfg(target_os = "linux")]
use std::os::unix::fs::FileExt;
use std::os::unix::fs::MetadataExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

/// The kernel's identity of the current machine boot.
pub const KERNEL_BOOT_ID_PATH: &str = "/proc/sys/kernel/random/boot_id";
/// The flag that makes `iggy-server` print its build identity and exit.
pub const BUILD_IDENTITY_FLAG: &str = "--build-identity";
/// The index of `starttime` among the `/proc/<pid>/stat` fields after the command name.
const STAT_START_INDEX: usize = 19;
pub(crate) const BOOT_LOG_BOUNDARY: &str = "[iggy-upgrade] starting server";
const DEFAULT_IDENTITY_TIMEOUT: Duration = Duration::from_secs(10);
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

impl SlotLaunch {
    pub(crate) fn configuration_file(&self) -> Result<Option<PathBuf>, SupervisorError> {
        if let Some(path) = &self.configuration {
            return Ok(Some(path.clone()));
        }
        self.discover("core/server/config.toml")
    }

    pub(crate) fn file_environment(&self) -> Result<BTreeMap<String, String>, SupervisorError> {
        let path = if let Some(file) = self.environment.get("IGGY_ENV_PATH") {
            self.working_directory.join(file)
        } else if let Some(path) = self.discover(".env")? {
            path
        } else {
            return Ok(BTreeMap::new());
        };
        let contents = fs::read(&path).map_err(io_at(&path))?;
        // dotenvy expands substitutions using the controller's environment.
        if contents.contains(&b'$') {
            return Err(io_at(&path)(io::Error::new(
                io::ErrorKind::InvalidData,
                "resolve environment substitutions before upgrading",
            )));
        }
        let mut values = BTreeMap::new();
        for entry in dotenvy::from_read_iter(contents.as_slice()) {
            let (name, value) = entry.map_err(|_| {
                io_at(&path)(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid environment file",
                ))
            })?;
            if !self.environment.contains_key(&name) {
                if name == "IGGY_CONFIG_PATH" {
                    return Err(io_at(&path)(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "declare the configuration path in the deployment",
                    )));
                }
                let _first = values.entry(name).or_insert(value);
            }
        }
        Ok(values)
    }

    fn discover(&self, name: &str) -> Result<Option<PathBuf>, SupervisorError> {
        let directory =
            fs::canonicalize(&self.working_directory).map_err(io_at(&self.working_directory))?;
        Ok(directory
            .ancestors()
            .map(|dir| dir.join(name))
            .find(|path| path.is_file()))
    }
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
    /// A process with different launch settings occupies the volume.
    ForeignOccupant,
    /// The process survived both graceful and forced stops.
    StopFailed,
    /// Another process still uses the slot's data directory.
    VolumeHeld,
    /// The executable bytes or identity differ from the plan.
    ExecutableChanged,
    /// The launch configuration differs from the accepted plan.
    ConfigurationChanged,
    /// The stopped or running slot lost its assigned disk.
    WrongDisk,
    /// The executable did not start.
    StartFailed,
    /// The supervisor cannot observe or act on the machine.
    Unavailable,
}

/// Why a build identity probe failed.
#[derive(Debug, thiserror::Error)]
pub enum BuildIdentityError {
    /// The process did not finish in time.
    #[error("timed out reporting build identity")]
    Timeout,
    /// The process exited unsuccessfully.
    #[error("exit status {0}")]
    Exit(ExitStatus),
    /// The process printed no identity.
    #[error("no JSON line")]
    Missing,
    /// The output exceeded the limit for an identity report.
    #[error("build identity output exceeds 1 MiB")]
    TooLarge,
    /// The executable reported an invalid identity.
    #[error(transparent)]
    Invalid(#[from] IdentityError),
    /// The release formats changed after selection.
    #[error("the reported identity differs from the selected build")]
    Changed,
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
    /// A destructive launch flag would erase the slot.
    #[error("the launch for {0} must not use --fresh or -f")]
    FreshStart(NodeSlot),
    /// Voter retirement requires a one-off recovery command.
    #[error("the launch for {0} must not use --lost-voter")]
    LostVoter(NodeSlot),
    /// The selected disk could not be verified.
    #[error(transparent)]
    DiskIdentity(#[from] SelectionError),
    /// The local disk does not match the recorded slot and incarnation.
    #[error("the local storage identity differs from the planned disk of {0}")]
    WrongDisk(NodeSlot),
    /// The launch inputs changed after the plan was accepted.
    #[error("the launch configuration for {0} differs from the accepted plan")]
    ConfigurationChanged(NodeSlot),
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
        #[source]
        detail: BuildIdentityError,
    },
    /// A volume holder differs from the slot's launch configuration.
    #[error("process {pid} ({command}) uses the volume of {slot} with different launch settings")]
    ForeignOccupant {
        /// The slot.
        slot: NodeSlot,
        /// The holder's process ID.
        pid: u32,
        /// The command name from the kernel.
        command: String,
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
    /// Waiting for an observed process failed.
    #[error("cannot wait for process {pid}: {source}")]
    Wait {
        /// The process ID.
        pid: u32,
        /// The cause.
        #[source]
        source: io::Error,
    },
    /// The launch inputs could not be encoded.
    #[error("cannot encode launch inputs: {0}")]
    Encode(#[source] serde_json::Error),
    /// A process identifier is outside the kernel range.
    #[error("invalid process id {0}")]
    InvalidPid(u32),
    /// The requested wait exceeds the kernel time range.
    #[error("invalid process wait {0:?}")]
    InvalidTimeout(Duration),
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
    /// A known failure, including a process that survived both stop signals.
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
    /// Hold the dispatch lock while rechecking a window and signalling its boot.
    ///
    /// # Errors
    /// Returns an error if another local owner holds authority to signal the slot.
    fn lock_dispatch(&self, _slot: NodeSlot) -> Result<Option<File>, ExecutorError> {
        Ok(None)
    }

    /// Prove `recorded` again. A lifetime that cannot be proven reads as exited.
    async fn probe(&mut self, recorded: &ProcessIdentity) -> Result<ProcessState, ExecutorError>;
    /// Stop exactly `recorded`, gracefully first, and wait until it exited.
    async fn stop(&mut self, recorded: &ProcessIdentity) -> Result<StopReport, ExecutorError>;
    /// Return None only after sending the graceful signal and observing the full grace period.
    async fn begin_stop(
        &mut self,
        process: &ProcessIdentity,
    ) -> Result<Option<StopReport>, ExecutorError> {
        self.stop(process).await.map(Some)
    }

    /// Force the previously signalled process to exit while the stop decision remains valid.
    async fn escalate(&mut self, _process: &ProcessIdentity) -> Result<StopReport, ExecutorError> {
        Err(ExecutorError::Uncertain(
            "this executor cannot escalate a stop".into(),
        ))
    }
    /// Every process that uses the data directory of `slot`, identified.
    async fn occupants(&mut self, slot: NodeSlot) -> Result<Vec<ProcessIdentity>, ExecutorError>;
    /// Compare the local storage identity with the assigned slot and disk.
    async fn verify_disk(&self, slot: NodeSlot, disk: DiskIncarnation)
    -> Result<(), ExecutorError>;
    /// Check the selected executable and launch inputs before stopping a slot.
    async fn verify_launch(
        &self,
        slot: NodeSlot,
        selected: &SelectedExecutable,
        configuration: Digest,
    ) -> Result<(), ExecutorError>;
    /// Start `slot` on its own disk with `selected`, after proving its bytes
    /// and its reported identity are still the ones the plan selected.
    async fn start(
        &mut self,
        slot: NodeSlot,
        selected: &SelectedExecutable,
        configuration: Digest,
        disk: DiskIncarnation,
    ) -> Result<ProcessIdentity, ExecutorError>;
    /// Check that the volume lease will be available when this process stops.
    async fn check_lease(&self, _process: &ProcessIdentity) -> Result<(), ExecutorError> {
        Ok(())
    }
    /// Verify the started process holds the inherited lease over its assigned disk.
    async fn verify_started(
        &self,
        process: &ProcessIdentity,
        disk: DiskIncarnation,
    ) -> Result<(), ExecutorError>;
    /// The running image's identity, or `None` if it cannot report one.
    async fn release_of(
        &mut self,
        process: &ProcessIdentity,
    ) -> Result<Option<ReleaseIdentity>, ExecutorError>;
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

struct PlannedLaunch<'plan> {
    identity: &'plan ReleaseIdentity,
    timeout: Duration,
    configuration: Digest,
    disk: DiskIncarnation,
}

impl Supervisor {
    /// A supervisor of `launches`.
    ///
    /// # Errors
    /// Returns [`SupervisorError::NotAbsolute`] for a relative path,
    /// [`SupervisorError::OverlappingVolumes`] when two data directories
    /// nest, or the failure to read the machine boot.
    pub fn new(launches: impl IntoIterator<Item = SlotLaunch>) -> Result<Self, SupervisorError> {
        Self::with_pending_swaps(launches, &BTreeSet::new())
    }

    pub(crate) fn with_pending_swaps(
        launches: impl IntoIterator<Item = SlotLaunch>,
        pending: &BTreeSet<NodeSlot>,
    ) -> Result<Self, SupervisorError> {
        let mut by_slot = BTreeMap::new();
        for launch in launches {
            if launch
                .arguments
                .iter()
                .any(|arg| matches!(arg.as_str(), "-f" | "--fresh"))
            {
                return Err(SupervisorError::FreshStart(launch.slot));
            }
            if launch
                .arguments
                .iter()
                .any(|arg| arg == "--lost-voter" || arg.starts_with("--lost-voter="))
            {
                return Err(SupervisorError::LostVoter(launch.slot));
            }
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
            let path = &launch.data_directory;
            let data_directory = match fs::canonicalize(path) {
                Ok(resolved) => resolved,
                Err(error)
                    if error.kind() == io::ErrorKind::NotFound
                        && pending.contains(&launch.slot)
                        && !path.is_symlink() =>
                {
                    let Some((parent, name)) = path.parent().zip(path.file_name()) else {
                        return Err(io_at(path)(error));
                    };
                    fs::canonicalize(parent).map_err(io_at(parent))?.join(name)
                }
                Err(error) => return Err(io_at(path)(error)),
            };
            let launch = SlotLaunch {
                data_directory,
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
    /// arguments, non-secret environment settings and working directory.
    ///
    /// # Errors
    /// Returns the failure to read the configuration file.
    pub fn configuration_digest(&self, slot: NodeSlot) -> Result<Digest, SupervisorError> {
        Self::launch_digest(self.launch(slot)?)
    }

    fn launch_digest(launch: &SlotLaunch) -> Result<Digest, SupervisorError> {
        let file = launch
            .configuration_file()?
            .as_deref()
            .map(digest_file)
            .transpose()?;
        let from_file = launch.file_environment()?;
        let environment = launch
            .environment
            .iter()
            .chain(&from_file)
            .filter(|(key, _)| {
                !key.ends_with("_KEY")
                    && !key.ends_with("_KEYS")
                    && !["PASSWORD", "SECRET", "TOKEN", "PRIVATE_KEY"]
                        .iter()
                        .any(|needle| key.contains(needle))
            })
            .map(|(key, value)| (key.as_str(), value.as_str()))
            .collect();
        let inputs = LaunchDigestInputs {
            credentials: ServiceCredentials::planned(launch)?,
            configuration: file,
            arguments: &launch.arguments,
            environment,
            working_directory: &launch.working_directory,
        };
        serde_json::to_vec(&inputs)
            .map(|bytes| Digest::of(&bytes))
            .map_err(SupervisorError::Encode)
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
        self.ensure_stopped(slot)?;
        let held = self.start_process(slot, executable, expected, None)?;
        Ok(self.remember(held))
    }

    fn ensure_stopped(&mut self, slot: NodeSlot) -> Result<(), SupervisorError> {
        if let Some(held) = self.held.get_mut(&slot)
            && !exited(held)?
        {
            return Err(SupervisorError::AlreadyRunning {
                slot,
                pid: held.identity.pid.0,
            });
        }
        let _: Option<Held> = self.held.remove(&slot);
        Ok(())
    }

    fn remember(&mut self, held: Held) -> ProcessIdentity {
        let identity = held.identity;
        let _: Option<Held> = self.held.insert(identity.slot, held);
        tracing::info!(
            slot = identity.slot.0,
            pid = identity.pid.0,
            boot = %identity.boot.0,
            "The supervisor started {} as process {} with executable {}.",
            identity.slot,
            identity.pid.0,
            identity.executable
        );
        identity
    }

    fn start_process(
        &self,
        slot: NodeSlot,
        executable: &Path,
        expected: Digest,
        verify: Option<PlannedLaunch<'_>>,
    ) -> Result<Held, SupervisorError> {
        let holders = self.volume_holders(slot)?;
        if !holders.is_empty() {
            return Err(SupervisorError::VolumeHeld {
                slot,
                pids: holders.iter().map(|pid| pid.0).collect(),
            });
        }
        let launch = self.launch(slot)?;
        let lease = lock_volume(launch, slot)?;
        if let Some(plan) = &verify {
            let reported = Self::report_identity(executable, Some(expected), plan.timeout)?;
            if &reported.release != plan.identity {
                return Err(SupervisorError::BuildIdentity {
                    path: executable.to_owned(),
                    detail: BuildIdentityError::Changed,
                });
            }
        } else {
            check_digest(executable, expected)?;
        }
        let configuration = self.configuration_digest(slot)?;
        if let Some(plan) = verify {
            if configuration != plan.configuration {
                return Err(SupervisorError::ConfigurationChanged(slot));
            }
            check_disk(launch, plan.disk)?;
        }
        let owner = fs::metadata(&launch.data_directory).map_err(io_at(&launch.data_directory))?;
        let mut log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&launch.log_file)
            .map_err(io_at(&launch.log_file))?;
        let log_copy = log.try_clone().map_err(io_at(&launch.log_file))?;
        // Persist the boundary before spawn so a resumed controller can adopt the child and read only this boot.
        writeln!(log, "\n{BOOT_LOG_BOUNDARY}")
            .and_then(|()| log.sync_data())
            .map_err(io_at(&launch.log_file))?;
        let image = ExecutableImage::load(executable, Some(expected))?;
        let mut command = Command::new(&image.path);
        let _: &mut Command = command
            .args(&launch.arguments)
            .env_clear()
            .envs(&launch.environment)
            .current_dir(&launch.working_directory)
            .stdin(Stdio::from(lease))
            .stdout(log)
            .stderr(log_copy)
            .process_group(0);
        if !launch.environment.contains_key("IGGY_PATH") {
            let _command = command.env("IGGY_PATH", &launch.data_directory);
        }
        if owner.uid() != geteuid().as_raw() || owner.gid() != getegid().as_raw() {
            let _: &mut Command = command.uid(owner.uid()).gid(owner.gid());
        }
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
            Ok(held) => Ok(Held {
                child: Some(child),
                ..held
            }),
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
        let pidfd = match pidfd_of(recorded.pid) {
            Ok(pidfd) => pidfd,
            Err(SupervisorError::Io { source, .. })
                if source.raw_os_error() == Some(rustix::io::Errno::SRCH.raw_os_error()) =>
            {
                return Ok(ProcessState::Exited);
            }
            Err(error) => return Err(error),
        };
        match stat_of(recorded.pid)? {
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
    ///
    /// This blocks the calling thread for up to two grace periods. Use `LocalExecutor` in asynchronous code.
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

    pub(crate) async fn stop_async(
        &mut self,
        recorded: &ProcessIdentity,
        grace: Duration,
        poll_interval: Duration,
    ) -> Result<StopReport, ExecutorError> {
        if let Some(report) = self.graceful_stop(recorded, grace, poll_interval).await? {
            return Ok(report);
        }
        self.force_stop(recorded, grace, poll_interval).await
    }

    async fn graceful_stop(
        &mut self,
        recorded: &ProcessIdentity,
        grace: Duration,
        poll_interval: Duration,
    ) -> Result<Option<StopReport>, ExecutorError> {
        if self.signal_stop(recorded)? == ProcessState::Exited {
            return Err(ExecutorError::Uncertain(format!(
                "{} exited before graceful shutdown was acknowledged",
                recorded.slot
            )));
        }
        Ok(self
            .wait_stopped(recorded, grace, poll_interval)
            .await?
            .then_some(StopReport { forced: false }))
    }

    async fn force_stop(
        &mut self,
        recorded: &ProcessIdentity,
        grace: Duration,
        poll_interval: Duration,
    ) -> Result<StopReport, ExecutorError> {
        if self.kill(recorded)? == ProcessState::Exited {
            return Err(ExecutorError::Uncertain(format!(
                "{} exited before escalation",
                recorded.slot
            )));
        }
        if self.wait_stopped(recorded, grace, poll_interval).await? {
            return Ok(StopReport { forced: true });
        }
        Err(SupervisorError::StopFailed {
            slot: recorded.slot,
            pid: recorded.pid.0,
        }
        .into())
    }

    async fn wait_stopped(
        &mut self,
        recorded: &ProcessIdentity,
        grace: Duration,
        poll_interval: Duration,
    ) -> Result<bool, ExecutorError> {
        let deadline = Instant::now() + grace;
        loop {
            if self.wait_exit(recorded, Duration::ZERO)? {
                return Ok(true);
            }
            if Instant::now() >= deadline {
                return Ok(false);
            }
            if let Some(held) = self.held.get(&recorded.slot) {
                let handle = held
                    .pidfd
                    .try_clone()
                    .map_err(|error| ExecutorError::Uncertain(error.to_string()))?;
                let pid = recorded.pid;
                let remaining = deadline.saturating_duration_since(Instant::now());
                let _ready =
                    tokio::task::spawn_blocking(move || wait_readable(&handle, remaining, pid))
                        .await
                        .map_err(|error| ExecutorError::Uncertain(error.to_string()))??;
            } else {
                tokio::time::sleep(poll_interval).await;
            }
        }
    }

    /// Every process that uses the data directory of `slot`, identified.
    ///
    /// # Errors
    /// Returns the failure to read the process tables.
    pub fn occupants(&self, slot: NodeSlot) -> Result<Vec<ProcessIdentity>, SupervisorError> {
        let launch = self.launch(slot)?;
        let mut rescans = 0;
        'scan: loop {
            let mut identities = Vec::new();
            for pid in self.volume_holders(slot)? {
                let mismatch = || SupervisorError::IdentityMismatch { slot, pid: pid.0 };
                let before = stat_of(pid)?.filter(|stat| !stat.zombie);
                let result = (|| {
                    let Some(configuration) = observed_configuration(launch, pid)? else {
                        let path = proc_path(pid, "comm");
                        let command = fs::read(&path).map_err(io_at(&path))?;
                        return Err(SupervisorError::ForeignOccupant {
                            slot,
                            pid: pid.0,
                            command: String::from_utf8_lossy(&command).trim_end().to_owned(),
                        });
                    };
                    self.identify(slot, pid, configuration)?
                        .ok_or_else(mismatch)
                })();
                let after = stat_of(pid)?.filter(|stat| !stat.zombie);
                match (before, after) {
                    (Some(first), Some(last)) if first.start == last.start => {
                        let identity = result?;
                        if identity.start != first.start {
                            return Err(mismatch());
                        }
                        identities.push(identity);
                    }
                    (_, None) if rescans < 2 => {
                        rescans += 1;
                        continue 'scan;
                    }
                    _ => return Err(mismatch()),
                }
            }
            return Ok(identities);
        }
    }

    /// The processes whose working directory, executable or open files lie
    /// in the data directory of `slot`. Processes of other users are not visible.
    ///
    /// # Errors
    /// Returns the failure to list the process table.
    pub fn volume_holders(&self, slot: NodeSlot) -> Result<Vec<ProcessId>, SupervisorError> {
        let launch = self.launch(slot)?;
        Self::holders(
            std::slice::from_ref(&launch.data_directory),
            &launch.executable,
            false,
        )
    }

    pub(crate) fn path_holders(
        volumes: &[PathBuf],
        executable: &Path,
    ) -> Result<Vec<ProcessId>, SupervisorError> {
        Self::holders(volumes, executable, true)
    }

    fn holders(
        volumes: &[PathBuf],
        executable: &Path,
        mappings: bool,
    ) -> Result<Vec<ProcessId>, SupervisorError> {
        let own = std::process::id();
        let proc_root = Path::new("/proc");
        let mut holders = Vec::new();
        for entry in fs::read_dir(proc_root).map_err(io_at(proc_root))? {
            let entry = entry.map_err(io_at(proc_root))?;
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse::<u32>().ok())
                .filter(|pid| *pid != own)
            else {
                continue;
            };
            let base = entry.path();
            let mut retries = 0;
            let in_volume = loop {
                match holds_volume(&base, volumes, mappings) {
                    Ok(held) => break held,
                    Err(error)
                        if process_missing(&error)
                            && stat_of(ProcessId(pid))?.is_none_or(|stat| stat.zombie) =>
                    {
                        break false;
                    }
                    Err(error) if process_missing(&error) && retries < 3 => {
                        retries += 1;
                        std::thread::yield_now();
                    }
                    Err(error) if error.kind() == io::ErrorKind::PermissionDenied => {
                        if inaccessible_server(ProcessId(pid), executable)? {
                            return Err(io_at(&base)(error));
                        }
                        break false;
                    }
                    Err(error) => return Err(io_at(&base)(error)),
                }
            };
            if in_volume && stat_of(ProcessId(pid))?.is_some_and(|stat| !stat.zombie) {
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
        Self::report_identity(executable, None, DEFAULT_IDENTITY_TIMEOUT)
    }

    /// Inspect a candidate off the asynchronous worker, with a bounded wait for the identity response.
    ///
    /// # Errors
    /// Returns the launch, timeout or identity error from the probe.
    pub async fn inspect_executable(
        path: &Path,
        timeout: Duration,
    ) -> Result<ExecutableIdentity, SupervisorError> {
        checked_executable(path, None, timeout).await
    }

    fn report_identity(
        executable: &Path,
        expected: Option<Digest>,
        timeout: Duration,
    ) -> Result<ExecutableIdentity, SupervisorError> {
        if !executable.is_absolute() {
            return Err(SupervisorError::NotAbsolute(executable.to_path_buf()));
        }
        let image = ExecutableImage::load(executable, expected)?;
        let digest = image.digest;
        let refuse = |detail| SupervisorError::BuildIdentity {
            path: executable.to_path_buf(),
            detail,
        };
        let (status, bytes) = Self::probe_image(&image, executable, BUILD_IDENTITY_FLAG, timeout)?;
        if !status.success() {
            return Err(refuse(BuildIdentityError::Exit(status)));
        }
        let text = String::from_utf8_lossy(&bytes);
        let line = text
            .lines()
            .map(str::trim)
            .find(|line| line.starts_with('{'))
            .ok_or_else(|| refuse(BuildIdentityError::Missing))?;
        let release = line
            .parse::<ReleaseIdentity>()
            .map_err(|error| refuse(BuildIdentityError::Invalid(error)))?;
        check_digest(executable, digest)?;
        Ok(ExecutableIdentity {
            path: executable.to_path_buf(),
            digest,
            release,
        })
    }

    fn probe_image(
        image: &ExecutableImage,
        executable: &Path,
        argument: &str,
        timeout: Duration,
    ) -> Result<(ExitStatus, Vec<u8>), SupervisorError> {
        let mut child = Command::new(&image.path)
            .arg(argument)
            .env_clear()
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|source| SupervisorError::Spawn {
                path: executable.to_owned(),
                source,
            })?;
        match identity_output(&mut child, executable, timeout) {
            Ok(output) => Ok(output),
            Err(error) => {
                let _killed = child.kill();
                let _waited = child.wait();
                Err(error)
            }
        }
    }

    /// Check a catalog declaration against a sealed image of the executable.
    ///
    /// # Errors
    /// Refuses a conflicting report or a historical binary without a matching version and preflight interface.
    pub fn check_declared(
        executable: &Path,
        expected: Digest,
        identity: &ReleaseIdentity,
    ) -> Result<(), SupervisorError> {
        let mismatch = || SupervisorError::BuildIdentity {
            path: executable.to_owned(),
            detail: BuildIdentityError::Changed,
        };
        match Self::report_identity(executable, Some(expected), DEFAULT_IDENTITY_TIMEOUT) {
            Ok(report) if report.release == *identity => return Ok(()),
            Ok(_) => return Err(mismatch()),
            Err(SupervisorError::BuildIdentity {
                detail: BuildIdentityError::Exit(status),
                ..
            }) if identity.key.wire.0 < 18 && status.code() == Some(2) => {}
            Err(error) => return Err(error),
        }
        let image = ExecutableImage::load(executable, Some(expected))?;
        let (status, output) =
            Self::probe_image(&image, executable, "--help", DEFAULT_IDENTITY_TIMEOUT)?;
        let help = String::from_utf8_lossy(&output);
        if !status.success()
            || help.contains(BUILD_IDENTITY_FLAG)
            || !help.contains("--storage-preflight")
            || !help.contains("--replica-id")
        {
            return Err(mismatch());
        }
        let (version_status, version_output) =
            Self::probe_image(&image, executable, "--version", DEFAULT_IDENTITY_TIMEOUT)?;
        let version = String::from_utf8_lossy(&version_output);
        if !version_status.success()
            || version.split_whitespace().last() != Some(identity.key.server.to_string().as_str())
        {
            return Err(mismatch());
        }
        check_digest(executable, expected)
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
        self.identify(slot, pid, configuration)?
            .ok_or_else(|| SupervisorError::Parse(proc_path(pid, "stat")))
    }

    /// The identity of `pid` now, `None` when it already exited.
    fn identify(
        &self,
        slot: NodeSlot,
        pid: ProcessId,
        configuration: Digest,
    ) -> Result<Option<ProcessIdentity>, SupervisorError> {
        let Some(stat) = stat_of(pid)?.filter(|stat| !stat.zombie) else {
            return Ok(None);
        };
        let executable = digest_file(&proc_path(pid, "exe"))?;
        ServiceCredentials::planned(self.launch(slot)?)?.verify(pid, slot)?;
        if stat_of(pid)?.is_none_or(|again| again.start != stat.start || again.zombie) {
            return Ok(None);
        }
        Ok(Some(ProcessIdentity {
            slot,
            pid,
            start: stat.start,
            kernel_boot: self.kernel_boot,
            boot: boot_identity(self.kernel_boot, pid, stat.start),
            executable,
            configuration,
        }))
    }
}

/// The supervisor behind the controller's executor interface.
#[derive(Debug)]
pub struct LocalExecutor {
    supervisor: Supervisor,
    grace: Duration,
    poll_interval: Duration,
    call_timeout: Duration,
}

impl LocalExecutor {
    /// An executor over `supervisor` that waits `grace` for a graceful exit.
    #[must_use]
    pub const fn new(supervisor: Supervisor, grace: Duration, poll_interval: Duration) -> Self {
        Self {
            supervisor,
            grace,
            poll_interval,
            call_timeout: DEFAULT_IDENTITY_TIMEOUT,
        }
    }

    /// Set the maximum time for an identity probe.
    #[must_use]
    pub const fn with_call_timeout(mut self, timeout: Duration) -> Self {
        self.call_timeout = timeout;
        self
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
    fn lock_dispatch(&self, slot: NodeSlot) -> Result<Option<File>, ExecutorError> {
        let directory = &self.supervisor.launch(slot)?.data_directory;
        let file = File::open(directory).map_err(io_at(directory))?;
        file.try_lock().map_err(|error| {
            ExecutorError::Uncertain(format!(
                "{slot} cannot establish exclusive stop authority ({error})"
            ))
        })?;
        Ok(Some(file))
    }

    async fn probe(&mut self, recorded: &ProcessIdentity) -> Result<ProcessState, ExecutorError> {
        Ok(self.supervisor.probe(recorded)?)
    }

    async fn stop(&mut self, recorded: &ProcessIdentity) -> Result<StopReport, ExecutorError> {
        self.supervisor
            .stop_async(recorded, self.grace, self.poll_interval)
            .await
    }

    async fn begin_stop(
        &mut self,
        process: &ProcessIdentity,
    ) -> Result<Option<StopReport>, ExecutorError> {
        self.supervisor
            .graceful_stop(process, self.grace, self.poll_interval)
            .await
    }

    async fn escalate(&mut self, process: &ProcessIdentity) -> Result<StopReport, ExecutorError> {
        self.supervisor
            .force_stop(process, self.grace, self.poll_interval)
            .await
    }

    async fn occupants(&mut self, slot: NodeSlot) -> Result<Vec<ProcessIdentity>, ExecutorError> {
        let launch = self.supervisor.launch(slot)?.clone();
        tokio::task::spawn_blocking(move || Supervisor::new([launch])?.occupants(slot))
            .await
            .map_err(|error| ExecutorError::Uncertain(error.to_string()))?
            .map_err(ExecutorError::from)
    }

    async fn verify_disk(
        &self,
        slot: NodeSlot,
        disk: DiskIncarnation,
    ) -> Result<(), ExecutorError> {
        let launch = self.supervisor.launch(slot)?.clone();
        tokio::task::spawn_blocking(move || check_disk(&launch, disk))
            .await
            .map_err(|error| ExecutorError::Uncertain(error.to_string()))?
            .map_err(ExecutorError::from)
    }

    async fn verify_launch(
        &self,
        slot: NodeSlot,
        selected: &SelectedExecutable,
        configuration: Digest,
    ) -> Result<(), ExecutorError> {
        let launch = self.supervisor.launch(slot)?.clone();
        let executable = selected.path.clone();
        let expected = selected.digest;
        tokio::task::spawn_blocking(move || {
            check_digest(&executable, expected)?;
            if Supervisor::launch_digest(&launch)? != configuration {
                return Err(SupervisorError::ConfigurationChanged(slot));
            }
            Ok(())
        })
        .await
        .map_err(|error| ExecutorError::Uncertain(error.to_string()))?
        .map_err(ExecutorError::from)
    }

    async fn start(
        &mut self,
        slot: NodeSlot,
        selected: &SelectedExecutable,
        configuration: Digest,
        disk: DiskIncarnation,
    ) -> Result<ProcessIdentity, ExecutorError> {
        self.supervisor.ensure_stopped(slot)?;
        let launch = self.supervisor.launch(slot)?.clone();
        let selected = selected.clone();
        let timeout = self.call_timeout;
        let held = tokio::task::spawn_blocking(move || {
            Supervisor::new([launch])?.start_process(
                slot,
                &selected.path,
                selected.digest,
                Some(PlannedLaunch {
                    identity: &selected.identity,
                    timeout,
                    configuration,
                    disk,
                }),
            )
        })
        .await
        .map_err(|error| ExecutorError::Uncertain(error.to_string()))??;
        Ok(self.supervisor.remember(held))
    }

    async fn check_lease(&self, process: &ProcessIdentity) -> Result<(), ExecutorError> {
        let launch = self.supervisor.launch(process.slot)?.clone();
        let process = *process;
        tokio::task::spawn_blocking(move || probe_lease(&launch, &process))
            .await
            .map_err(|error| ExecutorError::Uncertain(error.to_string()))?
            .map_err(ExecutorError::from)
    }

    async fn verify_started(
        &self,
        process: &ProcessIdentity,
        disk: DiskIncarnation,
    ) -> Result<(), ExecutorError> {
        let launch = self.supervisor.launch(process.slot)?.clone();
        let process = *process;
        tokio::task::spawn_blocking(move || {
            verify_inherited_lease(&launch, &process)?;
            check_disk(&launch, disk)
        })
        .await
        .map_err(|error| ExecutorError::Uncertain(error.to_string()))?
        .map_err(ExecutorError::from)
    }

    async fn release_of(
        &mut self,
        process: &ProcessIdentity,
    ) -> Result<Option<ReleaseIdentity>, ExecutorError> {
        if self.supervisor.probe(process)? == ProcessState::Exited {
            return Err(SupervisorError::IdentityMismatch {
                slot: process.slot,
                pid: process.pid.0,
            }
            .into());
        }
        let reported = match checked_executable(
            &proc_path(process.pid, "exe"),
            Some(process.executable),
            self.call_timeout,
        )
        .await
        {
            Ok(reported) => reported,
            Err(SupervisorError::BuildIdentity { .. }) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        Ok(Some(reported.release))
    }
}

async fn checked_executable(
    path: &Path,
    expected: Option<Digest>,
    timeout: Duration,
) -> Result<ExecutableIdentity, SupervisorError> {
    let executable = path.to_owned();
    tokio::task::spawn_blocking(move || Supervisor::report_identity(&executable, expected, timeout))
        .await
        .map_err(|error| io_at(path)(io::Error::other(error)))?
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub(crate) struct ServiceCredentials {
    pub(crate) uid: u32,
    pub(crate) gid: u32,
    groups: BTreeSet<u32>,
}

impl ServiceCredentials {
    pub(crate) fn planned(launch: &SlotLaunch) -> Result<Self, SupervisorError> {
        let directory = &launch.data_directory;
        let owner = fs::metadata(directory).map_err(io_at(directory))?;
        let (uid, gid) = (owner.uid(), owner.gid());
        let groups = if uid == geteuid().as_raw() && gid == getegid().as_raw() {
            getgroups()
                .map_err(|error| io_at(directory)(error.into()))?
                .into_iter()
                .map(rustix::process::Gid::as_raw)
                .collect()
        } else if geteuid().as_raw() == 0 {
            BTreeSet::new()
        } else {
            return Err(SupervisorError::ConfigurationChanged(launch.slot));
        };
        Ok(Self { uid, gid, groups })
    }

    fn verify(&self, pid: ProcessId, slot: NodeSlot) -> Result<(), SupervisorError> {
        let path = proc_path(pid, "status");
        let text = fs::read_to_string(&path).map_err(io_at(&path))?;
        let field = |name: &str| {
            text.lines()
                .find_map(|line| line.strip_prefix(name))
                .and_then(|values| {
                    values
                        .split_whitespace()
                        .map(|value| value.parse::<u32>().ok())
                        .collect::<Option<Vec<_>>>()
                })
                .ok_or_else(|| SupervisorError::Parse(path.clone()))
        };
        let groups = field("Groups:")?.into_iter().collect::<BTreeSet<_>>();
        if field("Uid:")? != [self.uid; 4]
            || field("Gid:")? != [self.gid; 4]
            || groups != self.groups
        {
            return Err(SupervisorError::IdentityMismatch { slot, pid: pid.0 });
        }
        Ok(())
    }
}

pub(crate) struct ExecutableImage {
    _file: File,
    pub(crate) path: PathBuf,
    digest: Digest,
}

impl ExecutableImage {
    #[cfg(target_os = "linux")]
    pub(crate) fn load(path: &Path, expected: Option<Digest>) -> Result<Self, SupervisorError> {
        let mut source = File::open(path).map_err(io_at(path))?;
        let metadata = source.metadata().map_err(io_at(path))?;
        if !metadata.is_file() || metadata.mode() & 0o111 == 0 {
            return Err(io_at(path)(io::ErrorKind::PermissionDenied.into()));
        }
        let fd = memfd_create(
            "iggy-server",
            MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
        )
        .map_err(|error| io_at(path)(error.into()))?;
        let mut file = File::from(fd);
        let copied = io::copy(&mut source, &mut file).map_err(io_at(path))?;
        if copied != metadata.len() {
            return Err(io_at(path)(io::ErrorKind::InvalidData.into()));
        }
        fcntl_add_seals(
            &file,
            SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK | SealFlags::SEAL,
        )
        .map_err(|error| io_at(path)(error.into()))?;
        let mut prefix = [0; 2];
        let image = if file.read_at(&mut prefix, 0).map_err(io_at(path))? == 2 && prefix == *b"#!" {
            PathBuf::from(format!(
                "/proc/{}/fd/{}",
                std::process::id(),
                file.as_raw_fd()
            ))
        } else {
            PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()))
        };
        let digest = digest_file(&image)?;
        if let Some(expected) = expected
            && digest != expected
        {
            return Err(SupervisorError::ExecutableMismatch {
                path: path.to_owned(),
                expected,
                found: digest,
            });
        }
        Ok(Self {
            _file: file,
            path: image,
            digest,
        })
    }

    #[cfg(not(target_os = "linux"))]
    pub(crate) fn load(path: &Path, expected: Option<Digest>) -> Result<Self, SupervisorError> {
        let file = File::open(path).map_err(io_at(path))?;
        let digest = digest_file(path)?;
        if let Some(expected) = expected
            && digest != expected
        {
            return Err(SupervisorError::ExecutableMismatch {
                path: path.to_owned(),
                expected,
                found: digest,
            });
        }
        Ok(Self {
            _file: file,
            path: path.to_owned(),
            digest,
        })
    }
}

fn check_digest(executable: &Path, expected: Digest) -> Result<(), SupervisorError> {
    let found = digest_file(executable)?;
    if found != expected {
        return Err(SupervisorError::ExecutableMismatch {
            path: executable.to_owned(),
            expected,
            found,
        });
    }
    Ok(())
}

fn identity_output(
    child: &mut Child,
    executable: &Path,
    timeout: Duration,
) -> Result<(ExitStatus, Vec<u8>), SupervisorError> {
    const MAX_OUTPUT: usize = 1024 * 1024;
    const POLL_INTERVAL: Duration = Duration::from_millis(10);
    let refuse = |detail| SupervisorError::BuildIdentity {
        path: executable.to_owned(),
        detail,
    };
    let pid = child.id();
    let wait = |source| SupervisorError::Wait { pid, source };
    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| refuse(BuildIdentityError::Missing))?;
    let deadline = Instant::now()
        .checked_add(timeout)
        .ok_or(SupervisorError::InvalidTimeout(timeout))?;
    let mut bytes = Vec::new();
    let mut buffer = [0; 8192];
    let mut eof = false;
    loop {
        let now = Instant::now();
        if now >= deadline {
            return Err(refuse(BuildIdentityError::Timeout));
        }
        let status = child.try_wait().map_err(wait)?;
        let delay = POLL_INTERVAL.min(deadline.saturating_duration_since(now));
        if eof {
            if let Some(status) = status {
                return Ok((status, bytes));
            }
            std::thread::sleep(delay);
            continue;
        }
        // A descendant can outlive the probe with stdout open. Drain queued bytes without waiting for its EOF.
        let interval = if status.is_some() {
            Duration::ZERO
        } else {
            delay
        };
        let wait_time =
            Timespec::try_from(interval).map_err(|_| SupervisorError::InvalidTimeout(interval))?;
        let mut descriptors = [PollFd::new(&stdout, PollFlags::IN)];
        match poll(&mut descriptors, Some(&wait_time)) {
            Ok(0) => {
                if let Some(status) = status {
                    return Ok((status, bytes));
                }
            }
            Ok(_) => {
                let count = stdout.read(&mut buffer).map_err(wait)?;
                eof = count == 0;
                if bytes.len() + count > MAX_OUTPUT {
                    return Err(refuse(BuildIdentityError::TooLarge));
                }
                bytes.extend_from_slice(&buffer[..count]);
            }
            Err(rustix::io::Errno::INTR) => {}
            Err(error) => return Err(wait(error.into())),
        }
    }
}

fn inaccessible_server(pid: ProcessId, executable: &Path) -> Result<bool, SupervisorError> {
    let path = proc_path(pid, "comm");
    let command = match fs::read(&path) {
        Ok(command) => command,
        Err(error) if process_missing(&error) && stat_of(pid)?.is_none() => return Ok(false),
        Err(error) => return Err(io_at(&path)(error)),
    };
    Ok(server_name(&command, executable) && stat_of(pid)?.is_some_and(|stat| !stat.zombie))
}

fn server_name(command: &[u8], executable: &Path) -> bool {
    let name = command.strip_suffix(b"\n").unwrap_or(command);
    let executable = executable
        .file_name()
        .unwrap_or_default()
        .as_encoded_bytes();
    name == b"iggy-server" || (!name.is_empty() && name == &executable[..executable.len().min(15)])
}

fn process_missing(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::NotFound
        || error.raw_os_error() == Some(rustix::io::Errno::SRCH.raw_os_error())
}

fn holds_volume(base: &Path, volumes: &[PathBuf], mappings: bool) -> io::Result<bool> {
    let uses = |path: &Path| match fs::read_link(path) {
        Ok(target) => Ok(volumes.iter().any(|volume| target.starts_with(volume))),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    };
    if uses(&base.join("cwd"))? || uses(&base.join("exe"))? {
        return Ok(true);
    }
    for descriptor in fs::read_dir(base.join("fd"))? {
        if uses(&descriptor?.path())? {
            return Ok(true);
        }
    }
    if mappings {
        for entry in fs::read_dir(base.join("map_files"))? {
            if uses(&entry?.path())? {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn check_disk(launch: &SlotLaunch, disk: DiskIncarnation) -> Result<(), SupervisorError> {
    let identity = selection::read_root_identity(&launch.data_directory)?;
    if identity.node != launch.slot.0 || identity.disk != disk {
        return Err(SupervisorError::WrongDisk(launch.slot));
    }
    Ok(())
}

fn probe_lease(launch: &SlotLaunch, process: &ProcessIdentity) -> Result<(), SupervisorError> {
    match lock_volume(launch, launch.slot) {
        Ok(_) => Ok(()),
        Err(SupervisorError::VolumeHeld { .. }) => verify_inherited_lease(launch, process),
        Err(error) => Err(error),
    }
}

pub(crate) fn verify_inherited_lease(
    launch: &SlotLaunch,
    process: &ProcessIdentity,
) -> Result<(), SupervisorError> {
    let pidfd = pidfd_of(process.pid)?;
    let live = || -> Result<bool, SupervisorError> {
        Ok(
            stat_of(process.pid)?.is_some_and(|stat| !stat.zombie && stat.start == process.start)
                && !wait_readable(&pidfd, Duration::ZERO, process.pid)?,
        )
    };
    if process.kernel_boot != kernel_boot()?
        || !live()?
        || process.boot != boot_identity(process.kernel_boot, process.pid, process.start)
    {
        return Err(SupervisorError::IdentityMismatch {
            slot: launch.slot,
            pid: process.pid.0,
        });
    }
    let path = lease_path(launch);
    let held = fs::metadata(&path).map_err(io_at(&path))?;
    let stdin = proc_path(process.pid, "fd/0");
    let own = fs::metadata(&stdin).map_err(io_at(&stdin))?;
    let info = proc_path(process.pid, "fdinfo/0");
    let descriptor = fs::read_to_string(&info).map_err(io_at(&info))?;
    if (own.dev(), own.ino()) == (held.dev(), held.ino())
        && descriptor.lines().any(|line| {
            line.starts_with("lock:") && line.contains("FLOCK") && line.contains("WRITE")
        })
        && live()?
    {
        Ok(())
    } else {
        Err(SupervisorError::IdentityMismatch {
            slot: launch.slot,
            pid: process.pid.0,
        })
    }
}

fn lease_path(launch: &SlotLaunch) -> PathBuf {
    let mut name = launch.data_directory.as_os_str().to_os_string();
    name.push(".iggy-upgrade.lock");
    PathBuf::from(name)
}

fn lock_volume(launch: &SlotLaunch, slot: NodeSlot) -> Result<File, SupervisorError> {
    // Storage identity publication locks the directory itself during the first boot.
    // The inherited descriptor keeps this independent lock alive if the controller exits.
    let path = lease_path(launch);
    let lease = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .map_err(io_at(&path))?;
    lease.try_lock().map_err(|error| match error {
        std::fs::TryLockError::WouldBlock => SupervisorError::VolumeHeld {
            slot,
            pids: Vec::new(),
        },
        std::fs::TryLockError::Error(source) => SupervisorError::Io {
            path: path.clone(),
            source,
        },
    })?;

    Ok(lease)
}

fn observed_configuration(
    launch: &SlotLaunch,
    pid: ProcessId,
) -> Result<Option<Digest>, SupervisorError> {
    let read = |leaf| {
        let path = proc_path(pid, leaf);
        fs::read(&path).map_err(io_at(&path))
    };
    let cmdline = read("cmdline")?;
    let args = cmdline
        .strip_suffix(&[0])
        .unwrap_or(&cmdline)
        .split(|byte| *byte == 0)
        .skip(1);
    if !args.eq(launch.arguments.iter().map(String::as_bytes)) {
        return Ok(None);
    }
    let cwd = proc_path(pid, "cwd");
    if fs::read_link(&cwd).map_err(io_at(&cwd))?
        != fs::canonicalize(&launch.working_directory).map_err(io_at(&launch.working_directory))?
    {
        return Ok(None);
    }
    let environ = read("environ")?;
    let vars: Vec<_> = environ
        .split(|byte| *byte == 0)
        .filter(|entry| !entry.is_empty())
        .collect();
    if launch.configuration.as_deref() != launch.environment.get("IGGY_CONFIG_PATH").map(Path::new)
        || launch
            .configuration
            .as_deref()
            .is_some_and(Path::is_relative)
    {
        return Ok(None);
    }
    let declared = launch
        .environment
        .keys()
        .filter(|key| key.starts_with("IGGY_"))
        .count();
    let actual = vars
        .iter()
        .filter(|entry| entry.starts_with(b"IGGY_"))
        .count();
    let pinned = !launch.environment.contains_key("IGGY_PATH")
        && vars.contains(&format!("IGGY_PATH={}", launch.data_directory.display()).as_bytes());
    if actual != declared + usize::from(pinned)
        || !launch
            .environment
            .iter()
            .all(|(key, value)| vars.contains(&format!("{key}={value}").as_bytes()))
    {
        return Ok(None);
    }
    Supervisor::launch_digest(launch).map(Some)
}

impl From<SupervisorError> for ExecutorError {
    fn from(error: SupervisorError) -> Self {
        if let SupervisorError::Io { source, .. }
        | SupervisorError::Signal { source, .. }
        | SupervisorError::Wait { source, .. } = &error
            && (matches!(
                source.kind(),
                io::ErrorKind::Interrupted
                    | io::ErrorKind::TimedOut
                    | io::ErrorKind::WouldBlock
                    | io::ErrorKind::OutOfMemory
            ) || [
                rustix::io::Errno::MFILE,
                rustix::io::Errno::NFILE,
                rustix::io::Errno::NOMEM,
            ]
            .iter()
            .any(|errno| Some(errno.raw_os_error()) == source.raw_os_error()))
        {
            return Self::Uncertain(error.to_string());
        }
        let kind = match &error {
            SupervisorError::DiskIdentity(_) | SupervisorError::WrongDisk(_) => {
                ExecutorRefusal::WrongDisk
            }
            SupervisorError::StopFailed { .. } => ExecutorRefusal::StopFailed,
            SupervisorError::ForeignOccupant { .. } => ExecutorRefusal::ForeignOccupant,
            SupervisorError::IdentityMismatch { .. } => ExecutorRefusal::IdentityMismatch,
            SupervisorError::VolumeHeld { .. } | SupervisorError::AlreadyRunning { .. } => {
                ExecutorRefusal::VolumeHeld
            }
            SupervisorError::ExecutableMismatch { .. } | SupervisorError::BuildIdentity { .. } => {
                ExecutorRefusal::ExecutableChanged
            }
            SupervisorError::ConfigurationChanged(_) => ExecutorRefusal::ConfigurationChanged,
            SupervisorError::Spawn { .. } => ExecutorRefusal::StartFailed,
            SupervisorError::Io { .. }
            | SupervisorError::NotAbsolute(_)
            | SupervisorError::LostVoter(_)
            | SupervisorError::FreshStart(_)
            | SupervisorError::UnknownSlot(_)
            | SupervisorError::OverlappingVolumes { .. }
            | SupervisorError::Signal { .. }
            | SupervisorError::Wait { .. }
            | SupervisorError::Encode(_)
            | SupervisorError::InvalidPid(_)
            | SupervisorError::InvalidTimeout(_)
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
    credentials: ServiceCredentials,
    configuration: Option<Digest>,
    arguments: &'launch [String],
    environment: BTreeMap<&'launch str, &'launch str>,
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

fn stat_of(pid: ProcessId) -> Result<Option<Stat>, SupervisorError> {
    let path = proc_path(pid, "stat");
    let text = match fs::read(&path) {
        Ok(text) => text,
        Err(error) if process_missing(&error) => return Ok(None),
        Err(error) => return Err(io_at(&path)(error)),
    };
    parse_stat(&String::from_utf8_lossy(&text))
        .map(Some)
        .ok_or(SupervisorError::Parse(path))
}

fn parse_stat(text: &str) -> Option<Stat> {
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
    let raw = i32::try_from(pid.0).map_err(|_| SupervisorError::InvalidPid(pid.0))?;
    let pid_handle = Pid::from_raw(raw).ok_or(SupervisorError::InvalidPid(pid.0))?;
    pidfd_open(pid_handle, PidfdFlags::empty())
        .map_err(|error| io_at(&proc_path(pid, "stat"))(error.into()))
}

/// Whether the process behind `pidfd` exited within `timeout`.
fn wait_readable(
    pidfd: &OwnedFd,
    timeout: Duration,
    pid: ProcessId,
) -> Result<bool, SupervisorError> {
    let timespec =
        Timespec::try_from(timeout).map_err(|_| SupervisorError::InvalidTimeout(timeout))?;
    let mut descriptors = [PollFd::new(pidfd, PollFlags::IN)];
    match poll(&mut descriptors, Some(&timespec)) {
        Ok(ready) => Ok(ready > 0),
        Err(rustix::io::Errno::INTR) => Ok(false),
        Err(error) => Err(SupervisorError::Wait {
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
            .map_err(|source| SupervisorError::Wait {
                pid: held.identity.pid.0,
                source,
            });
    }
    wait_readable(&held.pidfd, Duration::ZERO, held.identity.pid)
}

fn proc_path(pid: ProcessId, leaf: &str) -> PathBuf {
    Path::new("/proc").join(pid.0.to_string()).join(leaf)
}

fn io_at(path: &Path) -> impl FnOnce(io::Error) -> SupervisorError + '_ {
    move |source| SupervisorError::Io {
        path: path.to_path_buf(),
        source,
    }
}

#[cfg(test)]
mod tests;
