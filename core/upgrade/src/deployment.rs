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

use crate::cluster_control::{ClusterEndpoint, Credentials};
use crate::ids::NodeSlot;
use crate::matrix::{ClientProtocol, DeploymentProfile, StepMode};
use crate::release::ActivationLevel;
use crate::rolling::RollingPolicy;
use crate::supervisor::SlotLaunch;
use iggy::prelude::{IggyClient, IggyClientBuilder, IggyError};
#[cfg(target_os = "linux")]
use rustix::fs::{AtFlags, CWD, StatxFlags, statx};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fmt;
use std::fs;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

/// Everything the executor of one deployment may touch, read from a TOML file.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Deployment {
    /// The directory of the control journal, outside every replaced volume.
    pub journal: PathBuf,
    /// Whether every service manager restart policy of the slots is disabled.
    pub restart_policies_disabled: bool,
    /// How the executor reaches the cluster.
    pub cluster: ClusterAccess,
    /// How long the controller waits for each condition.
    #[serde(default)]
    pub policy: PolicySettings,
    /// The slots, exactly the processes and volumes the executor may act on.
    pub slots: Vec<SlotSettings>,
}

/// How the executor reaches and describes the cluster.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterAccess {
    /// The user the executor signs in as.
    pub username: String,
    /// Where the password comes from. The password itself never appears in the file.
    pub password: CredentialSource,
    /// The longest wait for one call, in milliseconds.
    #[serde(default = "default_call_timeout_ms")]
    pub call_timeout_ms: u64,
    /// The HTTP path serving the partition recovery gauges on every node.
    #[serde(default = "default_metrics_path")]
    pub metrics_path: String,
    /// Whether replica links authenticate.
    #[serde(default)]
    pub replica_auth: bool,
    /// The release behavior level the deployment activated.
    pub activation_level: u32,
    /// The client protocol versions installed clients speak.
    #[serde(default)]
    pub installed_client_protocols: BTreeSet<ClientProtocol>,
}

/// Where a secret comes from.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "source", rename_all = "snake_case", deny_unknown_fields)]
pub enum CredentialSource {
    /// An environment variable of the executor.
    Environment {
        /// The variable name.
        variable: String,
    },
    /// The first line of a file only the executor reads.
    File {
        /// The absolute path.
        path: PathBuf,
    },
}

/// The waits of the controller and the executor, in milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct PolicySettings {
    /// The pause between two observations.
    pub poll_interval_ms: u64,
    /// How long a window may wait for the server to allow the stop.
    pub stop_budget_ms: u64,
    /// How long a restarted node may take to rejoin.
    pub rejoin_budget_ms: u64,
    /// How long an unanswered request is retried.
    pub request_budget_ms: u64,
    /// How long a process may take to exit after the graceful signal.
    pub stop_grace_ms: u64,
}

/// A verified server identity, independent of the address used to connect.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsSettings {
    /// The expected certificate identity.
    pub server_name: String,
    /// Optional PEM trust roots in place of the system defaults.
    #[serde(default)]
    pub ca_file: Option<String>,
}

/// One slot: its process, files and addresses.
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlotSettings {
    /// The node id of the slot.
    pub slot: u8,
    /// The absolute path of the executable the slot runs now.
    pub executable: PathBuf,
    /// The absolute path of the data directory.
    pub data_directory: PathBuf,
    /// The configuration file the environment names, if any.
    #[serde(default)]
    pub configuration: Option<PathBuf>,
    /// The arguments.
    #[serde(default)]
    pub arguments: Vec<String>,
    /// The whole environment of the process. Values never appear in output.
    #[serde(default)]
    pub environment: BTreeMap<String, String>,
    /// The working directory, the data directory when absent.
    #[serde(default)]
    pub working_directory: Option<PathBuf>,
    /// The file that receives the process output.
    pub log_file: PathBuf,
    /// The TCP client address, `host:port`.
    pub tcp: String,
    /// The HTTP base URL, `http://host:port`.
    pub http: String,
    /// Require TLS for all TCP connections to this slot.
    #[serde(default)]
    pub tcp_tls: Option<TlsSettings>,
    /// Trusted identity and roots for the HTTPS listener.
    #[serde(default)]
    pub http_tls: Option<TlsSettings>,
}

/// A setting that prevents the deployment from being supervised.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum InvalidSetting {
    /// No slot was configured.
    #[error("no slots configured")]
    NoSlots,
    /// The HTTP path cannot name a metrics endpoint.
    #[error("cluster.metrics_path must be an absolute HTTP path")]
    MetricsPath,
    /// The deployment refers to a file or directory relative to the launching shell.
    #[error("{0} must be an absolute path")]
    RelativePath(&'static str),
    /// A configured wait is outside the supported range.
    #[error("{name} must be in {minimum}..={maximum} ms, got {value} ms")]
    Duration {
        /// Setting name in the deployment file.
        name: &'static str,
        /// Configured number of milliseconds.
        value: u64,
        /// Shortest permitted wait in milliseconds.
        minimum: u64,
        /// Longest permitted wait in milliseconds.
        maximum: u64,
    },
    /// The certificate identity must be a hostname or IP address.
    #[error("invalid TLS identity for slot {0}")]
    Tls(u8),
    /// A slot needs a bare TCP address.
    #[error("tcp on slot {0} must be a host and nonzero port, such as localhost:8090")]
    Tcp(u8),
    /// The HTTP address must be an origin without a trailing slash.
    #[error(
        "http on slot {0} must be an HTTP or HTTPS base URL without credentials, path, trailing slash, query or fragment"
    )]
    Http(u8),
    /// Each endpoint may be used only once.
    #[error("{field} on slot {slot} repeats an endpoint, each host and port pair must be unique")]
    DuplicateEndpoint {
        /// Address field in the slot configuration.
        field: &'static str,
        /// Node id of the second slot.
        slot: u8,
    },
    /// The replica argument conflicts with the configured slot.
    #[error("--replica-id does not match slot {0}")]
    ReplicaId(u8),
    /// The environment and configured file must name one absolute path.
    #[error("IGGY_CONFIG_PATH and configuration must name the same absolute file on slot {0}")]
    Configuration(u8),
    /// The server and supervisor would use different volumes.
    #[error("IGGY_PATH differs from data_directory on slot {0}")]
    DataDirectory(u8),
}

/// A deployment file that cannot be used.
#[derive(Debug, thiserror::Error)]
pub enum DeploymentError {
    /// The file could not be read.
    #[error("cannot read {path}: {source}")]
    Read {
        /// The file.
        path: PathBuf,
        /// The cause.
        #[source]
        source: io::Error,
    },
    /// The file is no valid deployment description.
    #[error("cannot parse {path}: {source}")]
    Parse {
        /// The file.
        path: PathBuf,
        /// The cause.
        #[source]
        source: toml::de::Error,
    },
    /// The file could be read, but its settings are inconsistent.
    #[error("invalid deployment {path}: {reason}")]
    Invalid {
        /// The deployment file.
        path: PathBuf,
        /// The inconsistent setting.
        #[source]
        reason: InvalidSetting,
    },
    /// Two slots share a node id.
    #[error("slot {0} is listed twice")]
    DuplicateSlot(u8),
    /// The password source is empty or missing.
    #[error("the password source {0} gives no password")]
    MissingPassword(String),
    /// The journal shares a directory tree with a slot volume, which a restore
    /// could replace. Paths are compared after resolving links and dot segments.
    #[error("the journal must live outside the data directory of slot {0}")]
    JournalOnVolume(u8),
}

impl Deployment {
    /// Read and check the deployment file at `path`.
    ///
    /// # Errors
    /// Returns the read or parse failure, [`DeploymentError::DuplicateSlot`]
    /// or [`DeploymentError::JournalOnVolume`].
    pub fn load(path: &Path) -> Result<Self, DeploymentError> {
        let text = fs::read_to_string(path).map_err(|source| DeploymentError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        let deployment: Self = toml::from_str(&text).map_err(|source| DeploymentError::Parse {
            path: path.to_path_buf(),
            source,
        })?;
        let mut seen = BTreeSet::new();
        if let Some(duplicate) = deployment.slots.iter().find(|slot| !seen.insert(slot.slot)) {
            return Err(DeploymentError::DuplicateSlot(duplicate.slot));
        }
        deployment.validate(path)?;
        if let Some(shared) = deployment
            .slots
            .iter()
            .find(|slot| shares_tree(&deployment.journal, &slot.data_directory))
        {
            return Err(DeploymentError::JournalOnVolume(shared.slot));
        }
        Ok(deployment)
    }

    fn validate(&self, path: &Path) -> Result<(), DeploymentError> {
        let invalid = |reason| DeploymentError::Invalid {
            path: path.to_path_buf(),
            reason,
        };
        if self.slots.is_empty() {
            return Err(invalid(InvalidSetting::NoSlots));
        }
        if !self.journal.is_absolute() {
            return Err(invalid(InvalidSetting::RelativePath("journal")));
        }
        if let CredentialSource::File {
            path: password_path,
        } = &self.cluster.password
            && !password_path.is_absolute()
        {
            return Err(invalid(InvalidSetting::RelativePath(
                "cluster.password.path",
            )));
        }
        if !self.cluster.metrics_path.starts_with('/')
            || self.cluster.metrics_path.contains(['?', '#'])
        {
            return Err(invalid(InvalidSetting::MetricsPath));
        }
        self.policy
            .validate(self.cluster.call_timeout_ms)
            .map_err(invalid)?;
        let mut endpoints = BTreeSet::new();
        for row in &self.slots {
            row.validate_endpoints(&mut endpoints).map_err(invalid)?;
            for (index, arg) in row.arguments.iter().enumerate() {
                let id = if arg == "--replica-id" {
                    row.arguments.get(index + 1).map_or("", String::as_str)
                } else if let Some(id) = arg.strip_prefix("--replica-id=") {
                    id
                } else {
                    continue;
                };
                if id.parse::<u8>().ok() != Some(row.slot) {
                    return Err(invalid(InvalidSetting::ReplicaId(row.slot)));
                }
            }
            let file = row.environment.get("IGGY_CONFIG_PATH").map(Path::new);
            if file != row.configuration.as_deref() || file.is_some_and(Path::is_relative) {
                return Err(invalid(InvalidSetting::Configuration(row.slot)));
            }
            if let Some(data_path) = row.environment.get("IGGY_PATH") {
                let working = row
                    .working_directory
                    .as_ref()
                    .unwrap_or(&row.data_directory);
                if resolve(&working.join(data_path)) != resolve(&row.data_directory) {
                    return Err(invalid(InvalidSetting::DataDirectory(row.slot)));
                }
            }
        }
        Ok(())
    }

    /// The launch of every slot for the supervisor.
    #[must_use]
    pub fn launches(&self) -> Vec<SlotLaunch> {
        self.slots.iter().map(SlotLaunch::from).collect()
    }

    /// The client endpoints of every slot.
    #[must_use]
    pub fn endpoints(&self) -> Vec<ClusterEndpoint> {
        self.slots
            .iter()
            .map(|slot| ClusterEndpoint {
                slot: NodeSlot(slot.slot),
                tcp: slot.tcp.clone(),
                tcp_tls: slot.tcp_tls.clone(),
                http_tls: slot.http_tls.clone(),
                http: Some(slot.http.clone()),
                metrics_path: self.cluster.metrics_path.clone(),
            })
            .collect()
    }

    /// The credentials, read from their source now.
    ///
    /// # Errors
    /// Returns [`DeploymentError::MissingPassword`] when the source gives nothing.
    pub fn credentials(&self) -> Result<Credentials, DeploymentError> {
        let password = match &self.cluster.password {
            CredentialSource::Environment { variable } => env::var(variable)
                .map_err(|_| DeploymentError::MissingPassword(format!("variable {variable}")))?,
            CredentialSource::File { path } => read_password_file(path)?
                .lines()
                .next()
                .unwrap_or_default()
                .to_owned(),
        };
        if password.is_empty() {
            return Err(DeploymentError::MissingPassword(
                self.cluster.password.to_string(),
            ));
        }
        Ok(Credentials::new(self.cluster.username.clone(), password))
    }

    /// The longest wait for one cluster call.
    #[must_use]
    pub const fn call_timeout(&self) -> Duration {
        Duration::from_millis(self.cluster.call_timeout_ms)
    }

    /// How long the executor lets a process exit after the graceful signal.
    #[must_use]
    pub const fn stop_grace(&self) -> Duration {
        Duration::from_millis(self.policy.stop_grace_ms)
    }

    /// The deployment profile that admits only `modes`.
    #[must_use]
    pub fn profile(&self, modes: &[StepMode]) -> DeploymentProfile {
        DeploymentProfile {
            replica_auth: self.cluster.replica_auth,
            activation_level: ActivationLevel(self.cluster.activation_level),
            installed_client_protocols: self.cluster.installed_client_protocols.clone(),
            accepted_modes: modes.iter().copied().collect(),
        }
    }
}

impl PolicySettings {
    fn validate(self, call_timeout_ms: u64) -> Result<(), InvalidSetting> {
        const SECOND: u64 = 1_000;
        const MINUTE: u64 = 60 * SECOND;
        const HOUR: u64 = 60 * MINUTE;
        const DAY: u64 = 24 * HOUR;
        for (name, value, minimum, maximum) in [
            (
                "policy.poll_interval_ms",
                self.poll_interval_ms,
                100,
                MINUTE,
            ),
            ("policy.stop_budget_ms", self.stop_budget_ms, SECOND, DAY),
            (
                "policy.rejoin_budget_ms",
                self.rejoin_budget_ms,
                SECOND,
                DAY,
            ),
            (
                "policy.request_budget_ms",
                self.request_budget_ms,
                SECOND,
                DAY,
            ),
            ("policy.stop_grace_ms", self.stop_grace_ms, SECOND, HOUR),
            ("cluster.call_timeout_ms", call_timeout_ms, 100, HOUR),
        ] {
            if !(minimum..=maximum).contains(&value) {
                return Err(InvalidSetting::Duration {
                    name,
                    value,
                    minimum,
                    maximum,
                });
            }
        }
        Ok(())
    }
}

impl SlotSettings {
    pub(crate) fn client(&self) -> Result<IggyClient, IggyError> {
        let mut builder = IggyClientBuilder::new()
            .with_tcp()
            .with_server_address(self.tcp.clone())
            .with_reconnection_max_retries(Some(0));
        if let Some(tls) = &self.tcp_tls {
            builder = builder
                .with_tls_enabled(true)
                .with_tls_validate_certificate(true)
                .with_tls_domain(tls.server_name.clone());
            if let Some(ca_file) = &tls.ca_file {
                builder = builder.with_tls_ca_file(ca_file.clone());
            }
        }
        builder.build()
    }

    fn validate_endpoints(
        &self,
        endpoints: &mut BTreeSet<(String, u16)>,
    ) -> Result<(), InvalidSetting> {
        if self.http_tls.is_some() && !self.http.starts_with("https://") {
            return Err(InvalidSetting::Http(self.slot));
        }
        for tls in self.tcp_tls.iter().chain(&self.http_tls) {
            if tls.server_name.is_empty()
                || reqwest::Url::parse(&format!("https://{}", tls.server_name)).is_err()
                || tls.server_name.contains(['@', '/', '?', '#', '\\'])
                || tls.server_name.chars().any(char::is_whitespace)
            {
                return Err(InvalidSetting::Tls(self.slot));
            }
            if tls
                .ca_file
                .as_ref()
                .is_some_and(|path| !Path::new(path).is_absolute())
            {
                return Err(InvalidSetting::RelativePath("TLS ca_file"));
            }
        }
        let tcp = format!("tcp://{}", self.tcp);
        for (field, url, malformed) in [
            ("tcp", tcp.as_str(), InvalidSetting::Tcp(self.slot)),
            ("http", self.http.as_str(), InvalidSetting::Http(self.slot)),
        ] {
            let Some((scheme, authority)) = url.split_once("://") else {
                return Err(malformed);
            };
            if (field == "http" && !matches!(scheme, "http" | "https"))
                || authority.contains(['/', '\\', '?', '#', '@'])
                || authority.ends_with(':')
                || authority.chars().any(char::is_whitespace)
            {
                return Err(malformed);
            }
            let Ok(address) = reqwest::Url::parse(url) else {
                return Err(malformed);
            };
            let (Some(host), Some(port)) = (
                address.host_str(),
                address.port_or_known_default().filter(|port| *port != 0),
            ) else {
                return Err(malformed);
            };
            if !endpoints.insert((host.to_ascii_lowercase(), port)) {
                return Err(InvalidSetting::DuplicateEndpoint {
                    field,
                    slot: self.slot,
                });
            }
        }
        Ok(())
    }
}

impl Default for PolicySettings {
    fn default() -> Self {
        let policy = RollingPolicy::default();
        Self {
            poll_interval_ms: millis(policy.poll_interval),
            stop_budget_ms: millis(policy.stop_budget),
            rejoin_budget_ms: millis(policy.rejoin_budget),
            request_budget_ms: millis(policy.request_budget),
            stop_grace_ms: 30_000,
        }
    }
}

impl From<PolicySettings> for RollingPolicy {
    fn from(settings: PolicySettings) -> Self {
        Self {
            poll_interval: Duration::from_millis(settings.poll_interval_ms),
            stop_budget: Duration::from_millis(settings.stop_budget_ms),
            rejoin_budget: Duration::from_millis(settings.rejoin_budget_ms),
            request_budget: Duration::from_millis(settings.request_budget_ms),
        }
    }
}

impl From<&SlotSettings> for SlotLaunch {
    fn from(settings: &SlotSettings) -> Self {
        Self {
            slot: NodeSlot(settings.slot),
            executable: settings.executable.clone(),
            data_directory: settings.data_directory.clone(),
            configuration: settings.configuration.clone(),
            arguments: settings.arguments.clone(),
            environment: settings.environment.clone(),
            working_directory: settings
                .working_directory
                .clone()
                .unwrap_or_else(|| settings.data_directory.clone()),
            log_file: settings.log_file.clone(),
        }
    }
}

impl fmt::Debug for SlotSettings {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SlotSettings")
            .field("slot", &self.slot)
            .field("executable", &self.executable)
            .field("data_directory", &self.data_directory)
            .field("configuration", &self.configuration)
            .field("arguments", &self.arguments)
            .field("environment", &self.environment.keys().collect::<Vec<_>>())
            .field("working_directory", &self.working_directory)
            .field("log_file", &self.log_file)
            .field("tcp", &self.tcp)
            .field("http", &self.http)
            .field("tcp_tls", &self.tcp_tls)
            .field("http_tls", &self.http_tls)
            .finish()
    }
}

pub(crate) fn read_password_file(path: &Path) -> Result<String, DeploymentError> {
    let failed = |source| DeploymentError::Read {
        path: path.to_owned(),
        source,
    };
    let file = fs::File::open(path).map_err(failed)?;
    if file.metadata().map_err(failed)?.mode() & 0o077 != 0 {
        return Err(failed(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "password file must be private",
        )));
    }
    io::read_to_string(file).map_err(failed)
}

impl fmt::Display for CredentialSource {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Environment { variable } => write!(formatter, "variable {variable}"),
            Self::File { path } => write!(formatter, "file {}", path.display()),
        }
    }
}

fn default_metrics_path() -> String {
    "/metrics".to_owned()
}

const fn default_call_timeout_ms() -> u64 {
    10_000
}

pub(crate) fn is_mount_point(path: &Path) -> io::Result<bool> {
    let Some(parent) = path.parent() else {
        return Ok(true);
    };
    #[cfg(target_os = "linux")]
    {
        let mount = |directory: &Path| -> io::Result<u64> {
            let info = statx(CWD, directory, AtFlags::empty(), StatxFlags::MNT_ID)?;
            if info.stx_mask & StatxFlags::MNT_ID.bits() == 0 {
                return Err(io::Error::other(
                    "the filesystem did not report its mount ID",
                ));
            }
            Ok(info.stx_mnt_id)
        };
        Ok(mount(path)? != mount(parent)?)
    }
    #[cfg(not(target_os = "linux"))]
    {
        Ok(fs::metadata(path)?.dev() != fs::metadata(parent)?.dev())
    }
}

/// Whether one path lies inside the other once links and dot segments are
/// resolved, or reaches the other's directory through another mount of it.
pub(crate) fn shares_tree(journal: &Path, volume: &Path) -> bool {
    let (journal, volume) = (resolve(journal), resolve(volume));
    journal.starts_with(&volume)
        || volume.starts_with(&journal)
        || reaches(&journal, &volume)
        || reaches(&volume, &journal)
}

/// `path` with every existing prefix canonicalized and the rest folded lexically.
fn resolve(path: &Path) -> PathBuf {
    let mut resolved = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(_) | Component::RootDir => resolved.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                let _: bool = resolved.pop();
            }
            Component::Normal(name) => {
                resolved.push(name);
                if let Ok(canonical) = fs::canonicalize(&resolved) {
                    resolved = canonical;
                }
            }
        }
    }
    resolved
}

/// Whether an existing ancestor of `inner` is the directory `outer` by device and inode.
fn reaches(inner: &Path, outer: &Path) -> bool {
    let Ok(target) = fs::metadata(outer) else {
        return false;
    };
    inner
        .ancestors()
        .filter_map(|ancestor| fs::metadata(ancestor).ok())
        .any(|found| (found.dev(), found.ino()) == (target.dev(), target.ino()))
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn given_a_deployment_file_when_loading_should_build_launches_without_printing_secrets() {
        let directory = TempDir::new().expect("directory");
        let path = directory.path().join("deployment.toml");
        fs::write(&path, SAMPLE).expect("write");

        let deployment = Deployment::load(&path).expect("load");
        let launches = deployment.launches();
        let printed = format!("{deployment:?}");

        assert_eq!(launches.len(), 1);
        assert_eq!(
            launches[0].working_directory,
            PathBuf::from("/var/lib/iggy/node-1")
        );
        assert_eq!(launches[0].environment["IGGY_ROOT_PASSWORD"], "root secret");
        assert!(!printed.contains("root secret"), "{printed}");
        assert_eq!(deployment.policy, PolicySettings::default());
        assert_eq!(deployment.endpoints()[0].metrics_path, "/metrics");
        let custom = SAMPLE.replace("[cluster]", "[cluster]\nmetrics_path = '/gauges'");
        fs::write(&path, &custom).expect("custom metrics path");
        assert_eq!(
            Deployment::load(&path).expect("load").endpoints()[0].metrics_path,
            "/gauges"
        );
        fs::write(&path, custom.replace("/gauges", "gauges")).expect("invalid metrics path");
        assert!(Deployment::load(&path).is_err());
    }

    #[test]
    fn given_an_unknown_key_or_a_repeated_slot_when_loading_should_refuse() {
        let directory = TempDir::new().expect("directory");
        let unknown = directory.path().join("unknown.toml");
        fs::write(&unknown, format!("surprise = true\n{SAMPLE}")).expect("write");
        let repeated = directory.path().join("repeated.toml");
        let slot = &SAMPLE[SAMPLE.find("[[slots]]").expect("slot table")..];
        fs::write(&repeated, format!("{SAMPLE}\n{slot}")).expect("write");

        let unknown_key = Deployment::load(&unknown);
        let repeated_slot = Deployment::load(&repeated);

        assert!(
            matches!(unknown_key, Err(DeploymentError::Parse { .. })),
            "{unknown_key:?}"
        );
        assert!(
            matches!(repeated_slot, Err(DeploymentError::DuplicateSlot(1))),
            "{repeated_slot:?}"
        );
    }

    #[test]
    fn given_a_journal_on_a_slot_volume_when_loading_should_refuse() {
        let directory = TempDir::new().expect("directory");
        let inside = directory.path().join("inside.toml");
        fs::write(
            &inside,
            SAMPLE.replace(
                "/var/lib/iggy-upgrade/journal",
                "/var/lib/iggy/node-1/journal",
            ),
        )
        .expect("write");
        let around = directory.path().join("around.toml");
        fs::write(
            &around,
            SAMPLE.replace("/var/lib/iggy-upgrade/journal", "/var/lib"),
        )
        .expect("write");

        let journal_inside = Deployment::load(&inside);
        let journal_around = Deployment::load(&around);

        assert!(
            matches!(journal_inside, Err(DeploymentError::JournalOnVolume(1))),
            "{journal_inside:?}"
        );
        assert!(
            matches!(journal_around, Err(DeploymentError::JournalOnVolume(1))),
            "{journal_around:?}"
        );
    }

    #[test]
    fn given_a_journal_reached_through_a_link_or_dot_segments_when_loading_should_compare_resolved_paths()
     {
        let directory = TempDir::new().expect("directory");
        let volume = directory.path().join("node-1");
        fs::create_dir_all(volume.join("journal")).expect("volume");
        let link = directory.path().join("upgrade");
        std::os::unix::fs::symlink(&volume, &link).expect("link");
        let sibling = directory.path().join("iggy-upgrade/journal");
        let place = |name: &str, journal: &Path| {
            let path = directory.path().join(name);
            let text = SAMPLE
                .replace("/var/lib/iggy-upgrade/journal", &journal.to_string_lossy())
                .replace("/var/lib/iggy/node-1", &volume.to_string_lossy());
            fs::write(&path, text).expect("write");
            Deployment::load(&path)
        };

        let through_link = place("link.toml", &link.join("journal"));
        let through_dots = place(
            "dots.toml",
            &directory.path().join("iggy-upgrade/../node-1/journal"),
        );
        let on_the_same_device = place("sibling.toml", &sibling);

        assert!(
            matches!(through_link, Err(DeploymentError::JournalOnVolume(1))),
            "{through_link:?}"
        );
        assert!(
            matches!(through_dots, Err(DeploymentError::JournalOnVolume(1))),
            "{through_dots:?}"
        );
        assert!(on_the_same_device.is_ok(), "{on_the_same_device:?}");
    }

    #[test]
    fn given_inconsistent_launch_paths_when_loading_should_name_the_invalid_setting() {
        let directory = TempDir::new().expect("directory");
        let path = directory.path().join("deployment.toml");
        for (settings, reason) in [
            (
                "configuration = '/etc/iggy.toml'",
                InvalidSetting::Configuration(1),
            ),
            (
                "configuration = 'iggy.toml'\nenvironment = { IGGY_CONFIG_PATH = 'iggy.toml' }",
                InvalidSetting::Configuration(1),
            ),
            (
                "environment = { IGGY_PATH = '/other' }",
                InvalidSetting::DataDirectory(1),
            ),
        ] {
            let text = SAMPLE.replace(
                "environment = { IGGY_ROOT_PASSWORD = \"root secret\" }",
                settings,
            );
            fs::write(&path, text).expect("write");
            let result = Deployment::load(&path);
            assert!(
                matches!(result, Err(DeploymentError::Invalid { reason: ref actual, .. }) if *actual == reason),
                "{result:?}"
            );
        }
    }

    #[test]
    fn given_a_wait_outside_its_bounds_when_loading_should_name_the_range() {
        for (field, minimum, maximum) in [
            ("policy.poll_interval_ms", 100_u64, 60_000_u64),
            ("policy.stop_budget_ms", 1000, 86_400_000),
            ("policy.rejoin_budget_ms", 1000, 86_400_000),
            ("policy.request_budget_ms", 1000, 86_400_000),
            ("policy.stop_grace_ms", 1000, 3_600_000),
            ("cluster.call_timeout_ms", 100, 3_600_000),
        ] {
            for value in [minimum - 1, minimum, maximum, maximum + 1] {
                let mut deployment = toml::from_str::<Deployment>(SAMPLE).expect("deployment");
                match field {
                    "policy.poll_interval_ms" => deployment.policy.poll_interval_ms = value,
                    "policy.stop_budget_ms" => deployment.policy.stop_budget_ms = value,
                    "policy.rejoin_budget_ms" => deployment.policy.rejoin_budget_ms = value,
                    "policy.request_budget_ms" => deployment.policy.request_budget_ms = value,
                    "policy.stop_grace_ms" => deployment.policy.stop_grace_ms = value,
                    _ => deployment.cluster.call_timeout_ms = value,
                }
                let result = deployment.validate(Path::new("deployment.toml"));
                if (minimum..=maximum).contains(&value) {
                    result.expect("inclusive boundary");
                } else {
                    let message = result.expect_err("invalid wait").to_string();
                    assert!(message.contains(field), "{message}");
                    assert!(
                        message.contains(&format!("{minimum}..={maximum}")),
                        "{message}"
                    );
                }
            }
        }
    }

    #[test]
    fn given_relative_control_paths_when_loading_should_refuse_before_opening_files() {
        let directory = TempDir::new().expect("directory");
        let path = directory.path().join("deployment.toml");
        for (field, text) in [
            (
                "journal",
                SAMPLE.replace("/var/lib/iggy-upgrade/journal", "journal"),
            ),
            (
                "cluster.password.path",
                SAMPLE.replace(
                    r#"source = "environment", variable = "IGGY_UPGRADE_PASSWORD""#,
                    r#"source = "file", path = "password""#,
                ),
            ),
        ] {
            fs::write(&path, text).expect("write");
            let message = Deployment::load(&path)
                .expect_err("relative path")
                .to_string();
            assert!(
                message.contains(field) && message.contains("absolute"),
                "{message}"
            );
        }
    }

    #[test]
    fn given_http_endpoints_when_loading_should_accept_only_a_base_without_a_path() {
        let directory = TempDir::new().expect("directory");
        let path = directory.path().join("deployment.toml");
        for (base, valid) in [
            ("http://127.0.0.1:3000", true),
            ("https://[::1]:3010", true),
            ("https://example.com", true),
            ("http://127.0.0.1:3000/", false),
            ("http://127.0.0.1:3000/users", false),
            ("http://127.0.0.1:3000/../", false),
            ("http://127.0.0.1:3000?x", false),
            ("http://127.0.0.1:3000#fragment", false),
            ("https://invalid:secret@localhost", false),
            ("http://127.0.0.1:8090", false),
        ] {
            fs::write(&path, SAMPLE.replace("http://127.0.0.1:3000", base)).expect("write");
            let result = Deployment::load(&path);
            if valid {
                let _deployment = result.expect("supported base");
            } else {
                let message = result.expect_err("invalid base").to_string();
                assert!(
                    message.contains("http") && message.contains("slot 1"),
                    "{message}"
                );
                assert!(!message.contains("secret"), "{message}");
            }
        }
    }

    #[test]
    fn given_tls_settings_when_loading_should_refuse_a_plaintext_https_base_and_keep_mixed_listeners()
     {
        let directory = TempDir::new().expect("directory");
        let path = directory.path().join("deployment.toml");
        let trust = TlsSettings {
            server_name: "node-1.iggy.test".to_owned(),
            ca_file: None,
        };
        let load = |http: &str, setting: &str| {
            let text = SAMPLE.replace(
                "http = \"http://127.0.0.1:3000\"",
                &format!("http = \"{http}\"\n{setting} = {{ server_name = \"node-1.iggy.test\" }}"),
            );
            fs::write(&path, text).expect("write");
            Deployment::load(&path)
        };
        let endpoint = |http: &str, tcp_tls, http_tls| ClusterEndpoint {
            slot: NodeSlot(1),
            tcp: "127.0.0.1:8090".to_owned(),
            http: Some(http.to_owned()),
            metrics_path: "/metrics".to_owned(),
            tcp_tls,
            http_tls,
        };

        let downgraded = load("http://127.0.0.1:3000", "http_tls");
        let tls_tcp = load("http://127.0.0.1:3000", "tcp_tls").expect("TLS TCP and plaintext HTTP");
        let tls_http = load("https://127.0.0.1:3000", "http_tls").expect("plaintext TCP and HTTPS");

        assert!(
            matches!(
                downgraded,
                Err(DeploymentError::Invalid {
                    reason: InvalidSetting::Http(1),
                    ..
                })
            ),
            "{downgraded:?}"
        );
        assert_eq!(
            tls_tcp.endpoints(),
            vec![endpoint("http://127.0.0.1:3000", Some(trust.clone()), None)]
        );
        assert_eq!(
            tls_http.endpoints(),
            vec![endpoint("https://127.0.0.1:3000", None, Some(trust))]
        );
    }

    const SAMPLE: &str = r#"
journal = "/var/lib/iggy-upgrade/journal"
restart_policies_disabled = true

[cluster]
username = "iggy"
password = { source = "environment", variable = "IGGY_UPGRADE_PASSWORD" }
activation_level = 1

[[slots]]
slot = 1
executable = "/opt/iggy/iggy-server"
data_directory = "/var/lib/iggy/node-1"
arguments = ["--replica-id", "1"]
environment = { IGGY_ROOT_PASSWORD = "root secret" }
log_file = "/var/log/iggy/node-1.log"
tcp = "127.0.0.1:8090"
http = "http://127.0.0.1:3000"
"#;
}
