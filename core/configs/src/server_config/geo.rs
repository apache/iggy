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

//! On-disk schema for geo topics: the name of this cluster among the
//! datacenters, its origin, and the object stores of the other clusters that
//! it reads, its peers.
//!
//! The section is optional. Without it the origin is empty and there are no
//! peers, so existing configuration files keep working.
//!
//! The cluster publishes an object for each of its geo topics in its own
//! `[tiered_storage]` store, and a deleted geo topic leaves a tombstone
//! there. `tombstone_grace` is how long the tombstone and the topic's
//! objects stay before the cluster deletes them.
//!
//! A peer's store is the `[tiered_storage]` store of another cluster, and its
//! keys repeat the keys of that section. The server never writes to a peer's
//! store, so read-only credentials are enough. The tier service of a peer
//! takes its timeouts and job caps from `[tiered_storage]`.

use super::COMPONENT;
use super::tiered_storage::{GcsConfig, S3UrlStyle, TieredStorageBackend};
use crate::ConfigurationError;
use configs::{ConfigEnv, DisplayFromStrOrNumber};
use iggy_common::{IggyDuration, MAX_NAME_LENGTH, Validatable};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use std::collections::HashSet;
use std::fmt::{self, Debug, Display, Formatter};
use std::time::Duration;

/// The most peers that one cluster reads. It matches the
/// `#[config_env(max_elements = 16)]` cap on `peers`: an environment
/// override exists only for the first 16 entries.
pub const MAX_PEERS: usize = 16;

/// The longest origin name, in bytes. A shadow stream is named
/// `__shadow_{origin}_{stream}`, and a stream name holds at most 255 bytes,
/// so a short origin leaves room for the name of the stream.
pub const MAX_ORIGIN_LEN: usize = 32;

/// The bounds of the settings that a geo topic can also set for itself.
pub use iggy_common::{CONSUMER_OFFSET_UPLOAD_INTERVAL_MAX, LONG_TERM_REWRITE_MAX_INTERVAL_MIN};

/// The `[geo]` section: the origin of this cluster and the stores of its
/// peers, for topics copied between datacenters.
#[serde_as]
#[derive(Deserialize, Serialize, Clone, ConfigEnv)]
#[serde(deny_unknown_fields)]
pub struct GeoConfig {
    /// The name of this cluster among the datacenters. Shadow stream names
    /// and the objects that this cluster publishes for its peers carry it.
    /// Empty when the cluster has no origin, which it needs for peers.
    #[serde(default)]
    pub origin: String,
    /// The clusters whose stores this cluster reads.
    #[serde(default)]
    #[config_env(max_elements = 16)]
    pub peers: Vec<GeoPeerConfig>,
    /// How long a deleted geo topic keeps its tombstone and its objects in
    /// this cluster's store, so that each peer sees the tombstone before the
    /// objects go. A cluster that reads peers also keeps a detached shadow
    /// topic this long after the peer wrote its tombstone.
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[serde(default = "default_tombstone_grace")]
    #[config_env(leaf)]
    pub tombstone_grace: IggyDuration,
    /// The `cluster_uid` of a cluster that lost every disk, as 32 hex
    /// digits, whose geo topics this cluster takes back from its store. Only
    /// replica 0 reads it. Empty, the default, takes nothing back: a cluster
    /// then refuses a store that another cluster claimed.
    #[serde(default)]
    pub recover_cluster_uid: String,
    /// Whether a recovery also takes the batches that no proof names, at the
    /// offsets their writer expected: at least once instead of at most once.
    #[serde(default = "default_recover_unproven")]
    pub recover_unproven: bool,
    /// How often a node lists the manifests of each peer stream that a
    /// shadow stream serves, so its shadow partitions follow the peer.
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[serde(default = "default_manifest_poll_interval")]
    #[config_env(leaf)]
    pub manifest_poll_interval: IggyDuration,
    /// The longest wait between two rewrites of the committed messages of a
    /// geo partition into long-term segments, which a partition with little
    /// load waits. A shadow topic of such a partition is about this plus
    /// `manifest_poll_interval` behind. At least 1 s.
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[serde(default = "default_long_term_rewrite_max_interval")]
    #[config_env(leaf)]
    pub long_term_rewrite_max_interval: IggyDuration,
    /// How often a node stores the positions of the consumer groups of its
    /// geo and shadow topics in its store, when they changed. A group that
    /// commits on read re-reads at most this much more in another
    /// datacenter after a failover.
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[serde(default = "default_positions_publish_interval")]
    #[config_env(leaf)]
    pub positions_publish_interval: IggyDuration,
    /// The shortest time between two stores of positions for the offsets
    /// that consumer groups of geo and shadow topics store themselves. Such
    /// a store is answered only once the node's store holds its position,
    /// and the stores that arrive within the interval share one put. Zero
    /// or `disabled` answers them at the local commit and leaves them to
    /// `positions_publish_interval`. Up to 1 s.
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[serde(default = "default_consumer_offset_upload_interval")]
    #[config_env(leaf)]
    pub consumer_offset_upload_interval: IggyDuration,
    /// How often a node lists the consumer group positions that each peer
    /// publishes, and takes those that win over its own.
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[serde(default = "default_positions_poll_interval")]
    #[config_env(leaf)]
    pub positions_poll_interval: IggyDuration,
    /// How long, after a node starts, the group polls of its geo and shadow
    /// partitions wait for the consumer group positions of every peer.
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[serde(default = "default_positions_resume_timeout")]
    #[config_env(leaf)]
    pub positions_resume_timeout: IggyDuration,
}

impl Default for GeoConfig {
    fn default() -> Self {
        Self {
            origin: String::new(),
            peers: Vec::new(),
            tombstone_grace: default_tombstone_grace(),
            recover_cluster_uid: String::new(),
            recover_unproven: default_recover_unproven(),
            manifest_poll_interval: default_manifest_poll_interval(),
            long_term_rewrite_max_interval: default_long_term_rewrite_max_interval(),
            positions_publish_interval: default_positions_publish_interval(),
            consumer_offset_upload_interval: default_consumer_offset_upload_interval(),
            positions_poll_interval: default_positions_poll_interval(),
            positions_resume_timeout: default_positions_resume_timeout(),
        }
    }
}

impl GeoConfig {
    /// The `cluster_uid` that [`Self::recover_cluster_uid`] names, `None`
    /// when it is empty or not 32 lowercase hex digits.
    #[must_use]
    pub fn recovered_cluster_uid(&self) -> Option<u128> {
        parse_cluster_uid(&self.recover_cluster_uid)
    }
}

/// One peer: its origin name and how to read its store.
#[derive(Deserialize, Serialize, Clone, ConfigEnv)]
#[serde(deny_unknown_fields)]
pub struct GeoPeerConfig {
    /// The peer's own `geo.origin`.
    #[serde(default)]
    pub origin: String,
    /// `fs`, `s3` or `gcs`.
    #[serde(default)]
    #[config_env(leaf)]
    pub backend: TieredStorageBackend,
    /// The peer's `tiered_storage.prefix`.
    #[serde(default = "default_prefix")]
    pub prefix: String,
    /// The directory that holds the peer's objects, for the `fs` backend.
    #[serde(default)]
    pub path: String,
    /// The peer's bucket, for the `s3` backend.
    #[serde(default)]
    pub bucket: String,
    /// The URL of the peer's `s3` store, empty for AWS.
    #[serde(default)]
    pub endpoint: String,
    /// The region of the peer's `s3` store.
    #[serde(default)]
    pub region: String,
    /// Where the bucket goes in the request URLs of the `s3` backend.
    #[serde(default)]
    #[config_env(leaf)]
    pub url_style: S3UrlStyle,
    /// The access key ID of the static `s3` credentials. Without both keys,
    /// an `s3` peer reads with the node's web identity or instance role.
    // skip_serializing keeps credentials out of the runtime
    // `current_config.toml`, as for the tiered storage credentials.
    #[serde(default, skip_serializing)]
    #[config_env(secret)]
    pub access_key_id: String,
    /// The secret access key of the static `s3` credentials.
    #[serde(default, skip_serializing)]
    #[config_env(secret)]
    pub secret_access_key: String,
    /// An IAM role, usually of the peer's AWS account, that the node assumes
    /// with the credentials above to read an `s3` peer. Empty reads with
    /// those credentials directly.
    #[serde(default)]
    pub role_arn: String,
    /// The `ExternalId` that the trust policy of `role_arn` asks for, if
    /// any. Not a secret, but kept out of the printed configuration.
    #[serde(default, skip_serializing)]
    #[config_env(secret)]
    pub external_id: String,
    /// The peer's bucket and the access tokens that read it, for the `gcs`
    /// backend. Read-only access to the bucket is enough.
    #[serde(default)]
    pub gcs: GcsConfig,
    /// Whether this cluster copies each long-term segment that the peer
    /// publishes into its own store, and serves the peer's shadow topics from
    /// that copy, so they keep serving the published history while the
    /// peer's region is down.
    #[serde(default)]
    pub keep_copy: bool,
    /// The topics of the peer that the copy holds, as `"<stream>/<topic>"`
    /// or `"<stream>/*"` with the names the peer gives them. Empty, the
    /// default, holds every topic. Needs `keep_copy`.
    #[serde(default)]
    pub keep_copy_topics: Vec<String>,
}

impl Default for GeoPeerConfig {
    fn default() -> Self {
        Self {
            origin: String::new(),
            backend: TieredStorageBackend::default(),
            prefix: default_prefix(),
            path: String::new(),
            bucket: String::new(),
            endpoint: String::new(),
            region: String::new(),
            url_style: S3UrlStyle::default(),
            access_key_id: String::new(),
            secret_access_key: String::new(),
            role_arn: String::new(),
            external_id: String::new(),
            gcs: GcsConfig::default(),
            keep_copy: false,
            keep_copy_topics: Vec::new(),
        }
    }
}

/// Prints what [`Display`] prints, so credentials never show.
impl Debug for GeoConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(self, f)
    }
}

/// Prints what [`Display`] prints, so credentials never show.
impl Debug for GeoPeerConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(self, f)
    }
}

impl Display for GeoConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{{ origin: {}, peers: [", self.origin)?;
        for (index, peer) in self.peers.iter().enumerate() {
            if index > 0 {
                f.write_str(", ")?;
            }
            Display::fmt(peer, f)?;
        }
        write!(
            f,
            "], tombstone_grace: {}, manifest_poll_interval: {}, \
             long_term_rewrite_max_interval: {}, positions_publish_interval: {}, \
             consumer_offset_upload_interval: {}, positions_poll_interval: {}, \
             positions_resume_timeout: {}, recover_cluster_uid: {}, recover_unproven: {} }}",
            self.tombstone_grace,
            self.manifest_poll_interval,
            self.long_term_rewrite_max_interval,
            self.positions_publish_interval,
            self.consumer_offset_upload_interval,
            self.positions_poll_interval,
            self.positions_resume_timeout,
            self.recover_cluster_uid,
            self.recover_unproven
        )
    }
}

/// Prints whether credentials are set, never their values.
impl Display for GeoPeerConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{{ origin: {}, backend: {}, prefix: {}, path: {}, bucket: {}, endpoint: {}, \
             region: {}, url_style: {}, credentials: {}, role_arn: {}, external_id: {}, \
             gcs: {}, keep_copy: {}, keep_copy_topics: {:?} }}",
            self.origin,
            self.backend,
            self.prefix,
            self.path,
            self.bucket,
            self.endpoint,
            self.region,
            self.url_style,
            self.credentials(),
            self.role_arn,
            if self.external_id.is_empty() {
                "none"
            } else {
                "[redacted]"
            },
            self.gcs,
            self.keep_copy,
            self.keep_copy_topics,
        )
    }
}

impl Validatable<ConfigurationError> for GeoConfig {
    fn validate(&self) -> Result<(), ConfigurationError> {
        let refuse = |reason: &str| {
            eprintln!("{COMPONENT} geo.{reason}");
            Err(ConfigurationError::InvalidConfigurationValue)
        };
        if !self.origin.is_empty()
            && let Err(reason) = check_origin(&self.origin)
        {
            return refuse(&format!("origin {:?} {reason}", self.origin));
        }
        if self.tombstone_grace.is_zero() {
            return refuse("tombstone_grace must be longer than zero");
        }
        if !self.recover_cluster_uid.is_empty() {
            if self.recovered_cluster_uid().is_none() {
                return refuse(&format!(
                    "recover_cluster_uid {:?} must be 32 lowercase hex digits",
                    self.recover_cluster_uid
                ));
            }
            if self.origin.is_empty() {
                return refuse("origin must be set when recover_cluster_uid is set");
            }
        }
        if self.manifest_poll_interval.is_zero() {
            return refuse("manifest_poll_interval must be longer than zero");
        }
        if self.long_term_rewrite_max_interval.get_duration() < LONG_TERM_REWRITE_MAX_INTERVAL_MIN {
            return refuse(&format!(
                "long_term_rewrite_max_interval must be at least {}",
                IggyDuration::new(LONG_TERM_REWRITE_MAX_INTERVAL_MIN)
            ));
        }
        if self.positions_publish_interval.is_zero() {
            return refuse("positions_publish_interval must be longer than zero");
        }
        if self.positions_poll_interval.is_zero() {
            return refuse("positions_poll_interval must be longer than zero");
        }
        if self.consumer_offset_upload_interval.get_duration() > CONSUMER_OFFSET_UPLOAD_INTERVAL_MAX
        {
            return refuse(&format!(
                "consumer_offset_upload_interval must be at most {}",
                IggyDuration::new(CONSUMER_OFFSET_UPLOAD_INTERVAL_MAX)
            ));
        }
        if self.peers.is_empty() {
            return Ok(());
        }
        if self.origin.is_empty() {
            return refuse("origin must be set when peers are configured");
        }
        if self.peers.len() > MAX_PEERS {
            return refuse(&format!(
                "peers holds {} entries, more than {MAX_PEERS}",
                self.peers.len()
            ));
        }
        let mut origins = vec![self.origin.as_str()];
        let mut roots = Vec::with_capacity(self.peers.len());
        for (index, peer) in self.peers.iter().enumerate() {
            if let Some(fault) = peer.fault() {
                return refuse(&format!("peers[{index}].{fault}"));
            }
            if origins.contains(&peer.origin.as_str()) {
                return refuse(&format!(
                    "peers[{index}].origin {:?} is the origin of this cluster or of another peer",
                    peer.origin
                ));
            }
            origins.push(&peer.origin);
            let root = peer.root();
            if roots.contains(&root) {
                return refuse(&format!(
                    "peers[{index}] reads the same store and prefix as another peer"
                ));
            }
            roots.push(root);
        }
        Ok(())
    }
}

impl GeoPeerConfig {
    /// The topics of this peer that this cluster keeps a copy of, `None`
    /// without `keep_copy`.
    #[must_use]
    pub fn copied_topics(&self) -> Option<CopiedTopics> {
        self.keep_copy
            .then(|| CopiedTopics::new(&self.keep_copy_topics))
    }

    /// What the printed configuration shows for the credentials.
    fn credentials(&self) -> &'static str {
        if !self.access_key_id.is_empty() || !self.secret_access_key.is_empty() {
            "[redacted]"
        } else if self.backend == TieredStorageBackend::S3 {
            "web identity or instance role"
        } else {
            "none"
        }
    }

    /// The static key that is missing while the other one is set, and that
    /// other one.
    const fn half_of_the_keys(&self) -> Option<(&'static str, &'static str)> {
        match (
            self.access_key_id.is_empty(),
            self.secret_access_key.is_empty(),
        ) {
            (true, false) => Some(("access_key_id", "secret_access_key")),
            (false, true) => Some(("secret_access_key", "access_key_id")),
            (true, true) | (false, false) => None,
        }
    }

    /// Why this peer can never be read, or `None`.
    fn fault(&self) -> Option<String> {
        if let Err(reason) = check_origin(&self.origin) {
            return Some(format!("origin {:?} {reason}", self.origin));
        }
        if let Some(fault) = self.role_fault() {
            return Some(fault);
        }
        if !self.keep_copy_topics.is_empty() && !self.keep_copy {
            return Some("keep_copy_topics needs keep_copy = true".to_owned());
        }
        for (index, entry) in self.keep_copy_topics.iter().enumerate() {
            if let Err(reason) = check_keep_copy_topic(entry) {
                return Some(format!("keep_copy_topics[{index}] {entry:?} {reason}"));
            }
        }
        let missing = match self.backend {
            TieredStorageBackend::None | TieredStorageBackend::MockS3 => {
                return Some("backend must be fs, s3 or gcs".to_owned());
            }
            TieredStorageBackend::Gcs => {
                if let Some(fault) = self.gcs.fault() {
                    return Some(fault.to_owned());
                }
                if self.prefix.is_empty() {
                    return Some("prefix must not be empty".to_owned());
                }
                return None;
            }
            TieredStorageBackend::Fs if self.path.trim().is_empty() => "path",
            TieredStorageBackend::S3 if self.bucket.trim().is_empty() => "bucket",
            TieredStorageBackend::S3 if self.region.trim().is_empty() => "region",
            TieredStorageBackend::S3 if let Some((missing, set)) = self.half_of_the_keys() => {
                return Some(format!(
                    "{missing} must be set with {set}, or neither for the node's web identity \
                     or instance role"
                ));
            }
            TieredStorageBackend::Fs | TieredStorageBackend::S3 => {
                if self.prefix.is_empty() {
                    return Some("prefix must not be empty".to_owned());
                }
                return None;
            }
        };
        Some(format!(
            "{missing} must be set for the {} backend",
            self.backend
        ))
    }

    /// Why `role_arn` or `external_id` cannot be used, or `None`.
    fn role_fault(&self) -> Option<String> {
        if self.role_arn.is_empty() {
            return (!self.external_id.is_empty())
                .then(|| "external_id must be set only with role_arn".to_owned());
        }
        if self.backend != TieredStorageBackend::S3 {
            return Some(format!(
                "role_arn is only for the s3 backend, not for {}",
                self.backend
            ));
        }
        if !is_role_arn(&self.role_arn) {
            return Some(format!(
                "role_arn {:?} is not an IAM role ARN such as \
                 arn:aws:iam::123456789012:role/iggy-geo-reader",
                self.role_arn
            ));
        }
        if !self.external_id.is_empty() && !is_external_id(&self.external_id) {
            return Some(
                "external_id must be 2 to 1224 letters, digits or characters of +=,.@:/-"
                    .to_owned(),
            );
        }
        None
    }

    /// What tells two peer roots apart: the backend, where its objects are,
    /// and the prefix. An empty `s3` endpoint is AWS in the region.
    fn root(&self) -> (TieredStorageBackend, String, &str) {
        let location = match self.backend {
            TieredStorageBackend::S3 if self.endpoint.trim().is_empty() => {
                format!("{}/{}", self.region.trim(), self.bucket.trim())
            }
            TieredStorageBackend::S3 => {
                format!("{}/{}", self.endpoint.trim(), self.bucket.trim())
            }
            TieredStorageBackend::Gcs => {
                format!("{}/{}", self.gcs.endpoint(), self.gcs.bucket.trim())
            }
            TieredStorageBackend::Fs
            | TieredStorageBackend::None
            | TieredStorageBackend::MockS3 => self.path.trim().to_owned(),
        };
        (self.backend, location, &self.prefix)
    }
}

/// Check that `origin` can name a cluster among the datacenters.
///
/// A valid origin name is 1 to [`MAX_ORIGIN_LEN`] bytes of lowercase ASCII
/// letters, digits and `-`, starting with a letter and not ending with `-`.
/// It holds no `_`, so `__shadow_{origin}_{stream}` splits back at the first
/// `_` after the marker.
///
/// # Errors
/// The reason, as a phrase that follows the name.
pub fn check_origin(origin: &str) -> Result<(), &'static str> {
    // The reasons below spell out the limit.
    const _: () = assert!(MAX_ORIGIN_LEN == 32);
    if origin.is_empty() {
        Err("must not be empty")
    } else if origin.len() > MAX_ORIGIN_LEN {
        Err("is longer than 32 bytes")
    } else if !origin.starts_with(|c: char| c.is_ascii_lowercase()) {
        Err("must start with a lowercase letter")
    } else if !origin
        .bytes()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        Err("holds a character other than a lowercase letter, a digit or '-'")
    } else if origin.ends_with('-') {
        Err("must not end with '-'")
    } else {
        Ok(())
    }
}

/// Whether `arn` has the shape `arn:<partition>:iam::<12 digits>:role/<path
/// and name>`. IAM allows any printable ASCII but space in a path and only
/// `[A-Za-z0-9+=,.@_-]` in the role name, so each part has its own rule. STS
/// checks the rest.
fn is_role_arn(arn: &str) -> bool {
    let mut parts = arn.splitn(6, ':');
    let (Some("arn"), Some(partition), Some("iam"), Some(""), Some(account), Some(resource)) = (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) else {
        return false;
    };
    let role_name_byte = |byte: u8| byte.is_ascii_alphanumeric() || b"+=,.@_-".contains(&byte);
    let path_byte = |byte: u8| byte.is_ascii_graphic();
    !partition.is_empty()
        && partition
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte == b'-')
        && account.len() == 12
        && account.bytes().all(|byte| byte.is_ascii_digit())
        && resource.strip_prefix("role/").is_some_and(|path_and_name| {
            let (path, name) = path_and_name
                .rsplit_once('/')
                .unwrap_or(("", path_and_name));
            (1..=MAX_ROLE_NAME_LEN).contains(&name.len())
                && name.bytes().all(role_name_byte)
                && path.len() + 2 <= MAX_ROLE_PATH_LEN
                && !path_and_name.starts_with('/')
                && !path_and_name.contains("//")
                && path.bytes().all(path_byte)
        })
}

/// The longest IAM role name.
const MAX_ROLE_NAME_LEN: usize = 64;
/// The longest IAM path, its leading and trailing `/` included.
const MAX_ROLE_PATH_LEN: usize = 512;

/// Whether `external_id` is an `ExternalId` that STS takes.
fn is_external_id(external_id: &str) -> bool {
    (2..=1224).contains(&external_id.len())
        && external_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"+=,.@:/_-".contains(&byte))
}

/// Why `entry` of `keep_copy_topics` names no topic.
///
/// It must be `"<stream>/*"` with a stream name, or `"<stream>/<topic>"` with
/// a `/` between a stream name and a topic name, and `*` only as the whole
/// topic part of the first. Each name holds at most [`MAX_NAME_LENGTH`]
/// bytes, as no stream or topic holds a longer one.
///
/// # Errors
/// The reason, as a phrase that follows the entry.
pub fn check_keep_copy_topic(entry: &str) -> Result<(), &'static str> {
    // The reasons below spell out the limit.
    const _: () = assert!(MAX_NAME_LENGTH == 255);
    let fits = |name: &str| name.len() <= MAX_NAME_LENGTH;
    if let Some(stream) = entry.strip_suffix("/*") {
        return if stream.is_empty() {
            Err("names no stream")
        } else if stream.contains('*') {
            Err("holds a '*' other than a whole topic part")
        } else if !fits(stream) {
            Err("names a stream longer than 255 bytes")
        } else {
            Ok(())
        };
    }
    if entry.contains('*') {
        Err("holds a '*' other than a whole topic part")
    } else if exact_splits(entry).next().is_none() {
        Err("must be \"<stream>/<topic>\" or \"<stream>/*\" with names on both sides")
    } else if !exact_splits(entry).any(|(stream, topic)| fits(stream) && fits(topic)) {
        Err("splits into no stream and topic names of at most 255 bytes each")
    } else {
        Ok(())
    }
}

/// The topics of a peer that a copy holds, indexed once from
/// `keep_copy_topics`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CopiedTopics {
    /// Empty `keep_copy_topics`: every topic.
    every: bool,
    /// The streams of the `"<stream>/*"` entries.
    streams: HashSet<String>,
    /// The `"<stream>/<topic>"` entries, each once. A name may hold '/', so
    /// a topic matches by its stream and topic names joined by one '/'.
    exact: HashSet<String>,
}

impl CopiedTopics {
    /// Index the `keep_copy_topics` entries of a peer. No entries means every
    /// topic.
    #[must_use]
    pub fn new(entries: &[String]) -> Self {
        let mut topics = Self {
            every: entries.is_empty(),
            ..Self::default()
        };
        for entry in entries {
            if let Some(stream) = entry.strip_suffix("/*") {
                let _: bool = topics.streams.insert(stream.to_owned());
                continue;
            }
            let _: bool = topics.exact.insert(entry.clone());
        }
        topics
    }

    /// Whether the copy holds every topic, whatever its names.
    #[must_use]
    pub const fn holds_every(&self) -> bool {
        self.every
    }

    /// Whether the copy holds the topic `topic` of the stream `stream`, by
    /// the names the peer gives them.
    #[must_use]
    pub fn holds(&self, stream: &str, topic: &str) -> bool {
        self.every || self.streams.contains(stream) || self.holds_exactly(stream, topic)
    }

    fn holds_exactly(&self, stream: &str, topic: &str) -> bool {
        if self.exact.is_empty() || stream.is_empty() || topic.is_empty() {
            return false;
        }
        let mut joined = String::with_capacity(stream.len() + 1 + topic.len());
        joined.push_str(stream);
        joined.push('/');
        joined.push_str(topic);
        self.exact.contains(&joined)
    }
}

/// Each way to read `entry` as `"<stream>/<topic>"` with both names
/// non-empty.
fn exact_splits(entry: &str) -> impl Iterator<Item = (&str, &str)> {
    entry
        .match_indices('/')
        .map(|(at, _)| (&entry[..at], &entry[at + 1..]))
        .filter(|(stream, topic)| !stream.is_empty() && !topic.is_empty())
}

/// 32 lowercase hex digits, as the store identity object writes a
/// `cluster_uid`.
fn parse_cluster_uid(text: &str) -> Option<u128> {
    let hex = |byte: u8| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte);
    (text.len() == 32 && text.bytes().all(hex))
        .then(|| u128::from_str_radix(text, 16).ok())
        .flatten()
}

const fn default_recover_unproven() -> bool {
    true
}

fn default_prefix() -> String {
    "iggy".to_owned()
}

/// A day: a peer that is down for less still sees the tombstone.
fn default_tombstone_grace() -> IggyDuration {
    IggyDuration::new_from_secs(24 * 3600)
}

/// Five seconds: a shadow partition stays a few seconds behind its peer, and
/// a listing of each peer stream every few seconds costs little.
fn default_manifest_poll_interval() -> IggyDuration {
    IggyDuration::new_from_secs(5)
}

/// A second: a group that moves to another datacenter re-reads about this
/// much, and an object of a few groups each second costs little.
fn default_positions_publish_interval() -> IggyDuration {
    IggyDuration::new_from_secs(1)
}

/// 50 ms: a commit that finds no store running is stored at once, so the
/// interval spaces the puts of a busy log, each of which rewrites the
/// node's whole object of that log. Five times the fresh upload interval,
/// as an object of positions carries no messages: at most 20 puts a second
/// for each log a node leads, while it takes commits.
fn default_consumer_offset_upload_interval() -> IggyDuration {
    IggyDuration::new(Duration::from_millis(50))
}

/// Ten seconds: a partition with little load stores one small long-term
/// segment and one manifest every 10 s, and its shadow topics stay seconds
/// behind.
fn default_long_term_rewrite_max_interval() -> IggyDuration {
    IggyDuration::new_from_secs(10)
}

/// A second, as the publishing: a listing of each peer's positions a second.
fn default_positions_poll_interval() -> IggyDuration {
    IggyDuration::new_from_secs(1)
}

/// Ten seconds: a few listings of each peer, and a short wait when a peer
/// does not answer.
fn default_positions_resume_timeout() -> IggyDuration {
    IggyDuration::new_from_secs(10)
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    reason = "test code stops at the first broken assumption"
)]
mod tests {
    use figment::Figment;
    use figment::providers::{Format, Toml};

    use super::*;

    fn s3_peer(origin: &str) -> GeoPeerConfig {
        GeoPeerConfig {
            origin: origin.to_owned(),
            backend: TieredStorageBackend::S3,
            bucket: format!("iggy-{origin}"),
            region: "us-east-1".to_owned(),
            access_key_id: "AKIDPEEREXAMPLE".to_owned(),
            secret_access_key: "peerSecretKeyExample".to_owned(),
            ..GeoPeerConfig::default()
        }
    }

    fn fs_peer(origin: &str) -> GeoPeerConfig {
        GeoPeerConfig {
            origin: origin.to_owned(),
            backend: TieredStorageBackend::Fs,
            path: format!("/mnt/{origin}"),
            ..GeoPeerConfig::default()
        }
    }

    fn gcs_peer(origin: &str) -> GeoPeerConfig {
        GeoPeerConfig {
            origin: origin.to_owned(),
            backend: TieredStorageBackend::Gcs,
            gcs: GcsConfig {
                bucket: format!("iggy-{origin}"),
                ..GcsConfig::default()
            },
            ..GeoPeerConfig::default()
        }
    }

    fn with_peers(peers: Vec<GeoPeerConfig>) -> GeoConfig {
        GeoConfig {
            origin: "dc-a".to_owned(),
            peers,
            ..GeoConfig::default()
        }
    }

    #[test]
    fn given_no_section_when_validating_should_accept() {
        assert!(GeoConfig::default().validate().is_ok());
    }

    #[test]
    fn given_no_tombstone_grace_when_loading_should_keep_tombstones_for_a_day() {
        let config: GeoConfig = serde_json::from_str(r#"{"origin":"dc-a"}"#).unwrap();
        let hour: GeoConfig =
            serde_json::from_str(r#"{"origin":"dc-a","tombstone_grace":"1 h"}"#).unwrap();

        assert_eq!(hour.tombstone_grace.get_duration().as_secs(), 3600);
        assert_eq!(config.tombstone_grace.get_duration().as_secs(), 24 * 3600);
        assert_eq!(GeoConfig::default().tombstone_grace, config.tombstone_grace);
        assert!(
            config
                .to_string()
                .contains("tombstone_grace: 1day, manifest_poll_interval: 5s,"),
            "{config}"
        );
    }

    #[test]
    fn given_no_positions_keys_when_loading_should_publish_and_poll_each_second() {
        let config: GeoConfig = serde_json::from_str(r#"{"origin":"dc-a"}"#).unwrap();
        let tuned: GeoConfig = serde_json::from_str(
            r#"{"origin":"dc-a","positions_publish_interval":"250 ms","positions_poll_interval":"2 s","positions_resume_timeout":"1 min"}"#,
        )
        .unwrap();

        assert_eq!(
            config.positions_publish_interval.get_duration().as_secs(),
            1
        );
        assert_eq!(config.positions_poll_interval.get_duration().as_secs(), 1);
        assert_eq!(config.positions_resume_timeout.get_duration().as_secs(), 10);
        assert_eq!(
            tuned.positions_publish_interval.get_duration().as_millis(),
            250
        );
        assert_eq!(tuned.positions_poll_interval.get_duration().as_secs(), 2);
        assert_eq!(tuned.positions_resume_timeout.get_duration().as_secs(), 60);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn given_a_zero_positions_interval_when_validating_should_refuse() {
        for key in ["positions_publish_interval", "positions_poll_interval"] {
            let config: GeoConfig =
                serde_json::from_str(&format!(r#"{{"origin":"dc-a","{key}":"0"}}"#)).unwrap();
            assert!(config.validate().is_err(), "{key}");
        }
    }

    #[test]
    fn given_no_offset_upload_interval_when_loading_should_store_the_positions_of_manual_commits_every_50_ms()
     {
        let config: GeoConfig = serde_json::from_str(r#"{"origin":"dc-a"}"#).unwrap();
        let tuned: GeoConfig =
            serde_json::from_str(r#"{"origin":"dc-a","consumer_offset_upload_interval":"5 ms"}"#)
                .unwrap();

        assert_eq!(
            config
                .consumer_offset_upload_interval
                .get_duration()
                .as_millis(),
            50
        );
        assert_eq!(
            tuned
                .consumer_offset_upload_interval
                .get_duration()
                .as_millis(),
            5
        );
        assert!(config.validate().is_ok());
        assert!(tuned.validate().is_ok());
    }

    #[test]
    fn given_a_disabled_offset_upload_interval_when_validating_should_accept_it_as_zero() {
        for value in ["0", "disabled"] {
            let config: GeoConfig = serde_json::from_str(&format!(
                r#"{{"origin":"dc-a","consumer_offset_upload_interval":"{value}"}}"#
            ))
            .unwrap();

            assert!(config.consumer_offset_upload_interval.is_zero(), "{value}");
            assert!(config.validate().is_ok(), "{value}");
        }
    }

    #[test]
    fn given_an_offset_upload_interval_past_a_second_when_validating_should_refuse() {
        let config: GeoConfig = serde_json::from_str(
            r#"{"origin":"dc-a","consumer_offset_upload_interval":"1001 ms"}"#,
        )
        .unwrap();

        assert!(config.validate().is_err());
    }

    #[test]
    fn given_no_long_term_rewrite_max_interval_when_loading_should_rewrite_at_least_every_10_s() {
        let config: GeoConfig = serde_json::from_str(r#"{"origin":"dc-a"}"#).unwrap();
        let tuned: GeoConfig =
            serde_json::from_str(r#"{"origin":"dc-a","long_term_rewrite_max_interval":"2 s"}"#)
                .unwrap();

        assert_eq!(
            config.long_term_rewrite_max_interval.get_duration(),
            Duration::from_secs(10)
        );
        assert_eq!(
            GeoConfig::default().long_term_rewrite_max_interval,
            config.long_term_rewrite_max_interval
        );
        assert_eq!(
            tuned.long_term_rewrite_max_interval.get_duration(),
            Duration::from_secs(2)
        );
        assert!(config.validate().is_ok());
        assert!(tuned.validate().is_ok());
        assert!(
            tuned
                .to_string()
                .contains("long_term_rewrite_max_interval: 2s,"),
            "{tuned}"
        );
    }

    #[test]
    fn given_a_long_term_rewrite_max_interval_below_a_second_when_validating_should_refuse() {
        let config = |value: &str| -> GeoConfig {
            serde_json::from_str(&format!(
                r#"{{"origin":"dc-a","long_term_rewrite_max_interval":"{value}"}}"#
            ))
            .unwrap()
        };

        for refused in ["0", "disabled", "1 ms", "999 ms"] {
            assert!(config(refused).validate().is_err(), "{refused}");
        }
        for accepted in ["1 s", "1001 ms", "1 h"] {
            assert!(config(accepted).validate().is_ok(), "{accepted}");
        }
    }

    #[test]
    fn given_no_recovery_keys_when_loading_should_take_nothing_back() {
        let config: GeoConfig = serde_json::from_str(r#"{"origin":"dc-a"}"#).unwrap();

        assert_eq!(config.recovered_cluster_uid(), None);
        assert!(config.recover_unproven);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn given_a_recover_cluster_uid_when_validating_should_take_only_32_lowercase_hex_digits() {
        let uid = "0123456789abcdef0011223344556677";
        let config = |recover_cluster_uid: &str| GeoConfig {
            origin: "dc-a".to_owned(),
            recover_cluster_uid: recover_cluster_uid.to_owned(),
            ..GeoConfig::default()
        };

        assert_eq!(
            config(uid).recovered_cluster_uid(),
            Some(0x0123_4567_89ab_cdef_0011_2233_4455_6677)
        );
        assert!(config(uid).validate().is_ok());
        for refused in [
            "0123456789ABCDEF0011223344556677",
            "123456789abcdef0011223344556677",
            "+123456789abcdef0011223344556677",
            "0123456789abcdef00112233445566770",
        ] {
            assert!(config(refused).validate().is_err(), "{refused}");
        }
        let without_origin = GeoConfig {
            origin: String::new(),
            ..config(uid)
        };
        assert!(without_origin.validate().is_err());
    }

    #[test]
    fn given_a_zero_tombstone_grace_when_validating_should_refuse() {
        let config = GeoConfig {
            tombstone_grace: IggyDuration::new_from_secs(0),
            ..GeoConfig::default()
        };

        assert!(config.validate().is_err());
    }

    #[test]
    fn given_an_origin_without_peers_when_validating_should_accept() {
        let config = GeoConfig {
            origin: "dc-a".to_owned(),
            ..GeoConfig::default()
        };

        assert!(config.validate().is_ok());
    }

    #[test]
    fn given_two_peers_when_validating_should_accept() {
        assert!(
            with_peers(vec![s3_peer("dc-b"), fs_peer("dc-c")])
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn given_origin_names_when_checking_should_accept_only_the_shadow_safe_ones() {
        for valid in [
            "a",
            "dc-a",
            "eu-central-1",
            "x1",
            &"a".repeat(MAX_ORIGIN_LEN),
        ] {
            assert_eq!(check_origin(valid), Ok(()), "{valid:?}");
        }
        for invalid in [
            "",
            "dc_a",
            "DC-A",
            "1dc",
            "-dc",
            "dc-",
            "dc a",
            "dc.a",
            "dć",
            &"a".repeat(MAX_ORIGIN_LEN + 1),
        ] {
            assert!(check_origin(invalid).is_err(), "{invalid:?}");
        }
    }

    #[test]
    fn given_an_invalid_origin_when_validating_should_refuse() {
        let config = GeoConfig {
            origin: "dc_a".to_owned(),
            ..GeoConfig::default()
        };

        assert!(config.validate().is_err());
    }

    #[test]
    fn given_peers_without_an_origin_when_validating_should_refuse() {
        let config = GeoConfig {
            peers: vec![s3_peer("dc-b")],
            ..GeoConfig::default()
        };

        assert!(config.validate().is_err());
    }

    #[test]
    fn given_a_peer_that_cannot_be_read_when_validating_should_refuse() {
        let peers = [
            GeoPeerConfig {
                origin: "dc_b".to_owned(),
                ..s3_peer("dc-b")
            },
            GeoPeerConfig {
                backend: TieredStorageBackend::None,
                ..s3_peer("dc-b")
            },
            GeoPeerConfig {
                backend: TieredStorageBackend::MockS3,
                ..s3_peer("dc-b")
            },
            GeoPeerConfig {
                path: " ".to_owned(),
                ..fs_peer("dc-b")
            },
            GeoPeerConfig {
                bucket: String::new(),
                ..s3_peer("dc-b")
            },
            GeoPeerConfig {
                region: String::new(),
                ..s3_peer("dc-b")
            },
            GeoPeerConfig {
                access_key_id: String::new(),
                ..s3_peer("dc-b")
            },
            GeoPeerConfig {
                secret_access_key: String::new(),
                ..s3_peer("dc-b")
            },
            GeoPeerConfig {
                prefix: String::new(),
                ..fs_peer("dc-b")
            },
            GeoPeerConfig {
                gcs: GcsConfig::default(),
                ..gcs_peer("dc-b")
            },
            GeoPeerConfig {
                prefix: String::new(),
                ..gcs_peer("dc-b")
            },
        ];

        for peer in peers {
            let config = with_peers(vec![peer]);
            assert!(config.validate().is_err(), "{config}");
        }
    }

    #[test]
    fn given_a_repeated_origin_when_validating_should_refuse() {
        let own = with_peers(vec![s3_peer("dc-a")]);
        let twice = with_peers(vec![s3_peer("dc-b"), fs_peer("dc-b")]);

        assert!(own.validate().is_err());
        assert!(twice.validate().is_err());
    }

    #[test]
    fn given_two_peers_on_one_root_when_validating_should_refuse() {
        let same_bucket = with_peers(vec![
            s3_peer("dc-b"),
            GeoPeerConfig {
                bucket: "iggy-dc-b".to_owned(),
                ..s3_peer("dc-c")
            },
        ]);
        let other_prefix = with_peers(vec![
            s3_peer("dc-b"),
            GeoPeerConfig {
                bucket: "iggy-dc-b".to_owned(),
                prefix: "iggy/c".to_owned(),
                ..s3_peer("dc-c")
            },
        ]);

        assert!(same_bucket.validate().is_err());
        assert!(other_prefix.validate().is_ok());
    }

    /// A `gcs` peer needs no key of the `s3` backend, and two of them on one
    /// bucket and prefix are one root, wherever the endpoint was left empty.
    #[test]
    fn given_gcs_peers_when_validating_should_take_the_bucket_of_their_section() {
        let gcs = with_peers(vec![gcs_peer("dc-b"), s3_peer("dc-c")]);
        let same_bucket = with_peers(vec![
            gcs_peer("dc-b"),
            GeoPeerConfig {
                gcs: GcsConfig {
                    bucket: "iggy-dc-b".to_owned(),
                    endpoint: "https://storage.googleapis.com".to_owned(),
                    ..GcsConfig::default()
                },
                ..gcs_peer("dc-c")
            },
        ]);
        let emulator = with_peers(vec![
            gcs_peer("dc-b"),
            GeoPeerConfig {
                gcs: GcsConfig {
                    bucket: "iggy-dc-b".to_owned(),
                    endpoint: "http://localhost:4443".to_owned(),
                    ..GcsConfig::default()
                },
                ..gcs_peer("dc-c")
            },
        ]);

        assert!(gcs.validate().is_ok(), "{gcs}");
        assert!(same_bucket.validate().is_err());
        assert!(emulator.validate().is_ok());
    }

    #[test]
    fn given_more_peers_than_the_cap_when_validating_should_refuse() {
        let peers = (0..=MAX_PEERS)
            .map(|index| fs_peer(&format!("dc-{index}")))
            .collect::<Vec<_>>();
        let at_cap = with_peers(peers[..MAX_PEERS].to_vec());

        assert!(at_cap.validate().is_ok());
        assert!(with_peers(peers).validate().is_err());
    }

    #[test]
    fn given_credentials_when_printing_or_serializing_should_never_show_them() {
        let config = with_peers(vec![s3_peer("dc-b"), fs_peer("dc-c")]);

        let printed = [
            config.to_string(),
            format!("{config:?}"),
            format!("{:?}", config.peers[0]),
            serde_json::to_string(&config).unwrap(),
        ];

        for text in printed {
            assert!(!text.contains("AKIDPEEREXAMPLE"), "{text}");
            assert!(!text.contains("peerSecretKeyExample"), "{text}");
        }
        let text = config.to_string();
        assert!(text.contains("origin: dc-b"), "{text}");
        assert!(text.contains("credentials: [redacted]"), "{text}");
        assert!(text.contains("credentials: none"), "{text}");
    }

    fn keyless_s3_peer(origin: &str) -> GeoPeerConfig {
        GeoPeerConfig {
            access_key_id: String::new(),
            secret_access_key: String::new(),
            ..s3_peer(origin)
        }
    }

    #[test]
    fn given_an_s3_peer_without_keys_when_validating_should_accept_it_for_the_node_credentials() {
        let config = with_peers(vec![keyless_s3_peer("dc-b"), s3_peer("dc-c")]);

        assert_eq!(config.peers[0].fault(), None);
        assert!(config.validate().is_ok(), "{config}");
    }

    #[test]
    fn given_an_s3_peer_with_one_key_when_validating_should_refuse_naming_the_other() {
        let only_id = GeoPeerConfig {
            secret_access_key: String::new(),
            ..s3_peer("dc-b")
        };
        let only_secret = GeoPeerConfig {
            access_key_id: String::new(),
            ..s3_peer("dc-b")
        };

        for (peer, missing) in [
            (only_id, "secret_access_key must be set with access_key_id"),
            (
                only_secret,
                "access_key_id must be set with secret_access_key",
            ),
        ] {
            let fault = peer.fault().unwrap_or_default();
            assert!(fault.starts_with(missing), "{fault}");
            assert!(with_peers(vec![peer]).validate().is_err(), "{missing}");
        }
    }

    #[test]
    fn given_s3_peers_with_and_without_keys_when_printing_should_name_the_source_and_never_a_key() {
        let config = with_peers(vec![
            keyless_s3_peer("dc-b"),
            GeoPeerConfig {
                secret_access_key: String::new(),
                ..s3_peer("dc-c")
            },
            fs_peer("dc-d"),
            gcs_peer("dc-e"),
        ]);

        let printed = config.to_string();
        let peers = config
            .peers
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();

        assert!(!printed.contains("AKIDPEEREXAMPLE"), "{printed}");
        assert!(!format!("{config:?}").contains("AKIDPEEREXAMPLE"));
        assert!(
            peers[0].contains("credentials: web identity or instance role"),
            "{}",
            peers[0]
        );
        assert!(peers[1].contains("credentials: [redacted]"), "{}", peers[1]);
        assert!(peers[2].contains("credentials: none"), "{}", peers[2]);
        assert!(peers[3].contains("credentials: none"), "{}", peers[3]);
    }

    const ROLE_ARN: &str = "arn:aws:iam::210987654321:role/iggy-geo-reader";

    fn role_peer(origin: &str) -> GeoPeerConfig {
        GeoPeerConfig {
            role_arn: ROLE_ARN.to_owned(),
            external_id: "dc-a-reads-dc-b".to_owned(),
            ..keyless_s3_peer(origin)
        }
    }

    #[test]
    fn given_a_role_arn_in_toml_when_loading_should_take_it_for_an_s3_peer() {
        let load = |text: &str| -> GeoConfig {
            Figment::new().merge(Toml::string(text)).extract().unwrap()
        };
        let config = load(&format!(
            "origin = \"dc-a\"\n[[peers]]\norigin = \"dc-b\"\nbackend = \"s3\"\n\
             bucket = \"iggy-dc-b\"\nregion = \"us-east-1\"\nrole_arn = \"{ROLE_ARN}\"\n\
             external_id = \"dc-a-reads-dc-b\"\n"
        ));
        let without = load(
            "origin = \"dc-a\"\n[[peers]]\norigin = \"dc-b\"\nbackend = \"s3\"\n\
             bucket = \"iggy-dc-b\"\nregion = \"us-east-1\"\n",
        );

        assert_eq!(config.peers[0].role_arn, ROLE_ARN);
        assert_eq!(config.peers[0].external_id, "dc-a-reads-dc-b");
        assert!(config.validate().is_ok(), "{config}");
        assert_eq!(without.peers[0].role_arn, "");
        assert_eq!(without.peers[0].external_id, "");
        assert!(without.validate().is_ok());
    }

    #[test]
    fn given_a_role_arn_on_a_peer_other_than_s3_when_validating_should_refuse() {
        for peer in [fs_peer("dc-b"), gcs_peer("dc-b")] {
            let backend = peer.backend;
            let peer = GeoPeerConfig {
                role_arn: ROLE_ARN.to_owned(),
                ..peer
            };

            let fault = peer.fault().unwrap_or_default();
            assert!(
                fault.starts_with("role_arn is only for the s3 backend"),
                "{backend}: {fault}"
            );
            assert!(with_peers(vec![peer]).validate().is_err(), "{backend}");
        }
    }

    #[test]
    fn given_role_arns_when_validating_should_take_only_iam_roles() {
        let peer = |role_arn: &str| GeoPeerConfig {
            role_arn: role_arn.to_owned(),
            ..role_peer("dc-b")
        };

        for accepted in [
            ROLE_ARN,
            "arn:aws-cn:iam::123456789012:role/reader",
            "arn:aws-us-gov:iam::123456789012:role/team/geo/reader+1=,.@_-",
            "arn:aws:iam::123456789012:role/team!blue/reader",
            "arn:aws:iam::123456789012:role/a~b#c$/d%e&f*(x)[y]{z}<>?;:'\"|^`/reader",
        ] {
            assert_eq!(peer(accepted).fault(), None, "{accepted}");
            assert!(with_peers(vec![peer(accepted)]).validate().is_ok());
        }
        for refused in [
            "iggy-geo-reader",
            "arn:aws:iam::12345678901:role/reader",
            "arn:aws:iam::1234567890123:role/reader",
            "arn:aws:iam::12345678901a:role/reader",
            "arn:aws:iam:us-east-1:123456789012:role/reader",
            "arn:aws:s3:::iggy-dc-b",
            "arn:aws:iam::123456789012:user/reader",
            "arn:aws:iam::123456789012:role/",
            "arn:aws:iam::123456789012:role/team/",
            "arn:aws:iam::123456789012:role/read er",
            "arn::iam::123456789012:role/reader",
            "arn:AWS:iam::123456789012:role/reader",
            "arn:aws:iam::123456789012:role/team/read!er",
            "arn:aws:iam::123456789012:role/team blue/reader",
            "arn:aws:iam::123456789012:role//reader",
            "arn:aws:iam::123456789012:role/team//reader",
            "arn:aws:iam::123456789012:role/team/\u{e9}/reader",
        ] {
            let fault = peer(refused).fault().unwrap_or_default();
            assert!(
                fault.contains("is not an IAM role ARN"),
                "{refused}: {fault}"
            );
            assert!(with_peers(vec![peer(refused)]).validate().is_err());
        }
    }

    #[test]
    fn given_role_arns_at_the_iam_limits_when_validating_should_take_only_those_within() {
        let role_arn = |path: &str, name: &str| {
            let separator = if path.is_empty() { "" } else { "/" };
            format!("arn:aws:iam::123456789012:role/{path}{separator}{name}")
        };
        let peer = |role_arn: String| GeoPeerConfig {
            role_arn,
            ..role_peer("dc-b")
        };

        let longest_name = "n".repeat(MAX_ROLE_NAME_LEN);
        let longest_path = "p".repeat(MAX_ROLE_PATH_LEN - 2);
        assert_eq!(peer(role_arn("", &longest_name)).fault(), None);
        assert_eq!(peer(role_arn(&longest_path, "reader")).fault(), None);
        for refused in [
            role_arn("", &"n".repeat(MAX_ROLE_NAME_LEN + 1)),
            role_arn(&"p".repeat(MAX_ROLE_PATH_LEN - 1), "reader"),
        ] {
            let fault = peer(refused.clone()).fault().unwrap_or_default();
            assert!(fault.contains("is not an IAM role ARN"), "{refused}");
        }
    }

    #[test]
    fn given_external_ids_when_validating_should_take_them_only_with_a_role() {
        let without_role = GeoPeerConfig {
            role_arn: String::new(),
            ..role_peer("dc-b")
        };
        let external = |external_id: &str| GeoPeerConfig {
            external_id: external_id.to_owned(),
            ..role_peer("dc-b")
        };

        assert!(
            without_role
                .fault()
                .is_some_and(|fault| fault.starts_with("external_id must be set only with"))
        );
        assert_eq!(external("").fault(), None);
        assert_eq!(external("ab").fault(), None);
        assert_eq!(external(&"x".repeat(1224)).fault(), None);
        for refused in ["a", "two words", &"x".repeat(1225)] {
            assert!(external(refused).fault().is_some(), "{refused:?}");
        }
    }

    #[test]
    fn given_a_role_peer_when_printing_or_serializing_should_show_the_role_and_never_the_external_id()
     {
        let config = with_peers(vec![role_peer("dc-b"), s3_peer("dc-c")]);

        let printed = [
            config.to_string(),
            format!("{config:?}"),
            format!("{:?}", config.peers[0]),
            serde_json::to_string(&config).unwrap(),
        ];

        for text in &printed {
            assert!(!text.contains("dc-a-reads-dc-b"), "{text}");
            assert!(!text.contains("peerSecretKeyExample"), "{text}");
            assert!(text.contains(ROLE_ARN), "{text}");
        }
        assert!(
            printed[0].contains(&format!("role_arn: {ROLE_ARN}, external_id: [redacted]")),
            "{}",
            printed[0]
        );
        assert!(
            printed[0].contains("role_arn: , external_id: none"),
            "{}",
            printed[0]
        );
    }

    fn copying_peer(topics: &[&str]) -> GeoPeerConfig {
        GeoPeerConfig {
            keep_copy: true,
            keep_copy_topics: topics.iter().map(|topic| (*topic).to_owned()).collect(),
            ..fs_peer("dc-b")
        }
    }

    fn holds(peer: &GeoPeerConfig, stream: &str, topic: &str) -> bool {
        peer.copied_topics()
            .is_some_and(|topics| topics.holds(stream, topic))
    }

    #[test]
    fn given_keep_copy_without_topics_when_selecting_should_copy_every_topic() {
        let peer = copying_peer(&[]);
        let off = fs_peer("dc-b");

        assert!(holds(&peer, "orders", "eu"));
        assert!(holds(&peer, "billing", "invoices"));
        assert!(!holds(&off, "orders", "eu"));
    }

    #[test]
    fn given_keep_copy_topics_when_selecting_should_copy_only_the_listed_topics() {
        let peer = copying_peer(&["orders/eu", "billing/*", "a/b/c"]);

        assert!(holds(&peer, "orders", "eu"));
        assert!(!holds(&peer, "orders", "us"));
        assert!(!holds(&peer, "orders-archive", "eu"));
        assert!(!holds(&peer, "order", "s/eu"));
        assert!(holds(&peer, "billing", "invoices"));
        assert!(holds(&peer, "billing", "refunds"));
        assert!(!holds(&peer, "billing-eu", "invoices"));
        assert!(holds(&peer, "a", "b/c"));
        assert!(holds(&peer, "a/b", "c"));
        assert!(!holds(&peer, "a", "b"));
        assert!(!holds(&peer, "a/b/c", "c"));
    }

    #[test]
    fn given_names_with_a_slash_at_either_end_when_selecting_should_compare_the_whole_name() {
        let peer = copying_peer(&["/sales/events", "orders/eu/", "/archive/*"]);

        assert!(holds(&peer, "/sales", "events"));
        assert!(holds(&peer, "orders", "eu/"));
        assert!(!holds(&peer, "orders", "eu"));
        assert!(!holds(&peer, "sales", "events"));
        assert!(holds(&peer, "/archive", "anything"));
        assert!(!holds(&peer, "archive", "anything"));
        assert!(with_peers(vec![peer]).validate().is_ok());
    }

    #[test]
    fn given_a_wildcard_of_a_stream_with_a_slash_when_selecting_should_never_match_the_literal_topic()
     {
        let peer = copying_peer(&["a/b/*"]);

        assert!(holds(&peer, "a/b", "c"));
        assert!(!holds(&peer, "a", "b/*"), "the wildcard is no exact entry");
        assert!(!holds(&peer, "a", "b/c"));
    }

    #[test]
    fn given_keep_copy_topics_without_keep_copy_when_validating_should_refuse() {
        let peer = GeoPeerConfig {
            keep_copy: false,
            ..copying_peer(&["orders/eu"])
        };

        assert!(!holds(&peer, "orders", "eu"));
        assert!(with_peers(vec![peer]).validate().is_err());
        assert!(
            with_peers(vec![copying_peer(&["orders/eu", "billing/*"])])
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn given_keep_copy_topic_entries_when_validating_should_take_only_stream_and_topic() {
        for valid in [
            "orders/eu",
            "billing/*",
            "a/b/c",
            "a b/c d",
            "a/b/*",
            "/sales/events",
            "orders/eu/",
            "/sales/*",
            "a//b",
        ] {
            assert_eq!(check_keep_copy_topic(valid), Ok(()), "{valid:?}");
            assert!(
                with_peers(vec![copying_peer(&[valid])]).validate().is_ok(),
                "{valid:?}"
            );
        }
        for invalid in [
            "",
            "orders",
            "/eu",
            "orders/",
            "/*",
            "/",
            "//",
            "*",
            "*/eu",
            "*/*",
            "orders/e*",
            "or*ders/eu",
            "orders/**",
            "a*/b/*",
        ] {
            assert!(check_keep_copy_topic(invalid).is_err(), "{invalid:?}");
            assert!(
                with_peers(vec![copying_peer(&["orders/eu", invalid])])
                    .validate()
                    .is_err(),
                "{invalid:?}"
            );
        }
    }

    #[test]
    fn given_names_past_the_name_limit_when_validating_keep_copy_topics_should_refuse_them() {
        let longest = "s".repeat(MAX_NAME_LENGTH);
        let too_long = "s".repeat(MAX_NAME_LENGTH + 1);

        for valid in [
            format!("{longest}/*"),
            format!("{longest}/{longest}"),
            format!("{}/{}/{}", "s".repeat(10), "t".repeat(240), "u".repeat(30)),
        ] {
            assert_eq!(check_keep_copy_topic(&valid), Ok(()), "{}", valid.len());
        }
        for invalid in [
            format!("{too_long}/*"),
            format!("a/{too_long}"),
            format!("{too_long}/b"),
            format!("{too_long}/{too_long}"),
        ] {
            assert!(
                check_keep_copy_topic(&invalid).is_err(),
                "{}",
                invalid.len()
            );
            assert!(
                with_peers(vec![copying_peer(&[&invalid])])
                    .validate()
                    .is_err()
            );
        }
    }

    #[test]
    fn given_an_entry_with_many_slashes_when_selecting_should_match_each_split_of_it() {
        let entry = "/".repeat(4096);
        let peer = copying_peer(&[&entry, "x/y"]);
        let topics = peer.copied_topics().expect("the peer keeps a copy");

        assert_eq!(topics.exact.len(), 2, "each entry is stored once");
        assert!(holds(&peer, &"/".repeat(100), &"/".repeat(3995)));
        assert!(holds(&peer, &"/".repeat(4000), &"/".repeat(95)));
        assert!(!holds(&peer, &"/".repeat(100), &"/".repeat(100)));
        assert!(holds(&peer, "x", "y"));
        assert!(!holds(&peer, "", "x/y"));
    }

    #[test]
    fn given_keep_copy_topics_when_printing_should_show_the_list() {
        let listed = copying_peer(&["orders/eu", "billing/*"]).to_string();
        let every = copying_peer(&[]).to_string();

        assert!(
            listed.contains(r#"keep_copy: true, keep_copy_topics: ["orders/eu", "billing/*"] }"#),
            "{listed}"
        );
        assert!(every.contains("keep_copy_topics: [] }"), "{every}");
    }
}
