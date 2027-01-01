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
//!
//! A peer's link, its `[geo.peers.link]` table, is how this cluster dials
//! the peer to pull its `geo_link` topics, see [`GeoPeerLinkConfig`]. A peer
//! needs a store, a link or both. Its `geo` topics are read from its store
//! and its `geo_link` topics are pulled over its link, so a peer with only
//! one of them serves only the topics of that mode.
//!
//! `recover_links` holds the links that only an origin recovery dials, to
//! peers that pulled the lost cluster's `geo_link` topics, beside those of
//! `peers`. They pull nothing.

use super::COMPONENT;
pub use super::geo_link::{
    GeoLinkPullFault, GeoPeerLinkConfig, GeoPeerLinkCredentials, GeoPeerLinkFault,
    GeoPeerLinkTlsConfig, LINK_PARTITIONS_PER_READ_MAX, LINK_REQUEST_TIMEOUT_MIN,
    MAX_LINK_ADDRESSES, check_link_address,
};
use super::tiered_storage::{GcsConfig, S3UrlStyle, TieredStorageBackend};
use crate::ConfigurationError;
use configs::{ConfigEnv, DisplayFromStrOrNumber};
use iggy_common::{IggyByteSize, IggyDuration, MAX_NAME_LENGTH, Validatable};
use serde::{Deserialize, Serialize};
use serde_with::{DisplayFromStr, PickFirst, serde_as};
use std::collections::HashSet;
use std::fmt::{self, Debug, Display, Formatter};
use std::time::Duration;

/// The most peers that one cluster reads. It matches the
/// `#[config_env(max_elements = 16)]` cap on `peers`: an environment
/// override exists only for the first 16 entries.
pub const MAX_PEERS: usize = 16;

/// The most links that only a recovery dials.
///
/// It matches the `#[config_env(max_elements = 16)]` cap on
/// `recover_links`. It counts apart from [`MAX_PEERS`], since any number of
/// clusters can pull the `geo_link` topics of one origin, and a recovery
/// asks each of them.
pub const MAX_RECOVER_LINKS: usize = 16;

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
    /// digits, whose geo topics this cluster takes back from its store. Set
    /// on every node: the store claimer runs the recovery, and every node
    /// that names it refuses cluster changes as metadata primary until the
    /// recovery ends. Empty, the default, takes nothing back: a cluster then
    /// refuses a store that another cluster claimed.
    #[serde(default)]
    pub recover_cluster_uid: String,
    /// Whether a recovery also takes the batches that no proof names, at the
    /// offsets their writer expected: at least once instead of at most once.
    #[serde(default = "default_recover_unproven")]
    pub recover_unproven: bool,
    /// Whether a recovery takes the `geo_link` topics back while a linked
    /// peer gives no answer, or holds a shadow whose copy breaks past the
    /// longest whole tail of the other peers, without what that peer's
    /// shadow holds past the sealed segments in the store. After a walk of
    /// the store's segments that stopped early, a shadow that holds nothing
    /// past the segments the walk took counts as no answer, unless every
    /// node of its peer named it and one named it unsettled. False, the
    /// default, waits for every peer and retries.
    #[serde(default)]
    pub recover_accept_link_loss: bool,
    /// The links of the peers that only a recovery dials, to ask where they
    /// hold the shadows of the lost cluster's `geo_link` topics, beside the
    /// links of `peers`. Read only while `recover_cluster_uid` is set. They
    /// pull nothing.
    #[serde(default)]
    #[config_env(max_elements = 16)]
    pub recover_links: Vec<GeoRecoverLinkConfig>,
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
    /// How long the origin holds a read of the link that finds no new
    /// message. The origin shortens a longer wait to its own
    /// `sharding.deferred_poll_max_wait`. At most 10 minutes.
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[serde(default = "default_link_read_wait")]
    #[config_env(leaf)]
    pub link_read_wait: IggyDuration,
    /// The most bytes of messages that one read of the link returns, over
    /// every partition it names.
    #[serde(default = "default_link_read_bytes")]
    #[config_env(leaf)]
    pub link_read_bytes: IggyByteSize,
    /// The most bytes of messages of one partition in one read of the link.
    /// At most `link_read_bytes`.
    #[serde(default = "default_link_partition_read_bytes")]
    #[config_env(leaf)]
    pub link_partition_read_bytes: IggyByteSize,
    /// The most partitions of one origin node that one read of the link
    /// names. From 1 to 1000.
    #[serde(default = "default_link_partitions_per_read")]
    pub link_partitions_per_read: u32,
    /// How many reads of one partition the link keeps at the origin at once.
    /// Each starts where the one before it ends, so a message that commits
    /// while an answer travels back finds the next read already waiting.
    /// From 1 to 32.
    #[serde(default = "default_link_reads_in_flight")]
    pub link_reads_in_flight: u32,
    /// How often, at most, the link stores on the origin the offset up to
    /// which each linked shadow partition holds the origin's messages. The
    /// origin keeps every message above it.
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[serde(default = "default_link_position_interval")]
    #[config_env(leaf)]
    pub link_position_interval: IggyDuration,
    /// How much longer than its `message_expiry` a `geo_link` topic keeps
    /// the messages that a peer did not pull yet. Past it, retention removes
    /// them whatever the peer's position. Has no effect on a topic that
    /// never expires.
    #[serde_as(as = "DisplayFromStrOrNumber")]
    #[serde(default = "default_link_hold_max_age")]
    #[config_env(leaf)]
    pub link_hold_max_age: IggyDuration,
    /// How many bytes more than its share of `max_topic_size` each partition
    /// of a `geo_link` topic keeps for a peer that did not pull them yet.
    /// Zero, the default, is unlimited. Has no effect on a topic without a
    /// `max_topic_size`.
    // The derived parser of a byte size takes no "unlimited".
    #[serde_as(as = "PickFirst<(_, DisplayFromStr)>")]
    #[serde(default)]
    #[config_env(leaf)]
    pub link_hold_max_size: IggyByteSize,
}

impl Default for GeoConfig {
    fn default() -> Self {
        Self {
            origin: String::new(),
            peers: Vec::new(),
            tombstone_grace: default_tombstone_grace(),
            recover_cluster_uid: String::new(),
            recover_unproven: default_recover_unproven(),
            recover_accept_link_loss: false,
            recover_links: Vec::new(),
            manifest_poll_interval: default_manifest_poll_interval(),
            long_term_rewrite_max_interval: default_long_term_rewrite_max_interval(),
            positions_publish_interval: default_positions_publish_interval(),
            consumer_offset_upload_interval: default_consumer_offset_upload_interval(),
            positions_poll_interval: default_positions_poll_interval(),
            positions_resume_timeout: default_positions_resume_timeout(),
            link_read_wait: default_link_read_wait(),
            link_read_bytes: default_link_read_bytes(),
            link_partition_read_bytes: default_link_partition_read_bytes(),
            link_partitions_per_read: default_link_partitions_per_read(),
            link_reads_in_flight: default_link_reads_in_flight(),
            link_position_interval: default_link_position_interval(),
            link_hold_max_age: default_link_hold_max_age(),
            link_hold_max_size: IggyByteSize::default(),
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

    /// The peers whose store this cluster reads, each with its index in
    /// [`Self::peers`]. What serves the `geo` topics of a peer runs over
    /// these alone.
    pub fn store_peers(&self) -> impl Iterator<Item = (usize, &GeoPeerConfig)> {
        self.peers
            .iter()
            .enumerate()
            .filter(|(_, peer)| peer.has_store())
    }

    /// Whether this cluster reads the store of any peer.
    #[must_use]
    pub fn has_store_peers(&self) -> bool {
        self.peers.iter().any(GeoPeerConfig::has_store)
    }

    /// The peers that this cluster dials, each with its index in
    /// [`Self::peers`]. What pulls the `geo_link` topics of a peer runs over
    /// these alone.
    pub fn link_peers(&self) -> impl Iterator<Item = (usize, &GeoPeerConfig)> {
        self.peers
            .iter()
            .enumerate()
            .filter(|(_, peer)| peer.has_link())
    }

    /// The peer named `origin`, `None` when no entry names it.
    #[must_use]
    pub fn peer(&self, origin: &str) -> Option<&GeoPeerConfig> {
        self.peers.iter().find(|peer| peer.origin == origin)
    }

    /// The links that only a recovery dials: [`Self::recover_links`] while
    /// a recovery is configured, else none.
    #[must_use]
    pub fn active_recover_links(&self) -> &[GeoRecoverLinkConfig] {
        if self.recovered_cluster_uid().is_some() {
            &self.recover_links
        } else {
            &[]
        }
    }

    /// Why `recover_links` can never work, or `None`. Its origins and
    /// addresses must differ from those of this cluster, of `peers` and of
    /// each other, so that every link names one cluster.
    fn recover_links_fault(&self) -> Option<String> {
        if self.recover_links.is_empty() {
            return None;
        }
        if self.origin.is_empty() {
            return Some("origin must be set when recover_links are configured".to_owned());
        }
        if self.recover_links.len() > MAX_RECOVER_LINKS {
            return Some(format!(
                "recover_links holds {} entries, more than {MAX_RECOVER_LINKS}",
                self.recover_links.len()
            ));
        }
        let mut origins: Vec<&str> = std::iter::once(self.origin.as_str())
            .chain(self.peers.iter().map(|peer| peer.origin.as_str()))
            .collect();
        let mut dialled: Vec<&str> = self
            .peers
            .iter()
            .flat_map(|peer| peer.link.addresses.iter().map(String::as_str))
            .collect();
        for (index, entry) in self.recover_links.iter().enumerate() {
            if let Err(reason) = check_origin(&entry.origin) {
                return Some(format!(
                    "recover_links[{index}].origin {:?} {reason}",
                    entry.origin
                ));
            }
            if origins.contains(&entry.origin.as_str()) {
                return Some(format!(
                    "recover_links[{index}].origin {:?} is the origin of this cluster, of a peer \
                     or of another entry",
                    entry.origin
                ));
            }
            origins.push(&entry.origin);
            if !entry.link.is_configured() {
                return Some(format!(
                    "recover_links[{index}].link.addresses must name nodes of the peer to dial"
                ));
            }
            if let Some(fault) = entry.link.fault() {
                return Some(format!("recover_links[{index}].{fault}"));
            }
            for address in &entry.link.addresses {
                if dialled.contains(&address.as_str()) {
                    return Some(format!(
                        "recover_links[{index}].link.addresses names {address:?}, which a peer \
                         or another entry dials too"
                    ));
                }
            }
            dialled.extend(entry.link.addresses.iter().map(String::as_str));
        }
        None
    }
}

/// A peer that only a recovery dials: its origin name and its link.
#[derive(Deserialize, Serialize, Clone, Default, ConfigEnv)]
#[serde(deny_unknown_fields)]
pub struct GeoRecoverLinkConfig {
    /// The peer's own `geo.origin`.
    #[serde(default)]
    pub origin: String,
    /// How the recovery dials the peer, with the keys of a peer's link. It
    /// needs addresses.
    #[serde(default)]
    pub link: GeoPeerLinkConfig,
}

/// One peer: its origin name, how to read its store, and how to dial it.
#[derive(Deserialize, Serialize, Clone, ConfigEnv)]
#[serde(deny_unknown_fields)]
pub struct GeoPeerConfig {
    /// The peer's own `geo.origin`.
    #[serde(default)]
    pub origin: String,
    /// `fs`, `s3` or `gcs`, or `none`, the default, for a peer that this
    /// cluster only dials: it then needs `link`, and this cluster follows
    /// none of its `geo` topics.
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
    /// How this cluster dials the peer to pull its `geo_link` topics. Without
    /// addresses, the default, the peer has no link: this cluster still
    /// adopts the `geo_link` topics it finds in the peer's store, and pulls
    /// nothing into them.
    #[serde(default)]
    pub link: GeoPeerLinkConfig,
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
            link: GeoPeerLinkConfig::default(),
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

/// Prints what [`Display`] prints, so credentials never show.
impl Debug for GeoRecoverLinkConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(self, f)
    }
}

/// Prints whether credentials are set, never their values.
impl Display for GeoRecoverLinkConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{{ origin: {}, link: {} }}", self.origin, self.link)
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
             positions_resume_timeout: {}, link_read_wait: {}, link_read_bytes: {}, \
             link_partition_read_bytes: {}, link_partitions_per_read: {}, \
             link_reads_in_flight: {}, link_position_interval: {}, link_hold_max_age: {}, \
             link_hold_max_size: {}, recover_cluster_uid: {}, recover_unproven: {}, \
             recover_accept_link_loss: {}, recover_links: {:?} }}",
            self.tombstone_grace,
            self.manifest_poll_interval,
            self.long_term_rewrite_max_interval,
            self.positions_publish_interval,
            self.consumer_offset_upload_interval,
            self.positions_poll_interval,
            self.positions_resume_timeout,
            self.link_read_wait,
            self.link_read_bytes,
            self.link_partition_read_bytes,
            self.link_partitions_per_read,
            self.link_reads_in_flight,
            self.link_position_interval,
            self.link_hold_max_age,
            self.link_hold_max_size
                .as_human_string_with_zero_as_unlimited(),
            self.recover_cluster_uid,
            self.recover_unproven,
            self.recover_accept_link_loss,
            self.recover_links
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
             gcs: {}, keep_copy: {}, keep_copy_topics: {:?}, link: {} }}",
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
            self.link,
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
        if let Some(fault) = self.link_pull_fault() {
            return refuse(&fault.to_string());
        }
        if let Some(fault) = self.recover_links_fault() {
            return refuse(&fault);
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
        let mut dialled: Vec<&str> = Vec::new();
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
            if peer.has_store() {
                let root = peer.root();
                if roots.contains(&root) {
                    return refuse(&format!(
                        "peers[{index}] reads the same store and prefix as another peer"
                    ));
                }
                roots.push(root);
            }
            for address in &peer.link.addresses {
                if dialled.contains(&address.as_str()) {
                    return refuse(&format!(
                        "peers[{index}].link.addresses names {address:?}, which another peer \
                         dials too"
                    ));
                }
            }
            dialled.extend(peer.link.addresses.iter().map(String::as_str));
        }
        Ok(())
    }
}

impl GeoPeerConfig {
    /// Whether this cluster reads the peer's store, which serves the peer's
    /// `geo` topics. A peer without one serves only its `geo_link` topics.
    #[must_use]
    pub fn has_store(&self) -> bool {
        self.backend != TieredStorageBackend::None
    }

    /// Whether this cluster dials the peer, which pulls the peer's
    /// `geo_link` topics.
    #[must_use]
    pub const fn has_link(&self) -> bool {
        self.link.is_configured()
    }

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
        if let Some(fault) = self.link.fault() {
            return Some(fault.to_string());
        }
        let missing = match self.backend {
            TieredStorageBackend::None if !self.has_link() => {
                return Some(
                    "backend must be fs, s3 or gcs to read the peer's store, or link.addresses \
                     must name nodes of the peer to dial"
                        .to_owned(),
                );
            }
            TieredStorageBackend::None => {
                return self.store_key_without_store().map(|key| {
                    format!("{key} is set, and backend names no store of the peer to read")
                });
            }
            TieredStorageBackend::MockS3 => {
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

    /// The first key that only a store takes, of a peer without a store. The
    /// prefix has a default, so it is not asked.
    fn store_key_without_store(&self) -> Option<&'static str> {
        let set = |value: &str| !value.trim().is_empty();
        if self.keep_copy {
            Some("keep_copy")
        } else if set(&self.path) {
            Some("path")
        } else if set(&self.bucket) {
            Some("bucket")
        } else if set(&self.endpoint) {
            Some("endpoint")
        } else if set(&self.region) {
            Some("region")
        } else if set(&self.access_key_id) {
            Some("access_key_id")
        } else if set(&self.secret_access_key) {
            Some("secret_access_key")
        } else if set(&self.gcs.bucket) {
            Some("gcs.bucket")
        } else {
            None
        }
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
pub(super) fn parse_cluster_uid(text: &str) -> Option<u128> {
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
const fn default_tombstone_grace() -> IggyDuration {
    IggyDuration::new_from_secs(24 * 3600)
}

/// Five seconds: a shadow partition stays a few seconds behind its peer, and
/// a listing of each peer stream every few seconds costs little.
const fn default_manifest_poll_interval() -> IggyDuration {
    IggyDuration::new_from_secs(5)
}

/// A second: a group that moves to another datacenter re-reads about this
/// much, and an object of a few groups each second costs little.
const fn default_positions_publish_interval() -> IggyDuration {
    IggyDuration::new_from_secs(1)
}

/// 50 ms: a commit that finds no store running is stored at once, so the
/// interval spaces the puts of a busy log, each of which rewrites the
/// node's whole object of that log. Five times the fresh upload interval,
/// as an object of positions carries no messages: at most 20 puts a second
/// for each log a node leads, while it takes commits.
const fn default_consumer_offset_upload_interval() -> IggyDuration {
    IggyDuration::new(Duration::from_millis(50))
}

/// Ten seconds: a partition with little load stores one small long-term
/// segment and one manifest every 10 s, and its shadow topics stay seconds
/// behind.
const fn default_long_term_rewrite_max_interval() -> IggyDuration {
    IggyDuration::new_from_secs(10)
}

/// A second, as the publishing: a listing of each peer's positions a second.
const fn default_positions_poll_interval() -> IggyDuration {
    IggyDuration::new_from_secs(1)
}

/// Ten seconds: a few listings of each peer, and a short wait when a peer
/// does not answer.
const fn default_positions_resume_timeout() -> IggyDuration {
    IggyDuration::new_from_secs(10)
}

/// Five seconds: an idle link reads each origin node about once in this
/// time, and a read stays far inside the link's `request_timeout`.
const fn default_link_read_wait() -> IggyDuration {
    IggyDuration::new_from_secs(5)
}

/// 16 MiB, the origin's default `sharding.deferred_poll_max_read_bytes`: a
/// larger read is cut there anyway.
fn default_link_read_bytes() -> IggyByteSize {
    IggyByteSize::from(16 << 20)
}

/// 1 MiB: one busy partition leaves room in a read for the others.
fn default_link_partition_read_bytes() -> IggyByteSize {
    IggyByteSize::from(1 << 20)
}

/// 32: a read of a busy topic fills its bytes before it names every
/// partition, and a large topic needs a few reads per node.
const fn default_link_partitions_per_read() -> u32 {
    32
}

/// 4: a busy partition gets up to four reads of `link_partition_read_bytes`
/// per round trip.
const fn default_link_reads_in_flight() -> u32 {
    4
}

/// A second, as `positions_publish_interval`: the origin holds about a
/// second more than the shadow lacks.
const fn default_link_position_interval() -> IggyDuration {
    IggyDuration::new_from_secs(1)
}

const fn default_link_hold_max_age() -> IggyDuration {
    IggyDuration::new_from_secs(7 * 24 * 60 * 60)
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
    fn given_the_link_hold_keys_when_loading_should_default_to_a_week_and_no_size_limit() {
        let defaults: GeoConfig = serde_json::from_str(r#"{"origin":"dc-a"}"#).unwrap();
        let tuned: GeoConfig = serde_json::from_str(
            r#"{"origin":"dc-a","link_hold_max_age":"2 h","link_hold_max_size":"10 GiB"}"#,
        )
        .unwrap();
        let unlimited: GeoConfig = serde_json::from_str(
            r#"{"origin":"dc-a","link_hold_max_age":"0 s","link_hold_max_size":"unlimited"}"#,
        )
        .unwrap();

        assert_eq!(
            defaults.link_hold_max_age.get_duration(),
            Duration::from_hours(7 * 24)
        );
        assert_eq!(defaults.link_hold_max_size.as_bytes_u64(), 0);
        assert_eq!(
            tuned.link_hold_max_age.get_duration(),
            Duration::from_hours(2)
        );
        assert_eq!(tuned.link_hold_max_size.as_bytes_u64(), 10 << 30);
        assert!(unlimited.link_hold_max_age.is_zero());
        assert_eq!(unlimited.link_hold_max_size.as_bytes_u64(), 0);
        for config in [defaults, tuned, unlimited] {
            assert!(config.validate().is_ok(), "{config}");
        }
    }

    #[test]
    fn given_no_recovery_keys_when_loading_should_take_nothing_back() {
        let config: GeoConfig = serde_json::from_str(r#"{"origin":"dc-a"}"#).unwrap();

        assert_eq!(config.recovered_cluster_uid(), None);
        assert!(config.recover_unproven);
        assert!(!config.recover_accept_link_loss);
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

    fn link_to(node: &str) -> GeoPeerLinkConfig {
        GeoPeerLinkConfig {
            addresses: vec![format!("{node}:8090")],
            token: "secret-token".to_owned(),
            ..GeoPeerLinkConfig::default()
        }
    }

    fn link_peer(origin: &str) -> GeoPeerConfig {
        GeoPeerConfig {
            origin: origin.to_owned(),
            link: link_to(&format!("{origin}-1")),
            ..GeoPeerConfig::default()
        }
    }

    #[test]
    fn given_peers_with_a_store_a_link_or_both_when_validating_should_accept_and_tell_them_apart() {
        let both = GeoPeerConfig {
            link: link_to("dc-c-1"),
            ..s3_peer("dc-c")
        };
        let config = with_peers(vec![link_peer("dc-b"), both, fs_peer("dc-d")]);

        config
            .validate()
            .expect("a peer needs a store or a link, not both");
        let origins = |peers: Vec<(usize, &GeoPeerConfig)>| -> Vec<(usize, String)> {
            peers
                .into_iter()
                .map(|(index, peer)| (index, peer.origin.clone()))
                .collect()
        };
        assert_eq!(
            origins(config.store_peers().collect()),
            [(1, "dc-c".to_owned()), (2, "dc-d".to_owned())]
        );
        assert_eq!(
            origins(config.link_peers().collect()),
            [(0, "dc-b".to_owned()), (1, "dc-c".to_owned())]
        );
        assert!(config.has_store_peers());
        assert!(!with_peers(vec![link_peer("dc-b")]).has_store_peers());
        let dialled = config.peer("dc-b").expect("the peer dc-b");
        assert!(dialled.has_link() && !dialled.has_store());
        assert!(config.peer("dc-z").is_none());
    }

    #[test]
    fn given_a_peer_without_a_store_when_validating_should_refuse_the_keys_of_a_store() {
        let refused = [
            GeoPeerConfig {
                keep_copy: true,
                ..link_peer("dc-b")
            },
            GeoPeerConfig {
                path: "/mnt/dc-b".to_owned(),
                ..link_peer("dc-b")
            },
            GeoPeerConfig {
                bucket: "iggy-dc-b".to_owned(),
                ..link_peer("dc-b")
            },
            GeoPeerConfig {
                access_key_id: "AKIDPEEREXAMPLE".to_owned(),
                ..link_peer("dc-b")
            },
            GeoPeerConfig {
                gcs: GcsConfig {
                    bucket: "iggy-dc-b".to_owned(),
                    ..GcsConfig::default()
                },
                ..link_peer("dc-b")
            },
        ];
        for peer in refused {
            let config = with_peers(vec![peer]);
            assert!(config.validate().is_err(), "{config}");
        }
    }

    #[test]
    fn given_a_link_that_cannot_work_when_validating_should_refuse_the_peer() {
        let with_link = |change: fn(&mut GeoPeerLinkConfig)| {
            let mut peer = fs_peer("dc-b");
            peer.link = link_to("dc-b-1");
            change(&mut peer.link);
            with_peers(vec![peer])
        };
        with_link(|_| {})
            .validate()
            .expect("a store and a link validate");
        for config in [
            with_link(|link| link.addresses = vec!["dc-b-1".to_owned()]),
            with_link(|link| link.token.clear()),
            with_link(|link| link.username = "link".to_owned()),
            with_link(|link| link.tls.domain = "dc-b.example.com".to_owned()),
            with_link(|link| link.request_timeout = IggyDuration::new(Duration::from_millis(10))),
            with_link(|link| link.addresses.clear()),
        ] {
            assert!(config.validate().is_err(), "{config}");
        }
    }

    #[test]
    fn given_two_peers_that_dial_one_address_when_validating_should_refuse() {
        let mut second = link_peer("dc-c");
        second.link.addresses = vec!["dc-c-1:8090".to_owned(), "dc-b-1:8090".to_owned()];
        let shared = with_peers(vec![link_peer("dc-b"), second]);
        let apart = with_peers(vec![link_peer("dc-b"), link_peer("dc-c")]);

        assert!(shared.validate().is_err());
        apart
            .validate()
            .expect("two peers without a store share no root");
    }

    #[test]
    fn given_a_link_in_toml_when_loading_should_take_its_keys_and_default_the_rest() {
        let config: GeoConfig = Figment::new()
            .merge(Toml::string(
                r#"
                origin = "dc-a"
                [[peers]]
                origin = "dc-b"
                [peers.link]
                addresses = ["dc-b-1.example.com:8090", "[2001:db8::7]:8090"]
                username = "link"
                password = "secret-password"
                request_timeout = "45 s"
                [peers.link.tls]
                enabled = true
                ca_file = "/etc/iggy/dc-b-ca.pem"
                domain = "dc-b.example.com"
                [[peers]]
                origin = "dc-c"
                backend = "fs"
                path = "/mnt/dc-c"
                "#,
            ))
            .extract()
            .expect("TOML with a link deserializes");

        config.validate().expect("the link validates");
        let link = &config.peers[0].link;
        assert_eq!(
            link.addresses,
            ["dc-b-1.example.com:8090", "[2001:db8::7]:8090"]
        );
        assert_eq!(link.username, "link");
        assert_eq!(link.password, "secret-password");
        assert_eq!(link.token, "");
        assert_eq!(link.connect_timeout.get_duration(), Duration::from_secs(5));
        assert_eq!(link.request_timeout.get_duration(), Duration::from_secs(45));
        assert!(link.tls.enabled);
        assert_eq!(link.tls.ca_file, "/etc/iggy/dc-b-ca.pem");
        assert_eq!(link.tls.domain, "dc-b.example.com");
        assert_eq!(config.peers[0].backend, TieredStorageBackend::None);
        assert!(!config.peers[1].has_link());
        let shown = config.to_string();
        assert!(shown.contains("link: { addresses: ["), "{shown}");
        assert!(!shown.contains("secret-password"), "{shown}");
    }

    fn recover_link(origin: &str) -> GeoRecoverLinkConfig {
        GeoRecoverLinkConfig {
            origin: origin.to_owned(),
            link: link_to(&format!("{origin}-1")),
        }
    }

    /// [`MAX_PEERS`] peers with links, a recovery of the cluster `0xa`, and
    /// `recover_links`.
    fn recovering(recover_links: Vec<GeoRecoverLinkConfig>) -> GeoConfig {
        GeoConfig {
            recover_cluster_uid: "0000000000000000000000000000000a".to_owned(),
            recover_links,
            ..with_peers(
                (0..MAX_PEERS)
                    .map(|index| link_peer(&format!("dc-{index}")))
                    .collect(),
            )
        }
    }

    #[test]
    fn given_a_full_list_of_peers_and_a_recover_link_when_validating_should_accept_it_apart_and_use_it_only_while_recovering()
     {
        let config = recovering(vec![recover_link("dc-puller")]);

        config
            .validate()
            .expect("recover_links count apart from peers");
        assert_eq!(config.link_peers().count(), MAX_PEERS);
        assert_eq!(config.active_recover_links().len(), 1);
        assert_eq!(config.active_recover_links()[0].origin, "dc-puller");
        let not_recovering = GeoConfig {
            recover_cluster_uid: String::new(),
            ..config
        };
        not_recovering
            .validate()
            .expect("a recover link left in place after the recovery validates");
        assert!(not_recovering.active_recover_links().is_empty());
        let at_cap = recovering(
            (0..MAX_RECOVER_LINKS)
                .map(|index| recover_link(&format!("dc-puller-{index}")))
                .collect(),
        );
        at_cap.validate().expect("recover_links at the cap");
        let mut over_cap = at_cap;
        over_cap.recover_links.push(recover_link("dc-puller-extra"));
        assert!(over_cap.validate().is_err());
    }

    #[test]
    fn given_a_recover_link_that_clashes_with_a_peer_or_cannot_work_when_validating_should_refuse()
    {
        let refused = [
            (
                vec![GeoRecoverLinkConfig {
                    link: link_to("dc-puller-1"),
                    ..recover_link("dc-3")
                }],
                "origin \"dc-3\" is the origin of this cluster, of a peer",
            ),
            (
                vec![recover_link("dc-a")],
                "origin \"dc-a\" is the origin of this cluster",
            ),
            (
                vec![recover_link("dc-puller"), recover_link("dc-puller")],
                "recover_links[1].origin \"dc-puller\" is the origin",
            ),
            (
                vec![GeoRecoverLinkConfig {
                    link: link_to("dc-5-1"),
                    ..recover_link("dc-puller")
                }],
                "names \"dc-5-1:8090\", which a peer or another entry dials too",
            ),
            (
                vec![
                    recover_link("dc-puller"),
                    GeoRecoverLinkConfig {
                        link: link_to("dc-puller-1"),
                        ..recover_link("dc-other")
                    },
                ],
                "recover_links[1].link.addresses names \"dc-puller-1:8090\"",
            ),
            (
                vec![GeoRecoverLinkConfig {
                    link: GeoPeerLinkConfig::default(),
                    ..recover_link("dc-puller")
                }],
                "link.addresses must name nodes of the peer to dial",
            ),
            (
                vec![GeoRecoverLinkConfig {
                    link: GeoPeerLinkConfig {
                        token: String::new(),
                        ..link_to("dc-puller-1")
                    },
                    ..recover_link("dc-puller")
                }],
                "recover_links[0].link needs credentials",
            ),
            (
                vec![GeoRecoverLinkConfig {
                    link: GeoPeerLinkConfig {
                        addresses: vec!["not-a-host-port".to_owned()],
                        ..link_to("dc-puller-1")
                    },
                    ..recover_link("dc-puller")
                }],
                "recover_links[0].link.addresses[0]",
            ),
            (
                vec![recover_link("Dc-Puller")],
                "must start with a lowercase letter",
            ),
        ];
        for (recover_links, reason) in refused {
            let config = recovering(recover_links);
            let fault = config.recover_links_fault().unwrap_or_default();
            assert!(fault.contains(reason), "{reason}: {fault:?} of {config}");
            assert!(!fault.contains("link.link"), "doubled prefix: {fault:?}");
            assert!(config.validate().is_err(), "{reason}");
        }
        let without_origin = GeoConfig {
            recover_links: vec![recover_link("dc-puller")],
            ..GeoConfig::default()
        };
        assert!(
            without_origin.validate().is_err(),
            "no origin of this cluster"
        );
    }

    #[test]
    fn given_a_recover_link_in_toml_when_loading_should_take_its_keys_and_never_show_its_token() {
        let config: GeoConfig = Figment::new()
            .merge(Toml::string(
                r#"
                origin = "dc-a"
                recover_cluster_uid = "0000000000000000000000000000000a"
                [[recover_links]]
                origin = "dc-q"
                [recover_links.link]
                addresses = ["dc-q-1.example.com:8090"]
                token = "secret-token-of-dc-q"
                [recover_links.link.tls]
                enabled = true
                "#,
            ))
            .extract()
            .expect("TOML with a recover link deserializes");

        config.validate().expect("the recover link validates");
        let [entry] = config.active_recover_links() else {
            panic!("one recover link: {config}");
        };
        assert_eq!(entry.origin, "dc-q");
        assert_eq!(entry.link.addresses, ["dc-q-1.example.com:8090"]);
        assert_eq!(entry.link.token, "secret-token-of-dc-q");
        assert!(entry.link.tls.enabled);
        assert!(config.peers.is_empty());
        for shown in [
            config.to_string(),
            format!("{entry:?}"),
            serde_json::to_string(&config).unwrap(),
        ] {
            assert!(!shown.contains("secret-token-of-dc-q"), "{shown}");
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
            listed.contains(r#"keep_copy: true, keep_copy_topics: ["orders/eu", "billing/*"], "#),
            "{listed}"
        );
        assert!(every.contains("keep_copy_topics: [], "), "{every}");
    }
}
