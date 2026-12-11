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

use crate::shard_allocator::ShardingError;
use consensus::{ConfigurationInstallError, VsrStateError};
use iggy_binary_protocol::Operation;
use metadata::impls::recovery::RecoveryError;
use partitions::{PartitionRecoveryError, StoreViewRequest};
use server_common::log::LogError;
use shard::ShardCtorError;
use std::error::Error as _;
use std::fmt;
use std::path::PathBuf;
use thiserror::Error;

const ROOT_BOOTSTRAP_RECOVERY: &str = "Restore a compatible data directory containing metadata/snapshot.bin, or use --fresh to delete local data. In multi-node clusters, use --fresh on at most one replica at a time while the others hold quorum.";

#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ServerError {
    #[error(
        "storage at {path} does not match this build's storage format: found marker {}, this build expects {}; startup refused without modifying data. No in-place upgrade of this storage is supported",
        StorageMarkerText(.found.as_deref()),
        StorageMarkerText(Some(*.expected))
    )]
    UnsupportedStorage {
        path: PathBuf,
        /// The first bytes of the marker file. `None` for a directory that
        /// holds files and no marker file.
        found: Option<Vec<u8>>,
        /// The marker of this build.
        expected: &'static [u8],
    },
    #[error("cannot validate or publish the storage format at {path}: {source}")]
    StorageFormatIo {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("local storage preflight requires an existing marked data directory at {path}")]
    StoragePreflightUnmarked { path: PathBuf },
    #[error("local storage preflight cannot read filesystem capacity at {path}: {source}")]
    StoragePreflightCapacity {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error(
        "local storage preflight at {path} found disk {found} in replica slot {node}, but metadata binds slot {node} to {expected}"
    )]
    StoragePreflightDiskBinding {
        path: PathBuf,
        node: u8,
        expected: iggy_common::StorageIncarnation,
        found: iggy_common::StorageIncarnation,
    },
    #[error(
        "local storage preflight requires the cluster identity from the metadata checkpoint or committed WAL to verify the configured filesystem store"
    )]
    StoragePreflightStoreCheckpoint,
    #[error("local storage preflight timed out reading the filesystem store identity at {key}")]
    StoragePreflightStoreTimeout { key: String },
    #[error(
        "local storage preflight could not read the filesystem store identity at {key}: {source}"
    )]
    StoragePreflightStoreRead {
        key: String,
        #[source]
        source: iggy_object_store::ObjectStoreError,
    },
    #[error(
        "local storage preflight could not verify the filesystem store identity at {key}: {reason}"
    )]
    StoragePreflightStoreIdentity { key: String, reason: &'static str },
    #[error(transparent)]
    Iggy(Box<iggy_common::IggyError>),
    #[error(
        "stream {stream_id} is encrypted under server keys with fingerprints [{stored_kek_fingerprints}], this node holds [{node_kek_fingerprints}]: {source}. Configure the key the stream was wrapped with as the encryption key or as a previous key"
    )]
    StreamKeyUnavailable {
        stream_id: usize,
        stored_kek_fingerprints: String,
        node_kek_fingerprints: String,
        #[source]
        source: Box<iggy_common::IggyError>,
    },
    #[error(
        "topic {topic_id} of stream {stream_id} holds critical options this build cannot read: {source}. Run a build that understands them"
    )]
    TopicOptionsUnavailable {
        stream_id: usize,
        topic_id: usize,
        #[source]
        source: Box<iggy_common::IggyError>,
    },
    #[error("cannot register the partition state machines")]
    PartitionStateMachines(#[source] partitions::state_machine::RegistrationError),
    #[error("failed to load server config")]
    Config(#[source] configs::ConfigurationError),
    #[error("failed to allocate shards from sharding.cpu_allocation")]
    ShardAllocator(#[source] ShardingError),
    #[error("cluster.coordinator.replica_connections_per_peer cannot run on this node")]
    ReplicaLinkLayout(#[source] message_bus::LinkLayoutError),
    #[error("failed to bind shard {shard_id} to its CPU set")]
    CpuAffinityFailed {
        shard_id: u16,
        #[source]
        source: ShardingError,
    },
    #[error("failed to bind shard {shard_id} memory to its NUMA node")]
    MemoryAffinityFailed {
        shard_id: u16,
        #[source]
        source: ShardingError,
    },
    #[error("failed to spawn OS thread for shard {shard_id}")]
    ShardSpawnFailed {
        shard_id: u16,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to spawn the system stats sampler: {source}")]
    SystemStatsSamplerSpawnFailed {
        #[source]
        source: std::io::Error,
    },
    // `{source}` is deliberately part of the Display text: the shard-join
    // failure report and `%error` log fields print Display only, and the
    // source carries the io_uring remediation folded in by
    // `server_common::diagnostics::enrich_runtime_create_error`.
    #[error("failed to create io_uring runtime for shard {shard_id}: {source}")]
    ShardRuntimeCreateFailed {
        shard_id: u16,
        #[source]
        source: std::io::Error,
    },
    #[error(
        "shard allocator produced zero shards; server must run at least one \
         shard (check [sharding] cpu_allocation)"
    )]
    ShardsCountZero,
    #[error(
        "computed shards_count = {count} exceeds the maximum of {} shards per \
         server; shard ids must fit in u16 and stay below the OWNER_NONE \
         sentinel",
        message_bus::OWNER_NONE - 1
    )]
    ShardsCountOverflow { count: usize },
    #[error(
        "shard {shard_id} message pump died instead of draining ({reason}); \
         committed journal tail may not have flushed"
    )]
    ShardPumpDied { shard_id: u16, reason: String },
    /// A shard's message pump stopped because a partition could not commit
    /// an op the cluster had already committed. The partition is fenced and
    /// the server is shutting down; the exit is non-zero so an orchestrator
    /// does not read a durability fault as a clean stop.
    #[error(
        "shard {shard_id} stopped: partition {namespace_raw} could not commit op {op}, \
         which the cluster had already committed. The replica is divergent and was \
         fenced; the server shut down so it cannot serve a prefix the cluster has \
         moved past"
    )]
    ShardFatal {
        shard_id: u16,
        namespace_raw: u64,
        op: u64,
    },
    #[error(
        "shard {shard_id} message pump did not drain within {timeout:?}. \
         Committed journal tail may not have flushed"
    )]
    ShardPumpDrainTimedOut {
        shard_id: u16,
        timeout: std::time::Duration,
    },
    #[error("sharding.inbox_capacity must be in 1..={max}; got {value}")]
    InvalidInboxCapacity { value: usize, max: usize },
    #[error("sharding.reply_inbox_capacity must be in 1..={max}; got {value}")]
    InvalidReplyInboxCapacity { value: usize, max: usize },
    #[error("sharding.poll_completion_capacity must be in 1..={max}; got {value}")]
    InvalidPollCompletionCapacity { value: usize, max: usize },
    #[error(transparent)]
    InvalidPartitionIoLimits(#[from] shard::PartitionIoLimitsError),
    #[error("sharding.shutdown_drain_timeout must be in (0, {max:?}]; got {value:?}")]
    InvalidShutdownDrainTimeout {
        value: std::time::Duration,
        max: std::time::Duration,
    },
    #[error("sharding.shutdown_poll_interval must be in (0, {max:?}]; got {value:?}")]
    InvalidShutdownPollInterval {
        value: std::time::Duration,
        max: std::time::Duration,
    },
    #[error(
        "sharding.shutdown_poll_interval ({poll:?}) must be <= \
         shutdown_drain_timeout ({drain:?})"
    )]
    ShutdownPollExceedsDrain {
        poll: std::time::Duration,
        drain: std::time::Duration,
    },
    #[error("sharding.shutdown_primary_handoff_timeout must be <= {max:?}; got {value:?}")]
    InvalidShutdownPrimaryHandoffTimeout {
        value: std::time::Duration,
        max: std::time::Duration,
    },
    #[error("sharding.shutdown_join_timeout must be <= {max:?}; got {value:?}")]
    InvalidShutdownJoinTimeout {
        value: std::time::Duration,
        max: std::time::Duration,
    },
    #[error(
        "sharding.shutdown_join_timeout ({join:?}) must be >= \
         shutdown_drain_timeout ({drain:?})"
    )]
    ShutdownJoinBelowDrain {
        join: std::time::Duration,
        drain: std::time::Duration,
    },
    #[error(
        "sharding.reconcile_periodic_interval must be in (0, {max:?}]; got {value:?}. \
         Note that \"0\", \"none\", \"unlimited\", and \"disabled\" all parse to zero"
    )]
    InvalidReconcilePeriodicInterval {
        value: std::time::Duration,
        max: std::time::Duration,
    },
    #[error("failed to serialize current server config")]
    CurrentConfigSerialize(#[source] toml::ser::Error),
    #[error("failed to write current server config at {path}")]
    CurrentConfigWrite {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to initialize server logging")]
    Logging(#[source] LogError),
    #[error("failed to recover metadata snapshot and journal")]
    MetadataRecovery(#[source] RecoveryError),
    #[error("failed to open partition superblock at {dir}")]
    PartitionSuperblockIo {
        dir: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to recover partition prepare WAL at {dir}: {source}")]
    PartitionPrepareWalIo {
        dir: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to read or write the created revision of partition directory {dir}: {source}")]
    PartitionCreatedRevisionIo {
        dir: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("cannot read or write the partition storage revision at {path}: {source}")]
    PartitionStorageRevisionIo {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to read or write partition retirement fence at {dir}: {source}")]
    PartitionRetirementFenceIo {
        dir: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error(
        "partition {namespace_raw} incarnation {created_revision} is durably fenced for session retirement"
    )]
    PartitionRetirementFenced {
        namespace_raw: u64,
        created_revision: u64,
    },
    #[error(
        "partition {namespace_raw} incarnation {created_revision} is stored only on this node, \
         and this node's storage began after it was created without any record of it: \
         refusing to serve it from offset 0; delete and recreate the topic to accept the loss"
    )]
    PartitionLostWithStorage {
        namespace_raw: u64,
        created_revision: u64,
    },
    // Quarantines the one partition rather than treating the group as fresh or
    // reading through to a superseded view: mirrors the metadata plane's
    // `RecoveryError::SuperblockUnreadable` policy, minus the boot refusal,
    // because one unreadable partition directory must not strand every healthy
    // group on the shard.
    #[error(
        "partition superblock at {dir} is present but its format version \
         {version} is unrecognized by this build (a downgrade, or a corrupt \
         version field)"
    )]
    PartitionSuperblockVersionUnknown { dir: PathBuf, version: u16 },
    #[error(
        "partition superblock at {dir} is present but a copy holds bytes that \
         do not verify (bit-rot or a checksum failure), so its latest \
         generation cannot be established"
    )]
    PartitionSuperblockUnverifiable { dir: PathBuf },
    #[error(
        "partition superblock at {dir} was checksum-clean but did not decode; \
         tombstoning this partition rather than inferring a stale view"
    )]
    PartitionSuperblockUndecodable {
        dir: PathBuf,
        #[source]
        source: VsrStateError,
    },
    #[error(
        "partition superblock at {dir} belongs to a different {field}: expected \
         {expected}, found {found}; a copied or misplaced data directory, or the \
         cluster was resized without reconfiguration"
    )]
    PartitionSuperblockIdentityMismatch {
        dir: PathBuf,
        field: metadata::IdentityField,
        expected: u128,
        found: u128,
    },
    #[error("partition {namespace_raw} cannot run its committed configuration: {source}")]
    PartitionConfiguration {
        namespace_raw: u64,
        source: ConfigurationInstallError,
    },
    #[error(
        "partition superblock at {dir} falls below committed creation view {created_view}: \
         view {view}, log_view {log_view} (written by an older server, or left behind by a \
         deleted partition with the same ids)"
    )]
    PartitionViewBelowCreation {
        dir: PathBuf,
        view: u32,
        log_view: u32,
        created_view: u32,
    },
    #[error(
        "partition WAL certificate at {dir} falls below committed creation view {created_view}: \
         log_view {log_view} (written by an older server)"
    )]
    PartitionWalViewBelowCreation {
        dir: PathBuf,
        log_view: u32,
        created_view: u32,
    },
    // Only the `Refused` shape is per-partition: the loader's fence-or-tombstone
    // arm catches it. Everything else the partition readers raise fails the
    // boot, and the reconciler logs it and retries the partition with backoff.
    #[error(transparent)]
    PartitionRecovery(#[from] PartitionRecoveryError),
    /// Fails the create rather than letting the partition go live without its
    /// first reservation: the failed write arms the group's superblock retry
    /// backoff, and a send arriving inside that window is refused with a
    /// transient the HTTP plane does not replay. `namespace_raw` joins this to
    /// the write's own `iggy.partitions.diag` line, which carries the cause.
    #[error(
        "partition {stream_id}/{topic_id}/{partition_id} (namespace {namespace_raw}) could not \
         claim its first offset reservation"
    )]
    PartitionOffsetReservationClaim {
        stream_id: usize,
        topic_id: usize,
        partition_id: usize,
        namespace_raw: u64,
    },
    /// The partition of a tiered topic found no chain file, and something
    /// below its local front may have left the disk. Boot leaves it unbuilt,
    /// and the reconciler loads it again with what `request` reads from the
    /// store.
    #[error(
        "partition {stream_id}/{topic_id}/{partition_id} found no segment chain, and the offsets \
         {} to {} below its local log wait for the object store",
        request.from,
        request.front.saturating_sub(1)
    )]
    PartitionChainMissing {
        stream_id: usize,
        topic_id: usize,
        partition_id: usize,
        request: Box<StoreViewRequest>,
    },
    /// The loader wrote the chain it rebuilt from the store. Its caller loads
    /// the partition once more over that chain, so recovery checks it by the
    /// rules of any other chain.
    #[error(
        "partition {stream_id}/{topic_id}/{partition_id} rebuilt its segment chain from the \
         object store"
    )]
    PartitionChainRebuilt {
        stream_id: usize,
        topic_id: usize,
        partition_id: usize,
    },
    #[error(
        "the rebuild of the segment chain at {dir} could not read an anchor or write the chain"
    )]
    PartitionChainRebuildIo {
        dir: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error(
        "shard {shard_id} aborted while waiting for shard-0 to broadcast the metadata \
         factory bundle; shard 0 dropped its sender (most likely it failed to recover)"
    )]
    MetadataHandoffAborted { shard_id: u16 },
    #[error(
        "shard 0 aborted before binding listeners with {remaining} peer shard(s) still loading \
         their on-disk partitions; a peer most likely failed during bootstrap (shutdown flag set)"
    )]
    ShardBootstrapBarrierAborted { remaining: usize },
    #[error("failed to parse {context} socket address '{address}'")]
    SocketAddressParse {
        context: &'static str,
        address: String,
        #[source]
        source: std::net::AddrParseError,
    },
    #[error("cluster enabled but no node is configured for replica {replica_id}")]
    ClusterNodeNotFound { replica_id: u8 },
    #[error("server listeners start on shard 0 only, not on shard {shard_id}")]
    ListenersOffShardZero { shard_id: u16 },
    #[error("cluster node count {count} exceeds supported u8 replica count")]
    ClusterReplicaCountTooLarge { count: usize },
    #[error("cluster mode requires --replica-id to identify the current node")]
    MissingReplicaId,
    #[error(transparent)]
    Join(Box<crate::join::JoinError>),
    #[error(transparent)]
    StorageIdentity(#[from] crate::storage_identity::StorageIdentityError),
    #[error(transparent)]
    RetiredNodes(#[from] crate::retired_nodes::RetiredNodesError),
    #[error(transparent)]
    MetadataBootstrap(Box<crate::metadata_bootstrap::MetadataBootstrapFileError>),
    #[error("node {node} cannot restore its role in its durable metadata configuration: {source}")]
    MetadataRole {
        node: u8,
        #[source]
        source: ConfigurationInstallError,
    },
    #[error(
        "node {node} left the metadata group in a confirmed transition and opens no metadata group. Remove it from the cluster or admit it again with an empty data directory"
    )]
    MetadataGroupLeft { node: u8 },
    #[error(
        "node {node} must enter its target metadata configuration at view {view}, and this release enters it only while running. Restart it after a voter of the target serves"
    )]
    MetadataEntryPending { node: u8, view: u32 },
    #[error(
        "node {node} records metadata configuration epoch {epoch} without a bootstrap record and opens no metadata group until it is repaired"
    )]
    MetadataRepairPending { node: u8, epoch: u64 },
    #[error("--lost-voter needs cluster.enabled=true")]
    LostVoterRequiresCluster,
    #[error("--lost-voter is for a voter of the roster, and node {slot} runs as a learner")]
    LostVoterFromLearner { slot: u8 },
    #[error("--lost-voter {node} names no voter of cluster.nodes")]
    LostVoterOutsideRoster { node: u8 },
    #[error("--lost-voter {node} names this node")]
    LostVoterIsSelf { node: u8 },
    #[error(
        "--lost-voter names {lost} of {voters} voters, which leaves fewer than a view-change \
         quorum to elect a primary"
    )]
    LostVotersLeaveNoQuorum { lost: u32, voters: usize },
    #[error(
        "committed metadata places partition {namespace_raw} on node {node}, but the cluster \
         has {nodes} nodes; adding or removing nodes is not supported"
    )]
    PartitionMemberOutsideCluster {
        namespace_raw: u64,
        node: u8,
        nodes: u8,
    },
    #[error(
        "cluster.nodes lists {configured} nodes, and the cluster formed with {formed}. List the nodes it formed with, which keeps the partitions created on them in place"
    )]
    StaticRosterChanged { configured: u8, formed: usize },
    #[error(
        "--replica-id {supplied} was passed with cluster.enabled=false; the WAL would commit \
         under replica {default} which permanently fixes this node's identity. Either set \
         cluster.enabled=true with a matching nodes[] entry, or drop --replica-id"
    )]
    ReplicaIdRequiresCluster { supplied: u8, default: u8 },
    #[error(
        "cluster node for replica {replica_id} is missing ports.{transport}; cluster mode \
         requires an explicit roster port for every enabled transport"
    )]
    ClusterPortMissing {
        transport: &'static str,
        replica_id: u8,
    },
    #[error(
        "Root credentials are required. Set both {username_env} and {password_env}, or use --with-default-root-credentials for local development only."
    )]
    RootCredentialsRequired {
        username_env: &'static str,
        password_env: &'static str,
    },
    #[error("Root initialization was rejected with status {status}")]
    RootInitializationRejected { status: u32 },
    #[error(
        "Metadata journal at {path} has op {op}, operation {operation:?}, client {client}, user_id {user_id}. Expected root CreateUser at op 1 from client 0 and user_id 0. {recovery}",
        recovery = ROOT_BOOTSTRAP_RECOVERY
    )]
    RootBootstrapNotPersisted {
        path: PathBuf,
        op: u64,
        operation: Operation,
        client: u128,
        user_id: u32,
    },
    #[error(
        "Metadata journal at {path} contains complete prepares but no validated op 1. {recovery}",
        recovery = ROOT_BOOTSTRAP_RECOVERY
    )]
    RootBootstrapMissing { path: PathBuf },
    #[error(
        "{provided_env} is set but {missing_env} is not; the root user credentials must be \
         provided as a pair"
    )]
    RootCredentialsIncomplete {
        provided_env: &'static str,
        missing_env: &'static str,
    },
    #[error("{env_name} must be {min}..={max} characters long; got {length}")]
    RootCredentialLength {
        env_name: &'static str,
        length: usize,
        min: usize,
        max: usize,
    },
    #[error("--fresh could not remove the system path at {path}")]
    FreshWipeFailed {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to load {transport} listener credentials")]
    ListenerCredentials {
        transport: &'static str,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to build the HTTP forward client: {reason}")]
    HttpForwardClient { reason: String },
    #[error("failed to construct IggyShard from bootstrap inputs")]
    ShardConstruction(#[source] ShardCtorError),
    #[error("{} shard thread(s) failed: {}", failures.len(), format_shard_failures(failures))]
    ShardJoinFailures { failures: Vec<ShardJoinFailure> },
    /// A panic no shard thread could surface: compio's `spawn` catches task
    /// panics, so a dead listener or connection task leaves every thread
    /// exiting `Ok`. The panic hook records the first one and the join path
    /// fails the exit on it, so an orchestrator does not read the shutdown
    /// as clean.
    #[error("server shut down after a panic: {description}")]
    Panicked { description: String },
    #[error("Failed to list config environment variables")]
    ListConfigEnvVars(#[source] std::io::Error),
    #[error("failed to build the external auth HTTP client: {reason}")]
    ExternalAuthClient { reason: String },
    #[error("tiered storage cannot start: {reason}")]
    TieredStorage { reason: String },
    #[error("tiered storage cannot start: tiered_storage.path {path:?} cannot be read")]
    TieredStoragePath {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error(
        "tiered storage cannot start: tiered_storage.prefix {prefix:?} is not a usable key prefix"
    )]
    TieredStoragePrefix {
        prefix: String,
        #[source]
        source: iggy_object_store::ObjectStoreError,
    },
    #[error("tiered storage cannot start: the object store refused the boot probe of {key:?}")]
    TieredStorageProbe {
        key: String,
        #[source]
        source: iggy_object_store::ObjectStoreError,
    },
    #[error(
        "tiered storage cannot start: the object store ignores a conditional put under \
         {key:?} ({source}), and uploads and partition manifests rely on both conditions. Point tiered_storage.backend ({backend}) and \
         tiered_storage.endpoint at a store that refuses a create over an existing object \
         and a replace of an object whose etag changed: If-None-Match and If-Match on s3, \
         ifGenerationMatch on gcs"
    )]
    TieredStorageConditionalWrites {
        key: String,
        backend: configs::tiered_storage::TieredStorageBackend,
        #[source]
        source: iggy_object_store::ObjectStoreError,
    },
    #[error("tiered storage cannot start: no runtime for the boot probe")]
    TieredStorageProbeRuntime {
        #[source]
        source: std::io::Error,
    },
    #[error(
        "tiered storage cannot start: the {source_name} of {subject} handed out no credentials"
    )]
    TieredStorageCredentials {
        subject: String,
        source_name: &'static str,
        #[source]
        source: iggy_object_store::credentials::CredentialError,
    },
    #[error("tiered storage cannot start: the credentials refresher of {subject}")]
    TieredStorageCredentialsThread {
        subject: String,
        #[source]
        source: std::io::Error,
    },
    #[error("tiered storage cannot start: the gcs backend has no access token")]
    TieredStorageGcsKeyFile {
        #[source]
        source: iggy_object_store::gcs::credentials::KeyFileError,
    },
    #[error("geo peer {origin:?} can never be read: {reason}")]
    GeoPeer { origin: String, reason: String },
    #[error("the copy of geo peer {origin:?} can never be kept: {reason}")]
    GeoPeerCopy { origin: String, reason: String },
    #[error("the resolver of the geo peers' links cannot start")]
    GeoLinkResolver {
        #[source]
        source: std::io::Error,
    },
}

/// A storage format marker as a refusal prints it, `None` for no marker
/// file. A marker file can hold any bytes, so they print lossy and escaped:
/// no control byte reaches the terminal of the operator.
struct StorageMarkerText<'a>(Option<&'a [u8]>);

impl fmt::Display for StorageMarkerText<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(marker) => write!(formatter, "{:?}", String::from_utf8_lossy(marker)),
            None => formatter.write_str("absent"),
        }
    }
}

/// Per-shard outcome captured by [`crate::boot::ShardHandles::join_all`]
/// when a shard either returned `Err` or panicked.
///
/// Bundled into [`ServerError::ShardJoinFailures`] so the operator sees
/// every failing shard rather than only the first one, which previously
/// lived in the trace log alone.
#[derive(Debug)]
pub struct ShardJoinFailure {
    pub shard_id: u16,
    pub kind: ShardJoinFailureKind,
}

#[derive(Debug)]
pub enum ShardJoinFailureKind {
    Error(Box<ServerError>),
    Panic {
        message: String,
    },
    /// The shard thread never finished inside `shutdown_join_timeout`
    /// and was abandoned so process exit is not blocked forever.
    Wedged {
        waited: std::time::Duration,
    },
}

fn format_shard_failures(failures: &[ShardJoinFailure]) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    for (idx, failure) in failures.iter().enumerate() {
        if idx > 0 {
            out.push_str("; ");
        }
        match &failure.kind {
            ShardJoinFailureKind::Error(err) => {
                // The process prints only this error's own source chain, so each
                // shard's cause has to be inlined or the operator never sees it.
                let _ = write!(out, "shard {} -> {err}", failure.shard_id);
                let mut source = err.source();
                while let Some(cause) = source {
                    let _ = write!(out, ": {cause}");
                    source = cause.source();
                }
            }
            ShardJoinFailureKind::Panic { message } => {
                let _ = write!(out, "shard {} panicked: {message}", failure.shard_id);
            }
            ShardJoinFailureKind::Wedged { waited } => {
                let _ = write!(
                    out,
                    "shard {} wedged: thread still running after {waited:?}, abandoned",
                    failure.shard_id
                );
            }
        }
    }
    out
}

impl From<iggy_common::IggyError> for ServerError {
    fn from(source: iggy_common::IggyError) -> Self {
        Self::Iggy(Box::new(source))
    }
}

impl From<crate::join::JoinError> for ServerError {
    fn from(source: crate::join::JoinError) -> Self {
        Self::Join(Box::new(source))
    }
}

impl From<crate::metadata_bootstrap::MetadataBootstrapFileError> for ServerError {
    fn from(source: crate::metadata_bootstrap::MetadataBootstrapFileError) -> Self {
        Self::MetadataBootstrap(Box::new(source))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shard_join_failures_display_aggregates_all_entries() {
        let failures = vec![
            ShardJoinFailure {
                shard_id: 0,
                kind: ShardJoinFailureKind::Error(Box::new(ServerError::MissingReplicaId)),
            },
            ShardJoinFailure {
                shard_id: 2,
                kind: ShardJoinFailureKind::Panic {
                    message: "boom".to_string(),
                },
            },
        ];
        let rendered = ServerError::ShardJoinFailures { failures }.to_string();
        assert!(
            rendered.starts_with("2 shard thread(s) failed:"),
            "expected count prefix, got {rendered}"
        );
        assert!(
            rendered.contains("shard 0 ->"),
            "shard 0 entry missing: {rendered}"
        );
        assert!(
            rendered.contains("shard 2 panicked: boom"),
            "shard 2 panic entry missing: {rendered}"
        );
    }

    #[test]
    fn given_shard_error_with_a_source_when_rendering_join_failures_should_inline_the_cause() {
        let failures = vec![ShardJoinFailure {
            shard_id: 0,
            kind: ShardJoinFailureKind::Error(Box::new(ServerError::ListConfigEnvVars(
                std::io::Error::other("refusing to truncate"),
            ))),
        }];

        let rendered = ServerError::ShardJoinFailures { failures }.to_string();

        assert!(
            rendered.contains(
                "shard 0 -> Failed to list config environment variables: refusing to truncate"
            ),
            "source chain missing: {rendered}"
        );
    }
}
