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
use consensus::{ConfigurationError, ConfigurationInstallError, VsrStateError};
use iggy_binary_protocol::Operation;
use iggy_common::IggyError;
use metadata::impls::recovery::RecoveryError;
use partitions::{
    PartitionRecoveryError, PartitionRecoveryRefusal, SegmentInspectionError, SkippedOffsets,
    StoreViewRequest,
};
use server_common::log::LogError;
use server_common::sharding::IggyNamespace;
use shard::ShardCtorError;
use std::error::Error as _;
use std::fmt;
use std::io;
use std::path::PathBuf;
use thiserror::Error;

const ROOT_BOOTSTRAP_RECOVERY: &str = "Restore a compatible data directory containing metadata/snapshot.bin, or use --fresh to delete local data. In multi-node clusters, use --fresh on at most one replica at a time while the others hold quorum.";

/// An error of the server process.
///
/// A boot or config check, a shard thread, a partition load or the tiered
/// storage setup returns it. `main` prints it with its source chain and exits
/// non-zero. The reconciler logs a partition load error and loads the
/// partition again later.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ServerError {
    /// The streams volume failed the configured I/O mode's startup check.
    #[error("partition disk I/O probe failed: {0}")]
    DiskIoProbe(#[source] std::io::Error),
    /// Boot found a data directory in a storage format this build does not take:
    /// the marker file names another format, or files lie there without a marker.
    #[error(
        "storage at {path} does not match this build's storage format: found marker {}, this build expects {}; startup refused without modifying data. No in-place upgrade of this storage is supported",
        StorageMarkerText(.found.as_deref()),
        StorageMarkerText(Some(*.expected))
    )]
    UnsupportedStorage {
        /// The marker file, or the data directory when it holds no marker file.
        path: PathBuf,
        /// The first bytes of the marker file. `None` for a directory that
        /// holds files and no marker file.
        found: Option<Vec<u8>>,
        /// The marker of this build.
        expected: &'static [u8],
    },
    /// Boot could not read or write the storage format marker, or list the
    /// data directory.
    #[error("cannot validate or publish the storage format at {path}: {source}")]
    StorageFormatIo {
        /// The file or directory that failed.
        path: PathBuf,
        /// The error of the file or directory operation.
        #[source]
        source: std::io::Error,
    },
    /// Preflight found no storage format marker.
    #[error("local storage preflight requires an existing marked data directory at {path}")]
    StoragePreflightUnmarked {
        /// The configured data directory.
        path: PathBuf,
    },
    /// Preflight could not determine how much space is available.
    #[error("local storage preflight cannot read filesystem capacity at {path}: {source}")]
    StoragePreflightCapacity {
        /// The directory whose filesystem was queried.
        path: PathBuf,
        /// The filesystem error.
        #[source]
        source: std::io::Error,
    },
    /// The local disk does not match the replica's committed disk binding.
    #[error(
        "local storage preflight at {path} found disk {found} in replica slot {node}, but metadata binds slot {node} to {expected}"
    )]
    StoragePreflightDiskBinding {
        /// The local data directory.
        path: PathBuf,
        /// The replica slot under inspection.
        node: u8,
        /// The disk incarnation recorded in cluster metadata.
        expected: iggy_common::StorageIncarnation,
        /// The incarnation read from the local disk.
        found: iggy_common::StorageIncarnation,
    },
    /// Committed metadata retired the local disk from its replica slot.
    #[error(
        "local storage preflight at {path} found disk {disk} in replica slot {node}, which metadata operation {operation_id} retired from slot {node}: {reason}. Keep this disk offline and admit a new empty disk or follow the lost voter retirement procedure"
    )]
    StoragePreflightDiskRetired {
        /// The local data directory.
        path: PathBuf,
        /// The replica slot under inspection.
        node: u8,
        /// The incarnation read from the local disk.
        disk: iggy_common::StorageIncarnation,
        /// The metadata operation that retired the disk.
        operation_id: u64,
        /// How the operation retired the disk.
        reason: &'static str,
    },
    /// The placement was pruned, but the original admission records the release.
    #[error(
        "local storage preflight at {path} found disk {disk} in replica slot {node}, retired at metadata op {retired_at}, admitted by operation {admission_id}. Keep this disk offline and admit a new empty disk or follow the lost voter retirement procedure"
    )]
    StoragePreflightReleasedAdmission {
        /// The local data directory.
        path: PathBuf,
        /// The replica slot under inspection.
        node: u8,
        /// The incarnation read from the local disk.
        disk: iggy_common::StorageIncarnation,
        /// The committed metadata position that released this admission.
        retired_at: u64,
        /// The identifier for looking up the original admission.
        admission_id: u64,
    },
    /// Both histories were pruned. The cluster still knows that the slot
    /// released the disk.
    #[error(
        "local storage preflight at {path} found disk {disk}, which replica slot {node} released for good. Keep this disk offline and admit a new empty disk or follow the lost voter retirement procedure"
    )]
    StoragePreflightReleasedDisk {
        /// The local data directory.
        path: PathBuf,
        /// The replica slot under inspection.
        node: u8,
        /// The incarnation read from the local disk.
        disk: iggy_common::StorageIncarnation,
    },
    /// Partition copies assigned to the local replica that boot cannot serve as they are.
    #[error("local storage preflight refused {refusals}")]
    StoragePreflightPartitions {
        /// Every refused copy and why.
        refusals: PartitionRefusals,
    },
    /// Neither the checkpoint nor the committed WAL supplied a cluster identity.
    #[error(
        "local storage preflight requires the cluster identity from the metadata checkpoint or committed WAL to verify the configured filesystem store"
    )]
    StoragePreflightStoreCheckpoint,
    /// The filesystem store did not answer the identity check in time.
    #[error("local storage preflight timed out reading the filesystem store identity at {key}")]
    StoragePreflightStoreTimeout {
        /// The store's identity object key.
        key: String,
    },
    /// Preflight could not read the filesystem store's identity.
    #[error(
        "local storage preflight could not read the filesystem store identity at {key}: {source}"
    )]
    StoragePreflightStoreRead {
        /// The store's identity object key.
        key: String,
        /// The error returned by the store.
        #[source]
        source: iggy_object_store::ObjectStoreError,
    },
    /// The filesystem store has no valid claim for this cluster.
    #[error(
        "local storage preflight could not verify the filesystem store identity at {key}: {reason}"
    )]
    StoragePreflightStoreIdentity {
        /// The store's identity object key.
        key: String,
        /// Why the claim could not be verified.
        reason: &'static str,
    },
    /// An `IggyError` of a step of boot or of a partition load, such as a file
    /// sync.
    #[error(transparent)]
    Iggy(Box<iggy_common::IggyError>),
    /// The shared memory link for clients on this host cannot start.
    #[cfg(target_os = "linux")]
    #[error(transparent)]
    Ipc(#[from] crate::boot::ipc::error::IpcBootError),
    /// Boot cannot open the key of an encrypted stream with the server keys of
    /// this node, and metadata catch-up cannot fix it: the node runs alone, takes
    /// no stream keys, or the stream holds no wrapped key.
    #[error(
        "stream {stream_id} is encrypted under server keys with fingerprints [{stored_kek_fingerprints}], this node holds [{node_kek_fingerprints}]: {source}. Configure the key the stream was wrapped with as the encryption key or as a previous key"
    )]
    StreamKeyUnavailable {
        /// The stream whose key does not open.
        stream_id: usize,
        /// Comma-separated fingerprints of the server keys that wrapped the stream
        /// key.
        stored_kek_fingerprints: String,
        /// Comma-separated fingerprints of the server keys of this node.
        node_kek_fingerprints: String,
        /// Why the key does not open.
        #[source]
        source: Box<iggy_common::IggyError>,
    },
    /// Boot found a topic whose critical options this build cannot read.
    #[error(
        "topic {topic_id} of stream {stream_id} holds critical options this build cannot read: {source}. Run a build that understands them"
    )]
    TopicOptionsUnavailable {
        /// The stream that holds the topic.
        stream_id: usize,
        /// The topic whose critical options this build cannot read.
        topic_id: usize,
        /// Why the options check refused them.
        #[source]
        source: Box<iggy_common::IggyError>,
    },
    /// The migration attestation key could not be loaded.
    #[error(transparent)]
    AttestationKey(#[from] AttestationKeyError),
    /// A partition load could not register the state machines of the partition.
    #[error("cannot register the partition state machines")]
    PartitionStateMachines(#[source] partitions::state_machine::RegistrationError),
    /// The server config could not be loaded or failed validation.
    #[error("failed to load server config")]
    Config(#[source] configs::ConfigurationError),
    /// `sharding.cpu_allocation` could not be turned into shard assignments.
    #[error("failed to allocate shards from sharding.cpu_allocation")]
    ShardAllocator(#[source] ShardingError),
    /// Boot cannot lay out the replica links that
    /// `cluster.coordinator.replica_connections_per_peer` asks for on this node.
    #[error("cluster.coordinator.replica_connections_per_peer cannot run on this node")]
    ReplicaLinkLayout(#[source] message_bus::LinkLayoutError),
    /// A shard thread could not pin itself to its CPU set.
    #[error("failed to bind shard {shard_id} to its CPU set")]
    CpuAffinityFailed {
        /// The shard that failed.
        shard_id: u16,
        /// The error of the CPU pinning.
        #[source]
        source: ShardingError,
    },
    /// A shard thread could not bind its memory to its NUMA node.
    #[error("failed to bind shard {shard_id} memory to its NUMA node")]
    MemoryAffinityFailed {
        /// The shard that failed.
        shard_id: u16,
        /// The error of the NUMA binding.
        #[source]
        source: ShardingError,
    },
    /// Boot could not spawn the OS thread of a shard.
    #[error("failed to spawn OS thread for shard {shard_id}")]
    ShardSpawnFailed {
        /// The shard whose thread did not start.
        shard_id: u16,
        /// The error of the thread spawn.
        #[source]
        source: std::io::Error,
    },
    /// The replica name resolver could not start its workers.
    #[error("failed to start the replica DNS resolver: {0}")]
    ReplicaResolver(#[source] std::io::Error),
    /// Boot could not spawn the thread that samples system stats.
    #[error("failed to spawn the system stats sampler: {source}")]
    SystemStatsSamplerSpawnFailed {
        /// The error of the thread spawn.
        #[source]
        source: std::io::Error,
    },
    // `{source}` is deliberately part of the Display text: the shard-join
    // failure report and `%error` log fields print Display only, and the
    // source carries the io_uring remediation folded in by
    // `server_common::diagnostics::enrich_runtime_create_error`.
    /// A shard thread could not create its `io_uring` runtime.
    #[error("failed to create io_uring runtime for shard {shard_id}: {source}")]
    ShardRuntimeCreateFailed {
        /// The shard that failed.
        shard_id: u16,
        /// The error of the runtime, with the `io_uring` remediation folded in.
        #[source]
        source: std::io::Error,
    },
    /// The runtime that loads the config and prepares the data directory
    /// before the shards start could not be created. The troubleshooting page
    /// of the docs quotes this text, `{source}` included.
    #[error("Cannot create server bootstrap executor: {source}")]
    BootstrapRuntimeCreateFailed {
        /// The error of the runtime, with the `io_uring` remediation folded in.
        #[source]
        source: std::io::Error,
    },
    /// The shard allocator produced no shard.
    #[error(
        "shard allocator produced zero shards; server must run at least one \
         shard (check [sharding] cpu_allocation)"
    )]
    ShardsCountZero,
    /// The shard allocator produced more shards than a `u16` shard id can name
    /// below the `OWNER_NONE` sentinel.
    #[error(
        "computed shards_count = {count} exceeds the maximum of {} shards per \
         server; shard ids must fit in u16 and stay below the OWNER_NONE \
         sentinel",
        message_bus::OWNER_NONE - 1
    )]
    ShardsCountOverflow {
        /// The number of shards the allocator produced.
        count: usize,
    },
    /// The message pump of a shard was cancelled or panicked during shutdown,
    /// instead of draining.
    #[error(
        "shard {shard_id} message pump died instead of draining ({reason}); \
         committed journal tail may not have flushed"
    )]
    ShardPumpDied {
        /// The shard whose pump died.
        shard_id: u16,
        /// Why the pump stopped: it was cancelled, or it panicked, with the panic
        /// message when there is one.
        reason: String,
    },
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
        /// The shard whose pump stopped.
        shard_id: u16,
        /// The partition as a packed `IggyNamespace` value.
        namespace_raw: u64,
        /// The op the partition could not commit.
        op: u64,
    },
    /// The message pump of a shard did not drain within
    /// `sharding.shutdown_drain_timeout`.
    #[error(
        "shard {shard_id} message pump did not drain within {timeout:?}. \
         Committed journal tail may not have flushed"
    )]
    ShardPumpDrainTimedOut {
        /// The shard whose pump did not drain.
        shard_id: u16,
        /// The drain budget that ran out.
        timeout: std::time::Duration,
    },
    /// `sharding.inbox_capacity` is zero or above its maximum.
    #[error("sharding.inbox_capacity must be in 1..={max}; got {value}")]
    InvalidInboxCapacity {
        /// The configured capacity.
        value: usize,
        /// The largest capacity allowed.
        max: usize,
    },
    /// `sharding.reply_inbox_capacity` is zero or above its maximum.
    #[error("sharding.reply_inbox_capacity must be in 1..={max}; got {value}")]
    InvalidReplyInboxCapacity {
        /// The configured capacity.
        value: usize,
        /// The largest capacity allowed.
        max: usize,
    },
    /// `sharding.poll_completion_capacity` is zero or above its maximum.
    #[error("sharding.poll_completion_capacity must be in 1..={max}; got {value}")]
    InvalidPollCompletionCapacity {
        /// The configured capacity.
        value: usize,
        /// The largest capacity allowed.
        max: usize,
    },
    /// The partition I/O limits of `[sharding]` are out of range.
    #[error(transparent)]
    InvalidPartitionIoLimits(#[from] shard::PartitionIoLimitsError),
    /// `sharding.shutdown_drain_timeout` is zero or above its maximum.
    #[error("sharding.shutdown_drain_timeout must be in (0, {max:?}]; got {value:?}")]
    InvalidShutdownDrainTimeout {
        /// The configured timeout.
        value: std::time::Duration,
        /// The longest timeout allowed.
        max: std::time::Duration,
    },
    /// `sharding.shutdown_poll_interval` is zero or above its maximum.
    #[error("sharding.shutdown_poll_interval must be in (0, {max:?}]; got {value:?}")]
    InvalidShutdownPollInterval {
        /// The configured interval.
        value: std::time::Duration,
        /// The longest interval allowed.
        max: std::time::Duration,
    },
    /// `sharding.shutdown_poll_interval` is longer than
    /// `sharding.shutdown_drain_timeout`, so a shard could miss the shutdown flag
    /// for the whole drain.
    #[error(
        "sharding.shutdown_poll_interval ({poll:?}) must be <= \
         shutdown_drain_timeout ({drain:?})"
    )]
    ShutdownPollExceedsDrain {
        /// The configured poll interval.
        poll: std::time::Duration,
        /// The configured drain timeout.
        drain: std::time::Duration,
    },
    /// `sharding.shutdown_primary_handoff_timeout` is above its maximum.
    #[error("sharding.shutdown_primary_handoff_timeout must be <= {max:?}; got {value:?}")]
    InvalidShutdownPrimaryHandoffTimeout {
        /// The configured timeout.
        value: std::time::Duration,
        /// The longest timeout allowed.
        max: std::time::Duration,
    },
    /// `sharding.shutdown_join_timeout` is above its maximum.
    #[error("sharding.shutdown_join_timeout must be <= {max:?}; got {value:?}")]
    InvalidShutdownJoinTimeout {
        /// The configured timeout.
        value: std::time::Duration,
        /// The longest timeout allowed.
        max: std::time::Duration,
    },
    /// `sharding.shutdown_join_timeout` is shorter than
    /// `sharding.shutdown_drain_timeout`, so the join would abandon shards that
    /// still drain.
    #[error(
        "sharding.shutdown_join_timeout ({join:?}) must be >= \
         shutdown_drain_timeout ({drain:?})"
    )]
    ShutdownJoinBelowDrain {
        /// The configured join timeout.
        join: std::time::Duration,
        /// The configured drain timeout.
        drain: std::time::Duration,
    },
    /// `sharding.reconcile_periodic_interval` is zero or above its maximum.
    #[error(
        "sharding.reconcile_periodic_interval must be in (0, {max:?}]; got {value:?}. \
         Note that \"0\", \"none\", \"unlimited\", and \"disabled\" all parse to zero"
    )]
    InvalidReconcilePeriodicInterval {
        /// The configured interval.
        value: std::time::Duration,
        /// The longest interval allowed.
        max: std::time::Duration,
    },
    /// Boot could not serialize the config it runs with to TOML.
    #[error("failed to serialize current server config")]
    CurrentConfigSerialize(#[source] toml::ser::Error),
    /// Boot could not write the file with the config it runs with.
    #[error("failed to write current server config at {path}")]
    CurrentConfigWrite {
        /// The file that could not be written.
        path: String,
        /// The error of the open, write or sync.
        #[source]
        source: std::io::Error,
    },
    /// The logging of the server could not start.
    #[error("failed to initialize server logging")]
    Logging(#[source] LogError),
    /// Boot could not read the metadata snapshot or journal.
    #[error("failed to recover metadata snapshot and journal")]
    MetadataRecovery(#[source] RecoveryError),
    /// A partition load could not open, read or write the partition superblock.
    #[error("failed to open partition superblock at {dir}")]
    PartitionSuperblockIo {
        /// The partition directory.
        dir: PathBuf,
        /// The error of the open, read or write.
        #[source]
        source: std::io::Error,
    },
    /// A partition load could not recover the prepare WAL of the partition.
    #[error("failed to recover partition prepare WAL at {dir}: {source}")]
    PartitionPrepareWalIo {
        /// The partition directory.
        dir: PathBuf,
        /// The error of the WAL recovery, or an `InvalidData` error when a
        /// restarted single-replica partition has no published WAL frontier.
        #[source]
        source: std::io::Error,
    },
    /// The pending partition history marker could not be read.
    #[error("cannot read history.pending in {dir}")]
    PartitionHistoryIo {
        /// Directory containing the history record.
        dir: PathBuf,
        /// The underlying read failure.
        #[source]
        source: std::io::Error,
    },
    /// A partition load could not read or write the record of the revision
    /// that created the partition directory.
    #[error("failed to read or write the created revision of partition directory {dir}: {source}")]
    PartitionCreatedRevisionIo {
        /// The partition directory.
        dir: PathBuf,
        /// The error of the file operation, or an `InvalidData` error when the
        /// record belongs to a newer metadata incarnation.
        #[source]
        source: std::io::Error,
    },
    /// A partition load could not read or write the storage revision or birth
    /// record of the partition.
    #[error("cannot read or write the partition storage revision at {path}: {source}")]
    PartitionStorageRevisionIo {
        /// The record file.
        path: PathBuf,
        /// The error of the read or write, or an `InvalidData` error for a
        /// record of the wrong length, magic or checksum.
        #[source]
        source: std::io::Error,
    },
    /// A partition load could not read or write the session retirement fence of
    /// the partition.
    #[error("failed to read or write partition retirement fence at {dir}: {source}")]
    PartitionRetirementFenceIo {
        /// The partition directory.
        dir: PathBuf,
        /// The error of the read, the directory creation or the write.
        #[source]
        source: std::io::Error,
    },
    /// A partition load found the incarnation fenced for session retirement on
    /// disk, and refuses to serve it.
    #[error(
        "partition {namespace_raw} incarnation {created_revision} is durably fenced for session retirement"
    )]
    PartitionRetirementFenced {
        /// The partition as a packed `IggyNamespace` value.
        namespace_raw: u64,
        /// The metadata revision that created the incarnation.
        created_revision: u64,
    },
    /// A partition load found an incarnation that only this node stores, with
    /// no record of it in storage that began after the incarnation was created.
    /// The load refuses to serve it from offset 0.
    #[error(
        "partition {namespace_raw} incarnation {created_revision} is stored only on this node, \
         and this node's storage began after it was created without any record of it: \
         refusing to serve it from offset 0; delete and recreate the topic to accept the loss"
    )]
    PartitionLostWithStorage {
        /// The partition as a packed `IggyNamespace` value.
        namespace_raw: u64,
        /// The metadata revision that created the incarnation.
        created_revision: u64,
    },
    // Quarantines the one partition rather than treating the group as fresh or
    // reading through to a superseded view: mirrors the metadata plane's
    // `RecoveryError::SuperblockUnreadable` policy, minus the boot refusal,
    // because one unreadable partition directory must not strand every healthy
    // group on the shard.
    /// A partition load found a superblock with a format version this build
    /// does not know.
    #[error(
        "partition superblock at {dir} is present but its format version \
         {version} is unrecognized by this build (a downgrade, or a corrupt \
         version field)"
    )]
    PartitionSuperblockVersionUnknown {
        /// The partition directory.
        dir: PathBuf,
        /// The format version the superblock holds.
        version: u16,
    },
    /// A partition load found a superblock copy whose checksum fails, so the
    /// latest generation is unknown.
    #[error(
        "partition superblock at {dir} is present but a copy holds bytes that \
         do not verify (bit-rot or a checksum failure), so its latest \
         generation cannot be established"
    )]
    PartitionSuperblockUnverifiable {
        /// The partition directory.
        dir: PathBuf,
    },
    /// A partition load found a superblock whose checksum passes and whose
    /// content does not decode.
    #[error("partition superblock at {dir} was checksum-clean but did not decode")]
    PartitionSuperblockUndecodable {
        /// The partition directory.
        dir: PathBuf,
        /// Why the content does not decode.
        #[source]
        source: VsrStateError,
    },
    /// A partition load found a superblock of another cluster, node or
    /// partition.
    #[error(
        "partition superblock at {dir} belongs to a different {field}: expected \
         {expected}, found {found}; a copied or misplaced data directory, or the \
         cluster was resized without reconfiguration"
    )]
    PartitionSuperblockIdentityMismatch {
        /// The partition directory.
        dir: PathBuf,
        /// The identity field that differs.
        field: metadata::IdentityField,
        /// The value this node expects.
        expected: u128,
        /// The value the superblock holds.
        found: u128,
    },
    /// A partition load could not install the committed configuration of the
    /// partition.
    #[error("partition {namespace_raw} cannot run its committed configuration: {source}")]
    PartitionConfiguration {
        /// The partition as a packed `IggyNamespace` value.
        namespace_raw: u64,
        /// The error of the install.
        source: ConfigurationInstallError,
    },
    /// A partition load found a superblock whose views fall below the view in
    /// which the partition was created.
    #[error(
        "partition superblock at {dir} falls below committed creation view {created_view}: \
         view {view}, log_view {log_view} (written by an older server, or left behind by a \
         deleted partition with the same ids)"
    )]
    PartitionViewBelowCreation {
        /// The partition directory.
        dir: PathBuf,
        /// The view the superblock holds.
        view: u32,
        /// The log view the superblock holds.
        log_view: u32,
        /// The committed view in which the partition was created.
        created_view: u32,
    },
    /// A partition load found a WAL certificate whose log view falls below the
    /// view in which the partition was created.
    #[error(
        "partition WAL certificate at {dir} falls below committed creation view {created_view}: \
         log_view {log_view} (written by an older server)"
    )]
    PartitionWalViewBelowCreation {
        /// The partition directory.
        dir: PathBuf,
        /// The log view of the WAL certificate.
        log_view: u32,
        /// The committed view in which the partition was created.
        created_view: u32,
    },
    // Only the `Refused` shape is per-partition: the loader's fence-or-tombstone
    // arm catches it. Everything else the partition readers raise fails the
    // boot, and the reconciler logs it and retries the partition with backoff.
    /// A partition reader refused the stored state of the partition.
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
        /// The stream of the partition.
        stream_id: usize,
        /// The topic of the partition.
        topic_id: usize,
        /// The partition that could not claim its reservation.
        partition_id: usize,
        /// The partition as a packed `IggyNamespace` value.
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
        /// The stream of the partition.
        stream_id: usize,
        /// The topic of the partition.
        topic_id: usize,
        /// The partition without a chain file.
        partition_id: usize,
        /// The read of the store view that the reconciler sends before it loads the
        /// partition again.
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
        /// The stream of the partition.
        stream_id: usize,
        /// The topic of the partition.
        topic_id: usize,
        /// The partition whose chain was rebuilt.
        partition_id: usize,
    },
    /// The rebuild of a segment chain from the object store could not read an
    /// anchor or write the chain.
    #[error(
        "the rebuild of the segment chain at {dir} could not read an anchor or write the chain"
    )]
    PartitionChainRebuildIo {
        /// The partition directory.
        dir: PathBuf,
        /// The error of the anchor read or of the chain write.
        #[source]
        source: std::io::Error,
    },
    /// A peer shard stopped waiting for the metadata bundle of shard 0: shard 0
    /// dropped its sender, or the shutdown flag was set.
    #[error(
        "shard {shard_id} aborted while waiting for shard-0 to broadcast the metadata \
         factory bundle; shard 0 dropped its sender (most likely it failed to recover)"
    )]
    MetadataHandoffAborted {
        /// The shard that stopped waiting.
        shard_id: u16,
    },
    /// Shard 0 stopped waiting for its peer shards to load their partitions:
    /// a peer dropped its sender, or the shutdown flag was set.
    #[error(
        "shard 0 aborted before binding listeners with {remaining} peer shard(s) still loading \
         their on-disk partitions; a peer most likely failed during bootstrap (shutdown flag set)"
    )]
    ShardBootstrapBarrierAborted {
        /// The number of peer shards that had not reported.
        remaining: usize,
    },
    /// A configured socket address does not parse.
    #[error("failed to parse {context} socket address '{address}'")]
    SocketAddressParse {
        /// The config key of the address.
        context: &'static str,
        /// The address text.
        address: String,
        /// Why the address does not parse.
        #[source]
        source: std::net::AddrParseError,
    },
    /// Cluster mode is on, and `cluster.nodes` has no entry for the replica id.
    #[error("cluster enabled but no node is configured for replica {replica_id}")]
    ClusterNodeNotFound {
        /// The replica id without an entry.
        replica_id: u8,
    },
    /// A shard other than shard 0 tried to start the listeners.
    #[error("server listeners start on shard 0 only, not on shard {shard_id}")]
    ListenersOffShardZero {
        /// The shard that tried.
        shard_id: u16,
    },
    /// `cluster.nodes` lists more nodes than a `u8` replica id can name.
    #[error("cluster node count {count} exceeds supported u8 replica count")]
    ClusterReplicaCountTooLarge {
        /// The number of configured nodes.
        count: usize,
    },
    /// Cluster mode is on, and no `--replica-id` names this node.
    #[error("cluster mode requires --replica-id to identify the current node")]
    MissingReplicaId,
    /// The join of this node to the cluster failed, or its join config or join
    /// record does not fit.
    #[error(transparent)]
    Join(Box<crate::join::JoinError>),
    /// The storage identity of the data directory cannot be read or written, does
    /// not verify, or names another cluster or node.
    #[error(transparent)]
    StorageIdentity(#[from] crate::storage_identity::StorageIdentityError),
    /// The record of retired voters cannot be read or written, does not verify,
    /// or is full.
    #[error(transparent)]
    RetiredNodes(#[from] crate::retired_nodes::RetiredNodesError),
    /// The metadata bootstrap record cannot be read or written, does not
    /// verify, or would move back.
    #[error(transparent)]
    MetadataBootstrap(Box<crate::metadata_bootstrap::MetadataBootstrapFileError>),
    /// Boot cannot restore the voter role of this node in its durable metadata
    /// configuration.
    #[error("node {node} cannot restore its role in its durable metadata configuration: {source}")]
    MetadataRole {
        /// The replica id of this node.
        node: u8,
        /// The error of the restore.
        #[source]
        source: ConfigurationInstallError,
    },
    /// Boot found that this node left the metadata group in a confirmed
    /// transition.
    #[error(
        "node {node} left the metadata group in a confirmed transition and opens no metadata group. Remove it from the cluster or admit it again with an empty data directory"
    )]
    MetadataGroupLeft {
        /// The replica id of this node.
        node: u8,
    },
    /// Boot found that this node must still enter its target metadata
    /// configuration, which it does only while it runs.
    #[error(
        "node {node} must enter its target metadata configuration at view {view}, and this release enters it only while running. Restart it after a voter of the target serves"
    )]
    MetadataEntryPending {
        /// The replica id of this node.
        node: u8,
        /// The view at which this node enters the target configuration.
        view: u32,
    },
    /// Boot found a metadata configuration epoch without a bootstrap record.
    #[error(
        "node {node} records metadata configuration epoch {epoch} without a bootstrap record and opens no metadata group until it is repaired"
    )]
    MetadataRepairPending {
        /// The replica id of this node.
        node: u8,
        /// The configuration epoch on record.
        epoch: u64,
    },
    /// `--lost-voter` was passed with `cluster.enabled=false`.
    #[error("--lost-voter needs cluster.enabled=true")]
    LostVoterRequiresCluster,
    /// `--lost-voter` was passed to a node that runs as a learner.
    #[error("--lost-voter is for a voter of the roster, and node {slot} runs as a learner")]
    LostVoterFromLearner {
        /// The replica id of this node.
        slot: u8,
    },
    /// `--lost-voter` names a node that is no voter of `cluster.nodes`.
    #[error("--lost-voter {node} names no voter of cluster.nodes")]
    LostVoterOutsideRoster {
        /// The named node.
        node: u8,
    },
    /// `--lost-voter` names this node.
    #[error("--lost-voter {node} names this node")]
    LostVoterIsSelf {
        /// The named node.
        node: u8,
    },
    /// `--lost-voter` names so many voters that the rest cannot form a
    /// view-change quorum.
    #[error(
        "--lost-voter names {lost} of {voters} voters, which leaves fewer than a view-change \
         quorum to elect a primary"
    )]
    LostVotersLeaveNoQuorum {
        /// The number of named voters.
        lost: u32,
        /// The number of voters in the roster.
        voters: usize,
    },
    /// Recovered metadata places a partition on a node outside `cluster.nodes`.
    #[error(
        "committed metadata places partition {namespace_raw} on node {node}, but the cluster \
         has {nodes} nodes; adding or removing nodes is not supported"
    )]
    PartitionMemberOutsideCluster {
        /// The partition as a packed `IggyNamespace` value.
        namespace_raw: u64,
        /// The replica id the metadata names.
        node: u8,
        /// The number of configured nodes.
        nodes: u8,
    },
    /// Recovered metadata records a roster size other than the count of
    /// `cluster.nodes`.
    #[error(
        "cluster.nodes lists {configured} nodes, and the cluster formed with {formed}. List the nodes it formed with, which keeps the partitions created on them in place"
    )]
    StaticRosterChanged {
        /// The number of nodes in `cluster.nodes`.
        configured: u8,
        /// The number of nodes the cluster formed with.
        formed: usize,
    },
    /// `--replica-id` names a replica other than the single-node default while
    /// `cluster.enabled=false`.
    #[error(
        "--replica-id {supplied} was passed with cluster.enabled=false; the WAL would commit \
         under replica {default} which permanently fixes this node's identity. Either set \
         cluster.enabled=true with a matching nodes[] entry, or drop --replica-id"
    )]
    ReplicaIdRequiresCluster {
        /// The replica id passed with `--replica-id`.
        supplied: u8,
        /// The replica id of a single node.
        default: u8,
    },
    /// The `cluster.nodes` entry of a replica has no port for an enabled
    /// transport.
    #[error(
        "cluster node for replica {replica_id} is missing ports.{transport}; cluster mode \
         requires an explicit roster port for every enabled transport"
    )]
    ClusterPortMissing {
        /// The transport whose port is missing.
        transport: &'static str,
        /// The replica id of the entry.
        replica_id: u8,
    },
    /// This node must create the root user, and neither root credential
    /// environment variable is set: a single node without a stored root user
    /// at boot, or a caught-up primary of a one-replica group that must create
    /// it.
    #[error(
        "Root credentials are required. Set both {username_env} and {password_env}, or use --with-default-root-credentials for local development only."
    )]
    RootCredentialsRequired {
        /// The environment variable of the root username.
        username_env: &'static str,
        /// The environment variable of the root password.
        password_env: &'static str,
    },
    /// The commit of the root user creation returned an error status.
    #[error("Root initialization was rejected with status {status}")]
    RootInitializationRejected {
        /// The status of the commit reply.
        status: u32,
    },
    /// The first prepare of the metadata journal is not the root user creation.
    #[error(
        "Metadata journal at {path} has op {op}, operation {operation:?}, client {client}, user_id {user_id}. Expected root CreateUser at op 1 from client 0 and user_id 0. {recovery}",
        recovery = ROOT_BOOTSTRAP_RECOVERY
    )]
    RootBootstrapNotPersisted {
        /// The metadata journal file.
        path: PathBuf,
        /// The op of the first prepare.
        op: u64,
        /// The operation of the first prepare.
        operation: Operation,
        /// The client id of the first prepare.
        client: u128,
        /// The user id of the first prepare.
        user_id: u32,
    },
    /// The metadata journal holds complete prepares, and none of them is a
    /// valid op 1.
    #[error(
        "Metadata journal at {path} contains complete prepares but no validated op 1. {recovery}",
        recovery = ROOT_BOOTSTRAP_RECOVERY
    )]
    RootBootstrapMissing {
        /// The metadata journal file.
        path: PathBuf,
    },
    /// Only one of the two root credential environment variables is set.
    #[error(
        "{provided_env} is set but {missing_env} is not; the root user credentials must be \
         provided as a pair"
    )]
    RootCredentialsIncomplete {
        /// The variable that is set.
        provided_env: &'static str,
        /// The variable that is not set.
        missing_env: &'static str,
    },
    /// A root credential from the environment is too short or too long.
    #[error("{env_name} must be {min}..={max} characters long; got {length}")]
    RootCredentialLength {
        /// The environment variable.
        env_name: &'static str,
        /// The length of the value, in characters.
        length: usize,
        /// The shortest length allowed.
        min: usize,
        /// The longest length allowed.
        max: usize,
    },
    /// `--fresh` could not clear the system data directory.
    #[error("--fresh could not clear the system path at {path}")]
    FreshWipeFailed {
        /// The system path selected for the wipe.
        path: PathBuf,
        /// The error during path resolution, traversal or deletion.
        #[source]
        source: std::io::Error,
    },
    /// The TLS certificate or key of a listener could not be read, generated
    /// or accepted.
    #[error("failed to load {transport} listener credentials")]
    ListenerCredentials {
        /// The config section of the listener, such as `http.tls`.
        transport: &'static str,
        /// Why the certificate or the key could not be read, generated or
        /// accepted.
        #[source]
        source: std::io::Error,
    },
    /// Boot could not build the HTTP client that forwards requests to the
    /// primary.
    #[error("failed to build the HTTP forward client: {reason}")]
    HttpForwardClient {
        /// Why the client could not be built.
        reason: String,
    },
    /// Boot could not build a shard from its bootstrap inputs.
    #[error("failed to construct IggyShard from bootstrap inputs")]
    ShardConstruction(#[source] ShardCtorError),
    /// One or more shard threads returned an error, panicked or did not finish.
    #[error("{} shard thread(s) failed: {}", failures.len(), format_shard_failures(failures))]
    ShardJoinFailures {
        /// Every shard that failed, in join order.
        failures: Vec<ShardJoinFailure>,
    },
    /// A panic no shard thread could surface: compio's `spawn` catches task
    /// panics, so a dead listener or connection task leaves every thread
    /// exiting `Ok`. The panic hook records the first one and the join path
    /// fails the exit on it, so an orchestrator does not read the shutdown
    /// as clean.
    #[error("server shut down after a panic: {description}")]
    Panicked {
        /// The first panic the panic hook recorded.
        description: String,
    },
    /// The server could not print the list of config environment variables.
    #[error("Failed to list config environment variables")]
    ListConfigEnvVars(#[source] std::io::Error),
    /// Boot could not set up single sign-on from `[http.oidc]`.
    #[error("failed to set up http.oidc: {reason}")]
    OidcSetup {
        /// Why single sign-on cannot be served.
        reason: String,
    },
    /// Boot could not build the HTTP client of the external auth provider.
    #[error("failed to build the external auth HTTP client: {reason}")]
    ExternalAuthClient {
        /// Why the client could not be built.
        reason: String,
    },
    /// The tiered storage config cannot work on this node.
    #[error("tiered storage cannot start: {reason}")]
    TieredStorage {
        /// What is wrong with the config.
        reason: String,
    },
    /// The local path of the `fs` tiered storage backend cannot be read.
    #[error("tiered storage cannot start: tiered_storage.path {path:?} cannot be read")]
    TieredStoragePath {
        /// The configured `tiered_storage.path`.
        path: String,
        /// The error of the metadata read of the path.
        #[source]
        source: std::io::Error,
    },
    /// `tiered_storage.prefix` is not a usable key prefix.
    #[error(
        "tiered storage cannot start: tiered_storage.prefix {prefix:?} is not a usable key prefix"
    )]
    TieredStoragePrefix {
        /// The configured prefix.
        prefix: String,
        /// Why the prefix is refused.
        #[source]
        source: iggy_object_store::ObjectStoreError,
    },
    /// The boot probe of the object store found no bucket or had its
    /// credentials refused.
    #[error("tiered storage cannot start: the object store refused the boot probe of {key:?}")]
    TieredStorageProbe {
        /// The object key the probe read.
        key: String,
        /// What the store answered.
        #[source]
        source: iggy_object_store::ObjectStoreError,
    },
    /// The store failed the startup probe for conditional object operations.
    #[error(
        "tiered storage cannot start: the conditional object-store probe under {key:?} failed: \
         {source}. Check tiered_storage.backend ({backend}) and tiered_storage.endpoint"
    )]
    TieredStorageConditionalWrites {
        /// The key of the store identity object.
        key: String,
        /// The configured backend.
        backend: configs::tiered_storage::TieredStorageBackend,
        /// The error the probe reports.
        #[source]
        source: iggy_object_store::ObjectStoreError,
    },
    /// Boot could not create the runtime for the object store probe.
    #[error("tiered storage cannot start: no runtime for the boot probe")]
    TieredStorageProbeRuntime {
        /// The error of the runtime, with the `io_uring` remediation folded in.
        #[source]
        source: std::io::Error,
    },
    /// A credential source refused the first fetch for a reason a retry
    /// cannot fix.
    #[error(
        "tiered storage cannot start: the {source_name} of {subject} handed out no credentials"
    )]
    TieredStorageCredentials {
        /// The store as log lines name it, such as `the s3 backend`.
        subject: String,
        /// The name of the credential source.
        source_name: &'static str,
        /// The error of the source.
        #[source]
        source: iggy_object_store::credentials::CredentialError,
    },
    /// The credentials refresher thread did not start, or stopped before its
    /// first fetch.
    #[error("tiered storage cannot start: the credentials refresher of {subject}")]
    TieredStorageCredentialsThread {
        /// The store as log lines name it, such as `the s3 backend`.
        subject: String,
        /// Why the thread did not run.
        #[source]
        source: std::io::Error,
    },
    /// The key file of the `gcs` backend cannot sign an access token.
    #[error("tiered storage cannot start: the gcs backend has no access token")]
    TieredStorageGcsKeyFile {
        /// The error of the key file.
        #[source]
        source: iggy_object_store::gcs::credentials::KeyFileError,
    },
    /// Boot cannot set up the reads from a geo peer.
    #[error("geo peer {origin:?} can never be read: {reason}")]
    GeoPeer {
        /// The `origin` of the peer.
        origin: String,
        /// Why the peer cannot be read.
        reason: String,
    },
    /// Boot cannot set up the copy of a geo peer that `keep_copy` asks for.
    #[error("the copy of geo peer {origin:?} can never be kept: {reason}")]
    GeoPeerCopy {
        /// The `origin` of the peer.
        origin: String,
        /// Why the copy cannot be kept.
        reason: String,
    },
    /// The OS could not start the thread that resolves geo peer addresses.
    #[error("the resolver of the geo peers' links cannot start")]
    GeoLinkResolver {
        /// The thread creation error.
        #[source]
        source: std::io::Error,
    },
}

/// Why boot could not load the attestation key.
#[derive(Debug, Error)]
pub enum AttestationKeyError {
    /// The key file could not be read.
    #[error("cannot read the configured migration attestation key file: {source}")]
    Read {
        /// The read failure.
        #[source]
        source: std::io::Error,
    },
    /// The key file does not hold 64 hex characters.
    #[error("the migration attestation key file must contain 64 hex characters")]
    Format,
    /// The decoded key consists entirely of zero bytes.
    #[error("the migration attestation key must not be all zeroes")]
    Zero,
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

/// Every partition copy a stopped replica would refuse at boot.
#[derive(Debug)]
pub struct PartitionRefusals(pub(crate) Vec<PartitionRefusal>);

/// One partition copy boot cannot serve as it is.
#[derive(Debug)]
pub(crate) struct PartitionRefusal {
    /// The partition.
    pub namespace: IggyNamespace,
    /// Its directory.
    pub path: PathBuf,
    /// Why.
    pub reason: RefusalReason,
}

/// Why a partition copy cannot be served as it is.
#[derive(Debug, thiserror::Error)]
pub(crate) enum RefusalReason {
    /// The record that retires the copy cannot be read.
    #[error("its retirement fence does not read: {0}")]
    RetirementFence(Box<ServerError>),
    /// The record that marks the copy initialized cannot be read.
    #[error("its initialization record does not read: {0}")]
    InitializationRecord(io::Error),
    /// The incarnation the directory records cannot be read.
    #[error("its created.revision does not read: {0}")]
    CreatedRevision(io::Error),
    /// The disk initialized the copy, and its directory is gone.
    #[error("the expected partition directory is missing")]
    MissingCopy,
    #[error(
        "its directory holds deleted incarnation {found}, and incarnation {required} needs its history"
    )]
    DeletedIncarnation { found: u64, required: u64 },
    #[error(transparent)]
    HistoryRecord(Box<ServerError>),
    #[error("history.pending records that this copy has not established its history")]
    HistoryPending,
    #[error("materialization.missing requires replacement of the local files")]
    MaterializationMissing,
    #[error("cannot read materialization.missing: {0}")]
    MaterializationRecord(io::Error),
    #[error("the prepare WAL has no certificate covering log view {required}")]
    UncertifiedHistory { required: u32 },
    #[error("unexpected symbolic link at {0}")]
    SymbolicLink(PathBuf),
    #[error("unexpected special file at {0}")]
    SpecialFile(PathBuf),
    #[error("cannot inspect its storage layout: {0}")]
    Layout(io::Error),
    #[error("its committed partition configuration is invalid")]
    Configuration(#[source] ConfigurationError),
    #[error("WAL recovery changes the verified prefix of {} through byte {bytes}", path.display())]
    VerifiedPrefix { path: PathBuf, bytes: u64 },
    #[error(
        "its persisted singleton superblock commit_max {commit_max} exceeds the recovered WAL head {head}"
    )]
    MissingCommits { commit_max: u64, head: u64 },
    #[error(transparent)]
    Replay(partitions::inspection::ReplayError),
    /// An interrupted install cannot be rolled back to its backup.
    #[error("its interrupted install does not roll back: {0}")]
    InstallBackup(io::Error),
    /// The superblock does not verify or names another replica.
    #[error(transparent)]
    Superblock(Box<ServerError>),
    /// The disk initialized the copy, and its prepare WAL has no frontier.
    #[error("the disk requires history but its prepare WAL has no frontier")]
    MissingFrontier,
    /// The prepare WAL does not recover.
    #[error("its prepare WAL does not recover: {0}")]
    PrepareWal(io::Error),
    /// The prepare WAL certifies a view from before the partition was created.
    #[error("its prepare WAL certifies view {log_view}, below creation view {created_view}")]
    WalViewBelowCreation {
        /// The certified view.
        log_view: u32,
        /// The view metadata created the partition in.
        created_view: u32,
    },
    /// The receipt checkpoint the WAL names does not restore.
    #[error("its receipt checkpoint at op {op} does not restore")]
    RetryCheckpoint {
        /// The op the checkpoint covers.
        op: u64,
        /// Why.
        source: io::Error,
    },
    /// A recovered command belongs to no state machine of this release.
    #[error("op {op} is a state machine command of kind {}, which this release does not run", .kind.map_or_else(||"undecodable".to_owned(),|kind|kind.0.to_string()))]
    UnsupportedCommand {
        /// The op.
        op: u64,
        /// The kind, or `undecodable`.
        kind: Option<partitions::state_machine::CommandKind>,
    },
    /// The segments do not recover or do not verify.
    #[error("{0}")]
    Segments(SegmentInspectionError),
    /// The stored offsets do not load.
    #[error("its stored offsets do not load: {0}")]
    Offsets(IggyError),
    #[error("the initialized tiered partition has neither remote.chain nor a local log")]
    MissingChain,
    #[error(transparent)]
    ChainLost(PartitionRecoveryRefusal),
    #[error("the chain rebuild could not read local anchors")]
    ChainAnchors(#[source] Box<ServerError>),
    /// The store that a rebuild of the missing chain reads was not
    /// inspected. A rebuilt chain serves from the first offset retention
    /// kept or later, so a stored consumer skips at least `skipped`.
    #[error("the required remote objects were not inspected{}", EarliestSkip(*.skipped))]
    StoreUnverified { skipped: Option<SkippedOffsets> },
    /// As [`Self::StoreUnverified`], after a listing or a read of the store
    /// failed.
    #[error("the chain rebuild could not read the store{}", EarliestSkip(*.skipped))]
    StoreRead {
        #[source]
        source: iggy_object_store::ObjectStoreError,
        skipped: Option<SkippedOffsets>,
    },
    /// As [`Self::StoreUnverified`], after the store did not answer for a
    /// segment that the rebuild needs.
    #[error(
        "the store could not verify the segment at offset {start}: {error}{}",
        EarliestSkip(*.skipped)
    )]
    SegmentUnread {
        start: u64,
        error: String,
        skipped: Option<SkippedOffsets>,
    },
    /// A remote segment differs from what the filesystem store holds.
    #[error(transparent)]
    RemoteSegment(partitions::inspection::RemoteMismatch),
}

/// What a stored consumer skips at least once boot rebuilds a chain that
/// preflight could not verify, as the refusals of such a rebuild end.
struct EarliestSkip(Option<SkippedOffsets>);

impl fmt::Display for EarliestSkip {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Some(skipped) = self.0 else {
            return Ok(());
        };
        write!(
            f,
            ", and a rebuilt chain serves from {} on at the earliest: {skipped}",
            skipped.resume
        )
    }
}

impl RefusalReason {
    pub(crate) fn write_chain(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self}")?;
        let mut cause = self.source();
        while let Some(error) = cause {
            write!(f, ": {error}")?;
            cause = error.source();
        }
        Ok(())
    }
}

impl fmt::Display for PartitionRefusals {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} partition copies that boot cannot serve as they are:",
            self.0.len()
        )?;
        for refusal in &self.0 {
            write!(
                f,
                "\n  {} in {}: ",
                PartitionCopy(refusal.namespace),
                refusal.path.display()
            )?;
            refusal.reason.write_chain(f)?;
        }
        Ok(())
    }
}

/// A partition copy named for an operator.
pub(crate) struct PartitionCopy(pub(crate) IggyNamespace);

impl fmt::Display for PartitionCopy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "stream {} topic {} partition {} (namespace {})",
            self.0.stream_id(),
            self.0.topic_id(),
            self.0.partition_id(),
            self.0.inner()
        )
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
    /// The shard that failed.
    pub(crate) shard_id: u16,
    /// How the shard failed.
    pub(crate) kind: ShardJoinFailureKind,
}

/// How a shard thread failed, as [`ShardJoinFailure`] records it.
#[derive(Debug)]
pub(crate) enum ShardJoinFailureKind {
    /// The shard thread returned an error.
    Error(Box<ServerError>),
    /// The shard thread panicked.
    Panic {
        /// The panic payload as text.
        message: String,
    },
    /// The shard thread never finished inside `shutdown_join_timeout`
    /// and was abandoned so process exit is not blocked forever.
    Wedged {
        /// How long the join waited.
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
                // Writing to a String cannot fail.
                let _: Option<()> = write!(out, "shard {} -> {err}", failure.shard_id).ok();
                let mut source = err.source();
                while let Some(cause) = source {
                    let _: Option<()> = write!(out, ": {cause}").ok();
                    source = cause.source();
                }
            }
            ShardJoinFailureKind::Panic { message } => {
                let _: Option<()> =
                    write!(out, "shard {} panicked: {message}", failure.shard_id).ok();
            }
            ShardJoinFailureKind::Wedged { waited } => {
                let _: Option<()> = write!(
                    out,
                    "shard {} wedged: thread still running after {waited:?}, abandoned",
                    failure.shard_id
                )
                .ok();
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
