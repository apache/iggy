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

//! Process entry and the per-shard boot narrative.
//!
//! `load_config` -> `prepare_runtime_dirs` -> [`bootstrap`] spawn one OS thread
//! per shard; each runs `shard_main`, the ordered sequence every boot
//! invariant hangs off (pump before listeners, barrier before bind, config
//! write after bind, systemd notify points). The narrative stays whole here;
//! the leaves hold the support it calls into.

mod credentials;
mod fd_limit;
mod handoff;
pub(crate) mod ipc;
mod learners;
mod listeners;
mod memory;
/// Shard 0's driver of the local steps of a metadata voter transition.
pub mod metadata_transition;
mod partition_preflight;
mod recovery;
mod storage_preflight;
#[cfg(feature = "systemd")]
pub mod systemd;
mod threads;
mod topology;

pub use crate::dispatch::host::ServerHost;
pub use credentials::{apply_default_root_credentials, initialize_root_user};
pub use fd_limit::{OpenFileLimit, OpenFileLimitError, raise_open_file_limit};
pub use storage_preflight::storage_preflight;
pub use threads::ShardHandles;

use crate::STORAGE_FORMAT;
use crate::boot::credentials::{RootCredentials, load_replica_tls_ctx, resolve_root_credentials};
use crate::boot::fd_limit::client_connection_cap;
use crate::boot::handoff::{
    BootstrapBarrier, MetadataHandoff, await_bootstrap_complete, await_metadata_bundle,
    broadcast_metadata_bundle, signal_bootstrap_complete,
};
use crate::boot::listeners::{
    ListenerWiring, make_replica_delegation_fns, make_shard_zero_client_accept_fns,
    start_tcp_runtime,
};
use crate::boot::memory::PartitionMemory;
use crate::boot::recovery::{
    RecoveredOwnerState, ShardBuild, ShardParts, build_shard_for_thread, resolve_metadata_group,
    restore_metadata_consensus,
};
use crate::boot::threads::{
    PeerExitCountdown, PeerExitWait, PrimaryHandoffGate, ShutdownDeadline, StopSignals,
    await_pump_drain, install_panic_hook, join_partial_shard_survivors, resolve_shard_assignments,
    run_shard_thread, spawn_primary_handoff, spawn_shutdown_watchdog,
    validate_sharding_runtime_knobs,
};
use crate::boot::topology::{
    RosterCells, TcpTopology, lost_voter_requests, replica_link_layout, resolve_tcp_topology,
    warn_listener_bindings,
};
use crate::consumer_group::lease::ConsumerGroupLiveness;
use crate::dispatch::reads::{partition_frontier_budget, read_frontier_budget};
use crate::dispatch::session_ops::warm_dummy_password_hash;
use crate::geo_links::NodeLinks;
use crate::geo_peers::PeerAuth;
use crate::join::{JoinRecord, ServerJoinAuthority};
use crate::metadata_bootstrap;
use crate::partition_helpers::{
    STORAGE_REVISION_PENDING, date_storage_older_than_its_records, record_storage_revision,
    storage_revision,
};
use crate::partition_reconciler::ReconcilerCtx;
use crate::release_compatibility::RELEASE_COMPATIBILITY;
use crate::replica_credentials::load_replica_auth;
use crate::retired_nodes;
use crate::s3_credentials::RoleCredentials;
use crate::server_error::ServerError;
use crate::session_manager::SessionManager;
use crate::shard_allocator::ShardInfo;
use crate::shell::{
    ServerMetadata, ServerMetadataBundle, ServerMuxStateMachine, ServerShard, ShellShard,
    ShellShardHandle, heartbeat_timings,
};
use crate::storage_identity;
use crate::tiered_storage::SharedStore;
use configs::cluster::ClusterConfig;
use configs::partition::PartitionConfig;
use configs::server::ServerConfig;
use configs::sharding::ShardingConfig;
use consensus::{Learner, MetadataBootstrap, MetadataHandle, PartitionsHandle};
use iggy_binary_protocol::primitives::cluster::CLUSTER_NODE_SLOTS;
use iggy_binary_protocol::{Operation, PrepareHeader};
use iggy_common::{IggyDuration, StorageIncarnation, Validatable};
use journal::prepare_journal::PrepareJournal;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::replica::auth::cluster_domain_id;
use message_bus::replica::handshake::{CompatibleRelease, ReplicaHandshakeCtx};
use message_bus::transports::tls::install_default_crypto_provider;
use message_bus::{IggyMessageBus, MessageBus, ReplicaOwnerTable};
use metadata::change_log::{ChangeLogCapacities, MetadataChangeLog};
use metadata::impls::metadata::{IggySnapshot, StreamsFrontend};
use metadata::impls::recovery::{BootstrappedIdentity, MetadataRecoveryIdentity, recover};
use metadata::{AppliedFrontier, ReplicaIdentity};
use partitions::{FatalCommit, StoreViewRequest};
use server_common::Message;
use server_common::bootstrap::create_directories;
use server_common::fs_utils::run_blocking;
use server_common::log::{Logging, LoggingSettings, TelemetrySettings};
use server_common::sharding::IggyNamespace;
use shard::metrics::{ShardMetrics, frame_drop_reason, frame_drop_variant};
use shard::peers::SharedPeerStatus;
use shard::shards_table::PartitionShards;
use shard::{
    LifecycleFrame, Receiver as ShardReceiver, Sender, ShardFrame, TaggedSender, channel,
    shard_mesh_channels,
};
use std::cell::RefCell;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::rc::{Rc, Weak};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;
use tracing::{error, info, warn};

const STORAGE_FORMAT_FILE: &str = "storage-format";
const STORAGE_FORMAT_TEMP_FILE: &str = "storage-format.tmp";
/// The markers of the builds whose data directory this build takes over.
///
/// This build reads each file of such a directory. Those builds do not read
/// what this build writes: their snapshot load refuses the metadata snapshot
/// of this build, and the build of the older marker also takes a revision
/// record with a checksum for damage and refuses its partition. So boot
/// replaces either marker with [`STORAGE_FORMAT`] before it writes anything
/// else, and those builds refuse the whole directory instead.
const PREVIOUS_STORAGE_FORMATS: [&[u8]; 2] = [
    b"IGGY-REVISION-CHECKSUMS-1\n",
    b"IGGY-TIERED-SEGMENT-CHAIN-2\n",
];
/// The most bytes of a marker file that the gate reads and a refusal
/// prints. A marker file can hold any bytes at any length. Each marker that
/// this file names is at most 28 bytes, so 64 shows a marker of a build
/// whole and keeps the refusal short.
const STORAGE_FORMAT_READ_MAX: usize = 64;

// The gate compares what it read with a whole marker. A marker as long as
// the read limit would also match a longer file that starts with it.
const _: () = {
    assert!(STORAGE_FORMAT.len() < STORAGE_FORMAT_READ_MAX);
    let mut index = 0;
    while index < PREVIOUS_STORAGE_FORMATS.len() {
        assert!(PREVIOUS_STORAGE_FORMATS[index].len() < STORAGE_FORMAT_READ_MAX);
        index += 1;
    }
};

/// Load the server configuration from the active config provider.
///
/// # Errors
///
/// Returns an error if the configuration cannot be read or parsed.
pub async fn load_config() -> Result<ServerConfig, ServerError> {
    ServerConfig::load().await.map_err(ServerError::Config)
}

/// Resolves the formation roster before validating discovery settings on a dynamic disk.
///
/// # Errors
/// Returns configuration, identity or bootstrap errors before starting the server.
pub async fn load_boot_config(node: Option<u8>, fresh: bool) -> Result<ServerConfig, ServerError> {
    let mut config = ServerConfig::read().await.map_err(ServerError::Config)?;
    if !fresh
        && config.cluster.enabled
        && let Some(node) = node
    {
        let directory = Path::new(&config.path);
        let cluster = cluster_domain_id(&config.cluster.name);
        if let Some(record) = metadata_bootstrap::load(directory, cluster, node).await? {
            let roster: Vec<u8> = config
                .cluster
                .nodes
                .iter()
                .map(|member| member.replica_id)
                .collect();
            for divergence in record.roster_divergences(Some(&roster)) {
                warn!(%divergence, "The durable metadata voters stand over the configured roster: {divergence}.");
            }
            let disk = storage_identity::load(directory, cluster, node)
                .await?
                .map_or(StorageIncarnation::UNBOUND, |identity| {
                    identity.storage_incarnation
                });
            let formation = metadata_bootstrap::formation(directory, cluster, node, disk)?;
            for stored in &formation {
                if let Some(configured) = config
                    .cluster
                    .nodes
                    .iter()
                    .find(|peer| peer.replica_id == stored.replica_id)
                    && let (Ok(configured_host), Ok(stored_host)) =
                        (configured.replica_host(), stored.replica_host())
                    && stored_host != configured_host
                {
                    warn!(replica_id = stored.replica_id, %configured_host, %stored_host,
                        "The stored formation overrides the configured replica host.");
                }
            }
            config.cluster.nodes = formation;
            if config.cluster.join.enabled
                && let Some(admission) =
                    crate::join::inspect_join_record(&config, Some(node)).await?
                && let Some(voters) = admission.configuration
            {
                config
                    .validate_formation(voters.released_slots)
                    .map_err(ServerError::Config)?;
                return Ok(config);
            }
        }
    }
    config.validate().map_err(ServerError::Config)?;
    Ok(config)
}

/// Prepare the on-disk layout the server boots from and complete late
/// logging init.
///
/// `fresh` wipes the system path first: `late_init` opens a rolling
/// appender under `{system_path}/logs` and `create_directories`
/// materialises exactly what the wipe is meant to remove, so both have to
/// run after it.
///
/// # Errors
///
/// Returns an error if the wipe, directory preparation, or logging setup
/// fails.
pub async fn prepare_runtime_dirs(
    config: &ServerConfig,
    logging: &mut Logging,
    fresh: bool,
) -> Result<(), ServerError> {
    let system_path = PathBuf::from(config.get_system_path());
    let format = if fresh {
        None
    } else {
        validate_storage_format(&system_path)?
    };
    config
        .partition
        .disk_io
        .probe(Path::new(&config.get_streams_path()))
        .await
        .map_err(ServerError::DiskIoProbe)?;
    if fresh {
        wipe_system_path(config).await?;
    }
    if format == Some(STORAGE_FORMAT) {
        // The boot that published this marker can have stopped between the
        // rename and the sync of the directory. Until that sync, a power loss
        // can bring the marker of an earlier build back, after this boot
        // wrote files that the earlier build does not read.
        persist_storage_format(&system_path)?;
    } else {
        publish_storage_format(&system_path)?;
        if format.is_some() {
            info!(
                system_path = %system_path.display(),
                "took over the data directory of an earlier build, which refuses it from now on"
            );
        }
    }
    create_directories(config).await.map_err(|source| {
        error!(
            system_path = %config.get_system_path(),
            error = %source,
            "failed to prepare server directories"
        );
        source
    })?;
    logging
        .late_init(
            config.get_system_path(),
            &LoggingSettings::from(&config.logging),
            &TelemetrySettings::from(&config.telemetry),
        )
        .map_err(ServerError::Logging)?;

    Ok(())
}

/// The marker of the data directory at `system_path`, `None` when the directory
/// is missing or empty. A marker that this build does not take is an error.
/// The gate writes nothing.
fn validate_storage_format(system_path: &Path) -> Result<Option<&'static [u8]>, ServerError> {
    let path = system_path.join(STORAGE_FORMAT_FILE);
    match std::fs::File::open(&path) {
        Ok(file) => {
            let mut found = Vec::with_capacity(STORAGE_FORMAT_READ_MAX);
            let _: usize = file
                .take(STORAGE_FORMAT_READ_MAX as u64)
                .read_to_end(&mut found)
                .map_err(|source| ServerError::StorageFormatIo {
                    path: path.clone(),
                    source,
                })?;
            std::iter::once(STORAGE_FORMAT)
                .chain(PREVIOUS_STORAGE_FORMATS)
                .find(|format| *format == found)
                .map(Some)
                .ok_or(ServerError::UnsupportedStorage {
                    path,
                    found: Some(found),
                    expected: STORAGE_FORMAT,
                })
        }
        Err(open_error) if open_error.kind() == std::io::ErrorKind::NotFound => {
            match std::fs::read_dir(system_path) {
                Ok(entries) => {
                    for entry in entries {
                        let entry = entry.map_err(|source| ServerError::StorageFormatIo {
                            path: system_path.to_owned(),
                            source,
                        })?;
                        if entry.file_name() == STORAGE_FORMAT_TEMP_FILE
                            && entry
                                .file_type()
                                .map_err(|source| ServerError::StorageFormatIo {
                                    path: entry.path(),
                                    source,
                                })?
                                .is_file()
                        {
                            continue;
                        }
                        return Err(ServerError::UnsupportedStorage {
                            path: system_path.to_owned(),
                            found: None,
                            expected: STORAGE_FORMAT,
                        });
                    }
                }
                Err(source) if source.kind() == std::io::ErrorKind::NotFound => {}
                Err(source) => {
                    return Err(ServerError::StorageFormatIo {
                        path: system_path.to_owned(),
                        source,
                    });
                }
            }
            Ok(None)
        }
        Err(source) => Err(ServerError::StorageFormatIo { path, source }),
    }
}

fn publish_storage_format(system_path: &Path) -> Result<(), ServerError> {
    let path = system_path.join(STORAGE_FORMAT_FILE);
    (|| -> std::io::Result<()> {
        std::fs::create_dir_all(system_path)?;
        let temporary = system_path.join(STORAGE_FORMAT_TEMP_FILE);
        let mut file = std::fs::File::create(&temporary)?;
        file.write_all(STORAGE_FORMAT)?;
        file.sync_all()?;
        std::fs::rename(temporary, &path)
    })()
    .map_err(|source| ServerError::StorageFormatIo { path, source })?;
    persist_storage_format(system_path)
}

/// Make the directory entry of the marker file durable.
fn persist_storage_format(system_path: &Path) -> Result<(), ServerError> {
    std::fs::File::open(system_path)
        .and_then(|directory| directory.sync_all())
        .map_err(|source| ServerError::StorageFormatIo {
            path: system_path.join(STORAGE_FORMAT_FILE),
            source,
        })
}

/// Keep the data directory itself, which can be a mount point.
async fn wipe_system_path(config: &ServerConfig) -> Result<(), ServerError> {
    let path = PathBuf::from(config.get_system_path());
    let resolved = match path.canonicalize() {
        Ok(directory) => directory,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(source) => return Err(ServerError::FreshWipeFailed { path, source }),
    };
    if resolved.parent().is_none() {
        return Err(ServerError::FreshWipeFailed {
            path: resolved,
            source: std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "refusing to clear the filesystem root",
            ),
        });
    }

    if config.cluster.enabled {
        warn!(
            path = %resolved.display(),
            "--fresh wipes only this replica; recovery after erasing its entire metadata \
             directory is outside the automatic recovery guarantee. Wiping a quorum \
             destroys committed data. Do not keep --fresh in a restart service command"
        );
    }

    warn!(path = %resolved.display(), "--fresh: deleting ALL contents of the system path");
    // A full walk would hold the paths of every segment of every partition.
    run_blocking("iggy-fresh", move || {
        for entry in std::fs::read_dir(resolved)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                std::fs::remove_dir_all(entry.path())?;
            } else {
                std::fs::remove_file(entry.path())?;
            }
        }
        Ok(())
    })
    .await
    .map_err(|source| ServerError::FreshWipeFailed { path, source })
}

/// Spawn the multi-shard `server` runtime.
///
/// Resolves shard count + CPU affinities from
/// `sharding.cpu_allocation`, builds canonical-ordered
/// `(senders, inboxes)` channels, and spawns one OS thread per shard.
///
/// Each thread pins itself (`nix::sched::sched_setaffinity` on Linux via
/// `ShardInfo::bind_cpu`), binds memory to its NUMA node when
/// configured, builds a fresh `compio::runtime::Runtime` (one
/// `io_uring` instance per shard), and runs `shard_main` inside it.
///
/// Returns [`ShardHandles`] containing the cross-thread shutdown flag
/// and the per-shard `JoinHandle`s. The caller (`main.rs`) installs a
/// `ctrlc` handler that flips the flag, then `.join()`s every handle.
///
/// # Errors
///
/// Returns an error if shard allocation fails, the inbox capacity is
/// invalid, the executable cannot be read, or any OS thread fails to spawn. Per-shard recovery /
/// listener / consensus failures surface through the per-thread `Result`
/// the caller observes on `.join()`.
///
/// # Panics
///
/// Panics if [`shard_mesh_channels`] returns an inbox slot already
/// consumed - a bootstrap programming error that would only fire if this
/// function were called twice with the same inboxes.
#[expect(
    clippy::too_many_lines,
    reason = "one flat sequence of boot steps, which must run in this order before the shard \
              threads start"
)]
pub fn bootstrap(
    mut config: ServerConfig,
    current_replica_id: Option<u8>,
    admission: Option<&JoinRecord>,
    lost_voters: &[u8],
) -> Result<ShardHandles, ServerError> {
    // One process-wide rustls provider, installed before any shard thread
    // exists so every TLS surface (client listeners, the replica mesh, HTTP
    // forwarding) sees an explicit default via `CryptoProvider::get_default`.
    // message_bus keeps its own idempotent install in its TLS listeners for
    // embedders that never run this bootstrap; after this line those are
    // no-ops.
    install_default_crypto_provider();
    let retirement_requests =
        lost_voter_requests(&config, current_replica_id, admission, lost_voters)?;
    let mut root_credentials = resolve_root_credentials(&config)?;
    warm_dummy_password_hash();
    crate::external_auth::preflight(&config.external_auth)?;
    crate::tiered_storage::preflight(&config.tiered_storage)?;
    let ipc_boot = ipc::prepare(&config)?;
    // The node's stores that take the same role share one refresher.
    let mut s3_roles = RoleCredentials::default();
    let tiered_store = SharedStore::new(&config.tiered_storage, &mut s3_roles)?;
    // A clustered node without a replica id fails its topology later. Its
    // probe shares replica 0's key until then, which the check tolerates.
    let object_store_answered = crate::tiered_storage::probe(
        &config.tiered_storage,
        &tiered_store,
        current_replica_id.unwrap_or(crate::cluster_meta::SINGLE_NODE_REPLICA_ID),
    )?;
    let (geo_peer_statuses, geo_peer_auth, geo_links) = prepare_geo_peers(&config, &mut s3_roles)?;
    // The sync GetStats read path has no access to server config, so capture
    // the data directory here for its disk-usage reporting.
    crate::sysinfo_probe::init_stats_data_path(config.get_system_path().into());
    crate::sysinfo_probe::init_free_space_reserve(config.node.free_space_reserve.as_bytes_u64());
    // Before the shards, so the first count is there when a client connects.
    let sysinfo_print_interval = config.logging.sysinfo_print_interval.get_duration();
    crate::sysinfo_probe::start_system_stats_sampler(sysinfo_print_interval)
        .map_err(|source| ServerError::SystemStatsSamplerSpawnFailed { source })?;
    let (assignments, total_shards) = resolve_shard_assignments(&config.sharding)?;
    let partition_shards = PartitionShards::new(
        total_shards,
        config.cluster.coordinator.skip_shard_zero_for_partitions,
    );
    check_partition_shards(partition_shards)?;
    let partition_memory = PartitionMemory::resolve(&mut config, partition_shards)?;
    let shards_count = assignments.len();

    // Re-check the full valid range, not just the zero floor: a caller
    // that built the config without running `ShardingConfig::validate`
    // would otherwise OOM at boot allocating an oversized inbox channel,
    // busy-loop every shutdown watchdog on a zero poll cadence, or wedge
    // process exit on an unbounded drain budget.
    let inbox_capacity = config.sharding.inbox_capacity;
    let reply_inbox_capacity = config.sharding.reply_inbox_capacity;
    validate_sharding_runtime_knobs(&config.sharding)?;

    let (senders, mut inboxes, mut reply_inboxes) =
        shard_mesh_channels(total_shards, inbox_capacity, reply_inbox_capacity);
    let shutdown_flag = Arc::new(AtomicBool::new(false));
    // Before the first shard thread exists, so no panic on a shard, in the
    // thread body or in a task compio's `spawn` would swallow, escapes it.
    let first_panic = install_panic_hook(Arc::clone(&shutdown_flag));
    let config = Arc::new(config);
    // One post-shutdown budget for the whole process: the main thread's
    // shard joins and shard 0's peer wait both count down this instant
    // instead of each arming a full `shutdown_join_timeout`. The floor keeps a
    // spent join budget from releasing the metadata writer while a peer still
    // reads through it, so it covers a peer's whole exit: one poll interval to
    // observe the shutdown flag, then one drain budget to drain. Flooring at
    // the drain alone is short by a poll interval, and
    // `shutdown_join_timeout == shutdown_drain_timeout` is a legal config.
    let shutdown_deadline = process_shutdown_deadline(&config.sharding);
    let primary_handoff = Arc::new(PrimaryHandoffGate::new(
        config
            .sharding
            .shutdown_primary_handoff_timeout
            .get_duration(),
    ));
    // One owner table per server process, Arc-cloned into every shard's bus so
    // any shard's bus reads the same atomic slots that the owning
    // shard's installer / disconnect path writes.
    let owner_table = replica_owner_table(&config, total_shards)?;
    let owning_shards = partition_shards.owner_count();
    check_repair_ring_share(&config.partition, owning_shards)?;
    check_wal_reload_share(&config.partition, owning_shards)?;
    // Single-shot bundle handoff (see `MetadataHandoff`): shard 0 sends
    // one cloned `ServerMetadataBundle` per peer; each peer drains
    // exactly one. Bounded to the peer count so shard 0's broadcast
    // never blocks past a peer drain. A single-shard deployment (zero
    // peers) still needs a non-zero capacity, so clamp up explicitly
    // rather than relying on crossfire's internal cap=0 -> 1 promotion.
    // If a peer dies before recv, shard 0's `send` eventually sees a
    // disconnected channel; the cross-thread shutdown flag drives every
    // waiter out of its recv loop if shard 0 panics before broadcasting.
    let metadata_peers = shards_count.saturating_sub(1).max(1);
    let (metadata_bundle_tx, metadata_bundle_rx) =
        crossfire::mpmc::bounded_async::<ServerMetadataBundle>(metadata_peers);

    // Reverse barrier (see `BootstrapBarrier`): every peer sends one
    // signal once it finishes loading its on-disk partitions; shard 0
    // drains them all before binding listeners. Bounded to the peer
    // count so a sender never blocks (each peer sends exactly once).
    let (ready_tx, ready_rx) = crossfire::mpmc::bounded_async::<u16>(metadata_peers);
    // The same shape for the shared memory link: every peer sends one signal
    // once its endpoint exists, and shard 0 drains them all before it binds
    // its own sockets and recovers (see `ipc::start_shard`).
    let ipc_endpoints = ipc_boot.map(|boot| ipc::IpcEndpoints::new(boot, metadata_peers));

    // Shard 0 blocks on this at exit until every peer thread is done (see
    // `PeerExitCountdown`). Sized to the real peer count, not the clamped
    // channel capacity above: a single-shard server must not wait at all.
    let peer_exit = Arc::new(PeerExitCountdown::new(shards_count.saturating_sub(1)));

    let shard_threads: ShardThreads = Vec::with_capacity(shards_count);
    let roster_cells = RosterCells::default();
    // Shared applied-metadata frontier: shard 0's commit path advances it and
    // wakes the reads parked on it, every shard's read gate reads it. Minted
    // here, before any shard exists, because a shard holding a private cell
    // would gate reads on a number nothing moves - and it carries the held
    // reads' budget, which is sized from the configured commit-broadcast
    // cadence and which a peer shard has no other way to learn.
    let metadata_applied_frontier = applied_frontier(&config);
    // Every shard's metric handles, minted before the threads spawn: each
    // shard bumps its own entry, and shard 0's HTTP scrape endpoint registers
    // the whole set (counters are Arc-backed, so cross-thread reads see the
    // owning shard's bumps).
    let shard_metrics_all = node_shard_metrics(&senders, object_store_answered);
    let shard_threads = spawn_shard_threads(
        ShardSpawn {
            total_shards,
            shards_count,
            current_replica_id,
            admission,
            senders: &senders,
            inboxes: &mut inboxes,
            reply_inboxes: &mut reply_inboxes,
            config: &config,
            shutdown_flag: &shutdown_flag,
            owner_table: &owner_table,
            partition_memory: &partition_memory,
            metadata_bundle_tx,
            metadata_bundle_rx,
            root_credentials: &mut root_credentials,
            retirement_requests,
            ready_tx,
            ready_rx,
            ipc_endpoints,
            roster_cells: &roster_cells,
            metadata_applied_frontier: &metadata_applied_frontier,
            shard_metrics_all: &shard_metrics_all,
            peer_exit: &peer_exit,
            shutdown_deadline: &shutdown_deadline,
            tiered_store: &tiered_store,
            geo_peer_statuses: &geo_peer_statuses,
            geo_peer_auth: &geo_peer_auth,
            geo_links: &geo_links,
            primary_handoff: &primary_handoff,
        },
        assignments,
        shard_threads,
    )?;

    info!(
        shards_count,
        "server bootstrap dispatched; awaiting shard runtimes"
    );

    Ok(ShardHandles {
        shutdown_flag,
        shard_threads,
        deadline: shutdown_deadline,
        first_panic,
        primary_handoff,
    })
}

fn prepare_geo_peers(
    config: &ServerConfig,
    s3_roles: &mut RoleCredentials,
) -> Result<(Vec<SharedPeerStatus>, PeerAuth, NodeLinks), ServerError> {
    crate::geo_peers::preflight(&config.geo)?;
    crate::geo_links::preflight(&config.geo)?;
    crate::tiered_storage::preflight_peer_copies(&config.tiered_storage, &config.geo)?;
    let geo_peer_statuses = crate::geo_peers::statuses(&config.geo);
    let geo_peer_auth = crate::geo_peers::auth(&config.geo, &config.tiered_storage, s3_roles)?;
    let geo_links = crate::geo_links::node_links(&config.geo)?;
    Ok((geo_peer_statuses, geo_peer_auth, geo_links))
}

/// The post-shutdown deadline of this process: the join budget, floored at
/// one poll interval plus one drain budget.
fn process_shutdown_deadline(sharding: &ShardingConfig) -> Arc<ShutdownDeadline> {
    Arc::new(ShutdownDeadline::new(
        sharding.shutdown_join_timeout.get_duration(),
        sharding
            .shutdown_drain_timeout
            .get_duration()
            .saturating_add(sharding.shutdown_poll_interval.get_duration()),
    ))
}

/// The replica owner table of this process, laid out for `total_shards`.
/// Warns when the layout leaves a replica link on shard 0 while partitions
/// skip it.
fn replica_owner_table(
    config: &ServerConfig,
    total_shards: u16,
) -> Result<Arc<ReplicaOwnerTable>, ServerError> {
    let owner_table = Arc::new(ReplicaOwnerTable::with_layout(replica_link_layout(
        config,
        total_shards,
    )?));
    if partition_frames_cross_shard_zero(
        &config.cluster,
        total_shards,
        owner_table.layout().links(),
    ) {
        warn!(
            "cluster.coordinator.skip_shard_zero_for_partitions is true, but \
             cluster.coordinator.skip_shard_zero_for_replicas is false, so a replica link stays \
             on shard 0 and the partition frames to that peer still cross shard 0. Set \
             cluster.coordinator.skip_shard_zero_for_replicas to true."
        );
    }
    Ok(owner_table)
}

/// The applied-metadata frontier that every shard shares.
fn applied_frontier(config: &ServerConfig) -> Arc<AppliedFrontier> {
    let mut metadata_applied_frontier = AppliedFrontier::new(read_frontier_budget(config))
        .with_partition_request_budget(partition_frontier_budget(config));
    // A one-voter cluster can promote a learner without restarting.
    if config.cluster.enabled {
        metadata_applied_frontier = metadata_applied_frontier.with_partition_freshness(
            std::time::Instant::now(),
            config.cluster.commit_busy_heartbeat_timeout.get_duration(),
        );
    }
    Arc::new(metadata_applied_frontier)
}

/// One metrics handle per shard of `senders`. The object store gauges are
/// shared by all of them.
fn node_shard_metrics(senders: &[TaggedSender], object_store_answered: bool) -> Vec<ShardMetrics> {
    let mut shard_metrics_all: Vec<ShardMetrics> = senders
        .iter()
        .map(|sender| ShardMetrics::with_placement(Arc::clone(sender.placement())))
        .collect();
    // The object store gauges hold for the whole node. The boot probe and the
    // store identity check of shard 0 set them.
    if let Some((first, rest)) = shard_metrics_all.split_first_mut() {
        first.set_object_store_unreachable(!object_store_answered);
        for metrics in rest {
            metrics.share_object_store_gauges(first);
        }
    }
    shard_metrics_all
}

/// The spawned shard threads, each with its shard id, shard 0 first.
type ShardThreads = Vec<(u16, thread::JoinHandle<Result<(), ServerError>>)>;

/// What [`bootstrap`] gives the shard threads it spawns: the shared state that
/// each shard gets a clone of, and the receiving ends of the shard channels.
/// The handoff channel ends are owned, so that the spawn loop can drop them
/// before it joins or returns.
struct ShardSpawn<'a> {
    total_shards: u16,
    shards_count: usize,
    current_replica_id: Option<u8>,
    admission: Option<&'a JoinRecord>,
    senders: &'a Vec<TaggedSender>,
    inboxes: &'a mut [Option<ShardReceiver<ShardFrame>>],
    reply_inboxes: &'a mut [Option<ShardReceiver<ShardFrame>>],
    config: &'a Arc<ServerConfig>,
    shutdown_flag: &'a Arc<AtomicBool>,
    owner_table: &'a Arc<ReplicaOwnerTable>,
    partition_memory: &'a PartitionMemory,
    metadata_bundle_tx: MetadataBundleTx,
    metadata_bundle_rx: crossfire::MAsyncRx<crossfire::mpmc::Array<ServerMetadataBundle>>,
    root_credentials: &'a mut Option<RootCredentials>,
    retirement_requests: u32,
    ready_tx: crossfire::MAsyncTx<crossfire::mpmc::Array<u16>>,
    ready_rx: crossfire::MAsyncRx<crossfire::mpmc::Array<u16>>,
    /// The boot value of the shared memory link and the channel of its
    /// endpoint signals, `None` when the link is off.
    ipc_endpoints: Option<ipc::IpcEndpoints>,
    roster_cells: &'a RosterCells,
    metadata_applied_frontier: &'a Arc<AppliedFrontier>,
    shard_metrics_all: &'a Vec<ShardMetrics>,
    peer_exit: &'a Arc<PeerExitCountdown>,
    shutdown_deadline: &'a Arc<ShutdownDeadline>,
    tiered_store: &'a SharedStore,
    geo_peer_statuses: &'a Vec<SharedPeerStatus>,
    geo_peer_auth: &'a PeerAuth,
    geo_links: &'a NodeLinks,
    primary_handoff: &'a Arc<PrimaryHandoffGate>,
}

/// Spawn one thread per shard, shard 0 first. When a spawn fails, stop the
/// threads already running and return the error.
fn spawn_shard_threads(
    mut spawn: ShardSpawn<'_>,
    assignments: Vec<ShardInfo>,
    mut shard_threads: ShardThreads,
) -> Result<ShardThreads, ServerError> {
    for (shard_id, assignment) in (0..spawn.total_shards).zip(assignments) {
        let handle = match spawn_shard_thread(&mut spawn, shard_id, assignment) {
            Ok(handle) => handle,
            Err(source) => {
                // Signal every shard already spawned before propagating, so
                // their watchdog loops drive `bus.shutdown(...)` and the
                // process can exit instead of hanging on stuck OS threads.
                spawn.shutdown_flag.store(true, Ordering::Relaxed);
                // Drop bootstrap's own channel clones before joining
                // survivors. Otherwise a peer waiting on `bundle_rx.recv`
                // would never observe the sender side disconnecting and
                // would hang until the shutdown watchdog kicks the bus.
                drop(spawn.metadata_bundle_tx);
                drop(spawn.metadata_bundle_rx);
                drop(spawn.ready_tx);
                drop(spawn.ready_rx);
                drop(spawn.ipc_endpoints);
                // Shard 0 spawns first, so the vec holds it plus every peer
                // that made it; the rest are peers shard 0's exit wait would
                // otherwise sit out its whole budget for.
                let spawned_peers = shard_threads.len().saturating_sub(1);
                spawn.peer_exit.peers_never_spawned(
                    spawn
                        .shards_count
                        .saturating_sub(1)
                        .saturating_sub(spawned_peers),
                );
                join_partial_shard_survivors(shard_threads, spawn.shutdown_deadline);
                return Err(ServerError::ShardSpawnFailed { shard_id, source });
            }
        };
        shard_threads.push((shard_id, handle));
    }

    // Drop bootstrap's own channel clones now that every shard owns its
    // half. Keeping them on bootstrap's stack would deadlock a peer
    // whose `bundle_rx.recv` only completes once every sender
    // disconnects.
    drop(spawn.metadata_bundle_tx);
    drop(spawn.metadata_bundle_rx);
    drop(spawn.ready_tx);
    drop(spawn.ready_rx);
    drop(spawn.ipc_endpoints);
    Ok(shard_threads)
}

/// Spawn the thread of shard `shard_id` with its clones of the shared state
/// and its two inboxes.
fn spawn_shard_thread(
    spawn: &mut ShardSpawn<'_>,
    shard_id: u16,
    assignment: ShardInfo,
) -> std::io::Result<thread::JoinHandle<Result<(), ServerError>>> {
    let idx = usize::from(shard_id);
    #[expect(
        clippy::expect_used,
        reason = "`shard_mesh_channels` fills a slot for every shard id below `total_shards`, and \
                  the spawn loop calls this function once per shard id"
    )]
    let inbox = spawn.inboxes[idx]
        .take()
        .expect("shard_mesh_channels populates every inbox slot exactly once");
    #[expect(
        clippy::expect_used,
        reason = "`shard_mesh_channels` fills a slot for every shard id below `total_shards`, and \
                  the spawn loop calls this function once per shard id"
    )]
    let reply_inbox = spawn.reply_inboxes[idx]
        .take()
        .expect("shard_mesh_channels populates every reply-inbox slot exactly once");
    let senders_for_shard = spawn.senders.clone();
    let config_for_shard = Arc::clone(spawn.config);
    let shutdown_flag_for_shard = Arc::clone(spawn.shutdown_flag);
    let owner_table_for_shard = Arc::clone(spawn.owner_table);
    let memory_for_shard = spawn.partition_memory.clone();
    let metadata_handoff_for_shard = if shard_id == 0 {
        MetadataHandoff::Owner {
            bundle_tx: spawn.metadata_bundle_tx.clone(),
            root_credentials: spawn.root_credentials.take(),
            retirement_requests: spawn.retirement_requests,
        }
    } else {
        MetadataHandoff::Waiter {
            bundle_rx: spawn.metadata_bundle_rx.clone(),
        }
    };
    let barrier_for_shard = if shard_id == 0 {
        BootstrapBarrier::Owner {
            ready_rx: spawn.ready_rx.clone(),
        }
    } else {
        BootstrapBarrier::Waiter {
            ready_tx: spawn.ready_tx.clone(),
        }
    };

    let ipc_boot_for_shard = spawn
        .ipc_endpoints
        .as_ref()
        .map(|endpoints| endpoints.for_shard(shard_id));

    let roster_cells_for_shard = spawn.roster_cells.clone();
    let applied_frontier_for_shard = Arc::clone(spawn.metadata_applied_frontier);
    let shard_metrics_for_shard = spawn.shard_metrics_all.clone();
    let peer_exit_for_shard = Arc::clone(spawn.peer_exit);
    let shutdown_deadline_for_shard = Arc::clone(spawn.shutdown_deadline);
    let tiered_store_for_shard = spawn.tiered_store.clone();
    let geo_peer_statuses_for_shard = spawn.geo_peer_statuses.clone();
    let geo_peer_auth_for_shard = spawn.geo_peer_auth.clone();
    let geo_links_for_shard = spawn.geo_links.clone();
    let primary_handoff_for_shard = Arc::clone(spawn.primary_handoff);
    let admission_for_shard = spawn.admission.cloned();
    let total_shards = spawn.total_shards;
    let current_replica_id = spawn.current_replica_id;
    thread::Builder::new()
        .name(format!("shard-{shard_id}"))
        .spawn(move || -> Result<(), ServerError> {
            run_shard_thread(
                ShardThread {
                    shard_id,
                    total_shards,
                    replica_id: current_replica_id,
                    admission: admission_for_shard,
                    senders: senders_for_shard,
                    inbox,
                    reply_inbox,
                    shutdown_flag: shutdown_flag_for_shard,
                    metadata_handoff: metadata_handoff_for_shard,
                    barrier: barrier_for_shard,
                    owner_table: owner_table_for_shard,
                    partition_memory: memory_for_shard,
                    roster_cells: roster_cells_for_shard,
                    metadata_applied_frontier: applied_frontier_for_shard,
                    shard_metrics_all: shard_metrics_for_shard,
                    peer_exit: peer_exit_for_shard,
                    shutdown_deadline: shutdown_deadline_for_shard,
                    tiered_store: tiered_store_for_shard,
                    geo_peer_statuses: geo_peer_statuses_for_shard,
                    geo_peer_auth: geo_peer_auth_for_shard,
                    geo_links: geo_links_for_shard,
                    primary_handoff: primary_handoff_for_shard,
                    ipc_boot: ipc_boot_for_shard,
                },
                &assignment,
                config_for_shard,
            )
        })
}

/// What one shard thread runs with, beside the server config: its place in the
/// mesh, its channels, and the state that bootstrap shares with every shard.
pub(in crate::boot) struct ShardThread {
    pub shard_id: u16,
    pub total_shards: u16,
    pub replica_id: Option<u8>,
    pub admission: Option<JoinRecord>,
    pub senders: Vec<TaggedSender>,
    pub inbox: ShardReceiver<ShardFrame>,
    pub reply_inbox: ShardReceiver<ShardFrame>,
    pub shutdown_flag: Arc<AtomicBool>,
    pub metadata_handoff: MetadataHandoff,
    pub barrier: BootstrapBarrier,
    pub owner_table: Arc<ReplicaOwnerTable>,
    pub partition_memory: PartitionMemory,
    pub roster_cells: RosterCells,
    pub metadata_applied_frontier: Arc<AppliedFrontier>,
    pub shard_metrics_all: Vec<ShardMetrics>,
    pub peer_exit: Arc<PeerExitCountdown>,
    pub shutdown_deadline: Arc<ShutdownDeadline>,
    pub tiered_store: SharedStore,
    pub geo_peer_statuses: Vec<SharedPeerStatus>,
    pub geo_peer_auth: PeerAuth,
    pub geo_links: NodeLinks,
    pub primary_handoff: Arc<PrimaryHandoffGate>,
    pub ipc_boot: Option<ipc::IpcBoot>,
}

/// Per-shard async lifecycle. Builds the bus, recovers metadata,
/// constructs the `IggyShard` for this shard's slice of partitions,
/// wires listeners on shard 0, and runs the message pump until
/// shutdown.
#[expect(
    clippy::too_many_lines,
    reason = "one flat sequence of shard start steps, which must run in this order"
)]
async fn shard_main(
    ShardThread {
        shard_id,
        total_shards,
        replica_id,
        admission: admission_record,
        senders,
        inbox,
        reply_inbox,
        shutdown_flag,
        metadata_handoff,
        barrier,
        owner_table,
        partition_memory,
        roster_cells,
        metadata_applied_frontier,
        shard_metrics_all,
        peer_exit,
        shutdown_deadline,
        tiered_store,
        geo_peer_statuses,
        geo_peer_auth,
        geo_links,
        primary_handoff,
        ipc_boot,
    }: ShardThread,
    config: &ServerConfig,
) -> Result<(), ServerError> {
    let (topology, recorded) =
        resolve_topology_and_record(shard_id, replica_id, admission_record, config).await?;
    let bus = open_bus(
        shard_id,
        config,
        &topology,
        owner_table,
        &senders,
        recorded.as_ref(),
    )?;
    // Before this shard creates a file (see `ipc::start_shard`). A name
    // that iceoryx2 refuses also stops the boot here, before the recovery.
    let ipc_started = ipc::start_shard(
        &bus,
        config,
        &topology,
        ipc_boot,
        total_shards,
        &shutdown_flag,
    )
    .await?;

    let drain_timeout = config.sharding.shutdown_drain_timeout.get_duration();
    let poll_interval = config.sharding.shutdown_poll_interval.get_duration();

    let (shutdown_flag_for_handoff, mut shutdown_watchdog) =
        start_shutdown_watchdog(&bus, shutdown_flag, drain_timeout, poll_interval);

    let env = ShardEnv {
        shard_id,
        total_shards,
        config,
        topology: &topology,
        frontier: &metadata_applied_frontier,
        data_dir: Path::new(&config.path),
        bus: &bus,
        shutdown_flag: &shutdown_flag_for_handoff,
        poll_interval,
        roster_cells: &roster_cells,
        shard_metrics_all: &shard_metrics_all,
        tiered_store: &tiered_store,
        geo_peer_statuses: &geo_peer_statuses,
        geo_peer_auth: &geo_peer_auth,
        geo_links: &geo_links,
    };

    // Metadata bootstrap is single-writer: shard 0 owns the WAL and the
    // only `WriteHandle`-bearing `MuxStateMachine`. Peer shards receive
    // a `ReadHandleFactory` bundle on the inter-thread channel and
    // rebuild a reader-mode `MuxStateMachine` on their own runtime - no
    // WAL access, no replay. Writes still funnel through shard 0's
    // metadata VSR; per-commit `publish()` (in `WriteCell::apply`)
    // bounds reader staleness to one op.
    // The bundle broadcast is deliberately NOT inside the owner arm: it is
    // the first moment a peer can hold a read handle over shard 0's writer,
    // so the writer must first be parked in a binding that outlives the peer
    // wait armed below. A `recover()` failure inside the arm is safe for the
    // same reason -- no peer holds a handle yet.
    let (mux_stm, change_log, pending_bundle_tx, owner_state, root_credentials) =
        receive_metadata(&env, metadata_handoff, recorded.as_ref()).await?;

    // Shard 0 owns the metadata state machine's only write handle, and the
    // peers read through it until their runtimes are gone. Declared after
    // `mux_stm` so it drops first: every exit from here on, clean or `?`,
    // waits for the peers before the write side goes. The `Rc` above is what
    // makes that hold -- the handle no longer travels by value into the
    // fallible shard build, which would drop it inside the callee.
    let _peer_exit_wait = arm_peer_exit_wait(&env, peer_exit, shutdown_deadline);

    send_metadata_bundles(&env, pending_bundle_tx, &mux_stm, &change_log).await?;

    let metadata = assemble_metadata(&env, owner_state, &mux_stm, &change_log)?;

    let (senders_for_notifier, metrics_for_notifier, shard_build) = build_shard(
        &env,
        metadata,
        senders,
        inbox,
        reply_inbox,
        partition_memory,
    )
    .await?;
    let ShardBuild {
        shard,
        sessions,
        consumer_group_liveness,
        shard_handle,
        unbuilt,
        chain_rebuilds,
    } = shard_build;

    if shard_id == 0 {
        spawn_metadata_primary_publisher(&shard, &roster_cells);
    }

    info!(
        shard = shard_id,
        partitions = shard.plane.partitions().len(),
        "server shard initialized"
    );

    // Re-check the cross-thread shutdown flag here, *before* spawning the
    // message pump: it keeps the bus' `background_tasks` vec empty on the
    // shutdown path, and shard 0 would otherwise still open TCP/QUIC/WS
    // listeners for a server that is already tearing down, briefly
    // accepting connections that immediately get torn by the watchdog.
    //
    // The flag is set, so the watchdog is (about to be) driving
    // `bus.shutdown()`; await it so the runtime does not drop mid-drain.
    if shutdown_flag_for_handoff.load(Ordering::Relaxed) {
        join_shutdown_watchdog(&mut shutdown_watchdog).await;
        return Ok(());
    }

    let built = BuiltShard {
        env: &env,
        shard: &shard,
        sessions: &sessions,
        shard_handle: &shard_handle,
    };
    // Named, not `_`, so the reconciler context lives until the shard ends.
    let (mut pump_handle, _reconciler_ctx, mut stop_signals) = start_shard_tasks(
        &built,
        senders_for_notifier,
        metrics_for_notifier,
        recorded,
        unbuilt,
        chain_rebuilds,
    )
    .await?;

    // Listener fence (see `BootstrapBarrier`). Peers still scan live
    // shared metadata and load their on-disk partitions in
    // `build_shard_for_thread`; the factory-bundle handoff only proves
    // they *received* the bundle, not that they finished loading. Shard
    // 0 must not accept client traffic until every peer's load scan is
    // done, otherwise a partition created by the first client surfaces
    // in a still-running scan with no segment dir on disk and aborts the
    // node with `CannotReadPartitions`. By this point every shard has
    // also spawned its pump + reconciler, so a partition created after
    // the fence takes the runtime reconciler path on its owning shard.
    pass_bootstrap_barrier(&env, barrier).await?;

    serve_shard(
        &built,
        consumer_group_liveness,
        root_credentials.as_ref(),
        ipc_started,
        primary_handoff,
        &mut stop_signals,
        &mut pump_handle,
        &mut shutdown_watchdog,
    )
    .await
}

/// What the boot phases of one shard read: its place among the shards, the
/// config, the resolved topology, its bus, the shutdown flag it polls, and the
/// state that bootstrap shares with every shard.
struct ShardEnv<'a> {
    shard_id: u16,
    total_shards: u16,
    config: &'a ServerConfig,
    topology: &'a TcpTopology,
    frontier: &'a Arc<AppliedFrontier>,
    data_dir: &'a Path,
    bus: &'a Rc<IggyMessageBus>,
    shutdown_flag: &'a Arc<AtomicBool>,
    poll_interval: Duration,
    roster_cells: &'a RosterCells,
    shard_metrics_all: &'a [ShardMetrics],
    tiered_store: &'a SharedStore,
    geo_peer_statuses: &'a [SharedPeerStatus],
    geo_peer_auth: &'a PeerAuth,
    geo_links: &'a NodeLinks,
}

/// What the phases after the shard build read beside [`ShardEnv`]: the built
/// shard, the session manager that its request plane shares, and its weak
/// self-reference.
struct BuiltShard<'a> {
    env: &'a ShardEnv<'a>,
    shard: &'a Rc<ServerShard>,
    sessions: &'a Rc<RefCell<SessionManager>>,
    shard_handle: &'a ShellShardHandle<Rc<IggyMessageBus>, PrepareJournal, IggySnapshot>,
}

/// Shard 0's sending end of the metadata bundle channel.
type MetadataBundleTx = crossfire::MAsyncTx<crossfire::mpmc::Array<ServerMetadataBundle>>;

/// The task of a shard's message pump.
type PumpHandle = compio::runtime::JoinHandle<Option<FatalCommit>>;

/// The metadata a shard starts from: the state machine, its change log, the
/// bundle sender that shard 0 still has to broadcast, shard 0's recovered
/// state, and the root credentials.
type ReceivedMetadata = (
    Rc<ServerMuxStateMachine>,
    Rc<MetadataChangeLog>,
    Option<MetadataBundleTx>,
    Option<RecoveredOwnerState>,
    Option<RootCredentials>,
);

/// Clone the shutdown flag for the boot phases, then spawn the shutdown
/// watchdog with the flag itself. Returns the clone and the watchdog task.
fn start_shutdown_watchdog(
    bus: &Rc<IggyMessageBus>,
    shutdown_flag: Arc<AtomicBool>,
    drain_timeout: Duration,
    poll_interval: Duration,
) -> (Arc<AtomicBool>, Option<compio::runtime::JoinHandle<()>>) {
    let shutdown_flag_for_handoff = Arc::clone(&shutdown_flag);
    let shutdown_watchdog = Some(spawn_shutdown_watchdog(
        bus,
        shutdown_flag,
        drain_timeout,
        poll_interval,
    ));
    (shutdown_flag_for_handoff, shutdown_watchdog)
}

/// Await the shutdown watchdog when it still runs.
async fn join_shutdown_watchdog(shutdown_watchdog: &mut Option<compio::runtime::JoinHandle<()>>) {
    if let Some(watchdog) = shutdown_watchdog.take() {
        // A panic of the watchdog is in the log through the panic hook.
        let _: Option<()> = watchdog.await.ok();
    }
}

/// Shard 0's wait for the peers to exit (see [`PeerExitWait`]). A peer gets
/// `None`.
fn arm_peer_exit_wait(
    env: &ShardEnv<'_>,
    peer_exit: Arc<PeerExitCountdown>,
    shutdown_deadline: Arc<ShutdownDeadline>,
) -> Option<PeerExitWait> {
    (env.shard_id == 0)
        .then(|| PeerExitWait::new(peer_exit, Arc::clone(env.shutdown_flag), shutdown_deadline))
}

/// Resolve the topology of this node and load its bootstrap record. Shard 0
/// also warns about listeners off the roster IP.
async fn resolve_topology_and_record(
    shard_id: u16,
    replica_id: Option<u8>,
    admission_record: Option<JoinRecord>,
    config: &ServerConfig,
) -> Result<(TcpTopology, Option<MetadataBootstrap>), ServerError> {
    let topology = resolve_tcp_topology(config, replica_id, admission_record)?;
    let data_dir = Path::new(&config.path);
    let recorded =
        metadata_bootstrap::load(data_dir, topology.cluster_id, topology.self_replica_id).await?;
    if shard_id == 0 {
        warn_listener_bindings(&topology, config);
    }
    Ok((topology, recorded))
}

/// The bus of this shard, with the replica handshake identity set.
fn open_bus(
    shard_id: u16,
    config: &ServerConfig,
    topology: &TcpTopology,
    owner_table: Arc<ReplicaOwnerTable>,
    senders: &[TaggedSender],
    recorded: Option<&MetadataBootstrap>,
) -> Result<Rc<IggyMessageBus>, ServerError> {
    let bus = Rc::new(
        IggyMessageBus::with_config_and_owner_table(shard_id, config, owner_table)
            .with_installed_replica_links(
                senders[usize::from(shard_id)]
                    .placement()
                    .installed_replica_links
                    .clone(),
            ),
    );
    // Every shard can own a delegated replica connection, so every
    // shard's bus needs the handshake identity (the handshake itself
    // runs on the owning shard, not on shard 0).
    let compatible_releases = RELEASE_COMPATIBILITY.compatible_with(crate::VERSION);
    if shard_id == 0 {
        info!(
            release = crate::VERSION,
            client_protocol = %iggy_binary_protocol::ProtocolVersion(iggy_binary_protocol::IGGY_PROTOCOL_VERSION),
            replica_wire_revision = iggy_binary_protocol::REPLICA_WIRE_REVISION,
            storage_format = %String::from_utf8_lossy(STORAGE_FORMAT).trim_end(),
            ?compatible_releases,
            "replica handshake identity"
        );
    }
    bus.set_replica_handshake_ctx(ReplicaHandshakeCtx {
        binary_identity: message_bus::replica::handshake::binary_identity(
            crate::VERSION,
            STORAGE_FORMAT,
        ),
        compatible_releases: compatible_releases
            .iter()
            .map(|release| CompatibleRelease::new(release, STORAGE_FORMAT))
            .collect(),
        cluster_id: topology.cluster_id,
        self_id: topology.self_replica_id,
        replica_count: topology.replica_count,
        auth: load_replica_auth(config).map(Rc::new),
        tls: load_replica_tls_ctx(config, topology, recorded)?.map(Rc::new),
        heartbeat: heartbeat_timings(config),
    });
    // A node outside the roster binds its own disk into every link it forms.
    if let Some(admission) = topology.admission.as_ref().filter(|_| shard_id == 0) {
        bus.set_self_incarnation(admission.storage_incarnation);
    }
    Ok(bus)
}

/// Shard 0 recovers the metadata from its disk. A peer waits for the bundle of
/// read handles that shard 0 broadcasts.
async fn receive_metadata(
    env: &ShardEnv<'_>,
    metadata_handoff: MetadataHandoff,
    recorded: Option<&MetadataBootstrap>,
) -> Result<ReceivedMetadata, ServerError> {
    match metadata_handoff {
        MetadataHandoff::Owner {
            bundle_tx,
            root_credentials,
            retirement_requests,
        } => {
            recover_owner_metadata(
                env,
                recorded,
                bundle_tx,
                root_credentials,
                retirement_requests,
            )
            .await
        }
        MetadataHandoff::Waiter { bundle_rx } => {
            let bundle = await_metadata_bundle(
                env.shard_id,
                &bundle_rx,
                env.shutdown_flag,
                env.poll_interval,
            )
            .await?;
            Ok((
                Rc::new(ServerMuxStateMachine::from_factory_bundle(bundle.states)),
                Rc::new(MetadataChangeLog::from_factory(bundle.change_log)),
                None,
                None,
                None,
            ))
        }
    }
}

/// Shard 0's half of the metadata handoff: check the disk, recover the
/// metadata from it, check the recovered roster, and resolve the retired
/// voters.
async fn recover_owner_metadata(
    env: &ShardEnv<'_>,
    recorded: Option<&MetadataBootstrap>,
    bundle_tx: MetadataBundleTx,
    root_credentials: Option<RootCredentials>,
    retirement_requests: u32,
) -> Result<ReceivedMetadata, ServerError> {
    let ShardEnv {
        config,
        topology,
        data_dir,
        ..
    } = *env;
    // A disk of another cluster or node refuses boot before
    // metadata recovery reads anything it holds.
    let stored_identity =
        storage_identity::load(data_dir, topology.cluster_id, topology.self_replica_id).await?;
    let system_path = config.get_system_path();
    let marked_pending = topology.admission.is_none()
        && recorded.map_or(topology.replica_count, |r| r.in_force().members().len()) > 1;
    if marked_pending {
        record_storage_revision(&system_path, STORAGE_REVISION_PENDING).await?;
    }
    let recovery_identity = metadata_recovery_identity(
        topology,
        stored_identity.map_or(StorageIncarnation::UNBOUND, |id| id.storage_incarnation),
        recorded.cloned(),
    )?;
    let recovered = recover::<ServerMuxStateMachine>(
        data_dir,
        recovery_identity,
        config.metadata.journal_slots,
        config.metadata.clients_table_max,
        |_| {},
        ChangeLogCapacities {
            resource: config.metadata.change_log_resource_capacity,
            activity: config.metadata.change_log_activity_capacity,
        },
    )
    .await
    .map_err(ServerError::MetadataRecovery)?;
    check_recovered_roster(&recovered.mux_stm, topology.replica_count)?;
    let metadata_group = resolve_metadata_group(
        topology,
        &recovered.restore,
        recorded.map(|record| &record.source),
    )?;
    let voting_group = metadata_voters(topology, metadata_group.as_ref());
    let snapshot_op = recovered
        .snapshot
        .as_ref()
        .map_or(0, metadata::stm::snapshot::Snapshot::sequence_number);
    restore_storage_revision(
        &system_path,
        voting_group,
        marked_pending,
        recovered.last_applied_op.unwrap_or(snapshot_op),
    )
    .await?;
    // Learners wait for the adopted view head, voters for the other disks.
    if voting_group != Some(1) {
        env.frontier.begin_storage_verification();
    }
    let fresh_storage = recovered.last_journaled_op.unwrap_or(snapshot_op) == 0
        && recovered.recovered_state.is_none();
    // A disk older than this release's storage records gets a birth
    // before its identity, so a crash between the two cannot date it later.
    if voting_group.is_some_and(|count| count > 1) && stored_identity.is_none() && !fresh_storage {
        date_storage_older_than_its_records(&system_path).await?;
    }
    let disk_identity = match stored_identity {
        Some(identity) => identity,
        None => {
            storage_identity::load_or_mint(data_dir, topology.cluster_id, topology.self_replica_id)
                .await?
        }
    };
    let storage_incarnation = disk_identity.storage_incarnation;
    env.bus.set_release_activation_disk(storage_incarnation);
    info!(
        %storage_incarnation,
        "The disk of this node has storage incarnation {storage_incarnation}."
    );
    resolve_retired_nodes(env, &recovered.mux_stm).await?;
    Ok((
        Rc::new(recovered.mux_stm),
        Rc::new(recovered.change_log),
        Some(bundle_tx),
        Some(RecoveredOwnerState {
            journal: recovered.journal,
            snapshot: recovered.snapshot,
            last_applied_op: recovered.last_applied_op,
            last_journaled_op: recovered.last_journaled_op,
            client_table: recovered.client_table,
            superblock: recovered.superblock,
            recovered_state: recovered.recovered_state,
            snapshot_checkpoint: recovered.snapshot_checkpoint,
            history: recovered.history,
            retirement_requests,
            storage_empty: fresh_storage,
            metadata_group,
        }),
        root_credentials,
    ))
}

const fn metadata_voters(
    topology: &TcpTopology,
    group: Option<&recovery::RestoredMetadataGroup>,
) -> Option<u8> {
    match group {
        Some(group) if group.learner.is_some() => None,
        Some(group) => Some(group.configuration.members().len()),
        None => Some(topology.replica_count),
    }
}

/// A learner has no voting group. A sole voter has no peer to answer a
/// pending proof from an earlier group, so use the committed replay watermark.
async fn restore_storage_revision(
    system_path: &str,
    voting_group: Option<u8>,
    marked_pending: bool,
    committed_op: u64,
) -> Result<(), ServerError> {
    match voting_group {
        Some(1) => {
            if storage_revision(system_path).await? == Some(STORAGE_REVISION_PENDING) {
                record_storage_revision(system_path, committed_op).await?;
            }
        }
        Some(_) if !marked_pending => {
            record_storage_revision(system_path, STORAGE_REVISION_PENDING).await?;
        }
        _ => {}
    }
    Ok(())
}

fn metadata_recovery_identity(
    topology: &TcpTopology,
    storage: StorageIncarnation,
    bootstrap: Option<MetadataBootstrap>,
) -> Result<MetadataRecoveryIdentity, ServerError> {
    let identity = ReplicaIdentity {
        cluster: topology.cluster_id,
        replica_id: topology.self_replica_id,
        replica_count: topology.replica_count,
    };
    Ok(match bootstrap {
        Some(bootstrap) => {
            let replica_count = bootstrap.in_force().members().len();
            MetadataRecoveryIdentity::Bootstrapped(Box::new(BootstrappedIdentity {
                identity: ReplicaIdentity {
                    replica_count,
                    ..identity
                },
                storage,
                bootstrap,
            }))
        }
        None if let Some(admission) = &topology.admission => {
            let group = admission.learner_configuration()?;
            let identity = ReplicaIdentity {
                replica_count: group
                    .as_ref()
                    .map_or(identity.replica_count, |group| group.members().len()),
                ..identity
            };
            MetadataRecoveryIdentity::AdmittedLearner(identity, group.map(Box::new))
        }
        None => MetadataRecoveryIdentity::Voter(identity),
    })
}

/// Refuse recovered metadata whose roster does not match the configured node
/// count.
fn check_recovered_roster(
    mux_stm: &ServerMuxStateMachine,
    replica_count: u8,
) -> Result<(), ServerError> {
    if let Some(formed) = mux_stm
        .streams()
        .read(|inner| inner.cluster.static_roster_size())
        .filter(|formed| *formed != usize::from(replica_count))
    {
        return Err(ServerError::StaticRosterChanged {
            configured: replica_count,
            formed,
        });
    }
    if let Some((namespace, node)) = mux_stm.streams().member_outside_cluster(replica_count) {
        return Err(ServerError::PartitionMemberOutsideCluster {
            namespace_raw: namespace.inner(),
            node,
            nodes: replica_count,
        });
    }
    Ok(())
}

/// Resolve the voters this node retired against the disks that metadata knows,
/// record the result when it changed, and hand the bus the nodes it fences.
async fn resolve_retired_nodes(
    env: &ShardEnv<'_>,
    mux_stm: &ServerMuxStateMachine,
) -> Result<(), ServerError> {
    let ShardEnv {
        config,
        topology,
        bus,
        ..
    } = *env;
    // Before any replica link exists, so no frame of a retired voter is let in.
    let system_path = config.get_system_path();
    let retired = retired_nodes::load(Path::new(&system_path)).await?;
    let occupants = mux_stm
        .streams()
        .read(|inner| retired_nodes::disk_occupants(&inner.cluster));
    let (resolved, blocked) = retired.resolve(topology.replica_count, &occupants);
    if resolved != retired {
        retired_nodes::record(Path::new(&system_path), &resolved).await?;
    }
    if blocked != 0 && !occupants.is_empty() {
        let slots: Vec<u8> = (0..u8::try_from(u32::BITS).unwrap_or(u8::MAX))
            .filter(|slot| blocked & (1 << slot) != 0)
            .collect();
        warn!(
            "This node retired slots {slots:?} as lost and no disk of theirs is known. \
             They stay fenced until each restarts with an empty data directory."
        );
    }
    bus.set_retired_nodes(resolved.enforced(&occupants));
    Ok(())
}

/// Shard 0 sends each peer a bundle of read handles over the metadata it
/// recovered. A peer has no bundle sender, and sends nothing.
async fn send_metadata_bundles(
    env: &ShardEnv<'_>,
    pending_bundle_tx: Option<MetadataBundleTx>,
    mux_stm: &ServerMuxStateMachine,
    change_log: &MetadataChangeLog,
) -> Result<(), ServerError> {
    if let Some(bundle_tx) = pending_bundle_tx {
        broadcast_metadata_bundle(
            env.shard_id,
            &bundle_tx,
            ServerMetadataBundle {
                states: mux_stm.factory_bundle(),
                change_log: change_log.factory(),
            },
            env.total_shards.saturating_sub(1),
            env.shutdown_flag,
            env.poll_interval,
        )
        .await?;
    }
    Ok(())
}

/// This shard's metadata over the shared state machine, with its settings from
/// the config. Consensus, journal and snapshot live only on shard 0.
fn assemble_metadata(
    env: &ShardEnv<'_>,
    owner_state: Option<RecoveredOwnerState>,
    mux_stm: &Rc<ServerMuxStateMachine>,
    change_log: &Rc<MetadataChangeLog>,
) -> Result<ServerMetadata, ServerError> {
    let ShardEnv {
        config,
        topology,
        bus,
        ..
    } = *env;
    // Metadata consensus + journal + snapshot live only on shard 0.
    // `IggyShard::tick_metadata` short-circuits when `consensus.is_none()`,
    // so peer shards have no caller that reads `journal` or `snapshot`.
    let (
        metadata_consensus,
        journal_for_metadata,
        snapshot_for_metadata,
        superblock_for_metadata,
        snapshot_checksum,
        recovered_client_table,
    ) = if let Some(owner) = owner_state {
        // `recover()` already opened the superblock, read `recovered_state`, and
        // verified the on-disk snapshot against its checkpoint pairing BEFORE decoding
        // it. Reuse that superblock rather than re-opening it, which would fork the
        // ping-pong sequence counter. Consensus recovers its true (view, log_view)
        // from `recovered_state` instead of inferring a stale view from the WAL.
        let consensus = restore_metadata_consensus(&owner, topology, config, Rc::clone(bus))?;
        let superblock = Rc::new(owner.superblock);
        (
            Some(consensus),
            Some(owner.journal),
            owner.snapshot,
            Some(superblock),
            owner.snapshot_checkpoint.1,
            Some(owner.client_table),
        )
    } else {
        (None, None, None, None, 0, None)
    };
    let metadata = ServerMetadata::new(
        metadata_consensus,
        journal_for_metadata,
        snapshot_for_metadata,
        superblock_for_metadata,
        Rc::clone(mux_stm),
        Some(PathBuf::from(&config.path)),
    )
    .with_applied_frontier(Arc::clone(env.frontier))
    .with_change_log(Rc::clone(change_log));
    metadata.seed_applied_frontier_from_consensus();
    // Size the VSR client table before listeners bind and any client registers.
    // Must precede the recovered-table install below: the setter rebuilds the
    // table from scratch, so running it afterwards would drop every resumed
    // session (and trip its empty-table assert).
    metadata.set_clients_table_max(config.metadata.clients_table_max);
    metadata.set_partitions_max(config.metadata.partitions_max);
    metadata.set_default_replication_factor(config.cluster.default_replication_factor.factor());
    metadata.set_geo_origin_configured(!config.geo.origin.is_empty());
    metadata.set_static_roster(topology.replica_count);
    metadata.set_pinned_slots(
        bus.replica_handshake_ctx()
            .and_then(|ctx| ctx.tls.as_deref())
            .and_then(|tls| {
                (!tls.voter_certificates.is_empty()).then(|| {
                    (0..CLUSTER_NODE_SLOTS)
                        .zip(&tls.voter_certificates)
                        .filter(|(_, pin)| pin.is_some())
                        .fold(0, |slots, (slot, _)| slots | (1 << slot))
                })
            }),
    );
    let mut racks = vec![None; config.cluster.nodes.len()];
    for node in &config.cluster.nodes {
        if let Some(rack) = racks.get_mut(usize::from(node.replica_id)) {
            rack.clone_from(&node.rack);
        }
    }
    metadata.set_node_racks(&racks);
    metadata.set_max_tokens_per_user(config.personal_access_token.max_tokens_per_user);
    // Reinstall the sessions recovery restored from the checkpoint and the WAL
    // suffix, so a rebooted node dedups retries and admits continuations from
    // clients that kept their identity across the restart (IGGY-137). Recovery
    // sized this table from the same config value, so the install preserves the
    // configured cap.
    if let Some(client_table) = recovered_client_table {
        // Refusal (a client registered before this ran) keeps the live table
        // and is logged by the callee; boot continues either way.
        let _: bool = metadata.install_client_table(client_table);
    }
    // Seed the coordinator's last-checkpoint pairing so the first post-boot
    // view-change superblock write records the real (checkpoint_op, checksum)
    // instead of (0, 0). Peer shards and a node without a checkpoint hold no
    // snapshot, and a new coordinator already records no checkpoint.
    // The seed takes the segment files that the recovered root lists, so the
    // first root that drops one removes its file.
    if let Some(snapshot) = metadata.snapshot.as_ref() {
        metadata.seed_checkpoint_ref(snapshot, snapshot_checksum);
    }
    // Keep the forced-checkpoint margin >= the configured prepare-queue
    // depth: ops already pipelined while a checkpoint runs append into that
    // margin (config validation keeps journal_slots >= 4x this).
    metadata.set_checkpoint_margin(config.metadata.checkpoint_margin());
    Ok(metadata)
}

/// Build this shard's `IggyShard`. Returns the clones of the senders and of the
/// metrics that shard 0's commit notifier takes, and the built shard.
async fn build_shard(
    env: &ShardEnv<'_>,
    metadata: ServerMetadata,
    senders: Vec<TaggedSender>,
    inbox: ShardReceiver<ShardFrame>,
    reply_inbox: ShardReceiver<ShardFrame>,
    partition_memory: PartitionMemory,
) -> Result<(Vec<TaggedSender>, ShardMetrics, ShardBuild), ServerError> {
    let shard_metrics = env.shard_metrics_all[usize::from(env.shard_id)].clone();
    // Notifier install deferred until after tick handler wires below.
    let senders_for_notifier = senders.clone();
    let metrics_for_notifier = shard_metrics.clone();
    // Heap-pin like `run_shard_thread` pins `shard_main`: the builder future
    // carries the whole shard construction state machine and outgrew clippy's
    // `large_futures` cap; one allocation per shard startup.
    let build = Box::pin(build_shard_for_thread(
        env.shard_id,
        env.total_shards,
        env.config,
        env.topology,
        ShardParts {
            metadata,
            bus: Rc::clone(env.bus),
            senders,
            inbox,
            reply_inbox,
            metrics: shard_metrics,
        },
        env.roster_cells,
        partition_memory,
    ))
    .await?;
    Ok((senders_for_notifier, metrics_for_notifier, build))
}

/// Shard 0 publishes the metadata primary that its consensus advertises into
/// the roster cell, every 100 ms.
fn spawn_metadata_primary_publisher(shard: &Rc<ServerShard>, roster_cells: &RosterCells) {
    let publisher_shard = Rc::clone(shard);
    let publisher_primary = Arc::clone(&roster_cells.metadata_primary);
    compio::runtime::spawn(async move {
        loop {
            if let Some(consensus) = publisher_shard.plane.metadata().consensus.as_ref() {
                let primary = consensus.advertised_primary_node();
                publisher_primary.store(
                    primary.unwrap_or(crate::cluster_meta::METADATA_PRIMARY_UNKNOWN),
                    Ordering::Relaxed,
                );
            }
            compio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    })
    .detach();
}

/// Start the tasks of a built shard: the reconciler's tick handler, shard 0's
/// metadata wiring, the message pump, the reconciler and the background loops.
/// Returns the pump task, the reconciler context and the stop senders of the
/// loops.
async fn start_shard_tasks(
    built: &BuiltShard<'_>,
    senders_for_notifier: Vec<TaggedSender>,
    metrics_for_notifier: ShardMetrics,
    recorded: Option<MetadataBootstrap>,
    unbuilt: Vec<(IggyNamespace, u64)>,
    chain_rebuilds: Vec<(IggyNamespace, StoreViewRequest)>,
) -> Result<(Option<PumpHandle>, Rc<ReconcilerCtx>, StopSignals), ServerError> {
    let BuiltShard {
        env,
        shard,
        sessions,
        ..
    } = *built;
    let ShardEnv {
        shard_id,
        config,
        bus,
        ..
    } = *env;
    // Tick handler must install before the notifier so early commits
    // do not broadcast ticks whose handler slot is still `None`.
    let (reconcile_wake_tx, reconcile_wake_rx) = channel::<()>(1);
    let (reconcile_stop_tx, reconcile_stop_rx) = channel::<()>(1);
    crate::partition_reconciler::install_tick_handler(shard, reconcile_wake_tx);

    // Only shard 0 commits metadata.
    if shard_id == 0 {
        wire_metadata_owner(built, senders_for_notifier, metrics_for_notifier, recorded).await?;
    } else {
        drop(senders_for_notifier);
        drop(metrics_for_notifier);
    }

    let (pump_stop_tx, pump_handle) = spawn_message_pump(shard, env.shutdown_flag);
    let reconciler_ctx = start_reconciler(
        built,
        unbuilt,
        chain_rebuilds,
        reconcile_wake_rx,
        reconcile_stop_rx,
    );
    let heartbeat_stop_tx = spawn_heartbeat_verifier(config, bus, shard, sessions);
    let pat_cleaner_stop = spawn_pat_cleaner(shard_id, config, bus, shard);
    let stream_key_rewrapper_stop = spawn_stream_key_rewrapper(shard_id, config, bus, shard)?;
    let (store_identity_stop, geo_peers_stop) = start_store_and_geo_peers(env, shard);
    let segment_cleaner_stop = spawn_segment_cleaner(config, bus, shard);
    let stop_signals = StopSignals {
        pump: pump_stop_tx,
        reconciler: reconcile_stop_tx,
        heartbeat: heartbeat_stop_tx,
        pat_cleaner: pat_cleaner_stop,
        stream_key_rewrapper: stream_key_rewrapper_stop,
        segment_cleaner: segment_cleaner_stop,
        store_identity: store_identity_stop,
        geo_peers: geo_peers_stop,
        sysinfo_printer: None,
        consumer_group_liveness: None,
    };

    // One keep-alive per process, so shard 0 owns it. Started before the
    // listeners bind: systemd counts `WatchdogSec=` from unit start, not from
    // `READY=1`, so a slow recovery must not look like a hang.
    #[cfg(feature = "systemd")]
    if shard_id == 0 {
        systemd::spawn_watchdog(bus);
    }
    Ok((pump_handle, reconciler_ctx, stop_signals))
}

/// Shard 0 alone commits metadata: install its commit notifier, its checkpoint
/// spawner and its join authority, and in cluster mode start the learner sync
/// and the driver of metadata transitions.
async fn wire_metadata_owner(
    built: &BuiltShard<'_>,
    senders_for_notifier: Vec<TaggedSender>,
    metrics_for_notifier: ShardMetrics,
    recorded: Option<MetadataBootstrap>,
) -> Result<(), ServerError> {
    let BuiltShard { env, shard, .. } = *built;
    let ShardEnv {
        config,
        topology,
        data_dir,
        bus,
        shutdown_flag,
        ..
    } = *env;
    let notifier = make_metadata_commit_notifier(senders_for_notifier, metrics_for_notifier);
    shard.plane.metadata().set_commit_notifier(Some(notifier));
    install_checkpoint_spawner(shard);
    // Seeds answer join links before any listener accepts them.
    bus.set_join_authority(Rc::new(ServerJoinAuthority::new(
        Rc::downgrade(shard),
        config,
    )));
    if config.cluster.enabled {
        let own = topology.admission.as_ref().map(|admission| Learner {
            node: admission.slot,
            incarnation: admission.storage_incarnation,
        });
        learners::spawn_learner_sync(
            shard,
            bus,
            learners::LearnerSync::new(
                own,
                topology.admission.as_ref().and_then(|record| {
                    record.configuration.as_ref().map(|group| {
                        (
                            record.directory_revision,
                            group.released_slots,
                            group
                                .members
                                .iter()
                                .filter(|peer| {
                                    !record.voters.iter().any(|(slot, _)| *slot == peer.slot)
                                })
                                .cloned()
                                .collect(),
                        )
                    })
                }),
            ),
            Arc::clone(shutdown_flag),
        );
        let storage =
            storage_identity::load(data_dir, topology.cluster_id, topology.self_replica_id)
                .await?
                .map_or(StorageIncarnation::UNBOUND, |identity| {
                    identity.storage_incarnation
                });
        let static_endpoints = config
            .cluster
            .roster_replica_endpoints()
            .map(|(slot, endpoint)| {
                let certificate = bus
                    .replica_handshake_ctx()
                    .and_then(|ctx| ctx.tls.as_deref())
                    .and_then(|tls| {
                        tls.voter_certificates
                            .get(usize::from(slot))
                            .copied()
                            .flatten()
                    });
                consensus::BootstrapEndpoint {
                    slot,
                    endpoint,
                    certificate,
                    storage_incarnation: StorageIncarnation::UNBOUND,
                }
            })
            .collect();
        metadata_transition::spawn_metadata_transition_driver(
            shard,
            bus,
            metadata_transition::MetadataTransitionDriver::new(
                data_dir.to_path_buf(),
                topology.cluster_id,
                topology.self_replica_id,
                storage,
                static_endpoints,
                recorded,
                PathBuf::from(config.get_system_path()),
            ),
            config.cluster.nodes.clone(),
            Arc::clone(shutdown_flag),
        );
    }
    Ok(())
}

/// Spawn this shard's message pump. Returns its stop sender and its task.
fn spawn_message_pump(
    shard: &Rc<ServerShard>,
    shutdown_flag: &Arc<AtomicBool>,
) -> (Sender<()>, Option<PumpHandle>) {
    // The pump task also drives the consensus timer tick (heartbeats, prepare
    // retransmit, view-change timeouts) as a select! arm, serialized with frame
    // processing - see `run_message_pump`.
    let (pump_stop_tx, pump_stop_rx) = channel(1);
    let pump_shard = Rc::clone(shard);
    // Owned and awaited by shard_main at exit, NOT `track_background`: the
    // background drain runs inside `bus.shutdown()`, which the Ctrl-C path
    // never drives (the watchdog stands down when the token fires), so a
    // tracked pump would be cancelled by runtime teardown mid final-flush
    // and every graceful shutdown would silently drop the committed journal
    // tail that had not hit a flush threshold yet.
    let pump_shutdown_flag = Arc::clone(shutdown_flag);
    let pump_handle = Some(compio::runtime::spawn(async move {
        // The pump itself flips the shared flag when a commit fault stops it,
        // BEFORE its final flush, so a flush stalling on the failed device
        // still reaches the watchdog and the bounded drain. Every sibling
        // shard's watchdog drives its own graceful stop off the same flag;
        // this shard's watchdog is what fires the token `shard_main` is
        // parked on. The store below backstops the one fault the pump can
        // only observe after that flip: a partition fenced by the final
        // flush itself.
        let fatal = pump_shard
            .run_message_pump(pump_stop_rx, Arc::clone(&pump_shutdown_flag))
            .await;
        if fatal.is_some() {
            pump_shutdown_flag.store(true, Ordering::Relaxed);
        }
        fatal
    }));
    (pump_stop_tx, pump_handle)
}

/// Start the partition reconciler of this shard, with the partitions that the
/// build left unbuilt. Returns its context.
fn start_reconciler(
    built: &BuiltShard<'_>,
    unbuilt: Vec<(IggyNamespace, u64)>,
    chain_rebuilds: Vec<(IggyNamespace, StoreViewRequest)>,
    reconcile_wake_rx: ShardReceiver<()>,
    reconcile_stop_rx: ShardReceiver<()>,
) -> Rc<ReconcilerCtx> {
    let BuiltShard { env, shard, .. } = *built;
    let ShardEnv {
        config,
        topology,
        bus,
        ..
    } = *env;
    let reconciler_ctx = Rc::new(ReconcilerCtx::new(
        Rc::clone(shard),
        Rc::new(config.clone()),
        topology.cluster_id,
        topology.self_replica_id,
        topology.replica_count,
    ));
    reconciler_ctx.mark_unbuilt(unbuilt);
    reconciler_ctx.await_chain_rebuilds(chain_rebuilds);
    let reconcile_periodic = config.sharding.reconcile_periodic_interval.get_duration();
    let reconciler_handle = compio::runtime::spawn({
        let ctx = Rc::clone(&reconciler_ctx);
        async move {
            crate::partition_reconciler::run_reconciler(
                ctx,
                reconcile_wake_rx,
                reconcile_stop_rx,
                reconcile_periodic,
            )
            .await;
        }
    });
    bus.track_background(reconciler_handle);
    reconciler_ctx
}

/// The heartbeat verifier of this shard, when heartbeats are on. Returns its
/// stop sender.
fn spawn_heartbeat_verifier(
    config: &ServerConfig,
    bus: &Rc<IggyMessageBus>,
    shard: &Rc<ServerShard>,
    sessions: &Rc<RefCell<SessionManager>>,
) -> Option<Sender<()>> {
    // Per-shard heartbeat verifier: evicts group-member connections that stop
    // pinging. Lease expiry, not eviction, ends their sessions. Gated on
    // config so a deployment without heartbeats never evicts a live client.
    if config.heartbeat.enabled {
        let (hb_stop_tx, hb_stop_rx) = channel::<()>(1);
        let hb_shard = Rc::clone(shard);
        let hb_sessions = Rc::clone(sessions);
        let hb_interval = config.heartbeat.interval.get_duration();
        let hb_max_age = config.heartbeat.session_timeout();
        let hb_handle = compio::runtime::spawn(async move {
            crate::dispatch::session_ops::run_heartbeat_verifier(
                hb_shard,
                hb_sessions,
                hb_interval,
                hb_max_age,
                hb_stop_rx,
            )
            .await;
        });
        bus.track_background(hb_handle);
        Some(hb_stop_tx)
    } else {
        None
    }
}

/// Shard 0's cleaner of expired personal access tokens, when it is on. Returns
/// its stop sender.
fn spawn_pat_cleaner(
    shard_id: u16,
    config: &ServerConfig,
    bus: &Rc<IggyMessageBus>,
    shard: &Rc<ServerShard>,
) -> Option<Sender<()>> {
    // Expired-PAT cleaner: shard 0 only (it owns the metadata consensus
    // group) and only when enabled. Each pass no-ops unless this node is
    // the caught-up metadata primary, so the delete is proposed once and
    // replicated to every replica.
    if shard_id == 0 && config.personal_access_token.cleaner.enabled {
        let (cleaner_stop_tx, cleaner_stop_rx) = channel(1);
        let cleaner_shard = Rc::clone(shard);
        let interval = config.personal_access_token.cleaner.interval.get_duration();
        let cleaner_handle = compio::runtime::spawn(async move {
            crate::personal_access_token_cleaner::run_pat_cleaner(
                cleaner_shard,
                cleaner_stop_rx,
                interval,
            )
            .await;
        });
        bus.track_background(cleaner_handle);
        Some(cleaner_stop_tx)
    } else {
        None
    }
}

/// Shard 0's stream key rewrapper, while this node's keys call for a rotation.
/// Returns its stop sender.
fn spawn_stream_key_rewrapper(
    shard_id: u16,
    config: &ServerConfig,
    bus: &Rc<IggyMessageBus>,
    shard: &Rc<ServerShard>,
) -> Result<Option<Sender<()>>, ServerError> {
    // Stream key rewrapper: shard 0 only, and only while this node's keys call
    // for a rotation, since otherwise no stored set can differ from its target.
    // Retired fingerprints matter only to the rewrapper, so only its context
    // holds them. Each sweep no-ops unless this node is the caught-up metadata
    // primary, so a rotation is replicated once to every replica.
    let rewrap_context = if shard_id == 0 {
        Some(
            (*shard.plane.partitions().key_context())
                .clone()
                .with_retired_kek_fingerprints(&config.encryption.retired_kek_fingerprints)
                .map_err(|error| ServerError::Iggy(Box::new(error)))?,
        )
    } else {
        None
    };
    Ok(match rewrap_context {
        Some(rewrap_context) if rewrap_context.rotating() => {
            let (rewrapper_stop_tx, rewrapper_stop_rx) = channel(1);
            let rewrapper_shard = Rc::clone(shard);
            let rewrapper_handle = compio::runtime::spawn(async move {
                crate::stream_key_rewrapper::run_stream_key_rewrapper(
                    rewrapper_shard,
                    rewrap_context,
                    rewrapper_stop_rx,
                )
                .await;
            });
            bus.track_background(rewrapper_handle);
            Some(rewrapper_stop_tx)
        }
        _ => None,
    })
}

/// Start the store identity check of the tiered storage and the geo peers of
/// this shard. Returns their stop senders.
fn start_store_and_geo_peers(
    env: &ShardEnv<'_>,
    shard: &Rc<ServerShard>,
) -> (Option<Sender<()>>, Option<Sender<()>>) {
    let ShardEnv {
        config,
        topology,
        bus,
        tiered_store,
        geo_peer_statuses,
        geo_peer_auth,
        geo_links,
        ..
    } = *env;
    shard.set_long_term_rewrite_max_interval(
        config.geo.long_term_rewrite_max_interval.get_duration(),
    );
    let store_identity_stop = crate::tiered_storage::start(
        &config.tiered_storage,
        crate::origin_recovery::OriginRecovery::from_config(&config.geo),
        bus,
        shard,
        topology.self_replica_id,
        topology.replica_count,
        tiered_store,
    );
    let geo_peers_stop = crate::geo_peers::start(
        &config.geo,
        &config.tiered_storage,
        bus,
        shard,
        geo_peer_statuses,
        geo_peer_auth,
    );
    crate::geo_links::start(shard, geo_links);
    shard.set_link_hold_settings(crate::geo_links::hold_settings(&config.geo));
    shard.set_geo_positions(crate::peer_positions::settings(&config.geo, geo_links));
    // Every shard pulls the linked shadow partitions whose log it leads. A
    // cluster without an origin has no name the origins keep its position
    // under, so it pulls nothing.
    if !config.geo.origin.is_empty() {
        let pulls = compio::runtime::spawn(shard::link_pulls::run_link_pulls(
            Rc::clone(shard),
            crate::geo_links::pull_settings(&config.geo),
            bus.token(),
        ));
        bus.track_background(pulls);
    }
    (store_identity_stop, geo_peers_stop)
}

/// The segment cleaner of this shard, when the data maintenance config turns it
/// on. Returns its stop sender.
fn spawn_segment_cleaner(
    config: &ServerConfig,
    bus: &Rc<IggyMessageBus>,
    shard: &Rc<ServerShard>,
) -> Option<Sender<()>> {
    // Segment cleaner: runs on every shard (each replica trims its own log,
    // primary and backup alike). Local and unreplicated; gated by the shared
    // data-maintenance config.
    if config.data_maintenance.messages.cleaner_enabled {
        let (stop_tx, stop_rx) = channel(1);
        let cleaner_shard = Rc::clone(shard);
        let interval = config.data_maintenance.messages.interval.get_duration();
        let cleaner_handle = compio::runtime::spawn(async move {
            crate::segment_cleaner::run_segment_cleaner(cleaner_shard, stop_rx, interval).await;
        });
        bus.track_background(cleaner_handle);
        Some(stop_tx)
    } else {
        None
    }
}

/// Shard 0 waits until every peer has loaded its partitions. A peer reports
/// that it has.
async fn pass_bootstrap_barrier(
    env: &ShardEnv<'_>,
    barrier: BootstrapBarrier,
) -> Result<(), ServerError> {
    match barrier {
        BootstrapBarrier::Owner { ready_rx } => {
            await_bootstrap_complete(
                &ready_rx,
                usize::from(env.total_shards.saturating_sub(1)),
                env.shutdown_flag,
                env.poll_interval,
            )
            .await?;
        }
        BootstrapBarrier::Waiter { ready_tx } => {
            signal_bootstrap_complete(
                env.shard_id,
                &ready_tx,
                env.shutdown_flag,
                env.poll_interval,
            )
            .await?;
        }
    }
    Ok(())
}

/// Serve until the bus stops: shard 0 binds the listeners and starts the
/// consumer group liveness loop and the sysinfo printer, then the shard arms its
/// primary handoff, waits for the stop, and drains.
#[expect(
    clippy::too_many_arguments,
    reason = "shard 0 needs the started shared memory link beside the other listener inputs"
)]
async fn serve_shard(
    built: &BuiltShard<'_>,
    consumer_group_liveness: Rc<RefCell<ConsumerGroupLiveness>>,
    root_credentials: Option<&RootCredentials>,
    ipc_started: Option<ipc::IpcStarted>,
    primary_handoff: Arc<PrimaryHandoffGate>,
    stop_signals: &mut StopSignals,
    pump_handle: &mut Option<PumpHandle>,
    shutdown_watchdog: &mut Option<compio::runtime::JoinHandle<()>>,
) -> Result<(), ServerError> {
    let BuiltShard { env, shard, .. } = *built;
    let ShardEnv {
        shard_id,
        config,
        topology,
        bus,
        shutdown_flag,
        poll_interval,
        ..
    } = *env;
    // Listeners (replica + every client transport) bind on shard 0 only.
    // The coordinator delegates TCP/WS/TCP-TLS/WSS before any handshake;
    // the destination shard owns all connection state and I/O.
    // QUIC terminates locally on shard 0 through its shared UDP endpoint.
    if shard_id == 0 {
        start_listeners(
            built,
            &consumer_group_liveness,
            root_credentials,
            ipc_started,
            stop_signals,
            pump_handle,
            shutdown_watchdog,
        )
        .await?;
    }

    if shard_id == 0 {
        stop_signals.consumer_group_liveness = Some(spawn_consumer_group_liveness(
            config,
            bus,
            shard,
            consumer_group_liveness,
        ));
    }

    // Shard 0 only, since the line describes the whole process. After the
    // bootstrap barrier: before it, a peer that still recovers times out the
    // client gather, and each tick would warn and print zero clients. A zero
    // interval disables it.
    let sysinfo_print_interval = config.logging.sysinfo_print_interval;
    if shard_id == 0 && !sysinfo_print_interval.is_zero() {
        stop_signals.sysinfo_printer =
            Some(spawn_sysinfo_printer(bus, shard, sysinfo_print_interval));
    }

    // Only here, so a stop during boot starts the shutdown at once.
    let _primary_handoff = primary_handoff.runs_on(topology.replica_count).then(|| {
        spawn_primary_handoff(
            Rc::clone(shard),
            primary_handoff,
            Arc::clone(shutdown_flag),
            poll_interval,
        )
    });

    bus.token().wait().await;
    #[cfg(feature = "systemd")]
    if shard_id == 0 {
        systemd::notify_stopping();
    }
    stop_signals.fire();

    // Await the watchdog even when the drain verdict is an error: the token
    // has fired, so it either stands down within one poll interval or is
    // mid-`bus.shutdown()`, and dropping it there truncates in-flight
    // client replies.
    let pump_verdict = await_pump_drain(pump_handle.take(), config, shard_id).await;
    join_shutdown_watchdog(shutdown_watchdog).await;
    pump_verdict?;

    info!(shard = shard_id, "server shard exited cleanly");
    Ok(())
}

/// Shard 0 binds the replica listener and every client listener. When a bind
/// fails, it stops the loops of the shard, drains the pump, detaches the
/// watchdog, and returns the bind error.
async fn start_listeners(
    built: &BuiltShard<'_>,
    consumer_group_liveness: &Rc<RefCell<ConsumerGroupLiveness>>,
    root_credentials: Option<&RootCredentials>,
    ipc_started: Option<ipc::IpcStarted>,
    stop_signals: &StopSignals,
    pump_handle: &mut Option<PumpHandle>,
    shutdown_watchdog: &mut Option<compio::runtime::JoinHandle<()>>,
) -> Result<(), ServerError> {
    let BuiltShard {
        env,
        shard,
        sessions,
        shard_handle,
    } = *built;
    let ShardEnv {
        shard_id,
        config,
        topology,
        bus,
        shard_metrics_all,
        ..
    } = *env;
    #[expect(
        clippy::expect_used,
        reason = "`IggyShardBuilder::build` attaches a coordinator to the shard with id 0, \
                  and `serve_shard` calls this function only on shard 0"
    )]
    let coord = shard
        .coordinator()
        .expect("shard 0 always has a coordinator attached by the builder");
    // The request handler strands every frame until the weak
    // self-reference is backfilled, so the build must have done that
    // before the first listener binds.
    debug_assert!(
        shard_handle
            .borrow()
            .as_ref()
            .is_some_and(|weak| weak.upgrade().is_some()),
        "shard self-reference must be backfilled before listeners bind"
    );
    let (accepted_replica, dialed_replica) = make_replica_delegation_fns(Rc::clone(&coord), bus);
    let close_coord = Rc::clone(&coord);
    bus.set_replica_link_close_fn(Box::new(move |owner, link| {
        close_coord.close_replica_link(owner, link);
    }));
    let connections = Rc::new(client_connection_cap(config.message_bus.connections_max));
    let ipc_listening = ipc::start_listener(shard, &coord, &connections, config, ipc_started);
    let accepted_client =
        make_shard_zero_client_accept_fns(coord, bus, shard.client_request_handler(), &connections);
    let roster = sessions.borrow().cluster_roster();

    let started = match ipc_listening {
        Ok(()) => {
            start_tcp_runtime(
                shard,
                Rc::clone(consumer_group_liveness),
                config,
                topology,
                ListenerWiring {
                    roster,
                    accepted_replica,
                    dialed_replica,
                    accepted_clients: accepted_client,
                    connections: &connections,
                },
                shard_metrics_all,
                root_credentials,
            )
            .await
        }
        Err(error) => Err(error),
    };
    if let Err(error) = started {
        stop_signals.fire();
        // The bind failure is the primary fault; the drain verdict only
        // matters for the log it emits.
        let _: Option<()> = await_pump_drain(pump_handle.take(), config, shard_id)
            .await
            .ok();
        // Neither the flag nor the bus token has fired yet on this path,
        // so the watchdog is still idle-looping; awaiting it would hang.
        // Detach and let `run_shard_thread`'s unwind flip the flag.
        if let Some(watchdog) = shutdown_watchdog.take() {
            watchdog.detach();
        }
        return Err(error);
    }

    // Every enabled client transport is bound and accepting by here, so
    // this is the first point at which a unit ordered after us may dial.
    #[cfg(feature = "systemd")]
    if !bus.token().is_triggered() {
        systemd::notify_ready();
    }
    Ok(())
}

/// Shard 0's consumer group liveness loop. Returns its stop sender.
fn spawn_consumer_group_liveness(
    config: &ServerConfig,
    bus: &Rc<IggyMessageBus>,
    shard: &Rc<ServerShard>,
    consumer_group_liveness: Rc<RefCell<ConsumerGroupLiveness>>,
) -> Sender<()> {
    let (stop_tx, stop_rx) = channel(1);
    let cleaner_shard = Rc::clone(shard);
    let shutdown = bus.token();
    let interval = config.consumer_group.heartbeat_interval.get_duration();
    let timeout = config.heartbeat.session_timeout();
    let system_path = config.get_system_path();
    let handle = compio::runtime::spawn(async move {
        crate::consumer_group::liveness::run(
            cleaner_shard,
            consumer_group_liveness,
            stop_rx,
            shutdown,
            interval,
            timeout,
            system_path,
        )
        .await;
    });
    bus.track_background(handle);
    stop_tx
}

/// Shard 0's printer of the system information line. Returns its stop sender.
fn spawn_sysinfo_printer(
    bus: &Rc<IggyMessageBus>,
    shard: &Rc<ServerShard>,
    sysinfo_print_interval: IggyDuration,
) -> Sender<()> {
    let (stop_tx, stop_rx) = channel(1);
    let printer_shard = Rc::clone(shard);
    let interval = sysinfo_print_interval.get_duration();
    let handle = compio::runtime::spawn(async move {
        crate::sysinfo_printer::run_sysinfo_printer(printer_shard, stop_rx, interval).await;
    });
    bus.track_background(handle);
    stop_tx
}

/// Skipping shard 0 on a node with one shard leaves no shard to own a
/// partition, so the node refuses to start with it.
fn check_partition_shards(partition_shards: PartitionShards) -> Result<(), ServerError> {
    if partition_shards.skip_shard_zero() && partition_shards.shard_count() == 1 {
        error!(
            "cluster.coordinator.skip_shard_zero_for_partitions is true, but the node runs 1 shard, \
             so no shard can own a partition. Set it to false, or give the node more than one shard \
             with sharding.cpu_allocation."
        );
        return Err(ServerError::Config(
            configs::ConfigurationError::InvalidConfigurationValue,
        ));
    }
    Ok(())
}

/// Whether a replica link on shard 0 carries partition frames although no
/// partition is placed there: link 0 to at least one peer, for the other
/// shards of its range. With one link per shard that range holds only shard
/// 0, so the replicas flag moves no link and the link carries no partition
/// frame.
const fn partition_frames_cross_shard_zero(
    cluster: &ClusterConfig,
    total_shards: u16,
    links: u16,
) -> bool {
    let coordinator = &cluster.coordinator;
    cluster.enabled
        && cluster.nodes.len() > 1
        && coordinator.skip_shard_zero_for_partitions
        && !coordinator.skip_shard_zero_for_replicas
        && links < total_shards
}

/// Every shard that owns partitions sheds its repair rings against an equal
/// share of the node budget, so their count decides what the budget is worth.
fn check_repair_ring_share(
    config: &PartitionConfig,
    owning_shards: u16,
) -> Result<(), ServerError> {
    let share = config.journal_memory_shard_bytes_max(owning_shards);
    let ring = config.evicted_ring_bytes_max.as_bytes_u64();
    if share == 0 {
        error!(
            "partition.journal_memory_node_bytes_max ({}) leaves no bytes for each of {owning_shards} partition shards",
            config.journal_memory_node_bytes_max
        );
        return Err(ServerError::Config(
            configs::ConfigurationError::InvalidConfigurationValue,
        ));
    }
    if share < ring {
        warn!(
            "each of {owning_shards} partition shards gets {share} bytes of partition.journal_memory_node_bytes_max, \
             less than partition.evicted_ring_bytes_max ({ring} bytes): one partition can take the share of its shard"
        );
    } else {
        info!(
            "each of {owning_shards} partition shards gets {share} bytes of partition.journal_memory_node_bytes_max"
        );
    }
    Ok(())
}

/// A share of nothing queues a checkpoint for every op, so the node refuses
/// to start with it.
fn check_wal_reload_share(config: &PartitionConfig, owning_shards: u16) -> Result<(), ServerError> {
    let share = config.wal_reload_shard_bytes_max(owning_shards);
    if share == 0 {
        error!(
            "partition.wal_reload_node_bytes_max ({}) leaves no bytes for each of {owning_shards} partition shards",
            config.wal_reload_node_bytes_max
        );
        return Err(ServerError::Config(
            configs::ConfigurationError::InvalidConfigurationValue,
        ));
    }
    info!(
        "each of {owning_shards} partition shards gets {share} bytes of partition.wal_reload_node_bytes_max"
    );
    Ok(())
}

/// Build the closure that broadcasts a
/// [`LifecycleFrame::MetadataCommitTick`] to every shard's inbox after a
/// partition-shaped metadata operation commits on shard 0.
///
/// The receiver-side partition reconciliation loop listens for these
/// wake-ups; coalescing is intentional, so `Full` is recorded as a metric
/// and dropped (the periodic tick recovers). Installed via
/// [`metadata::IggyMetadata::set_commit_notifier`] on shard 0 only, the
/// sole writer of the metadata state machine.
fn make_metadata_commit_notifier(
    senders: Vec<TaggedSender>,
    metrics: ShardMetrics,
) -> metadata::CommitNotifier {
    Rc::new(move |operation: Operation| {
        if !operation_triggers_partition_reconcile(operation) {
            return;
        }
        for sender in &senders {
            let frame = ShardFrame::lifecycle(LifecycleFrame::MetadataCommitTick);
            match sender.try_send(frame) {
                Ok(()) => {}
                Err(crossfire::TrySendError::Full(_)) => {
                    metrics.record_frame_drop(
                        frame_drop_variant::METADATA_COMMIT_TICK,
                        frame_drop_reason::FULL,
                    );
                }
                Err(crossfire::TrySendError::Disconnected(_)) => {
                    metrics.record_frame_drop(
                        frame_drop_variant::METADATA_COMMIT_TICK,
                        frame_drop_reason::DISCONNECTED,
                    );
                }
            }
        }
    })
}

/// Run the metadata checkpoint jobs of `owner_shard` as detached tasks on its bus, so
/// the commit path that starts one never waits for its snapshot write. Shard 0
/// only, the sole metadata writer.
///
/// The spawner lives inside the shard's metadata, so it holds the shard weakly.
/// A job that finds the shard gone is dropped with the metadata it would fence.
pub fn install_checkpoint_spawner<B, MJ, S, SB>(owner_shard: &Rc<ShellShard<B, MJ, S, SB>>)
where
    B: MessageBus + Clone + 'static,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let weak_shard = Rc::downgrade(owner_shard);
    let bus = owner_shard.bus.clone();
    owner_shard
        .plane
        .metadata()
        .set_checkpoint_spawner(Some(Rc::new(move |job| {
            let weak_shard = Weak::clone(&weak_shard);
            bus.spawn(async move {
                if let Some(shard) = weak_shard.upgrade() {
                    shard.plane.metadata().run_checkpoint_job(job).await;
                }
            });
        })));
}

/// Filter at the broadcast site, keeping unrelated ops off the SDK reply
/// path. Any new partition-shape op must be added here, with its reason:
///
/// - `CreateTopic`, `CreatePartitions`: unreachable, kept as defense in depth
///   against a future commit path that emits a bare op. The leader's
///   prepare-builder in `IggyMetadata` rewrites both into their
///   `*WithAssignments` form, stamping each partition's `consensus_group_id`
///   before journaling.
/// - `CreateTopicWithAssignments`, `CreatePartitionsWithAssignments`: add
///   partitions, which the reconciler materialises on the owning shard and
///   routes on the others.
/// - `DeleteStream`, `DeleteTopic`, `DeletePartitions`: begin a lifecycle
///   whose history fences the reconciler sends to each affected partition.
/// - `TruncatePartition`: leaves the partition set intact but advances the
///   per-partition delete watermark, which only the reconciler enforces on
///   disk. Omitting it defers the on-disk effect to the periodic safety tick,
///   stretching a segment delete's client-visible tail to a full
///   `reconcile_periodic_interval`.
/// - `CompleteLifecycle`: records installed fences, so the reconciler reports
///   its next batch. The last batch applies the deferred delete, whose
///   partitions or group offsets the reconciler then removes.
/// - `DeleteConsumerGroup`: begins a lifecycle whose owner fences the
///   reconciler sends to each partition of the group's topic.
///
/// `DeleteSegments` is absent by design: the leader rewrites it into
/// `TruncatePartition` before journaling, so no commit ever carries it.
const fn operation_triggers_partition_reconcile(op: Operation) -> bool {
    matches!(
        op,
        Operation::CreateTopic
            | Operation::CreateTopicWithAssignments
            | Operation::CreatePartitions
            | Operation::CreatePartitionsWithAssignments
            | Operation::DeleteTopic
            | Operation::DeleteStream
            | Operation::DeletePartitions
            | Operation::TruncatePartition
            | Operation::CompleteLifecycle
            | Operation::DeleteConsumerGroup
    )
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    reason = "test code reuses names for each step"
)]
mod tests {
    use super::*;
    use configs::cluster::ClusterCoordinatorConfig;
    use std::os::unix::fs::{MetadataExt, symlink};

    #[compio::test]
    async fn given_a_custom_data_path_when_starting_fresh_should_clear_only_its_contents() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("data");
        let config = ServerConfig {
            path: root.to_string_lossy().into_owned(),
            ..ServerConfig::default()
        };
        wipe_system_path(&config).await.unwrap();
        assert!(!root.exists());

        let external = directory.path().join("outside");
        std::fs::create_dir(&external).unwrap();
        std::fs::write(external.join("keep"), b"keep").unwrap();
        std::fs::create_dir_all(root.join("streams/nested")).unwrap();
        std::fs::write(root.join("streams/nested/log"), b"messages").unwrap();
        std::fs::write(root.join(".hidden"), b"state").unwrap();
        symlink(&external, root.join("link")).unwrap();
        symlink(&external, root.join("streams/link")).unwrap();
        let opened = std::fs::File::open(&root).unwrap();
        wipe_system_path(&config).await.unwrap();
        assert_eq!(
            opened.metadata().unwrap().ino(),
            root.metadata().unwrap().ino()
        );
        assert!(root.read_dir().unwrap().next().is_none());
        assert_eq!(std::fs::read(external.join("keep")).unwrap(), b"keep");
        wipe_system_path(&config).await.unwrap();
    }

    #[compio::test]
    async fn given_a_file_as_the_data_path_when_starting_fresh_should_fail_without_removing_it() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let config = ServerConfig {
            path: file.path().to_string_lossy().into_owned(),
            ..ServerConfig::default()
        };
        assert!(matches!(
            wipe_system_path(&config).await,
            Err(ServerError::FreshWipeFailed { .. })
        ));
        assert!(file.path().is_file());
    }

    /// The two crates keep their own copy of the bounds, and they must not
    /// drift apart.
    #[test]
    fn given_default_geo_section_when_reading_the_rewrite_ceiling_should_give_the_shard_bounds() {
        assert_eq!(
            ServerConfig::default()
                .geo
                .long_term_rewrite_max_interval
                .get_duration(),
            shard::rewrite_pacing::REWRITE_INTERVAL_MAX
        );
        assert_eq!(
            configs::geo::LONG_TERM_REWRITE_MAX_INTERVAL_MIN,
            shard::rewrite_pacing::REWRITE_INTERVAL_MIN
        );
    }

    #[compio::test]
    async fn given_missing_empty_or_previous_storage_when_booting_should_publish_this_format_without_wiping()
     {
        const PREVIOUS_DATA: &[u8] = b"data of the previous format";
        let mut logging = Logging::new(crate::VERSION);
        logging.early_init();
        let cases = [
            (false, false, None),
            (true, false, None),
            (true, true, None),
        ]
        .into_iter()
        .chain(
            PREVIOUS_STORAGE_FORMATS
                .into_iter()
                .flat_map(|previous| [(true, false, Some(previous)), (true, true, Some(previous))]),
        );
        for (exists, interrupted, previous) in cases {
            let case = format!(
                "exists {exists}, interrupted {interrupted}, previous {:?}",
                previous.map(String::from_utf8_lossy)
            );
            let directory = tempfile::tempdir().unwrap();
            let data_path = directory.path().join("data");
            let marker = data_path.join(STORAGE_FORMAT_FILE);
            let temporary = data_path.join(STORAGE_FORMAT_TEMP_FILE);
            let previous_data = data_path.join("previous-data");
            if exists {
                std::fs::create_dir(&data_path).unwrap();
            }
            if interrupted {
                std::fs::write(&temporary, b"IGGY-").unwrap();
            }
            if let Some(previous) = previous {
                std::fs::write(&marker, previous).unwrap();
                std::fs::write(&previous_data, PREVIOUS_DATA).unwrap();
            }
            let mut config = ServerConfig {
                path: data_path.to_string_lossy().into_owned(),
                ..ServerConfig::default()
            };
            config.logging.file_enabled = false;
            config.telemetry.enabled = false;
            prepare_runtime_dirs(&config, &mut logging, false)
                .await
                .unwrap_or_else(|error| panic!("{case}: {error}"));
            assert_eq!(std::fs::read(&marker).unwrap(), STORAGE_FORMAT, "{case}");
            assert!(!temporary.exists(), "{case}: the publish left its file");
            if previous.is_some() {
                assert_eq!(
                    std::fs::read(&previous_data).unwrap(),
                    PREVIOUS_DATA,
                    "{case}"
                );
            }
            let sentinel = data_path.join("existing-data");
            let bytes = b"preserve existing data";
            std::fs::write(&sentinel, bytes).unwrap();
            prepare_runtime_dirs(&config, &mut logging, false)
                .await
                .unwrap();
            assert_eq!(std::fs::read(sentinel).unwrap(), bytes);
        }
    }

    #[compio::test]
    async fn incompatible_storage_is_refused_without_changing_existing_files() {
        let directory = tempfile::tempdir().unwrap();
        let wal = directory.path().join("journal");
        let marker = directory.path().join(STORAGE_FORMAT_FILE);
        let bytes = b"existing durable data";
        std::fs::write(&wal, bytes).unwrap();
        assert!(matches!(
            validate_storage_format(directory.path()),
            Err(ServerError::UnsupportedStorage { .. })
        ));
        assert_eq!(std::fs::read(&wal).unwrap(), bytes);
        assert!(!marker.exists());
        let mangled = std::iter::once(STORAGE_FORMAT)
            .chain(PREVIOUS_STORAGE_FORMATS)
            .flat_map(|taken| [taken[..taken.len() - 1].to_vec(), [taken, b"\n"].concat()]);
        let refused = [
            b"old format\n".as_slice(),
            b"IGGY-NO-PURGE-1\n",
            b"IGGY-OWNERSHIP-HISTORY-3\n",
            b"IGGY-OWNERSHIP-HISTORY-4\n",
            b"IGGY-OWNERSHIP-HISTORY-5\n",
            b"IGGY-BOUND-GRANTS-2\n",
            b"IGGY-BOUND-GRANTS-3\n",
            b"IGGY-BOUND-GRANTS-4\n",
            b"IGGY-BOUND-GRANTS-5\n",
            b"IGGY-DURABLE-SESSIONS-3\n",
            b"IGGY-RESOURCE-OPTIONS-1\n",
            b"IGGY-METADATA-CHANGE-LOG-1\n",
            b"IGGY-METADATA-CHANGE-LOG-2\n",
            b"IGGY-METADATA-CHANGE-LOG-3\n",
            b"IGGY-TIERED-SEGMENT-CHAIN-1\n",
        ]
        .into_iter()
        .map(<[u8]>::to_vec)
        .chain(mangled);
        for format in refused {
            std::fs::write(&marker, &format).unwrap();
            assert!(matches!(
                validate_storage_format(directory.path()),
                Err(ServerError::UnsupportedStorage { .. })
            ));
            let config = ServerConfig {
                path: directory.path().to_string_lossy().into_owned(),
                ..ServerConfig::default()
            };
            let mut logging = Logging::new(crate::VERSION);
            let error = prepare_runtime_dirs(&config, &mut logging, false)
                .await
                .unwrap_err();
            assert!(matches!(error, ServerError::UnsupportedStorage { .. }));
            let diagnostic = error.to_string();
            assert!(diagnostic.contains("startup refused without modifying data"));
            assert!(diagnostic.contains("No in-place upgrade of this storage is supported"));
            assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 2);
            assert_eq!(std::fs::read(&marker).unwrap(), format);
            assert_eq!(std::fs::read(&wal).unwrap(), bytes);
        }
        for format in std::iter::once(STORAGE_FORMAT).chain(PREVIOUS_STORAGE_FORMATS) {
            std::fs::write(&marker, format).unwrap();
            assert_eq!(
                validate_storage_format(directory.path()).unwrap(),
                Some(format)
            );
            assert_eq!(
                std::fs::read(&marker).unwrap(),
                format,
                "the gate itself must write nothing"
            );
        }
    }

    #[test]
    fn given_refused_storage_when_printing_the_refusal_should_name_the_found_and_the_expected_marker()
     {
        const EXPECTED: &str = r#"this build expects "IGGY-METADATA-SEGMENTS-1\n""#;
        /// A control byte and a byte that is no UTF-8, ahead of the filler.
        const HOSTILE_PREFIX: [u8; 2] = [0x1b, 0xff];
        const FILLER: &str = "#";
        let directory = tempfile::tempdir().unwrap();
        let marker = directory.path().join(STORAGE_FORMAT_FILE);
        let refusal = || {
            validate_storage_format(directory.path())
                .unwrap_err()
                .to_string()
        };

        std::fs::write(directory.path().join("journal"), b"existing durable data").unwrap();
        let without_marker = refusal();
        assert!(
            without_marker.contains("found marker absent"),
            "{without_marker}"
        );
        assert!(without_marker.contains(EXPECTED), "{without_marker}");

        std::fs::write(&marker, b"IGGY-TIERED-SEGMENT-CHAIN-1\n").unwrap();
        let older = refusal();
        assert!(
            older.contains(r#"found marker "IGGY-TIERED-SEGMENT-CHAIN-1\n""#),
            "{older}"
        );
        assert!(older.contains(EXPECTED), "{older}");

        let mut hostile = HOSTILE_PREFIX.to_vec();
        hostile.extend(FILLER.repeat(STORAGE_FORMAT_READ_MAX * 4).bytes());
        std::fs::write(&marker, &hostile).unwrap();
        let bounded = refusal();
        assert!(
            !bounded.contains(char::from(HOSTILE_PREFIX[0])),
            "a control byte reached the text: {bounded:?}"
        );
        let printed_filler = STORAGE_FORMAT_READ_MAX - HOSTILE_PREFIX.len();
        assert!(
            bounded.contains(&FILLER.repeat(printed_filler))
                && !bounded.contains(&FILLER.repeat(printed_filler + 1)),
            "the text must hold the first {STORAGE_FORMAT_READ_MAX} bytes of the file: {bounded}"
        );
    }

    #[test]
    fn given_partitions_off_shard_zero_when_booting_one_shard_should_refuse() {
        assert!(check_partition_shards(PartitionShards::new(1, true)).is_err());
        assert!(check_partition_shards(PartitionShards::new(1, false)).is_ok());
        assert!(check_partition_shards(PartitionShards::new(2, true)).is_ok());
    }

    #[test]
    fn given_partitions_off_shard_zero_when_a_replica_link_stays_on_it_should_warn() {
        const SHARDS: u16 = 4;
        let coordinator = ClusterCoordinatorConfig {
            skip_shard_zero_for_partitions: true,
            skip_shard_zero_for_replicas: false,
            replica_connections_per_peer: Some(1),
            ..ClusterCoordinatorConfig::default()
        };
        let cluster = |coordinator: ClusterCoordinatorConfig| ClusterConfig {
            enabled: true,
            coordinator,
            ..ClusterConfig::default()
        };
        assert!(partition_frames_cross_shard_zero(
            &cluster(coordinator.clone()),
            SHARDS,
            1
        ));

        let standalone = ClusterConfig {
            enabled: false,
            ..cluster(coordinator.clone())
        };
        let mut one_node = cluster(coordinator.clone());
        one_node.nodes.truncate(1);
        let partitions_on_shard_zero = cluster(ClusterCoordinatorConfig {
            skip_shard_zero_for_partitions: false,
            ..coordinator
        });
        let links_off_shard_zero = cluster(ClusterCoordinatorConfig {
            skip_shard_zero_for_replicas: true,
            ..coordinator
        });
        let one_link_per_shard = cluster(ClusterCoordinatorConfig {
            replica_connections_per_peer: Some(SHARDS),
            ..coordinator
        });
        for (case, cluster) in [
            ("standalone", standalone),
            ("one node", one_node),
            ("partitions on shard 0", partitions_on_shard_zero),
            ("links off shard 0", links_off_shard_zero),
            ("one link per shard", one_link_per_shard),
        ] {
            assert!(
                !partition_frames_cross_shard_zero(
                    &cluster,
                    SHARDS,
                    cluster.coordinator.replica_connections_per_peer.unwrap()
                ),
                "{case}"
            );
        }
    }

    /// A share of nothing sheds every ring to its newest entry from the
    /// first tick, so the node refuses to start with it.
    #[test]
    fn given_a_ring_budget_below_one_byte_per_shard_when_booting_should_refuse() {
        const SHARDS: u16 = 32;
        let config = |bytes: u64| PartitionConfig {
            journal_memory_node_bytes_max: iggy_common::IggyByteSize::from(bytes),
            ..PartitionConfig::default()
        };
        assert!(check_repair_ring_share(&config(u64::from(SHARDS) - 1), SHARDS).is_err());
        assert!(check_repair_ring_share(&config(u64::from(SHARDS)), SHARDS).is_ok());
        assert!(check_repair_ring_share(&PartitionConfig::default(), SHARDS).is_ok());
    }

    #[test]
    fn given_a_reload_budget_below_one_byte_per_shard_when_booting_should_refuse() {
        const SHARDS: u16 = 32;
        let config = |bytes: u64| PartitionConfig {
            wal_reload_node_bytes_max: iggy_common::IggyByteSize::from(bytes),
            ..PartitionConfig::default()
        };
        assert!(check_wal_reload_share(&config(u64::from(SHARDS) - 1), SHARDS).is_err());
        assert!(check_wal_reload_share(&config(u64::from(SHARDS)), SHARDS).is_ok());
        assert!(check_wal_reload_share(&PartitionConfig::default(), SHARDS).is_ok());
    }

    #[test]
    fn given_different_storage_formats_when_identifying_replicas_should_reject_mixing() {
        for older_format in [
            b"IGGY-BOUND-GRANTS-3\n".as_slice(),
            b"IGGY-BOUND-GRANTS-4\n",
            b"IGGY-BOUND-GRANTS-5\n",
            b"IGGY-RESOURCE-OPTIONS-1\n",
            b"IGGY-METADATA-CHANGE-LOG-1\n",
            b"IGGY-METADATA-CHANGE-LOG-2\n",
        ]
        .into_iter()
        .chain(PREVIOUS_STORAGE_FORMATS)
        {
            assert_ne!(
                message_bus::replica::handshake::binary_identity(crate::VERSION, STORAGE_FORMAT),
                message_bus::replica::handshake::binary_identity(crate::VERSION, older_format),
            );
        }
    }

    #[test]
    fn reconciler_driven_ops_broadcast_a_commit_tick() {
        // `TruncatePartition` commits without touching the partition set, so
        // nothing else signals the reconciler: its trim check is the only code
        // that turns it into on-disk effect, and it runs only when a pass runs.
        // Dropping it from the filter silently downgrades it to the periodic
        // tick.
        assert!(
            operation_triggers_partition_reconcile(Operation::TruncatePartition),
            "TruncatePartition is enforced by the reconciler and must wake it on commit"
        );
        for (operation, reconciler_work) in [
            (Operation::CreateTopic, "materialise a bare create"),
            (
                Operation::CreateTopicWithAssignments,
                "materialise the new partitions",
            ),
            (Operation::CreatePartitions, "materialise a bare create"),
            (
                Operation::CreatePartitionsWithAssignments,
                "materialise the new partitions",
            ),
            (Operation::DeleteStream, "send the history fences"),
            (Operation::DeleteTopic, "send the history fences"),
            (Operation::DeletePartitions, "send the history fences"),
            (
                Operation::CompleteLifecycle,
                "report the next batch or remove a finished delete",
            ),
            (Operation::DeleteConsumerGroup, "send the owner fences"),
        ] {
            assert!(
                operation_triggers_partition_reconcile(operation),
                "{operation:?} must wake the reconciler to {reconciler_work}"
            );
        }
        assert!(
            !operation_triggers_partition_reconcile(Operation::CreateUser),
            "ops with no partition-shape effect must stay off the broadcast"
        );
    }
}
