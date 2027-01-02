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

use crate::bus::{SharedSimOutbox, SimOutbox};
use crate::client::SIM_STREAM_KEK;
use crate::deps::SimSuperblock;
use crate::deps::{MemStorage, SimJournal, SimMuxStateMachine, SimSnapshot};
use crate::disk_incarnation;
use crate::file_backed::ReplicaLimits;
use crate::storage::SimStorage;
use configs::server::PersonalAccessTokenConfig;
use configs::server::ServerConfig;
use consensus::{
    ClientTable, ConsensusClock, GroupConfiguration, HistoryRecovery, JoinMode, Learner,
    LearnerSet, LocalPipeline, MetadataBootstrap, MetadataRestore, ReplicaSet, Sequencer,
    VsrConsensus, VsrState,
};
use futures::FutureExt;
use futures::executor::block_on;
use iggy_common::ServerKeyContext;
use iggy_common::variadic;
use journal::Journal;
use journal::durable_storage::DurableStorage;
use message_bus::MessageBus;
use metadata::change_log::{ChangeLog, MetadataChangeLog};
use metadata::impls::metadata::IggySnapshot;
use metadata::impls::metadata::StreamsFrontend;
use metadata::impls::recovery::{
    dead_entries_past_cut, forget_adoption_past_cut, remove_unlisted_segment_files_with_storage,
    verify_checkpoint_pairing,
};
use metadata::stm::LeftRightFactory;
use metadata::stm::mux::WithFactory;
use metadata::stm::snapshot::{RestoreSnapshot, Snapshot};
use metadata::stm::stream::{Streams, StreamsInner};
use metadata::stm::user::{Users, UsersInner};
use metadata::{AppliedFrontier, IggyMetadata, apply_committed_prepare};
use server::boot::ServerHost;
use server::metadata_bootstrap::METADATA_BOOTSTRAP_FILE;
use server_common::crypto;
use server_common::sharding::METADATA_GROUP;
use shard::ShardHost;
use shard::shards_table::PapayaShardsTable;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

// TODO: Make configurable
const CLUSTER_ID: u128 = 1;

/// Deterministic root credentials the dispatch-shell `SimClient` logs in with.
///
/// Fixed (never env-derived) so the login handshake replays with the seed.
/// Both satisfy the 3..=50 / 3..=100 username/password length bounds
/// `verify_login_credentials` enforces.
pub const SHELL_ROOT_USERNAME: &str = "iggy";
pub const SHELL_ROOT_PASSWORD: &str = "iggy";

// For now there is only one shard per replica,
// we will add support for multiple shards per replica in the future.
//
// `PapayaShardsTable` (the production namespace -> shard routing table)
// instead of the always-`None` `()` impl: each shard owns its own table
// instance, exactly as the server wires it. Until rows are seeded the
// router falls back to the deterministic hash assignment, which at one
// shard per replica always resolves to shard 0.
pub type Replica = shard::IggyShard<
    SharedSimOutbox,
    // MJ: metadata journal, behind an `Rc` so the harness retains it across a
    // replica restart; the WAL bytes and index survive the drop.
    Rc<SimJournal<MemStorage>>,
    SimSnapshot,
    SimMuxStateMachine,
    PapayaShardsTable,
    SimSuperblock,
>;

/// Read-side handoff bundle for the metadata STM and the change log.
///
/// Shard 0 (the sole writer) mints one via `factory_bundle`; every peer shard
/// rebuilds a reader-mode mirror from it with `from_factory_bundle`, exactly as
/// the server bootstrap does with its `ServerMetadataBundle`.
/// `Clone + Send + Sync`.
#[derive(Clone, Debug)]
pub struct SimMetadataBundle {
    pub states: <variadic!(Users, Streams) as WithFactory>::Bundle,
    pub change_log: LeftRightFactory<ChangeLog>,
}

/// Capacity of each shard inbox in the simulator.
///
/// The router drops frames when an inbox is full (recovered by VSR
/// retransmit in production); sized generously so no drop can happen
/// unless a test injects one on purpose. Tests assert the frame-drop
/// metrics stay zero.
pub const SIM_INBOX_CAPACITY: usize = 8192;

/// Read this replica's persisted metadata checkpoint and its trailer checksum.
///
/// A file that exists but does not load panics rather than reading as `None`:
/// production refuses boot on a torn snapshot, and booting empty instead would turn
/// a storage fault into the silent state loss this path exists to prevent. A
/// lookup that fails panics for the same reason.
///
/// # Panics
/// If the lookup of `snapshot.bin` fails, or if it exists but cannot be read or
/// decoded.
fn load_local_checkpoint(
    data_dir: &std::path::Path,
    storage: &SimStorage,
) -> Option<(IggySnapshot, u128)> {
    let path = data_dir
        .join(metadata::impls::METADATA_DIR)
        .join(metadata::impls::SNAPSHOT_FILE_NAME);
    let exists = block_on(storage.exists(&path)).unwrap_or_else(|error| {
        panic!(
            "metadata checkpoint at {} cannot be looked up: {error}",
            path.display(),
        )
    });
    if !exists {
        return None;
    }
    let loaded =
        block_on(IggySnapshot::load_with_storage(&path, storage)).unwrap_or_else(|error| {
            panic!(
                "metadata checkpoint at {} exists but does not load: {error}",
                path.display(),
            )
        });
    Some(loaded)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ClusterMode {
    Default,
    Authenticated,
}

/// What [`new_shard`] builds one shard of a sim replica from. The fields are
/// described with [`new_shard`].
pub struct ShardParams<'a> {
    pub replica_id: u8,
    pub shard_idx: u16,
    pub name: String,
    pub bus: &'a Rc<SimOutbox>,
    pub replica_count: u8,
    pub senders: Vec<shard::TaggedSender>,
    pub inbox: shard::Receiver<shard::ShardFrame>,
    pub reply_inbox: shard::Receiver<shard::ShardFrame>,
    pub clock: ConsensusClock,
    pub shell: bool,
    pub cluster_mode: ClusterMode,
    pub seed_root: bool,
    pub reader_bundle: Option<SimMetadataBundle>,
    pub superblock: Option<Rc<SimSuperblock>>,
    pub metadata_journal: Option<Rc<SimJournal<MemStorage>>>,
    pub recovered_state: Option<&'a VsrState>,
    pub incarnation: u128,
    pub fence_storage: bool,
    pub data_dir: Option<std::path::PathBuf>,
    pub metadata_storage: &'a SimStorage,
    pub system_path: &'a std::path::Path,
    pub seed_namespaces: &'a [(
        server_common::sharding::IggyNamespace,
        u32,
        iggy_common::Durability,
    )],
    pub applied_frontier: Arc<AppliedFrontier>,
    pub file_limits: &'a ReplicaLimits<'a>,
}

/// Build one shard of a sim replica around the real inter-shard mesh.
///
/// `senders`/`inbox` come from [`shard::shard_mesh_channels`], so the
/// shard routes through the same `dispatch` -> inbox -> pump path as
/// production instead of the old `without_inbox` bypass.
///
/// `shell` selects client admission. Raw clients enter `IggyShard::on_message`;
/// shell clients run the production dispatch task concurrently with the pump.
/// Both modes use the server host for internal ownership/lifecycle completions.
///
/// Mirrors the server bootstrap's single-writer metadata: the consensus
/// group, journal, snapshot, and the only writable metadata STM live on
/// shard 0. Shard 0 mints a [`SimMetadataBundle`] (returned as the second
/// tuple element); every peer shard passes it back in as `reader_bundle`
/// and rebuilds a reader-mode STM that observes shard 0's committed
/// metadata through the shared left-right read handle. So a partition op
/// homing on a peer shard resolves its namespace against consensus-committed
/// streams, rather than a stale per-shard copy. `reader_bundle` is `None`
/// for shard 0 and `Some` for every peer; the return bundle is `Some` only
/// for shard 0.
///
/// `fence_storage` boots a multi-voter metadata replica as a server boot does:
/// a probing backup that fences its storage until fresh peers bound its view.
///
/// # Panics
/// Panics if `senders` is not in canonical order (a bug in the caller's
/// mesh construction), or if `reader_bundle` disagrees with `shard_idx`
/// (peer without a bundle, or shard 0 with one). Panics also if the
/// superblock of shard 0 records a checkpoint that the root on disk does
/// not pair with: the server refuses that boot.
pub fn new_shard(
    ShardParams {
        replica_id,
        shard_idx,
        name,
        bus,
        replica_count,
        senders,
        inbox,
        reply_inbox,
        clock,
        shell,
        cluster_mode,
        seed_root,
        reader_bundle,
        superblock,
        metadata_journal,
        recovered_state,
        incarnation,
        fence_storage,
        data_dir,
        metadata_storage,
        system_path,
        seed_namespaces,
        applied_frontier,
        file_limits,
    }: ShardParams<'_>,
) -> (
    Rc<Replica>,
    Option<SimMetadataBundle>,
    Vec<shard::Sender<()>>,
) {
    let (metadata, metadata_bundle) = build_metadata(MetadataParams {
        replica_id,
        shard_idx,
        bus,
        replica_count,
        clock: &clock,
        shell,
        seed_root,
        reader_bundle,
        superblock,
        metadata_journal,
        recovered_state,
        incarnation,
        fence_storage,
        data_dir,
        metadata_storage,
        system_path,
        seed_namespaces,
        applied_frontier,
    });
    // The host's handlers upgrade this weak self-reference per frame; it
    // stays `None` until the shard is built and downgraded into it below.
    let shard_handle = Rc::new(RefCell::new(None));
    let outbox = SharedSimOutbox(Rc::clone(bus));
    let config = shard_config(system_path, cluster_mode, file_limits);
    let total = metadata.mux_stm.streams().partition_count();
    let partitions = file_limits.partitions(shard_idx, total, &config.tiered_storage);
    partitions.set_read_runtime(Rc::new(outbox.clone()));
    let shards_table = PapayaShardsTable::with_capacity(total);
    let host = ServerHost::new(&outbox, &shard_handle, Arc::clone(&config));
    let sessions = Rc::clone(host.sessions());
    let liveness = Rc::clone(host.consumer_group_liveness());
    let host: Rc<dyn ShardHost> = Rc::new(host);

    let shard = Rc::new(
        shard::IggyShard::new(
            shard::ShardIdentity::new(shard_idx, name),
            outbox.clone(),
            host,
            metadata,
            partitions,
            senders,
            inbox,
            reply_inbox,
            config.sharding.poll_completion_capacity,
            None,
            shards_table,
            shard::PartitionConsensusConfig::with_clock(
                CLUSTER_ID,
                shard::ReplicaTopology::new(replica_id, replica_count),
                outbox,
                clock,
            ),
            None,
            config.cluster.coordinator.skip_shard_zero_for_partitions,
            shard::metrics::ShardMetrics::for_shard(),
        )
        .expect("sim mesh senders are built in canonical order"),
    );
    file_limits.configure_shard(&shard);

    // The host needs the finished shard for internal completion submissions.
    *shard_handle.borrow_mut() = Some(Rc::downgrade(&shard));
    if shard_idx == 0 {
        server::boot::install_checkpoint_spawner(&shard);
    }
    let mut stop_txs = Vec::new();
    if shell {
        let (stop_tx, stop_rx) = shard::channel(1);
        bus.spawn(server::run_heartbeat_verifier(
            Rc::clone(&shard),
            sessions,
            config.heartbeat.interval.get_duration(),
            config.heartbeat.session_timeout(),
            stop_rx,
        ));
        stop_txs.push(stop_tx);
        if shard_idx == 0 {
            let (stop_tx, stop_rx) = shard::channel(1);
            bus.spawn(server::run_consumer_group_liveness(
                Rc::clone(&shard),
                liveness,
                stop_rx,
                message_bus::lifecycle::Shutdown::new().1,
                config.consumer_group.heartbeat_interval.get_duration(),
                config.heartbeat.session_timeout(),
                config.get_system_path(),
            ));
            stop_txs.push(stop_tx);
        }
    }
    (shard, metadata_bundle, stop_txs)
}

fn shard_config(
    system_path: &std::path::Path,
    cluster_mode: ClusterMode,
    file_limits: &ReplicaLimits<'_>,
) -> Arc<ServerConfig> {
    let mut config = ServerConfig {
        path: system_path.to_string_lossy().into_owned(),
        ..ServerConfig::default()
    };
    if cluster_mode == ClusterMode::Authenticated {
        config.cluster.enabled = true;
        config.cluster.auth.enabled = true;
    }
    config.partition.clone_from(&file_limits.config.partition);
    Arc::new(config)
}

/// The metadata half of [`ShardParams`], in its field order: what
/// [`build_metadata`] builds the metadata plane of one shard from.
struct MetadataParams<'a> {
    replica_id: u8,
    shard_idx: u16,
    bus: &'a Rc<SimOutbox>,
    replica_count: u8,
    clock: &'a ConsensusClock,
    shell: bool,
    seed_root: bool,
    reader_bundle: Option<SimMetadataBundle>,
    superblock: Option<Rc<SimSuperblock>>,
    metadata_journal: Option<Rc<SimJournal<MemStorage>>>,
    recovered_state: Option<&'a VsrState>,
    incarnation: u128,
    fence_storage: bool,
    data_dir: Option<std::path::PathBuf>,
    metadata_storage: &'a SimStorage,
    system_path: &'a std::path::Path,
    seed_namespaces: &'a [(
        server_common::sharding::IggyNamespace,
        u32,
        iggy_common::Durability,
    )],
    applied_frontier: Arc<AppliedFrontier>,
}

/// The metadata plane of one sim shard, as [`Replica`] holds it.
pub type SimMetadata = IggyMetadata<
    VsrConsensus<SharedSimOutbox>,
    Rc<SimJournal<MemStorage>>,
    SimSnapshot,
    SimMuxStateMachine,
    SimSuperblock,
>;

/// Build the metadata plane of one shard and, on shard 0, the bundle that the
/// peer shards mirror it from. Shard 0 first recovers what its own disk holds.
///
/// # Panics
/// If `reader_bundle` disagrees with `shard_idx`, if the superblock of shard 0
/// records a checkpoint that the root on disk does not pair with, or if the
/// local checkpoint, the boot record or the role of the replica cannot be
/// restored.
fn build_metadata(
    MetadataParams {
        replica_id,
        shard_idx,
        bus,
        replica_count,
        clock,
        shell,
        seed_root,
        reader_bundle,
        superblock,
        metadata_journal,
        recovered_state,
        incarnation,
        fence_storage,
        data_dir,
        metadata_storage,
        system_path,
        seed_namespaces,
        applied_frontier,
    }: MetadataParams<'_>,
) -> (SimMetadata, Option<SimMetadataBundle>) {
    // Metadata is single-writer, mirroring the server bootstrap. Shard 0 owns
    // the only writable STM; every peer shard rebuilds a reader-mode mirror from
    // shard 0's factory bundle and sees committed metadata through the shared
    // left-right read handle (each apply `publish`es, bounding reader staleness
    // to one op). Writes never target a peer, so peers seed nothing locally;
    // `reader_bundle` is `Some` exactly for them.
    debug_assert_eq!(
        shard_idx == 0,
        reader_bundle.is_none(),
        "shard 0 is the metadata writer (no bundle); peers are readers (bundle)"
    );
    // Head of the retained metadata WAL, shard 0 only and `None` on a peer shard or a
    // fresh boot. Its committed prefix drives both the STM replay below and the
    // consensus op/commit restore, so a restart recovers committed metadata from its
    // own disk instead of an empty state.
    let solo = replica_count == 1;
    let recovered = recover_metadata(
        recovered_state,
        solo,
        metadata_journal.as_ref(),
        data_dir.as_deref().filter(|_| shard_idx == 0),
        &metadata_storage.for_lifecycle(),
    );
    let has_checkpoint = recovered.local_checkpoint.is_some();

    let (reader_states, reader_change_log) = reader_bundle
        .map(|bundle| (bundle.states, bundle.change_log))
        .unzip();
    let mux = reader_states.map_or_else(
        // Most workload tests begin with a root fixture. Bootstrap tests start
        // empty and run the server initializer through metadata replication.
        || writer_mux(recovered.local_checkpoint.as_ref(), shell, seed_root),
        // Peer shard: reader-mode mirror over shard 0's shared read handle.
        SimMuxStateMachine::from_factory_bundle,
    );

    // The production metadata consensus namespace, not 0: the router
    // routes Register/Logout and metadata view-change frames to shard 0
    // by comparing against this exact value; anything else hashes to an
    // arbitrary shard with no metadata consensus.
    let metadata_consensus = (shard_idx == 0).then(|| {
        let mut consensus = new_metadata_consensus(
            SharedSimOutbox(Rc::clone(bus)),
            system_path,
            replica_id,
            replica_count,
            recovered_state,
            clock,
        );
        restore_recovered_consensus(
            &mut consensus,
            &recovered,
            metadata_journal.as_ref(),
            recovered_state,
            solo,
            fence_storage,
            incarnation,
        );
        consensus
    });
    let metadata_snapshot = (shard_idx == 0).then(SimSnapshot::default);

    // A data directory arms the `SnapshotCoordinator`; without one
    // `checkpoint_if_needed` returns immediately and nothing ever checkpoints.
    let mut metadata = IggyMetadata::new(
        metadata_consensus,
        metadata_journal,
        metadata_snapshot,
        superblock,
        mux,
        data_dir,
    )
    .with_applied_frontier(applied_frontier);
    if let Some(factory) = reader_change_log {
        metadata = metadata.with_change_log(MetadataChangeLog::from_factory(factory));
    }
    if let Some(coordinator) = metadata.coordinator.as_mut() {
        coordinator.use_storage(metadata_storage.clone(), metadata_storage.for_lifecycle());
    }
    metadata.verify_checkpoints();
    // Default-config PAT cap, so the sim admits exactly what a
    // default-configured server does.
    metadata.set_max_tokens_per_user(PersonalAccessTokenConfig::default().max_tokens_per_user);

    if let Some((snapshot, checksum)) = recovered.local_checkpoint.as_ref() {
        restore_local_checkpoint(&metadata, snapshot, *checksum);
    }

    // BEFORE the replay, matching a fresh boot: `CreateStream::apply` takes
    // `vacant_key()`, so seeding after would put a restarted replica's `wl-*` streams
    // below its fillers, the reverse of every peer. Idempotent, so
    // `materialise_partition`'s own seed is then a no-op. Not over a checkpoint:
    // fixtures are seeded before the first one, so it holds them already, and
    // seeding again would bring back a fixture topic a committed delete removed.
    if shard_idx == 0 && !has_checkpoint {
        let streams = metadata.mux_stm.streams();
        for &(namespace, created_view, durability) in seed_namespaces {
            streams.seed_namespace_with_durability(
                namespace,
                namespace.inner(),
                created_view,
                durability,
            );
        }
    }

    replay_committed_metadata(&metadata, replica_id, &recovered);
    // Same seed the server bootstrap runs after its own replay.
    metadata.seed_applied_frontier_from_consensus();
    // Mint the peers' read-side bundle AFTER reconstruction so it reflects the
    // recovered state. Shard 0 only; peers pass it back in as `reader_bundle`.
    let metadata_bundle = (shard_idx == 0).then(|| SimMetadataBundle {
        states: metadata.mux_stm.factory_bundle(),
        change_log: metadata.change_log().factory(),
    });
    (metadata, metadata_bundle)
}

/// What shard 0 recovered from its own disk before it builds the metadata
/// plane: the claim of its WAL, its local checkpoint, and the ops that the
/// replay and the consensus restore start from.
struct RecoveredMetadata {
    /// What the retained WAL may claim, after the cut of an uncertified suffix.
    history: HistoryRecovery,
    /// The persisted checkpoint and its trailer checksum.
    local_checkpoint: Option<(IggySnapshot, u128)>,
    /// Sequence number of `local_checkpoint`, 0 without one.
    checkpoint_seq: u64,
    /// The committed watermark of the WAL, where the replay stops.
    recovered_commit: u64,
    /// The last op of the retained WAL.
    restored_op: Option<u64>,
}

/// Recover the metadata WAL and the local checkpoint of shard 0, as the server
/// boot does: the WAL history first, then the checkpoint, its pairing with the
/// superblock, and the frontier of the WAL. `data_dir` is `Some` only for
/// shard 0.
///
/// # Panics
/// If the in-memory journal cannot cut an uncertified suffix, if the
/// checkpoint does not load or does not pair with the superblock, if the
/// metadata directory cannot be read, or if a solo replica finds a
/// disconnected WAL.
fn recover_metadata(
    recovered_state: Option<&VsrState>,
    solo: bool,
    metadata_journal: Option<&Rc<SimJournal<MemStorage>>>,
    data_dir: Option<&std::path::Path>,
    storage: &SimStorage,
) -> RecoveredMetadata {
    // Before anything reads the WAL, as production's `metadata::recover` does.
    let history = HistoryRecovery::new(
        recovered_state,
        solo,
        metadata_journal.map_or_default(|journal| journal.iter_headers_from(0)),
    );
    let history = recovered_state
        .and_then(|state| state.adopted_view.as_ref())
        .zip(metadata_journal)
        .map_or(history, |(adopted, journal)| {
            history.retain_adopted_suffix(adopted, journal.iter_headers_from(0))
        });
    if let (
        Some(journal),
        HistoryRecovery::Certified {
            truncate_from: Some(from),
            ..
        },
    ) = (metadata_journal, history)
        && journal.last_op().is_some_and(|last| last >= from)
    {
        journal
            .truncate_from(from)
            .now_or_never()
            .expect("the in-memory journal never suspends")
            .expect("the in-memory journal removes any 1-based range");
    }
    // Read before the state machine is built: it REPLACES the seeded default rather
    // than layering onto it, so without it a checkpointed replica recovers an empty
    // baseline and loses every op the drain reclaimed.
    let local_checkpoint = data_dir.and_then(|dir| load_local_checkpoint(dir, storage));
    // Off by one from the journal's watermark, deliberately: a checkpoint at op N
    // drains `0..=N - 1` and retains N's header for view-change merging, so replaying
    // from the journal floor would re-apply N on top of a snapshot that has it.
    let checkpoint_seq = local_checkpoint
        .as_ref()
        .map_or(0, |(snapshot, _)| snapshot.snapshot().sequence_number);
    // As the server boot does, and in its order. First the pairing check: a
    // root that does not pair with the superblock refuses the boot and keeps
    // every file. Then the removal: the crash dropped the record of each
    // segment file that no root lists, so nothing else removes such a file.
    if let Some(data_dir) = data_dir {
        let metadata_dir = data_dir.join(metadata::impls::METADATA_DIR);
        let checkpoint_checksum = local_checkpoint
            .as_ref()
            .map_or(0, |(_, checksum)| *checksum);
        verify_checkpoint_pairing(
            recovered_state,
            checkpoint_seq,
            checkpoint_checksum,
            &metadata_dir,
        )
        .unwrap_or_else(|error| {
            panic!("metadata checkpoint does not pair with the superblock: {error}")
        });
        block_on(remove_unlisted_segment_files_with_storage(
            &metadata_dir,
            local_checkpoint
                .as_ref()
                .map_or_default(|(snapshot, _)| snapshot.segments()),
            storage,
        ))
        .expect("the metadata directory of a simulator replica is readable");
    }

    let (recovered_commit, chain_break_op) = metadata_journal
        .map_or((checkpoint_seq, None), |journal| {
            journal.recovery_frontier(solo, checkpoint_seq)
        });
    assert!(
        !solo || chain_break_op.is_none(),
        "solo metadata recovery refuses a disconnected WAL"
    );
    // As the server boot: a WAL that ends at the floor or below it, also one
    // that a durable install emptied, resumes its head there.
    let floor = metadata_journal.map_or(checkpoint_seq, |journal| {
        journal.snapshot_op().max(checkpoint_seq)
    });
    let restored_op = metadata_journal
        .and_then(|journal| journal.last_op())
        .filter(|op| *op > floor)
        .or_else(|| (floor > 0).then_some(floor));
    RecoveredMetadata {
        history,
        local_checkpoint,
        checkpoint_seq,
        recovered_commit,
        restored_op,
    }
}

/// The writable state machine of shard 0: the local checkpoint when there is
/// one, else an empty state with the root user when `seed_root` asks for it.
///
/// # Panics
/// If the local checkpoint does not decode into the state machine.
fn writer_mux(
    local_checkpoint: Option<&(IggySnapshot, u128)>,
    shell: bool,
    seed_root: bool,
) -> SimMuxStateMachine {
    // Seeding on top of a restored checkpoint would mint a second root user
    // and shift every workload entity's slab id.
    if let Some((snapshot, _)) = local_checkpoint {
        return SimMuxStateMachine::restore_snapshot(snapshot.snapshot())
            .expect("the local checkpoint decodes into the metadata state machine");
    }
    let users: Users = UsersInner::new().into();
    let root_password_hash = if shell {
        crypto::hash_with_fixed_salt(SHELL_ROOT_PASSWORD)
    } else {
        "hash".to_string()
    };
    if seed_root {
        users.ensure_root_user(SHELL_ROOT_USERNAME, &root_password_hash);
    }
    let streams: Streams = StreamsInner::new().into();
    SimMuxStateMachine::new(variadic!(users, streams))
}

/// The record of a target configuration that `replica_id` entered before its
/// restart while its superblock still names the source, as the server boot
/// finds it. `None` when the replica is not entering one.
///
/// # Panics
/// If the boot authority refuses the recorded role, or if the local checkpoint
/// does not load.
pub fn interrupted_entry(
    system_path: &std::path::Path,
    data_dir: Option<&std::path::Path>,
    storage: &SimStorage,
    replica_id: u8,
    metadata_journal: &SimJournal<MemStorage>,
    recovered_state: Option<&VsrState>,
) -> Option<VsrState> {
    let bootstrap = read_bootstrap(system_path, replica_id)?;
    let role = MetadataBootstrap::restore(
        Some(&bootstrap),
        replica_id,
        disk_incarnation(replica_id),
        recovered_state.and_then(|state| state.configuration.as_deref()),
    )
    .expect("metadata boot authority");
    let MetadataRestore::Voter {
        entry_view: Some(_),
        ..
    } = role
    else {
        return None;
    };
    let checkpoint = data_dir
        .and_then(|dir| load_local_checkpoint(dir, &storage.for_lifecycle()))
        .map_or((0, 0), |(snapshot, checksum)| {
            (snapshot.sequence_number(), checksum)
        });
    bootstrap.interrupted_entry(
        recovered_state,
        checkpoint,
        &metadata_journal.iter_headers_from(checkpoint.0),
    )
}

/// Forget the adopted view in `recovered_state`, and return where the server
/// boot truncates the WAL, of a replica whose local checkpoint passed the cut
/// out of the epoch that `recovered_state` records. `None` when the WAL stays
/// whole.
pub fn settle_past_local_cut(
    data_dir: Option<&std::path::Path>,
    storage: &SimStorage,
    metadata_journal: &SimJournal<MemStorage>,
    recovered_state: &mut Option<VsrState>,
) -> Option<u64> {
    let (snapshot, _) = load_local_checkpoint(data_dir?, &storage.for_lifecycle())?;
    forget_adoption_past_cut(recovered_state, Some(&snapshot));
    dead_entries_past_cut(recovered_state.as_ref(), Some(&snapshot), |op| {
        metadata_journal.iter_headers_from(op)
    })
}

/// Open the metadata consensus of shard 0 in the role that its boot record and
/// its superblock give it.
///
/// # Panics
/// If the boot authority refuses the recorded role, if the role is `Retiring`
/// or `Repair`, or if a learner or voter cannot be built for it.
fn new_metadata_consensus(
    bus: SharedSimOutbox,
    system_path: &std::path::Path,
    replica_id: u8,
    replica_count: u8,
    recovered_state: Option<&VsrState>,
    clock: &ConsensusClock,
) -> VsrConsensus<SharedSimOutbox> {
    let bootstrap = read_bootstrap(system_path, replica_id);
    let role = MetadataBootstrap::restore(
        bootstrap.as_ref(),
        replica_id,
        disk_incarnation(replica_id),
        recovered_state.and_then(|state| state.configuration.as_deref()),
    )
    .expect("metadata boot authority");
    let configuration = match role {
        MetadataRestore::Voter {
            configuration,
            entry_view: None,
        } => configuration,
        MetadataRestore::Learner { source, .. } => source,
        MetadataRestore::Static => GroupConfiguration::derived(ReplicaSet::all(replica_count)),
        // A source superblock resumes through its WAL before the driver enters the target.
        MetadataRestore::Voter {
            entry_view: Some(_),
            ..
        } => bootstrap.as_ref().expect("cut record").source,
        role @ (MetadataRestore::Retiring | MetadataRestore::Repair { .. }) => {
            panic!("cannot open metadata replica {replica_id} with role {role:?}")
        }
    };
    if bootstrap.is_none() && replica_id < replica_count {
        VsrConsensus::with_clock(
            CLUSTER_ID,
            replica_id,
            replica_count,
            METADATA_GROUP,
            bus,
            LocalPipeline::new(),
            clock.clone(),
        )
    } else {
        let members = configuration.members();
        let voter = members.member(replica_id).is_some();
        let learners = if voter {
            LearnerSet::default()
        } else {
            let learner = Learner {
                node: replica_id,
                incarnation: disk_incarnation(replica_id),
            };
            LearnerSet::new(&members, &[learner]).expect("bound learner")
        };
        let constructor = if voter {
            VsrConsensus::voter
        } else {
            VsrConsensus::learner
        };
        constructor(
            CLUSTER_ID,
            replica_id,
            configuration,
            learners,
            METADATA_GROUP,
            bus,
            LocalPipeline::new(),
            clock.clone(),
        )
        .expect("metadata role")
    }
}

/// Restore the metadata consensus of shard 0 from what it recovered: the view
/// from the superblock, the op and the commit from the WAL, and the role in
/// which a replica with a prior life rejoins.
fn restore_recovered_consensus(
    consensus: &mut VsrConsensus<SharedSimOutbox>,
    recovered: &RecoveredMetadata,
    metadata_journal: Option<&Rc<SimJournal<MemStorage>>>,
    recovered_state: Option<&VsrState>,
    solo: bool,
    fence_storage: bool,
    incarnation: u128,
) {
    // Seed-derived incarnation, bumped per restart by the harness, so a StartView
    // from a previous incarnation is ignored while replay stays deterministic; an
    // OS-random nonce would break byte-identical replay.
    consensus.set_incarnation(incarnation);
    // View/log_view come from the durable superblock; op, commit, and the
    // last-prepare markers come from the retained WAL. Independent inputs,
    // mirroring the server's restore_metadata_consensus.
    let last_header = metadata_journal.and_then(|journal| journal.last_header());
    if let Some(state) = recovered_state {
        consensus.set_view(state.view);
        consensus.set_log_view(recovered.history.log_view());
        consensus.mark_superblock_durable(state.view, recovered.history.log_view());
    } else if let Some(header) = last_header {
        // No superblock: a fresh node, one that never changed view, or the
        // first boot after an upgrade. Production infers the view from the
        // last WAL prepare here, so mirror it -- otherwise the branch every
        // existing deployment takes has no sim coverage.
        consensus.set_view(header.view);
    }
    // Prior life is EITHER a non-empty WAL or a recovered superblock: a view
    // change persists without touching the WAL, so an empty journal no longer
    // proves a fresh boot. A clustered replica with a prior life rejoins as a
    // quorum-invisible probing backup, since the live primary re-forms its view
    // and re-commits any uncommitted suffix; a solo replica has no peer to ask,
    // so it inits and resumes as its own primary. Matches
    // restore_metadata_consensus exactly. Production's primary-only re-pipeline
    // of an uncommitted suffix is skipped, since a rejoining replica is always a
    // backup.
    let restored_head = recovered.restored_op.unwrap_or(0);
    if consensus.is_learner() {
        consensus.begin_state_transfer_await();
    } else if !solo
        && (fence_storage
            || restored_head > 0
            || recovered_state.is_some()
            || recovered.local_checkpoint.is_some())
    {
        consensus.join(JoinMode::ProbeAsBackup {
            await_state_transfer: true,
        });
    } else {
        consensus.init();
    }
    if fence_storage {
        consensus.fence_entry();
        if !solo {
            consensus.require_recovery_view();
        }
    }
    if let Some(head) = recovered.restored_op {
        let commit_watermark = recovered.recovered_commit;
        consensus.sequencer().set_sequence(head);
        consensus.restore_commit_state(commit_watermark, commit_watermark);
        if let Some(header) = last_header {
            consensus.set_last_prepare_checksum(header.checksum);
            consensus.observe_prepare_timestamp(header.timestamp);
        }
        // The suffix past the committed watermark is prepared but not proven
        // committed, so gate reads until the cluster re-commits it, as production
        // does. Solo has no such suffix: the head IS the commit point.
        if commit_watermark < head {
            consensus.set_recovery_barrier(head);
        }
    }
    consensus.restore_history(
        recovered.history,
        last_header.map_or((recovered.checkpoint_seq, 0), |header| {
            (header.op, header.checksum)
        }),
        recovered_state,
    );
    consensus.restore_adopted_view(recovered_state.and_then(|state| state.adopted_view.as_ref()));
    consensus.resume_adopted_view();
}

/// Seed the metadata of shard 0 from its local checkpoint: the checkpoint
/// pairing, the client table and the change log.
///
/// # Panics
/// If the client table or the change log of the checkpoint does not restore.
fn restore_local_checkpoint(metadata: &SimMetadata, snapshot: &IggySnapshot, checksum: u128) {
    // Both halves are load-bearing: the pairing keeps a later view-change superblock
    // write from regressing to `(0, 0)`, and the folded table is the floor the replayed
    // suffix advances, so a session below the drained prefix keeps its watermark.
    // The seed takes the segment files that the loaded root lists, so the first
    // root that drops one removes its file.
    metadata.seed_checkpoint_ref(snapshot, checksum);
    if let Some(table) = snapshot.snapshot().client_table.clone() {
        let restored =
            ClientTable::from_snapshot(table).expect("the local checkpoint's client table decodes");
        assert!(
            metadata.install_client_table(restored),
            "a freshly built plane holds no sessions, so this must install"
        );
    }
    let change_log = snapshot
        .snapshot()
        .change_log
        .restore(
            metadata
                .change_log()
                .capacities()
                .expect("shard 0 owns the change log writer"),
        )
        .expect("the local checkpoint's change log restores");
    metadata
        .change_log()
        .restore(change_log)
        .expect("shard 0 owns the change log writer");
}

/// Replay the committed suffix of the retained WAL of shard 0 on top of its
/// checkpoint. A peer shard has no journal and replays nothing.
///
/// # Panics
/// If the change log refuses a replayed op.
fn replay_committed_metadata(
    metadata: &SimMetadata,
    replica_id: u8,
    recovered: &RecoveredMetadata,
) {
    // Reconstruct shard 0's committed metadata from the retained WAL, the sim analog
    // of production's snapshot + WAL replay. `apply_committed_prepare` is the SAME
    // apply path the commit walk uses, so it rebuilds BOTH the state machine and the
    // client table (sessions + at-most-once dedup), which a restart would otherwise
    // reset. The consensus setup above already restored `commit_min` to the committed
    // watermark; this only rebuilds derived state, and does nothing on a fresh boot.
    // The commit notifier is unwired during recovery, hence the no-op hook.
    if let Some(journal) = metadata.journal.as_ref() {
        let floor = journal.snapshot_op().max(recovered.checkpoint_seq);
        let commit_watermark = recovered.recovered_commit;
        for op in (floor + 1)..=commit_watermark {
            let Some(entry) = journal.entry_sync(op) else {
                // Applying across a hole would replay effects onto a state machine
                // that never saw the missing op; the suffix is left for VSR repair.
                tracing::warn!(
                    replica_id,
                    op,
                    floor,
                    commit_watermark,
                    "metadata WAL has no entry at this committed op; stopping replay"
                );
                break;
            };
            // `true`: the frontier is volatile, so a rebuilt plane starts at zero and
            // every op above the floor must mutate the table. A frontier only fences a
            // LIVE table a state transfer just replaced.
            let header = *entry.header();
            if header.operation == iggy_binary_protocol::Operation::ManageClusterResolved {
                metadata
                    .mux_stm
                    .streams()
                    .bind_migration_log(metadata.change_log().read(ChangeLog::log_id).flatten())
                    .expect("metadata replay owns the stream writer");
            }
            let committed = apply_committed_prepare(
                &*metadata.mux_stm,
                &metadata.client_table,
                true,
                |_| {},
                entry,
            );
            metadata
                .change_log()
                .append(&header, committed.changes)
                .expect("replay appends committed ops in order");
        }
    }
}

// Keyed creates carry the simulator's fixed wrap set. The simulator never
// resolves an encryptor for individual streams.
pub fn key_context() -> Arc<ServerKeyContext> {
    Arc::new(
        ServerKeyContext::from_config(SIM_STREAM_KEK, &[], false)
            .expect("the simulator key-encryption key is valid"),
    )
}

pub fn read_bootstrap(directory: &std::path::Path, node: u8) -> Option<MetadataBootstrap> {
    let path = directory.join(METADATA_BOOTSTRAP_FILE);
    match std::fs::read(path) {
        Ok(bytes) => {
            let record = MetadataBootstrap::decode(&bytes).expect("valid metadata bootstrap");
            assert_eq!((record.cluster, record.node), (CLUSTER_ID, node));
            Some(record)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => panic!("cannot read metadata bootstrap: {error}"),
    }
}
