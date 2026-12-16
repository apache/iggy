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

//! Deterministic simulator of an Iggy cluster.
//!
//! [`Simulator`] runs the real shards of every replica on one deterministic
//! executor, over a simulated network, storage and clock. One seed fixes every
//! draw, so a run replays exactly. The `workload-fuzz` binary drives seeded
//! workloads with faults through it, and the test modules of this crate use it
//! as their cluster.

#![expect(
    clippy::future_not_send,
    reason = "the simulator polls all its futures on the thread that drives it, through the \
              deterministic executor, `block_on` or `now_or_never`, and they hold `Rc`, `Cell` \
              and `RefCell` state that never crosses threads"
)]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    unused_results,
    clippy::shadow_unrelated,
    clippy::let_underscore_must_use,
    reason = "the simulator is test code and stops at the first broken assumption"
)]

mod bucket;
pub mod bus;
pub mod client;
mod deps;
mod executor;
mod geo;
pub mod geo_fuzz;
pub mod geo_world;
pub mod network;
pub mod packet;
mod ready_queue;
mod replica;
pub mod seeds;
pub mod storage;
pub mod workload;

mod partition_wal;

use bus::SimOutbox;
use client::SimClient;
use clock::Clock;
use consensus::{
    Consensus, ConsensusClock, MetadataHandle, PartitionsHandle, Sequencer, Status, VsrState,
    is_empty_vote,
};
use deps::SimClock;
use deps::SimSuperblock;
use deps::{MemStorage, SimJournal};
use executor::{DetExecutor, RunOutcome, TaskId};
use iggy_binary_protocol::primitives::partition_history::{ConsumerGroupOwner, PartitionContext};

use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use iggy_binary_protocol::{
    Command, CommitEntry, CommitHeader, DoViewChangeHeader, GenericHeader, PrepareHeader,
    ReplyHeader, RequestHeader, RoutedRequestHeader, StartViewHeader,
};
use iggy_common::{Durability, IggyError, StorageIncarnation};
use message_bus::MessageBus;
use message_bus::installer::conn_info::{ClientConnMeta, ClientTransportKind};
use metadata::impls::metadata::StreamsFrontend;

use metadata::stm::cluster::MoveRecord;
use network::Network;
use packet::{PacketSimulatorOptions, ProcessId};
use partitions::{
    IggyPartition, Partition, PartitionOffsets, PollFragments, PollingArgs, PollingConsumer,
    RetainedPartitionState, copy_has_prior_life,
};
use rand::RngExt;
use rand_xoshiro::Xoshiro256PlusPlus;
use rand_xoshiro::rand_core::SeedableRng;
use replica::{Replica, SIM_INBOX_CAPACITY, ShardParams, new_shard};
use seeds::SimSeeds;
use server_common::Message;
use server_common::disk_io::DiskIo;
use server_common::sharding::{IggyNamespace, METADATA_GROUP, PartitionLocation, ShardId};
use shard::commit_batch;
use shard::shards_table::ShardsTable;
use shard::{CONSENSUS_TICK_INTERVAL, PartitionMaterialisation};
use std::cell::{Cell, RefCell};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use storage::{Crash, SimStorage};

/// Poll budget per [`DetExecutor::run_until_stalled`]. Pumps are event-driven, so
/// hitting it means a task is spin-waking: a bug, panicked with the seed.
const POLL_BUDGET: u32 = 100_000;

/// Retry interval and total budget for a setup handshake
/// (`register_client_with_primary`, `shell_login`).
///
/// Submit-once dies under injected loss. Both are metadata ops with a stable request
/// id, so the client table dedups the resend.
const SETUP_RETRY_STEPS: u32 = 50;
const SETUP_TOTAL_STEPS: u32 = 4_000;

#[cfg(test)]
const DISK_MODES: [DiskIo; 2] = [DiskIo::Buffered, DiskIo::Direct];

/// One simulated replica: shards plus the executor bookkeeping to crash it. One
/// entry per shard in `shards` / `pump_tasks`.
pub(crate) struct SimReplica {
    /// Fixture metadata this replica observed before any WAL replay. Runtime
    /// allocations must be recovered from their logged commands instead.
    seeded_namespaces: RefCell<BTreeMap<IggyNamespace, (u32, Durability)>>,
    /// Fixture partitions that place their batches. Production reads that from
    /// the topic's options when it creates a partition and when boot recovers
    /// one. Nothing in a topic's metadata says so here, so the replica keeps
    /// it beside the seed and `materialise_partition` applies it each time it
    /// builds the partition, a restart included.
    placing_namespaces: RefCell<BTreeSet<IggyNamespace>>,
    /// The partitions whose log a link feeds, kept as `placing_namespaces`
    /// is and for the same reason.
    linked_namespaces: RefCell<BTreeSet<IggyNamespace>>,
    /// Shards of this replica, indexed by shard id.
    pub shards: Vec<Rc<Replica>>,
    /// Shard 0's durable superblock. Held here, not in the shard, so its bytes
    /// survive the shard being rebuilt across a restart.
    pub superblock: Rc<SimSuperblock>,
    /// Shard 0's metadata WAL, retained across a restart like `superblock`, so a
    /// rebuilt replica recovers op/commit and committed metadata from its own disk.
    /// Shard 0 owns the only metadata consensus, so this is the only journal.
    pub metadata_journal: Rc<SimJournal<MemStorage>>,
    /// Shard 0's metadata incarnation nonce. Seed-derived, bumped by one per
    /// restart: distinct incarnations, byte-identical replay. See
    /// `VsrConsensus::set_incarnation`.
    pub metadata_incarnation: u128,
    /// The local disk seen at boot, independent of the cluster's recorded binding.
    storage_incarnation: StorageIncarnation,
    /// One durable superblock per materialised partition group, with the incarnation
    /// it belongs to, retained like `superblock` so a re-materialised group recovers
    /// its recorded `(view, log_view)` instead of re-entering view 0. Storeless, the
    /// persist gate marks every view durable without writing, leaving the gate, its
    /// write-failure fence and view recovery unexercised.
    pub partition_superblocks: RefCell<HashMap<IggyNamespace, (u64, Rc<SimSuperblock>)>>,
    /// The disk under every partition WAL of this replica, retained across a
    /// restart like `superblock`. A crash keeps only what the WAL synced.
    pub partition_storage: SimStorage,
    /// Times the simulator discarded a synced prefix because it cannot replay an interior WAL.
    pub partial_wal_resets: Cell<usize>,
    /// Persisted partitions whose reopened WAL falls behind their retained applied op.
    pub persisted_wal_shortfalls: Cell<usize>,
    /// One retained message log per partition group, plus the offsets recovered from
    /// it. A real server's messages are in segment files; the simulator has none, so
    /// without this a rebuilt partition comes back empty and the monotonicity
    /// invariant calls a discarded log a consensus regression. Populated by
    /// [`Simulator::replica_restart`], consumed by `materialise_partition`. Belongs
    /// to the incarnation of the group's `partition_superblocks` entry.
    partition_logs: RefCell<HashMap<IggyNamespace, RetainedPartitionState>>,
    /// The retained logs that a power loss still has to cut to their WAL. See
    /// [`Simulator::replica_restart_losing_unsynced_messages`].
    /// `materialise_partition` cuts a log of a `replicated` partition when it
    /// takes it. A log that waits for its metadata keeps its entry through a
    /// later restart.
    unsynced_partition_logs: RefCell<BTreeSet<IggyNamespace>>,
    /// Fixture groups the last restart could not re-materialise, its replay having
    /// stopped short of their incarnation. Reconcile materialises each once the
    /// metadata catches up.
    deferred_partitions: RefCell<BTreeSet<IggyNamespace>>,
    /// Partition builds since boot, mixed into each build's incarnation so a
    /// reply to an earlier build's probe never matches a later one.
    partition_fences: Cell<u64>,
    pending_history: RefCell<BTreeMap<IggyNamespace, u64>>,
    /// This replica's data directory when checkpoints are enabled. Retained so a
    /// restart reads back the snapshot its previous incarnation wrote.
    data_dir: Option<std::path::PathBuf>,
    system_path: std::path::PathBuf,
    /// Keeps each pump's stop channel alive. Dropping one ends that pump gracefully,
    /// reserved for shutdown tests; crash uses `DetExecutor::abort`.
    stop_txs: Vec<shard::Sender<()>>,
    /// Pump task per shard, aborted on crash.
    pump_tasks: Vec<TaskId>,
    /// Lifecycle report state per shard, indexed by shard id. A restart starts
    /// it empty, as a rebooted reconciler does.
    lifecycle_reports: Vec<server::LifecycleReports>,
    /// Group offset cleanup state per shard, indexed by shard id, reset by a
    /// restart like `lifecycle_reports`.
    group_offset_cleanups: Vec<server::GroupOffsetCleanup>,
    /// When each cluster transition was last reported, by operation id, in
    /// realtime micros. Reset by a restart, as a rebooted reconciler's is.
    transition_reports: RefCell<BTreeMap<u64, u64>>,
    /// Copies their move left behind, with when that was first seen, in
    /// realtime micros.
    stranded_copies: RefCell<BTreeMap<IggyNamespace, u64>>,
}

impl SimReplica {
    fn fresh(id: u8, system_root: &std::path::Path, checkpoint: bool, disk_io: DiskIo) -> Self {
        // Harness-owned so the superblock's VSR state and the metadata WAL
        // outlive a restart, which drops and rebuilds the shards.
        let superblock = Rc::new(SimSuperblock::default());
        let metadata_journal = Rc::new(SimJournal::<MemStorage>::default());
        // Spread across the 128-bit space per replica so `replica_restart`'s
        // increments never collide across replicas. Non-zero.
        let metadata_incarnation = 1 + (u128::from(id) << 64);
        // Created up front: the snapshot coordinator writes into
        // `<dir>/metadata/` and does not create it. Retained on `SimReplica` so a
        // restart reads back the snapshot its previous incarnation wrote.
        let system_path = system_root.join(format!("replica-{id}"));
        std::fs::create_dir_all(&system_path)
            .expect("simulator replica system directory is creatable");
        let replica_data_dir = checkpoint.then(|| {
            let dir = system_path.clone();
            std::fs::create_dir_all(dir.join(metadata::impls::METADATA_DIR))
                .expect("simulator data directory is creatable");
            dir
        });

        Self {
            seeded_namespaces: RefCell::new(BTreeMap::new()),
            placing_namespaces: RefCell::new(BTreeSet::new()),
            linked_namespaces: RefCell::new(BTreeSet::new()),
            shards: Vec::new(),
            superblock,
            metadata_journal,
            metadata_incarnation,
            storage_incarnation: disk_incarnation(id),
            partition_superblocks: RefCell::new(HashMap::new()),
            partition_storage: SimStorage::new(disk_io),
            partial_wal_resets: Cell::new(0),
            persisted_wal_shortfalls: Cell::new(0),
            partition_logs: RefCell::new(HashMap::new()),
            unsynced_partition_logs: RefCell::new(BTreeSet::new()),
            deferred_partitions: RefCell::new(BTreeSet::new()),
            partition_fences: Cell::new(0),
            pending_history: RefCell::default(),
            data_dir: replica_data_dir,
            system_path,
            stop_txs: Vec::new(),
            pump_tasks: Vec::new(),
            lifecycle_reports: Vec::new(),
            group_offset_cleanups: Vec::new(),
            transition_reports: RefCell::default(),
            stranded_copies: RefCell::default(),
        }
    }

    /// The shard owning `namespace`'s partition data, by the placement the
    /// router uses.
    #[must_use]
    pub fn partition_shard(&self, namespace: IggyNamespace) -> &Rc<Replica> {
        let owner = self.shards[0].partition_shards().shard_for(&namespace);
        &self.shards[usize::from(owner)]
    }
}

/// One replica's view of a partition group's consensus. Read by the quiesce oracle;
/// see [`Simulator::partition_consensus_state`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct PartitionConsensusState {
    pub status: consensus::Status,
    pub view: u32,
    pub is_primary: bool,
    /// Ops committed in the group. Not `PartitionOffsets::commit_offset`, the
    /// highest durably PERSISTED offset, which counts an uncommitted suffix.
    pub commit_min: u64,
}

/// A pipeline head the commit walk is holding on: covered by the commit frontier,
/// but not the op the state machine is next owed.
///
/// What `peek_committable_head` refuses to drain. Two
/// different faults share that refusal and need different thresholds, so
/// [`CommitPrefixHole::kind`] keeps them apart.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CommitPrefixHole {
    pub head_op: u64,
    pub commit_min: u64,
    pub commit_max: u64,
    pub kind: CommitHoldKind,
}

/// Why a commit walk is holding below its pipeline head.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum CommitHoldKind {
    /// `head_op > commit_min + 1`: the ops between never arrived. Legitimate and
    /// transient right after a promotion, while the bounded journal walk clears the
    /// apply backlog `RebuildPipeline` seeded above. Repair clears it, and
    /// `commit_min` climbing is the proof repair is working.
    MissingOps,
    /// `head_op <= commit_min`: the walk applied this op and advanced past a
    /// still-resident entry. Nothing missing, no repair owed, only a pop that can
    /// no longer happen -- so it never self-clears, and `commit_min` keeps climbing
    /// while the head stays frozen.
    AppliedHead,
}

impl CommitPrefixHole {
    fn read(head: Option<PrepareHeader>, commit_min: u64, commit_max: u64) -> Option<Self> {
        let head = head?;
        if head.op > commit_max || head.op == commit_min + 1 {
            return None;
        }
        Some(Self {
            head_op: head.op,
            commit_min,
            commit_max,
            kind: if head.op > commit_min {
                CommitHoldKind::MissingOps
            } else {
                CommitHoldKind::AppliedHead
            },
        })
    }
}

/// A simulated cluster and its clients.
///
/// Every replica runs its real shards as tasks of one deterministic executor.
/// [`Self::step`] advances the whole cluster by one tick and returns the
/// client replies of that tick.
pub struct Simulator {
    /// All replicas, indexed by replica id. Always fully populated; crashed replicas
    /// stay alive but are skipped during dispatch.
    pub(crate) replicas: Vec<SimReplica>,
    /// Per-replica outbox, indexed by replica id. Shared with consensus via
    /// [`SharedSimOutbox`](bus::SharedSimOutbox).
    pub outboxes: Vec<Rc<SimOutbox>>,
    /// Currently-crashed replica ids. Dispatch and outbox drain skip these.
    pub crashed: HashSet<u8>,
    /// The links between replicas and clients. It carries every packet and
    /// injects the network faults: loss, partitions and clogs.
    pub network: Network,
    pub(crate) replica_count: u8,
    initial_voters: u8,
    pub(crate) client_ids: Vec<u128>,
    /// Drives every shard pump. Scheduling picks and virtual time both derive from
    /// the seed, so the schedule replays with it.
    executor: DetExecutor,
    /// Picks which shard receives each inbound packet, modelling the coordinator's
    /// connection homing: production round-robins inbound connections, so the shard
    /// receiving a peer's bytes is unrelated to the one owning the target group. Own
    /// stream ([`SimSeeds::entry_shard`]) so one draw per delivered packet cannot
    /// perturb the network or workload traces.
    entry_rng: Xoshiro256PlusPlus,
    /// Network seed, kept for livelock diagnostics.
    seed: u64,
    /// Evicted clients and the refusing replicas, in delivery order. Recovery
    /// must bind that transport before retrying its unresolved requests.
    evicted: Vec<(u128, u8)>,
    /// Creation views retained across materialization and restart. Manual
    /// fixtures choose the metadata view at first seed; replicated creates use
    /// their committed per-assignment views. Later seeds reuse the same choice
    /// so replicas cannot initialize one group with different views.
    partition_created_views: HashMap<IggyNamespace, u32>,
    /// Topic durability a namespace is seeded with, `persisted` unless a test
    /// chose otherwise through [`Self::set_partition_durability`].
    partition_durabilities: HashMap<IggyNamespace, Durability>,
    /// Highest view in which each replica sent a view-scoped message of a
    /// partition group, keyed with the incarnation it hosted when the message
    /// left. A restart may forget a later view only if it sent nothing in it.
    partition_sent_views: HashMap<(u8, IggyNamespace, u64), u32>,
    /// Replies a setup handshake pulled off the wire that were not its own.
    ///
    /// `await_setup_reply` steps the whole simulator, so it sees every client's
    /// replies. Dropping the rest strands their auditor expectations until a resend
    /// re-commits, so they are parked here with their senders and returned by the
    /// next [`Self::step_with_senders`].
    deferred_client_replies: Vec<(u8, Message<ReplyHeader>)>,
    /// Clients that ping every voter on a fixed period, as an SDK pings each
    /// of its connections. See [`Self::start_client_heartbeats`].
    client_heartbeats: Vec<ClientHeartbeat>,
    /// The shard that serves the connection of a client on a voter in shell
    /// mode, chosen at its first frame. Production homes a socket on one shard,
    /// so the login, the requests and the pings of a connection share the
    /// session state of that shard. A stop of the voter ends the connection.
    client_homes: HashMap<(u128, u8), usize>,
    /// A check that runs after every step, see [`Self::observe_steps`].
    step_observer: Option<StepObserver>,
    /// Dispatch-shell mode: inbound client packets go through the real
    /// `on_client_request` handler (see
    /// [`shard::IggyShard::deliver_client_request`]) instead of raw `dispatch`
    /// routing. Set at construction by [`Simulator::with_shards_shell`].
    shell: bool,
    seed_root: bool,
    /// Set by [`Self::visit_every_partition`].
    every_partition_due: bool,
    /// Repair ring budget of every shard, `None` for no budget. A restart
    /// gives the rebuilt shards the same one.
    repair_ring_bytes_max: Option<usize>,
    /// Partition WAL and resident poll mode. Retained logs stand in for segment files.
    disk_io: DiskIo,
    consumer_offsets_max: usize,
    /// Geo topics of this cluster, see [`Self::enable_geo`]. `None` without.
    geo: Option<geo::SimGeo>,
    /// Whether each node binds its disk in metadata, see [`Self::bind_static_disks`].
    static_disk_voters: u8,
    /// Replicas whose pumps run on only some steps, see
    /// [`Self::throttle_replica`].
    throttles: BTreeMap<u8, PumpThrottle>,
    /// Steps taken, the clock of the throttles.
    steps: u64,
    // The liveness fence directory survives replica restarts and is removed last.
    system_directory: Option<tempfile::TempDir>,
}

/// A check that runs after every step of a [`Simulator`].
type StepObserver = Box<dyn FnMut(&Simulator)>;

/// The `PING` of one client and the network tick of its next round.
struct ClientHeartbeat {
    client_id: u128,
    ping: Message<GenericHeader>,
    period: u64,
    next: u64,
}

/// The pumps of a replica run on `run` of every `every` steps.
#[derive(Debug, Clone, Copy)]
struct PumpThrottle {
    run: u64,
    every: u64,
}

/// What [`Simulator::build_inner`] builds a cluster from.
struct BuildParams<'a, C> {
    replica_count: usize,
    shards_per_replica: u16,
    clients: C,
    network_options: PacketSimulatorOptions,
    shell: bool,
    data_dir_root: Option<&'a std::path::Path>,
    seed_root: bool,
    repair_ring_bytes_max: Option<usize>,
    disk_io: DiskIo,
    fenced_bootstrap: bool,
}

impl Simulator {
    /// New simulator with per-replica outboxes routed through a [`Network`].
    ///
    /// # Panics
    /// If `clients` yields duplicate `client_id`s. The auditor keys in-flight
    /// entries by `(client_id, request)` and the network indexes routes by
    /// `client_id`; duplicates collide on both.
    pub fn new(
        replica_count: usize,
        clients: impl Iterator<Item = u128>,
        network_options: PacketSimulatorOptions,
    ) -> Self {
        Self::with_shards(replica_count, 1, clients, network_options)
    }

    /// [`Simulator::new`] with `shards_per_replica` shards per replica, meshed as
    /// the server bootstrap does: metadata plane on shard 0, partitions
    /// hash-assigned, one pump task per shard.
    ///
    /// # Panics
    /// On duplicate `client_id`s (see [`Simulator::new`]) or
    /// `shards_per_replica == 0`.
    pub fn with_shards(
        replica_count: usize,
        shards_per_replica: u16,
        clients: impl Iterator<Item = u128>,
        network_options: PacketSimulatorOptions,
    ) -> Self {
        Self::build(
            replica_count,
            shards_per_replica,
            clients,
            network_options,
            false,
        )
    }

    /// [`Simulator::with_shards`] with the dispatch shell on: every shard wires the
    /// server's real dispatch handlers, so a client request runs as a task the seeded
    /// executor interleaves with the pump. Off, the default, keeps the raw
    /// `on_message` fast path.
    ///
    /// # Panics
    /// On duplicate `client_id`s or `shards_per_replica == 0`.
    pub fn with_shards_shell(
        replica_count: usize,
        shards_per_replica: u16,
        clients: impl Iterator<Item = u128>,
        network_options: PacketSimulatorOptions,
    ) -> Self {
        Self::build(
            replica_count,
            shards_per_replica,
            clients,
            network_options,
            true,
        )
    }

    /// [`Simulator::new`] with checkpoints enabled, each replica rooted at
    /// `<data_dir_root>/replica-N`.
    ///
    /// A data directory arms the metadata `SnapshotCoordinator`; without one
    /// `checkpoint_if_needed` returns immediately and nothing produces the snapshot a
    /// state transfer serves.
    ///
    /// Checkpoints remain opt-in independently of liveness fence files. Snapshot
    /// writes use synchronous I/O without advancing the executor; the caller owns
    /// the directory's lifetime.
    ///
    /// Pair with [`Simulator::set_metadata_journal_slots`]: a checkpoint is forced by
    /// the journal running low on slots, and it is unbounded until told otherwise.
    ///
    /// # Panics
    /// On duplicate `client_id`s, or if the per-replica directories cannot be
    /// created.
    pub fn with_checkpoints(
        replica_count: usize,
        clients: impl Iterator<Item = u128>,
        network_options: PacketSimulatorOptions,
        shell: bool,
        data_dir_root: &std::path::Path,
    ) -> Self {
        Self::build_inner(BuildParams {
            replica_count,
            shards_per_replica: 1,
            clients,
            network_options,
            shell,
            data_dir_root: Some(data_dir_root),
            seed_root: true,
            repair_ring_bytes_max: None,
            disk_io: DiskIo::Buffered,
            fenced_bootstrap: false,
        })
    }

    /// Bound every replica's metadata journal to `slots`, so filling it forces a
    /// checkpoint. See `deps::SimJournal::set_slot_count`.
    pub fn set_metadata_journal_slots(&self, slots: usize) {
        for replica in &self.replicas {
            replica.metadata_journal.set_slot_count(slots);
        }
    }

    fn build(
        replica_count: usize,
        shards_per_replica: u16,
        clients: impl Iterator<Item = u128>,
        network_options: PacketSimulatorOptions,
        shell: bool,
    ) -> Self {
        Self::build_inner(BuildParams {
            replica_count,
            shards_per_replica,
            clients,
            network_options,
            shell,
            data_dir_root: None,
            seed_root: true,
            repair_ring_bytes_max: None,
            disk_io: DiskIo::Buffered,
            fenced_bootstrap: false,
        })
    }

    fn build_inner(
        BuildParams {
            replica_count,
            shards_per_replica,
            clients,
            network_options,
            shell,
            data_dir_root,
            seed_root,
            repair_ring_bytes_max,
            disk_io,
            fenced_bootstrap,
        }: BuildParams<'_, impl Iterator<Item = u128>>,
    ) -> Self {
        assert!(
            shards_per_replica >= 1,
            "a replica needs at least one shard"
        );
        let client_ids: Vec<u128> = clients.collect();
        {
            let mut seen = HashSet::with_capacity(client_ids.len());
            for &cid in &client_ids {
                assert!(
                    seen.insert(cid),
                    "Simulator::new: duplicate client_id {cid}; \
                     auditor and network both key on client_id"
                );
            }
        }
        let seed = network_options.seed;
        let mut network = Network::new(network_options);

        for &cid in &client_ids {
            network.register_client(cid);
        }

        let rc = u8::try_from(replica_count).expect("replica count fits a slot");
        let system_directory = data_dir_root
            .is_none()
            .then(|| tempfile::tempdir().expect("simulator system directory is creatable"));
        let mut sim = Self {
            replicas: Vec::with_capacity(replica_count),
            outboxes: Vec::with_capacity(replica_count),
            crashed: HashSet::new(),
            network,
            replica_count: 0,
            initial_voters: rc,
            client_ids,
            executor: DetExecutor::new(seed),
            entry_rng: Xoshiro256PlusPlus::seed_from_u64(SimSeeds::derive(seed).entry_shard),
            evicted: Vec::new(),
            partition_created_views: HashMap::new(),
            partition_durabilities: HashMap::new(),
            partition_sent_views: HashMap::new(),
            deferred_client_replies: Vec::new(),
            client_heartbeats: Vec::new(),
            client_homes: HashMap::new(),
            step_observer: None,
            seed,
            shell,
            seed_root,
            every_partition_due: false,
            repair_ring_bytes_max,
            disk_io,
            consumer_offsets_max: partitions::DEFAULT_CONSUMER_OFFSETS_MAX,
            geo: None,
            static_disk_voters: 0,
            throttles: BTreeMap::new(),
            steps: 0,
            system_directory,
        };
        for _ in 0..rc {
            sim.start_replica(shards_per_replica, data_dir_root, fenced_bootstrap);
        }
        sim
    }

    fn start_replica(
        &mut self,
        shards_per_replica: u16,
        data_dir_root: Option<&std::path::Path>,
        fenced_bootstrap: bool,
    ) {
        let id = self.replica_count;
        let timer = self.executor.timer();
        let consensus_clock = ConsensusClock::new(Rc::new(SimClock::new(timer.clone())));
        let system_root = data_dir_root.unwrap_or_else(|| {
            self.system_directory
                .as_ref()
                .expect("simulator directory")
                .path()
        });
        for peer in &self.outboxes {
            peer.add_replica(id);
        }
        let mut bus = SimOutbox::new(id, timer, self.executor.spawner(), self.shell);
        for &cid in &self.client_ids {
            bus.add_client(cid);
        }
        for j in 0..=id.max(self.initial_voters - 1) {
            bus.add_replica(j);
        }
        let outbox = Rc::new(bus);
        let mut replica = SimReplica::fresh(id, system_root, data_dir_root.is_some(), self.disk_io);
        // One crossfire mesh per replica. Every shard clones the canonical
        // senders vec and exclusively takes its inbox.
        let (senders, mut inboxes, mut reply_inboxes) =
            shard::shard_mesh_channels(shards_per_replica, SIM_INBOX_CAPACITY, SIM_INBOX_CAPACITY);

        // Single-writer metadata, as the server bootstrap does: shard 0 builds
        // the writable STM and mints a factory bundle, every peer rebuilds a
        // reader-mode mirror from it and reads committed metadata through the
        // shared handle. Built in index order, so shard 0's bundle exists first.
        let mut metadata_bundle: Option<replica::SimMetadataBundle> = None;
        // One applied-metadata frontier per REPLICA, shared by its shards,
        // as the server bootstrap mints one per process. Volatile: a restart
        // below builds a fresh cell, matching a rebooted node.
        let mut metadata_applied_frontier = metadata::AppliedFrontier::default();
        if self.initial_voters > 1 {
            metadata_applied_frontier = metadata_applied_frontier.with_partition_freshness(
                outbox.monotonic_now(),
                configs::server::ServerConfig::default()
                    .cluster
                    .commit_busy_heartbeat_timeout
                    .get_duration(),
            );
        }
        let metadata_applied_frontier = Arc::new(metadata_applied_frontier);
        for shard_idx in 0..shards_per_replica {
            let inbox = inboxes[usize::from(shard_idx)]
                .take()
                .expect("mesh yields exactly one inbox per shard");
            let reply_inbox = reply_inboxes[usize::from(shard_idx)]
                .take()
                .expect("mesh yields exactly one reply inbox per shard");
            // Shard 0 owns metadata consensus, so only it carries the
            // superblock. Peers persist nothing.
            let shard_superblock = (shard_idx == 0).then(|| Rc::clone(&replica.superblock));
            let shard_journal = (shard_idx == 0).then(|| Rc::clone(&replica.metadata_journal));
            let (shard, writer_bundle, liveness_stops) = new_shard(ShardParams {
                replica_id: id,
                shard_idx,
                name: format!("replica-{id}-shard-{shard_idx}"),
                bus: &outbox,
                replica_count: self.initial_voters,
                senders: senders.clone(),
                inbox,
                reply_inbox,
                clock: consensus_clock.clone(),
                shell: self.shell,
                seed_root: self.seed_root,
                reader_bundle: metadata_bundle.clone(),
                superblock: shard_superblock,
                metadata_journal: shard_journal,
                recovered_state: None, // fresh boot: no recovered VSR state
                incarnation: replica.metadata_incarnation,
                fence_storage: fenced_bootstrap,
                data_dir: (shard_idx == 0).then(|| replica.data_dir.clone()).flatten(),
                system_path: &replica.system_path,
                // Fresh boot: `init_partition` seeds later, before any workload.
                seed_namespaces: &[],
                applied_frontier: Arc::clone(&metadata_applied_frontier),
                repair_ring_bytes_max: self.repair_ring_bytes_max,
                disk_io: self.disk_io,
            });
            replica.stop_txs.extend(liveness_stops);
            if shard_idx == 0 {
                metadata_bundle = Some(
                    writer_bundle.expect("shard 0 returns the metadata factory bundle for peers"),
                );
            }

            // Server-bootstrap wiring: one pump task per shard, stopped only by
            // the held stop channel or a crash abort.
            let (stop_tx, stop_rx) = shard::channel::<()>(1);
            let pump_shard = Rc::clone(&shard);
            // The simulator crashes replicas explicitly, so nothing reads
            // the shutdown flag a commit fault would flip.
            let pump_shutdown_flag = Arc::new(AtomicBool::new(false));
            replica
                .pump_tasks
                .push(self.executor.spawn_owned(id, async move {
                    pump_shard
                        .run_message_pump(stop_rx, pump_shutdown_flag)
                        .await;
                }));
            replica.stop_txs.push(stop_tx);
            replica.shards.push(shard);
            replica
                .lifecycle_reports
                .push(server::LifecycleReports::default());
            replica
                .group_offset_cleanups
                .push(server::GroupOffsetCleanup::default());
        }

        self.replicas.push(replica);
        self.outboxes.push(outbox);
        self.replica_count += 1;
    }

    /// Make every node bind its disk in metadata, as the server does, so a
    /// partition move can name it. Off by default because each binding is a
    /// metadata op that shifts the op numbers other runs replay.
    pub const fn bind_static_disks(&mut self) {
        self.static_disk_voters = self.initial_voters;
    }

    /// Configure the per-kind offset limit used by partitions materialised
    /// after this call.
    ///
    /// # Panics
    /// Panics when `consumer_offsets_max` is zero.
    pub fn set_consumer_offsets_max(&mut self, consumer_offsets_max: usize) {
        assert!(
            consumer_offsets_max > 0,
            "consumer offset limit must be nonzero"
        );
        self.consumer_offsets_max = consumer_offsets_max;
    }

    #[must_use]
    /// # Panics
    /// Panics when `replica_idx` is outside the simulated roster.
    pub fn partition_consumer_offset_counts(
        &self,
        replica_idx: usize,
        namespace: IggyNamespace,
        kind: iggy_common::ConsumerKind,
    ) -> Option<(usize, usize)> {
        self.replicas[replica_idx]
            .partition_shard(namespace)
            .plane
            .partitions()
            .with_partition(&namespace, |partition| {
                (
                    partition.durable_consumer_offset_count(kind),
                    partition.consumer_offset_map_count(kind),
                )
            })
    }

    /// Init a partition with its own consensus group on every live replica.
    ///
    /// The reconciler's outcome without running it: the namespace is committed to
    /// metadata, the partition materialises only on its hash-owning shard, and every
    /// shard gets the routing row stamped with the committed `created_revision`.
    /// Production seeds rows through `ReconcileOp::{InsertOwned,InsertRouted}`.
    ///
    /// # Panics
    /// If a replica's shard count does not fit `u32`; mesh construction caps it at
    /// `u16`.
    // TODO(hubcio): partitions created down this path are built via
    // `IggyPartition::with_in_memory_storage` and rely on the writer-less
    // persist branch in `IggyPartition`; give them first-class in-memory
    // segment storage so that branch can be deleted.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "`start_replica` is the only push to `replicas` and `outboxes`, and it numbers \
                  each replica with the u8 `replica_count`, so every index fits a u8"
    )]
    pub fn init_partition(&mut self, namespace: IggyNamespace) {
        let Some(created_view) = self.partition_created_view(namespace) else {
            return;
        };
        let durability = self.partition_durability(namespace);
        for (i, replica) in self.replicas.iter().enumerate() {
            if self.crashed.contains(&(i as u8)) {
                continue;
            }
            let streams = replica.shards[0].plane.metadata().mux_stm.streams();
            if streams.created_revision_for_namespace(namespace).is_none() {
                replica
                    .seeded_namespaces
                    .borrow_mut()
                    .insert(namespace, (created_view, durability));
                streams.seed_namespace_with_durability(
                    namespace,
                    namespace.inner(),
                    created_view,
                    durability,
                );
            }
            materialise_partition(replica, namespace, self.consumer_offsets_max);
        }
    }

    /// Make `namespace` a partition that places its batches on every replica,
    /// now and each time a replica builds it again. Call it right after
    /// [`Self::init_partition`], before the partition takes a prepare.
    pub fn place_batches(&mut self, namespace: IggyNamespace) {
        for replica in &self.replicas {
            replica.placing_namespaces.borrow_mut().insert(namespace);
            if let Some(partition) = replica
                .partition_shard(namespace)
                .plane
                .partitions()
                .get_mut_by_ns(&namespace)
            {
                partition.set_places_batches(true);
            }
        }
    }

    /// Make `namespace` a partition whose log a link feeds on every replica,
    /// now and each time a replica builds it again. Call it right after
    /// [`Self::init_partition`], before the partition takes a prepare.
    pub fn link_partition(&mut self, namespace: IggyNamespace) {
        for replica in &self.replicas {
            replica.linked_namespaces.borrow_mut().insert(namespace);
            if let Some(partition) = replica
                .partition_shard(namespace)
                .plane
                .partitions()
                .get_mut_by_ns(&namespace)
            {
                partition.set_linked(true);
            }
        }
    }

    /// Seed the metadata `Streams` STM on each live replica's shard-0 writer, so a
    /// poll's `resolve_partition_namespace` succeeds for `namespace`, which the
    /// partition-plane-only [`Self::init_partition`] does not populate.
    ///
    /// Shard 0 only: peers observe the seed through the shared left-right read
    /// handle, and seeding a reader-mode peer STM directly would panic. The
    /// reconciler is unwired here, so this bypasses it exactly as `init_partition`
    /// does for the partition plane. Pair the two for the same namespace on the
    /// dispatch-shell poll path.
    ///
    #[expect(
        clippy::cast_possible_truncation,
        reason = "`start_replica` is the only push to `replicas` and `outboxes`, and it numbers \
                  each replica with the u8 `replica_count`, so every index fits a u8"
    )]
    pub fn seed_stream_topic_partition(&mut self, namespace: IggyNamespace) {
        let Some(created_view) = self.partition_created_view(namespace) else {
            return;
        };
        let durability = self.partition_durability(namespace);
        for (i, replica) in self.replicas.iter().enumerate() {
            if self.crashed.contains(&(i as u8)) {
                continue;
            }
            replica
                .seeded_namespaces
                .borrow_mut()
                .insert(namespace, (created_view, durability));
            // Shard 0 is the sole metadata writer. Peers see the seed through the
            // left-right publish, so seeding a reader-mode peer STM would panic.
            replica.shards[0]
                .plane
                .metadata()
                .mux_stm
                .streams()
                .seed_namespace_with_durability(
                    namespace,
                    namespace.inner(),
                    created_view,
                    durability,
                );
        }
    }

    /// Seed `namespace`'s topic with `durability` for both messages and consumer
    /// offsets. Call before the first seed; a topic already seeded keeps its own.
    pub fn set_partition_durability(&mut self, namespace: IggyNamespace, durability: Durability) {
        debug_assert!(
            !self.partition_created_views.contains_key(&namespace),
            "{namespace:?} is already seeded with its own durability"
        );
        self.partition_durabilities.insert(namespace, durability);
    }

    fn partition_durability(&self, namespace: IggyNamespace) -> Durability {
        self.partition_durabilities
            .get(&namespace)
            .copied()
            .unwrap_or(Durability::Persisted)
    }

    /// Manual fixtures choose the metadata view at first seed and retain it
    /// for later seeds. Production create requests choose each assignment's
    /// initial view separately. `None` with no live metadata consensus to read.
    fn partition_created_view(&mut self, namespace: IggyNamespace) -> Option<u32> {
        if let Some(&created_view) = self.partition_created_views.get(&namespace) {
            return Some(created_view);
        }
        let created_view = self.metadata_view()?;
        self.partition_created_views.insert(namespace, created_view);
        Some(created_view)
    }

    /// Log `client` in against the deterministic root user through the dispatch
    /// shell: the real `on_client_request` path verifies the seeded root credentials
    /// and runs the consensus `Register`, then this binds the assigned session.
    /// Needs the shell on and the root user seeded (see `new_shard`); targets the
    /// primary, as [`Self::register_client_with_primary`] does.
    ///
    /// # Panics
    /// If no login reply arrives within `SETUP_TOTAL_STEPS`, or it carries no
    /// session.
    pub fn shell_login(&mut self, client: &SimClient) {
        self.shell_login_via(client, 0);
    }

    /// [`Self::shell_login`] against a chosen replica.
    ///
    /// Dialing a BACKUP is the only way to reach register forwarding: the backup
    /// verifies the credentials itself and sends only the consensus proposal on as
    /// `ForwardRegister`, parking the login until the matching
    /// `ForwardRegisterResult` returns, then answering on the connection it owns. A
    /// client that always dials the primary never produces those frames.
    ///
    /// # Panics
    /// If no login reply arrives within `SETUP_TOTAL_STEPS`, or it carries no
    /// session.
    pub fn shell_login_via(&mut self, client: &SimClient, target: u8) {
        self.shell_login_as(
            client,
            target,
            replica::SHELL_ROOT_USERNAME,
            replica::SHELL_ROOT_PASSWORD,
        );
    }

    /// [`Self::shell_login_via`] with the credentials of a user the run created.
    ///
    /// # Panics
    /// As [`Self::shell_login_via`].
    pub fn shell_login_as(
        &mut self,
        client: &SimClient,
        target: u8,
        username: &str,
        password: &str,
    ) {
        self.admit_shell_client(client);

        // From here this client talks the real client protocol. See
        // `SimClient::shell_wire`.
        client.set_shell_wire();
        let msg = client.login(username, password).into_generic();
        // `build_reply_with_body` maps the session field to `op`.
        let session = self
            .await_setup_reply(
                client,
                target,
                &msg,
                iggy_binary_protocol::Operation::Register,
                "shell_login",
            )
            .header()
            .op;
        assert!(session > 0, "shell_login: login reply carried no session");
        client.bind_session(session);
        self.discover_partition_contexts(client);
    }

    /// Put `client`'s connection metadata on every replica, as
    /// `install_client_fd` does in production. `ensure_transport_connection`
    /// reads it to admit the connection into the `SessionManager`, which a
    /// login's bind (Connected, Authenticated, Bound) requires.
    pub(crate) fn admit_shell_client(&self, client: &SimClient) {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
        for outbox in &self.outboxes {
            outbox.insert_client_meta(ClientConnMeta::new(
                client.client_id(),
                addr,
                ClientTransportKind::Tcp,
            ));
        }
    }

    /// Submit `message` to `target` and step until a client reply arrives,
    /// resubmitting every [`SETUP_RETRY_STEPS`] steps.
    ///
    /// Resubmitted verbatim, so the request id is stable. A shell request first
    /// binds its destination: setup logins can answer from a backup while the
    /// primary's transport remains unbound. The same identity and secret recover
    /// the existing session across those bindings.
    ///
    /// # Panics
    /// If no reply arrives within `SETUP_TOTAL_STEPS`. A handshake that never
    /// completes leaves the fixture unusable, so there is no useful `None`.
    fn await_setup_reply(
        &mut self,
        client: &SimClient,
        target: u8,
        message: &Message<GenericHeader>,
        expected_operation: iggy_binary_protocol::Operation,
        label: &str,
    ) -> Message<ReplyHeader> {
        self.try_await_setup_reply(client, target, message, expected_operation)
            .unwrap_or_else(|| {
                panic!(
                    "{label}: no reply for client {} within {SETUP_TOTAL_STEPS} steps \
                     (seed {:#x})",
                    client.client_id(),
                    self.seed,
                )
            })
    }

    /// [`Self::await_setup_reply`] that returns `None` instead of panicking when
    /// no reply arrives within `SETUP_TOTAL_STEPS`.
    fn try_await_setup_reply(
        &mut self,
        client: &SimClient,
        target: u8,
        message: &Message<GenericHeader>,
        expected_operation: iggy_binary_protocol::Operation,
    ) -> Option<Message<ReplyHeader>> {
        let client_id = client.client_id();
        let request = bytemuck::checked::from_bytes::<RequestHeader>(
            &message.as_slice()[..size_of::<RequestHeader>()],
        )
        .request;
        let bind_before_request =
            self.shell && expected_operation != iggy_binary_protocol::Operation::Register;
        let mut target = target;
        for step in 0..SETUP_TOTAL_STEPS {
            if step % SETUP_RETRY_STEPS == 0 {
                if bind_before_request {
                    self.submit_handshake(client, target);
                } else {
                    self.submit_request(client_id, target, message.deep_copy());
                }
                // Rotate, as the workload's resend path does. Retrying one replica
                // forever suffices on a perfect network and is useless once it is
                // partitioned or crashed mid-handshake: a register has to reach the
                // metadata primary, and this one may be neither reachable nor able
                // to forward.
                target = (target + 1) % self.replica_count.max(1);
            }
            let mut answer = None;
            for (from, reply) in self.step_with_senders() {
                let header = reply.header();
                if bind_before_request
                    && header.client == client_id
                    && header.operation == iggy_binary_protocol::Operation::Register
                    && let Some(session) = self.handshake_session(&reply)
                {
                    client.bind_session(session);
                    self.submit_request(client_id, from, message.deep_copy());
                    continue;
                }
                // Correlate. Stepping the whole simulator surfaces every client's
                // replies, and taking the first hands a two-client run another
                // client's committed op as this answer, whose `op` is then bound as
                // a session: a fenced client that evicts, recovers and repeats.
                //
                // Nor is a result-framed transport rejection an answer. Dispatch
                // refused to place the request (not primary, transferring, queue
                // full), stamped `op` with its commit point instead of a session and
                // left `status` at 0, so it reads as a completed handshake and hands
                // back a session the cluster never granted, silently, whenever that
                // commit point is nonzero.
                if header.client == client_id
                    && header.operation == expected_operation
                    && header.request == request
                {
                    if setup_reply_is_transient(&reply) {
                        continue;
                    }
                    if answer.is_none() {
                        answer = Some(reply);
                        continue;
                    }
                }
                self.deferred_client_replies.push((from, reply));
            }
            if answer.is_some() {
                return answer;
            }
        }
        None
    }

    /// Advance the simulation by one tick. Returns client replies delivered.
    ///
    /// Every shard runs its real message pump as an executor task. A step fires the
    /// virtual consensus tick, runs the pumps to quiescence, feeds network packets
    /// into the shard routers, runs the pumps over the resulting frames, then
    /// exchanges outboxes with the network. Pump interleaving is a seeded executor
    /// pick, and everything a step produces lands on the wire before network time
    /// advances.
    ///
    /// # Panics
    /// If a client-addressed packet comes from a client or does not decode as
    /// `ReplyHeader`, or a pump livelocks (poll budget exhausted).
    pub fn step(&mut self) -> Vec<Message<ReplyHeader>> {
        self.step_with_senders()
            .into_iter()
            .map(|(_, reply)| reply)
            .collect()
    }

    /// Make every shard tick visit every partition, as a tick did before
    /// quiet partitions slept. A run with it must replay the run without it:
    /// a difference means that a tick skipped a partition with work.
    pub const fn visit_every_partition(&mut self) {
        self.every_partition_due = true;
    }

    fn wake_partitions_if_every_one_is_due(&self) {
        if !self.every_partition_due {
            return;
        }
        for shard in self.replicas.iter().flat_map(|replica| &replica.shards) {
            shard.plane.partitions().wake_all();
        }
    }

    /// [`Self::step`], with the replica that sent each reply.
    ///
    /// # Panics
    /// As [`Self::step`].
    #[expect(
        clippy::too_many_lines,
        reason = "the phases of one step run in a fixed order, and one body keeps that order readable"
    )]
    pub fn step_with_senders(&mut self) -> Vec<(u8, Message<ReplyHeader>)> {
        // Ahead of this step's own traffic, so a driver sees replies in delivery
        // order rather than the order a handshake happened to interrupt.
        let mut client_replies = std::mem::take(&mut self.deferred_client_replies);

        // Phase 0: Fire the pumps' consensus-tick timers (view change,
        // retransmits) and run them to quiescence. Crashed replicas have no
        // live pump tasks, so they are skipped implicitly.
        self.wake_partitions_if_every_one_is_due();
        self.apply_throttles();
        self.executor.advance_time(CONSENSUS_TICK_INTERVAL);
        self.run_pumps();
        self.persist_retirements();

        // Phase 1: Deliver ready packets from the network into the shard
        // routers. `dispatch` classifies and enqueues onto the owning
        // shard's inbox; the pumps drain those frames in phase 1b.
        let mut packets = self.network.step();
        #[expect(
            clippy::iter_with_drain,
            reason = "recycle_buffer reuses the packet allocation on the next step"
        )]
        for packet in packets.drain(..) {
            match packet.to {
                ProcessId::Replica(id) => {
                    if !self.crashed.contains(&id)
                        && let Some(replica) = self.replicas.get(id as usize)
                    {
                        // Seeded homing: the receiving shard is usually NOT the
                        // owner, so the frame takes the real router hop (dispatch,
                        // mesh, owning pump), as when the coordinator homes a peer
                        // connection on an arbitrary shard.
                        let entry = self.entry_rng.random_range(0..replica.shards.len());
                        match packet.from {
                            // Shell mode: client requests enter through the real
                            // `on_client_request` handler, as the client-fd listener
                            // does in production, and drain as a task the executor
                            // interleaves with the pump. Partition writes carry the
                            // legacy `SendMessages` shape the real SDK sends, so
                            // `resolve_partition_request_namespace` decodes them
                            // here. Replica-sourced consensus frames route raw.
                            ProcessId::Client(client_id) if self.shell => {
                                // The draw above still happens, so pinning a
                                // connection leaves every other homing unchanged.
                                let home =
                                    *self.client_homes.entry((client_id, id)).or_insert(entry);
                                replica.shards[home]
                                    .deliver_client_request(client_id, packet.message);
                            }
                            ProcessId::Client(_) => {
                                let shard = &replica.shards[entry];
                                shard.dispatch(stamp_metadata_watermark(shard, packet.message));
                            }
                            ProcessId::Replica(sender) => {
                                let shard = &replica.shards[entry];
                                if let Some(link) = packet.link {
                                    shard.dispatch_from_replica_link(link, packet.message);
                                } else {
                                    shard.dispatch_from_replica(sender, packet.message);
                                }
                            }
                        }
                    }
                    // Crashed or missing: packet silently dropped.
                }
                ProcessId::Client(client_id) => {
                    let ProcessId::Replica(from) = packet.from else {
                        panic!("client {client_id} got a packet from another client");
                    };
                    // An eviction cannot decode as a reply. Preserve its sender
                    // so recovery binds the transport that refused the request.
                    if packet.message.header().command == Command::Eviction {
                        self.evicted.push((client_id, from));
                        continue;
                    }
                    let reply: Message<ReplyHeader> = packet
                        .message
                        .try_into_typed()
                        .expect("invalid message, wrong command type for a client response");
                    client_replies.push((from, reply));
                }
            }
        }
        self.network.recycle_buffer(packets);

        // Phase 1b: Pumps process the delivered frames (and their loopback
        // and reconcile follow-ups) to quiescence.
        self.run_pumps();

        self.reconcile_transitions();
        self.install_simulated_transfers();
        self.drive_geo();
        self.run_pumps();

        // Phase 2: Drain each replica's outbox into the network.
        #[expect(
            clippy::cast_possible_truncation,
            reason = "`start_replica` is the only push to `replicas` and `outboxes`, and it \
                      numbers each replica with the u8 `replica_count`, so every index fits a u8"
        )]
        for (i, outbox) in self.outboxes.iter().enumerate() {
            let envelopes = outbox.drain();
            if self.crashed.contains(&(i as u8)) {
                // Defensive: discard any messages from a crashed node's outbox.
                continue;
            }
            for envelope in envelopes {
                let from = ProcessId::Replica(i as u8);
                let to = if let Some(rid) = envelope.to_replica {
                    ProcessId::Replica(rid)
                } else if let Some(cid) = envelope.to_client {
                    ProcessId::Client(cid)
                } else {
                    continue;
                };
                let message = match envelope.payload {
                    bus::EnvelopePayload::Replica(m) | bus::EnvelopePayload::Client(m) => m,
                };
                if let Some((namespace, incarnation, view)) = view_scoped_partition_frame(&message)
                {
                    let sent = self
                        .partition_sent_views
                        .entry((i as u8, namespace, incarnation))
                        .or_default();
                    *sent = (*sent).max(view);
                }
                let link = envelope
                    .to_replica
                    .and_then(|target| self.replicas.get(usize::from(target)))
                    .and_then(|replica| replica.shards[0].bus.authenticated_metadata_link(i as u8));
                self.network.submit_link(from, to, message, link);
            }
        }

        // Phase 2b: the pings of the clients whose round is due.
        self.send_client_heartbeats();

        // Phase 3: Advance network time.
        self.network.tick();

        if let Some(mut observer) = self.step_observer.take() {
            observer(self);
            self.step_observer = Some(observer);
        }

        client_replies
    }

    /// Run `observer` after every step until [`Self::stop_observing_steps`], so
    /// a check sees every state that a driver helper steps through.
    pub fn observe_steps(&mut self, observer: impl FnMut(&Self) + 'static) {
        self.step_observer = Some(Box::new(observer));
    }

    /// Stop the check of [`Self::observe_steps`].
    pub fn stop_observing_steps(&mut self) {
        self.step_observer = None;
    }

    /// Stamp a metadata snapshot watermark on one replica, standing in for a
    /// checkpoint that superseded everything at or below `op`.
    ///
    /// Without a data directory there is no `SnapshotCoordinator`, so
    /// `checkpoint_if_needed` returns immediately and the watermark stays at zero.
    /// Nothing is evictable, the repair server has no compacted prefix to skip, and
    /// `RangeEvicted`, the only signal converting a repair into a state transfer,
    /// cannot occur however the cluster is driven.
    ///
    /// Stamping the number alone reaches the whole escalation without snapshot bytes
    /// to transfer, so the protocol path is coverable without the coordinator seam a
    /// real installing transfer needs.
    ///
    /// # Panics
    /// If `replica_idx` is out of range.
    pub fn stamp_metadata_snapshot(&self, replica_idx: usize, op: u64) {
        use journal::Journal;

        self.replicas[replica_idx]
            .metadata_journal
            .set_snapshot_op(op);
    }

    /// Submit this client's handshake to `target` WITHOUT stepping.
    ///
    /// The blocking helpers ([`Self::shell_login_via`],
    /// [`Self::register_client_with_primary`]) are for fixture setup, before a driver
    /// exists. Mid-run they step the simulator up to `SETUP_TOTAL_STEPS` times inside
    /// the driver's tick, with no `Workload::tick`, no fault injection and no
    /// invariant check, which is what `run_with_faults` is for. A driver recovering an
    /// evicted client submits here and picks the reply up from its normal loop.
    ///
    /// Sends the handshake this simulator's mode can answer: a login on the shell, a
    /// bare register on the raw path.
    pub fn submit_handshake(&mut self, client: &SimClient, target: u8) {
        let message = if self.shell {
            client.set_shell_wire();
            client.login(replica::SHELL_ROOT_USERNAME, replica::SHELL_ROOT_PASSWORD)
        } else {
            client.register()
        };
        self.submit_request(client.client_id(), target, message.into_generic());
    }

    /// The session a handshake reply carries, or `None` if it carries none. Not the
    /// caller's business because the field differs by path: the shell's login answers
    /// in `op`, the raw register in `commit`.
    #[must_use]
    pub fn handshake_session(&self, reply: &Message<ReplyHeader>) -> Option<u64> {
        if setup_reply_is_transient(reply) {
            return None;
        }
        let header = reply.header();
        let session = if self.shell { header.op } else { header.commit };
        (session > 0).then_some(session)
    }

    /// Ping every voter from `client` every `period` network ticks, as an SDK
    /// pings each of its connections.
    ///
    /// The server counts any frame as liveness of a connection. A group member
    /// that sends nothing for 1.2 heartbeat intervals loses its session, and
    /// its group revokes its partitions. Call this again after the client binds
    /// a new session, so that the ping carries it.
    ///
    /// # Panics
    /// If the simulator runs without the dispatch shell, or `period` is zero.
    pub fn start_client_heartbeats(&mut self, client: &SimClient, period: u64) {
        assert!(
            self.shell,
            "client heartbeats need the dispatch shell, because a raw replica answers PING with InvalidCommand"
        );
        assert!(period > 0, "a heartbeat needs a period");
        let client_id = client.client_id();
        self.client_heartbeats
            .retain(|heartbeat| heartbeat.client_id != client_id);
        self.client_heartbeats.push(ClientHeartbeat {
            client_id,
            ping: client.ping().into_generic(),
            period,
            next: self.network.current_tick() + period,
        });
    }

    /// Stop the pings of `client_id`.
    pub fn stop_client_heartbeats(&mut self, client_id: u128) {
        self.client_heartbeats
            .retain(|heartbeat| heartbeat.client_id != client_id);
    }

    fn send_client_heartbeats(&mut self) {
        let now = self.network.current_tick();
        for heartbeat in &mut self.client_heartbeats {
            if now < heartbeat.next {
                continue;
            }
            heartbeat.next = now + heartbeat.period;
            for replica in 0..self.replica_count {
                self.network.submit(
                    ProcessId::Client(heartbeat.client_id),
                    ProcessId::Replica(replica),
                    heartbeat.ping.deep_copy(),
                );
            }
        }
    }

    /// Take the evicted clients and refusing replicas since the last call.
    ///
    /// A driver must rebind their transports. The successful handshake determines
    /// whether outstanding requests still belong to the recovered retry session.
    pub fn take_evictions(&mut self) -> Vec<(u128, u8)> {
        std::mem::take(&mut self.evicted)
    }

    /// Rolling hash of the executor schedule: every poll and timer fire. Two runs
    /// from the same seed and inputs must agree; determinism tests assert on it
    /// alongside the reply-trace hash.
    #[must_use]
    pub const fn schedule_hash(&self) -> u64 {
        self.executor.schedule_hash()
    }

    /// Run the executor until every pump is parked again.
    ///
    /// # Panics
    /// On budget exhaustion: pumps are event-driven, so it means a spin-waking task,
    /// a livelock bug, reproducible from the seed. Also on a lost wakeup, a
    /// non-crashed pump quiescing with a non-empty inbox (see
    /// [`Self::assert_inboxes_drained`]).
    fn run_pumps(&mut self) {
        match self.executor.run_until_stalled(POLL_BUDGET) {
            RunOutcome::Quiescent { .. } => self.assert_inboxes_drained(),
            RunOutcome::BudgetExhausted { polls } => panic!(
                "simulator livelock: {polls} polls without quiescing \
                 (seed {:#x}, schedule hash {:#x})",
                self.seed,
                self.executor.schedule_hash(),
            ),
        }
    }

    /// Lost-work tripwire. At executor quiescence every live pump must have drained
    /// both inbox lanes and its parked-frame redispatch queue. A non-empty lane on a
    /// non-crashed replica means a frame reached the channel without waking the
    /// target pump. A non-empty redispatch queue means a materialisation staged work
    /// without the pump's priority drain completing. Every pump holds a standing
    /// `CONSENSUS_TICK_INTERVAL` timer, so the next `advance_time` would re-poll and
    /// silently drain either case, masking the fault. Trip here instead.
    ///
    /// Incomplete by construction: only catches a lost wakeup while the un-woken
    /// frame is still queued at quiescence, since a later frame that does wake the
    /// pump drains the whole inbox. Safe in direction, though: a non-empty inbox at
    /// true quiescence is always a real lost wake, so it never false-trips.
    ///
    /// Crashed replicas are skipped: their pump tasks are aborted, so a stranded
    /// frame has no drainer and is expected.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "`start_replica` is the only push to `replicas` and `outboxes`, and it numbers \
                  each replica with the u8 `replica_count`, so every index fits a u8"
    )]
    fn assert_inboxes_drained(&self) {
        for (replica_id, replica) in self.replicas.iter().enumerate() {
            if self.crashed.contains(&(replica_id as u8))
                || self.executor.replica_paused(replica_id as u8)
            {
                continue;
            }
            for shard in &replica.shards {
                // First and unconditional. A fenced pump has exited, so its frames
                // pile up exactly as a missed wake does and every lane assert below
                // would misreport the cause -- and the pump's `FatalCommit` return
                // is dropped at the spawn, so nothing else sees it. Gated on a
                // non-empty inbox, a fenced pump that happened to drain would pass
                // quiescence outright.
                assert!(
                    shard.fenced_partition_fault().is_none(),
                    "fenced pump: replica {replica_id} shard {} exited on a fatal commit ({:?}). \
                     Not a lost wakeup; fix the commit failure (seed {:#x}, schedule hash {:#x})",
                    shard.id,
                    shard.fenced_partition_fault(),
                    self.seed,
                    self.executor.schedule_hash(),
                );
                // A pump awaiting a held metadata sync drains nothing until the
                // sync completes, as a process blocked in fsync does.
                if shard.id == 0 && replica.metadata_journal.syncs_held() {
                    continue;
                }
                let pending = shard.inbox_len();
                assert_eq!(
                    pending,
                    0,
                    "lost wakeup: replica {replica_id} shard {} inbox holds {pending} \
                     frame(s) at quiescence (seed {:#x}, schedule hash {:#x})",
                    shard.id,
                    self.seed,
                    self.executor.schedule_hash(),
                );
                let pending_replies = shard.reply_inbox_len();
                assert_eq!(
                    pending_replies,
                    0,
                    "lost wakeup: replica {replica_id} shard {} reply lane holds \
                     {pending_replies} frame(s) at quiescence (seed {:#x}, schedule hash {:#x})",
                    shard.id,
                    self.seed,
                    self.executor.schedule_hash(),
                );
                let pending_completions = shard.poll_completion_inbox_len();
                assert_eq!(
                    pending_completions,
                    0,
                    "lost wakeup: replica {replica_id} shard {} completion lane holds \
                     {pending_completions} result(s) at quiescence (seed {:#x}, schedule hash {:#x})",
                    shard.id,
                    self.seed,
                    self.executor.schedule_hash(),
                );
                let pending_redispatch = shard.redispatched_frame_count();
                assert_eq!(
                    pending_redispatch,
                    0,
                    "lost redispatch: replica {replica_id} shard {} redispatch queue holds \
                     {pending_redispatch} frame(s) at quiescence (seed {:#x}, schedule hash {:#x})",
                    shard.id,
                    self.seed,
                    self.executor.schedule_hash(),
                );
            }
        }
    }

    /// Stand in for the partition state transfer the in-memory storage cannot
    /// serve: a member missing its materialization installs op 0 once its
    /// group's primary still journals op 1, and journal repair carries the rest.
    fn install_simulated_transfers(&self) {
        for (index, replica) in self.replicas.iter().enumerate() {
            let member = u8::try_from(index).expect("replica id fits u8");
            if self.crashed.contains(&member) {
                continue;
            }
            let namespaces: Vec<IggyNamespace> = replica
                .partition_superblocks
                .borrow()
                .keys()
                .copied()
                .collect();
            for namespace in namespaces {
                let partitions = replica.partition_shard(namespace).plane.partitions();
                let Some(copy) = partitions.peek_by_ns(&namespace) else {
                    continue;
                };
                if copy.consensus().awaits_recovery_view() {
                    continue;
                }
                if !copy.requires_state_transfer() {
                    if partitions::gains_history_record(
                        copy.consensus().holds_history_record(),
                        copy.consensus().is_normal(),
                        copy.requires_state_transfer(),
                    ) {
                        replica.pending_history.borrow_mut().remove(&namespace);
                        copy.consensus()
                            .set_copy_history(consensus::CopyHistory::Recorded);
                    }
                    continue;
                }
                let incarnation = copy.created_revision();
                if (copy.consensus().roster_holds_no_history()
                    || self.serves_from_op_one(namespace, incarnation, member))
                    && let Some(partition) = partitions.get_mut_by_ns(&namespace)
                {
                    partition.install_simulated_transfer_at_op_zero();
                }
            }
        }
    }

    /// Whether a live replica other than `member` leads `namespace` in its
    /// `incarnation` in normal operation and still journals its first op.
    fn serves_from_op_one(&self, namespace: IggyNamespace, incarnation: u64, member: u8) -> bool {
        (0..self.replica_count)
            .filter(|&source| source != member && !self.crashed.contains(&source))
            .any(|source| {
                self.replicas[usize::from(source)]
                    .partition_shard(namespace)
                    .plane
                    .partitions()
                    .peek_by_ns(&namespace)
                    .is_some_and(|partition| {
                        let consensus = partition.consensus();
                        partition.created_revision() == incarnation
                            && !partition.requires_state_transfer()
                            && consensus.status() == Status::Normal
                            && consensus.is_primary()
                            && (consensus.sequencer().current_sequence() == 0
                                || !partition
                                    .log
                                    .journal()
                                    .inner
                                    .repair_headers_in(1..=1)
                                    .is_empty())
                    })
            })
    }

    fn reconcile_transitions(&mut self) {
        let now = self.realtime_micros();
        let timeout = rebalancing_timeout_micros();
        let builds_geo_topics = self.geo.is_some();
        for (index, replica) in self.replicas.iter().enumerate() {
            if self
                .crashed
                .contains(&u8::try_from(index).expect("replica id fits u8"))
            {
                continue;
            }
            let streams = replica.shards[0].plane.metadata().mux_stm.streams();
            // Whether to materialise the target when nothing hosts it. A recreated
            // fixture topic takes no lifecycle path, so its new incarnation only
            // replaces a hosted one, or comes up where a restart deferred it.
            let mut targets: BTreeMap<IggyNamespace, bool> = replica
                .seeded_namespaces
                .borrow()
                .keys()
                .map(|&namespace| (namespace, false))
                .collect();
            targets.extend(
                replica
                    .deferred_partitions
                    .borrow()
                    .iter()
                    .map(|&namespace| (namespace, true)),
            );
            let node = u8::try_from(index).expect("replica id fits u8");
            report_static_disk(replica, node, self.static_disk_voters, now);
            // A move stages its incoming copies before it changes any committed
            // assignment, so no partition change announces them.
            let moves = streams.active_moves();
            targets.extend(
                moves
                    .iter()
                    .filter(|record| server::incoming_copy(record, node))
                    .map(|record| (IggyNamespace::from_raw(record.namespace), true)),
            );
            for intent in streams.pending_lifecycles() {
                for target in intent.partitions {
                    targets.insert(
                        IggyNamespace::new(
                            intent.stream_id as usize,
                            target.topic_id as usize,
                            target.partition_id as usize,
                        ),
                        true,
                    );
                }
            }
            // A geo topic comes from a client and not from a fixture, so its
            // partitions are built as the production reconciler builds every
            // committed partition.
            if builds_geo_topics {
                targets.extend(
                    streams
                        .read(geo_partitions)
                        .into_iter()
                        .map(|namespace| (namespace, true)),
                );
            }
            for transition in streams.consumer_group_pending_revocations() {
                targets.insert(
                    IggyNamespace::new(
                        transition.stream_id as usize,
                        transition.topic_id as usize,
                        transition.partition_id as usize,
                    ),
                    true,
                );
            }
            for (namespace, materialise_unhosted) in targets {
                let incarnation = streams.created_revision_for_namespace(namespace);
                let partitions = replica.partition_shard(namespace).plane.partitions();
                match partitions
                    .peek_by_ns(&namespace)
                    .map(IggyPartition::created_revision)
                {
                    // A recreated topic reuses the deleted one's ids. The production
                    // reconciler tears the deleted incarnation down before it
                    // materializes the new one.
                    Some(local) if incarnation.is_some_and(|current| current != local) => {
                        partitions.remove(&namespace);
                    }
                    Some(_) => continue,
                    None if !materialise_unhosted => continue,
                    None => {}
                }
                if let Some(view) = streams.created_view_for_namespace(namespace) {
                    self.partition_created_views
                        .entry(namespace)
                        .or_insert(view);
                    if materialise_partition(replica, namespace, self.consumer_offsets_max) {
                        replica.deferred_partitions.borrow_mut().remove(&namespace);
                    }
                }
            }
            release_moved_copies(replica, node, &moves, now);
            rebuild_stranded_copies(replica, self.initial_voters, now);
            for ((shard, reports), cleanup) in replica
                .shards
                .iter()
                .zip(&replica.lifecycle_reports)
                .zip(&replica.group_offset_cleanups)
            {
                server::reconcile_pending_revocations(shard, now, timeout);
                server::reconcile_partition_lifecycles(shard, reports, now);
                server::reconcile_consumer_group_offsets(shard, cleanup);
            }
        }
    }

    /// Submit a client request into the simulated network: a client opening a TCP
    /// connection and sending a message to a replica.
    pub fn submit_request(
        &mut self,
        client_id: u128,
        target_replica: u8,
        message: Message<GenericHeader>,
    ) {
        self.network.submit(
            ProcessId::Client(client_id),
            ProcessId::Replica(target_replica),
            message,
        );
    }

    fn raw_change_password(
        &self,
        client: &SimClient,
        target: u8,
        user: &str,
        current_password: &str,
        new_password: &str,
    ) -> Message<RoutedRequestHeader> {
        let user_id =
            iggy_binary_protocol::WireIdentifier::named(user).expect("valid fixture username");
        self.replicas[usize::from(target)].shards[0]
            .plane
            .metadata()
            .mux_stm
            .users()
            .read(|users| {
                client.raw_change_password(
                    user_id,
                    users.user_by_name(user),
                    current_password,
                    new_password,
                )
            })
    }

    /// Model discovery before creating requests, never while delivering or retrying them.
    pub fn discover_partition_contexts(&self, client: &SimClient) {
        let Some((replica, _)) = self
            .replicas
            .iter()
            .zip(0..self.replica_count)
            .filter(|(_, replica_id)| !self.crashed.contains(replica_id))
            .max_by_key(|(replica, _)| replica.shards[0].plane.metadata().applied_frontier().get())
        else {
            return;
        };
        let metadata = replica.shards[0].plane.metadata();
        let metadata_op = metadata.applied_frontier().get();
        let () = metadata.mux_stm.streams().read(|inner| {
            for (stream_id, stream) in &inner.items {
                for (topic_id, topic) in &stream.topics {
                    for partition in &topic.partitions {
                        client.set_partition_context(
                            IggyNamespace::new(stream_id, topic_id, partition.id),
                            PartitionContext {
                                incarnation: partition.created_revision,
                                owner_generation: 0,
                                metadata_op,
                            },
                        );
                    }
                }
            }
        });
    }

    /// Whether client requests go through the real dispatch shell. A driver has to
    /// know: the paths do not share a handshake (`Register` versus a login that mints
    /// a session), so re-establishing a client mid-run has to pick the served one.
    #[must_use]
    pub const fn is_shell(&self) -> bool {
        self.shell
    }

    /// Register a client via the primary (replica 0): sends `Register` through the
    /// metadata plane and binds the assigned session on `SimClient`.
    ///
    /// # Panics
    /// If no reply arrives within `SETUP_TOTAL_STEPS`.
    pub fn register_client_with_primary(&mut self, client: &SimClient) {
        self.register_client_via(client, 0);
    }

    /// [`Self::register_client_with_primary`] against a chosen replica, the raw
    /// counterpart of [`Self::shell_login_via`]. A driver re-registering an evicted
    /// client picks a live replica, and the primary may be the one whose restart
    /// caused the eviction.
    ///
    /// # Panics
    /// If no reply arrives within `SETUP_TOTAL_STEPS`.
    pub fn register_client_via(&mut self, client: &SimClient, target: u8) {
        let msg = client.register().into_generic();
        let reply = self.await_setup_reply(
            client,
            target,
            &msg,
            iggy_binary_protocol::Operation::Register,
            "register_client_with_primary",
        );
        let header = reply.header();
        debug_assert_eq!(
            header.operation,
            iggy_binary_protocol::Operation::Register,
            "register_client_with_primary: first reply was not Register"
        );
        assert_eq!(
            header.client,
            client.client_id(),
            "register_client_with_primary: reply client_id mismatch (expected {}, got {})",
            client.client_id(),
            header.client,
        );
        client.bind_session(header.commit);
        self.discover_partition_contexts(client);
    }

    /// Crash a replica: abort its pump tasks, disable its network links, discard its
    /// outbox. The object stays alive but receives nothing; a following
    /// [`Self::replica_restart`] drops and rebuilds it from the durable superblock,
    /// which is where volatile state is actually lost and recovered. Its machine
    /// loses power, so the WAL keeps only what it synced.
    ///
    /// # Panics
    /// If the replica is already crashed.
    pub fn replica_crash(&mut self, replica_index: u8) {
        self.stop_replica(replica_index, Crash::PowerLoss);
    }

    /// Kill a replica's process on a machine that keeps running. As
    /// [`Self::replica_crash`], but the OS still holds what the process wrote
    /// to its WAL without a sync, and the restart reads it back.
    ///
    /// # Panics
    /// If the replica is already crashed.
    pub fn replica_kill(&mut self, replica_index: u8) {
        self.stop_replica(replica_index, Crash::Process);
    }

    fn stop_replica(&mut self, replica_index: u8, crash: Crash) {
        assert!(
            !self.crashed.contains(&replica_index),
            "cannot crash replica {replica_index}: already down"
        );

        // Hard stop: futures drop mid-await, destructors cancel their channel and
        // timer registrations, and the graceful inbox drain never runs. A crash, not
        // a shutdown.
        for task in &self.replicas[replica_index as usize].pump_tasks {
            self.executor.abort(*task);
        }

        // Detached dispatch tasks this replica's bus spawned (off-pump poll IO,
        // request drains), so a crash leaves none running against a dead replica.
        self.executor.abort_replica_spawned(replica_index);

        // Discard any unsent messages (never reached the wire).
        self.outboxes[replica_index as usize].drain();

        // Handles the dead process held go stale, as they do across a real
        // restart.
        self.replicas[replica_index as usize]
            .partition_storage
            .crash(crash);
        self.replicas[replica_index as usize]
            .metadata_journal
            .crash(crash);

        // Block all network links to/from this process.
        self.network
            .process_disable(ProcessId::Replica(replica_index));
        self.client_homes
            .retain(|(_, replica), _| *replica != replica_index);
        for outbox in &self.outboxes {
            outbox.set_replica_down(replica_index, true);
        }

        self.crashed.insert(replica_index);
    }

    /// `true` if the replica is currently crashed.
    #[must_use]
    pub fn is_crashed(&self, replica_index: u8) -> bool {
        self.crashed.contains(&replica_index)
    }

    /// Restart a crashed replica: drop its shards, losing all volatile consensus
    /// state as a real restart does, and rebuild against the retained superblock,
    /// recovering `(view, log_view)` from disk as production's
    /// `restore_metadata_consensus` does. Superblock and outbox are harness-owned and
    /// survive the drop; a fresh mesh and pump tasks are wired and the network
    /// re-enabled.
    ///
    /// As a server boot does, a multi-member metadata plane and each reopened
    /// partition of a wider group vote untrusted until fresh peers bound their view.
    ///
    /// # Panics
    /// If the replica is not crashed, or its shard count does not fit `u16`; mesh
    /// construction caps it.
    pub fn replica_restart(&mut self, replica_index: u8) {
        self.replica_restart_losing_partitions(replica_index, &[]);
    }

    /// Restart a crashed replica whose `lost` partitions come back with no log,
    /// as a server whose partition directories were wiped does: the group
    /// re-materialises from its recorded view alone and may not elect on it.
    ///
    /// # Panics
    /// As [`Self::replica_restart`].
    pub fn replica_restart_losing_partitions(&mut self, replica_index: u8, lost: &[IggyNamespace]) {
        self.restart_replica(replica_index, lost, false, false);
    }

    /// Restart with a missing partition store or the store of a previous incarnation.
    ///
    /// # Panics
    /// If the replica is running or has no store for this namespace.
    #[cfg(test)]
    pub(crate) fn replica_restart_with_partition_store(
        &mut self,
        replica_index: u8,
        namespace: IggyNamespace,
        restored: Option<(u64, Rc<SimSuperblock>)>,
    ) {
        assert!(self.is_crashed(replica_index));
        let replica = &self.replicas[usize::from(replica_index)];
        replica
            .partition_shard(namespace)
            .plane
            .partitions()
            .remove(&namespace);
        let (current, _) = replica
            .partition_superblocks
            .borrow_mut()
            .remove(&namespace)
            .expect("partition store before fault");
        partition_wal::remove(&replica.partition_storage, namespace, current);
        replica.partition_logs.borrow_mut().remove(&namespace);
        if let Some((revision, store)) = restored {
            assert!(
                revision < current,
                "restored store must predate this incarnation"
            );
            replica
                .partition_superblocks
                .borrow_mut()
                .insert(namespace, (revision, store));
        }
        replica.deferred_partitions.borrow_mut().insert(namespace);
        self.replica_restart(replica_index);
    }

    /// Restart a crashed replica whose metadata journal and superblock were wiped.
    ///
    /// # Panics
    /// As [`Self::replica_restart`].
    pub fn replica_restart_losing_metadata(&mut self, replica_index: u8) {
        self.restart_replica(replica_index, &[], false, true);
    }

    /// Restart a crashed replica as `iggy-server --lost-voter` does, asking the
    /// other voters to retire `lost` before its metadata view binds.
    ///
    /// # Panics
    /// As [`Self::replica_restart`].
    pub fn replica_restart_retiring(&mut self, replica_index: u8, lost: &[u8]) {
        self.restart_replica(replica_index, &[], false, false);
        let requests = lost.iter().fold(0u32, |nodes, node| nodes | 1 << node);
        self.metadata_consensus(usize::from(replica_index))
            .expect("a voter runs metadata consensus on shard 0")
            .set_retirement_requests(requests);
    }

    /// Persist the retirements each live replica decided, as the reconciler
    /// pass of shard 0 writes them to disk before any shard acts on them.
    fn persist_retirements(&self) {
        for (index, replica) in self.replicas.iter().enumerate() {
            let replica_index = u8::try_from(index).expect("replica index fits u8");
            if self.crashed.contains(&replica_index) {
                continue;
            }
            let changes = replica.shards[0].take_retirement_changes();
            if !changes.is_empty() {
                let outbox = &self.outboxes[index];
                outbox.set_retired_nodes(changes.apply(outbox.retired_nodes()));
            }
        }
    }

    /// Restart a crashed replica whose `replicated` partitions come back with
    /// only what their WAL had synced, as a server that lost power does: its
    /// boot discards the segment bytes that the durable WAL does not cover.
    /// [`Self::replica_restart`] keeps every applied message, which such a
    /// topic does not promise. A `persisted` partition keeps its log.
    ///
    /// If only part of the applied prefix survived, the simulator resets the
    /// partition log and WAL to zero. A peer must supply the missing history.
    ///
    /// # Panics
    /// As [`Self::replica_restart`].
    pub fn replica_restart_losing_unsynced_messages(&mut self, replica_index: u8) {
        self.restart_replica(replica_index, &[], true, false);
    }

    fn restart_replica(
        &mut self,
        replica_index: u8,
        lost: &[IggyNamespace],
        unsynced_messages_lost: bool,
        metadata_lost: bool,
    ) {
        assert!(
            self.crashed.contains(&replica_index),
            "cannot restart replica {replica_index}: not crashed"
        );
        let idx = replica_index as usize;
        let shards_per_replica =
            u16::try_from(self.replicas[idx].shards.len()).expect("shard count fits u16");
        // The metadata WAL is harness-owned too, so the rebuilt shard 0 recovers
        // op/commit and committed state from it rather than from an empty journal.
        let (superblock, metadata_journal) = if metadata_lost {
            (Rc::default(), Rc::default())
        } else {
            (
                Rc::clone(&self.replicas[idx].superblock),
                Rc::clone(&self.replicas[idx].metadata_journal),
            )
        };
        // Bumped so an in-flight StartView addressed to the previous incarnation is
        // ignored. Deterministic, so replay stays byte-identical.
        let metadata_incarnation = self.replicas[idx].metadata_incarnation + 1;
        // Partition superblocks carry forward too: a re-materialised group must
        // recover its recorded view from the same store, as a rebooted server
        // partition reads the record in its directory.
        let partition_superblocks =
            std::mem::take(&mut *self.replicas[idx].partition_superblocks.borrow_mut());
        let partition_storage = self.replicas[idx].partition_storage.clone();
        // Take each live partition's log while its shard still stands: a real
        // server's messages are in segment files its boot recovers the offset counter
        // from, so rebuilding with nothing would model total data loss rather than a
        // restart. Before the rebuild, which drops the shards. A log the last boot
        // retained for a group its replay had not reached yet is still owed too.
        let mut partition_logs =
            std::mem::take(&mut *self.replicas[idx].partition_logs.borrow_mut());
        let mut unsynced_partition_logs =
            std::mem::take(&mut *self.replicas[idx].unsynced_partition_logs.borrow_mut());
        partition_logs.extend(self.retain_partition_logs(idx, &partition_superblocks));
        for namespace in lost {
            partition_logs.remove(namespace);
        }
        if unsynced_messages_lost {
            unsynced_partition_logs.extend(partition_logs.keys().copied());
        }
        unsynced_partition_logs.retain(|namespace| partition_logs.contains_key(namespace));
        let seeded_namespaces = self.replicas[idx].seeded_namespaces.borrow().clone();
        let placing_namespaces = self.replicas[idx].placing_namespaces.borrow().clone();
        let linked_namespaces = self.replicas[idx].linked_namespaces.borrow().clone();
        let seed_namespaces: Vec<_> = seeded_namespaces
            .iter()
            .map(|(&namespace, &(view, durability))| (namespace, view, durability))
            .collect();
        let materialized_namespaces: BTreeSet<_> = partition_superblocks
            .keys()
            .chain(self.replicas[idx].deferred_partitions.borrow().iter())
            .copied()
            .collect();

        // Carried like the WAL and superblocks: the rebuilt replica has to find the
        // snapshot its previous incarnation persisted.
        let replica_data_dir = self.replicas[idx].data_dir.clone();
        let system_path = self.replicas[idx].system_path.clone();

        let (shards, stop_txs, pump_tasks) = self.restart_shards(
            replica_index,
            shards_per_replica,
            &superblock,
            &metadata_journal,
            metadata_incarnation,
            &seed_namespaces,
        );

        // Replacing the replica drops the old shards, losing all volatile consensus
        // state as a real restart does. The harness-owned superblock carries over.
        let lifecycle_reports = shards
            .iter()
            .map(|_| server::LifecycleReports::default())
            .collect();
        let group_offset_cleanups = shards
            .iter()
            .map(|_| server::GroupOffsetCleanup::default())
            .collect();
        self.replicas[idx] = SimReplica {
            seeded_namespaces: RefCell::new(seeded_namespaces),
            placing_namespaces: RefCell::new(placing_namespaces),
            linked_namespaces: RefCell::new(linked_namespaces),
            shards,
            superblock,
            metadata_journal,
            metadata_incarnation,
            storage_incarnation: self.replicas[idx].storage_incarnation,
            partition_superblocks: RefCell::new(partition_superblocks),
            partition_storage,
            partial_wal_resets: self.replicas[idx].partial_wal_resets.clone(),
            persisted_wal_shortfalls: self.replicas[idx].persisted_wal_shortfalls.clone(),
            partition_logs: RefCell::new(partition_logs),
            unsynced_partition_logs: RefCell::new(unsynced_partition_logs),
            deferred_partitions: RefCell::new(BTreeSet::new()),
            partition_fences: Cell::new(0),
            pending_history: std::mem::take(&mut self.replicas[idx].pending_history),
            data_dir: replica_data_dir,
            system_path,
            stop_txs,
            pump_tasks,
            lifecycle_reports,
            group_offset_cleanups,
            transition_reports: RefCell::default(),
            stranded_copies: RefCell::default(),
        };

        self.rejoin_replica(replica_index, materialized_namespaces, metadata_lost);
    }

    /// Build the shards of a restarted replica on a fresh mesh, each with its
    /// message pump. Runs while the crashed shards still stand, so their drop
    /// comes after, when the caller replaces the replica. The new shards keep
    /// the data directory and the system path of the crashed replica.
    ///
    /// # Panics
    /// If the mesh does not yield one inbox per shard, or if shard 0 returns no
    /// metadata bundle.
    fn restart_shards(
        &mut self,
        replica_index: u8,
        shards_per_replica: u16,
        superblock: &Rc<SimSuperblock>,
        metadata_journal: &Rc<SimJournal<MemStorage>>,
        metadata_incarnation: u128,
        seed_namespaces: &[(IggyNamespace, u32, Durability)],
    ) -> (Vec<Rc<Replica>>, Vec<shard::Sender<()>>, Vec<TaskId>) {
        let idx = usize::from(replica_index);
        // Durable VSR state from the retained superblock, before the rebuild, as
        // production reads it in `restore_metadata_consensus`.
        let recovered_state = superblock
            .read_latest_sync()
            .and_then(|bytes| VsrState::try_from(bytes.as_slice()).ok());

        let consensus_clock = ConsensusClock::new(Rc::new(SimClock::new(self.executor.timer())));
        let outbox = Rc::clone(&self.outboxes[idx]);
        #[cfg(test)]
        outbox
            .activation_disk
            .set(Some(self.replicas[idx].storage_incarnation));
        let (senders, mut inboxes, mut reply_inboxes) =
            shard::shard_mesh_channels(shards_per_replica, SIM_INBOX_CAPACITY, SIM_INBOX_CAPACITY);

        let mut shards = Vec::with_capacity(usize::from(shards_per_replica));
        let mut stop_txs = Vec::with_capacity(usize::from(shards_per_replica));
        let mut pump_tasks = Vec::with_capacity(usize::from(shards_per_replica));
        let mut metadata_bundle: Option<replica::SimMetadataBundle> = None;
        let mut metadata_applied_frontier = metadata::AppliedFrontier::default();
        if self.replica_count > 1 {
            metadata_applied_frontier = metadata_applied_frontier.with_partition_freshness(
                outbox.monotonic_now(),
                configs::server::ServerConfig::default()
                    .cluster
                    .commit_busy_heartbeat_timeout
                    .get_duration(),
            );
        }
        let metadata_applied_frontier = Arc::new(metadata_applied_frontier);
        for shard_idx in 0..shards_per_replica {
            let inbox = inboxes[usize::from(shard_idx)]
                .take()
                .expect("mesh yields exactly one inbox per shard");
            let reply_inbox = reply_inboxes[usize::from(shard_idx)]
                .take()
                .expect("mesh yields exactly one reply inbox per shard");
            let shard_superblock = if shard_idx == 0 {
                Some(superblock.clone())
            } else {
                None
            };
            let shard_journal = (shard_idx == 0).then(|| Rc::clone(metadata_journal));
            let (shard, writer_bundle, liveness_stops) = new_shard(ShardParams {
                replica_id: replica_index,
                shard_idx,
                name: format!("replica-{replica_index}-shard-{shard_idx}"),
                bus: &outbox,
                replica_count: self.initial_voters,
                senders: senders.clone(),
                inbox,
                reply_inbox,
                clock: consensus_clock.clone(),
                shell: self.shell,
                seed_root: self.seed_root,
                reader_bundle: metadata_bundle.clone(),
                superblock: shard_superblock,
                metadata_journal: shard_journal,
                recovered_state: recovered_state.as_ref(),
                incarnation: metadata_incarnation,
                fence_storage: true,
                data_dir: (shard_idx == 0)
                    .then(|| self.replicas[idx].data_dir.clone())
                    .flatten(),
                system_path: &self.replicas[idx].system_path,
                seed_namespaces,
                applied_frontier: Arc::clone(&metadata_applied_frontier),
                repair_ring_bytes_max: self.repair_ring_bytes_max,
                disk_io: self.disk_io,
            });
            stop_txs.extend(liveness_stops);
            if shard_idx == 0 {
                metadata_bundle =
                    Some(writer_bundle.expect("shard 0 returns the metadata factory bundle"));
            }
            let (stop_tx, stop_rx) = shard::channel::<()>(1);
            let pump_shard = Rc::clone(&shard);
            let pump_shutdown_flag = Arc::new(AtomicBool::new(false));
            pump_tasks.push(self.executor.spawn_owned(replica_index, async move {
                pump_shard
                    .run_message_pump(stop_rx, pump_shutdown_flag)
                    .await;
            }));
            stop_txs.push(stop_tx);
            shards.push(shard);
        }
        (shards, stop_txs, pump_tasks)
    }

    /// Bring a rebuilt replica back: re-materialise the groups it had, wire its
    /// geo store, record a lost metadata store, and reconnect it.
    ///
    /// # Panics
    /// If `metadata_lost` and shard 0 of the replica runs no metadata consensus.
    fn rejoin_replica(
        &mut self,
        replica_index: u8,
        materialized_namespaces: BTreeSet<IggyNamespace>,
        metadata_lost: bool,
    ) {
        let idx = usize::from(replica_index);
        // Re-materialise every group this replica had before the crash, as a
        // rebooted server re-opens every partition directory it owns. This is what
        // makes the carried-forward superblock load-bearing: the group recovers its
        // recorded `(view, log_view)` instead of re-entering view 0. The metadata half
        // of the seed already ran inside `new_shard`, ahead of the replay.
        // A group the replay has not committed yet comes up once it has, the way
        // the production reconciler builds it after boot.
        for namespace in materialized_namespaces {
            let replica = &self.replicas[idx];
            if !materialise_partition(replica, namespace, self.consumer_offsets_max) {
                replica.deferred_partitions.borrow_mut().insert(namespace);
            }
        }

        // After the partitions, as boot wires the store once it built them.
        self.wire_geo(replica_index);

        if metadata_lost {
            // The wipe took the retired set with the rest of the system path.
            self.outboxes[idx].set_retired_nodes(0);
            self.metadata_consensus(idx)
                .expect("a voter runs metadata consensus on shard 0")
                .set_storage_empty(true);
        }

        // Reconnect to the network and mark the replica live again.
        self.network
            .process_enable(ProcessId::Replica(replica_index));
        for outbox in &self.outboxes {
            outbox.set_replica_down(replica_index, false);
        }
        self.crashed.remove(&replica_index);
    }

    /// Take the message log out of every materialised partition, with the offsets
    /// recovered from it.
    ///
    /// Called while the outgoing shards are still alive, the last point the data can
    /// be read. `std::mem::take` leaves an empty log behind, which nothing observes:
    /// that shard is dropped moments later.
    ///
    /// Keyed off `partition_superblocks`, already the record of which groups this
    /// replica materialised and what the restart re-materialises from.
    fn retain_partition_logs(
        &self,
        replica_idx: usize,
        materialised: &HashMap<IggyNamespace, (u64, Rc<SimSuperblock>)>,
    ) -> HashMap<IggyNamespace, RetainedPartitionState> {
        let replica = &self.replicas[replica_idx];
        let mut retained = HashMap::with_capacity(materialised.len());
        for &namespace in materialised.keys() {
            let partitions = replica.partition_shard(namespace).plane.partitions();
            let Some(partition) = partitions.get_mut_by_ns(&namespace) else {
                continue;
            };
            retained.insert(namespace, partition.take_retained_state());
        }
        retained
    }

    /// Run the pumps of `replica` on only `run` of every `every` steps, as a
    /// node starved of CPU does while time runs on. The frames sent to it wait
    /// in its inboxes meanwhile.
    ///
    /// # Panics
    /// If `run` is zero or larger than `every`.
    pub fn throttle_replica(&mut self, replica: u8, run: u64, every: u64) {
        assert!(run > 0 && run <= every, "throttle {run} of {every}");
        let _: Option<PumpThrottle> = self.throttles.insert(replica, PumpThrottle { run, every });
    }

    /// End the throttle of `replica`.
    pub fn unthrottle_replica(&mut self, replica: u8) {
        let _: Option<PumpThrottle> = self.throttles.remove(&replica);
        self.executor.set_replica_paused(replica, false);
    }

    fn apply_throttles(&mut self) {
        self.steps += 1;
        for (&replica, throttle) in &self.throttles {
            self.executor
                .set_replica_paused(replica, self.steps % throttle.every >= throttle.run);
        }
    }

    /// Advance consensus timeouts on every live replica without a full step cycle:
    /// fire the pumps' virtual tick timers, run the executor to quiescence.
    ///
    /// # Panics
    /// If a pump livelocks (poll budget exhausted).
    pub fn tick(&mut self) {
        self.wake_partitions_if_every_one_is_due();
        self.executor.advance_time(CONSENSUS_TICK_INTERVAL);
        self.run_pumps();
        self.persist_retirements();
    }

    /// Poll messages through a replica's partition owner.
    ///
    /// The returned future owns its request and shard handle, so it can run on
    /// the simulator executor while the caller advances the simulation or
    /// releases paused work. The owner accepts the read and replies before
    /// awaiting replication of an automatic commit.
    ///
    /// # Errors
    /// Returns routing and owner rejections, `IggyError::ResourceNotFound` if
    /// the owner reports a missing partition, or `IggyError::ShardCommunicationError`
    /// if a submitted request times out or loses its reply.
    ///
    /// # Panics
    /// If `replica_idx` is out of bounds or the owner replies for a different read type.
    pub fn poll_messages(
        &self,
        replica_idx: usize,
        namespace: IggyNamespace,
        consumer: PollingConsumer,
        args: &PollingArgs,
    ) -> impl Future<Output = Result<PollFragments<4096>, IggyError>> + use<> {
        let owner = Rc::clone(self.replicas[replica_idx].partition_shard(namespace));
        let args = args.clone();
        async move {
            match owner
                .partition_read(
                    namespace,
                    shard::PartitionRead::Poll {
                        consumer,
                        args,
                        metadata: None,
                    },
                )
                .await
            {
                Some(shard::PartitionReadReply::Poll { fragments, .. }) => Ok(fragments),
                Some(shard::PartitionReadReply::Rejected(error)) => Err(error),
                Some(shard::PartitionReadReply::NotFound) => {
                    Err(IggyError::ResourceNotFound(format!(
                        "partition not found for namespace {namespace:?} on replica {replica_idx}"
                    )))
                }
                None => Err(IggyError::ShardCommunicationError),
                Some(reply) => panic!("unexpected reply to a poll request: {reply:?}"),
            }
        }
    }

    /// Partition offsets from a replica.
    #[must_use]
    pub fn offsets(
        &self,
        replica_idx: usize,
        namespace: IggyNamespace,
    ) -> Option<PartitionOffsets> {
        let shard = self.replicas[replica_idx].partition_shard(namespace);
        let partition = shard.plane.partitions().peek_by_ns(&namespace)?;
        Some(partition.offsets())
    }

    /// The incarnation of the partition a replica hosts for `namespace`, or `None`
    /// when it hosts none. A recreated topic keeps the namespace and changes this.
    #[must_use]
    pub(crate) fn partition_incarnation(
        &self,
        replica_idx: usize,
        namespace: IggyNamespace,
    ) -> Option<u64> {
        self.replicas[replica_idx]
            .partition_shard(namespace)
            .plane
            .partitions()
            .peek_by_ns(&namespace)
            .map(IggyPartition::created_revision)
    }

    /// The owner of consumer group `group_id` that a replica installed on its
    /// partition of `namespace`, or `None` when it installed none or hosts none.
    #[must_use]
    pub(crate) fn installed_group_owner(
        &self,
        replica_idx: usize,
        namespace: IggyNamespace,
        group_id: u64,
    ) -> Option<ConsumerGroupOwner> {
        self.replicas[replica_idx]
            .partition_shard(namespace)
            .plane
            .partitions()
            .peek_by_ns(&namespace)?
            .consumer_group_owner(group_id)
    }

    /// The consensus clock's realtime, in microseconds.
    #[must_use]
    pub(crate) fn realtime_micros(&self) -> u64 {
        SimClock::new(self.executor.timer()).realtime().as_micros()
    }

    /// Whether every live replica applied metadata `op` and hosts each of
    /// `namespaces` at the incarnation its own metadata names.
    #[must_use]
    pub(crate) fn incarnation_settled(&self, op: u64, namespaces: &[IggyNamespace]) -> bool {
        (0..self.replica_count)
            .filter(|replica_idx| !self.crashed.contains(replica_idx))
            .all(|replica_idx| {
                let idx = usize::from(replica_idx);
                let metadata = self.replicas[idx].shards[0].plane.metadata();
                let streams = metadata.mux_stm.streams();
                metadata.applied_frontier().get() >= op
                    && namespaces.iter().all(|&namespace| {
                        streams
                            .created_revision_for_namespace(namespace)
                            .is_some_and(|current| {
                                self.partition_incarnation(idx, namespace) == Some(current)
                            })
                    })
            })
    }

    /// A replica's journaled partition-plane prepare headers over `ops`, or `None`
    /// when it does not host the namespace.
    ///
    /// Repair headers, not resident ones. `evict_prefix` clears the resident vec as
    /// the committed prefix flushes to segments and moves those entries to the
    /// repair ring, so a resident-only read compares nothing at all once a run has
    /// flushed. The ring is capacity-bounded, which makes this the recently
    /// committed tail rather than the whole prefix -- and that tail is where a bad
    /// repair or a mis-decided view change lands.
    ///
    /// One pass per replica per namespace, not one per op: both lookups behind
    /// `repair_headers_in` are linear.
    #[must_use]
    pub(crate) fn partition_journaled_headers(
        &self,
        replica_idx: usize,
        namespace: IggyNamespace,
        ops: std::ops::RangeInclusive<u64>,
    ) -> Option<BTreeMap<u64, PrepareHeader>> {
        let shard = self.replicas[replica_idx].partition_shard(namespace);
        let partition = shard.plane.partitions().peek_by_ns(&namespace)?;
        Some(partition.log.journal().inner.repair_headers_in(ops))
    }

    /// The header of the prepare a replica journals at `op`, body included, or
    /// `None` when it journals no such prepare or does not host the namespace.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn partition_journaled_header(
        &self,
        replica_idx: usize,
        namespace: IggyNamespace,
        op: u64,
    ) -> Option<PrepareHeader> {
        self.partition_journaled_headers(replica_idx, namespace, op..=op)?
            .remove(&op)
    }

    /// Consensus view for a replica's partition-plane group, or `None` if that
    /// replica does not host the namespace.
    #[must_use]
    /// Highest view in which `replica_idx` sent a view-scoped message of
    /// `incarnation` of `namespace`, or `None` when it sent none.
    pub(crate) fn partition_sent_view(
        &self,
        replica_idx: u8,
        namespace: IggyNamespace,
        incarnation: u64,
    ) -> Option<u32> {
        self.partition_sent_views
            .get(&(replica_idx, namespace, incarnation))
            .copied()
    }

    pub(crate) fn consensus_view(
        &self,
        replica_idx: usize,
        namespace: IggyNamespace,
    ) -> Option<u64> {
        let shard = self.replicas[replica_idx].partition_shard(namespace);
        let partition = shard.plane.partitions().peek_by_ns(&namespace)?;
        Some(u64::from(partition.consensus().view()))
    }

    /// One replica's view of a partition group's consensus, or `None` when it does
    /// not host the namespace. Read by the quiesce oracle to decide whether a group
    /// has settled into one view, which its leader-relative checks depend on once
    /// partition primaries can be crashed.
    #[must_use]
    pub(crate) fn partition_consensus_state(
        &self,
        replica_idx: usize,
        namespace: IggyNamespace,
    ) -> Option<PartitionConsensusState> {
        let shard = self.replicas[replica_idx].partition_shard(namespace);
        let partition = shard.plane.partitions().peek_by_ns(&namespace)?;
        let consensus = partition.consensus();
        Some(PartitionConsensusState {
            status: consensus.status(),
            view: consensus.view(),
            is_primary: consensus.is_primary(),
            commit_min: consensus.commit_min(),
        })
    }

    /// A replica's metadata consensus handle, or `None` when it hosts no metadata
    /// plane. The one way to reach it; do not hand-walk the shard-0 / plane /
    /// metadata chain.
    #[must_use]
    pub(crate) fn metadata_consensus(
        &self,
        replica_idx: usize,
    ) -> Option<&consensus::VsrConsensus<crate::bus::SharedSimOutbox>> {
        self.replicas[replica_idx].shards[0]
            .plane
            .metadata()
            .consensus
            .as_ref()
    }

    /// Logs a replica refused for contradicting an op it applied, over its
    /// metadata consensus and every partition group it hosts. See
    /// `VsrConsensus::contradicts_applied_log`.
    ///
    /// Read through the tombstone: a refused partition `StartView` fences its
    /// partition for resync, and the fenced owner stays until its quarantine
    /// drains.
    #[must_use]
    pub(crate) fn applied_log_contradictions(&self, replica_idx: usize) -> u64 {
        let metadata = self
            .metadata_consensus(replica_idx)
            .map_or(0, consensus::VsrConsensus::applied_log_contradictions);
        let partitions: u64 = self.replicas[replica_idx]
            .shards
            .iter()
            .flat_map(|shard| shard.plane.partitions().peek_all())
            .map(|partition| partition.consensus().applied_log_contradictions())
            .sum();
        metadata + partitions
    }

    /// The metadata pipeline head the commit walk is holding on, if any. See
    /// [`CommitPrefixHole`].
    #[must_use]
    pub(crate) fn metadata_commit_prefix_hole(
        &self,
        replica_idx: usize,
    ) -> Option<CommitPrefixHole> {
        let consensus = self.metadata_consensus(replica_idx)?;
        CommitPrefixHole::read(
            consensus.pipeline_head_header(),
            consensus.commit_min(),
            consensus.commit_max(),
        )
    }

    /// Partition-plane twin of [`Self::metadata_commit_prefix_hole`].
    #[must_use]
    pub(crate) fn partition_commit_prefix_hole(
        &self,
        replica_idx: usize,
        namespace: IggyNamespace,
    ) -> Option<CommitPrefixHole> {
        let shard = self.replicas[replica_idx].partition_shard(namespace);
        let partition = shard.plane.partitions().peek_by_ns(&namespace)?;
        let consensus = partition.consensus();
        CommitPrefixHole::read(
            consensus.pipeline_head_header(),
            consensus.commit_min(),
            consensus.commit_max(),
        )
    }

    /// Index of the current primary for `namespace`, as seen by the first live
    /// replica hosting it, or `None` if no live replica hosts it.
    ///
    /// Reads one replica's view, so it assumes live replicas agree on the primary.
    /// That no longer holds by construction: `spare_primary` is off under
    /// `--crash-primary`, so a crash-triggered view change can run mid-run and this
    /// may name a stale or crashed primary. Callers needing a real answer run
    /// `workload::oracle::settle_to_stable_view` first.
    /// The replica the METADATA plane currently names primary, read from the
    /// first live replica that owns a metadata consensus.
    ///
    /// The twin of [`Self::primary_index`], which answers for a partition
    /// group. The two planes count views independently, so they agree only
    /// while their views are congruent mod the replica count, and a group
    /// materialised after a metadata election is the case where they part.
    ///
    /// Test-only. The workload oracle deliberately does NOT assert the two
    /// planes agree: that holds for a group at the view it was seeded in, and
    /// a later election on either plane parts them again with nothing to pull
    /// them back, so a live invariant would fire on correct runs.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn metadata_primary_index(&self) -> Option<u8> {
        (0..self.replica_count)
            .filter(|replica_idx| !self.crashed.contains(replica_idx))
            .find_map(|replica_idx| {
                let consensus = self.replicas[usize::from(replica_idx)].shards[0]
                    .plane
                    .metadata()
                    .consensus
                    .as_ref()?;
                Some(consensus.primary_index(consensus.view()))
            })
    }

    /// The metadata plane's view, as the first live replica owning a metadata
    /// consensus sees it.
    fn metadata_view(&self) -> Option<u32> {
        (0..self.replica_count)
            .filter(|replica_idx| !self.crashed.contains(replica_idx))
            .find_map(|replica_idx| {
                self.replicas[usize::from(replica_idx)].shards[0]
                    .plane
                    .metadata()
                    .consensus
                    .as_ref()
                    .map(consensus::VsrConsensus::view)
            })
    }

    /// The live replica whose metadata plane is a `Normal` primary: the holder of
    /// the committed metadata log, and where a client's leader redirect goes.
    #[must_use]
    pub fn metadata_leader(&self) -> Option<u8> {
        (0..self.replica_count)
            .filter(|replica_idx| !self.crashed.contains(replica_idx))
            .find(|&replica_idx| {
                self.replicas[usize::from(replica_idx)].shards[0]
                    .plane
                    .metadata()
                    .consensus
                    .as_ref()
                    .is_some_and(|consensus| {
                        consensus.is_primary() && consensus.status() == Status::Normal
                    })
            })
    }

    #[must_use]
    pub(crate) fn primary_index(&self, namespace: IggyNamespace) -> Option<u8> {
        (0..self.replica_count)
            .filter(|replica_idx| !self.crashed.contains(replica_idx))
            .find_map(|replica_idx| {
                let partition = self.replicas[usize::from(replica_idx)]
                    .partition_shard(namespace)
                    .plane
                    .partitions()
                    .peek_by_ns(&namespace)?;
                let consensus = partition.consensus();
                Some(consensus.primary_index(consensus.view()))
            })
    }
}

/// Materialises `namespace` on its hash-owning shard of one replica and stamps
/// the routing row on every shard of that replica.
///
/// Shared by [`SimCluster::init_partition`] and the restart path: a rebooted server
/// re-opens every partition directory it owns, so the sim must re-materialise too,
/// else the superblock a restart carries forward is never read back and the
/// recovered-view branch is dead code.
///
/// Returns whether it materialised the group, which it declines while the
/// replica's metadata names no incarnation for it, or one older than its store.
/// The disk of simulated node `replica`, kept across restarts as a disk is.
fn disk_incarnation(replica: u8) -> StorageIncarnation {
    StorageIncarnation::from(u128::from(replica) + 1)
}

/// The server reconciler's pace for one cluster transition report.
const TRANSITION_REPORT_INTERVAL_MICROS: u64 = 500_000;

/// The report key of a static disk binding, which no operation uses.
const STATIC_DISK_REPORT: u64 = 0;

/// How long the server reconciler keeps a copy its move left behind.
const STRANDED_COPY_GRACE_MICROS: u64 = 30_000_000;

/// Whether a report for operation `operation_id` may go out at `now`,
/// recording it when it may.
fn transition_report_due(replica: &SimReplica, operation_id: u64, now: u64) -> bool {
    let mut reports = replica.transition_reports.borrow_mut();
    let due = reports
        .get(&operation_id)
        .is_none_or(|sent| now.saturating_sub(*sent) >= TRANSITION_REPORT_INTERVAL_MICROS);
    if due {
        reports.insert(operation_id, now);
    }
    due
}

/// Binds the disk of static node `node` in metadata, as the server
/// reconciler does, so a move can name it.
fn report_static_disk(replica: &SimReplica, node: u8, nodes: u8, now: u64) {
    let shard = &replica.shards[0];
    if node >= nodes
        || nodes < 2
        || shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .static_binding(node)
            .is_some()
        || !transition_report_due(replica, STATIC_DISK_REPORT, now)
    {
        return;
    }
    shard.forward_metadata_submit(shard::MetadataSubmit::ReportClusterTransition(
        ReportClusterTransitionRequest::BindStaticDisk {
            slot: node,
            incarnation: replica.storage_incarnation.into(),
        },
    ));
}

/// Drops the copy of every partition whose move confirmed without this
/// node once every target member witnessed it, and reports the release
/// until metadata records it.
fn release_moved_copies(replica: &SimReplica, node: u8, moves: &[MoveRecord], now: u64) {
    for record in moves {
        let server::SourceCopyDuty::Release(record) = server::copy_duty(record.clone(), node)
        else {
            continue;
        };
        drop_partition_copy(replica, IggyNamespace::from_raw(record.namespace));
        if transition_report_due(replica, record.operation_id, now) {
            replica.shards[0].forward_metadata_submit(
                shard::MetadataSubmit::ReportClusterTransition(
                    record.release_report(node, disk_incarnation(node).into()),
                ),
            );
        }
    }
}

/// Rebuilds a copy its move left behind, after the server's grace, so it
/// comes back as a copy of the target.
fn rebuild_stranded_copies(replica: &SimReplica, static_nodes: u8, now: u64) {
    let streams = replica.shards[0].plane.metadata().mux_stm.streams();
    let mut left_behind = BTreeSet::new();
    for shard in &replica.shards {
        let partitions = shard.plane.partitions();
        left_behind.extend(partitions.namespaces().copied().filter(|namespace| {
            partitions.peek_by_ns(namespace).is_some_and(|partition| {
                let consensus = partition.consensus();
                let committed_voter_epoch = streams
                    .with_committed_partition(*namespace, |committed| {
                        committed
                            .replica_set(static_nodes)
                            .member(consensus.node_id())
                            .map(|_| committed.configuration_epoch)
                    })
                    .flatten();
                server::left_behind_copy(
                    streams.partition_move(*namespace).as_ref(),
                    consensus.is_learner(),
                    consensus.configuration_epoch(),
                    committed_voter_epoch,
                )
            })
        }));
    }
    let mut stranded = replica.stranded_copies.borrow_mut();
    stranded.retain(|namespace, _| left_behind.contains(namespace));
    for namespace in left_behind {
        let since = *stranded.entry(namespace).or_insert(now);
        if now.saturating_sub(since) < STRANDED_COPY_GRACE_MICROS {
            continue;
        }
        stranded.remove(&namespace);
        drop_partition_copy(replica, namespace);
        replica.deferred_partitions.borrow_mut().insert(namespace);
    }
}

/// Removes this node's copy of `namespace` with its stores, as the server
/// deletes the partition directory.
fn drop_partition_copy(replica: &SimReplica, namespace: IggyNamespace) {
    replica
        .partition_shard(namespace)
        .plane
        .partitions()
        .remove(&namespace);
    if let Some((incarnation, _)) = replica
        .partition_superblocks
        .borrow_mut()
        .remove(&namespace)
    {
        partition_wal::remove(&replica.partition_storage, namespace, incarnation);
    }
    replica.partition_logs.borrow_mut().remove(&namespace);
    replica
        .unsynced_partition_logs
        .borrow_mut()
        .remove(&namespace);
    replica.pending_history.borrow_mut().remove(&namespace);
}

fn materialise_partition(
    replica: &SimReplica,
    namespace: IggyNamespace,
    consumer_offsets_max: usize,
) -> bool {
    let owner = replica.shards[0].partition_shards().shard_for(&namespace);
    let Some(PartitionBoot {
        epoch,
        first_initialization,
        lost_record,
        superblock,
        recovered_state,
        materialisation,
        group,
    }) = prepare_partition(replica, namespace, consumer_offsets_max)
    else {
        return false;
    };
    // Hand back the log this group left behind, if it was materialised here before.
    // Removed rather than cloned: the rebuilt partition becomes its sole owner, and
    // a second materialisation with no restart between would otherwise resurrect a
    // log the live partition has moved past.
    let mut retained = replica.partition_logs.borrow_mut().remove(&namespace);
    let peer_log = peer_log_of(replica, namespace, retained.as_mut());
    let unsynced_lost = replica
        .unsynced_partition_logs
        .borrow_mut()
        .remove(&namespace);
    let owner_shard = &replica.shards[usize::from(owner)];
    let prior_life = copy_has_prior_life(
        first_initialization,
        recovered_state.is_some(),
        retained.is_some(),
    );
    // The live group holds this incarnation's WAL lease; a second open is refused.
    if !owner_shard.plane.partitions().contains(&namespace) {
        let persistence = partition_wal::reopen(
            &replica.partition_storage,
            namespace,
            epoch,
            retained.as_mut(),
        );
        if let Some(retained) = retained.as_mut() {
            if owner_shard
                .topic_runtime_options(namespace)
                .topic
                .durability
                .is_persisted()
            {
                partition_wal::check_persisted(
                    retained,
                    &persistence,
                    &replica.persisted_wal_shortfalls,
                );
            } else if unsynced_lost {
                partition_wal::lose_unsynced(
                    retained,
                    &persistence,
                    owner_shard.plane.partitions().config().segment_size,
                    &replica.partial_wal_resets,
                );
            }
        }
        let materialisation = if let Some((placement, resolved)) = group {
            let group = placement.recover_group(resolved, &persistence);
            materialisation.with_group(group.configuration, group.view_floor, group.learners)
        } else {
            materialisation
        };
        owner_shard.init_partition(
            namespace,
            Some(superblock),
            recovered_state.as_ref(),
            retained,
            persistence,
            materialisation,
        );
        finish_build(replica, owner_shard, namespace, peer_log);
        if lost_record {
            replica
                .pending_history
                .borrow_mut()
                .insert(namespace, epoch);
        }
        if replica.pending_history.borrow().get(&namespace) == Some(&epoch)
            && let Some(partition) = owner_shard.plane.partitions().get_by_ns(&namespace)
        {
            partition
                .consensus()
                .set_copy_history(consensus::CopyHistory::Unbuilt);
        }
        fence_reopened_partition(replica, owner_shard, namespace, prior_life);
    }
    for shard in &replica.shards {
        shard.shards_table().insert(
            namespace,
            PartitionLocation::new(ShardId::new(owner), epoch),
        );
    }
    true
}

struct PartitionBoot {
    epoch: u64,
    first_initialization: bool,
    lost_record: bool,
    superblock: Rc<SimSuperblock>,
    recovered_state: Option<VsrState>,
    materialisation: PartitionMaterialisation,
    group: Option<(server::GroupPlacement, server::ResolvedGroup)>,
}

fn prepare_partition(
    replica: &SimReplica,
    namespace: IggyNamespace,
    consumer_offsets_max: usize,
) -> Option<PartitionBoot> {
    let streams = replica.shards[0].plane.metadata().mux_stm.streams();
    let committed = streams.with_committed_partition(namespace, Clone::clone)?;
    let epoch = committed.created_revision;
    let created_op = committed.created_op;
    let members = committed.members;
    let metadata_consensus = replica.shards[0]
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("shard 0 runs metadata consensus");
    let node = metadata_consensus.node_id();
    let transition = streams.partition_move(namespace);
    // Production builds a partition only on the nodes that store it, and on
    // the nodes an open move stages it on.
    let incoming = transition
        .as_ref()
        .is_some_and(|record| server::incoming_copy(record, node));
    if !incoming && members.is_some_and(|members| members.member(node).is_none()) {
        return None;
    }
    let moved = committed.configuration_epoch != 0 || transition.is_some();
    let Ok(placement) = server::GroupPlacement::committed(
        &committed,
        transition.as_ref(),
        metadata_consensus.replica_count(),
    ) else {
        return None;
    };
    let (superblock, first_initialization, lost_record) =
        partition_superblock(replica, namespace, epoch, created_op, metadata_consensus)?;
    let recovered_state = superblock
        .read_latest_sync()
        .and_then(|bytes| VsrState::try_from(bytes.as_slice()).ok());
    // A group past epoch 0 or of a move runs what the server resolves for it.
    let resolved = if moved {
        match placement.resolve(
            namespace,
            epoch,
            node,
            disk_incarnation(node),
            recovered_state
                .as_ref()
                .and_then(|state| state.configuration.as_deref()),
        ) {
            Ok(resolved) => Some(resolved),
            Err(mismatch) => {
                tracing::warn!(
                    namespace_raw = namespace.inner(),
                    ?mismatch,
                    "The record of partition {} does not match its committed configuration.",
                    namespace.inner()
                );
                if first_initialization {
                    replica
                        .partition_superblocks
                        .borrow_mut()
                        .remove(&namespace);
                }
                return None;
            }
        }
    } else {
        None
    };
    let materialisation =
        PartitionMaterialisation::new(epoch, committed.created_view, first_initialization)
            .with_consumer_offsets_max(consumer_offsets_max)
            .with_members(members)
            .with_created_op(created_op);
    Some(PartitionBoot {
        epoch,
        first_initialization,
        lost_record,
        superblock,
        recovered_state,
        materialisation,
        group: resolved.map(|group| (placement, group)),
    })
}

fn partition_superblock(
    replica: &SimReplica,
    namespace: IggyNamespace,
    epoch: u64,
    created_op: u64,
    metadata_consensus: &consensus::VsrConsensus<bus::SharedSimOutbox>,
) -> Option<(Rc<SimSuperblock>, bool, bool)> {
    let mut stores = replica.partition_superblocks.borrow_mut();
    let record = stores.get(&namespace).map(|(incarnation, _)| *incarnation);
    if record != Some(epoch) && metadata_consensus.is_storage_recovering() {
        return None;
    }
    let lost_record = record != Some(epoch)
        && metadata_consensus
            .storage_recovery_head()
            .is_some_and(|head| created_op <= head);
    if let Some(stored) = record {
        match stored.cmp(&epoch) {
            Ordering::Greater => return None,
            Ordering::Less => {
                stores.remove(&namespace);
                replica.partition_logs.borrow_mut().remove(&namespace);
                partition_wal::remove(&replica.partition_storage, namespace, stored);
            }
            Ordering::Equal => {}
        }
    }
    // Store creation and shard initialization run synchronously, with no
    // simulated crash between them. Keep this record even if history is lost.
    let first_initialization = !stores.contains_key(&namespace);
    let superblock = Rc::clone(
        &stores
            .entry(namespace)
            .or_insert_with(|| (epoch, Rc::default()))
            .1,
    );
    Some((
        superblock,
        first_initialization && !lost_record,
        lost_record,
    ))
}

/// As a server boot does, give each build its own incarnation, and fence a
/// reopened, missing or recovering partition of a wider group.
fn fence_reopened_partition(
    replica: &SimReplica,
    owner_shard: &Replica,
    namespace: IggyNamespace,
    prior_life: bool,
) {
    let partitions = owner_shard.plane.partitions();
    let Some(partition) = partitions.get_by_ns(&namespace) else {
        return;
    };
    let consensus = partition.consensus();
    // Counted per life, and lives per restart, so no two builds share one.
    let builds = replica.partition_fences.get() + 1;
    replica.partition_fences.set(builds);
    consensus.set_incarnation(replica.metadata_incarnation + (u128::from(builds) << 96));
    partition.fence_restarted_copy(prior_life);
}

/// Where the partition of `namespace` reads its peer's log, when it belongs
/// to a shadow topic. Its `retained` state then keeps no segment, as boot
/// finds none: the committed manifest of its state machines puts them back
/// once it follows its peer's log again. Its journal stays, as its WAL does.
fn peer_log_of(
    replica: &SimReplica,
    namespace: IggyNamespace,
    retained: Option<&mut RetainedPartitionState>,
) -> Option<(String, iggy_object_store::ObjectPrefix)> {
    let shard = &replica.shards[0];
    let peer_log = shard.plane.metadata().mux_stm.streams().read(|inner| {
        let stream = inner.items.get(namespace.stream_id())?;
        let topic = stream.topics.get(namespace.topic_id())?;
        server::peer_log_of(stream, topic, namespace)
    })?;
    if let Some(retained) = retained {
        while retained.log.retire_back().is_some() {}
        retained.log.add_persisted_segment(
            partitions::Segment::new(0, shard.plane.partitions().config().segment_size),
            server_common::SegmentStorage::default(),
            None,
            None,
        );
    }
    Some(peer_log)
}

/// What a partition of `namespace` takes before the pump hands it its first
/// frame: whether it places its batches or a link feeds it, which its log
/// holds one kind of for good, and the log of its peer when it belongs to a shadow topic, which
/// the production reconciler has it follow once it built it.
fn finish_build(
    replica: &SimReplica,
    shard: &Replica,
    namespace: IggyNamespace,
    peer_log: Option<(String, iggy_object_store::ObjectPrefix)>,
) {
    let Some(partition) = shard.plane.partitions().get_mut_by_ns(&namespace) else {
        return;
    };
    if replica.placing_namespaces.borrow().contains(&namespace) {
        partition.set_places_batches(true);
    }
    if replica.linked_namespaces.borrow().contains(&namespace) {
        partition.set_linked(true);
    }
    let Some((origin, prefix)) = peer_log else {
        return;
    };
    partition
        .follow_peer_log(origin, prefix)
        .expect("a shadow partition built from its committed state follows its peer's log");
}

/// Every committed partition of a geo topic, this cluster's own or a peer's
/// shadow.
fn geo_partitions(inner: &metadata::stm::stream::StreamsInner) -> Vec<IggyNamespace> {
    let mut namespaces = Vec::new();
    for (stream_id, stream) in &inner.items {
        for (topic_id, topic) in &stream.topics {
            if topic.is_geo() || topic.shadow.is_some() {
                namespaces.extend(
                    topic
                        .partitions
                        .iter()
                        .map(|partition| IggyNamespace::new(stream_id, topic_id, partition.id)),
                );
            }
        }
    }
    namespaces
}

/// The partition group, incarnation and view of a message the persist gate
/// holds until the replica's view is durable, or `None` for any other message.
/// `PrepareOk` names no incarnation, so it is left out. A `StartViewChange` is
/// left out too, because a replica votes for a view before it enters it.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "only `Prepare`, `Commit`, `DoViewChange` and `StartView` carry a view that the gate \
              holds, and every other of the 37 commands of `Command` passes"
)]
fn view_scoped_partition_frame(
    message: &Message<GenericHeader>,
) -> Option<(IggyNamespace, u64, u32)> {
    let (group, incarnation) = match message.header().command {
        Command::Prepare => {
            let header = message.try_as_typed::<PrepareHeader>().ok()?.header();
            (header.group, header.partition_incarnation)
        }
        Command::Commit => {
            let entry = single_commit_entry(message)?;
            return (entry.group != METADATA_GROUP).then(|| {
                (
                    IggyNamespace::from_raw(entry.group),
                    entry.partition_incarnation,
                    entry.view,
                )
            });
        }
        Command::DoViewChange => {
            let header = message.try_as_typed::<DoViewChangeHeader>().ok()?.header();
            // An empty vote leaves its sender in its own view by design: it
            // holds no log and the sender acks nothing until a transfer.
            if is_empty_vote(
                header.untrusted_log(),
                header.log_scanned(),
                header.log_view,
                header.op,
                header.commit,
                header.size as usize == size_of::<DoViewChangeHeader>(),
            ) {
                return None;
            }
            (header.group, header.partition_incarnation)
        }
        Command::StartView => {
            let header = message.try_as_typed::<StartViewHeader>().ok()?.header();
            (header.group, header.partition_incarnation)
        }
        _ => return None,
    };
    (group != METADATA_GROUP).then(|| {
        (
            IggyNamespace::from_raw(group),
            incarnation,
            message.header().view,
        )
    })
}

/// The entry of a `Commit` frame. The simulated bus sends one entry per
/// frame, so the first entry is the only one.
pub(crate) fn single_commit_entry(message: &Message<GenericHeader>) -> Option<CommitEntry> {
    let batch = message.try_as_typed::<CommitHeader>().ok()?;
    commit_batch::verified_entries(batch, batch.header().checksum_body)?
        .first()
        .copied()
}

/// How long the reconciler lets a revocation wait for its drain, in microseconds.
pub(crate) fn rebalancing_timeout_micros() -> u64 {
    configs::server::ServerConfig::default()
        .consumer_group
        .rebalancing_timeout
        .as_micros()
}

/// The watermark is server-owned: production stamps it on the node that
/// dispatches a partition write, so the raw path stamps it on delivery.
fn stamp_metadata_watermark(
    shard: &Replica,
    message: Message<GenericHeader>,
) -> Message<GenericHeader> {
    if let Ok(request) = message.try_as_typed::<RoutedRequestHeader>()
        && request.header().operation.is_partition()
    {
        let mut header = *request.header();
        header.metadata_watermark = shard.plane.metadata().applied_frontier().get();
        return message
            .transmute_header(|_, stamped: &mut RoutedRequestHeader| *stamped = header)
            .into_generic();
    }
    message
}

#[cfg(test)]
mod deferred_commit_tests;

#[cfg(test)]
mod idempotent_producer_tests;

#[cfg(test)]
mod slow_replica_tests;

#[cfg(test)]
mod slow_node_handoff_tests;

#[cfg(test)]
mod stale_prepare_commit_tests;

#[cfg(test)]
mod placed_batches_tests;

#[cfg(test)]
mod linked_append_tests;

#[cfg(test)]
mod geo_tests;

#[cfg(test)]
mod replication_flow_tests;

#[cfg(test)]
mod readiness_mirror_tests;

#[cfg(test)]
mod primary_loss_tests;

#[cfg(test)]
mod membership_growth_tests;

#[cfg(test)]
mod partition_move_tests;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod view_change_data_loss_tests;

#[cfg(test)]
mod unservable_op_view_change_tests;

/// Whether a setup-handshake reply is a result-framed transport rejection rather
/// than an answer. `build_result_rejection_reply` carries the reason in the result
/// section under the request's own operation with `status` left at 0, so nothing in
/// the header distinguishes it from a commit and the code is the only signal.
pub(crate) fn setup_reply_is_transient(reply: &Message<ReplyHeader>) -> bool {
    let header = reply.header();
    if workload::TransientRejection::from_code(header.status).is_some() {
        return true;
    }
    let Some(body) = reply
        .as_slice()
        .get(size_of::<ReplyHeader>()..header.size as usize)
    else {
        return false;
    };
    iggy_binary_protocol::result_code(body)
        .and_then(workload::TransientRejection::from_code)
        .is_some()
}

#[cfg(test)]
mod repair_frontier_tests;

#[cfg(test)]
mod partition_repair_driver_tests;

#[cfg(test)]
mod metadata_repair_driver_tests;

#[cfg(test)]
mod metadata_read_frontier_tests;

#[cfg(test)]
mod review_4092_dst_tests;

#[cfg(test)]
mod probe_answer_divergence_tests;

#[cfg(test)]
mod applied_divergence_resync_tests;

#[cfg(test)]
mod metadata_walk_stuck_detector_tests;

#[cfg(test)]
mod empty_view_log_tests;

#[cfg(test)]
mod primary_transfer_crash_tests;

#[cfg(test)]
mod unsynced_power_loss_tests;

#[cfg(test)]
mod heartbeat_schedule_sim_tests;

#[cfg(test)]
mod upgrade_schedule;

#[cfg(test)]
mod power_cut_tests;

#[cfg(test)]
mod selector_volume_tests;
