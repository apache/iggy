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

//! The shard runtime of the Iggy server. Each core runs one [`IggyShard`]:
//! a message pump that owns the partitions of the shard, and on shard 0 the
//! metadata plane. It routes frames between the shards and serves partition
//! I/O, polls, state transfers, tiered storage and metrics.

#![expect(
    clippy::future_not_send,
    reason = "every shard and its partitions live on one compio shard thread, and their \
              futures hold `Rc`, `Cell` and `RefCell` state that never crosses threads"
)]

pub mod builder;
pub mod commit_batch;
pub mod config;
pub mod coordinator;
pub mod host;
pub mod metrics;
mod partition_io;
pub use partition_io::{DEFAULT_PARTITION_IO_CAPACITY, PartitionIoLimits, PartitionIoLimitsError};
use partitions::state_transfer::TransferPeer;
mod fresh_writes;
pub use fresh_writes::{
    FRESH_CONFIRM_AFTER, FRESH_OBJECT_BYTES, FRESH_PARTITION_PENDING_BYTES_MAX,
    FRESH_PENDING_BYTES_MAX, FRESH_UPLOAD_INTERVAL, FRESH_UPLOADS, FinishedFreshUpload,
};
mod fresh_sweeps;
pub mod geo_commits;
pub mod geo_link_positions;
pub mod geo_positions;

mod handover;

mod metadata_cut_repair;
pub use fresh_sweeps::{
    FRESH_SWEEP_INTERVAL, FinishedFreshDelete, FinishedFreshListing, FreshObjectsReport,
    FreshSweeps,
};
pub mod long_term_merges;
mod long_term_retention;
mod long_term_rewrites;
mod manifest_publishes;
mod object_deletes;
pub mod overload;
mod peer_copies;
pub use peer_copies::{
    ComposeFallback, CopyFallback, ExecutorPeerCopyStore, FinishedPeerCopy, PEER_COPY_SLOTS,
    PeerCopyStore, PeerCopyTarget, REMOVAL_CHECK_BOUND, REMOVAL_CHECK_INTERVAL,
    REMOVAL_MARKER_BODY, SERVER_SIDE_COPY_RETRY, ServerSideCopy, StoredPeerCopy, removal_fence,
};
pub mod link_holds;
pub mod link_pulls;
pub mod peer_links;
mod peer_manifest_follows;
pub mod peers;

/// Requests sent between the shards during a migration.
pub mod migration_frame;
/// Migration import steps that the shard owning a partition runs.
pub mod migration_import;
mod migration_seal;
mod placement_coordinator;
mod poll;
mod primary_rebalance;
mod release_activation;
mod retirement;
pub mod rewrite_pacing;
mod router;
mod segment_uploads;
mod segment_verifies;
mod sender_binding;
mod served_reads;
pub mod shards_table;
mod store_handoff;
mod store_view_reads;
#[cfg(test)]
mod test_support;
pub mod tier_service;
mod topic_object_checks;
mod upload_pacing;

use bytes::Bytes;
pub use config::CoordinatorConfig;
use consensus::{
    Consensus, ConsensusClock, DVC_HEADERS_MAX, DvcSuffix, MergedLog, MuxPlane, Pipeline,
    Sequencer, VsrAction, VsrConsensus, dvc_blank,
};
#[cfg(feature = "simulator")]
use consensus::{LocalPipeline, ReplicaSet};
use futures::FutureExt;
pub use host::{NoopHost, ShardHost};
use iggy_binary_protocol::primitives::partition_status::PartitionStatusEntry;
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
pub use peer_manifest_follows::{FinishedPeerManifestRead, ListedPeerManifest};
pub use poll::deferred::{
    ANY_MESSAGE, CommitGate, DeferredPollContext, DeferredPollRequest, KNOWN_BYTES_SLACK,
    OversizedTurn, PollQuotaIdentity, ReadinessTarget, ReadinessWait, ReadinessWatch, ReadyTarget,
    ServedState, WatchedState,
};
pub use poll::{ConsumerAttachment, PollCompleted, authorize_partition_operation};
/// How often the replication gauges and partition reports refresh.
pub use primary_rebalance::PROBE_INTERVAL as PARTITION_REPORT_INTERVAL;
pub use primary_rebalance::{
    ClusterDiscovery, MOVE_HOLD_INTERVAL, MOVE_WATCH_INTERVAL, PROBE_TIMEOUT, PeerObservation,
    PeerReachability, SHED_PASS_INTERVAL, SUSTAINED_UNREACHABLE_ROUNDS,
};
pub use retirement::{RetirementChanges, node_bit, nodes_in};
pub use router::CONSENSUS_TICK_INTERVAL;
pub use sender_binding::FrameOrigin;

#[cfg(test)]
use iggy_binary_protocol::Command;
use iggy_binary_protocol::responses::system::GetMetadataChangesResponse;
use iggy_binary_protocol::{
    CHECKSUM_UNSEALED, ConsumerSession, ConsumerSessionHeartbeatHeader, DoViewChangeHeader,
    ForwardCompletionHeader, ForwardLogoutResultHeader, ForwardRegisterResultHeader, GenericHeader,
    PrepareHeader, RequestPreparesHeader, RequestStateTransferHeader, RoutedRequestHeader,
    SegmentDeleteHeader, StateChunkHeader,
};
use iggy_common::variadic;
use iggy_common::{EncryptorKind, IggyError, IggyExpiry, IggyTimestamp, MetadataChangesQuery};
use journal::superblock::{PingPongSuperblock, SuperblockStore};
use journal::{Journal, JournalHandle};
use message_bus::client_listener::RequestHandler;
use message_bus::fd_transfer::DupedFd;
use message_bus::installer::conn_info::{ClientConnMeta, ClientTransportKind};
use message_bus::replica::listener::MessageHandler;
use message_bus::{BusMessage, ConnectionPermit, MessageBus, ReplicaLinkId, SharedTlsServerConfig};
use metadata::impls::metadata::{PartitionPlacementView, StreamsFrontend, metadata_wal_head};
use metadata::stm::StateMachine;
use metadata::{BoundSession, IggyMetadata, MetadataSubmitError};
use partitions::{IggyPartition, IggyPartitions, PollFragments, PollingArgs, PollingConsumer};
use server_common::disk_io::BytePermit;
use server_common::sharding::{IggyNamespace, ShardId};
use server_common::{MESSAGE_ALIGN, Message, MessageBag, iobuf::Frozen};
use shards_table::{PartitionShards, ShardsTable};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::future::Future;
use std::ops::RangeInclusive;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

mod commits;
mod construction;
mod frame_dispatch;
mod metadata_repair;
mod metadata_ticks;
mod metadata_transfer;
mod parked_frames;
mod partition_reads;
mod partition_release_activation;
pub use partition_release_activation::{
    enforce_published_partition_release, published_partition_release_floor,
};
mod partition_targets;
mod partition_transfer_install;
mod partition_transfer_serve;
mod prepare_repair;
mod reconcile;
mod send_routes;
mod ticks;
mod view_changes;
mod view_fences;
mod vsr_dispatch;
mod warn_pace;

use view_fences::{
    anchor_view_fence_from_start_view, anchor_view_fence_from_view_log, fence_view_window_below,
    header_is_view_entry, view_header_at,
};
use vsr_dispatch::{
    dispatch_partition_journal_actions, dispatch_partition_wire_actions,
    dispatch_partition_wire_actions_batched, dispatch_vsr_actions, read_settings_of,
    send_replayed_prepare,
};
use warn_pace::WarnPace;

/// The consensus planes of a shard, metadata and partitions, behind one mux
/// that hands each frame to the plane of its group.
pub type ShardPlane<B, J, S, M, SB = PingPongSuperblock> =
    MuxPlane<variadic!(IggyMetadata<VsrConsensus<B>, J, S, M, SB>, IggyPartitions<B, SB>)>;

/// The id and the name that a shard is built with.
pub struct ShardIdentity {
    /// The index of the shard on its node. Senders and inboxes are indexed by it.
    pub id: u16,
    /// A name for the shard, chosen by the caller.
    pub name: String,
}

impl ShardIdentity {
    /// The identity of the shard with index `id` on its node.
    #[must_use]
    pub const fn new(id: u16, name: String) -> Self {
        Self { id, name }
    }
}

/// What every partition consensus group of a shard shares: the cluster, this
/// replica, the bus and the clock.
pub struct PartitionConsensusConfig<B>
where
    B: MessageBus,
{
    /// The cluster id that every frame of the groups carries.
    pub cluster_id: u128,
    /// Cluster-wide VSR replica id; independent of `IggyShard::id`.
    pub self_replica_id: u8,
    /// Replicas in the cluster. A group without a member set of its own has all
    /// of them as members.
    pub replica_count: u8,
    /// The bus that every group sends on.
    pub bus: B,
    /// Time source handed to every partition consensus group built from
    /// this config (`init_partition`, simulator-only). Production groups
    /// are built by `partition_helpers::build_partition_fresh` on the
    /// system-clock default instead.
    pub clock: ConsensusClock,
}

/// Committed metadata the simulator carries into one partition
/// materialisation. Named because both values are `u64`-compatible revision or
/// view stamps and swapping positional arguments would compile.
#[cfg(feature = "simulator")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionMaterialisation {
    epoch: u64,
    created_view: u32,
    first_initialization: bool,
    consumer_offsets_max: usize,
    /// `None` when every node stores the partition.
    members: Option<ReplicaSet>,
    /// The metadata op that created the incarnation, see
    /// `IggyPartition::start_at_create_op`.
    created_op: u64,
    /// The configuration past epoch 0 or of an open move that this copy runs,
    /// with its first view and the learners when this copy stages it.
    group: Option<(
        consensus::GroupConfiguration,
        Option<u32>,
        Option<consensus::LearnerSet>,
    )>,
}

#[cfg(feature = "simulator")]
impl PartitionMaterialisation {
    /// The materialisation of the incarnation created at `epoch` in
    /// `created_view`. `first_initialization` says that this replica builds it
    /// for the first time.
    #[must_use]
    pub const fn new(epoch: u64, created_view: u32, first_initialization: bool) -> Self {
        Self {
            epoch,
            created_view,
            first_initialization,
            consumer_offsets_max: partitions::DEFAULT_CONSUMER_OFFSETS_MAX,
            members: None,
            created_op: 0,
            group: None,
        }
    }

    /// Caps the consumer offset keys of the partition at `consumer_offsets_max`.
    #[must_use]
    pub const fn with_consumer_offsets_max(mut self, consumer_offsets_max: usize) -> Self {
        self.consumer_offsets_max = consumer_offsets_max;
        self
    }

    /// Runs the group with `members`. `None` keeps every node.
    #[must_use]
    pub const fn with_members(mut self, members: Option<ReplicaSet>) -> Self {
        self.members = members;
        self
    }

    /// Sets the metadata op that created the incarnation, see
    /// `IggyPartition::start_at_create_op`.
    #[must_use]
    pub const fn with_created_op(mut self, created_op: u64) -> Self {
        self.created_op = created_op;
        self
    }

    /// Runs `configuration` from `view_floor`, as a learner of it when
    /// `learners` is given, the way the server builds a resolved group.
    #[must_use]
    pub fn with_group(
        mut self,
        configuration: consensus::GroupConfiguration,
        view_floor: Option<u32>,
        learners: Option<consensus::LearnerSet>,
    ) -> Self {
        self.group = Some((configuration, view_floor, learners));
        self
    }

    fn consensus<B: MessageBus + Clone>(
        self,
        config: &PartitionConsensusConfig<B>,
        namespace: IggyNamespace,
    ) -> Result<(VsrConsensus<B>, u32, bool), consensus::ConfigurationInstallError> {
        let bus = config.bus.clone();
        let clock = config.clock.clone();
        let group = namespace.inner();
        let pipeline = LocalPipeline::new();
        if let Some((configuration, view_floor, learners)) = self.group {
            let stages = learners.is_some();
            let constructor = if stages {
                VsrConsensus::learner
            } else {
                VsrConsensus::voter
            };
            let vsr = constructor(
                config.cluster_id,
                config.self_replica_id,
                configuration,
                learners.unwrap_or_default(),
                group,
                bus,
                pipeline,
                clock,
            )?;
            let joins_history = self.first_initialization
                && (configuration.epoch() != consensus::ConfigurationEpoch::STATIC || stages);
            Ok((vsr, view_floor.unwrap_or(self.created_view), joins_history))
        } else {
            let members = self
                .members
                .unwrap_or_else(|| ReplicaSet::all(config.replica_count));
            Ok((
                VsrConsensus::with_members(
                    config.cluster_id,
                    config.self_replica_id,
                    members,
                    group,
                    bus,
                    pipeline,
                    clock,
                ),
                self.created_view,
                false,
            ))
        }
    }
}

/// Replica id + count bundle.
///
/// Adjacent `u8` params (`self_replica_id`, `replica_count`) were a
/// silent-swap hazard at the call site; the named struct gives the type
/// system a chance to catch a misorder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicaTopology {
    /// The cluster-wide VSR replica id of this node.
    pub self_replica_id: u8,
    /// Replicas in the cluster.
    pub replica_count: u8,
}

impl ReplicaTopology {
    /// Replica `self_replica_id` of a cluster of `replica_count`.
    #[must_use]
    pub const fn new(self_replica_id: u8, replica_count: u8) -> Self {
        Self {
            self_replica_id,
            replica_count,
        }
    }
}

impl<B> PartitionConsensusConfig<B>
where
    B: MessageBus,
{
    /// [`Self::with_clock`] on the system clock.
    #[must_use]
    pub fn new(cluster_id: u128, topology: ReplicaTopology, bus: B) -> Self {
        Self::with_clock(cluster_id, topology, bus, ConsensusClock::system())
    }

    /// [`Self::new`] with an explicit time source for the partition
    /// consensus groups; the simulator passes its virtual clock here.
    #[must_use]
    pub const fn with_clock(
        cluster_id: u128,
        topology: ReplicaTopology,
        bus: B,
        clock: ConsensusClock,
    ) -> Self {
        Self {
            cluster_id,
            self_replica_id: topology.self_replica_id,
            replica_count: topology.replica_count,
            bus,
            clock,
        }
    }
}

/// Bounded mpsc channel sender (blocking send).
pub type Sender<T> = crossfire::MTx<crossfire::mpsc::Array<T>>;

/// Bounded mpsc channel receiver (async recv).
pub type Receiver<T> = crossfire::AsyncRx<crossfire::mpsc::Array<T>>;

/// Create a bounded mpsc channel with a blocking sender and async receiver.
#[must_use]
pub fn channel<T: Send + 'static>(capacity: usize) -> (Sender<T>, Receiver<T>) {
    crossfire::mpsc::bounded_blocking_async(capacity)
}

struct PendingSegmentDelete {
    query: SegmentDeleteHeader,
    target: u8,
    reply: Sender<SegmentDeleteHeader>,
}

const MAX_SEGMENT_DELETE_FORWARDS: usize = 128;
/// Bounds the `DoViewChange`s kept until their sender's boot registers. Past it
/// a refused vote waits for its sender's retransmit.
const MAX_PARKED_VOTES: usize = 4096;
/// Ticks a parked vote waits for its sender's boot, also the sweep period.
const PARKED_VOTE_EXPIRY_TICKS: u64 = 1000;

struct ParkedVote {
    parked_at: u64,
    installed_at: u64,
    message: Message<DoViewChangeHeader>,
}

/// Cross-shard metadata consensus submit.
///
/// The metadata consensus group lives only on shard 0. When a client
/// connection homes on a peer shard, that shard verifies credentials and
/// owns the session locally, but the consensus proposal (`Register` /
/// `Logout`) must execute on shard 0. The peer hands just that step here
/// and awaits the outcome over `reply`. `Register` carries the submit error
/// verbatim because one variant
/// (`MetadataSubmitError::ClientIdOwnedByAnotherUser`) is terminal and must
/// not be retried. The remaining variants are transient by contract, and
/// Logout preserves them so its caller can distinguish an unknown outcome
/// from a request that never entered the primary pipeline.
pub enum MetadataSubmit {
    /// A shard other than shard 0 hands a client `DeleteSegments` to shard 0,
    /// which asks the primary node of the partition for the offset that the
    /// delete truncates to.
    ResolveSegmentDelete {
        /// The partition.
        namespace: IggyNamespace,
        /// Oldest sealed segments that the client asked to delete.
        count: u32,
        /// The revision that created the partition, which names its incarnation.
        created_revision: u64,
        /// Lowest committed metadata op that the partition primary needs before it
        /// resolves the query.
        minimum_metadata_op: u64,
        /// Gets the offset below which sealed segments go, or the refusal.
        reply: Sender<Result<u64, IggyError>>,
    },
    /// A `SegmentDelete` query that another node sent. Shard 0 resolves it and
    /// answers that node.
    ForwardedSegmentDelete(Message<SegmentDeleteHeader>),
    /// The primary of a tiered partition decided that retention removes its
    /// segments up to `up_to_offset`. Shard 0 commits that as a
    /// `TruncatePartition` when this node leads the metadata group, and
    /// relays it to the node that does otherwise. No reply: the next timed
    /// pass decides again.
    RetentionTruncate {
        /// The tiered partition.
        namespace: IggyNamespace,
        /// The incarnation the offset was read from. Slab ids are reused
        /// after a delete, so the namespace alone can name a later partition.
        created_revision: u64,
        /// Retention removes the segments up to this offset.
        up_to_offset: u64,
    },
    /// A step of a cluster operation that this node observed. Shard 0 commits
    /// it on the metadata primary and relays it there from a backup. No
    /// reply: the next pass reports again until metadata records it.
    ReportClusterTransition(ReportClusterTransitionRequest),
    /// Replica-link liveness report routed to shard 0; no proposal or reply.
    ConsumerSessionHeartbeat(Message<ConsumerSessionHeartbeatHeader>),
    /// A home shard asks shard 0 to check the binding credential of a session
    /// against the client table, which lives on shard 0 only.
    BindSession {
        /// The VSR client id that the session was registered under.
        vsr_client_id: u128,
        /// The register epoch of the session. Zero names the first registration.
        session: u64,
        /// The binding credential that the client presented.
        secret: iggy_binary_protocol::requests::users::login_register::BindSecret,
        /// The owner, the epoch, the attachment and the token the session was
        /// opened with, see `ClientTable::bind_session`.
        reply:
            Sender<Result<(u32, u64, consensus::client_table::SessionAttachment, u64), IggyError>>,
    },
    /// A home shard asks for one current state page of `metadata.changes`:
    /// the client table, the token index and the only write side of the
    /// state live on shard 0, which checks `user_id` again right before it
    /// projects.
    MetadataCurrentState {
        /// Boxed so the inbox slot every frame pays for stays small.
        query: Box<MetadataChangesQuery>,
        /// The user that the page is read for.
        user_id: u32,
        /// Gets the page, or the refusal.
        reply: Sender<Result<GetMetadataChangesResponse, IggyError>>,
    },
    /// A peer shard asks shard 0 to commit the `Register` of a login that the
    /// peer authenticated.
    Register {
        /// The VSR client id of the connection.
        vsr_client_id: u128,
        /// The user that the login authenticated.
        user_id: u32,
        /// The register request of the login.
        registration: iggy_binary_protocol::requests::users::login_register::RegisterRequest,
        /// The committed bind, or the submit error verbatim. The error must
        /// survive the hop: the ownership refusal is TERMINAL, and flattening it
        /// into "no reply" makes the login look transient, which costs the
        /// client a retry storm of full password verifications.
        reply: Sender<Result<BoundSession, MetadataSubmitError>>,
    },
    /// A backup node authenticated a login and asks this node -- which it
    /// believes is the primary -- to run only the `Register` proposal. The
    /// verdict travels back over the replica interconnect as a
    /// `ForwardRegisterResult`, not over a channel: the awaiting login lives
    /// in another process.
    ///
    /// Handled by proposing IN PROCESS, never by forwarding again. That is
    /// what bounds a forward at one hop: a node that has since lost
    /// primaryship answers `NotPrimary`, and the client's SDK replays.
    ForwardedRegister {
        /// The VSR client id of the connection on the backup.
        vsr_client_id: u128,
        /// The user that the backup authenticated.
        user_id: u32,
        /// The register request of the login.
        registration: iggy_binary_protocol::requests::users::login_register::RegisterRequest,
        /// Correlation the origin minted; echoed verbatim in the result.
        nonce: u128,
        /// Replica the result frame goes back to.
        origin_replica: u8,
    },
    /// A backup relays the committed evidence of a partition completion. Like
    /// [`Self::ForwardedRegister`], it is proposed in process and never
    /// relayed again.
    ForwardedCompletion(Message<ForwardCompletionHeader>),
    /// A backup owns a bound client connection and asks the metadata primary
    /// to commit its Logout. The result returns over the replica interconnect.
    ForwardedLogout {
        /// The consensus client id whose table entry the logout removes.
        vsr_client_id: u128,
        /// The register epoch that the logout ends.
        session: u64,
        /// The request number of the client, or the synthetic id of a disconnect.
        request: u64,
        /// Correlation that the backup minted; echoed in the result.
        nonce: u128,
        /// Replica that the result frame goes back to.
        origin_replica: u8,
    },
    /// A peer shard asks shard 0 to commit the `Logout` of a session that one of
    /// its connections held.
    Logout {
        /// The consensus client id whose table entry the logout removes.
        vsr_client_id: u128,
        /// The register epoch that the logout ends.
        session: u64,
        /// The request number of the client, or the synthetic id of a disconnect.
        request: u64,
        /// Gets the committed op, or the submit error verbatim.
        reply: Sender<Result<u64, MetadataSubmitError>>,
    },
    /// A peer (home) shard relays a client's replicated request to shard 0
    /// and awaits the committed reply over `reply` (`None` on a transient
    /// submit failure). The home shard then writes the reply to the
    /// originating socket -- it owns the connection and the
    /// `vsr -> transport` mapping, which shard 0 cannot reconstruct from the
    /// consensus client id.
    ClientRequest {
        /// The request as the client sent it.
        request: Message<GenericHeader>,
        /// Gets the committed reply, or `None` on a transient submit failure.
        reply: Sender<Option<Message<GenericHeader>>>,
    },
    /// A shard's partition reconciler reports the committed partition fences
    /// of one lifecycle intent to shard 0, which proposes them as one batch
    /// through metadata consensus with no client session, or relays them to
    /// the primary on a backup. `reply` carries `true` when the reconciler
    /// reports again at once: the batch committed and applied, or shard 0
    /// could not commit it and its wait ended. That wait is one relay
    /// interval on a backup and after a view change refused or canceled the
    /// batch. A primary still catching up answers once it caught up, checked
    /// every consensus tick, and after one relay interval at the latest. A
    /// dropped frame drops `reply`, which reads as `false`. The reconciler
    /// keeps one batch in flight and resends while the intent stays pending.
    CompleteLifecycle {
        /// The committed partition fences of the intent.
        request: metadata::stm::lifecycle::CompleteLifecycleRequest,
        /// The shard whose reconciler reports.
        reporter: u16,
        /// Gets `true` when the reconciler reports again at once, see above.
        reply: Sender<bool>,
    },
    /// A shard's partition reconciler asks shard 0 to complete a cooperative
    /// consumer-group revocation (the source drained the partition or it timed
    /// out). Server-originated: shard 0 proposes it through metadata consensus
    /// with no client session. Fire-and-forget + idempotent -- `reply` carries
    /// the commit op (or `None` on a transient submit failure) for logging only.
    CompleteRevocation {
        /// Stream of the partition.
        stream_id: u32,
        /// Topic of the partition.
        topic_id: u32,
        /// The partition whose handoff completed.
        partition_id: u32,
        /// The owner installation that the partition made durable.
        installation: iggy_binary_protocol::requests::partitions::InstallConsumerGroupOwnerRequest,
        /// The partition op that made the installation durable. Never `0`.
        partition_op: u64,
        /// Gets the commit op, or `None` on a transient submit failure.
        reply: Sender<Option<u64>>,
    },
    /// A peer shard asks whether the local metadata consensus considers
    /// this node the normal-status primary. Non-metadata shards have
    /// `consensus: None` and cannot answer this locally; shard 0 reads
    /// its consensus state and replies. Used by the ext-auth guard to
    /// allow callouts only on the primary in normal status.
    IsMetadataPrimary {
        /// Gets `true` when this node is the normal-status metadata primary.
        reply: Sender<bool>,
    },
    /// A home shard asks what shard 0 observes of the metadata group, for a
    /// cluster membership read. Shard 0 runs `rule` for `user_id` again
    /// right before it answers.
    ClusterEvidence {
        /// The user that the read is for.
        user_id: u32,
        /// The permission check that shard 0 runs for `user_id`.
        rule: fn(&metadata::permissioner::Permissioner, u32) -> Result<(), IggyError>,
        /// Only operation reads need placement evidence.
        with_placement: bool,
        /// Gets what shard 0 observes, or the refusal.
        reply: Sender<Result<metadata::cluster_evidence::ClusterEvidence, IggyError>>,
    },
    /// A home shard asks shard 0 for its metadata consensus state and peer
    /// observations, so cluster discovery matches shard 0 on every shard.
    ClusterDiscovery {
        /// Gets shard 0's current discovery state.
        reply: Sender<ClusterDiscovery>,
    },
    /// A home shard asks shard 0, which holds the metadata consensus, for
    /// this node's migration attestation. Shard 0 checks `user_id` again.
    AttestMigration(migration_frame::Attestation),
}

/// One connected client's identity, as seen by the shard that homes it.
///
/// Gathered from every shard for `get_clients` (shared-nothing: each shard
/// knows only its own connections, so the full list requires a broadcast
/// -- see [`IggyShard::list_all_clients`]).
#[derive(Debug, Clone)]
pub struct ConnectedClientInfo {
    /// Transport (coordinator-minted) client id; top 16 bits are the home
    /// shard. The wire `client_id` is the `u32` seq tail.
    pub client_id: u128,
    /// Bound VSR client id, if the connection completed register. Keys the
    /// connection to its consumer-group memberships (stored by VSR id, not
    /// transport id).
    pub vsr_client_id: Option<u128>,
    /// The user that the client logged in as; `None` pre-login.
    pub user_id: Option<u32>,
    /// The transport that the client connected over.
    pub transport: ClientTransportKind,
    /// The socket address of the client.
    pub address: std::net::SocketAddr,
    /// SDK identity from the login version prefix; `None` pre-login.
    /// In-memory only: the `get_clients` wire response is shared with the
    /// legacy server, so exposing these on the wire is a follow-up.
    pub sdk_name: Option<String>,
    /// SDK version from the login version prefix; `None` pre-login.
    pub sdk_version: Option<String>,
    /// Packed protocol version, see `iggy_binary_protocol::ProtocolVersion`.
    pub protocol_version: Option<u32>,
}

/// What a shard answers to [`LifecycleFrame::ListClients`], and where.
#[derive(Debug)]
pub enum ListClientsReply {
    /// The clients whose connections the shard homes.
    Clients(Sender<Vec<ConnectedClientInfo>>),
    /// The consumer sessions of the connections that the shard homes.
    Sessions(Sender<Vec<ConsumerSession>>),
    /// The number of connected clients only, for the readers that need no
    /// client details.
    Count(Sender<usize>),
    /// Ask the owning shard for the TCP peer of an IPC upgrade.
    BoundTcpAddress {
        /// The transport id returned with the key.
        connection_id: u128,
        /// The VSR id of the client.
        client_id: u128,
        /// Gets the address only if the connection is still bound to this client.
        reply: Sender<Option<std::net::SocketAddr>>,
    },
}

/// Best-effort client list plus whether every shard answered.
pub struct GatheredClients<T = ConnectedClientInfo> {
    /// What the shards that answered sent, together.
    pub clients: Vec<T>,
    /// False if any shard rejected the request or failed to reply before the deadline.
    pub complete: bool,
}

/// A read executed on the shard that owns a partition: a message poll or a
/// consumer-offset lookup. Carried by [`LifecycleFrame::PartitionRead`];
/// see [`IggyShard::partition_read`].
#[derive(Debug)]
pub enum PartitionRead {
    /// The configuration epoch, the view and the primary of the group of the
    /// partition. The owner holds the read while the partition cannot serve it
    /// yet, see [`PARTITION_BUILD_HOLD`].
    Primary,
    /// As `Primary`, but the owner never holds it. For a caller that waits in
    /// a loop of its own, and must see that the group has no primary yet. A
    /// primary on this node that cannot serve yet counts as none, and so does
    /// that of an older incarnation of the ids.
    PrimaryNow,
    /// A poll that can wait on the owner for messages, see [`DeferredPollRequest`].
    DeferredPoll(Box<DeferredPollRequest>),
    /// Whether the replica holds a whole retirement batch retired; see
    /// [`partitions::IggyPartition::sessions_retired`]. Shared because every
    /// partition a walk visits reads the same batch.
    SessionsRetired {
        /// The ended sessions of the batch, sorted by client id.
        ended: Arc<[iggy_binary_protocol::requests::system::SessionIdentity]>,
        /// The sessions of `ended` that ended at or below this metadata op count.
        retired_through: u64,
        /// The incarnation asked about. Another incarnation answers `NotFound`.
        created_revision: u64,
    },
    /// Arm the incarnation's session gate for `debt_op` and report whether it
    /// is paid; see [`partitions::IggyPartition::observe_retirement_debt`].
    RetirementDebt {
        /// The incarnation asked about. Another incarnation answers `NotFound`.
        created_revision: u64,
        /// The op that the session gate is armed for.
        debt_op: u64,
    },
    /// A bound poll. A group read is served only to the partition's installed
    /// owner.
    PollOnPrimary {
        /// The consumer whose messages the poll reads.
        consumer: PollingConsumer,
        /// Where the poll starts, how many messages it returns and whether it
        /// stores the offset.
        args: PollingArgs,
        /// The session of the consumer, which the owner checks before it accepts
        /// the progress of the poll.
        attachment: poll::ConsumerAttachment,
    },
    /// An HTTP poll with no bound session, served only by the primary.
    UnboundPollOnPrimary {
        /// The consumer whose messages the poll reads.
        consumer: PollingConsumer,
        /// Where the poll starts, how many messages it returns and whether it
        /// stores the offset.
        args: PollingArgs,
        /// The user that the HTTP request authenticated as.
        user_id: u32,
        /// What the credential of the request proved about the account of `user_id`.
        credential: iggy_binary_protocol::requests::users::login_register::CredentialProof,
        /// The metadata identity that the poll was admitted against. The owner
        /// refuses a poll whose identity no longer holds.
        metadata: metadata::stm::stream::PollMetadata,
    },
    /// A read with no owner check. In production only plain consumers use it.
    /// Tests and the simulator also read groups through it.
    Poll {
        /// The consumer whose messages the read returns.
        consumer: PollingConsumer,
        /// Where the read starts, how many messages it returns and whether it
        /// stores the offset.
        args: PollingArgs,
        /// The metadata identity that the read was admitted against. The owner
        /// refuses a read whose identity no longer holds; `None` skips the check.
        metadata: Option<metadata::stm::stream::PollMetadata>,
    },
    /// The stored offset of a consumer, with no primary check.
    ConsumerOffset {
        /// The consumer whose offset is read.
        consumer: PollingConsumer,
    },
    /// The stored offset of a consumer, served only by the primary.
    ConsumerOffsetOnPrimary {
        /// None means the named group does not exist, so no offset can exist.
        consumer: Option<PollingConsumer>,
        /// The metadata identity that the read was admitted against.
        metadata: metadata::stm::stream::PollMetadata,
    },
    /// [`Self::ConsumerOffsetOnPrimary`] for each of `reads`, partitions that
    /// the receiving shard owns, in one frame. See
    /// [`IggyShard::consumer_offsets_on_primary`].
    ConsumerOffsetsOnPrimary {
        /// One read per partition.
        reads: Vec<ConsumerOffsetRead>,
        /// The owner holds the frame for a partition that cannot serve yet,
        /// and not past this moment. On the bus clock, in microseconds.
        hold_until: u64,
    },
    /// An external group's stored offset. Not a `PollingConsumer`: the kind is never polled.
    ExternalGroupOffsetOnPrimary {
        /// The group whose offset is read.
        group: ExternalGroupRead,
        /// The metadata identity that the read was admitted against.
        metadata: metadata::stm::stream::PollMetadata,
    },
    /// Cooperative-rebalance classification: the group's last-polled and
    /// committed offsets on this partition, so the join enrichment can tell an
    /// in-flight partition (committed < last-polled) from a never-polled/drained
    /// one. `group_id` is the monotonic consumer-group id (offset key).
    GroupOffsetState {
        /// The monotonic id of the consumer group, its offset key.
        group_id: u64,
    },
    /// Resolve a client `DeleteSegments` count into a concrete truncation
    /// offset: the `end_offset` of the `count`-th oldest sealed segment. Run on
    /// the owning shard, which alone holds the partition's segment state.
    ResolveSegmentDeleteOffset {
        /// Oldest sealed segments that the client asked to delete.
        count: u32,
    },
}

/// The group whose external offset an [`PartitionRead::ExternalGroupOffsetOnPrimary`] returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExternalGroupRead {
    /// A group of this cluster, by its id.
    Group(u32),
    /// A group that this cluster does not have, by its name. On a geo or
    /// shadow topic, a position that another datacenter published for its
    /// external offsets answers it.
    Missing(String),
}

impl PartitionRead {
    pub(crate) const fn requires_primary(&self) -> bool {
        matches!(
            self,
            Self::PollOnPrimary { .. }
                | Self::UnboundPollOnPrimary { .. }
                | Self::ConsumerOffsetOnPrimary { .. }
                | Self::ExternalGroupOffsetOnPrimary { .. }
                | Self::ResolveSegmentDeleteOffset { .. }
        )
    }

    /// The consumer whose messages the read polls, `None` for any other
    /// read.
    #[must_use]
    pub(crate) const fn polling_consumer(&self) -> Option<PollingConsumer> {
        match self {
            Self::PollOnPrimary { consumer, .. }
            | Self::UnboundPollOnPrimary { consumer, .. }
            | Self::Poll { consumer, .. } => Some(*consumer),
            Self::Primary
            | Self::PrimaryNow
            | Self::DeferredPoll(_)
            | Self::SessionsRetired { .. }
            | Self::RetirementDebt { .. }
            | Self::ConsumerOffset { .. }
            | Self::ConsumerOffsetOnPrimary { .. }
            | Self::ConsumerOffsetsOnPrimary { .. }
            | Self::ExternalGroupOffsetOnPrimary { .. }
            | Self::GroupOffsetState { .. }
            | Self::ResolveSegmentDeleteOffset { .. } => None,
        }
    }

    /// Whether the read returns polled messages or a stored consumer offset.
    #[must_use]
    pub(crate) const fn reads_messages_or_offset(&self) -> bool {
        match self {
            Self::DeferredPoll(_)
            | Self::ConsumerOffset { .. }
            | Self::ConsumerOffsetOnPrimary { .. }
            | Self::ConsumerOffsetsOnPrimary { .. }
            | Self::ExternalGroupOffsetOnPrimary { .. }
            | Self::PollOnPrimary { .. }
            | Self::UnboundPollOnPrimary { .. }
            | Self::Poll { .. } => true,
            Self::Primary
            | Self::PrimaryNow
            | Self::SessionsRetired { .. }
            | Self::RetirementDebt { .. }
            | Self::GroupOffsetState { .. }
            | Self::ResolveSegmentDeleteOffset { .. } => false,
        }
    }
}

/// The limits of a hold that a read carries to its owner, see
/// [`LifecycleFrame::PartitionRead`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadHold {
    /// Bus-clock micros at which a hold of the read ends.
    pub deadline: u64,
    /// `created_revision` of the partition that an earlier hold of the read
    /// waited for. The read runs on that incarnation only. `None` for a read
    /// that no owner held yet.
    pub created_revision: Option<u64>,
}

/// One partition of [`PartitionRead::ConsumerOffsetsOnPrimary`], named as
/// [`PartitionRead::ConsumerOffsetOnPrimary`] names it.
#[derive(Debug, Clone, Copy)]
pub struct ConsumerOffsetRead {
    /// The partition.
    pub namespace: IggyNamespace,
    /// None means the named group does not exist, so no offset can exist.
    pub consumer: Option<PollingConsumer>,
    /// The metadata identity that the read was admitted against.
    pub metadata: metadata::stm::stream::PollMetadata,
}

/// When the reads of [`IggyShard::consumer_offsets_on_primary`] end, on the
/// bus clock, in microseconds.
#[derive(Debug, Clone, Copy)]
pub struct OffsetReadDeadlines {
    /// An owner holds its frame for a partition that cannot serve yet, and
    /// not past this moment.
    pub hold_until: u64,
    /// The wait for each owner ends here, never before `hold_until`.
    pub answer_by: u64,
}

/// Reply to a [`PartitionRead`].
#[derive(Debug)]
pub enum PartitionReadReply {
    /// The partition group's configuration epoch and view on this replica and
    /// the node id of that view's primary.
    Primary {
        /// The configuration epoch of the group on this replica.
        configuration_epoch: u64,
        /// The view of the group on this replica.
        view: u32,
        /// The node id of the primary of `view`.
        primary: u8,
    },
    /// Reply to [`PartitionRead::SessionsRetired`].
    SessionsRetired(partitions::BatchRetirement),
    /// Reply to [`PartitionRead::RetirementDebt`].
    RetirementDebt(partitions::RetirementDebtStatus),
    /// Permanent failure of this incarnation. It is not a retirement proof
    /// until the caller durably fences the incarnation against future serving.
    SessionRetirementFailed {
        /// The incarnation that failed.
        created_revision: u64,
    },
    /// Reply to a poll: the messages that it read.
    Poll {
        /// The incarnation, the owner generation and the metadata frontier that
        /// the messages were read in.
        context: iggy_binary_protocol::primitives::partition_history::PartitionContext,
        /// The messages that the poll read, in offset order.
        fragments: PollFragments,
        /// Reservation for a direct poll's head when no records carry it.
        empty_permit: Option<Arc<BytePermit>>,
        /// The highest offset of the partition when the poll read it.
        current_offset: u64,
        /// The owning partition's encryptor, captured with the fragments.
        encryptor: Option<Arc<EncryptorKind>>,
        /// Where the next read starts: after the last message, or for an
        /// empty `Offset` read at `max(start, first retained offset)`. Only
        /// a deferred poll sets it, and not for an empty read of another kind.
        next_offset: Option<u64>,
    },
    /// Reply to a read of a stored consumer offset.
    ConsumerOffset {
        /// The stored offset, `None` when the consumer has none.
        stored: Option<u64>,
        /// The highest offset of the partition.
        current_offset: u64,
    },
    /// Reply to [`PartitionRead::ConsumerOffsetsOnPrimary`]: the reply to
    /// each of its reads, in order.
    ConsumerOffsets(Vec<Self>),
    /// The read was refused and returns no messages. A poll that needs a new
    /// consumer offset key beyond the configured limit returns
    /// `TooManyConsumerOffsets`. A completion whose history changed, whose owner
    /// inbox is unavailable, or whose automatic commit cannot be admitted returns
    /// `TransientNotAccepted`, allowing the client to retry. Reads also return
    /// `TransientNotAccepted` when submission fails before reaching the owner
    /// or while the partition requires state transfer. A primary also returns
    /// it to a poll or a read of a stored offset until it applied the view it
    /// started.
    /// A poll of an incarnation whose delete fence committed returns
    /// `HistoryUnavailable`. A primary read on a normal backup returns
    /// `NotPrimary`.
    Rejected(IggyError),
    /// Reply to [`PartitionRead::GroupOffsetState`]: the group's last-polled and
    /// committed offsets on this partition (each `None` if absent).
    GroupOffsetState {
        /// The offset that the group polled last, `None` when absent.
        last_polled: Option<u64>,
        /// The offset that the group committed, `None` when absent.
        committed: Option<u64>,
    },
    /// Reply to [`PartitionRead::ResolveSegmentDeleteOffset`]: the resolved
    /// truncation offset, or `None` when the partition has no sealed segments
    /// to delete. `lagging` means the answer is transient: this replica is not
    /// a normal primary that applied the view it started, it installs a state
    /// transfer, or it has nothing sealed while commits above `commit_min`
    /// can still seal a segment. Those commits never change a sealed segment,
    /// so they do not make an offset transient. A committed-but-unflushed
    /// resident tail does NOT make the no-op transient.
    SegmentDeleteOffset {
        /// The truncation offset, `None` when there is no sealed segment to delete.
        up_to_offset: Option<u64>,
        /// Whether the answer is transient, see above.
        lagging: bool,
        /// The incarnation that answered.
        created_revision: u64,
    },
    /// The owning shard has no materialised partition for the namespace
    /// (unknown, tombstoned, or mid-reconcile). Callers surface an error
    /// instead of an empty result.
    NotFound,
    /// Reply to a [`LifecycleFrame::ReadinessWait`] from the evaluator
    /// `shard`: `partitions` hold a message at their start point. If the
    /// wait did not end at admission, `parked` names the waiter that the
    /// origin must cancel.
    Ready {
        /// The evaluator shard.
        shard: u16,
        /// The waiter that the origin must cancel, `None` when the wait ended at
        /// admission.
        parked: Option<u64>,
        /// The targets that hold a message at their start point.
        partitions: Vec<ReadyTarget>,
    },
}

/// Cancels the waiters that a readiness wait left on the shards that
/// evaluated it. A cancel that does not fit into a full inbox is lost. The
/// evaluator then drops that waiter at its deadline, at maintenance or at
/// its next evaluation.
struct ParkedReadiness<'a> {
    senders: &'a [TaggedSender],
    waiters: BTreeMap<u16, u64>,
}

impl Drop for ParkedReadiness<'_> {
    fn drop(&mut self) {
        for (shard, waiter) in &self.waiters {
            if let Some(sender) = self.senders.get(usize::from(*shard)) {
                // A cancel that the inbox refuses is lost: the evaluator drops
                // the waiter later, see the type doc.
                let _: Option<()> = sender
                    .try_send(ShardFrame::lifecycle(LifecycleFrame::ReadinessCancel {
                        waiter: *waiter,
                    }))
                    .ok();
            }
        }
    }
}

/// Reply budget for [`IggyShard::partition_read`]. Bounds a wedged owning shard;
/// the caller maps expiry to an error with unknown acceptance.
///
/// 10s, not lower: a disk poll over tiny segments opens one file per
/// segment, so a read of 1024 messages can legitimately take several seconds
/// on an oversubscribed host (8 parallel test clusters). Disk I/O continues
/// after expiry, so a short budget can waste completed reads. Acceptance racing
/// with expiry can still leave an unknown outcome. Must stay below the SDK's
/// 30s request deadline.
const PARTITION_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// How long a poll may wait on the object store, counted from its dispatch.
///
/// Half the read timeout: the other half is for the reply and, over HTTP, for
/// the relay to the primary, which started its own read timeout earlier. A
/// poll that reaches it returns the messages it has, or asks for a retry.
const COLD_POLL_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);
const _: () = assert!(COLD_POLL_BUDGET.as_millis() * 2 <= PARTITION_READ_TIMEOUT.as_millis());
// A poll that gave up on readahead still has to fetch the bytes itself.
const _: () =
    assert!(partitions::READ_AHEAD_WAIT_MAX.as_millis() * 2 <= COLD_POLL_BUDGET.as_millis());

/// How long the owner shard holds a read of a partition that cannot serve it
/// yet: one that it has not built or builds again, or a primary that still
/// starts.
///
/// A lookup of the primary is also held while an older incarnation is here.
///
/// It counts from the first hold of the read. A read that is held again, as
/// a batch is for each of its partitions that cannot serve, keeps the end of
/// that hold.
///
/// Below the read timeout, so the requester gets the answer of the owner and
/// not an expired reply budget.
pub const PARTITION_BUILD_HOLD: std::time::Duration = std::time::Duration::from_secs(3);
const _: () = assert!(PARTITION_BUILD_HOLD.as_millis() < PARTITION_READ_TIMEOUT.as_millis());

/// Held reads of one namespace. A held read stands for one waiting client
/// request, so it takes the cap of parked client requests.
const MAX_HELD_READS_PER_NAMESPACE: usize = MAX_PARKED_PER_NAMESPACE;

/// Held reads of one shard: as many as the park budget admits header-only
/// frames, several times the partitions that one create can add. A batch of
/// offset reads counts each of its reads.
const MAX_HELD_READS: usize = MAX_PARKED_BYTES / MESSAGE_ALIGN;

/// Budget for a partition write's wait on its committed reply.
///
/// Longer than a read: the wait spans replication quorum plus any
/// park-and-promote the request rides through, and a view change mid-flight
/// re-proposes under the new primary. Shorter than the SDK's operation
/// deadline, so the unknown outcome the relay answers on expiry still reaches
/// a client that can replay the request id within its deadline.
pub const PARTITION_SUBMIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);
const _: () =
    assert!(PARTITION_SUBMIT_TIMEOUT.as_nanos() < iggy_common::BINARY_OPERATION_TIMEOUT.as_nanos());

/// A partition write admitted onto its owning shard's inbox, awaiting the
/// committed reply. Redeem with [`IggyShard::await_partition_submit`].
pub struct PartitionSubmitTicket {
    receiver: Receiver<Option<Message<GenericHeader>>>,
    target: u16,
}

/// The write never reached the owning shard.
///
/// No sender existed for the target, or its inbox refused the frame. Either
/// way the outcome is known, unlike a reply that fails to arrive, so the caller
/// may deny the client outright.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionSubmitRefused;

/// Race `future` against a bus timer.
///
/// `Some` if it finishes within `budget`, `None` if the timer fires first.
/// Uses [`MessageBus::sleep`] (virtual under the simulator, wall-clock in
/// production) rather than `compio::time::timeout`, which panics outside a
/// compio runtime and so cannot run under the deterministic executor.
pub async fn bus_timeout<B, F>(bus: &B, budget: std::time::Duration, future: F) -> Option<F::Output>
where
    B: MessageBus,
    F: Future,
{
    let future = future.fuse();
    let timer = bus.sleep(budget).fuse();
    futures::pin_mut!(future, timer);
    futures::select_biased! {
        output = future => Some(output),
        () = timer => None,
    }
}

/// Create the bounded inter-shard channel pair (main lane + reply lane)
/// whose sender is tagged with the owning shard.
///
/// Bootstrap uses this to build the per-shard sender `Vec` such that
/// `vec[i]` necessarily reaches shard `i`. The second receiver is the reply
/// lane: cross-shard client `Reply` forwards, whose drops are terminal, ride
/// a channel of their own so a consensus burst filling the main lane cannot
/// evict them (see `[sharding] reply_inbox_capacity`).
#[must_use]
pub fn shard_channel(
    owner_shard: u16,
    capacity: usize,
    reply_capacity: usize,
) -> (TaggedSender, Receiver<ShardFrame>, Receiver<ShardFrame>) {
    let (tx, rx) = channel::<ShardFrame>(capacity);
    let (reply_tx, reply_rx) = channel::<ShardFrame>(reply_capacity);
    (TaggedSender::new(owner_shard, tx, reply_tx), rx, reply_rx)
}

/// Build canonical-ordered `(senders, inboxes, reply_inboxes)` for an
/// N-shard mesh.
///
/// Each `inboxes[i]` / `reply_inboxes[i]` drains exclusively on the runtime
/// owning shard `i`. The returned `senders` Vec satisfies
/// `senders[i].shard_id() == i` by construction; clone it into every shard
/// before spawning so all shards share the same mesh.
///
/// Receivers are wrapped in `Option` because [`Receiver`] (crossfire
/// `AsyncRx`) is non-cloneable on purpose; bootstrap takes the slots for
/// shard `i` exactly once when spawning the owning thread.
#[must_use]
pub fn shard_mesh_channels(total_shards: u16, capacity: usize, reply_capacity: usize) -> ShardMesh {
    let mut senders = Vec::with_capacity(total_shards as usize);
    let mut inboxes = Vec::with_capacity(total_shards as usize);
    let mut reply_inboxes = Vec::with_capacity(total_shards as usize);
    for shard_id in 0..total_shards {
        let (tx, rx, reply_rx) = shard_channel(shard_id, capacity, reply_capacity);
        senders.push(tx);
        inboxes.push(Some(rx));
        reply_inboxes.push(Some(reply_rx));
    }
    (senders, inboxes, reply_inboxes)
}

/// The canonical N-shard mesh: lane senders plus the per-shard receivers
/// (`inboxes[i]` / `reply_inboxes[i]` drain on the runtime owning shard `i`).
pub type ShardMesh = (
    Vec<TaggedSender>,
    Vec<Option<Receiver<ShardFrame>>>,
    Vec<Option<Receiver<ShardFrame>>>,
);

/// The pair of lane [`Sender`]s annotated with the id of the shard whose
/// paired receivers they feed.
///
/// Inter-shard routing indexes `senders[i]` with `i == target_shard`. The
/// plain `Sender` form has no way to verify that invariant at runtime, so a
/// permuted `Vec<Sender<_>>` would silently misroute every setup, mapping,
/// and forward frame. Construct senders through [`shard_channel`] (or
/// [`TaggedSender::new`]) at the channel-creation site; the coordinator and
/// [`IggyShard`] ctors then validate `senders[i].shard_id() == i`,
/// returning [`ShardCtorError`] if violated.
///
/// `Deref` targets the main lane; [`Self::reply_sender`] exposes the reply
/// lane (cross-shard client `Reply` forwards, terminal on drop).
pub struct TaggedSender {
    placement: Arc<coordinator::ShardPlacement>,
    shard_id: u16,
    inner: Sender<ShardFrame>,
    reply: Sender<ShardFrame>,
}

impl TaggedSender {
    /// Wrap already-constructed lane senders with the id of the shard whose
    /// paired receivers drain them. Prefer [`shard_channel`] unless existing
    /// senders are being re-tagged (e.g., tests that build senders manually
    /// and know the ordering is correct).
    #[must_use]
    pub fn new(shard_id: u16, inner: Sender<ShardFrame>, reply: Sender<ShardFrame>) -> Self {
        Self {
            placement: Arc::default(),
            shard_id,
            inner,
            reply,
        }
    }

    /// The connection gauges of the target shard, shared by every clone of
    /// this sender.
    #[must_use]
    pub const fn placement(&self) -> &Arc<coordinator::ShardPlacement> {
        &self.placement
    }

    /// The id of the shard whose receivers this sender feeds.
    #[must_use]
    pub const fn shard_id(&self) -> u16 {
        self.shard_id
    }

    /// The reply lane's sender. Client `Reply` forwards go here so the main
    /// lane's consensus traffic cannot evict them; everything else stays on
    /// the main lane via `Deref`.
    #[must_use]
    pub const fn reply_sender(&self) -> &Sender<ShardFrame> {
        &self.reply
    }
}

impl Clone for TaggedSender {
    fn clone(&self) -> Self {
        Self {
            placement: Arc::clone(&self.placement),
            shard_id: self.shard_id,
            inner: self.inner.clone(),
            reply: self.reply.clone(),
        }
    }
}

impl std::ops::Deref for TaggedSender {
    type Target = Sender<ShardFrame>;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

/// Error returned by [`IggyShard::new`] and the shard builder when ctor
/// preconditions are violated.
///
/// Both are bootstrap programming errors: the surrounding crate either
/// built the `senders` vec out of canonical order, or produced more
/// shards than the inter-shard addressing scheme supports. Surfaced as
/// `Err` instead of panicking so the host process can log and abort with
/// a typed error.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ShardCtorError {
    /// The default partition I/O limits cannot hold the largest legal job.
    #[error(transparent)]
    PartitionIoLimits(#[from] PartitionIoLimitsError),
    /// A sender sits at an index other than the id of its shard.
    #[error(
        "senders[{index}] carries shard_id {actual}; inter-shard vec must be in canonical \
         order (senders[i].shard_id() == i)"
    )]
    SenderOrderingInvalid {
        /// The index of the sender.
        index: usize,
        /// The shard id that the index needs.
        expected: u16,
        /// The shard id that the sender carries.
        actual: u16,
    },
    #[error("shard count {count} does not fit in u16; inter-shard frame addressing is u16-indexed")]
    /// More senders than a `u16` shard id can address.
    ShardCountOverflow {
        /// The number of senders.
        count: usize,
    },
    #[error(
        "shard-0 coordinator senders length {senders} does not match total_shards {total_shards} \
         (total_shards must be >= 1 and equal senders.len())"
    )]
    /// The coordinator got a sender count other than `total_shards`, or no
    /// shard at all.
    CoordinatorSendersMismatch {
        /// The number of senders.
        senders: usize,
        /// The shard count that the coordinator was given.
        total_shards: u16,
    },
}

/// Validate the canonical ordering `senders[i].shard_id() == i`.
/// Returns `Err` for the first index that violates the invariant.
pub(crate) fn validate_sender_ordering(senders: &[TaggedSender]) -> Result<(), ShardCtorError> {
    for (idx, sender) in senders.iter().enumerate() {
        let expected = u16::try_from(idx).map_err(|_| ShardCtorError::ShardCountOverflow {
            count: senders.len(),
        })?;
        let actual = sender.shard_id();
        if actual != expected {
            return Err(ShardCtorError::SenderOrderingInvalid {
                index: idx,
                expected,
                actual,
            });
        }
    }
    Ok(())
}

/// The low half of this boot's consensus incarnation: the starting point for
/// [`IggyShard::next_forward_nonce`] and the boot field of every client id
/// shard 0 mints ([`coordinator::ShardZeroCoordinator`]).
///
/// Forward nonces are node-local and never persisted, so a counter that starts
/// at zero every boot re-mints the exact sequence the previous boot used. A
/// forward answer still in flight across a restart would then match a nonce a
/// DIFFERENT login now holds and confirm a login that never committed. The
/// incarnation is fresh per boot, which moves the whole sequence.
///
/// Zero on shards owning no metadata consensus (they never forward) and
/// wherever nothing set an incarnation. Production shard 0 always gets a
/// nonzero nonce, since boot draws the incarnation at random with the low bit
/// set. It must: the client ids shard 0 mints stay unique across boots only
/// through this nonce.
#[expect(
    clippy::cast_possible_truncation,
    reason = "the nonce is the low 64 bits of the incarnation, which boot draws at random with \
              the low bit set"
)]
fn boot_nonce<B: MessageBus>(consensus: Option<&VsrConsensus<B>>) -> u64 {
    consensus.map_or(0, VsrConsensus::incarnation) as u64
}

/// Lifecycle frame variants.
///
/// Connection setup and cross-shard forwards: every frame the inter-shard
/// channels carry that is NOT a consensus protocol message lives here.
/// Splitting these out from [`ShardFrame::Consensus`] keeps the consensus
/// dispatch path hot and cache-tight.
///
/// Lane placement: every variant rides the main inbox EXCEPT
/// [`LifecycleFrame::ForwardClientSend`] and
/// [`LifecycleFrame::ReadinessUpdate`], which ride the dedicated reply lane
/// (`reply_inbox_capacity`). A reply forward rides it because its drops are
/// terminal while every main-lane variant's loss is recovered by some retry
/// (VSR retransmit, reconnect sweep, periodic tick). A readiness push rides
/// it so that consensus traffic cannot delay a wake-up, and its owner keeps
/// a refused push for the next flush. The two lanes are independent queues:
/// there is NO relative ordering between a consensus frame and a client
/// reply forward, which is safe because a reply forward never
/// order-couples with consensus traffic (it requires a served request,
/// and per-client reply order is preserved within the reply lane itself).
/// A readiness push carries the whole state of its partitions, so its order
/// against the main lane does not matter either.
#[non_exhaustive]
pub enum LifecycleFrame {
    /// Shard 0 distributes an inbound replica link fd to the shard that
    /// owns `link`, after reading only the placement preamble that names
    /// it. The receiving shard wraps the fd, runs the acceptor handshake
    /// in its own spawned task (`message_bus::replica::handshake`),
    /// installs the link on success, and answers shard 0 with
    /// [`LifecycleFrame::ReplicaInboundHandshakeDone`] echoing `slot`.
    /// The handshake ends by `deadline`, which shard 0 set when it took
    /// `slot`, so the preamble read and the handshake share one
    /// `handshake_grace`. The `fd` is an owning [`DupedFd`] so that a frame
    /// dropped unprocessed (shutdown, pump drain abort, router panic before
    /// `install_*_fd`) closes the dup instead of leaking it.
    ReplicaInboundSetup {
        /// The accepted socket, owned so that a dropped frame closes it.
        fd: DupedFd,
        /// The handshake slot that shard 0 took, echoed in the done frame.
        slot: u64,
        /// The replica link that the preamble named.
        link: ReplicaLinkId,
        /// When the preamble read and the handshake must have ended.
        deadline: Instant,
    },
    /// Shard 0 dialed `link` to a higher-id peer and delegates the raw
    /// connection to the shard that owns the link; the receiving shard
    /// writes the placement preamble, runs the dialer handshake half,
    /// installs on success, and answers shard 0 with
    /// [`LifecycleFrame::ReplicaOutboundHandshakeDone`] so the
    /// pending-dial entry clears and the reconnect sweep may redial on
    /// failure.
    ReplicaOutboundSetup {
        /// The dialed socket, owned so that a dropped frame closes it.
        fd: DupedFd,
        /// The replica link that shard 0 dialed.
        link: ReplicaLinkId,
    },
    /// Owning shard -> shard 0: a delegated inbound handshake finished
    /// (any outcome). Releases the global in-flight cap slot and refreshes
    /// the bundle of the peer. Lost acks are covered by the slot's
    /// deadline expiry and the next reconnect sweep on shard 0.
    ReplicaInboundHandshakeDone {
        /// The slot from the setup frame.
        slot: u64,
        /// The link of the handshake.
        link: ReplicaLinkId,
    },
    /// Owning shard -> shard 0: a delegated outbound handshake finished
    /// (any outcome). Clears the pending-dial entry of `link` and
    /// refreshes the bundle of the peer. Lost acks are covered by the
    /// entry's deadline expiry and the next reconnect sweep on shard 0.
    ReplicaOutboundHandshakeDone {
        /// The link of the handshake.
        link: ReplicaLinkId,
    },
    /// Owning shard -> shard 0: an installed replica link closed. A close
    /// in the current epoch of the peer's bundle tears the bundle down.
    /// A lost report is covered by the next reconnect sweep, which finds
    /// the link missing.
    ReplicaLinkClosed {
        /// The link that closed.
        link: ReplicaLinkId,
    },
    /// Shard 0 -> owning shard: close `link`, whose bundle tore down. The
    /// owner closes it only while it holds the link in that epoch. A lost
    /// request is sent again by the next bundle refresh.
    ReplicaLinkClose {
        /// The link to close.
        link: ReplicaLinkId,
    },
    /// Shard 0 distributes an inbound SDK client TCP connection fd to the
    /// owning shard. The receiving shard wraps the fd and installs client
    /// reader / writer tasks locally. The owning shard is encoded in the top
    /// 16 bits of `meta.client_id`. `permit` is the socket's slot in the
    /// node's connection cap. It travels with the fd, so a frame dropped
    /// unprocessed frees the slot with the socket.
    ClientConnectionSetup {
        /// The accepted client socket.
        fd: DupedFd,
        /// The client id, the peer address and the transport of the connection.
        meta: ClientConnMeta,
        /// The slot of the socket in the connection cap of the node.
        permit: ConnectionPermit,
    },
    /// Shard 0 distributes an inbound SDK WebSocket client's pre-upgrade
    /// TCP connection fd to the owning shard. The HTTP-Upgrade handshake
    /// has NOT run yet at this point: the fd is plain TCP, the dup is
    /// safe before any transport state is created, and
    /// `compio_ws::WebSocketStream<TcpStream>`'s `!Send` constraint
    /// (compio `Rc<...>` driver state, post-upgrade) does not apply.
    /// The receiving shard wraps the fd, runs `compio_ws::accept_async`,
    /// then installs client reader / writer tasks locally via
    /// `message_bus::installer::install_client_ws_fd`. Owning shard is
    /// encoded in the top 16 bits of `meta.client_id`.
    ///
    /// QUIC clients deliberately do NOT get an analog variant: a
    /// `compio_quic::Endpoint` binds one UDP socket and demuxes incoming
    /// packets to per-connection `quinn-proto::Connection` objects by
    /// Connection ID. Per-connection TLS / packet-number / congestion
    /// state is non-serialisable and tied to the endpoint's reactor.
    /// Shard 0 therefore terminates QUIC locally. A request it hands to
    /// another shard ([`LifecycleFrame::PartitionSubmit`],
    /// [`LifecycleFrame::PartitionRead`]) carries the channel its reply
    /// returns on, and shard 0 writes that reply to the connection.
    ClientWsConnectionSetup {
        /// The accepted client socket, before the upgrade.
        fd: DupedFd,
        /// The client id, the peer address and the transport of the connection.
        meta: ClientConnMeta,
        /// The slot of the socket in the connection cap of the node.
        permit: ConnectionPermit,
    },
    /// Delegate TCP-TLS before reading TLS bytes. The destination wraps the
    /// fd on its runtime and owns the handshake and connection tasks.
    ClientTcpTlsConnectionSetup {
        /// The accepted client socket, before the TLS handshake.
        fd: DupedFd,
        /// The client id, the peer address and the transport of the connection.
        meta: ClientConnMeta,
        /// The TLS configuration of the listener.
        config: SharedTlsServerConfig,
        /// The slot of the socket in the connection cap of the node.
        permit: ConnectionPermit,
    },
    /// Delegate WSS before either handshake. The listener's configuration
    /// travels with the socket; all TLS and WebSocket state stays local to
    /// the destination runtime.
    ClientWssConnectionSetup {
        /// The accepted client socket, before either handshake.
        fd: DupedFd,
        /// The client id, the peer address and the transport of the connection.
        meta: ClientConnMeta,
        /// The TLS configuration of the listener.
        config: SharedTlsServerConfig,
        /// The slot of the socket in the connection cap of the node.
        permit: ConnectionPermit,
    },
    /// Shard 0 hands the shard a frame about shared memory clients: the
    /// setup of a client whose handshake shard 0 accepted, or the node of
    /// a client process that is dead. Shard 0 refuses the client of a
    /// dropped setup, so that client stays on TCP. Shard 0 sends a dropped
    /// node-dead frame again on its next sweep.
    #[cfg(target_os = "linux")]
    Ipc(message_bus::installer::ipc::IpcFrame),
    /// A non-owning shard forwards a replica send to the owning shard's
    /// local bus; the owning shard then takes the fast path.
    ForwardReplicaSend {
        /// The replica to send to.
        replica_id: u8,
        /// The frame to send.
        msg: Frozen<MESSAGE_ALIGN>,
    },
    /// A deny a synchronous caller staged for its own shard's pump to send by
    /// client id (`MessageBus::send_to_client`). The production bus refuses
    /// every frame sent by id, because a client socket or HTTP reply slot
    /// takes a reply only addressed to its installation. Only a bus that
    /// delivers by id, such as the raw simulator, answers with it.
    ForwardClientSend {
        /// The transport client id to send to.
        client_id: u128,
        /// The deny to send.
        msg: BusMessage,
    },
    /// A peer shard hands a metadata consensus submit (login/logout) to
    /// shard 0, the metadata consensus owner. The committed op returns over
    /// the `reply` sender carried in [`MetadataSubmit`]. Always addressed to
    /// shard 0; processing it on a peer is a routing bug.
    MetadataSubmit(MetadataSubmit),
    /// Broadcast query for `get_clients`: every shard replies with the
    /// clients whose connections it homes, or only their number, over
    /// `reply`. Unlike
    /// [`MetadataSubmit`] this is sent to ALL shards (shared-nothing: each
    /// shard knows only its own connections). See
    /// [`IggyShard::list_all_clients`].
    ListClients {
        /// What the shard answers, and where.
        reply: ListClientsReply,
    },
    /// Execute a partition read (message poll / consumer-offset lookup) on
    /// the shard that owns `namespace` and push the result back over
    /// `reply`. See [`IggyShard::partition_read`].
    PartitionRead {
        /// The partition to read.
        namespace: IggyNamespace,
        /// What to read.
        read: PartitionRead,
        /// Gets the result.
        reply: Sender<PartitionReadReply>,
        /// The limits of a hold of the read. Its requester sets them from a
        /// budget of its own, and an owner that hands a held read back to
        /// its inbox sets them from that hold. With `None` a hold ends
        /// [`PARTITION_BUILD_HOLD`] after it starts.
        hold: Option<ReadHold>,
    },
    /// Evaluate a readiness wait on the shard that owns its targets, or on
    /// the shard of the wait for the targets that it mirrors. The evaluator
    /// answers once at admission and at most once more. With `watch`, the
    /// owner also starts to push the state of the targets to the watching
    /// shard. See [`IggyShard::wait_for_messages`].
    ReadinessWait {
        /// Boxed, because inline it outgrows `MAX_SHARD_FRAME_SIZE`.
        wait: Box<ReadinessWait>,
        /// Gets the answers of the evaluator.
        reply: Sender<PartitionReadReply>,
        /// The watching shard and the sequence of its watch. `None` starts no watch.
        watch: Option<ReadinessWatch>,
    },
    /// Drop a parked readiness waiter that its origin no longer needs.
    ReadinessCancel {
        /// The id of the parked waiter.
        waiter: u64,
    },
    /// The owner `from` pushes the state of partitions that the receiving
    /// shard watches.
    ReadinessUpdate {
        /// The owner shard that pushes.
        from: u16,
        /// The state of each pushed partition.
        states: Vec<WatchedState>,
    },
    /// The shard `from` ends its watches of partitions that the receiving
    /// shard owns. A refused unwatch keeps its mirrors, so the next sweep or
    /// push repeats it.
    ReadinessUnwatch {
        /// The shard that ends its watches.
        from: u16,
        /// Each partition and the sequence of its watch.
        watches: Vec<(IggyNamespace, u64)>,
    },
    /// The shard `from` holds a parked wait on `watches` of the receiving
    /// shard, or no longer does. Only a shard with a parked wait gets the
    /// pushes of the commits.
    ReadinessInterest {
        /// The watching shard.
        from: u16,
        /// Each partition and the sequence of its watch.
        watches: Vec<(IggyNamespace, u64)>,
        /// Whether `from` holds a parked wait on them.
        parked: bool,
    },
    /// Admit a partition write (`SendMessages` / consumer-offset write) on
    /// the shard owning its namespace, carrying the channel its committed
    /// reply travels back on. The partition plane cannot route a reply by
    /// `header.client` -- that field is the VSR consensus id, whose bits
    /// carry no home-shard routing -- so the reply returns to the
    /// connection-owning shard, which writes it to the socket it holds.
    /// See [`IggyShard::partition_submit`].
    PartitionSubmit {
        /// The client request.
        request: Message<RoutedRequestHeader>,
        /// Gets the committed reply or a deny, `None` when the request ends with no
        /// reply.
        reply: Sender<Option<Message<GenericHeader>>>,
        /// The session of the consumer whose progress the request writes, checked
        /// by the owner before it admits the write.
        attachment: Option<ConsumerAttachment>,
    },
    /// Shard 0 broadcasts after a partition-shaped metadata commit; wakes
    /// the per-shard reconciler. No payload: reconciler re-reads target
    /// state. Drops covered by the periodic safety tick.
    MetadataCommitTick,
    /// Serving views that changed, with the statuses of the partitions this
    /// node leads. A status with no node in sync retracts one this node
    /// stopped leading.
    PartitionPlacementViews(
        Vec<PartitionPlacementView>,
        Vec<PartitionStatusEntry>,
        Instant,
    ),
    /// A rebalance probe or grant for a partition of this shard, which the
    /// metadata owner checked first.
    PrimaryRebalance(Box<primary_rebalance::LocalRebalance>),
    /// The persistence writer of a partition changed its WAL. The pump hands the
    /// completion to the partition.
    PartitionPersistenceCompleted(partitions::PersistenceCompletion),
    /// Wake marker for the reconciler-to-pump funnel. Pump drains the
    /// shard's `reconcile_queue` on receipt; tail drain on every frame
    /// catches dropped markers.
    ReconcileApply,
    /// Per-shard segment-cleaner request: delete expired / over-budget sealed
    /// segments of `namespace` on the pump, serialized with reads. The timer
    /// task resolves `message_expiry` / `max_bytes` from metadata and stamps
    /// `now`; the pump only mutates. Local and unreplicated — each replica
    /// trims its own log (divergence is invisible: reads hit the primary).
    CleanPartition {
        /// The partition to clean.
        namespace: IggyNamespace,
        /// The time that expiry is measured against.
        now: IggyTimestamp,
        /// The message expiry of the topic.
        message_expiry: IggyExpiry,
        /// The size limit of the topic, `None` for no limit.
        max_bytes: Option<u64>,
    },
    /// Per-shard pass over a partition of a tiered topic: the primary works
    /// out what the topic's retention removes, over local and remote segments
    /// alike, and hands the offset to shard 0 to commit as a
    /// `TruncatePartition`. Nothing is deleted here, and a backup does
    /// nothing. The timer task resolves the same inputs as for
    /// `CleanPartition`, plus the watermark already committed, so a decision
    /// that commits nothing new is dropped on the pump.
    RetainPartition {
        /// The tiered partition.
        namespace: IggyNamespace,
        /// The incarnation the policy was read for. Slab ids are reused after
        /// a delete, so by the time the pump takes the frame the namespace
        /// can name a recreated partition with another policy.
        created_revision: u64,
        /// The time that expiry is measured against.
        now: IggyTimestamp,
        /// The message expiry of the topic.
        message_expiry: IggyExpiry,
        /// The size limit of the topic, `None` for no limit.
        max_bytes: Option<u64>,
        /// The truncation watermark that metadata already committed, `None`
        /// while nothing was trimmed.
        committed_up_to: Option<u64>,
    },
    /// Reconciler-staged enforcement of a committed `TruncatePartition`
    /// watermark: delete sealed segments up to `up_to_offset` on the pump,
    /// serialized with reads. Each replica applies the committed offset
    /// locally and idempotently.
    TruncatePartition {
        /// The partition to truncate.
        namespace: IggyNamespace,
        /// The committed watermark.
        up_to_offset: u64,
    },
    /// Per-shard pass over a partition of a tiered topic: evict the sealed
    /// segments below the tiered floor that left `envelope`. The timer task
    /// resolves the envelope from the topic and stamps `now`. Local and
    /// unreplicated, like `CleanPartition`: each replica reclaims its own
    /// disk.
    EvictPartition {
        /// The tiered partition.
        namespace: IggyNamespace,
        /// The time of the pass.
        now: IggyTimestamp,
        /// How much of the partition stays on local disk.
        envelope: partitions::LocalEnvelope,
    },
    /// Per-shard pass over a partition of a tiered topic: start the upload of
    /// its oldest sealed segment the store does not hold, when this replica
    /// is the primary, no upload is in flight, the shard's byte budget covers
    /// the segment and the partition is not waiting out a failed upload. Does
    /// nothing on a shard without an uploader.
    UploadSegments {
        /// The tiered partition.
        namespace: IggyNamespace,
        /// The incarnation the pass was staged for. Slab ids are reused after
        /// a delete, so by the time the pump takes the frame the namespace
        /// can name a recreated partition that `committed_up_to` says
        /// nothing about.
        created_revision: u64,
        /// Whether the timer task staged the pass. Such a pass also sends the
        /// floor advance that a stored segment still owes, which a pass that
        /// follows a finished upload leaves out, since that advance was sent
        /// a moment ago.
        timed: bool,
        /// The truncation watermark metadata holds, `None` while nothing was
        /// trimmed. Only a timed pass reads it: any other one leaves the
        /// partition with the last one that a timed pass brought.
        committed_up_to: Option<u64>,
    },
    /// The result of an upload that an [`Self::UploadSegments`] pass started,
    /// sent by the task that ran it.
    SegmentUploadFinished(Box<FinishedSegmentUpload>),
    /// Per-shard pass over a partition of a tiered topic: start the next
    /// object-store job of its deletes, when this replica is the primary and
    /// none is in flight. The timer task stamps `now` and reads the
    /// truncation watermark metadata holds. Does nothing on a shard without
    /// a deleter. It also starts the next job of the partition's verify
    /// pass, which checks that the store still holds the segments the
    /// partition stored, when this replica is the primary, the job is due,
    /// and the shard has a verifier and a free slot for it.
    DeleteObjects {
        /// The tiered partition.
        namespace: IggyNamespace,
        /// The incarnation the pass was staged for, as on
        /// [`Self::UploadSegments`]: `committed_up_to` bounds what a sweep
        /// may delete, and says nothing about a recreated partition.
        created_revision: u64,
        /// The time of the pass.
        now: IggyTimestamp,
        /// The truncation watermark that metadata holds, `None` while nothing
        /// was trimmed.
        committed_up_to: Option<u64>,
    },
    /// The result of a job that a [`Self::DeleteObjects`] pass started, sent
    /// by the task that ran it.
    ObjectDeleteFinished(Box<FinishedObjectDelete>),
    /// Per-shard pass over a partition of a tiered topic: store its manifest,
    /// when this replica is the primary, no publish is in flight, and the
    /// manifest changed. The timer task stamps `now`. Does nothing on a shard
    /// without a publisher.
    PublishManifest {
        /// The tiered partition.
        namespace: IggyNamespace,
        /// The incarnation the pass was staged for.
        created_revision: u64,
        /// The time of the pass.
        now: IggyTimestamp,
    },
    /// The result of a publish that a [`Self::PublishManifest`] pass started,
    /// sent by the task that ran it.
    ManifestPublishFinished(Box<FinishedManifestPublish>),
    /// The result of a verify job that a [`Self::DeleteObjects`] pass
    /// started, sent by the task that ran it.
    SegmentVerifyFinished(Box<FinishedSegmentVerify>),
    /// The result of an attempt at the upload of a fresh object, sent by the
    /// task that ran it.
    FreshUploadFinished(Box<FinishedFreshUpload>),
    /// Per-shard pass over a partition that places its batches: rewrite its
    /// committed batches above the long-term floor into a segment, when this
    /// replica is the primary and no rewrite is in flight, or send the
    /// command of a stored segment again. Does nothing on a shard without a
    /// writer.
    RewriteSegments {
        /// The partition that places its batches.
        namespace: IggyNamespace,
        /// The incarnation the pass was staged for.
        created_revision: u64,
    },
    /// The result of a rewrite that a [`Self::RewriteSegments`] pass
    /// started, sent by the task that ran it.
    SegmentRewriteFinished(Box<FinishedSegmentRewrite>),
    /// Start a sweep of the fresh objects of this replica, on its first
    /// shard: list them, when no sweep is in flight. The shard's tick starts
    /// its sweeps without this frame, which is for a caller that wants one
    /// at a `now` of its own. Does nothing on another shard or on one
    /// without a sweeper.
    SweepFreshObjects {
        /// The time of the sweep.
        now: IggyTimestamp,
    },
    /// The listing that a [`Self::SweepFreshObjects`] pass started, sent by
    /// the task that ran it.
    FreshObjectsListed(Box<FinishedFreshListing>),
    /// The first shard asks every shard which fresh objects its partitions
    /// still name, for the sweep `sweep`.
    ReportFreshObjects {
        /// The sweep that asks.
        sweep: u64,
    },
    /// A shard's answer to [`Self::ReportFreshObjects`], sent to the first
    /// shard by the task that read the partitions.
    FreshObjectsReported(Box<FreshObjectsReport>),
    /// The result of one delete job of a sweep, sent by the task that ran
    /// it.
    FreshObjectsDeleted(Box<FinishedFreshDelete>),
    /// Per-shard pass over the partitions of geo topics: start the read of
    /// the topic's object on each whose primary this replica is and that
    /// does not take messages yet. The timer task stamps `now`. Does nothing
    /// on a shard without topic objects.
    CheckTopicObjects {
        /// The time of the pass.
        now: IggyTimestamp,
    },
    /// The result of a read that a [`Self::CheckTopicObjects`] pass started,
    /// sent by the task that ran it.
    TopicObjectCheckFinished(Box<FinishedTopicObjectCheck>),
    /// Shard 0 hands the shard the manifests that a listing of the geo peer
    /// `origin` found for the shadow partitions the shard owns. The shard
    /// reads each one its partition has not committed, on the partitions
    /// whose primary this replica is.
    PeerManifestsListed {
        /// The geo peer whose listing found the manifests.
        origin: String,
        /// The time of the pass.
        now: IggyTimestamp,
        /// The manifests that the listing found.
        manifests: Vec<ListedPeerManifest>,
    },
    /// The result of a read that a [`Self::PeerManifestsListed`] pass
    /// started, sent by the task that ran it.
    PeerManifestRead(Box<FinishedPeerManifestRead>),
    /// A migration import step for a partition this shard owns, see
    /// [`IggyShard::migration_import`].
    MigrationImport(migration_frame::PartitionImport),
    /// Look up a committed partition reply while an export blocks writes.
    MigrationReceipt(migration_frame::PartitionReceipt),
    /// The pull of a linked shadow partition parked batches for the pump
    /// under `ticket`, see `link_pulls::LinkHandovers`. The pump proposes
    /// them while this replica leads the partition's log.
    LinkedHandover {
        /// Identifies the batches parked on this shard until dispatch.
        ticket: u64,
    },
    /// Shard 0 hands the shard the shadow partitions it owns whose primary
    /// this node is, of the geo peers that keep a copy. The shard runs a
    /// copy pass on each whose primary this replica is.
    PeerCopyPass {
        /// The time of the pass.
        now: IggyTimestamp,
        /// The shadow partitions to run a copy pass on.
        targets: Vec<PeerCopyTarget>,
    },
    /// A copy pass in flight read or stored a version of the copy manifest of
    /// its shadow partition, which the partition may serve at once.
    PeerCopyStored(StoredPeerCopy),
    /// The result of a pass that a [`Self::PeerCopyPass`] started, sent by
    /// the task that ran it.
    PeerCopyFinished(Box<FinishedPeerCopy>),
    /// Per-shard pass over a shadow partition whose origin retired: every
    /// replica forgets what it knew of the partition's manifests, and the
    /// primary commits what the retention of the topic in the peer removes
    /// from the committed manifest.
    RetainRetiredPeer {
        /// The shadow partition.
        namespace: IggyNamespace,
        /// The incarnation the retention was read for.
        created_revision: u64,
        /// The time that expiry is measured against.
        now: IggyTimestamp,
        /// The message expiry of the topic in the peer.
        message_expiry: IggyExpiry,
        /// The size limit of the topic in the peer, `None` for no limit.
        max_bytes: Option<u64>,
    },
    /// Shard 0 asks the shard for the consumer group positions of its geo
    /// and shadow partitions, for the round `round`, of the topics in
    /// `scope` by stream and topic id, or of every log. The primaries here
    /// propose to fold what their groups committed first.
    ReportGeoPositions {
        /// The round to answer.
        round: u64,
        /// The topics to report, by stream and topic id. `None` reports every log.
        scope: Option<Vec<(usize, usize)>>,
    },
    /// The folds that a [`Self::ReportGeoPositions`] proposed ended: answer
    /// the round with the partitions' positions now.
    ReportGeoPositionsFolded {
        /// The round to answer.
        round: u64,
        /// The topics to report, by stream and topic id. `None` reports every log.
        scope: Option<Vec<(usize, usize)>>,
    },
    /// A shard's answer to [`Self::ReportGeoPositions`], sent to shard 0.
    GeoPositionsReported(Box<geo_positions::GeoPositionsReport>),
    /// What the store took of a round's objects, sent to shard 0 by the task
    /// that stored them.
    GeoPositionsStored(Box<geo_positions::FinishedPositionsStore>),
    /// Shard 0 hands the shard the positions that a geo peer publishes for
    /// the partitions it owns. The primaries here commit those that win.
    PeerPositionsListed(Box<geo_positions::PeerPositions>),
    /// A group poll waits for the position of its name to be bound to it:
    /// fold the groups of the partition of `namespace` now.
    NoteGeoPositions {
        /// The partition whose groups to fold.
        namespace: IggyNamespace,
    },
    /// A consumer group's own offset store committed on a geo or shadow
    /// partition here: hold its reply until the node's store holds its
    /// position. Sent by the task that waited for the commit.
    GeoCommitHeld(Box<geo_commits::HeldGeoCommit>),
    /// A shard holds commits of `topics`, by stream and topic id: shard 0
    /// starts a round of them when it may.
    GeoCommitsWaiting {
        /// The topics with held commits.
        topics: Vec<(usize, usize)>,
    },
    /// Shard 0 tells a shard whose report to `round` carried held commits
    /// which logs' objects the store took in that round.
    GeoPositionsPublished {
        /// The round of the report.
        round: u64,
        /// The logs whose objects the store took.
        stored: Vec<iggy_object_store::GeoLog>,
    },
    /// The result of a merge of long-term segments that the pump's tick
    /// started, sent by the task that ran it.
    SegmentMergeFinished(Box<FinishedSegmentMerge>),
    /// Per-shard pass over a partition that places its batches: every
    /// replica removes its local segments at or below the trim point of the
    /// long-term log, and the primary works out what the topic's retention
    /// removes from that log and commits it as a trim. The timer task
    /// resolves the same inputs as for `CleanPartition`.
    RetainLongTerm {
        /// The partition that places its batches.
        namespace: IggyNamespace,
        /// The incarnation the policy was read for.
        created_revision: u64,
        /// The time that expiry is measured against.
        now: IggyTimestamp,
        /// The message expiry of the topic.
        message_expiry: IggyExpiry,
        /// The size limit of the topic, `None` for no limit.
        max_bytes: Option<u64>,
        /// What the partition keeps of its segments at or below the
        /// long-term floor. `None` keeps them until the trim point passes.
        local: Option<partitions::LocalEnvelope>,
    },
}

/// What the task merging long-term segments hands back to the pump.
pub struct FinishedSegmentMerge {
    pub(crate) namespace: IggyNamespace,
    /// The incarnation that started the merge. Slab ids are reused after a
    /// delete, so the namespace alone can name a later partition.
    pub(crate) created_revision: u64,
    /// The partition's number for the merge.
    pub(crate) id: u64,
    pub(crate) outcome: partitions::MergeOutcome,
}

/// What the task rewriting a segment hands back to the pump.
pub struct FinishedSegmentRewrite {
    pub(crate) namespace: IggyNamespace,
    /// The incarnation that started the rewrite. Slab ids are reused after a
    /// delete, so the namespace alone can name a later partition.
    pub(crate) created_revision: u64,
    /// The partition's number for the rewrite.
    pub(crate) id: u64,
    pub(crate) outcome: partitions::RewriteOutcome,
}

/// What the task reading a geo topic's object hands back to the pump.
pub struct FinishedTopicObjectCheck {
    pub(crate) namespace: IggyNamespace,
    /// The incarnation that started the read.
    pub(crate) created_revision: u64,
    /// The partition's number for the read.
    pub(crate) id: u64,
    pub(crate) outcome: partitions::TopicObjectOutcome<iggy_object_store::TopicRead>,
}

/// What the task publishing a manifest hands back to the pump.
pub struct FinishedManifestPublish {
    pub(crate) namespace: IggyNamespace,
    /// The incarnation that started the publish. Slab ids are reused after a
    /// delete, so the namespace alone can name a later partition.
    pub(crate) created_revision: u64,
    /// The partition's number for the publish.
    pub(crate) id: u64,
    pub(crate) outcome: partitions::ManifestPublishOutcome,
}

/// What the task running a verify job hands back to the pump.
pub struct FinishedSegmentVerify {
    pub(crate) namespace: IggyNamespace,
    /// The incarnation that started the job. Slab ids are reused after a
    /// delete, so the namespace alone can name a later partition.
    pub(crate) created_revision: u64,
    /// The shard's grant of the verifier that ran the job.
    pub(crate) grant: u64,
    /// The partition's number for the job.
    pub(crate) id: u64,
    pub(crate) outcome: partitions::SegmentVerifyOutcome,
}

/// What the task running an object-delete job hands back to the pump.
pub struct FinishedObjectDelete {
    pub(crate) namespace: IggyNamespace,
    /// The incarnation that started the job. Slab ids are reused after a
    /// delete, so the namespace alone can name a later partition.
    pub(crate) created_revision: u64,
    /// The partition's number for the job.
    pub(crate) id: u64,
    pub(crate) outcome: partitions::ObjectDeleteOutcome,
}

/// What the task running a segment upload hands back to the pump.
pub struct FinishedSegmentUpload {
    pub(crate) namespace: IggyNamespace,
    /// The incarnation that started the upload. Slab ids are reused after a
    /// delete, so the namespace alone can name a later partition.
    pub(crate) created_revision: u64,
    /// The attempt the partition started. A segment is started again after a
    /// cancelled upload, so the record alone can name a later attempt.
    pub(crate) attempt: partitions::SegmentUploadAttempt,
    pub(crate) record: partitions::segment_chain::SegmentRecord,
    pub(crate) outcome: partitions::UploadOutcome,
}

/// Reconciler-staged partition mutation.
///
/// Funnelling through the pump keeps `IggyPartitions` single-writer:
/// without it the cooperative `.await` scheduler would race
/// `insert` / `remove` against the pump's live `&mut IggyPartition` (UB).
pub enum ReconcileOp<B, SB = PingPongSuperblock>
where
    B: MessageBus,
{
    /// Materialise an owned partition. Boxed to keep variants size-balanced
    /// (`clippy::large_enum_variant`). `epoch` is the committed
    /// `Partition::created_revision`, stored on the routing row so a later
    /// reconcile pass can detect a slab-key-reused stale partition.
    InsertOwned {
        /// The partition.
        namespace: IggyNamespace,
        /// The built partition.
        partition: Box<IggyPartition<B, SB>>,
        /// The committed `created_revision` of the partition, see above.
        epoch: u64,
    },
    /// Seed a routing row for a partition owned by a peer shard. The owner
    /// also rewrites its own row this way when a live partition lost it.
    InsertRouted {
        /// The partition.
        namespace: IggyNamespace,
        /// The shard that owns the partition.
        owner: ShardId,
        /// The committed `created_revision` of the partition.
        epoch: u64,
    },
    /// Apply committed tiering and geo mode to a mounted partition.
    RefreshTopicOptions {
        /// The partition.
        namespace: IggyNamespace,
        /// The committed `created_revision` when the refresh was staged.
        epoch: u64,
    },
    /// Final phase of teardown: drop the `IggyPartition` value and clear
    /// the tombstone. The reconciler sets the tombstone + removes the
    /// `shards_table` row synchronously *before* awaiting the disk delete
    /// (writers are fenced via [`IggyPartitions::is_tombstoned`]), so by
    /// the time this op runs the disk hierarchy is already gone.
    ConfirmRemove {
        /// The partition to drop.
        namespace: IggyNamespace,
    },
    /// Drop a routing row (peer's partition gone from committed metadata).
    RemoveRouted {
        /// The partition whose row to drop.
        namespace: IggyNamespace,
    },
}

/// Inter-shard channel envelope.
///
/// Concrete enum; no generic. Consensus dispatches are fire-and-forget by
/// VSR design (replies travel as their own wire-level messages: `Reply`
/// to clients, `PrepareOk` to the primary), so no response channel rides
/// in the frame.
#[non_exhaustive]
pub enum ShardFrame {
    /// A consensus protocol message (Request / Prepare / `PrepareOk` /
    /// view-change family / Commit). Fire-and-forget. Drops on full inbox
    /// are recovered by VSR retransmit timers.
    ///
    /// `target_shard` is stamped by the sender at enqueue time, so the
    /// receiving pump never re-derives routing in release builds. The
    /// receiver still validates `target_shard == self.id` and drops
    /// frames stamped for the wrong shard (`MISROUTED`) to preserve the
    /// single-pump invariant under any caller bug.
    ///
    /// Carries the bag the router already classified, not the raw frame: the
    /// receiving pump dispatches straight off the variant instead of re-running
    /// `bytemuck::checked::try_from_bytes` plus the header's `validate()` on
    /// bytes this process validated one hop ago.
    Consensus {
        /// The shard that the sender addressed, see above.
        target_shard: u16,
        /// The classified consensus message.
        message: MessageBag,
    },
    /// A consensus message from a replica link, bound to the link's node by the
    /// owning pump before any handler runs.
    Replica {
        /// The shard that the sender addressed, as on [`Self::Consensus`].
        target_shard: u16,
        /// The classified consensus message.
        message: MessageBag,
        /// The node of the link that the frame arrived on, and when it was queued.
        origin: FrameOrigin,
    },
    /// A connection setup or cross-shard forward frame. Drop recovery
    /// depends on the frame class: [`LifecycleFrame::ForwardReplicaSend`]
    /// is VSR-covered, connection-setup frames are recovered by the
    /// connector's periodic reconnect sweep, but
    /// [`LifecycleFrame::ForwardClientSend`] is terminal - no retransmit,
    /// the client never receives the reply.
    Lifecycle(LifecycleFrame),
}

// Carrying the classified bag widens the Consensus variant (32 B against the
// 24 B of the `Message<GenericHeader>` it was classified from), which is free
// only while `LifecycleFrame` remains what sizes the union. Every shard inbox
// holds thousands of these, so a regression would surface as queue memory
// rather than as a failing test.
const _: () = assert!(std::mem::size_of::<ShardFrame>() == std::mem::size_of::<LifecycleFrame>());

// Every inbox slot pays for the largest variant, including consensus traffic.
const MAX_SHARD_FRAME_SIZE: usize = 176;
const _: () = assert!(std::mem::size_of::<ShardFrame>() <= MAX_SHARD_FRAME_SIZE);

impl ShardFrame {
    /// Create a consensus frame addressed to `target_shard`. The sender
    /// is the routing authority; `accept_frame_for_self` compares this
    /// stamp against the receiving shard id in O(1).
    #[must_use]
    pub const fn consensus(target_shard: u16, message: MessageBag) -> Self {
        Self::Consensus {
            target_shard,
            message,
        }
    }

    /// Create a lifecycle frame.
    #[must_use]
    pub const fn lifecycle(payload: LifecycleFrame) -> Self {
        Self::Lifecycle(payload)
    }
}

/// Prepares served per `RequestPrepares` round.
///
/// The per-peer bus queues are bounded (`peer_queue_capacity`)
/// and overrun frames drop silently, so an unbounded burst loses its own tail;
/// the receiver pulls the window chunk by chunk instead (each `RepairDone`
/// whose held run reached the requested chunk asks for the next).
///
/// Runtime default; the server overrides the live ceiling per shard from
/// `[cluster] repair_chunk_max` at bootstrap.
pub const REPAIR_CHUNK_MAX: u64 = 128;

/// Prepare bytes one partition `RequestPrepares` round serves.
///
/// Bodies that the ring released come back in one detached read per round,
/// and a shard runs one such read at a time, so this bounds the bytes that
/// read holds. Bodies that lie back to back in a segment come back in one
/// read. Resident responses share the bound so receivers can reserve WAL
/// space. The first body always goes, so a batch above the budget still
/// makes progress.
const REPAIR_BYTES_MAX: u64 = 8 * 1024 * 1024;

/// One in-flight metadata journal-repair stream (shard 0 only).
#[derive(Debug, Clone, Copy)]
struct MetadataRepairSession {
    nonce: u128,
    /// Repair cursor: the backward proof hole, otherwise the lowest requested op.
    ///
    /// Not re-derivable from `commit_min + 1`: the merged-log scan opens at
    /// [`merged_log_scan_floor`], above the snapshot floor, while its
    /// `committed_elsewhere` fallback reports ops below even that. A recomputed
    /// retry asks for a different window than the one reported missing, and never
    /// re-asks for the op that was.
    from_op: u64,
    to_op: u64,
    /// Consensus view this session was armed in. A later view decides the log
    /// again, so the window this names may no longer be the one to fetch;
    /// `partitions::RepairSession::view` fences the partition twin the same way.
    view: u32,
    /// Re-request target on stall.
    peer: u8,
    /// Ticks since the stream last made progress; at
    /// [`partitions::REPAIR_RETRY_TICKS`] the remaining window is
    /// re-requested from `peer`.
    idle_ticks: u32,
    /// Set when `peer` refused this replica a state transfer non-transiently
    /// and the refusal fell back to this session. Its `RangeEvicted` then takes
    /// the cannot-serve path instead of converting again, which would only ask
    /// the same peer for the transfer it just refused. A session minted by
    /// rotation or the gap detector starts clear, so each visit to a peer
    /// converts at most once.
    transfer_refused: bool,
}

/// The metadata state machine, as every handler that walks or restores it
/// needs it.
///
/// A blanket-implemented alias for a three-part bound that was pasted verbatim
/// at eleven sites across this file and `router.rs`. No API change: anything
/// satisfying the parts satisfies this.
pub trait MetadataStm:
    StreamsFrontend
    + StateMachine<
        Input = Message<PrepareHeader>,
        Output = metadata::stm::result::ApplyReply,
        Error = iggy_common::IggyError,
    >
{
}

impl<M> MetadataStm for M where
    M: StreamsFrontend
        + StateMachine<
            Input = Message<PrepareHeader>,
            Output = metadata::stm::result::ApplyReply,
            Error = iggy_common::IggyError,
        >
{
}

/// [`MetadataStm`] plus in-place snapshot restore: the additional capability a
/// state-transfer install needs over a plain commit walk.
pub trait RestorableMetadataStm:
    MetadataStm
    + metadata::stm::snapshot::RestoreSnapshotInPlace<metadata::stm::snapshot::MetadataSnapshot>
{
}

impl<M> RestorableMetadataStm for M where
    M: MetadataStm
        + metadata::stm::snapshot::RestoreSnapshotInPlace<metadata::stm::snapshot::MetadataSnapshot>
{
}

const STATE_CHUNK_LEN: u32 = 256 * 1024;

/// Bus frame ceiling assumed before bootstrap overrides it. Matches the
/// shipped `[message_bus] max_message_size` so the simulator and unit tests
/// clamp the same way a default deployment does.
const DEFAULT_BUS_MAX_MESSAGE_SIZE: usize = 64 * 1024 * 1024;

/// Serving-side offer lifetime, as a multiple of the repair-retry interval. An
/// offer resets its counter on every chunk it serves, so this only expires one
/// that stopped being pulled -- a receiver that finished installing (the
/// protocol has no completion frame) or gave up.
const STATE_TRANSFER_OFFER_EXPIRY_MULTIPLE: u32 = 10;

/// A parked partition transfer request waits for its plan pin for at most the
/// repair-retry interval divided by this. A requester re-sends a request that
/// one whole interval left unanswered, and that re-send burns a stall retry.
/// The refusal goes out with half the interval to spare for the network and
/// for the tick skew between the nodes.
const PARKED_TRANSFER_REQUEST_WAIT_DIVISOR: u32 = 2;

/// Lifetime of a FULLY SERVED offer, as a multiple of the repair-retry
/// interval. It only has to outlive the receiver re-requesting a lost final
/// chunk, but the receiver's stall re-request fires at exactly one such
/// interval, so a one-interval grace is a coin flip against its own retry plus
/// a network hop -- and losing the race costs a full re-pull (`UnknownOffer`
/// drops the session with every byte already downloaded).
const STATE_TRANSFER_SERVED_EXPIRY_MULTIPLE: u32 = 3;

/// A receiver waits for local work, a reuse scan or a prefix read, for at
/// most the serving offer's idle lifetime divided by this. The wait counts
/// from the last chunk request. A scan and a read can follow each other with
/// no request between them, so the bound covers both. The pull sends nothing
/// while it waits, so the offer ages the whole time. The other half of the
/// lifetime lets the first request after the wait reach the offer before it
/// expires. A scan that is asked to stop still finishes the file operation
/// that it runs.
const LOCAL_WORK_WAIT_DIVISOR: u32 = 2;

/// One in-flight metadata state transfer (shard 0 only): a cluster-restart
/// rejoin replacing its snapshot-shaped state (metadata snapshot + client
/// table) from the live primary before tail repair.
#[derive(Debug)]
struct MetadataTransferSession {
    nonce: u128,
    /// The serving node, also the stall re-request target. Not a member index:
    /// a node behind a voter change may pull from a voter that its own
    /// configuration does not name.
    node: u8,
    /// Serving peer's applied frontier from the accepted descriptor.
    commit_op: u64,
    /// Snapshot generation of the ACCEPTED descriptor, the key the decode
    /// budget is charged against.
    ///
    /// Recorded at accept because the install-time scan can fail to find it --
    /// a manifest whose snapshot entry is absent, or a checksum mismatch on an
    /// earlier artifact aborting the scan -- and an uncharged failure re-armed
    /// the same peer forever: an unbounded full-manifest re-pull loop. The
    /// descriptor cannot be accepted without one, so it is always present here.
    generation: u64,
    /// Empty until the `StateTransferTarget` manifest is accepted, then one
    /// entry per offered artifact, pulled in manifest order.
    artifacts: Vec<consensus::ArtifactProgress>,
    /// Whether a descriptor has been accepted (an accepted EMPTY manifest is
    /// distinguishable from "still waiting").
    target_accepted: bool,
    /// Ticks with no frame progress; at the configured repair-retry
    /// threshold the missing piece is re-requested.
    idle_ticks: u32,
}

/// A cached serving-side state-transfer offer (shard 0 of the serving
/// primary). Keyed by requester replica id so a rebooted requester's fresh
/// nonce replaces the stale offer; chunks must all come from ONE offer or
/// the artifact checksums cannot hold.
///
/// The offer itself is refcounted, so simultaneous rejoiners on the same
/// snapshot generation share one copy of the snapshot bytes.
/// Which plane's offer a served entry holds, and -- for partitions -- the
/// at-most-one segment payload currently resident. Partition offers address
/// segment bytes by path; the serving side loads one artifact at a time at
/// chunk-serve time, so n retained gigabytes never pin n resident gigabytes.
enum ServedOffer {
    Metadata(Rc<metadata::StateTransferOffer>),
    Partition(Rc<partitions::state_transfer::PartitionStateTransferOffer>),
}

/// Largest `segment.size` any configuration can set, mirroring
/// `configs::server_config::validators::SEGMENT_MAX_SIZE_BYTES` (the `configs`
/// crate is not a dependency here). Both the served-payload budget and the
/// per-artifact alloc cap are derived from it rather than hand-tuned.
const SEGMENT_SIZE_CEILING_BYTES: u64 = 1 << 30;

/// The most one segment can overshoot its size cap: rotation checks the cap
/// AFTER appending, so a segment closes at most one maximum-size batch past it.
///
/// Derived from the BUS frame cap, not `MAX_PAYLOAD_SIZE`: the server never
/// enforces the latter (its only enforcement sites are the legacy server and the
/// SDK batch types), so the largest appendable batch is whatever the message bus
/// will frame. This tracks the shipped `message_bus.max_message_size` default; an
/// operator raising that is caught by the config validator, which requires
/// `partition.transfer_artifact_bytes_max` to cover the topic's `segment_size` plus
/// the configured bus cap.
const SEGMENT_SIZE_OVERSHOOT_BYTES: u64 = 64 * 1024 * 1024;

/// Default alloc ceiling for ONE received state-transfer artifact.
///
/// Mirrors `[partition] transfer_artifact_bytes_max`. Free const so the config
/// crate's copy can be pinned to it by a `const _: () = assert!(..)` at the
/// server build edge, the way every other runtime default is.
pub const PARTITION_ARTIFACT_LEN_DEFAULT: u64 =
    SEGMENT_SIZE_CEILING_BYTES + SEGMENT_SIZE_OVERSHOOT_BYTES;

/// Default per-shard resident budget for served segment payloads
/// (`[partition] transfer_served_cache_bytes_max`). Pinned like
/// [`PARTITION_ARTIFACT_LEN_DEFAULT`].
pub const SERVED_SEGMENT_CACHE_BYTES_DEFAULT: u64 =
    PARTITION_ARTIFACT_LEN_DEFAULT * CONCURRENT_SERVED_SEGMENTS;

/// Distinct max-size segments the served-payload budget holds at once.
///
/// TWO, not the receiver's in-flight cap of four: the budget is PER SHARD and
/// shard count defaults to core count, so each segment here multiplies by the
/// core count during a whole-node rejoin, on top of page cache and the receive
/// side's own in-flight artifacts.
///
/// The gap between this and the in-flight cap is closed by ADMITTING fewer
/// concurrent transfers rather than by holding more bytes: see
/// `IggyShard::partition_transfer_admission_cap`, which derives its cap from
/// this budget so the two can never disagree. Overrunning the budget does not
/// degrade gracefully -- distinct groups are distinct cache keys, so a surplus
/// pull evicts the others on every chunk and none of them converge -- and an
/// operator who wants more concurrency raises the knob, which raises the cap
/// with it.
const CONCURRENT_SERVED_SEGMENTS: u64 = 2;

/// Concurrent partition receives per shard and across all shards sharing
/// the node's transfer reserve. Boot can lower the node limit further.
pub const PARTITION_TRANSFERS_INFLIGHT_MAX: usize = 4;

/// Shard-wide cache of segment payloads loaded to serve partition chunks,
/// content-addressed by `(namespace, manifest checksum)` so every requester
/// pulling the same offer generation shares ONE resident copy (per-requester
/// slots pinned R copies on whole-node rejoins), while requesters on
/// different generations never alias. LRU-evicted under a byte budget; an
/// oversized single segment still loads (the serve could not proceed
/// otherwise) and simply owns the budget until aged out.
#[derive(Default)]
struct ServedSegmentCache {
    entries: HashMap<(u64, u64), CachedSegmentPayload>,
    resident_bytes: u64,
    use_seq: u64,
    /// Idle sweeps run so far; entries carry the reading at their last use, so
    /// their age is measured on the OFFER clock rather than the raw tick.
    sweeps: u64,
}

/// One resident payload, its last-use sequence (the LRU key), and the sweep
/// reading at that use (the age key).
struct CachedSegmentPayload {
    payload: Bytes,
    last_use: u64,
    last_use_sweep: u64,
}

impl ServedSegmentCache {
    /// Byte budget across all resident segment payloads on ONE shard, so the
    /// process-wide bound is this times the shard count. LRU pressure from new
    /// inserts plus the idle sweep below reclaim it; a single segment larger than
    /// the budget still loads (the serve could not proceed otherwise) and owns
    /// the budget until it ages out. A config knob can follow if operators need
    /// to trade it against page cache.
    ///
    /// Sized for CONCURRENT pulls, not one: at exactly one max-size segment
    /// (`segment.size` defaults to and is capped at 1 GiB) a single receiver
    /// arming its `PARTITION_TRANSFERS_INFLIGHT_MAX` transfers thrashes the
    /// cache by itself -- distinct partitions are distinct keys, so the pulls
    /// evict each other on every chunk, and each miss re-reads and re-hashes a
    /// whole segment to serve one 256 KiB chunk. That is the 4096:1 read
    /// amplification this cache exists to prevent, plus an offer eviction per
    /// failed re-verify feeding the hard-failure backoff.
    /// Drop every payload that has served nothing for `idle_sweeps_max` sweeps.
    ///
    /// The budget comes from the caller because the two clocks differ: this
    /// sweep runs on the raw 10 ms consensus tick while the offers these
    /// payloads back expire on `retry_ticks * MULTIPLE`. Counting bare sweeps
    /// gave a payload ~100 ms against an offer's ~10 s, so one dropped chunk
    /// frame -- whose only re-drive is the 1 s stall sweep -- evicted the
    /// payload and made the resume re-read and re-hash the whole segment to
    /// serve the next 256 KiB. The trade in the other direction: an abandoned
    /// pull now pins its resident payload for the full offer window.
    ///
    /// Runs from the same place offers expire: without it, one rejoin leaves a
    /// permanent high-water of resident bytes (nothing else releases the cache
    /// once the pulls stop).
    fn expire_idle(&mut self, idle_sweeps_max: u64) {
        self.sweeps += 1;
        // Strictly BELOW the floor: at `<=` an entry stamped on sweep 0 matches
        // `0 <= 0` on the very first sweep and is dropped whatever the budget
        // says, and every other entry loses one sweep of its lifetime. Harmless
        // in production, but it makes the budget untestable at its boundary.
        let floor = self.sweeps.saturating_sub(idle_sweeps_max);
        let stale: Vec<(u64, u64)> = self
            .entries
            .iter()
            .filter(|(_, cached)| cached.last_use_sweep < floor)
            .map(|(&key, _)| key)
            .collect();
        for key in stale {
            if let Some(evicted) = self.entries.remove(&key) {
                self.resident_bytes = self
                    .resident_bytes
                    .saturating_sub(evicted.payload.len() as u64);
            }
        }
    }

    /// Drop every payload cached for `namespace`, crediting their bytes back.
    ///
    /// Retention, a truncate or an install unlinks the segments these payloads
    /// copy, and the cache key is the manifest checksum over the removed bytes,
    /// so nothing about a hit can notice: the serve path answers from the
    /// resident copy without touching disk, and every served chunk resets the
    /// expiry clock, so an active puller keeps deleted data alive indefinitely.
    fn evict_namespace(&mut self, namespace: u64) {
        let stale: Vec<(u64, u64)> = self
            .entries
            .keys()
            .filter(|(entry_namespace, _)| *entry_namespace == namespace)
            .copied()
            .collect();
        for key in stale {
            if let Some(evicted) = self.entries.remove(&key) {
                self.resident_bytes = self
                    .resident_bytes
                    .saturating_sub(evicted.payload.len() as u64);
            }
        }
    }

    fn get(&mut self, namespace: u64, checksum: u64) -> Option<Bytes> {
        self.use_seq += 1;
        let use_seq = self.use_seq;
        let sweeps = self.sweeps;
        let cached = self.entries.get_mut(&(namespace, checksum))?;
        cached.last_use = use_seq;
        cached.last_use_sweep = sweeps;
        Some(cached.payload.clone())
    }

    fn insert(&mut self, namespace: u64, checksum: u64, payload: Bytes, budget: u64) {
        let incoming = payload.len() as u64;
        // Credited BEFORE the eviction scan: re-inserting an existing key frees
        // its own slot, and charging that only afterwards evicted neighbours to
        // make room for bytes that were about to be released.
        if let Some(replaced) = self.entries.remove(&(namespace, checksum)) {
            self.resident_bytes = self
                .resident_bytes
                .saturating_sub(replaced.payload.len() as u64);
        }
        while self.resident_bytes.saturating_add(incoming) > budget && !self.entries.is_empty() {
            let Some((&key, _)) = self
                .entries
                .iter()
                .min_by_key(|(_, cached)| cached.last_use)
            else {
                break;
            };
            if let Some(evicted) = self.entries.remove(&key) {
                self.resident_bytes = self
                    .resident_bytes
                    .saturating_sub(evicted.payload.len() as u64);
            }
        }
        self.use_seq += 1;
        // The key was removed above, so this never replaces an entry whose bytes
        // still need crediting back.
        let _: Option<CachedSegmentPayload> = self.entries.insert(
            (namespace, checksum),
            CachedSegmentPayload {
                payload,
                last_use: self.use_seq,
                last_use_sweep: self.sweeps,
            },
        );
        self.resident_bytes = self.resident_bytes.saturating_add(incoming);
    }
}

struct ServedStateTransfer {
    nonce: u128,
    offer: ServedOffer,
    /// Ticks since this offer last served a chunk. An offer owns a full copy of
    /// the snapshot and the encoded client table, so a completed or abandoned
    /// transfer must not pin them for the process lifetime. There is no
    /// completion frame in the protocol (the receiver installs and goes quiet),
    /// so the serving side ages the offer out instead.
    idle_ticks: u32,
    /// Set once the final chunk of the final artifact has been served, which is
    /// the closest thing to a completion signal this side gets. Such an offer
    /// expires after a single retry interval instead of the full idle window:
    /// the short grace still covers the receiver re-requesting a dropped last
    /// chunk, while releasing the snapshot copy an order of magnitude sooner
    /// than waiting out the abandoned-transfer timeout.
    fully_served: bool,
}

/// One `StateTransferTarget` descriptor: the offer if there is one, plus what
/// the serving replica knows about its own progress.
///
/// The progress fields ride along even on a refusal, so a receiver can tell a
/// peer that is momentarily behind from one that knows less than it does. They
/// are CONSTRUCTOR arguments rather than an optional builder step: as an
/// optional step every one of the eight construction sites had to remember it,
/// and two did not.
struct TransferDescriptor<'a> {
    /// `Some((manifest, commit_op))` when the peer can serve.
    offer: Option<(&'a [consensus::StateArtifact], u64)>,
    /// Serving replica's view and commit frontier at build time.
    view: u32,
    commit_max: u64,
    /// A refusal the requester should retry soon WITHOUT charging its
    /// consecutive-failure count. Always false when `offer` is `Some`.
    transient: bool,
}

impl<'a> TransferDescriptor<'a> {
    const fn available(
        offer: &'a [consensus::StateArtifact],
        commit_op: u64,
        view: u32,
        commit_max: u64,
    ) -> Self {
        Self {
            offer: Some((offer, commit_op)),
            view,
            commit_max,
            transient: false,
        }
    }

    const fn unavailable(transient: bool, view: u32, commit_max: u64) -> Self {
        Self {
            offer: None,
            view,
            commit_max,
            transient,
        }
    }
}

/// A partition `RequestStateTransfer` that waits on the serving side for its
/// plan pin. The pin lands in an I/O turn after the request arrives. A refusal
/// costs the requester a whole re-arm interval, because a transient refusal
/// does not tell it that only the pin is missing.
struct ParkedTransferRequest {
    header: RequestStateTransferHeader,
    requester: TransferPeer,
    /// Ticks since the first arrival of this nonce.
    waited_ticks: u32,
}

/// What `on_request_state_chunk` decided inside its offers borrow; the wire
/// sends run after the borrow drops.
enum ChunkReply {
    Chunk(Message<StateChunkHeader>),
    /// Offer evicted (e.g. the serving process restarted, or the segment it
    /// named can no longer be served): the requester gets an unavailable
    /// descriptor and restarts its session. `transient` carries whether the
    /// cause was this node's fault, which is what decides if the requester
    /// charges a failure.
    Unavailable {
        transient: bool,
    },
}

/// One shard of a node: its consensus planes, the partitions that it owns
/// and the channels to the other shards. Its message pump
/// ([`Self::run_message_pump`]) is the only writer of its state.
pub struct IggyShard<B, MJ, S, M, T = (), SB = PingPongSuperblock>
where
    B: MessageBus,
{
    /// The index of the shard on its node.
    pub id: u16,
    /// The name from [`ShardIdentity`].
    pub name: String,
    /// The metadata and the partitions consensus planes.
    pub plane: ShardPlane<B, MJ, S, M, SB>,

    /// Handle to the local bus. Retained alongside the bus owned by every
    /// consensus plane so the router can reach the `ConnectionInstaller`
    /// surface without going through consensus.
    pub bus: B,

    /// The process embedding this shard: serves client requests, runs
    /// metadata submits, answers the list-clients query. See [`ShardHost`].
    host: Rc<dyn ShardHost>,

    /// [`ShardHost::on_replica_message`] as the bus installs it on every
    /// delegated replica connection; built once so an install clones one `Rc`.
    on_replica_message: MessageHandler,

    /// [`ShardHost::on_client_request`] as the bus installs it on every
    /// delegated client connection, and as shard 0 hands it to the transports
    /// it terminates locally (see [`Self::client_request_handler`]).
    on_client_request: RequestHandler,

    /// In-flight metadata journal repair: set when the recovery
    /// handshake finds this replica's WAL behind the group frontier, cleared
    /// at `RepairDone`. Metadata never needs a commit floor -- its WAL keeps
    /// the full prefix -- so only the stream identity is tracked.
    metadata_repair: RefCell<Option<MetadataRepairSession>>,
    metadata_cut: metadata_cut_repair::CutProgress,

    /// In-flight metadata state transfer (cluster-restart rejoin); tail
    /// repair takes over at install. See [`MetadataTransferSession`].
    metadata_transfer: RefCell<Option<MetadataTransferSession>>,

    /// Consecutive ticks the metadata group has been seen gap-stopped
    /// (committed ops it cannot walk to, because the op one past its commit
    /// frontier is missing from the WAL). Debounces `tick_metadata`'s
    /// level-triggered repair arm; the partition twin is
    /// `IggyPartition::gap_ticks`. `Cell` because the tick drives it through
    /// `&self`, and shard-level rather than plane-level because there is one
    /// metadata group per node (precedent: [`Self::metadata_transfer_attempts`]).
    metadata_gap_ticks: Cell<u32>,

    /// Op the last `BodyMissing` drop targeted, or `0`. Recorded before
    /// `truncate_from` and kept if it fails, so a storage error is not retried
    /// every tick. The gap probe counts it as absent so repair can refetch it,
    /// and it goes inert once `commit_min` passes it.
    metadata_walk_stuck_op: Cell<u64>,

    /// Serving-side cache of state-transfer offers, both planes, keyed by
    /// `(namespace, requester)`. Bounded by the voters and learners times the
    /// groups this shard serves. Replaced per fresh nonce.
    state_transfer_offers: RefCell<HashMap<(u64, TransferPeer), ServedStateTransfer>>,
    /// Partition groups with an offer build under way but no offer yet, keyed
    /// by namespace and carrying ticks since the last request that advanced it.
    ///
    /// A build spans rounds (the checksum pass is budgeted per frame body), and
    /// during those rounds nothing in `state_transfer_offers` names the group,
    /// so admission control cannot see it without this. Aged out on the same
    /// clock as an idle offer, since a requester that walked away leaves
    /// nothing else to release the slot.
    partition_offer_builds: RefCell<HashMap<u64, u32>>,
    /// Partition groups refused a served transfer for want of a slot, in the
    /// order of their first refusal, each with the ticks since its last
    /// refused request. Free slots go to the front of this queue, and a group
    /// that stops asking ages out on the clock of an abandoned build.
    partition_transfer_waiters: RefCell<Vec<(u64, u32)>>,
    /// Bounds how long rotating reservations can leave a serving slot idle.
    partition_transfer_claim_deadline: Cell<Option<u64>>,
    /// Partition transfer requests that wait for their plan pin, keyed like
    /// `state_transfer_offers`. The tick answers each one. [`BTreeMap`], not
    /// `HashMap`: the tick answers in key order, so a replay stays
    /// deterministic.
    parked_partition_transfer_requests:
        RefCell<BTreeMap<(u64, TransferPeer), ParkedTransferRequest>>,

    /// See [`ServedSegmentCache`].
    served_segment_cache: RefCell<ServedSegmentCache>,

    /// Logins this node forwarded to the primary and is still waiting on, keyed
    /// by the `(nonce, client)` pair stamped into the `ForwardRegister` frame.
    /// Shard 0 only, since that is where the forward is issued and where the
    /// result routes back to. Entries are removed at exactly three points --
    /// result delivery, forward timeout, and a failed send -- so an abandoned
    /// login cannot leak one.
    ///
    /// The client id is part of the key rather than payload the ingest compares:
    /// an answer echoing a client the nonce was never parked for is then exactly
    /// as unroutable as one carrying an unknown nonce, and the miss leaves the
    /// legitimate entry parked instead of evicting it.
    register_forwards: RefCell<HashMap<(u128, u128), Sender<ForwardRegisterResultHeader>>>,

    /// Logouts this node forwarded to the primary and is still waiting on.
    logout_forwards: RefCell<HashMap<(u128, u128), Sender<ForwardLogoutResultHeader>>>,
    segment_delete_forwards: RefCell<HashMap<u128, PendingSegmentDelete>>,

    /// Monotonic source of forwarding nonces. Node-local: the
    /// nonce only has to distinguish this node's own in-flight forwards, across
    /// its restarts as well as within one boot. Seeded by
    /// [`boot_nonce`].
    forward_nonce: Cell<u64>,

    /// Channel senders to every shard, indexed by shard id.
    /// Includes a sender to self so that local routing goes through the
    /// same channel path as remote routing.
    ///
    /// [`validate_sender_ordering`] runs during construction so `senders[i]`
    /// is guaranteed to feed the shard whose `id == i`. Call sites can
    /// therefore index by `target_shard` without re-checking.
    senders: Vec<TaggedSender>,

    /// Shard count, from `senders.len()` at construction, and the partition
    /// placement over it.
    partition_shards: PartitionShards,

    /// Receiver end of this shard's inbox.  Peer shards (and self) send
    /// messages here via the corresponding sender.
    inbox: Receiver<ShardFrame>,

    /// Receiver end of this shard's reply lane: cross-shard client `Reply`
    /// forwards, split off the main inbox because their drops are terminal
    /// (no in-protocol retransmit) while a consensus burst can legitimately
    /// fill the main lane. Fed via [`TaggedSender::reply_sender`].
    reply_inbox: Receiver<ShardFrame>,

    /// Disk reads reserve this lane before I/O so ordinary frames cannot
    /// displace their results. Only the owner pump validates completions.
    poll_completions: poll::completion::PollCompletionLane,
    partition_io: partition_io::PartitionIoLane<SB>,
    /// Disk reads that answer peers, which the pump serves once they land.
    served_reads: served_reads::ServedReads,
    cooperative_events: Cell<usize>,
    deferred_polls: poll::deferred::DeferredPolls,

    /// Partition namespace -> owning shard lookup.
    shards_table: T,

    /// Stored for `init_partition` (simulator-only). Production materialises
    /// VSR replicas through `partition_helpers::build_partition_fresh`, which
    /// passes the topology + cluster id directly.
    partition_consensus: PartitionConsensusConfig<B>,

    /// Shard 0 coordinator, supplied at construction. Holds client placement
    /// state for replica and client delegation. `None` on non-zero shards
    /// and in single-shard tests that bypass the coordinator.
    coordinator: Option<Rc<crate::coordinator::ShardZeroCoordinator>>,

    /// Observability counters shared with the metrics registry. Boxed, as
    /// building a shard moves it through futures by value.
    metrics: Box<crate::metrics::ShardMetrics>,

    /// Late-bound `MetadataCommitTick` handler. `None` until reconciler
    /// wires it; pre-wire ticks drop with a metric bump.
    metadata_tick_handler: RefCell<Option<Rc<dyn Fn()>>>,

    /// Late-bound uploader of sealed segments. `None` on a shard without an
    /// object store, where every upload pass is a no-op. No boot path sets
    /// it, so uploads run only where a caller of
    /// [`Self::set_segment_uploader`] supplies one.
    segment_uploader: RefCell<Option<Rc<dyn partitions::SegmentUploader>>>,

    /// Upload results whose frame the inbox refused. The partition counts
    /// such an upload as in flight until it sees the result, so the next
    /// upload pass takes them from here.
    undelivered_segment_uploads: Rc<RefCell<Vec<FinishedSegmentUpload>>>,

    /// What holds an upload back on this shard: the slots and the read budget
    /// that its uploads share, and the wait of each partition whose upload
    /// failed. Boxed, so the futures that hold a shard by value stay small.
    upload_pacing: Box<RefCell<upload_pacing::UploadPacing>>,

    /// Late-bound deleter of the objects of removed segments. `None` on a
    /// shard without an object store, where every delete pass is a no-op. No
    /// boot path sets it, so deletes run only where a caller of
    /// [`Self::set_object_deleter`] supplies one.
    object_deleter: RefCell<Option<Rc<dyn partitions::ObjectDeleter>>>,

    /// Results of object-delete jobs whose frame the inbox refused. The
    /// partition counts such a job as in flight until it sees the result, so
    /// the next delete pass takes them from here.
    undelivered_object_deletes: Rc<RefCell<Vec<FinishedObjectDelete>>>,

    /// Late-bound reader of what the store holds of a partition incarnation,
    /// which rebuilds a lost segment chain. `None` on a shard without an
    /// object store, and before its node passes the store identity check.
    store_view_reader: RefCell<Option<Rc<dyn partitions::StoreViewReader>>>,

    /// Late-bound publisher of the manifests of tiered partitions. `None` on
    /// a shard without an object store, where every manifest pass is a no-op.
    manifest_publisher: RefCell<Option<Rc<dyn partitions::ManifestPublisher>>>,

    /// Results of manifest publishes whose frame the inbox refused. The
    /// partition counts such a publish as in flight until it sees the result,
    /// so the next manifest pass takes them from here.
    undelivered_manifest_publishes: Rc<RefCell<Vec<FinishedManifestPublish>>>,

    /// Late-bound verifier of the segments tiered partitions stored. `None`
    /// on a shard without an object store, and before its node passes the
    /// store identity check.
    segment_verifier: RefCell<Option<Rc<dyn partitions::SegmentVerifier>>>,

    /// Results of verify jobs whose frame the inbox refused. The partition
    /// counts such a job as in flight until it sees the result, so the next
    /// verify pass takes them from here.
    undelivered_segment_verifies: Rc<RefCell<Vec<FinishedSegmentVerify>>>,

    /// The verify jobs this shard runs, the partitions waiting for one, and
    /// the grant of its verifier.
    segment_verify_slots: RefCell<segment_verifies::VerifySlots>,

    /// The partitions whose changed manifest waits out
    /// [`partitions::MANIFEST_STORE_INTERVAL`], by namespace and incarnation.
    /// The pump's tick stages each one's pass once it passed, whether the
    /// shard paces the partition or not, and whether it sleeps.
    manifests_held: RefCell<BTreeSet<(IggyNamespace, u64)>>,

    /// The upload-first produce path of the partitions here that place their
    /// batches.
    fresh_writes: fresh_writes::FreshWrites,

    /// The sweep of the fresh objects of this replica, which its first shard
    /// runs.
    fresh_sweeps: fresh_sweeps::FreshSweeps,

    /// Late-bound writer of long-term segments. `None` on a shard without an
    /// object store, where every rewrite pass is a no-op.
    long_term_writer: RefCell<Option<Rc<dyn partitions::LongTermWriter>>>,

    /// Results of rewrites whose frame the inbox refused. The partition
    /// counts such a rewrite as in flight until it sees the result, so the
    /// next rewrite pass takes them from here.
    undelivered_segment_rewrites: Rc<RefCell<Vec<FinishedSegmentRewrite>>>,

    /// When the next rewrite pass over each placing partition here is due.
    rewrite_pacing: RefCell<rewrite_pacing::RewritePacing>,

    /// The reads of geo topic objects by the primaries of the partitions
    /// here.
    topic_object_checks: topic_object_checks::TopicObjectChecks,

    /// What the primaries of shadow partitions here know of their peers'
    /// manifests.
    peer_manifest_follows: peer_manifest_follows::PeerManifestFollows,

    /// The copies of the peers' segments that the primaries of shadow
    /// partitions here keep in the node's own store.
    peer_copies: peer_copies::PeerCopies,

    /// What this shard does with the consumer group positions of its geo
    /// and shadow partitions.
    geo_positions: geo_positions::ShardGeoPositions,
    /// The group offset stores whose replies wait for their positions.
    geo_commits: geo_commits::ShardGeoCommits,

    /// Late-bound stores of the geo peers, empty on a node without peers.
    /// See [`Self::set_peer_stores`].
    peer_stores: RefCell<Rc<peers::PeerStores<B>>>,
    /// Late-bound links to the geo peers that this cluster dials, empty on
    /// a node without peers. See [`Self::set_peer_links`].
    peer_links: RefCell<Rc<peer_links::PeerLinks>>,
    /// The batches that the link pulled for the linked shadow partitions
    /// here, until the pump proposes them.
    link_handovers: link_pulls::LinkHandovers,
    /// The holds that the peers keep on the `geo_link` partitions led here.
    link_holds: link_holds::LinkHolds,
    /// The merges of small long-term segments of the placing partitions
    /// here: the merger, the results the inbox refused, and when the shard
    /// looks for the next merge.
    long_term_merges: long_term_merges::ShardMerges,

    /// Request number of the last floor advance. An advance runs under the
    /// auto-commit client, which the partition does not deduplicate, so the
    /// number only tells two advances apart in a prepare.
    floor_advance_requests: Cell<u64>,

    /// The steps of the partition moves this shard takes part in.
    handovers: RefCell<handover::Handovers>,

    /// Reconciler → pump funnel. Borrow discipline: every push / drain
    /// runs without `.await` inside the borrow.
    reconcile_queue: RefCell<VecDeque<ReconcileOp<B, SB>>>,
    /// Namespaces the reconciler must check again for a local change that no
    /// metadata commit announces.
    reconcile_needed: RefCell<BTreeSet<IggyNamespace>>,
    shutting_down: Cell<bool>,
    /// How long a graceful stop waits for the checkpoints it serves to
    /// start. Zero serves none.
    stop_checkpoint_window: Cell<Duration>,

    /// Partition-plane frames that arrived before this shard's reconciler
    /// materialised the namespace (post-`CreateTopic` convergence window).
    /// Parked here instead of dropped -- there is no consensus retransmit
    /// driver in production yet -- and re-dispatched when the matching
    /// `ReconcileOp::InsertOwned` lands with the epoch they were stamped
    /// against. Bounded per namespace; a full buffer sheds via
    /// [`ParkOutcome::Overflow`] so the caller can still answer.
    ///
    /// An entry only drains when the namespace materialises or leaves committed
    /// metadata, so the reconciler reclaims the ones that will do neither -- see
    /// `partition_reconciler::reconcile_parked_frames`. Without that sweep a
    /// namespace whose build keeps failing would hold its frames for the process
    /// lifetime while every client waited out its read timeout.
    ///
    /// [`BTreeMap`], not `HashMap`: [`Self::parked_namespaces`] feeds the
    /// reconciler sweep, which answers frames in the order it walks them.
    /// `std::collections::HashMap` seeds its hasher per process, so iteration
    /// order would vary run to run for identical committed state, making the
    /// simulator's deny ordering unreproducible for a fixed seed -- the same
    /// hazard `router.rs` documents as its reason for `select_biased!`.
    pending_partition_frames: RefCell<BTreeMap<IggyNamespace, ParkEntry>>,

    /// Reads whose partition cannot serve them yet: one that this shard has
    /// not built, or a primary that still starts. Not part of [`ParkEntry`]:
    /// the reconciler drops an entry that holds no frame.
    held_reads: RefCell<poll::HeldReads>,

    /// Running sum of [`ParkEntry::bytes`], maintained at each mutation site.
    ///
    /// Recomputing per arriving frame is O(all parked frames). Footprints floor
    /// at [`MESSAGE_ALIGN`], so the budget admits 4096 entries: ~8.4M visits per
    /// admission, on the reactor thread inside the map's `borrow_mut`.
    parked_partition_bytes: Cell<usize>,

    /// Frames [`Self::redispatch_parked_frames`] handed back for the pump to
    /// deliver, in park order.
    ///
    /// Staging exists because re-dispatch runs inside the synchronous
    /// [`Self::apply_reconcile_ops`] while the plane is reachable only through
    /// an async path. A biased select arm takes one staged frame per pump
    /// iteration and ranks above the inbox, so a parked op reaches the plane
    /// ahead of a later op already sitting there. One-at-a-time delivery lets
    /// consensus ticks and commit broadcasts run between frames instead of
    /// stalling behind the whole bounded queue.
    redispatch_queue: RefCell<VecDeque<ParkedFrame>>,

    /// Frames of the metadata plane that arrived while a WAL trim of a
    /// checkpoint job was pending, in arrival order. See
    /// [`Self::defer_gated_metadata_frame`].
    gated_metadata_frames: RefCell<GatedMetadataFrames>,

    /// Set while the shard-wide budget is shedding for namespaces holding no
    /// park entry of their own, which have no [`ParkEntry::shed`] to warn once
    /// from. Cleared when the park map empties, so one episode warns once.
    shard_park_shedding: Cell<bool>,

    /// Set once a partition submit has waited out its budget and warned;
    /// cleared by the next reply that arrives. Gates the timeout warning to
    /// one line per stall episode (see [`Self::await_partition_submit`]).
    partition_submit_stalled: Cell<bool>,

    /// Live ceiling on prepares served per `RequestPrepares` round. Defaults
    /// to [`REPAIR_CHUNK_MAX`]; the server overrides it from
    /// `[cluster] repair_chunk_max` at bootstrap.
    repair_chunk_max: Cell<u64>,

    /// Live stalled-repair retry threshold in consensus ticks. Defaults to
    /// [`partitions::REPAIR_RETRY_TICKS`]; the server overrides it from
    /// `[cluster] repair_retry_interval` at bootstrap.
    repair_retry_ticks: Cell<u32>,

    /// Live repair sessions on this shard, republished by every partition sweep
    /// and incremented as sessions open, for
    /// [`PARTITION_REPAIRS_INFLIGHT_MAX`]. A tally rather than a scan because
    /// the arming funnel holds a `&mut` to one partition, which a scan over the
    /// plane would alias; one sweep stale at worst.
    partition_repairs_inflight: Cell<usize>,

    /// The pace of the view changes of this shard, in three parts. The first
    /// counts the partitions whose view change runs or whose primary transfer
    /// waits for its drain, whoever started it, for
    /// [`PARTITION_VIEW_CHANGES_INFLIGHT_MAX`]. Every partition sweep
    /// republishes it, and a handoff or a coordinator grant that starts a
    /// transfer adds one. The second counts the transfers started since the
    /// last tick, for [`PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX`]. The third
    /// queues the grants that wait for a later tick.
    partition_view_moves: RefCell<primary_rebalance::ViewMoves>,

    /// Live gap debounce in consensus ticks: how long a group holds a hole
    /// before the tick opens a repair session for it. Shared by both planes.
    /// Defaults to [`partitions::REPAIR_RETRY_TICKS`]; the server overrides it
    /// from `[cluster] repair_gap_debounce_interval` at bootstrap.
    repair_gap_debounce_ticks: Cell<u32>,

    /// Namespace the next partition sweep starts from: the first group the
    /// per-tick WALK budget turned away last pass, `None` to start at the front.
    ///
    /// The sweep visits namespaces in ascending order, so without a carried
    /// cursor the leading groups would spend the whole budget on every pass and
    /// the tail would never be reached. See [`rotate_sweep_to_cursor`].
    partition_walk_cursor: Cell<Option<IggyNamespace>>,
    /// Slot that the check for missed wake-ups tested last.
    partition_sleep_check_cursor: Cell<usize>,
    partition_missed_wakeup_warn: Cell<WarnPace>,
    primary_handoff: RefCell<primary_rebalance::PrimaryHandoff>,
    primary_declines: primary_rebalance::PrimaryDeclines,
    pump_overload: overload::PumpOverload,
    replication_replay_cursor: Cell<Option<(u64, u8)>>,
    /// Namespaces whose report to shard 0 changed, oldest first, each once:
    /// [`partitions::SentReport::queued`] marks the queued ones.
    partition_reports_queued: RefCell<VecDeque<IggyNamespace>>,
    /// Retractions of removed partitions, sent ahead of the queue above.
    partition_retractions: RefCell<VecDeque<PartitionStatusEntry>>,
    primary_rebalance: RefCell<primary_rebalance::PrimaryRebalance>,
    /// Serializes fresh metadata target probes so overlapping callers never overwrite each other's challenge.
    target_probe_lock: futures::lock::Mutex<()>,
    /// Shard 0 of the metadata primary: the placement steps it proposed.
    placement_coordinator: RefCell<placement_coordinator::PlacementCoordinator>,
    release_activation: RefCell<release_activation::ReleaseActivationCoordinator>,
    migration_seal: RefCell<migration_seal::MigrationSealCoordinator>,
    /// Shard 0: reports of the partitions this node leads, for metadata replies.
    partition_status_outbox: primary_rebalance::PartitionStatusOutbox,
    /// Shard 0: when stale directory reports were last dropped.
    partition_directory_retained_at: Cell<Option<Instant>>,
    /// Shard 0: where the next chunk of the directory sweep starts.
    partition_directory_retain_cursor: Cell<Option<u64>>,

    /// Consecutive metadata superblock write failures tolerated before the
    /// process fail-stops. Defaults to 0 (disabled) so the simulator and tests
    /// keep a wedged-but-fenced replica alive; the server arms it from
    /// `[cluster] superblock_wedged_fatal_timeout` at bootstrap.
    superblock_wedged_fatal_failures: Cell<u64>,

    /// Live `[partition] transfer_served_cache_bytes_max`: the byte budget for
    /// segment payloads this shard keeps resident to serve chunk requests.
    /// Defaults to [`SERVED_SEGMENT_CACHE_BYTES_DEFAULT`]; the server
    /// overrides it at bootstrap.
    served_segment_cache_bytes_max: Cell<u64>,

    /// Live `[partition] transfer_artifact_bytes_max`: the alloc ceiling for one
    /// RECEIVED artifact. Defaults to [`PARTITION_ARTIFACT_LEN_DEFAULT`];
    /// the server overrides it at bootstrap.
    partition_artifact_len_max: Cell<u64>,

    /// Live `[message_bus] max_message_size`. Bounds a served state chunk: a
    /// frame above this is rejected by the RECEIVING transport, which tears
    /// down the whole replica connection. Defaults to a value that leaves
    /// [`STATE_CHUNK_LEN`] usable; the server overrides it at bootstrap.
    bus_max_message_size: Cell<usize>,

    /// Consecutive metadata state-transfer rounds that made no progress.
    ///
    /// Deliberately NOT on [`MetadataTransferSession`]: three of the four
    /// arming sites mint a fresh session, so a per-session counter bounded
    /// nothing. Held here it survives the abandon -> repair -> re-arm cycle,
    /// and chunk arrival resets it (see
    /// [`IggyShard::note_metadata_transfer_progress`]) so scattered transient
    /// stalls cannot accumulate into abandoning a nearly-complete transfer.
    /// That reset also means it bounds only peers that serve no chunk, silent
    /// or refusing as busy: decode failures keep frames flowing, and are bounded
    /// separately by [`Self::metadata_transfer_decode_failures`].
    metadata_transfer_attempts: Cell<u32>,

    /// Consecutive stall rounds burned by the metadata repair session, against
    /// [`partitions::REPAIR_MAX_STALL_RETRIES`]. Bounds how long one quiet peer
    /// pins the commit walk.
    ///
    /// On the shard, not the session: rotation mints a fresh session, so a
    /// per-session counter would reset itself. Nothing on the rotation path may
    /// clear it either.
    ///
    /// Cleared only by [`Self::note_metadata_repair_walked`], which takes evidence
    /// attributable to the targeted peer. A repair prepare carries no sender and
    /// no nonce, so it restarts the stall clock only. Net effect: this bounds peers
    /// that go silent, serve unusable bytes, or terminate without closing the gap.
    /// It does not bound merely slow peers, whose chunks keep the clock from
    /// firing.
    ///
    /// Paired with the view the rounds were charged in, and spent per view. The
    /// merged-log arm refuses to re-arm once the budget is out, and the exhausting
    /// path leaves no session behind, so nothing would ever be superseded or walk:
    /// unfenced, one spent budget would refuse merged-log repair for every later
    /// view for the life of the process, and a replica that keeps winning
    /// elections would never repair again.
    metadata_repair_attempts: Cell<(u32, u32)>,

    /// Repaired metadata prepares dropped because their slot holds an entry
    /// with a different checksum, all of them, for the paced warning: reconcile
    /// is meant to remove a divergent entry before repair refills its slot, so
    /// a count that keeps growing names a slot repair can never fill.
    metadata_repair_conflicts: Cell<u64>,
    metadata_repair_conflict_warn: Cell<WarnPace>,

    /// Pacing of the incarnation-mismatch warning, per dropped frame's command
    /// discriminant (`Command` derives no `Hash`).
    incarnation_mismatch_warns: RefCell<HashMap<u8, WarnPace>>,
    /// One line for every group of this shard whose restart waits on silent voters.
    recovery_wait_warn: Cell<WarnPace>,
    /// Per group this node learns, the shard tick of the last `RequestStartView`
    /// it sent for a heartbeat. An entry goes once the learner follows the view.
    learner_start_view_requested_at: RefCell<HashMap<u64, u64>>,

    /// Shard ticks so far: the clock of every [`WarnPace`] and of the
    /// heartbeat grid.
    shard_ticks: Cell<u64>,
    /// Whether the metadata tick counted the current shard tick, so the
    /// partition tick does not count it again.
    metadata_ticked: Cell<bool>,
    /// The metadata replica was in storage recovery at the last metadata tick.
    metadata_storage_recovering: Cell<bool>,
    /// Bytes [`Self::parked_votes`] holds, against `MAX_PARKED_BYTES`.
    parked_vote_bytes: Cell<usize>,
    /// `DoViewChange`s refused only because their sender's boot was not
    /// registered yet, by group and member, replayed when the challenge they drew
    /// registers it. Votes retain the configuration in which sender binding ran.
    parked_votes: RefCell<BTreeMap<(u64, u8, u128), ParkedVote>>,
    /// Retirements of lost voters shard 0 decided and has not persisted yet.
    retirement_changes: Cell<RetirementChanges>,
    /// Nodes whose refused retirement this shard already logged.
    retirement_refusals_logged: Cell<u32>,
    /// The shard tick of the last Commit batch, so a debug build stops when a
    /// shard sends two Commit batches in one tick.
    last_commit_flush_tick: Cell<Option<u64>>,

    /// Commits owed to each peer node, sent at the end of the shard tick.
    commit_outbox: commit_batch::CommitOutbox,
    /// Replies owed to each peer node, sent at the end of the partition tick
    /// and at the start of the metadata tick.
    reply_outbox: commit_batch::ReplyOutbox,
    pending_metadata_reply: RefCell<Option<VsrAction>>,

    /// Decode failures charged against one snapshot generation, as
    /// `(snapshot_seq, failures)`. `None` until a pulled artifact set first
    /// fails to decode; cleared by a successful install. Past
    /// [`STATE_TRANSFER_MAX_DECODE_RETRIES`](consensus::STATE_TRANSFER_MAX_DECODE_RETRIES) the
    /// generation's descriptors are refused outright -- without that gate every repair round would
    /// re-pull the full snapshot just to fail the same way, since each pulled chunk legitimately
    /// resets [`Self::metadata_transfer_attempts`].
    metadata_transfer_decode_failures: Cell<Option<(u64, u32)>>,
}

/// The serving replica's `(view, commit_max)` for a descriptor.
///
/// Sampled per branch, always AFTER any offer build: the build force-flushes and
/// hashes a budgeted slice of the un-memoized segments (a first multi-GiB
/// serve takes several rounds to complete an offer at all) while
/// reading its `commit_op` post-flush, so a pre-build sample could advertise a
/// `commit_max` below the descriptor's own `commit_op`. Harmless on the receiver
/// (the values are only compared against its own locals) but it makes its gate
/// refuse, and refusals feed a backoff.
const fn serving_progress<B, SB>(partition: &IggyPartition<B, SB>) -> (u32, u64)
where
    B: MessageBus,
    SB: SuperblockStore,
{
    (
        partition.consensus().view(),
        partition.consensus().commit_max(),
    )
}

/// Whether a transfer descriptor comes from a replica that knows less than this
/// one. The serving view is compared against `log_view`, not `view`: a replica
/// that needs state transfer cannot join a view change, so its `view` runs ahead.
const fn transfer_offer_is_behind(
    serving_view: u32,
    serving_commit_max: u64,
    local_log_view: u32,
    local_commit_max: u64,
) -> bool {
    serving_view < local_log_view || serving_commit_max < local_commit_max
}

/// The next replica to try after a transfer against `failed_peer` failed.
///
/// Prefers the group's primary: it is the only replica that can pass the serving
/// side's primary gate, so rotating by ring index alone can spend a
/// full backoff round on a backup that must refuse -- and, worse, can land on a
/// phantom view-0 primary of an empty group. Falls back to the ring step of
/// [`next_repair_peer`], which also covers a cluster of two retrying the same peer.
///
/// `primary` is `None` when the group's primary is unknown, which also walks
/// the ring.
const fn next_transfer_peer(
    self_id: u8,
    failed_peer: u8,
    replica_count: u8,
    primary: Option<u8>,
) -> u8 {
    if self_id >= replica_count {
        return match primary {
            Some(primary) => primary,
            None => failed_peer,
        };
    }
    if let Some(primary) = primary
        && replica_count > 1
        && primary != self_id
        && primary != failed_peer
    {
        return primary;
    }
    next_repair_peer(self_id, failed_peer, replica_count)
}

/// The next replica to repair from after `failed_peer` could not serve: one
/// step around the ring, skipping this replica. A cluster of two has no
/// alternative and names the same peer back.
///
/// Never jumps back to the primary as [`next_transfer_peer`] does: any replica
/// holding the ops serves journal repair, and returning to the primary after
/// each backup alternates between two peers, so in a group of five the others
/// would never be asked.
///
/// `failed_peer` is bounded by `replica_count` at its ingress, which is what
/// keeps the `+ 1` here from wrapping a peer id of 255 onto replica 0.
const fn next_repair_peer(self_id: u8, failed_peer: u8, replica_count: u8) -> u8 {
    if replica_count <= 1 {
        return failed_peer;
    }
    let mut candidate = (failed_peer + 1) % replica_count;
    if candidate == self_id {
        candidate = (candidate + 1) % replica_count;
    }
    if candidate == self_id {
        failed_peer
    } else {
        candidate
    }
}

/// The replica to re-arm journal repair from after `failed_peer` spent its
/// stall budget, forgetting `failed_peer` as the primary this replica heard.
///
/// Steps around the ring ([`next_repair_peer`]) unless the primary hint is new
/// to the walk: forgetting the quiet peer moved it, or it names a primary the
/// group moved to after this replica's log view. Returning to the log view's
/// primary after each backup alternates between two peers.
fn next_stalled_repair_peer<B, P>(consensus: &VsrConsensus<B, P>, failed_peer: u8) -> u8
where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
{
    if consensus.is_learner() {
        return consensus
            .primary_hint()
            .unwrap_or_else(|| consensus.primary_index(consensus.view()));
    }
    let failed_was_hint = consensus.primary_hint() == Some(failed_peer);
    consensus.forget_primary(failed_peer);
    let self_id = consensus.replica();
    let log_view_primary = consensus.primary_index(consensus.log_view());
    consensus
        .primary_hint()
        .filter(|&primary| {
            primary != failed_peer
                && primary != self_id
                && (failed_was_hint || primary != log_view_primary)
        })
        .unwrap_or_else(|| next_repair_peer(self_id, failed_peer, consensus.replica_count()))
}

/// The primary to transfer from once journal repair stalled on the whole
/// ring, or `None` while the spent session rotates as before.
///
/// Called when a session spent its stall budget. The ring is spent once the
/// rotations since the last progress, with this session, reach the number of
/// other replicas. Only a rotation that opened a session counts. While the
/// primary hint holds still, each rotation steps one replica around the ring
/// ([`next_stalled_repair_peer`]), so a lap from the primary asks every other
/// replica once. That still counts sessions, not peers: when a rotation cannot
/// open its session, the detector re-arms against the primary and the walk
/// starts over without restarting the count.
///
/// Only the primary serves a partition transfer, so only a backup in `Normal`
/// that misses committed ops converts: a primary-elect repairs toward its
/// merged log, and a transfer carries no uncommitted suffix. A transfer stage,
/// a transfer session or a scheduled re-arm owns recovery already. A solo
/// group has no backup, so it never converts.
fn spent_repair_ring_transfer_peer<B, SB>(partition: &IggyPartition<B, SB>) -> Option<u8>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let consensus = partition.consensus();
    let other_replicas = u32::from(consensus.replica_count()) - u32::from(!consensus.is_learner());
    (partition.repair_rotations().saturating_add(1) >= other_replicas
        && consensus.is_normal_backup()
        && consensus.commit_min() < consensus.commit_max()
        && partition.transfer().is_none()
        && partition.transfer_rearm.is_none())
    .then(|| {
        consensus
            .primary_hint()
            .unwrap_or_else(|| consensus.primary_index(consensus.view()))
    })
}

/// Consecutive transient refusals before the re-arm starts logging at `error`,
/// and the interval it re-logs at afterwards. Sized so a peer that is briefly
/// behind stays quiet while a partition that never rejoins becomes loud.
const TRANSFER_REFUSALS_BEFORE_ESCALATION: u32 = 10;

/// Exponential re-arm backoff, scaled by the consecutive-failure count and
/// capped at 1024x the base so a long outage settles into a slow poll
/// instead of climbing forever.
fn transfer_rearm_backoff(base_ticks: u32, failures: u32) -> u32 {
    base_ticks.saturating_mul(1 << failures.min(10))
}

/// Split a handler's action list into `(local, wire)`. A failed superblock
/// persist must fence only the WIRE sends: the local actions -- pipeline
/// rebuild, commit walk -- flip no externally visible view state, and
/// dropping them can wedge the group permanently. Concretely,
/// `complete_view_change_as_primary` clears its pipeline before emitting
/// `RebuildPipeline`; dropping that rebuild leaves a primary that drops
/// every backup `PrepareOk` for the orphaned window as `UnknownPrepare`, and
/// once the persist heals (backoff ceiling ~1s) the probing backups adopt
/// this primary and stop escalating, so the 5s election that would rescue
/// the group never fires -- writes are accepted and never commit again. The
/// DVC quorum latch does not re-emit on retried DVCs, making the drop
/// permanent. A short persist hiccup must not be worse than a sustained
/// outage.
///
/// Partition-plane callers must route BOTH halves through BOTH dispatchers:
/// the partition `RebuildPipeline` executes in
/// `dispatch_partition_journal_actions` (its journal lives on the
/// partition), while `dispatch_vsr_actions` runs it only for the metadata
/// plane -- locals sent to one dispatcher alone silently skip the rebuild.
fn split_local_actions(actions: Vec<VsrAction>) -> (Vec<VsrAction>, Vec<VsrAction>) {
    actions.into_iter().partition(|action| {
        matches!(
            action,
            VsrAction::RebuildPipeline { .. }
                | VsrAction::CommitJournal
                | VsrAction::RetryLocalWrite { .. }
        )
    })
}

/// Routing verdict of [`IggyShard::park_if_unmaterialised`].
enum ParkOutcome<H> {
    /// Namespace is materialised (or the frame is not a partition op):
    /// process normally.
    Deliver(Message<H>),
    /// Frame was parked until the namespace materialises (or dropped on
    /// park overflow).
    Parked,
    /// Namespace is mid-teardown. Client requests must be denied with a
    /// transient status; replicated traffic still flows to the plane, whose
    /// own tombstone guards drop it.
    Tombstoned(Message<H>),
    /// Namespace is unmaterialised and its park buffer is at capacity. Client
    /// requests must be denied with a transient status: the frame is gone, and
    /// silence would leave a lockstep transport waiting out its response
    /// read-timeout. Replicated traffic is dropped and recovers through either
    /// retransmit or the same-view repair armed by a later commit heartbeat.
    Overflow(Message<H>),
}

/// A partition frame held until its namespace materialises.
///
/// `epoch` is the committed `created_revision` observed when the frame was
/// parked, or `None` when the namespace had no committed partition to read one
/// from. Delete + recreate recycles the slab keys, so the namespace alone cannot
/// distinguish incarnations: without this stamp a frame parked against the dead
/// incarnation would be drained into its replacement by `InsertOwned` and
/// served, because `serves_committed_incarnation` compares the committed
/// revision against the routing row - both of which describe the NEW
/// incarnation - and never the frame's provenance.
struct ParkedFrame {
    origin: Option<FrameOrigin>,
    epoch: Option<u64>,
    /// Reconciler passes survived, counting only a pass that ends a round over
    /// the work set. `reconcile_parked_frames` increments it and answers
    /// CLIENT REQUESTS past [`MAX_PARKED_PASSES`], in units the simulator's
    /// virtual clock controls. A pass that stops at its build cap does not
    /// count, because the builds it leaves are queued for the next pass.
    ///
    /// Never expires a replicated prepare: no client can retry it, and forcing
    /// the same-view repair backstop to recover a gap is worse than retaining
    /// the frame. Byte budgets bound those instead.
    ///
    /// Bounds RESIDENCY, not staleness. The SDK replays the identical request
    /// for the rest of its response timeout, so an absolute-offset
    /// `StoreConsumerOffset` rewinds the group on the replay anyway. What it
    /// buys: a buffer that cannot grow without limit, and a client that learns
    /// the outcome from a reply rather than a timeout.
    passes: u32,
    message: Message<GenericHeader>,
    /// Channel the committed reply travels back on, for a frame that arrived
    /// as a [`LifecycleFrame::PartitionSubmit`]. `None` for replicated
    /// prepares and for writes admitted without a waiter. Dropping the frame
    /// (expiry, teardown, shutdown) drops this, which wakes the awaiting
    /// dispatch with a receive error it maps to silence.
    reply: Option<Sender<Option<Message<GenericHeader>>>>,
    /// Revalidated at admission after the partition materializes.
    attachment: Option<ConsumerAttachment>,
}

impl ParkedVote {
    fn footprint(&self) -> usize {
        parked_footprint(self.message.as_slice().len())
    }
}

/// One staged frame classified for re-delivery.
///
/// `reply` is the submit channel the frame parked with, if any: it decides which
/// admission path the pump re-enters, since a submit's committed reply cannot be
/// routed by `header.client` (that field is the VSR consensus id).
struct RedispatchedFrame {
    message: MessageBag,
    provenance: ParkProvenance,
    reply: Option<Sender<Option<Message<GenericHeader>>>>,
    attachment: Option<ConsumerAttachment>,
}

/// Frames of the metadata plane that wait off the plane for the end of a WAL
/// trim, and the bytes that their buffers hold.
#[derive(Default)]
struct GatedMetadataFrames {
    frames: VecDeque<MessageBag>,
    bytes: usize,
}

/// What a frame keeps if it parks again after the pump re-delivers it, and the
/// replica link a partition `Prepare` arrived on, so redispatch binds its sender again.
///
/// Production prevents that race by ranking redispatch above inbox work and by
/// applying reconcile operations only on the pump. Carrying the original stamp
/// is defence in depth for off-pump staging such as simulator materialisation.
/// There, re-deriving on a second park could stamp the frame with a replacement
/// incarnation. `None` also stays `None`, since absence of a committed revision
/// is not evidence that the frame belongs to a prior incarnation.
#[derive(Clone, Copy)]
struct ParkProvenance {
    origin: Option<FrameOrigin>,
    epoch: Option<u64>,
    passes: u32,
}

/// One namespace's parked frames plus their running footprint.
///
/// Carried, not re-summed: `park_if_unmaterialised` reads it per arriving frame
/// over an entry up to [`MAX_PARKED_PER_NAMESPACE`] deep, so a rescan makes
/// admission quadratic in the depth it exists to bound.
#[derive(Default)]
struct ParkEntry {
    frames: Vec<ParkedFrame>,
    bytes: usize,
    /// Frames shed since the entry was created. Only the first warns.
    shed: u64,
}

impl ParkEntry {
    fn push(&mut self, frame: ParkedFrame) {
        self.bytes = self.bytes.saturating_add(frame.footprint());
        self.frames.push(frame);
    }

    /// Remove the selected frames, returning them and the footprint freed so the
    /// caller can debit the shard-wide total.
    fn extract(
        &mut self,
        predicate: impl FnMut(&mut ParkedFrame) -> bool,
    ) -> (Vec<ParkedFrame>, usize) {
        let taken: Vec<ParkedFrame> = self.frames.extract_if(.., predicate).collect();
        let freed: usize = taken.iter().map(ParkedFrame::footprint).sum();
        self.bytes = self.bytes.saturating_sub(freed);
        (taken, freed)
    }
}

/// Per-namespace ceiling on parked CLIENT REQUESTS.
///
/// Requests only, like the byte budgets: a header-only frame charges
/// [`MESSAGE_ALIGN`], so 128 of them is 512 KiB against a 4 MiB per-namespace
/// budget. Applied to prepares this would be the binding constraint for every
/// footprint under 32 KiB and would shed them long before any byte budget could,
/// which is the loss class the split exists to remove. A prepare is bounded by
/// [`MAX_PARKED_BYTES_PER_NAMESPACE`] instead: 1024 header-only frames.
const MAX_PARKED_PER_NAMESPACE: usize = 128;

/// Shard-wide ceiling on parked bytes, measured as resident footprint (see
/// [`parked_footprint`]).
///
/// The per-namespace cap counts frames, and `Message::into_generic` is a retag
/// rather than a copy, so each entry retains its whole buffer -- up to
/// `message_bus::framing::MAX_MESSAGE_SIZE` (64 MiB). Frames alone therefore
/// bound nothing useful: 128 × 64 MiB is 8 GiB for a single namespace, and
/// nothing capped the namespace count. This is the budget that actually bounds
/// residency, so a burst against many un-materialised namespaces sheds instead
/// of exhausting the host.
///
/// Deliberately well below `MAX_MESSAGE_SIZE`. Sized equal to it, one legal
/// max-size frame consumes the entire shard-wide budget and head-of-line-blocks
/// every other namespace's convergence window.
const MAX_PARKED_BYTES: usize = 16 * 1024 * 1024;

/// Byte budget of the metadata frames that wait for the end of a WAL trim.
/// The primary keeps sending while another backup acks, so one wait can
/// collect more than a pipeline of prepares. A frame past the budget is
/// dropped as a lost frame is: the primary sends a prepare again, and the
/// repair of this replica fetches what a repair stream lost.
const MAX_GATED_METADATA_FRAME_BYTES: usize = MAX_PARKED_BYTES;

/// Per-namespace ceiling on parked bytes, so one un-materialised namespace
/// cannot spend the whole shard's budget and shed everyone else's frames.
///
/// Applied only to an entry that already holds something. Sized against an
/// empty entry a larger frame could never park at all. For a prepare, shedding
/// also forces a later commit heartbeat to discover the gap and run same-view
/// repair. Shipped `message_bus.max_message_size` is 64 MiB, so an ordinary
/// batched append exceeds this. The waiver costs one convergence window of
/// shard budget and avoids unnecessary recovery work.
const MAX_PARKED_BYTES_PER_NAMESPACE: usize = MAX_PARKED_BYTES / 4;

/// Resident cost of parking a frame of `len` bytes.
///
/// A parked frame retains its whole [`server_common::iobuf`] buffer, which is
/// allocated at [`MESSAGE_ALIGN`] granularity, so a 256-byte frame occupies
/// 4 KiB. Charging the logical length instead under-counts RSS by up to 16x for
/// header-only frames, which would let an accounted 16 MiB grow to ~256 MiB
/// resident per shard.
const fn parked_footprint(len: usize) -> usize {
    len.next_multiple_of(MESSAGE_ALIGN)
}

/// Whether a repaired prepare belongs to the metadata group. An entry that a
/// metadata WAL holds from before the group id existed names group 0.
const fn claims_metadata_group(metadata_group: u64, header: &PrepareHeader) -> bool {
    header.group == metadata_group || (header.group == 0 && header.operation.is_metadata_plane())
}

/// Whether consecutive superblock write failures crossed the fail-stop bound.
/// `fatal_after == 0` disables the fail-stop.
const fn superblock_wedged(failures: u64, fatal_after: u64) -> bool {
    fatal_after != 0 && failures >= fatal_after
}

/// Reconciler passes that end a round over the work set, which a frame may
/// survive before it is answered rather than held.
///
/// Passes, not seconds, and deliberately not described in seconds: a pass fires
/// on the periodic interval, on a commit-tick wake OR for a due slice of the
/// reconciler's repair (four a second while a cycle runs), and a large work set
/// spreads one round over many passes, so the wall-clock window this maps to
/// spans orders of magnitude. `reconcile_periodic_interval` legally
/// reaches 30s, which would put four passes at 120s -- four times the SDK's
/// response read-timeout, so the client times out first and the bound stops
/// being the thing that answers it. Commit-tick wakes collapse it the other way,
/// to tens of milliseconds. It bounds residency in units the simulator's virtual
/// clock governs; it is not a latency guarantee.
///
/// TODO(krishna): derive this from `reconcile_periodic_interval` and the SDK
/// response timeout so the bound tracks the configured interval instead of
/// assuming one.
const MAX_PARKED_PASSES: u32 = 3;

/// Broadcast a `StartView` for the current view, answering a replica that
/// still heartbeats an older view (see `CommitOutcome::RespondStartView`).
async fn respond_start_view<B, P, J>(consensus: &VsrConsensus<B, P>)
where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
    J: JournalHandle,
    <J as JournalHandle>::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
{
    tracing::info!(
        view = consensus.view(),
        op = consensus.sequencer().current_sequence(),
        commit = consensus.commit_max(),
        namespace = consensus.group(),
        "answering stale-view heartbeat with StartView"
    );
    // Unsolicited, answering a stale-view heartbeat rather than a probe, so there is
    // no incarnation to echo; freshness comes from the receiver's view checks. Sent to
    // every backup, since a replica heartbeating an older view has peers that missed
    // the view change with it.
    let action = VsrAction::SendStartView {
        view: consensus.view(),
        op: consensus.sequencer().current_sequence(),
        commit: consensus.dvc_commit(),
        incarnation: 0,
        target: None,
        group: consensus.group(),
        // The headers, not just the frontier. Repair skips an op whose header is
        // already resident, so a peer holding a DIFFERENT entry at an op under
        // this commit point never learns of it from repair alone: it adopts the
        // commit point and applies what it already has.
        suffix: consensus.local_dvc_suffix().headers().to_vec(),
    };
    dispatch_vsr_actions::<B, P, J>(consensus, None, &[action]).await;
}

/// Rebuild the new primary's pipeline over `from_op..=to_op` from local journal
/// headers.
///
/// A gap means the caller started the view before its journal could serve the
/// merged log: a bug in the transition, not a data condition. Nothing is
/// truncated, because truncating to the last findable op discards ops committed
/// on a quorum and already acknowledged. The pipeline is left short, the commit
/// walk stalls at the gap, and repair fills it in.
fn rebuild_pipeline_entries<B, P>(
    consensus: &VsrConsensus<B, P>,
    self_id: u8,
    from_op: u64,
    to_op: u64,
    header_at: impl Fn(u64) -> Option<PrepareHeader>,
    local_ack: impl Fn(&PrepareHeader) -> bool,
) where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
{
    let mut gap_at = None;
    let entries: Vec<_> = (from_op..=to_op)
        .map_while(|op| {
            let header = header_at(op).or_else(|| {
                gap_at = Some(op);
                None
            })?;
            // Lift the monotonic timestamp floor to the rebuilt log so
            // post-view-change prepares cannot stamp below committed ones.
            consensus.observe_prepare_timestamp(header.timestamp);
            let mut entry = consensus::PipelineEntry::new(header);
            if local_ack(&header) {
                let _: usize = entry.add_ack(self_id);
            }
            Some(entry)
        })
        .collect();

    if let Some(missing_op) = gap_at {
        tracing::error!(
            replica = self_id,
            missing_op,
            range_start = from_op,
            range_end = to_op,
            rebuilt = entries.len(),
            "RebuildPipeline: journal gap at op {missing_op} while starting a view; leaving the \
             sequencer at {to_op} and stalling the commit walk. Truncating here would discard ops \
             the view change proved recoverable."
        );
    }

    consensus.with_pipeline_mut(|pipeline| {
        for entry in entries {
            pipeline.push(entry);
        }
    });
}

/// Snapshot this replica's uncommitted suffix into consensus, if the journal has
/// moved since the last snapshot.
///
/// Called before every handler that could start or join a view change: consensus
/// records its own `DoViewChange` there and has no journal to read. A stale
/// snapshot is never reused; consensus tags it with the journal's head, commit
/// point and mutation count, and falls back to an empty suffix rather than
/// nacking an op since acquired. The empty suffix is no safe vote either: from a
/// canonical sender it lets every lower-`log_view` copy of an op count as a nack,
/// so every vote must follow a refresh.
fn refresh_metadata_dvc_suffix<B, P, MJ>(consensus: &VsrConsensus<B, P>, journal: Option<&MJ>)
where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
    MJ: JournalHandle,
    <MJ as JournalHandle>::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
{
    if !consensus.local_dvc_suffix_stale() {
        return;
    }
    let op = consensus.sequencer().current_sequence();
    let commit = consensus.commit_max().min(op);
    let pending = adopted_view_headers(consensus);
    consensus.set_local_dvc_suffix(build_metadata_dvc_suffix(
        journal,
        commit,
        op,
        pending.as_ref().map(|pending| pending.headers.as_slice()),
        consensus.view_log_unproven_range(),
    ));
}

/// The adopted view's headers, when they describe a log this replica has NOT itself
/// decided.
///
/// Never the primary-elect's parked log: that is the proposal its own merge
/// produced, still being repaired toward, and it may contain ops a later view
/// truncated, so stitching it into its own `DoViewChange` would re-assert them.
///
/// A backup's parked log is the opposite: headers the view already decided and
/// announced, which this replica acknowledged and is repairing to hold. A later
/// view change drops the parked copy, so past it the retained one answers, for a
/// primary-elect too.
fn adopted_view_headers<B, P>(consensus: &VsrConsensus<B, P>) -> Option<consensus::MergedLog>
where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
{
    if consensus.is_primary_for_view(consensus.view()) {
        return consensus.adopted_view_log();
    }
    consensus
        .pending_view_log()
        .or_else(|| consensus.adopted_view_log())
}

/// Snapshot a partition's uncommitted suffix into its consensus.
///
/// Vote from retained headers, including the checkpoint prepare and later entries restored by WAL replay.
fn refresh_partition_dvc_suffix<B, SB>(partition: &partitions::IggyPartition<B, SB>)
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let consensus = partition.consensus();
    if !consensus.local_dvc_suffix_stale() {
        return;
    }
    let op = consensus.sequencer().current_sequence();
    let commit = consensus.commit_max().min(op);
    let journal = partition.log.journal();
    let pending = adopted_view_headers(consensus);
    // The window materialized once: probing `repair_header` per op is two linear
    // scans each, up to `DVC_HEADERS_MAX` of them, on every SVC/DVC arrival and
    // non-Normal tick, on the pump. The internal clamp only narrows this range.
    let head = op.max(
        pending
            .as_ref()
            .and_then(|pending| pending.headers.first())
            .map_or(0, |header| header.op),
    );
    let window = journal.inner.repair_headers_in(commit.max(1)..=head);
    let unproven = consensus.view_log_unproven_range();
    let unproven = if unproven.contains(&commit)
        && window
            .get(&commit)
            .is_some_and(|held| consensus.adopted_view_committed(held))
    {
        // The suffix starts at the commit point, so only later ops still need proof.
        let mut tail = commit..=*unproven.end();
        let _: Option<u64> = tail.next();
        tail
    } else {
        unproven
    };
    let suffix = build_dvc_suffix(
        commit,
        op,
        |entry_op| window.get(&entry_op).copied(),
        pending.as_ref().map(|pending| pending.headers.as_slice()),
        unproven,
    );
    consensus.set_local_dvc_suffix(suffix);
}

/// The suffix headers a `DoViewChange` or `StartView` carries, as raw bytes.
///
/// `size` is attacker-controlled, so it is clamped to what arrived; a short read
/// decodes as a malformed suffix and the DVC is dropped.
fn control_suffix_body<H>(msg: &Message<H>) -> &[u8]
where
    H: iggy_binary_protocol::ConsensusHeader,
{
    let slice = msg.as_slice();
    let start = size_of::<H>();
    let end = (msg.header().size() as usize).min(slice.len());
    if end <= start {
        return &[];
    }
    &slice[start..end]
}

/// Seal a control-message body. Zero for an empty body, which is the unsealed
/// sentinel every other integrity field in this protocol uses.
fn control_body_checksum(body: &[u8]) -> u128 {
    if body.is_empty() {
        return 0;
    }
    u128::from(iggy_common::calculate_checksum(body))
}

/// The body of a control frame, once it matches the checksum its header carries.
///
/// `None` means corruption in transit and the frame must be dropped whole: the
/// header numbers describe a body that did not arrive intact, so neither half is
/// trustworthy. This is what covers a body-carrying control message end to end.
///
/// Keyed on whether a body is present, NOT on whether `checksum_body` looks
/// sealed: skipping the check when that field reads zero makes the layer
/// bypassable by clearing the one field that decides whether anything is checked.
/// A frame legitimately carries no body (a sender with nothing uncommitted, a
/// probe-answer `StartView`), so emptiness is the only exemption. A non-empty body
/// always came from a sender that seals it, and a zero checksum there is corruption.
fn control_suffix_body_verified<H>(msg: &Message<H>, checksum_body: u128) -> Option<&[u8]>
where
    H: iggy_binary_protocol::ConsensusHeader,
{
    let body = control_suffix_body(msg);
    if body.is_empty() {
        // Nothing to verify. `checksum_body` is irrelevant either way.
        return Some(body);
    }
    if control_body_checksum(body) == checksum_body {
        Some(body)
    } else {
        None
    }
}

/// Lowest op of a primary-elect's merged log this replica can be held to.
///
/// The merged commit point is what the cluster committed, `commit_min` what this
/// replica applied. They diverge whenever this replica has not applied the merged
/// commit point: a hole in the local prefix, or plain apply lag. Taking the lower
/// keeps coverage, repair scope and the stall retry asking about the same ops.
fn merged_log_scan_floor(pending: &MergedLog, commit_min: u64) -> u64 {
    pending.commit_max.min(commit_min + 1).max(1)
}

/// The two floors on a merged-log coverage scan.
///
/// Named, not positional: both are `u64`, they sit next to each other, swapping
/// them compiles, and the partition site passes the same value for both.
#[derive(Debug, Clone, Copy)]
struct ScanFloor {
    /// Ops at or below this are gone AND already settled: compacted under a
    /// snapshot (metadata) or at or below the local commit point (partitions).
    /// Neither can diverge from the merged log and no repair puts the entry back,
    /// so demanding one parks the view change forever.
    repair_floor: u64,
    /// Highest op this replica has applied. See [`merged_log_scan_floor`].
    commit_min: u64,
}

impl ScanFloor {
    /// Lowest op the scan probes.
    fn opens_at(self, pending: &MergedLog) -> u64 {
        merged_log_scan_floor(pending, self.commit_min).max(self.repair_floor + 1)
    }
}

/// Replicas a primary-elect can ask for `op` while its merged log is parked.
///
/// Offered bodies first: those senders proved they hold the entry. A gap below
/// every sender's commit point has none, since a DVC suffix spans `commit..=op`
/// and says nothing underneath, so fall back to senders that committed the op.
/// They hold it or compacted it, and `RangeEvicted` says which.
///
/// Both planes: a partition primary-elect parks a merged log the same way.
fn view_repair_sources<B, P>(consensus: &VsrConsensus<B, P>, op: u64) -> Vec<u8>
where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
{
    let offered = consensus.pending_view_body_sources(op);
    if offered.is_empty() {
        consensus.pending_view_commit_sources(op)
    } else {
        offered
    }
}

/// Where a stalled repair session reopens its window.
///
/// A merged-log session reopens exactly where it was armed. Its floor is COVERAGE,
/// not the walk: `first_op_not_covered` reports ops whose journal entry is absent
/// or diverging, and an op can be applied (`commit_min` past it) while its entry is
/// gone. Raising the floor to `commit_min + 1` there skips the very op the scan
/// reported, and the view change parks on it forever.
///
/// A tail-repair session is the other way round. Its window IS the commit gap, so
/// ops the walk has since consumed must not be asked for again. `session.from_op`
/// still floors it, carrying the initial arm's snapshot clamp so no retry asks for
/// compacted ops.
fn stalled_repair_from_op(session_from_op: u64, commit_min: u64, repairing_view: bool) -> u64 {
    if repairing_view {
        session_from_op
    } else {
        session_from_op.max(commit_min + 1)
    }
}

/// Walk a merged-log source list one step past `avoid`, wrapping.
///
/// A ring, not a filter. The list is `log_view`-ordered and identical on every
/// call, so `find(|c| *c != avoid)` yields the head for every peer but the head
/// itself and a third sender is never reached.
///
/// `None` when the list is empty or `avoid` is its only entry.
fn next_view_repair_peer(sources: &[u8], avoid: Option<u8>) -> Option<u8> {
    let Some(avoid) = avoid else {
        return sources.first().copied();
    };
    let Some(index) = sources.iter().position(|candidate| *candidate == avoid) else {
        // The peer that stalled is not in this list at all (the DVC quorum moved
        // under it), so nothing has been tried yet from where we now stand.
        return sources.first().copied();
    };
    let next = sources[(index + 1) % sources.len()];
    if next == avoid { None } else { Some(next) }
}

/// The merged log's commit point while a view change is parked; the live frontier
/// otherwise.
fn pending_commit_max<B, P>(consensus: &VsrConsensus<B, P>) -> u64
where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
{
    consensus
        .with_pending_view_log(|pending| pending.commit_max)
        .unwrap_or_else(|| consensus.commit_max())
}

/// Whether a repaired prepare at `op` falls inside the range this replica is
/// currently repairing.
///
/// A parked log means two things depending on who parked it, and only one is a
/// repair window. The primary-elect parked the log its merge decided and repairs
/// toward exactly that range, so the range IS its scope, including ops at or
/// below `commit_min`: those are the headers inherited from senders behind the
/// canonical `log_view`, which the ordinary rule would reject and header repair
/// cannot walk back to. A backup's parked `StartView` suffix is only what its
/// ingest verifies bodies against, and its repair runs for the whole view, so
/// reading that range as a scope would discard every later op.
fn repair_op_in_scope(
    pending: Option<&MergedLog>,
    is_primary_elect: bool,
    commit_min: u64,
    op: u64,
) -> bool {
    pending
        .filter(|_| is_primary_elect)
        .map_or(op > commit_min, |pending| {
            (op >= merged_log_scan_floor(pending, commit_min) && op <= pending.op_head)
                || pending
                    .committed_elsewhere
                    .iter()
                    .any(|expected| expected.op == op)
        })
}

/// A fenced replica serves what it has proven: ops up to `fence_floor`, and above
/// it only entries the adopted view's log names, which `build_dvc_suffix` advertises.
fn fenced_serve_admits(fence_floor: Option<u64>, op: u64, vouched: impl FnOnce() -> bool) -> bool {
    fence_floor.is_none_or(|floor| op <= floor || vouched())
}

/// Ceiling on the op range a repair request may ask this replica to walk.
///
/// Only peers in this view may receive an uncommitted suffix. During view
/// change only its primary may receive it to repair its parked merged log.
/// An ordinary backup can accept an unnamed op as committed history.
///
/// Bounded by the local frontier all the same. `RequestPreparesHeader::validate`
/// accepts any `from_op <= to_op`, so `u64::MAX` is legal, and the metadata serve
/// path then walks op by op with no `.await` -- on a single-threaded shard pump
/// that ends the shard rather than merely serving slowly. Nothing above the
/// frontier is servable, so the clamp costs nothing.
fn repair_serve_ceiling<B, P>(
    request: &RequestPreparesHeader,
    consensus: &VsrConsensus<B, P>,
) -> u64
where
    B: MessageBus,
    P: Pipeline<Entry = consensus::PipelineEntry>,
{
    let suffix_allowed = request.view == consensus.view()
        && (consensus.is_normal() || request.replica == consensus.primary_index(consensus.view()));
    let ceiling = if suffix_allowed {
        consensus
            .commit_max()
            .max(consensus.sequencer().current_sequence())
    } else {
        consensus.commit_min()
    };
    request.to_op.min(ceiling)
}

/// Repair sessions the partition tick sweep will OPEN per pass.
///
/// The RATE half of the pair: it spreads the cost of OPENING sessions, while
/// [`PARTITION_REPAIRS_INFLIGHT_MAX`] bounds how many stand at once. One arm is
/// a `RequestPrepares` plus a repair stream the serving peer walks
/// synchronously, and a node-wide gap (a rejoin, a lossy link) makes every group
/// on this shard due in the same tick.
///
/// Over-cap groups stay due with their debounce satisfied and arm on a later
/// pass. No cursor: an armed group leaves the gap-stopped set for the life of
/// its session, so the queue drains in namespace order on its own, and letting
/// a deferred arm move the walk cursor would pull the walk's resume point
/// backwards.
const PARTITION_REPAIR_ARMS_PER_TICK_MAX: usize = 3;

/// Live repair sessions this shard will hold at once.
///
/// The concurrency ceiling the rate cap above is not: without it a node-wide
/// rejoin puts every group's stream in flight within `groups / arms` ticks, and
/// each one is a window the SERVING peer walks on its own pump, so the cost
/// lands on a node that has nothing wrong with it. Sized at twice
/// [`PARTITION_TRANSFERS_INFLIGHT_MAX`]: a repair streams journal
/// entries the peer already holds resident, where a transfer reads and hashes
/// whole segments, so more of them fit in the same serving budget.
///
/// Applied inside `maybe_request_partition_repair`, not at any one caller: the
/// four edge-triggered sites arm from frame handlers, and a node-wide view
/// change drives `on_start_view` for every group on the shard at once, which no
/// per-sweep budget can see. Over-cap groups stay gap-stopped with their
/// debounce satisfied, so they arm as sessions complete.
const PARTITION_REPAIRS_INFLIGHT_MAX: usize = 8;

/// Heartbeat votes the partition tick sweep lets its backups CAST per pass.
///
/// A node that dies takes the primary of every group it led, and the heartbeat
/// timers of those groups fire on a few ticks. Each vote that a peer joins
/// becomes a view change: two superblock writes per replica through the
/// partition I/O lane. A replica that waits `view_change_status_timeout` for
/// the writes of its peers votes for the next view, so more view changes than
/// the lane finishes in that time turn into a second round of them.
///
/// Only the vote of the heartbeat timeout is held, and its timer stays fired,
/// so the sweep asks again on every tick. A backup with a held vote still joins
/// the vote of a peer, so a group waits for the first of its backups to get a
/// turn, not for all of them.
const PARTITION_VIEW_CHANGE_VOTES_PER_TICK_MAX: usize = 4;

/// Groups in view change this shard holds before it casts no more heartbeat
/// votes.
///
/// The concurrency half of the pair: the rate cap above cannot see how fast
/// the I/O lane finishes view changes. View changes that a peer or a primary
/// transfer started count too. Primary transfers start only below a lower
/// limit and at the rate above, so failover votes keep room.
///
/// A view change stops counting once this replica votes to leave it
/// ([`consensus::VsrConsensus::view_change_in_flight`]). A group that lost
/// its quorum never ends its view change, so without that rule enough of them
/// would hold every heartbeat vote of the shard until their peers return.
const PARTITION_VIEW_CHANGES_INFLIGHT_MAX: usize = 128;

/// Commit walks the partition tick sweep will RUN per pass.
///
/// Same correlated-fan-out argument as the repair arm, and the walk is the
/// costlier half: `commit_journal` applies committed state and schedules
/// segment persistence.
///
/// The two caps together are what bound the tick: this one bounds how many
/// groups a sweep walks, [`partitions::COMMIT_WALK_OPS_MAX`] bounds how far
/// each walk goes (for every caller of `commit_journal`, not just this one),
/// and the product is the sweep's worst case. File jobs are bounded separately
/// by the partition I/O lane; commit walks over budget wait for the next tick.
///
/// Capping cannot starve a partition: the walk carries no debounce counter and
/// clears its own predicate (a walk either advances `commit_min` or fences the
/// partition), and [`rotate_sweep_to_cursor`] resumes the next sweep at the
/// first group this one turned away, so the eligible set drains in
/// `ceil(groups / cap)` ticks however many groups are owed at once.
const PARTITION_WALKS_PER_TICK_MAX: usize = 16;

/// Sleeping partitions that a release build tests per tick for a missed
/// wake-up. A shard with a million of them tests each one about every
/// twenty minutes.
const PARTITION_SLEEP_CHECKS_PER_TICK: usize = 8;

/// A primary's counters reach shard 0 at most once per interval: the metadata
/// probes and replies that carry them on run no more often.
const PARTITION_PLACEMENT_REPORT_INTERVAL_TICKS: u128 =
    primary_rebalance::PROBE_INTERVAL.as_millis() / CONSENSUS_TICK_INTERVAL.as_millis();

/// The smallest batch of queued reports sent per tick.
const PARTITION_PLACEMENT_REPORTS_PER_TICK_MIN: usize = 64;

/// The status of `partition` at `view` with its counters as they are now. No
/// node in sync makes it a retraction.
fn status_entry<B, SB>(
    namespace: IggyNamespace,
    partition: &IggyPartition<B, SB>,
    configuration_epoch: u64,
    view: u32,
    in_sync_nodes: u32,
) -> PartitionStatusEntry
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let stats = &partition.stats;
    PartitionStatusEntry {
        namespace: namespace.inner(),
        created_revision: partition.created_revision(),
        configuration_epoch,
        view,
        commit: partition.consensus().commit_min(),
        current_offset: stats.current_offset(),
        messages_count: stats.messages_count_inconsistent(),
        size_bytes: stats.size_bytes_inconsistent(),
        segments_count: stats.segments_count_inconsistent(),
        in_sync_nodes,
    }
}

/// Floor under the gap detector's debounce, in ticks.
///
/// The debounce reads `[cluster] repair_gap_debounce_interval`, and
/// `duration_to_ticks` floors that at one tick. One tick of lag is ordinary
/// pipelining, so without a floor of its own a shortened interval would arm
/// repair against a single reordered prepare.
///
/// Public because it bounds what that operator knob can do: gap recovery starts
/// after `max(repair_gap_debounce_interval, this)`, which the `[cluster]`
/// documentation states.
pub const REPAIR_GAP_DEBOUNCE_TICKS_MIN: u32 = 50;

/// What a tick driver reads off one consensus group to decide whether it is
/// gap-stopped. Split out so the guards, the debounce and the per-tick cap are
/// testable without a shard, a bus, or a journal.
///
/// Both planes fill it: `partition_gap_probe` off a live partition, and
/// `IggyShard::metadata_gap_probe` off the metadata plane's consensus and WAL.
///
/// The flags are independent readings of one instant, not states of one
/// machine, and the exhaustive predicate test below enumerates them as such, so
/// the lint's two-variant enums would only rename `true` and `false`.
#[expect(
    clippy::struct_excessive_bools,
    reason = "the flags are independent readings of one instant, not states of one machine"
)]
#[derive(Debug, Clone, Copy)]
struct GapProbe {
    normal: bool,
    transferring: bool,
    /// Whether a repair session, a transfer, or a scheduled transfer re-arm
    /// already owns this group's recovery. Arming a second one would race it,
    /// or defeat the re-arm's backoff as `arm_partition_transfer` documents.
    /// The re-arm shape is the partition plane's alone; metadata has no
    /// re-arm state, so its probe reads the other two.
    recovery_owned: bool,
    commit_min: u64,
    commit_max: u64,
    /// Whether `commit_min + 1` is resident in the local journal.
    ///
    /// Read only when the guards above already hold, and `false` otherwise:
    /// both predicates test the lag first, so a probe that fails it is
    /// answered without touching the journal at all. See
    /// [`partition_gap_probe`].
    next_op_resident: bool,
    /// Whether this replica adopted suffix headers above `commit_max` whose
    /// bodies never arrived. Its own recovery shape, disjoint from the lag
    /// below the frontier: the group cannot gather quorum for that suffix until
    /// the bodies land, and the only other site that notices is the single
    /// `on_start_view` edge that adopted them. See [`partition_missing_suffix_through`].
    ///
    /// A metadata probe reads only the op a view-log proof waits on above
    /// `commit_max`. The walk refuses the unproven log and a replicated prepare
    /// never re-runs the proof, so once the window armed at `StartView`
    /// adoption closes below that op, a replica with no lag has no other site
    /// to arm its repair.
    missing_suffix: bool,
}

/// Whether this replica holds committed ops it cannot walk to, because the op
/// one past its commit frontier is missing from its journal.
///
/// The journal-hole half is not redundant: a follower advances `commit_max`
/// from every prepare header in `replicate_preflight`, so `commit_min <
/// commit_max` is transiently true on every healthy pipelined tick and a bare
/// lag test would arm repair against ordinary traffic.
const fn group_is_gap_stopped(probe: &GapProbe) -> bool {
    if !probe.normal || probe.transferring || probe.recovery_owned {
        return false;
    }
    // The lag decides first, and a walkable lag wins outright. A replica that
    // is BOTH short of a suffix and behind its own frontier would otherwise arm
    // over `(commit_min, head]` -- refetching a committed prefix it already
    // holds resident -- and would claim this predicate and the walk at once.
    // The walk closes the lag within a tick or two (the suffix cannot commit
    // meanwhile, so `commit_max` stands still), and the suffix arms on the pass
    // after that.
    if probe.commit_min < probe.commit_max {
        return !probe.next_op_resident;
    }
    probe.missing_suffix
}

/// The gap predicate's disjoint sibling, not its complement: everything the
/// walk needs is resident, it just never ran (a heartbeat carrying a known
/// commit is `Accepted`, and an idle group offers no other edge).
///
/// The two split on `next_op_resident` while a lag stands, and
/// [`group_is_gap_stopped`] defers to that split even for a missing suffix,
/// so they cannot both hold. Both are false whenever a shared guard fails. Not
/// gated on `recovery_owned`: repair fetches bodies without walking them, so
/// gating parks the walk all session.
const fn group_is_walk_stalled(probe: &GapProbe) -> bool {
    probe.normal
        && !probe.transferring
        && probe.commit_min < probe.commit_max
        && probe.next_op_resident
}

/// What the debounce says about one group on one tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GapArm {
    /// Not gap-stopped, or gap-stopped for less than the debounce.
    NotDue,
    /// Due, but this sweep's arm budget is spent. The debounce stays satisfied,
    /// so the group is due again on the next pass rather than serving a fresh
    /// interval. It moves no cursor: the sweep resumes where the WALK budget
    /// ran out, and arms drain their own queue as sessions open.
    ///
    /// Partition-plane only. The metadata driver holds one group per node, so
    /// it always passes a budget and never sees this.
    Deferred,
    /// Open a repair session now.
    Arm,
}

/// Count one tick against `gap_ticks` and answer whether this group may arm
/// repair now.
///
/// Level-triggered, because every edge-triggered arming site is starvable, on
/// both planes: the commit-heartbeat backstop fires only on
/// `CommitOutcome::Advanced`, and under sustained traffic the prepares consume
/// the advance in preflight before the gap check drops them, so the heartbeat
/// lands as `Accepted` and the gap wedges until an unrelated view change.
///
/// `budget_available` is the partition sweep's per-tick arm rate; the
/// live-session ceiling is applied by `maybe_request_partition_repair`, which
/// every partition arming site funnels through. A refused arm keeps its
/// debounce satisfied rather than starting over, so the group arms on the next
/// pass with a slot free.
///
/// Spending the count is the arm function's job, not this one's, and it resets
/// `gap_ticks` for EVERY arming site rather than only the tick: an edge-armed
/// repair that completes before the next tick would otherwise leave the count
/// saturated and hand the next gap an arm on its first tick. Metadata's twin of
/// that reset lives in `maybe_request_metadata_repair`.
const fn drive_group_gap_debounce(
    probe: &GapProbe,
    gap_ticks: &mut u32,
    debounce_ticks: u32,
    budget_available: bool,
) -> GapArm {
    if !group_is_gap_stopped(probe) {
        *gap_ticks = 0;
        return GapArm::NotDue;
    }
    let debounce_ticks = if debounce_ticks < REPAIR_GAP_DEBOUNCE_TICKS_MIN {
        REPAIR_GAP_DEBOUNCE_TICKS_MIN
    } else {
        debounce_ticks
    };
    *gap_ticks = gap_ticks.saturating_add(1);
    if *gap_ticks < debounce_ticks {
        return GapArm::NotDue;
    }
    if budget_available {
        GapArm::Arm
    } else {
        GapArm::Deferred
    }
}

/// The peer a gap-stopped replica asks for repair, or `None` when there is
/// nobody to ask.
///
/// The primary, except when this replica IS the primary: no site re-drives a
/// settled primary's own hole, so leaving it to warn wedges the group, and the
/// next op to commit walks `advance_commit_min` into its sequential assert. Any
/// replica in `Normal` or `ViewChange` serves `RequestPrepares`, and a
/// gap-stopped replica's window is its COMMITTED prefix, which every peer that
/// holds those ops holds identically.
///
/// Positional, not liveness-aware. A dead pick is corrected by the stall
/// budget on either plane, which drops the session and rotates one step further
/// around the ring rather than re-requesting from it forever.
///
/// Shared by both planes so the rule cannot drift: the partition sweep and
/// `tick_metadata` arm off the same predicate and owe the same answer.
const fn gap_repair_peer(self_id: u8, replica_count: u8, primary: Option<u8>) -> Option<u8> {
    // A learner holds no member index and repairs only from the primary.
    if self_id >= replica_count {
        return primary;
    }
    let peer = match primary {
        Some(primary) if primary != self_id => primary,
        _ => next_transfer_peer(self_id, self_id, replica_count, primary),
    };
    // A solo group (or a ring with nobody else live to name) rotates back to
    // self, which no session can be opened against.
    if peer == self_id { None } else { Some(peer) }
}

/// Whether a standing metadata repair session should be closed at the top of
/// the tick: its window is walked, the view that decided that window has
/// moved, or this replica has left the status the session belongs to.
///
/// `repairing_view` is the primary-elect repairing toward its merged log, the
/// one session that runs outside `Normal`. Pinned by
/// `metadata_repair_session_tests`.
const fn metadata_repair_superseded(
    session: &MetadataRepairSession,
    commit_min: u64,
    view: u32,
    normal: bool,
    repairing_view: bool,
) -> bool {
    commit_min >= session.to_op || session.view != view || !(normal || repairing_view)
}

/// Whether a walked `RepairDone` should pull the next chunk of the window.
///
/// `served_through` is the terminator's own op. Chunk progress, not this
/// walk's: `tick_metadata` walks the same journal, so it can consume a chunk
/// between the chunk's last prepare and its terminator, and requiring
/// `commit_min` to move HERE idles the session a full retry interval on every
/// such landing.
const fn repair_chunk_walked(before: u64, commit_min: u64, served_through: u64) -> bool {
    commit_min > before || commit_min >= served_through
}

/// Rotate a sweep's namespace snapshot so it resumes at `cursor`.
///
/// The per-tick caps are what make this necessary: the snapshot is in ascending
/// namespace order, so a shard whose leading groups stay eligible would spend
/// the whole budget on them every pass and never reach the tail. `cursor` names
/// the first group a cap turned away last pass, so every eligible group is
/// served within `ceil(groups / cap)` sweeps.
///
/// A cursor whose namespace was removed meanwhile resumes at its successor, and
/// one past the last namespace wraps to the front. `None` means the previous
/// sweep turned nobody away.
fn rotate_sweep_to_cursor(namespaces: &mut [IggyNamespace], cursor: Option<IggyNamespace>) {
    let Some(cursor) = cursor else {
        return;
    };
    debug_assert!(
        namespaces.is_sorted(),
        "the sweep snapshot must be in namespace order for the cursor to resume in it",
    );
    // `partition_point` answers in `0..=len`, and `rotate_left(len)` is the
    // no-op that wraps a cursor past the last namespace back to the front.
    namespaces.rotate_left(namespaces.partition_point(|namespace| *namespace < cursor));
}

fn partition_repair_fetch_to_op(
    commit_min: u64,
    commit_max: u64,
    missing_suffix: Option<u64>,
) -> Option<u64> {
    (commit_min < commit_max || missing_suffix.is_some())
        .then(|| missing_suffix.unwrap_or(commit_max))
}

/// Start of the next chunk to pull after a `RepairDone`, or `None` when the
/// held run did not reach the chunk just requested (the stall retry owns the
/// remainder) or already stands at the session's fetch ceiling. The sweep
/// closes such a session, because `fetch_to_op` never sits below
/// `commit_to_op`.
///
/// A session can outlive its last fetchable op until that close, and
/// `from_op > to_op` fails `RequestPreparesHeader::validate` on the serving
/// peer, which drops the frame as unparsable.
fn partition_repair_next_chunk(
    requested_from: Option<u64>,
    held_through: u64,
    fetch_to_op: u64,
) -> Option<u64> {
    (requested_from.is_none_or(|from_op| held_through >= from_op) && held_through < fetch_to_op)
        .then_some(held_through + 1)
}

/// Whether the stall sweep re-requests a session's remaining window this tick.
/// A session whose held entries a proof just dropped has nothing in flight for
/// the cut window, so waiting out the retry timer only stalls the fenced
/// replica's catch-up.
const fn partition_repair_retry_due(
    requested_from: Option<u64>,
    idle_ticks: u32,
    retry_ticks: u32,
) -> bool {
    requested_from.is_none() || idle_ticks >= retry_ticks
}

/// Highest adopted suffix op whose bodies are not all present above `commit_max`.
///
/// The shape `maybe_request_partition_repair` widens its window for, read here
/// so the sweep's detector and the arm agree by construction. A backup that
/// adopted a `StartView` withholds its ack for those ops until the body is
/// journaled, and the primary's retransmit is dropped by the backup gap check
/// because adoption already advanced the sequencer to the head: nothing else
/// delivers them, and the group wedges one op below its head.
///
/// Ordered cheapest-first, because it runs per group per tick: no suffix at all
/// is one comparison, and a suffix nobody adopted is one `Option` check. Only a
/// group that has both pays the header-vec walk. Later live prepares can raise
/// the sequencer without extending the adopted canonical header list.
fn partition_missing_suffix_through<B, SB>(partition: &IggyPartition<B, SB>) -> Option<u64>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let consensus = partition.consensus();
    let commit_max = consensus.commit_max();
    let head = consensus.sequencer().current_sequence();
    if head <= commit_max {
        return None;
    }
    let adopted_head = consensus
        .with_pending_view_log(|pending| adopted_suffix_head(pending, commit_max, head))
        .flatten()?;
    (!partition
        .log
        .journal()
        .inner
        .repaired_window_shape(commit_max, adopted_head)
        .complete)
        .then_some(adopted_head)
}

fn adopted_suffix_head(pending: &MergedLog, commit_max: u64, current_head: u64) -> Option<u64> {
    let adopted_head = pending.op_head.min(current_head);
    (adopted_head > commit_max && pending_covers_suffix(pending, commit_max, adopted_head))
        .then_some(adopted_head)
}

/// Read the gap probe off a live partition.
fn partition_gap_probe<B, SB>(partition: &IggyPartition<B, SB>) -> GapProbe
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let consensus = partition.consensus();
    let commit_min = consensus.commit_min();
    let commit_max = consensus.commit_max();
    let recovery_owned = partition.transfer().is_some()
        || partition.transfer_rearm.is_some()
        || partition.repair().is_some();
    let normal = consensus.is_normal();
    let transferring = consensus.is_transferring();
    // Residency last, and only once the guards both predicates share already
    // hold. This runs for every group that a tick visits, and the
    // caught-up steady state (`commit_min == commit_max`) would otherwise pay
    // a journal lookup whose answer both predicates discard.
    //
    // A proof waiting on a body makes the resident op unwalkable, as in
    // `metadata_gap_probe`: `commit_journal` refuses an unproven view log.
    let next_op_resident = normal
        && !transferring
        && commit_min < commit_max
        && consensus.view_log_repair_op().is_none()
        && partition
            .log
            .journal()
            .inner
            .holds_op(commit_min.saturating_add(1))
        // The fenced commit walk cannot reach a hole above the next op, so only
        // repair fills it.
        && partition.view_fence_hole().is_none();
    // Same discipline, one guard deeper: the suffix test walks the header vec,
    // so it runs only for a group that HAS an unfinished suffix and already
    // owes nothing else.
    let missing_suffix = normal
        && !transferring
        && !recovery_owned
        && partition_missing_suffix_through(partition).is_some();
    GapProbe {
        normal,
        transferring,
        recovery_owned,
        commit_min,
        commit_max,
        next_op_resident,
        missing_suffix,
    }
}

/// Whether the parked `StartView` log names every op in the uncommitted
/// suffix `(commit_max, head]`, in descending order. Only this canonical list
/// makes fetching bodies above the commit point safe.
fn pending_covers_suffix(pending: &MergedLog, commit_max: u64, head: u64) -> bool {
    if head <= commit_max || pending.commit_max > commit_max || pending.op_head != head {
        return false;
    }
    // Live commits can advance inside an adopted suffix. Its remaining
    // canonical headers still authorize repair above the new commit point.
    let mut expected = head;
    for header in pending
        .headers
        .iter()
        .filter(|header| header.op > commit_max)
    {
        if header.op != expected {
            return false;
        }
        expected -= 1;
    }
    expected == commit_max
}

/// Read this replica's uncommitted suffix out of the metadata journal, for the
/// window `commit..=op`.
///
/// The nack bit is load-bearing, and is set only where absence *proves* this
/// replica never prepared the op:
/// * Above the commit point, a missing header is proof: the WAL refuses to boot
///   on interior corruption, so a hole in a journal that opened never arrived.
/// * At or below it, a checkpoint may have compacted the header away. Those slots
///   go out blank and un-nacked, read as "no information" rather than licence to
///   truncate an op this replica considers committed.
///
/// Deriving the suffix on demand is also why it needs no durable record: the
/// merged log is in memory and bodies are fetched whole, so the WAL is the only
/// thing that ever backs a nack and recomputing after a restart gives the same
/// answer. A torn tail is the one exception, and it changes the answer correctly:
/// recovery truncates the incomplete append, which fsyncs before the ack, so no
/// replication quorum could have counted it.
fn build_metadata_dvc_suffix<J>(
    journal: Option<&J>,
    commit: u64,
    op: u64,
    view_headers: Option<&[PrepareHeader]>,
    unproven: RangeInclusive<u64>,
) -> DvcSuffix
where
    J: JournalHandle,
    <J as JournalHandle>::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
{
    let Some(journal) = journal else {
        return DvcSuffix::empty();
    };
    let handle = journal.handle();
    build_dvc_suffix(
        commit,
        op,
        |entry_op| {
            usize::try_from(entry_op)
                .ok()
                .and_then(|slot| handle.header(slot))
                .map(|header| *header)
        },
        view_headers,
        unproven,
    )
}

/// Plane-independent core of the suffix read. `header_at` answers "do I hold
/// this op, and what is its header".
fn build_dvc_suffix(
    commit: u64,
    op: u64,
    header_at: impl Fn(u64) -> Option<PrepareHeader>,
    view_headers: Option<&[PrepareHeader]>,
    unproven: RangeInclusive<u64>,
) -> DvcSuffix {
    // Stitch the adopted view's headers over the journal, high-to-low.
    //
    // Reading the journal alone is only correct for a replica whose journal IS its
    // log. A backup that adopted a `StartView` is header-poor by design: the suffix
    // went to `pending_view_log` and the bodies are still being repaired, so the
    // journal holds nothing at those ops and would report blanks. The stitched
    // headers name the ops the view decided instead, and at the commit point a
    // blank would leave the op undecidable unless another sender describes it.
    // Above the commit point a stitched header without its body counts as a nack
    // (`tally_op`). A blank with a different resident prepare would abstain instead;
    // the adopted header proves which entry this replica cannot serve.
    //
    // The head rises to the view's head too, so a later view change cannot let the
    // op backtrack below what this replica already acknowledged.
    let view_head = view_headers
        .and_then(<[PrepareHeader]>::first)
        .map_or(0, |header| header.op);
    let op = op.max(view_head);
    if op == 0 {
        return DvcSuffix::empty();
    }
    // Window runs from the commit point up, floored at 1 because ops are 1-based.
    // That floor is a scan bound only: the lines below can raise it above the
    // commit point, so no reader may read it back as one. See `merge_commit_max`.
    let mut low = commit.max(1);
    if low > op {
        return DvcSuffix::empty();
    }
    if op - low + 1 > DVC_HEADERS_MAX as u64 {
        // Defensive: every plane's `prepare_queue_depth` is capped below
        // `DVC_HEADERS_MAX` so `op - commit` cannot reach this. If it does, the
        // clamped-away ops go out described by nobody. That is no abstention:
        // from a canonical sender it lets every lower-`log_view` copy of such an
        // op count as a nack. Keep the highest entries, whose fate the view
        // change decides, and log it rather than shipping a different window.
        let clamped = op - DVC_HEADERS_MAX as u64 + 1;
        tracing::warn!(
            commit,
            op,
            window_from = clamped,
            "uncommitted suffix wider than {DVC_HEADERS_MAX} entries; truncating the DVC window \
             from below. Ops {}..={} are now undecidable and will stall the view change",
            commit + 1,
            clamped - 1
        );
        low = clamped;
    }

    let len = usize::try_from(op - low + 1).unwrap_or(DVC_HEADERS_MAX);
    let mut suffix_headers = Vec::with_capacity(len);
    let mut nack_bitset = 0u128;
    let mut present_bitset = 0u128;
    for (index, entry_op) in (low..=op).rev().enumerate() {
        let resident = header_at(entry_op);
        if let Some(header) = resident.filter(|_| !unproven.contains(&entry_op)) {
            suffix_headers.push(header);
            // A header in the index means the entry is in the WAL at a known
            // offset, the same condition `on_request_prepares` serves from.
            present_bitset |= 1u128 << index;
        } else if let Some(header) = view_headers
            .and_then(|headers| view_header_at(headers, entry_op))
            .filter(|view| {
                // Above the commit point the merge reads a header without a body
                // as "never journaled", a nack. Over this replica's own unproven
                // copy of the view's entry that is false: it may have acked the
                // copy before a restart or a state transfer left it unproven. A
                // different prepare held here is no copy of the view's entry.
                entry_op <= commit
                    || !resident.is_some_and(|held| header_is_view_entry(&held, view))
            })
        {
            // No present bit: this replica cannot serve the body yet.
            suffix_headers.push(*header);
        } else {
            suffix_headers.push(dvc_blank(entry_op));
            if entry_op > commit && resident.is_none() {
                nack_bitset |= 1u128 << index;
            } else if entry_op <= commit {
                // The commit point, the one slot that goes out blank AND
                // un-nacked. The merge scans it and may not discard it, so a
                // sender is asking the new primary to take the header from
                // someone else; if every sender in the quorum does that, the
                // op is undecidable and the view never starts.
                //
                // Every compaction path is supposed to leave this header behind
                // (the metadata checkpoint drain stops one op short, a
                // partition serves it from the evicted ring), so reaching here
                // means a replica whose log genuinely starts above its own
                // commit point: a state-transfer receiver that jumped its
                // commit floor to a snapshot whose prepares it never held.
                tracing::warn!(
                    op = entry_op,
                    commit,
                    "no header at this replica's commit point; the DVC reports it blank and \
                     cannot nack it, so the view change stalls unless a peer supplies it"
                );
            }
        }
    }
    DvcSuffix::new(suffix_headers, nack_bitset, present_bitset)
}

/// An applied op whose history the view contradicts, or `None` when the view
/// extends what this replica applied.
///
/// Truncation stops above the applied floor, so a contradiction at or below it
/// is not repairable in place: the WAL refuses the view's next prepare because it
/// names a parent this replica never wrote, and that refusal used to stop the
/// node. Checked two ways, because the journal evicts applied headers:
/// * a canonical header at or below the floor against the local checksum there,
/// * the canonical header just above the floor, whose `parent` names the
///   checksum the view holds at the floor.
///
/// An unsealed checksum on either side is not evidence, as in
/// [`header_is_view_entry`].
fn applied_history_divergence(
    pending: &MergedLog,
    applied_floor: u64,
    checksum_at: impl Fn(u64) -> Option<u128>,
) -> Option<u64> {
    let contradicts = |op: u64, canonical: u128| {
        checksum_at(op).is_some_and(|local| {
            local != CHECKSUM_UNSEALED && canonical != CHECKSUM_UNSEALED && local != canonical
        })
    };
    pending.headers.iter().find_map(|canonical| {
        if canonical.op <= applied_floor {
            contradicts(canonical.op, canonical.checksum).then_some(canonical.op)
        } else if applied_floor > 0 && applied_floor.checked_add(1) == Some(canonical.op) {
            contradicts(applied_floor, canonical.parent).then_some(applied_floor)
        } else {
            None
        }
    })
}

/// The highest applied op below `diverged_op` whose history the view confirms,
/// or `None` when no header the view carries vouches for one.
///
/// Checksums chain through `parent`, so a match at an op confirms every op
/// below it. The pending headers run newest first and the divergence check
/// reports the newest contradiction, which can sit above older ones this
/// replica also applied, so ops at and above it never count. Checked the same
/// two ways as [`applied_history_divergence`].
fn applied_history_agreement(
    pending: &MergedLog,
    applied_floor: u64,
    diverged_op: u64,
    checksum_at: impl Fn(u64) -> Option<u128>,
) -> Option<u64> {
    let confirms = |op: u64, canonical: u128| {
        op <= applied_floor
            && op < diverged_op
            && canonical != CHECKSUM_UNSEALED
            && checksum_at(op).is_some_and(|local| local == canonical)
    };
    pending
        .headers
        .iter()
        .filter_map(|canonical| {
            let direct = confirms(canonical.op, canonical.checksum).then_some(canonical.op);
            let via_parent = canonical
                .op
                .checked_sub(1)
                .filter(|&parent_op| confirms(parent_op, canonical.parent));
            direct.max(via_parent)
        })
        .max()
}

/// [`applied_history_divergence`] against this partition's journal and WAL,
/// paired with the [`applied_history_agreement`] below it.
fn partition_applied_divergence<B, SB>(
    partition: &IggyPartition<B, SB>,
    pending: &MergedLog,
) -> Option<(u64, Option<u64>)>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let applied_floor = partition.consensus().commit_min();
    // The repair ring too: a `StartView` the consensus refused on an evicted
    // header must still find the op it contradicted here.
    let checksum_at = |op| {
        partition
            .applied_header(op)
            .map(|header| header.checksum)
            .or_else(|| partition.wal_checksum(op))
    };
    let diverged_op = applied_history_divergence(pending, applied_floor, checksum_at)?;
    let agreed_op = applied_history_agreement(pending, applied_floor, diverged_op, checksum_at);
    Some((diverged_op, agreed_op))
}

/// Where [`reconcile_metadata_view_log`] stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MetadataViewLogStep {
    /// Proven, fenced on a missing op, or stopped by a failed rewrite.
    Done,
    /// The next rewrite removes the entry the durable certificate is bound to.
    /// Persist the lowered binding, then reconcile again.
    PersistFirst,
}

async fn reconcile_metadata_view_log<B, J>(
    shard: u16,
    consensus: &VsrConsensus<B>,
    journal: &J,
) -> MetadataViewLogStep
where
    B: MessageBus,
    J: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
{
    if !consensus.view_log_unproven() {
        return MetadataViewLogStep::Done;
    }
    let pending = consensus.pending_view_log();
    let op_head = pending.as_ref().map_or_else(
        || consensus.sequencer().current_sequence(),
        |pending| pending.op_head,
    );
    let above_head = op_head.max(consensus.commit_min()).saturating_add(1);
    if consensus.view_log_repair_op().is_none()
        && journal.last_op().is_some_and(|last| last >= above_head)
    {
        if lower_metadata_certificate_below(consensus, journal, above_head) {
            return MetadataViewLogStep::PersistFirst;
        }
        if let Err(error) = journal.truncate_from(above_head).await {
            tracing::error!(shard, above_head, %error, "could not truncate superseded metadata suffix");
            return MetadataViewLogStep::Done;
        }
        consensus.note_journal_mutation();
    }
    loop {
        match consensus::view_log_proof(
            consensus.commit_min(),
            pending.as_ref().map_or(&[][..], |pending| &pending.headers),
            op_head,
            |op| {
                usize::try_from(op)
                    .ok()
                    .and_then(|slot| journal.header(slot).map(|header| *header))
            },
        ) {
            consensus::ViewLogProof::Proven => {
                consensus.settle_view_log_proof();
                // A primary-elect still holds its old log_view here; it certifies
                // when the view starts.
                if consensus.is_normal() {
                    let (op, checksum) = metadata_wal_head(journal, u64::MAX);
                    consensus.certify_view_log(op, checksum);
                }
                return MetadataViewLogStep::Done;
            }
            consensus::ViewLogProof::Missing {
                op,
                unproven_through,
            } => {
                consensus.fence_view_log(op, unproven_through);
                return MetadataViewLogStep::Done;
            }
            consensus::ViewLogProof::Divergent { first, last } => {
                consensus.fence_view_log(last, last);
                if lower_metadata_certificate_below(consensus, journal, first) {
                    return MetadataViewLogStep::PersistFirst;
                }
                // The canonical tail may be this replica's only copy. Remove
                // the proven run without cutting entries above a gap.
                if let Err(error) = journal.remove_range(first..=last).await {
                    tracing::error!(shard, first, last, %error, "could not remove divergent metadata prepares");
                    return MetadataViewLogStep::Done;
                }
                consensus.note_journal_mutation();
            }
        }
    }
}

/// Move the history certificate off the entries a rewrite removes from `from` up.
/// `true` when the lowered binding is not durable yet and must be before removal:
/// a restart would otherwise find the binding gone and certify nothing.
fn lower_metadata_certificate_below<B, J>(
    consensus: &VsrConsensus<B>,
    journal: &J,
    from: u64,
) -> bool
where
    B: MessageBus,
    J: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
{
    let (op, checksum) = metadata_wal_head(journal, from);
    consensus.lower_history_certificate(from, op, checksum);
    consensus.history_certificate_needs_persist()
}

/// Only the suffix above the adopted head is safe to truncate as a whole.
fn partition_view_divergence_from<B, SB>(
    partition: &IggyPartition<B, SB>,
    pending: Option<&MergedLog>,
) -> Option<u64>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    if !partition.consensus().view_log_unproven()
        || partition.consensus().view_log_repair_op().is_some()
    {
        return None;
    }
    // This cut stays above the recovered commit point, which the WAL names committed.
    let committed_floor = partition
        .fence_floor()
        .max(partition.log.journal().inner.evicted_through());
    let op_head = pending.map_or_else(
        || partition.consensus().sequencer().current_sequence(),
        |pending| pending.op_head,
    );
    // An adopted head never omits a known commit (`handle_start_view`).
    debug_assert!(op_head >= partition.fence_floor());
    let above_head = op_head.max(committed_floor).checked_add(1)?;
    partition
        .log
        .journal()
        .inner
        .last_op()
        .filter(|last| *last >= above_head)
        .map(|_| above_head)
}

async fn reconcile_partition_view_divergence<B, SB>(
    shard: u16,
    partition: &mut IggyPartition<B, SB>,
    pending: Option<&MergedLog>,
) where
    B: MessageBus,
    SB: journal::superblock::SuperblockStore,
{
    if !partition.consensus().view_log_unproven() || partition.view_truncation_pending() {
        return;
    }
    if let Some(from_op) = partition_view_divergence_from(partition, pending)
        && let Err(error) = partition.truncate_uncommitted_from(from_op).await
    {
        tracing::error!(shard, from_op, %error, "could not truncate superseded partition suffix");
        return;
    }
    let op_head = pending.map_or_else(
        || partition.consensus().sequencer().current_sequence(),
        |pending| pending.op_head,
    );
    loop {
        let floor = partition
            .consensus()
            .commit_min()
            .max(partition.log.journal().inner.evicted_through());
        match consensus::view_log_proof(
            floor,
            pending.map_or(&[][..], |pending| &pending.headers),
            op_head,
            |op| partition.log.journal().inner.header_by_op(op),
        ) {
            consensus::ViewLogProof::Proven => {
                let consensus = partition.consensus();
                consensus.settle_view_log_proof();
                if consensus.view_log_merged() && !partition.wal_keeps_log_view() {
                    consensus.note_uncertified_merge();
                }
                // An adoption moves the sequencer, not the chain anchor. If the
                // journal already held the adopted head, no repair frame moves the
                // anchor, which then names a dropped op the WAL cannot certify.
                // A durable commit point survives only in the repair ring.
                let head_op = consensus.sequencer().current_sequence();
                if let Some(head) = partition.log.journal().inner.repair_header(head_op) {
                    consensus.set_last_prepare_checksum(head.checksum);
                } else if head_op == 0 {
                    // An empty log has no header to take the anchor from, and the
                    // WAL certifies op 0 only with a zero checksum.
                    consensus.set_last_prepare_checksum(0);
                }
                return;
            }
            consensus::ViewLogProof::Missing {
                op,
                unproven_through,
            } => {
                partition.consensus().fence_view_log(op, unproven_through);
                return;
            }
            consensus::ViewLogProof::Divergent { first, last } => {
                partition.consensus().fence_view_log(last, last);
                if partition.has_io_dispatcher() {
                    let consensus = partition.consensus();
                    let peer = (!consensus.is_primary())
                        .then(|| consensus.primary_index(consensus.view()));
                    partition.defer_view_truncation(first..=last, Vec::new(), peer);
                    return;
                }
                if let Err(error) = partition.remove_divergent_prepares(first..=last).await {
                    tracing::error!(shard, first, last, %error, "could not remove divergent partition prepares");
                    return;
                }
            }
        }
    }
}

/// Run the view-log proof again after a prepare, repaired or live, that can
/// close its gap.
async fn prove_partition_view_log_again<B, SB>(shard: u16, partition: &mut IggyPartition<B, SB>)
where
    B: MessageBus,
    SB: journal::superblock::SuperblockStore,
{
    let pending = partition.consensus().pending_view_log();
    reconcile_partition_view_divergence(shard, partition, pending.as_ref()).await;
    anchor_view_fence_from_view_log(partition, pending.as_ref()).await;
}

#[cfg(test)]
mod persist_gate_tests;

#[cfg(test)]
mod repair_scope_tests;

#[cfg(test)]
mod view_coverage_tests;

#[cfg(test)]
mod view_fence_gate_tests;

#[cfg(test)]
mod dvc_suffix_window_tests;

#[cfg(test)]
mod installed_transfer_dvc_tests;

#[cfg(test)]
mod adopted_view_retention_tests;

#[cfg(test)]
mod control_frame_tests;

#[cfg(test)]
mod superblock_fail_stop_tests;

#[cfg(test)]
mod sweep_scheduler_tests;

#[cfg(test)]
mod gap_detector_tests;

#[cfg(test)]
mod metadata_repair_session_tests;

#[cfg(test)]
mod transfer_descriptor_gate_tests;

#[cfg(test)]
mod partition_placement_tests;

#[cfg(test)]
mod partition_ack_durability_tests;

#[cfg(test)]
mod untrusted_do_view_change_tests;

#[cfg(test)]
mod replication_flow_tests;
