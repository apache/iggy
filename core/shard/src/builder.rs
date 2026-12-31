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

//! One-stop construction for an [`IggyShard`] plus, on shard 0 only, its
//! associated [`ShardZeroCoordinator`].
//!
//! The coordinator uses the shared shard counts for client
//! placement. Replica links go to the owner shard that the link
//! placement names. Cluster-wide `replica_id -> owning_shard` routing
//! flows through the cluster-shared [`message_bus::ReplicaOwnerTable`],
//! stamped by the owning shard's installer and CAS-cleared on disconnect.
//!
//! The coordinator is constructed before the shard and passed to
//! [`IggyShard::new`] as a ctor argument, so an `IggyShard` is fully
//! wired the instant it becomes observable to any reader.

use crate::coordinator::{ShardZeroCoordinator, classify_try_send_err};
use crate::metrics::{ShardMetrics, frame_drop_variant};
use crate::{
    CoordinatorConfig, IggyShard, LifecycleFrame, PartitionConsensusConfig, Receiver,
    ShardCtorError, ShardFrame, ShardHost, ShardIdentity, TaggedSender,
};
use consensus::VsrConsensus;
use journal::JournalHandle;
use journal::superblock::{PingPongSuperblock, SuperblockStore};
use message_bus::{MessageBus, SendError};
use metadata::IggyMetadata;
use metadata::stm::StateMachine;
use partitions::IggyPartitions;
use std::rc::Rc;

use crate::shards_table::ShardsTable;

/// A freshly constructed [`IggyShard`].
pub struct BuiltShard<B, MJ, S, M, T, SB = PingPongSuperblock>
where
    B: MessageBus,
{
    /// The shard, wired to its coordinator when it is shard 0.
    pub shard: IggyShard<B, MJ, S, M, T, SB>,
}

/// Builder that pairs [`IggyShard`] construction with coordinator wiring
/// on shard 0. Non-zero shards skip the coordinator entirely; the
/// `coord_config` field is then ignored.
pub struct IggyShardBuilder<B, MJ, S, M, T, SB = PingPongSuperblock>
where
    B: MessageBus,
{
    identity: ShardIdentity,
    bus: B,
    host: Rc<dyn ShardHost>,
    metadata: IggyMetadata<VsrConsensus<B>, MJ, S, M, SB>,
    partitions: IggyPartitions<B, SB>,
    senders: Vec<TaggedSender>,
    inbox: Receiver<ShardFrame>,
    reply_inbox: Receiver<ShardFrame>,
    poll_completion_capacity: usize,
    partition_io_limits: Option<crate::PartitionIoLimits>,
    shards_table: T,
    partition_consensus: PartitionConsensusConfig<B>,
    coord_config: CoordinatorConfig,
    skip_shard_zero_for_partitions: bool,
    metrics: ShardMetrics,
}

impl<B, MJ, S, M, T, SB> IggyShardBuilder<B, MJ, S, M, T, SB>
where
    B: MessageBus + Clone + 'static,
    T: ShardsTable,
    MJ: JournalHandle,
    S: Send + 'static,
    M: StateMachine,
    SB: SuperblockStore,
{
    /// Create a builder carrying every input needed by both
    /// [`IggyShard::new`] and (for shard 0) `ShardZeroCoordinator::new`.
    #[expect(
        clippy::too_many_arguments,
        reason = "the `server` boot (`boot/recovery.rs`) calls it with each input of a shard, and a \
                  params struct would change that caller in another crate"
    )]
    pub fn new(
        identity: ShardIdentity,
        bus: B,
        host: Rc<dyn ShardHost>,
        metadata: IggyMetadata<VsrConsensus<B>, MJ, S, M, SB>,
        partitions: IggyPartitions<B, SB>,
        senders: Vec<TaggedSender>,
        inbox: Receiver<ShardFrame>,
        reply_inbox: Receiver<ShardFrame>,
        poll_completion_capacity: usize,
        shards_table: T,
        partition_consensus: PartitionConsensusConfig<B>,
        coord_config: CoordinatorConfig,
        skip_shard_zero_for_partitions: bool,
        metrics: ShardMetrics,
    ) -> Self {
        Self {
            identity,
            bus,
            host,
            metadata,
            partitions,
            senders,
            inbox,
            reply_inbox,
            poll_completion_capacity,
            partition_io_limits: None,
            shards_table,
            partition_consensus,
            coord_config,
            skip_shard_zero_for_partitions,
            metrics,
        }
    }

    /// Override the shard defaults with prevalidated partition I/O limits.
    #[must_use]
    pub const fn with_partition_io_limits(mut self, limits: crate::PartitionIoLimits) -> Self {
        self.partition_io_limits = Some(limits);
        self
    }

    /// Consume the builder and produce a fully wired [`BuiltShard`]. On
    /// shard 0 this constructs the coordinator and passes it to the shard
    /// ctor. On any other shard the coordinator-specific fields are
    /// dropped.
    ///
    /// # Errors
    ///
    /// Returns [`ShardCtorError::SenderOrderingInvalid`] if `senders` is
    /// not in canonical order (`senders[i].shard_id() != i`) and
    /// [`ShardCtorError::ShardCountOverflow`] if `senders.len()` does not
    /// fit in `u16`. Both are bootstrap programming errors and the
    /// `u16` overflow check fires on every shard, not only shard 0.
    /// Returns [`ShardCtorError::PartitionIoLimits`] if the default I/O limits
    /// cannot represent the compiled job sizes.
    ///
    /// # Panics
    ///
    /// Panics if `poll_completion_capacity` is zero.
    pub fn build(self) -> Result<BuiltShard<B, MJ, S, M, T, SB>, ShardCtorError> {
        let is_shard_zero = self.identity.id == 0;

        // Fail fast before installing forward closures: a misordered
        // senders vec would silently misroute every cross-shard frame.
        crate::validate_sender_ordering(&self.senders)?;
        let total_shards =
            u16::try_from(self.senders.len()).map_err(|_| ShardCtorError::ShardCountOverflow {
                count: self.senders.len(),
            })?;

        // Install the cross-shard replica forward closure. The bus' slow path
        // (`send_to_replica`) calls it when the replica connection lives on a
        // different shard. The closure wraps the message into a
        // `LifecycleFrame::ForwardReplicaSend` and `try_send`s it to the
        // owning shard's inbox. The receiving shard's router unwraps the frame
        // and re-enters the bus' fast path locally. The `senders` Vec is
        // canonically ordered (`senders[i].shard_id() == i`).
        let senders_for_replica: Rc<Vec<TaggedSender>> = Rc::new(self.senders.clone());
        let metrics_for_replica = self.metrics.clone();
        self.bus
            .set_replica_forward_fn(Box::new(move |replica_id, owning_shard, msg| {
                senders_for_replica.get(usize::from(owning_shard)).map_or(
                    Err(SendError::ReplicaForwardFailed(replica_id)),
                    |sender| {
                        let frame = ShardFrame::lifecycle(LifecycleFrame::ForwardReplicaSend {
                            replica_id,
                            msg,
                        });
                        sender.try_send(frame).map_err(|err| {
                            metrics_for_replica.record_frame_drop(
                                frame_drop_variant::FORWARD_REPLICA_SEND,
                                classify_try_send_err(&err),
                            );
                            SendError::ReplicaForwardFailed(replica_id)
                        })
                    },
                )
            }));

        // Report every replica link close to shard 0, whose bundle of the
        // peer tears down. Shard 0 reports to its own inbox as well, so its
        // bus never holds a closure that owns the bus. A dropped report is
        // covered by the next reconnect sweep, which finds the link missing.
        if let Some(to_shard_zero) = self.senders.first().cloned() {
            let metrics_for_close = self.metrics.clone();
            self.bus.set_connection_lost_fn(Rc::new(move |link| {
                let frame = ShardFrame::lifecycle(LifecycleFrame::ReplicaLinkClosed { link });
                if let Err(err) = to_shard_zero.try_send(frame) {
                    metrics_for_close.record_frame_drop(
                        frame_drop_variant::REPLICA_LINK_CLOSED,
                        classify_try_send_err(&err),
                    );
                }
            }));
        }

        // On shard 0: build the coordinator BEFORE the shard, so the
        // coordinator can be passed to `IggyShard::new` as a ctor arg.
        let coordinator = if is_shard_zero {
            let coord_senders: Rc<[TaggedSender]> = Rc::from(self.senders.as_slice());
            Some(Rc::new(ShardZeroCoordinator::new(
                coord_senders,
                total_shards,
                self.coord_config.clone(),
                self.metrics.clone(),
                crate::construction::boot_nonce(self.metadata.consensus.as_ref()),
            )?))
        } else {
            None
        };

        let shard = IggyShard::new(
            self.identity,
            self.bus,
            self.host,
            self.metadata,
            self.partitions,
            self.senders,
            self.inbox,
            self.reply_inbox,
            self.poll_completion_capacity,
            self.partition_io_limits,
            self.shards_table,
            self.partition_consensus,
            coordinator,
            self.skip_shard_zero_for_partitions,
            self.metrics,
        )?;

        Ok(BuiltShard { shard })
    }
}
