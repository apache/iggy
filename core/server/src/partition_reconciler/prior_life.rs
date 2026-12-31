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

use super::ReconcilerCtx;
use crate::partition_helpers::{
    ChainRecovery, GroupPlacement, LoadedPartition, LocalPartitionBoot, PartitionLoad,
    StorageDates, load_partition_or_fence,
};
use crate::server_error::ServerError;
use crate::store_identity::own_cluster_uid;
use ahash::AHashMap;
use bytes::Bytes;
use consensus::MetadataHandle;
use futures::future::LocalBoxFuture;
use iggy_common::PartitionStats;
use iggy_object_store::{TierJobCancelled, TierScope};
use journal::superblock::PingPongSuperblock;
use message_bus::{IggyMessageBus, MessageBus};
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::stream::Partition;
use partitions::{
    IggyPartition, IggyPartitions, LinkRecoveryPlan, StoreView, StoreViewOutcome, StoreViewRequest,
    StoredRecoveryPlan, object_prefix,
};
use server_common::PartitionRuntimeOptions;
use server_common::sharding::IggyNamespace;
use std::rc::Rc;
use std::sync::Arc;
use tracing::{debug, warn};

/// Reads of the object store for lost segment chains that one shard runs at
/// once. Each holds a slot of the demand fetch class while it runs, so this
/// bounds the share of that class that rebuilds take from polls.
pub(super) const CHAIN_STORE_READS: usize = 2;

/// Where the wait of a partition whose segment chain is gone stands.
pub(super) enum ChainWait {
    /// A read of what `request` asks of the store has to start: the first
    /// one, or another after a failure.
    Queued(StoreViewRequest),
    /// The read numbered `read` runs. Dropping `_scope` cancels it.
    Reading {
        request: StoreViewRequest,
        read: u64,
        _scope: TierScope,
    },
    /// The read finished, and the next check loads the partition with it.
    Read {
        request: StoreViewRequest,
        outcome: Box<StoreViewOutcome>,
    },
}

impl ChainWait {
    const fn request(&self) -> &StoreViewRequest {
        match self {
            Self::Queued(request) | Self::Reading { request, .. } | Self::Read { request, .. } => {
                request
            }
        }
    }
}

impl ReconcilerCtx {
    /// Note that the partition `ns` waits for the store to rebuild its chain
    /// with what `request` asks of it, and say so the first time.
    pub(super) fn wait_for_chain(&self, ns: IggyNamespace, request: StoreViewRequest) {
        let (from, front) = (request.from, request.front);
        if self.put_chain_wait(ns, ChainWait::Queued(request)) {
            warn!(
                shard = self.shard.id,
                stream_id = ns.stream_id(),
                topic_id = ns.topic_id(),
                partition_id = ns.partition_id(),
                from,
                front,
                "the segment chain of a tiered partition is gone; the partition waits for the \
                 object store to account for the offsets below its local log"
            );
        }
    }

    pub(super) fn stop_waiting_for_chain(&self, ns: IggyNamespace) {
        drop(self.take_chain_wait(ns));
    }

    /// Store where the wait of `ns` stands. Returns whether it did not wait.
    fn put_chain_wait(&self, ns: IggyNamespace, wait: ChainWait) -> bool {
        let mut waits = self.chain_rebuilds.borrow_mut();
        let first = waits.insert(ns, wait).is_none();
        self.shard
            .metrics()
            .set_partitions_awaiting_chain_rebuild(waits.len());
        first
    }

    /// Take the wait of `ns` out. Dropping a read under way cancels it.
    fn take_chain_wait(&self, ns: IggyNamespace) -> Option<ChainWait> {
        let mut waits = self.chain_rebuilds.borrow_mut();
        let wait = waits.remove(&ns);
        if wait.is_some() {
            self.shard
                .metrics()
                .set_partitions_awaiting_chain_rebuild(waits.len());
        }
        wait
    }

    /// Whether the partition `ns` of incarnation `incarnation` waits for the
    /// store to rebuild its chain, which no replica serves meanwhile.
    pub(super) fn waits_for_chain(&self, ns: IggyNamespace, incarnation: u64) -> bool {
        self.chain_rebuilds
            .borrow()
            .get(&ns)
            .is_some_and(|wait| wait.request().prefix.created_revision == incarnation)
    }

    /// Whether the next step of the wait of `ns` comes without a retry: a
    /// read runs or finished, or one waits for another to end.
    pub(super) fn chain_read_due(&self, ns: IggyNamespace) -> bool {
        let waits = self.chain_rebuilds.borrow();
        match waits.get(&ns) {
            Some(ChainWait::Reading { .. } | ChainWait::Read { .. }) => true,
            Some(ChainWait::Queued(_)) => {
                self.shard.store_view_reader().is_some() && chain_reads(&waits) >= CHAIN_STORE_READS
            }
            None => false,
        }
    }
}

/// The reads of the store for lost chains under way.
fn chain_reads(waits: &AHashMap<IggyNamespace, ChainWait>) -> usize {
    waits
        .values()
        .filter(|wait| matches!(wait, ChainWait::Reading { .. }))
        .count()
}

/// Load the partition `ns` from the directory a prior life left on disk.
///
/// A tiered partition whose segment chain is gone fails the load while
/// something below its local log may have left the disk. It then waits for
/// what the store holds of it, read in a task of its own once this node
/// passes its store identity check, and loads again with it. The wait ends
/// with the load that rebuilt the chain or refused the partition, and is
/// dropped when committed metadata names another incarnation or trim than
/// the one it reads for, which the next load reconsiders from local state.
///
/// # Errors
/// [`ServerError::PartitionChainMissing`] while the partition waits for the
/// store, and any error of the load.
pub(super) async fn load_prior_life(
    load: PriorLife<'_>,
) -> Result<Option<IggyPartition<Rc<IggyMessageBus>>>, ServerError> {
    let PriorLife {
        ctx,
        ns,
        partition_metadata,
        ..
    } = load;
    let missing = |request: StoreViewRequest| ServerError::PartitionChainMissing {
        stream_id: ns.stream_id(),
        topic_id: ns.topic_id(),
        partition_id: ns.partition_id(),
        request: Box::new(request),
    };
    let wait = ctx.take_chain_wait(ns).filter(|wait| {
        wait.request().is_for(
            partition_metadata.created_revision,
            partition_metadata.delete_watermark(),
        )
    });
    let request = match wait {
        None => match load.load(None).await {
            Err(ServerError::PartitionChainMissing { request, .. }) => {
                ctx.wait_for_chain(ns, (*request).clone());
                *request
            }
            loaded => return count_chain_recovery(ctx, loaded),
        },
        Some(ChainWait::Queued(request)) => request,
        Some(reading @ ChainWait::Reading { .. }) => {
            let request = reading.request().clone();
            let _: bool = ctx.put_chain_wait(ns, reading);
            return Err(missing(request));
        }
        Some(ChainWait::Read {
            request: read_request,
            outcome,
        }) => {
            let view = match *outcome {
                Ok(Ok(view)) => view,
                Ok(Err(error)) => {
                    warn!(
                        shard = ctx.shard.id,
                        ns_raw = ns.inner(),
                        %error,
                        "the object store did not answer the read that rebuilds a lost segment \
                         chain; it is read again"
                    );
                    let _: bool = ctx.put_chain_wait(ns, ChainWait::Queued(read_request.clone()));
                    return Err(missing(read_request));
                }
                Err(TierJobCancelled) => {
                    let _: bool = ctx.put_chain_wait(ns, ChainWait::Queued(read_request.clone()));
                    return Err(missing(read_request));
                }
            };
            let loaded = load.load(Some(&view)).await;
            if let Err(ServerError::PartitionChainMissing { request, .. }) = &loaded {
                let _: bool = ctx.put_chain_wait(ns, ChainWait::Queued((**request).clone()));
                return loaded.map(|(partition, _)| partition);
            }
            return count_chain_recovery(ctx, loaded);
        }
    };
    start_chain_read(ctx, ns, request.clone());
    Err(missing(request))
}

/// Start the read of what `view_request` asks of the store for the partition
/// `ns`, in a task that wakes the reconciler when it ends. The read waits
/// queued while the node does not pass its store identity check yet, or
/// while [`CHAIN_STORE_READS`] others run.
pub(super) fn start_chain_read(
    ctx: &ReconcilerCtx,
    ns: IggyNamespace,
    view_request: StoreViewRequest,
) {
    let Some(reader) = ctx.shard.store_view_reader() else {
        debug!(
            shard = ctx.shard.id,
            ns_raw = ns.inner(),
            "the node does not pass its store identity check yet; the rebuild of the segment \
             chain waits"
        );
        let _: bool = ctx.put_chain_wait(ns, ChainWait::Queued(view_request));
        return;
    };
    if chain_reads(&ctx.chain_rebuilds.borrow()) >= CHAIN_STORE_READS {
        let _: bool = ctx.put_chain_wait(ns, ChainWait::Queued(view_request));
        return;
    }
    let read = ctx.next_chain_read.get();
    ctx.next_chain_read.set(read.wrapping_add(1));
    let scope = TierScope::new();
    let outcome = reader.read(view_request.clone(), scope.token());
    let _: bool = ctx.put_chain_wait(
        ns,
        ChainWait::Reading {
            request: view_request,
            read,
            _scope: scope,
        },
    );
    let waits = Rc::clone(&ctx.chain_rebuilds);
    let shard = Rc::clone(&ctx.shard);
    ctx.shard.bus.clone().spawn(async move {
        let outcome = outcome.await;
        let finished = {
            let mut waits = waits.borrow_mut();
            let running = waits.get_mut(&ns).filter(
                |wait| matches!(wait, ChainWait::Reading { read: running, .. } if *running == read),
            );
            // `None` when the wait was dropped or replaced, and its scope with it.
            running
                .map(|wait| {
                    let request = wait.request().clone();
                    *wait = ChainWait::Read {
                        request,
                        outcome: Box::new(outcome),
                    };
                })
                .is_some()
        };
        if finished {
            let _: bool = shard.dispatch_metadata_commit_tick();
        }
    });
}

/// What [`load_prior_life`] loads a partition with.
pub(super) struct PriorLife<'a> {
    pub(super) dates: StorageDates,
    pub(super) ctx: &'a ReconcilerCtx,
    pub(super) ns: IggyNamespace,
    pub(super) partition_stats: &'a Arc<PartitionStats>,
    pub(super) partition_metadata: &'a Partition,
    pub(super) placement: &'a GroupPlacement,
    pub(super) topic_runtime: PartitionRuntimeOptions,
    pub(super) peer_prefix: Option<iggy_object_store::ObjectPrefix>,
    pub(super) partitions: &'a IggyPartitions<Rc<IggyMessageBus>, PingPongSuperblock>,
}

impl PriorLife<'_> {
    async fn load(&self, store_view: Option<&StoreView>) -> Result<LoadedPartition, ServerError> {
        let ctx = self.ctx;
        Box::pin(load_partition_or_fence(
            PartitionLoad {
                config: ctx.config.as_ref(),
                dates: self.dates,
                namespace: self.ns,
                partition_stats: Arc::clone(self.partition_stats),
                partition_metadata: self.partition_metadata,
                release_floor: LocalPartitionBoot::published_floor(
                    ctx.shard.plane.metadata().mux_stm.streams(),
                    self.ns,
                    self.partition_metadata,
                ),
                topic_runtime: self.topic_runtime,
                peer_prefix: self.peer_prefix,
                cluster_id: ctx.cluster_id,
                self_replica_id: ctx.self_replica_id,
            },
            *self.placement,
            Rc::clone(&ctx.shard.bus),
            self.partitions,
            store_view,
        ))
        .await
    }
}

/// Count what a load did about a lost segment chain.
fn count_chain_recovery(
    ctx: &ReconcilerCtx,
    loaded: Result<LoadedPartition, ServerError>,
) -> Result<Option<IggyPartition<Rc<IggyMessageBus>>>, ServerError> {
    let (partition, chain) = loaded?;
    match chain {
        ChainRecovery::Kept | ChainRecovery::Started { .. } => {}
        ChainRecovery::Rebuilt { .. } => ctx.shard.metrics().record_chain_rebuild(),
        ChainRecovery::Refused => ctx.shard.metrics().record_chain_rebuild_refusal(),
    }
    Ok(partition)
}

/// What this cluster's recovery of `retired_cluster_uid` took of the
/// partition `ns` of revision `created_revision`, `None` when it took
/// nothing of the partition. `Err` with the reason while the plan cannot be
/// read, as before the node passes its store identity check.
pub(super) async fn recovery_plan_of(
    ctx: &ReconcilerCtx,
    ns: IggyNamespace,
    created_revision: u64,
    retired_cluster_uid: u128,
) -> Result<Option<StoredRecoveryPlan>, String> {
    let Some(objects) = ctx.shard.topic_objects() else {
        return Err("the node does not pass its store identity check yet".to_owned());
    };
    let Some(cluster_uid) = own_cluster_uid(&ctx.shard) else {
        return Err("the cluster has no cluster_uid yet".to_owned());
    };
    let scope = TierScope::new();
    match objects
        .read_recovery_plan(
            (cluster_uid, retired_cluster_uid),
            object_prefix(ns, created_revision),
            scope.token(),
        )
        .await
    {
        Ok(Ok(plan)) => Ok(plan),
        Ok(Err(error)) => Err(error.to_string()),
        Err(TierJobCancelled) => Err("the read of the plan was cancelled".to_owned()),
    }
}

/// Reads the tail pages of the `geo_link` plan `plan` through the shard's
/// topic objects, one at a time, as its install asks for them.
pub(super) fn tail_page_reader(
    ctx: &ReconcilerCtx,
    plan: &LinkRecoveryPlan,
) -> impl FnMut(usize) -> LocalBoxFuture<'static, Result<Bytes, String>> + use<> {
    let objects = ctx.shard.topic_objects();
    let cluster_uid = own_cluster_uid(&ctx.shard);
    let attempt = plan.attempt;
    let pages = plan.tail.clone();
    move |index| {
        let objects = objects.clone();
        let page = pages.get(index).copied();
        Box::pin(async move {
            let objects = objects
                .ok_or_else(|| "the node does not pass its store identity check".to_owned())?;
            let cluster_uid =
                cluster_uid.ok_or_else(|| "the cluster has no cluster_uid yet".to_owned())?;
            let page = page.ok_or_else(|| format!("the plan has no tail page {index}"))?;
            let scope = TierScope::new();
            match objects
                .read_recovery_tail_page((cluster_uid, attempt), index, page, scope.token())
                .await
            {
                Ok(Ok(bytes)) => Ok(bytes),
                Ok(Err(error)) => Err(error.to_string()),
                Err(TierJobCancelled) => {
                    Err(format!("the read of tail page {index} was cancelled"))
                }
            }
        })
    }
}
