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

//! Geo topics in a simulated cluster.
//!
//! Each shard reaches the cluster's [`SimBucket`] through the tier service
//! that boot gives a server shard, see [`server::serve_tiered_storage`], and
//! reaches each peer's bucket read-only, see [`server::serve_peers`]. The
//! simulator runs no store identity check: a node counts as verified once its
//! metadata names the cluster, and then its shards hold their writers. The
//! bucket then holds the claim that the check writes, which a peer's passes
//! read before and after what they commit. A peer counts as verified once the
//! harness names the cluster that owns its bucket, see
//! [`Simulator::verify_geo_peers`]. Each step runs the shards' [`GeoPasses`]
//! on the virtual clock, as the partition reconciler runs them after its
//! passes.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io;
use std::rc::Rc;
use std::time::{Duration, UNIX_EPOCH};

use bytes::Bytes;
use clock::Clock;
use configs::geo::{GeoConfig, GeoPeerConfig};
use configs::tiered_storage::{TieredStorageBackend, TieredStorageConfig};
use consensus::MetadataHandle;
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use iggy_common::IggyError;
use iggy_object_store::{KeyLayout, ReadOnlyStore};
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use partitions::{IggyIndexReader, IndexFile, IndexFiles};
use server::{GeoPasses, NodePlace, ServedPeer, TierHandlers};
use shard::MetadataSubmit;
use shard::geo_link_positions::LinkPositions;
use shard::geo_positions::GeoPositionSettings;
use shard::peers::{PeerIdentity, SharedPeerStatus};

use crate::Simulator;
use crate::bucket::{ClusterId, SimBucket};
use crate::deps::SimClock;

/// The geo setup of a simulated cluster.
pub struct SimGeo {
    bucket: SimBucket,
    cluster: ClusterId,
    geo: GeoConfig,
    tiered: TieredStorageConfig,
    layout: KeyLayout,
    peers: Vec<SimPeer>,
    /// Whether the shards carry the positions of their consumers.
    positions: bool,
    /// Per replica, the state of each of its shards. Empty for a replica
    /// that was never wired.
    replicas: Vec<GeoReplica>,
}

/// How the nodes of a cluster exchange the positions of consumers.
#[derive(Debug, Clone, Copy)]
pub struct PositionsPace {
    /// The time between two stores of a node's own positions.
    pub publish_interval: Duration,
    /// The time between two listings of a peer's.
    pub poll_interval: Duration,
    /// How long reads wait for those of the peers after a start.
    pub resume_timeout: Duration,
}

/// A peer of the cluster, and the bucket that its geo topics keep their
/// data in.
struct SimPeer {
    origin: String,
    bucket: SimBucket,
}

/// What one replica keeps between steps.
#[derive(Default)]
struct GeoReplica {
    shards: Vec<GeoShard>,
    next_store_report: u64,
    /// What the node knows of each peer, in the order of `SimGeo::peers`.
    /// A restart starts each one unverified, as a rebooted node does.
    peer_statuses: Vec<SharedPeerStatus>,
    /// The indexes that the polls of the node fetched, which a restart
    /// keeps, as a disk keeps its files.
    index_files: Rc<MemoryIndexFiles>,
}

/// What one shard keeps between steps.
struct GeoShard {
    handlers: TierHandlers,
    passes: GeoPasses,
}

impl SimGeo {
    /// The geo setup of `cluster`, whose geo topics take `origin` as their
    /// origin and keep their data in `bucket`.
    ///
    /// # Panics
    /// When the default prefix of tiered storage is not a valid key prefix.
    #[must_use]
    pub fn new(origin: &str, cluster: ClusterId, bucket: SimBucket) -> Self {
        let defaults = configs::server::ServerConfig::default();
        let geo = GeoConfig {
            origin: origin.to_owned(),
            ..defaults.geo
        };
        let tiered = defaults.tiered_storage;
        let layout = KeyLayout::new(&tiered.prefix).expect("the default prefix is valid");
        Self {
            bucket,
            cluster,
            geo,
            tiered,
            layout,
            peers: Vec::new(),
            positions: false,
            replicas: Vec::new(),
        }
    }

    /// Read the geo topics of the peer `origin` from `bucket`, under the
    /// same prefix as this cluster's own.
    #[must_use]
    pub fn with_peer(mut self, origin: &str, bucket: SimBucket) -> Self {
        // The passes read the peer's store only when its entry names a
        // backend. The simulator hands them `bucket` in its place, so the
        // path is never opened.
        self.geo.peers.push(GeoPeerConfig {
            origin: origin.to_owned(),
            backend: TieredStorageBackend::Fs,
            path: format!("sim-bucket-{origin}"),
            prefix: self.tiered.prefix.clone(),
            ..GeoPeerConfig::default()
        });
        self.peers.push(SimPeer {
            origin: origin.to_owned(),
            bucket,
        });
        self
    }

    /// Retire a peer's deleted topic `grace` after its origin tombstoned
    /// it, in place of the default of a day.
    #[must_use]
    pub fn with_tombstone_grace(mut self, grace: Duration) -> Self {
        self.geo.tombstone_grace = grace.into();
        self
    }

    /// Carry the positions of consumers between the datacenters at `pace`.
    #[must_use]
    pub fn with_positions(mut self, pace: PositionsPace) -> Self {
        self.geo.positions_publish_interval = pace.publish_interval.into();
        self.geo.positions_poll_interval = pace.poll_interval.into();
        self.geo.positions_resume_timeout = pace.resume_timeout.into();
        self.positions = true;
        self
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) const fn layout(&self) -> &KeyLayout {
        &self.layout
    }
}

/// The settings that boot reads from `config`, on a node without links.
fn position_settings(config: &GeoConfig) -> GeoPositionSettings {
    GeoPositionSettings {
        origin: config.origin.clone(),
        peers: config
            .store_peers()
            .map(|(_, peer)| peer.origin.clone())
            .collect(),
        publish_interval: config.positions_publish_interval.get_duration(),
        offset_upload_interval: Some(config.consumer_offset_upload_interval.get_duration()),
        resume_timeout: config.positions_resume_timeout.get_duration(),
        link_peers: Vec::new(),
        link_positions: LinkPositions::default(),
    }
}

impl Simulator {
    /// Give every replica of this cluster geo topics with `geo`'s origin,
    /// bucket and peers. A replica that restarts gets them again.
    pub(crate) fn enable_geo(&mut self, geo: SimGeo) {
        self.geo = Some(geo);
        for replica in 0..self.replica_count {
            self.wire_geo(replica);
        }
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) const fn geo(&self) -> Option<&SimGeo> {
        self.geo.as_ref()
    }

    /// Put this cluster's wall clock `skew_micros` from the one every
    /// simulator starts with. A call between steps moves the clock at once,
    /// as an NTP step does.
    pub fn set_clock_skew_micros(&self, skew_micros: i64) {
        self.executor.timer().set_realtime_skew_micros(skew_micros);
    }

    /// The cluster's `cluster_uid`, once a live replica applied the first
    /// metadata operation.
    #[must_use]
    pub fn cluster_uid(&self) -> Option<u128> {
        (0..self.replica_count)
            .filter(|replica| !self.crashed.contains(replica))
            .find_map(|replica| {
                server::own_cluster_uid(self.replicas[usize::from(replica)].shards[0].as_ref())
            })
    }

    /// Mark every peer of every live replica as verified, owned by the
    /// cluster that `owner` names for its origin. A peer that `owner` names
    /// no cluster for stays as it is.
    pub fn verify_geo_peers(&mut self, owner: impl Fn(&str) -> Option<u128>) {
        let Some(geo) = self.geo.as_ref() else {
            return;
        };
        for replica in &geo.replicas {
            for (peer, status) in geo.peers.iter().zip(&replica.peer_statuses) {
                let Some(cluster_uid) = owner(&peer.origin) else {
                    continue;
                };
                let verified = PeerIdentity::Verified { cluster_uid };
                let mut current = status.get();
                if current.identity != verified {
                    current.identity = verified;
                    status.set(current);
                }
            }
        }
    }

    /// Wire each shard of `replica` to the buckets, as boot does with the
    /// configured store and peers.
    pub(crate) fn wire_geo(&mut self, replica: u8) {
        let Some(geo) = self.geo.as_mut() else {
            return;
        };
        let index = usize::from(replica);
        if geo.replicas.len() <= index {
            geo.replicas.resize_with(index + 1, GeoReplica::default);
        }
        let state = &mut geo.replicas[index];
        state.peer_statuses = geo
            .peers
            .iter()
            .map(|_| SharedPeerStatus::default())
            .collect();
        let index_files: Rc<dyn IndexFiles> = state.index_files.clone();
        let shards = &self.replicas[index].shards;
        state.shards = shards
            .iter()
            .map(|shard| {
                let store = geo.bucket.handle(geo.cluster, self.executor.timer());
                let handlers =
                    server::serve_tiered_storage(&geo.tiered, store, &geo.layout, shard, replica);
                let peers = geo
                    .peers
                    .iter()
                    .zip(&state.peer_statuses)
                    .map(|(peer, status)| ServedPeer {
                        origin: peer.origin.clone(),
                        layout: geo.layout.clone(),
                        store: ReadOnlyStore::new(
                            peer.bucket.handle(geo.cluster, self.executor.timer()),
                        ),
                        status: status.clone(),
                        keep_copy: false,
                        copy_source: None,
                    });
                server::serve_peers(&geo.tiered, shard, &index_files, peers);
                shard.set_long_term_rewrite_max_interval(
                    geo.geo.long_term_rewrite_max_interval.get_duration(),
                );
                if geo.positions {
                    shard.set_geo_positions(Some(position_settings(&geo.geo)));
                }
                GeoShard {
                    handlers,
                    passes: GeoPasses::new(&geo.geo),
                }
            })
            .collect();
        if let Some(shard) = shards.first() {
            shard
                .plane
                .metadata()
                .applied_frontier()
                .set_store_identity_verified(true);
        }
    }

    /// One step of the geo passes of every live replica: each shard takes
    /// its writers once its metadata names the cluster, then runs the passes
    /// that are due.
    pub(crate) fn drive_geo(&mut self) {
        self.claim_geo_bucket();
        let Some(geo) = self.geo.as_mut() else {
            return;
        };
        let now = SimClock::new(self.executor.timer()).realtime();
        for (index, replica) in self.replicas.iter().enumerate() {
            let id = u8::try_from(index).expect("replica id fits u8");
            if self.crashed.contains(&id) || self.executor.replica_paused(id) {
                continue;
            }
            let Some(wired) = geo.replicas.get_mut(index) else {
                continue;
            };
            let Some(first) = replica.shards.first() else {
                continue;
            };
            let monotonic_now = first.bus.monotonic_micros();
            let metadata = first.plane.metadata();
            if self.static_disk_voters != 0 && monotonic_now >= wired.next_store_report {
                wired.next_store_report = monotonic_now.saturating_add(100_000);
                let roster = 1u32
                    .checked_shl(u32::from(self.initial_voters))
                    .map_or(u32::MAX, |bit| bit - 1);
                let report = metadata.mux_stm.streams().read(|inner| {
                    let frontier = metadata.applied_frontier();
                    inner.cluster.store_duty_report(
                        id,
                        roster,
                        inner,
                        frontier.store_identity_verified(),
                        metadata.is_caught_up_primary(),
                        frontier,
                    )
                });
                if let Some(duty) = report {
                    first.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(
                        ReportClusterTransitionRequest::StoreDuty { node: id, duty },
                    ));
                }
            }
            let place = NodePlace {
                self_replica_id: id,
                replica_count: self.replica_count,
                partition_shards: first.partition_shards(),
            };
            for (shard, state) in replica.shards.iter().zip(wired.shards.iter_mut()) {
                state
                    .handlers
                    .sync(shard, server::own_cluster_uid(shard.as_ref()));
                state.passes.pass(shard, now, monotonic_now, place);
            }
        }
    }

    /// Claim the cluster's bucket once the cluster has its `cluster_uid`, as
    /// the store identity check of its first node does.
    fn claim_geo_bucket(&self) {
        let Some(geo) = &self.geo else {
            return;
        };
        let Some(cluster_uid) = self.cluster_uid() else {
            return;
        };
        let now = SimClock::new(self.executor.timer()).realtime();
        let at = UNIX_EPOCH + Duration::from_micros(now.as_micros());
        geo.bucket.claim(&geo.layout, cluster_uid, at);
    }
}

/// The index files of one node, in memory. A file is readable once it was
/// renamed into place, as on a disk whose directory was synced.
#[derive(Debug, Default)]
pub struct MemoryIndexFiles {
    files: Rc<RefCell<BTreeMap<String, Bytes>>>,
}

/// One file that a fetch writes, kept under its name when it syncs.
struct MemoryIndexFile {
    files: Rc<RefCell<BTreeMap<String, Bytes>>>,
    path: String,
    bytes: Vec<u8>,
}

impl IndexFiles for MemoryIndexFiles {
    fn create<'a>(&'a self, path: &'a str) -> LocalBoxFuture<'a, io::Result<Box<dyn IndexFile>>> {
        self.files
            .borrow_mut()
            .insert(path.to_owned(), Bytes::new());
        let file = MemoryIndexFile {
            files: Rc::clone(&self.files),
            path: path.to_owned(),
            bytes: Vec::new(),
        };
        async move { Ok(Box::new(file) as Box<dyn IndexFile>) }.boxed_local()
    }

    fn rename<'a>(
        &'a self,
        source: &'a str,
        target: &'a str,
    ) -> LocalBoxFuture<'a, io::Result<()>> {
        let mut files = self.files.borrow_mut();
        let moved = files.remove(source).map(|bytes| {
            files.insert(target.to_owned(), bytes);
        });
        drop(files);
        async move { moved.ok_or_else(|| io::Error::from(io::ErrorKind::NotFound)) }.boxed_local()
    }

    fn sync_directory<'a>(&'a self, _directory: &'a str) -> LocalBoxFuture<'a, io::Result<()>> {
        async { Ok(()) }.boxed_local()
    }

    fn remove<'a>(&'a self, path: &'a str) -> LocalBoxFuture<'a, io::Result<()>> {
        let removed = self.files.borrow_mut().remove(path);
        async move {
            removed
                .map(|_| ())
                .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))
        }
        .boxed_local()
    }

    fn open<'a>(&'a self, path: &'a str) -> LocalBoxFuture<'a, Result<IggyIndexReader, IggyError>> {
        let bytes = self.files.borrow().get(path).cloned();
        async move {
            bytes
                .map(|bytes| IggyIndexReader::from_bytes(path, bytes))
                .ok_or(IggyError::CannotReadFile)
        }
        .boxed_local()
    }
}

impl IndexFile for MemoryIndexFile {
    fn write_at(&mut self, bytes: Bytes, position: u64) -> LocalBoxFuture<'_, io::Result<()>> {
        let start = usize::try_from(position).expect("an index fits in memory");
        let end = start + bytes.len();
        if self.bytes.len() < end {
            self.bytes.resize(end, 0);
        }
        self.bytes[start..end].copy_from_slice(&bytes);
        async { Ok(()) }.boxed_local()
    }

    fn sync(&mut self) -> LocalBoxFuture<'_, io::Result<()>> {
        self.files
            .borrow_mut()
            .insert(self.path.clone(), Bytes::copy_from_slice(&self.bytes));
        async { Ok(()) }.boxed_local()
    }
}
