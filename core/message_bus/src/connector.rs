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

//! Outbound replica connector.
//!
//! Runs only on shard 0. For each roster or directory peer with `peer_id > self_id` the
//! connector dials every missing link of the peer's bundle at startup and
//! re-dials on a periodic sweep. After a successful TCP connect the
//! connector hands the raw stream to the `on_dialed` callback supplied by
//! the shard bootstrap, with the link and the shard that owns it; the
//! callback duplicates the fd and ships it to that shard via the
//! inter-shard channel (see `shard::coordinator::ShardZeroCoordinator`).
//! No byte is written here: the placement preamble and the dialer half of
//! the handshake (plaintext `ReplicaHello`, or the 3-message mutual MAC
//! exchange when `cluster.auth.enabled` is set - see
//! [`crate::replica::handshake`]) run on the owning shard.
//!
//! Each sweep first refreshes the bundle of every peer, in both roles, so
//! a bundle that stays incomplete past `handshake_grace` tears down, and a
//! link of an old epoch gets its close request again (see
//! `crate::replica::bundle`).
//!
//! Because delegation returns before the handshake completes, the sweep
//! consults the shard-0 pending-dial set
//! (`IggyMessageBus::check_dial_pending`) in addition to the owner table:
//! the callback marks a link pending after a successful delegation and
//! the owning shard's handshake-outcome ack clears it, with a
//! deadline-based expiry as the lost-ack backstop. Without it the next
//! sweep would redial a link whose handshake is still in flight.

use crate::IggyMessageBus;
use crate::replica::links::peer_slot;
use crate::resolver;
use crate::{DialedReplicaFn, ReplicaLinkId};
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use iggy_common::ReplicaEndpoint;
use std::collections::HashSet;
use std::rc::Rc;
use std::time::Duration;
use tracing::{debug, info};

/// Dial higher IDs immediately and on each reconnect sweep. For DNS peers
/// the first sweep also runs in the tracked background task.
pub async fn start(
    bus: &Rc<IggyMessageBus>,
    self_id: u8,
    peers: Vec<(u8, ReplicaEndpoint)>,
    on_dialed: DialedReplicaFn,
    reconnect_period: Duration,
) {
    // HTTP starts after this function returns. A DNS outage must not delay it.
    let token = bus.token();
    let mut missing = missing_links(bus, self_id, &peers);
    if missing.iter().all(|(_, addr)| addr.socket().is_some()) {
        let initial = std::mem::take(&mut missing)
            .into_iter()
            .map(|(link, addr)| {
                connect_one(bus, self_id, link, addr, &on_dialed, reconnect_period)
            });
        futures::select! {
            _ = futures::future::join_all(initial).fuse() => {},
            () = token.wait().fuse() => return,
        }
    }

    let bus_for_task = Rc::clone(bus);
    let handle = compio::runtime::spawn(async move {
        let connector = &bus_for_task;
        let on_dialed = &on_dialed;
        let mut dials = FuturesUnordered::new();
        let mut active = HashSet::new();
        loop {
            for (link, addr) in missing {
                // A DNS lookup can span several sweeps. Keep one dial per
                // link and epoch while other peers continue to retry.
                if active.insert(link) {
                    dials.push(async move {
                        connect_one(connector, self_id, link, addr, on_dialed, reconnect_period)
                            .await;
                        link
                    });
                }
            }

            let next_sweep = token.sleep_or_shutdown(reconnect_period).fuse();
            futures::pin_mut!(next_sweep);
            loop {
                futures::select! {
                    link = dials.select_next_some() => {
                        let _: bool = active.remove(&link);
                    }
                    running = next_sweep => {
                        if !running {
                            return;
                        }
                        break;
                    }
                }
            }
            missing = missing_links(connector, self_id, &peers);
        }
    });
    bus.track_background(handle);
}

fn missing_links(
    bus: &IggyMessageBus,
    self_id: u8,
    peers: &[(u8, ReplicaEndpoint)],
) -> Vec<(ReplicaLinkId, ReplicaEndpoint)> {
    let directory = bus.peer_directory().peers();
    let released = bus.peer_directory().released_slots();
    let mut peers: Vec<_> = peers
        .iter()
        .filter(|(slot, _)| released & (1 << slot) == 0)
        .cloned()
        .collect();
    for peer in directory {
        if let Some((_, address)) = peers.iter_mut().find(|(slot, _)| *slot == peer.slot) {
            *address = peer.endpoint;
        } else {
            peers.push((peer.slot, peer.endpoint));
        }
    }
    for &(peer_id, _) in &peers {
        bus.refresh_replica_bundle(peer_id);
    }
    // `replica_links_to_dial` skips links that are installed or whose
    // delegated handshake is still in flight (`check_dial_pending`):
    // redialing there would open a second connection for the same link.
    // The owner-table claim in `install_replica_conn` refuses any that
    // still gets through.
    peers
        .into_iter()
        .filter(|(peer_id, _)| *peer_id > self_id)
        .flat_map(|(peer_id, addr)| {
            bus.replica_links_to_dial(peer_id)
                .into_iter()
                .map(move |link| (link, addr.clone()))
        })
        .collect()
}

/// Dial one link and hand the raw stream to `on_dialed` on success.
///
/// Connect failures are logged and swallowed; VSR tolerates missing
/// peers and the periodic sweep retries. The handshake (and its
/// `handshake_grace` bound) runs on the owning shard after delegation.
async fn connect_one(
    bus: &IggyMessageBus,
    self_id: u8,
    link: ReplicaLinkId,
    addr: ReplicaEndpoint,
    on_dialed: &DialedReplicaFn,
    connect_timeout: Duration,
) {
    let peer_id = link.replica;
    let directory = bus.peer_directory();
    let occupant = directory.peer(peer_id);
    let current = || {
        bus.wants_replica_dial(link)
            && directory.peer(peer_id) == occupant
            && occupant.as_ref().map_or_else(
                || directory.released_slots() & (1 << peer_id) == 0,
                |peer| peer.endpoint == addr,
            )
    };
    let deadline = resolver::LOOKUP_TIMEOUT.max(connect_timeout);
    let stream = match resolver::connect(&addr, deadline, connect_timeout, current).await {
        Ok(stream) => stream,
        Err(error) => {
            debug!(replica = peer_id, link = link.link, %addr, %error, "connect failed");
            return;
        }
    };
    if !current() {
        debug!(
            replica = peer_id,
            link = link.link,
            epoch = link.epoch,
            "bundle moved on during the connect, dropping the dialed link"
        );
        return;
    }
    if let Err(e) = stream.set_nodelay(true) {
        debug!(replica = peer_id, %addr, "set_nodelay failed: {e}");
    }
    let owner = bus
        .link_layout()
        .link_owner(link.link, peer_slot(self_id, peer_id));
    info!(
        replica = peer_id,
        link = link.link,
        epoch = link.epoch,
        owner,
        %addr,
        "dialed peer replica link, delegating fd"
    );
    on_dialed(stream, link, owner);
}
