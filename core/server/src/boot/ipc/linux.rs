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

use super::IpcBoot;
use super::error::IpcBootError;
use crate::boot::handoff::{BootstrapBarrier, await_bootstrap_complete, signal_bootstrap_complete};
use crate::boot::topology::TcpTopology;
use crate::cluster_meta::advertised_cluster_name;
use crate::server_error::ServerError;
use crate::shell::ServerShard;
use configs::server::ServerConfig;
use futures::FutureExt;
use iggy_ipc::config::{ServerService, server_config};
use iggy_ipc::handshake::{Accepted, ConnectReply, ConnectRequest, ConnectStatus, IPC_VERSION};
use iggy_ipc::iceoryx2::identifiers::UniqueNodeId;
use iggy_ipc::link::{IPC_BORROW_CHUNKS, IPC_WINDOW_CHUNKS};
use iggy_ipc::name::{Instance, ServerKey};
use iggy_ipc::nodes::{IPC_DEAD_CLIENT_SWEEP_INTERVAL, other_release_files, sweep_dead_nodes};
use iggy_ipc::stream::StreamLimits;
use message_bus::client_listener::ipc::{self as ipc_listener, IpcConnectFn, IpcConnectListener};
use message_bus::installer::conn_info::ClientTransportKind;
use message_bus::installer::ipc::{IpcClientSetup, IpcFrame};
use message_bus::lifecycle::ShutdownToken;
use message_bus::transports::ipc::IpcEndpoint;
use message_bus::{ConnectionCap, IggyMessageBus};
use server_common::fs_utils::run_blocking;
use shard::GatheredClients;
use shard::coordinator::ShardZeroCoordinator;
use std::cell::RefCell;
use std::future;
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, PoisonError};
use tracing::{info, warn};

const SWEEP_THREAD_NAME: &str = "iggy-ipc-sweep";

/// One shard at a time creates its iceoryx2 objects.
///
/// iceoryx2 changes the umask of the whole process while it binds the
/// socket of a listener, and it creates directories of its own for each
/// node. The lock keeps the directories of one shard out of the bind of
/// another shard.
static ENDPOINT_START: Mutex<()> = Mutex::new(());

/// What shard 0 keeps from its start until its connect listener runs.
pub struct Started {
    boot: u64,
    key: ServerKey,
    endpoint: Rc<IpcEndpoint>,
    listener: IpcConnectListener,
}

pub(super) fn prepare(config: &ServerConfig) -> Result<Option<u64>, ServerError> {
    if !config.ipc.enabled {
        return Ok(None);
    }
    let ipc_config = server_config();
    let sweep = sweep_dead_nodes::<ServerService>(&ipc_config).map_err(IpcBootError::Nodes)?;
    if sweep.cleaned > 0 || sweep.failed > 0 {
        info!(
            cleaned = sweep.cleaned,
            failed = sweep.failed,
            "removed the shared memory objects of dead processes"
        );
    }
    let other_release = other_release_files(&ipc_config);
    if !other_release.is_empty() {
        warn!(
            files = ?other_release,
            "shared memory files of an Iggy build with another iceoryx2 release exist. \
             This server does not use or remove them. Remove them after the last process \
             of that release stopped"
        );
    }
    Ok(Some(rand::random()))
}

/// Each socket bind of iceoryx2 changes the umask of the process for a
/// moment, so a directory that another thread creates in that moment has
/// no search bit. The first directory of a boot comes from the recovery of
/// shard 0, and a peer creates nothing before shard 0 hands it the
/// metadata. So the peers create their endpoints first, and shard 0 waits
/// for all of them, binds its own sockets, and only then recovers.
#[expect(
    clippy::future_not_send,
    reason = "compio runs each shard on one thread, so its futures never move"
)]
pub(super) async fn start_shard(
    bus: &Rc<IggyMessageBus>,
    config: &ServerConfig,
    topology: &TcpTopology,
    boot: Option<IpcBoot>,
    total_shards: u16,
    shutdown_flag: &Arc<AtomicBool>,
) -> Result<Option<Started>, ServerError> {
    let Some((boot, endpoints)) = boot else {
        return Ok(None);
    };
    let key = server_key(config, topology)?;
    let poll_interval = config.sharding.shutdown_poll_interval.get_duration();
    match endpoints {
        BootstrapBarrier::Waiter { ready_tx } => {
            start_endpoint(bus, config, &key, boot)?;
            signal_bootstrap_complete(bus.shard_id(), &ready_tx, shutdown_flag, poll_interval)
                .await
                .map_err(|_| IpcBootError::StartAborted)?;
            Ok(None)
        }
        BootstrapBarrier::Owner { ready_rx } => {
            let peers = usize::from(total_shards.saturating_sub(1));
            await_bootstrap_complete(&ready_rx, peers, shutdown_flag, poll_interval)
                .await
                .map_err(|_| IpcBootError::StartAborted)?;
            let endpoint = start_endpoint(bus, config, &key, boot)?;
            let listener = ipc_listener::bind(&endpoint, &key).map_err(IpcBootError::Listen)?;
            Ok(Some(Started {
                boot,
                key,
                endpoint,
                listener,
            }))
        }
    }
}

fn start_endpoint(
    bus: &Rc<IggyMessageBus>,
    config: &ServerConfig,
    key: &ServerKey,
    boot: u64,
) -> Result<Rc<IpcEndpoint>, IpcBootError> {
    let _turn = ENDPOINT_START
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    Ok(bus.start_ipc(
        &server_config(),
        &key.shard_wake(boot, bus.shard_id()),
        stream_limits(config)?,
    )?)
}

pub(super) fn start_listener(
    shard: &Rc<ServerShard>,
    coordinator: &Rc<ShardZeroCoordinator>,
    connections: &Rc<ConnectionCap>,
    config: &ServerConfig,
    topology: &TcpTopology,
    started: Started,
) -> Result<(), ServerError> {
    let Started {
        boot,
        key,
        endpoint,
        listener,
    } = started;
    let bus = &shard.bus;
    let limits = endpoint.limits();
    let watched = Rc::new(RefCell::new(Vec::new()));
    let on_request = connect_fn(Handshake {
        shard: Rc::clone(shard),
        coordinator: Rc::clone(coordinator),
        connections: Rc::clone(connections),
        watched: Rc::clone(&watched),
        cluster_name: advertised_cluster_name(&config.cluster).to_owned(),
        replica_id: topology.self_replica_id,
        refused_by: endpoint.node_id(),
        boot,
        chunk: u32::try_from(limits.chunk().get())
            .map_err(|_| IpcBootError::ChunkSize(config.ipc.chunk_size.as_bytes_u64()))?,
    });
    bus.track_background(compio::runtime::spawn(ipc_listener::run(
        listener,
        bus.token(),
        on_request,
    )));
    bus.track_background(compio::runtime::spawn(sweep(
        watched,
        Rc::clone(coordinator),
        bus.token(),
    )));
    info!(%key, "shared memory link serves local clients");
    Ok(())
}

/// A client builds the key from the roster reply, so the key has the
/// cluster name and the replica id of that reply. The key needs its
/// instance before any listener binds, so a TCP port that the OS picks
/// cannot name the link.
fn server_key(config: &ServerConfig, topology: &TcpTopology) -> Result<ServerKey, IpcBootError> {
    let port = topology.client_listen_addr.port();
    if config.ipc.name.is_empty() && port == 0 {
        return Err(IpcBootError::PortUnknown);
    }
    let instance = Instance::new(&config.ipc.name, port)?;
    Ok(ServerKey::new(
        advertised_cluster_name(&config.cluster),
        topology.self_replica_id,
        &instance,
    )?)
}

fn stream_limits(config: &ServerConfig) -> Result<StreamLimits, IpcBootError> {
    let bytes = config.ipc.chunk_size.as_bytes_u64();
    let chunk = usize::try_from(bytes).map_err(|_| IpcBootError::ChunkSize(bytes))?;
    Ok(StreamLimits::new(
        chunk,
        IPC_WINDOW_CHUNKS,
        IPC_BORROW_CHUNKS,
    )?)
}

/// What shard 0 needs to answer a connect request.
struct Handshake {
    shard: Rc<ServerShard>,
    coordinator: Rc<ShardZeroCoordinator>,
    connections: Rc<ConnectionCap>,
    /// Nodes of the client processes that the sweep watches.
    watched: Rc<RefCell<Vec<UniqueNodeId>>>,
    cluster_name: String,
    replica_id: u8,
    /// Node of shard 0, for a reply that names no connection.
    refused_by: UniqueNodeId,
    boot: u64,
    chunk: u32,
}

impl Handshake {
    /// The checks that need no other shard.
    fn admit(&self, request: &ConnectRequest) -> Result<(), ConnectStatus> {
        if request.ipc_version != IPC_VERSION {
            return Err(ConnectStatus::VersionMismatch);
        }
        if request.cluster_name() != Some(self.cluster_name.as_str())
            || request.replica_id != self.replica_id
        {
            return Err(ConnectStatus::WrongServer);
        }
        Ok(())
    }

    #[expect(
        clippy::future_not_send,
        reason = "compio runs each shard on one thread, so its futures never move"
    )]
    async fn connect(&self, request: &ConnectRequest) -> ConnectReply {
        let gathered = self.shard.gather_clients().await;
        let address = match tcp_address(&gathered, request.client_id) {
            Ok(address) => address,
            Err(status) => return self.refuse(status),
        };
        let Some(permit) = self.connections.try_acquire() else {
            return self.refuse(ConnectStatus::Busy);
        };
        let client_node = request.node_id;
        // Before the setup ships: the sweep must know the node of every
        // connection that a shard can hold.
        watch(&self.watched, client_node);
        let (reply, answer) = async_channel::bounded(1);
        let delegated = self
            .coordinator
            .delegate_ipc_client(address, |meta| IpcClientSetup {
                meta,
                nonce: request.nonce,
                client_node,
                permit,
                reply,
            });
        let target = match delegated {
            Ok(target) => target,
            Err(error) => {
                warn!(?error, "cannot hand a shared memory client to its shard");
                return self.refuse(ConnectStatus::Busy);
            }
        };
        match answer.recv().await {
            Ok(Ok(accepted)) => {
                info!(
                    target,
                    slot = accepted.slot,
                    "shared memory client accepted"
                );
                ConnectReply::accepted(
                    accepted.node_id,
                    Accepted {
                        boot: self.boot,
                        shard: target,
                        slot: accepted.slot,
                        chunk: self.chunk,
                        window: IPC_WINDOW_CHUNKS,
                        borrow: IPC_BORROW_CHUNKS,
                    },
                )
            }
            Ok(Err(status)) => self.refuse(status),
            // The shard dropped the setup without an answer.
            Err(_) => self.refuse(ConnectStatus::Failed),
        }
    }

    const fn refuse(&self, status: ConnectStatus) -> ConnectReply {
        ConnectReply::refused(self.refused_by, status)
    }
}

/// The address that this server saw on a TCP connection that the client
/// bound. A client moves only such a connection, so the server that it
/// dialed holds one. A client reaches a server through a name, so another
/// server on the host can get the request. That server can hold the
/// client id in a client table from a copy of the data, but no connection.
/// With the observed address, the roster answer and the external login
/// data of the link match those of the TCP connection.
fn tcp_address(gathered: &GatheredClients, client_id: u128) -> Result<SocketAddr, ConnectStatus> {
    gathered
        .clients
        .iter()
        .find(|client| {
            client.vsr_client_id == Some(client_id)
                && matches!(
                    client.transport,
                    ClientTransportKind::Tcp | ClientTransportKind::TcpTls
                )
        })
        .map(|client| client.address)
        // The connection can be on a shard that did not answer.
        .ok_or(if gathered.complete {
            ConnectStatus::WrongServer
        } else {
            ConnectStatus::Busy
        })
}

fn connect_fn(handshake: Handshake) -> IpcConnectFn {
    let handshake = Rc::new(handshake);
    Rc::new(move |request: &ConnectRequest| {
        if let Err(status) = handshake.admit(request) {
            return future::ready(handshake.refuse(status)).boxed_local();
        }
        let request = *request;
        let handshake = Rc::clone(&handshake);
        async move { handshake.connect(&request).await }.boxed_local()
    })
}

fn watch(watched: &RefCell<Vec<UniqueNodeId>>, node: UniqueNodeId) {
    let mut watched = watched.borrow_mut();
    if !watched.contains(&node) {
        watched.push(node);
    }
}

/// Dead client nodes, each with the shards that did not take its frame yet.
///
/// A killed client sends no wake, so only this frame ends the readers of
/// its connections. A shard with a full inbox refuses the frame, and the
/// next pass sends it again.
#[derive(Default)]
struct DeadNodes(Vec<(UniqueNodeId, Vec<u16>)>);

impl DeadNodes {
    /// Moves every node of `snapshot` that is not in `live` from `watched`
    /// to this list. `snapshot` holds the nodes that were watched before
    /// the listing of `live` started, so a node that appeared during the
    /// listing is not judged by it.
    fn collect(
        &mut self,
        watched: &RefCell<Vec<UniqueNodeId>>,
        snapshot: &[UniqueNodeId],
        live: &[UniqueNodeId],
        total_shards: u16,
    ) {
        for node in snapshot.iter().filter(|node| !live.contains(node)) {
            watched.borrow_mut().retain(|watched| watched != node);
            self.0.push((*node, (0..total_shards).collect()));
        }
    }

    /// Sends each node to the shards that still need it. `send` returns
    /// false if the shard refused the frame.
    fn notify(&mut self, mut send: impl FnMut(u16, UniqueNodeId) -> bool) {
        self.0.retain_mut(|(node, shards)| {
            shards.retain(|shard| !send(*shard, *node));
            !shards.is_empty()
        });
    }
}

/// Finds client processes that stopped without a close, removes what they
/// left, and tells every shard to close their connections.
#[expect(
    clippy::future_not_send,
    reason = "compio runs each shard on one thread, so its futures never move"
)]
async fn sweep(
    watched: Rc<RefCell<Vec<UniqueNodeId>>>,
    coordinator: Rc<ShardZeroCoordinator>,
    token: ShutdownToken,
) {
    let mut dead = DeadNodes::default();
    loop {
        futures::select! {
            () = token.wait().fuse() => return,
            () = compio::time::sleep(IPC_DEAD_CLIENT_SWEEP_INTERVAL).fuse() => {}
        }
        let snapshot = watched.borrow().clone();
        // The listing reads and removes files, so it runs off the shard. It
        // also runs with no node watched: a client that died before its
        // admission, and a removal that failed, leave files too.
        let listed = run_blocking(SWEEP_THREAD_NAME, || {
            sweep_dead_nodes::<ServerService>(&server_config()).map_err(io::Error::other)
        })
        .await;
        match listed {
            Ok(listed) => dead.collect(
                &watched,
                &snapshot,
                &listed.live,
                coordinator.total_shards(),
            ),
            Err(error) => warn!(%error, "cannot list the nodes of shared memory clients"),
        }
        dead.notify(|shard, node| {
            coordinator
                .send_ipc_frame(shard, IpcFrame::NodeDead(node))
                .is_ok()
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_ipc::config::node;
    use iggy_ipc::iceoryx2::prelude::{FileName, SemanticString};
    use iggy_ipc::nodes::remove_prefix_files;
    use shard::ConnectedClientInfo;

    const SHARDS: u16 = 3;
    const CLIENT: u128 = 7;
    const OTHER_CLIENT: u128 = 8;

    fn connection(
        vsr_client_id: Option<u128>,
        transport: ClientTransportKind,
        port: u16,
    ) -> ConnectedClientInfo {
        ConnectedClientInfo {
            client_id: u128::from(port),
            vsr_client_id,
            user_id: None,
            transport,
            address: SocketAddr::from(([127, 0, 0, 1], port)),
            sdk_name: None,
            sdk_version: None,
            protocol_version: None,
        }
    }

    /// The link of the client and the connections of others, but no TCP
    /// connection that the client bound.
    fn without_tcp_connection(complete: bool) -> GatheredClients {
        GatheredClients {
            clients: vec![
                connection(Some(CLIENT), ClientTransportKind::Ipc, 1),
                connection(None, ClientTransportKind::Tcp, 2),
                connection(Some(OTHER_CLIENT), ClientTransportKind::Tcp, 3),
                connection(Some(CLIENT), ClientTransportKind::Ws, 4),
            ],
            complete,
        }
    }

    #[test]
    fn given_a_tcp_connection_that_the_client_bound_when_it_connects_should_use_its_address() {
        let mut gathered = without_tcp_connection(true);
        gathered
            .clients
            .push(connection(Some(CLIENT), ClientTransportKind::TcpTls, 5));

        assert_eq!(
            tcp_address(&gathered, CLIENT),
            Ok(SocketAddr::from(([127, 0, 0, 1], 5)))
        );
    }

    #[test]
    fn given_no_tcp_connection_of_the_client_when_it_connects_should_refuse_as_wrong_server() {
        assert_eq!(
            tcp_address(&without_tcp_connection(true), CLIENT),
            Err(ConnectStatus::WrongServer)
        );
    }

    #[test]
    fn given_a_shard_that_did_not_answer_when_the_client_connects_should_refuse_as_busy() {
        assert_eq!(
            tcp_address(&without_tcp_connection(false), CLIENT),
            Err(ConnectStatus::Busy)
        );
    }

    /// Three node ids. The nodes are gone when this returns, and the
    /// tests need only the ids.
    fn node_ids() -> [UniqueNodeId; 3] {
        let mut config = server_config();
        let prefix = format!("iggyt_{}_server_", std::process::id());
        config.global.prefix = FileName::new(prefix.as_bytes()).unwrap();
        let ids = [(); 3].map(|()| *node::<ServerService>(&config).unwrap().id());
        remove_prefix_files(&prefix).unwrap();
        ids
    }

    #[test]
    fn given_a_watched_node_that_is_not_live_when_collecting_should_tell_every_shard_once() {
        let [gone, live, late] = node_ids();
        let watched = RefCell::new(vec![gone, live, late]);
        let mut dead = DeadNodes::default();

        // `late` became watched after the listing started.
        dead.collect(&watched, &[gone, live], &[live], SHARDS);

        assert_eq!(*watched.borrow(), [live, late]);
        let mut sent = Vec::new();
        dead.notify(|shard, node| {
            sent.push((shard, node));
            true
        });
        assert_eq!(sent, [(0, gone), (1, gone), (2, gone)]);
        dead.notify(|_, _| panic!("every shard took the frame"));
    }

    #[test]
    fn given_a_shard_that_refuses_the_frame_when_notifying_should_send_it_again_to_that_shard() {
        let [gone, _, _] = node_ids();
        let watched = RefCell::new(vec![gone]);
        let mut dead = DeadNodes::default();
        dead.collect(&watched, &[gone], &[], SHARDS);

        dead.notify(|shard, _| shard != 1);

        let mut sent = Vec::new();
        dead.notify(|shard, node| {
            sent.push((shard, node));
            true
        });
        assert_eq!(sent, [(1, gone)]);
    }
}
