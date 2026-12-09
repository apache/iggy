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

//! The connect service: the handshake between a client slot and shard 0.
//!
//! The service name comes from the server key and is stable over server
//! restarts. A client holds its ports only during one handshake, so a dead
//! server does not keep the service alive through its clients.

use crate::config::{InvalidServiceName, service_name};
use crate::handshake::{ConnectReply, ConnectRequest};
use crate::name::ServerKey;
use iceoryx2::active_request::ActiveRequest;
use iceoryx2::node::Node;
use iceoryx2::port::client::Client;
use iceoryx2::port::server::Server;
use iceoryx2::prelude::{BackpressureStrategy, Config, MessagingPattern};
use iceoryx2::service::builder::request_response::{
    Builder, RequestResponseOpenError, RequestResponseOpenOrCreateError,
};
use iceoryx2::service::port_factory::client::ClientCreateError;
use iceoryx2::service::port_factory::request_response::PortFactory;
use iceoryx2::service::port_factory::server::ServerCreateError;
use iceoryx2::service::{Service, ServiceDetailsError};
use thiserror::Error;

/// Client processes that can run a handshake with one server at one time.
pub const IPC_MAX_CLIENT_PROCESSES: usize = 64;

/// Port factory of the connect service. A request is a [`ConnectRequest`],
/// and its one reply is a [`ConnectReply`].
pub type ConnectService<S> = PortFactory<S, ConnectRequest, (), ConnectReply, ()>;
/// Server port of the connect service. The service admits one, and shard 0
/// holds it.
pub type ConnectServer<S> = Server<S, ConnectRequest, (), ConnectReply, ()>;
/// Client port of the connect service. [`client`] creates one with at most
/// one request in flight.
pub type ConnectClient<S> = Client<S, ConnectRequest, (), ConnectReply, ()>;
/// A request that the server holds until it sends the reply.
pub type HeldConnectRequest<S> = ActiveRequest<S, ConnectRequest, (), ConnectReply, ()>;

/// A failure to open the connect service or to create one of its ports.
#[derive(Debug, Error)]
pub enum ConnectServiceError {
    /// iceoryx2 refuses the service name of the key.
    #[error(transparent)]
    Name(#[from] InvalidServiceName),
    /// iceoryx2 refuses to open or create the service. A service of an
    /// earlier boot with lower limits is such a case.
    #[error("cannot open or create the connect service: {0}")]
    OpenOrCreate(RequestResponseOpenOrCreateError),
    /// iceoryx2 refuses to open the service. A missing service is such a
    /// case.
    #[error("cannot open the connect service: {0}")]
    Open(RequestResponseOpenError),
    /// iceoryx2 refuses the server port. A second live server with the same
    /// key is such a case.
    #[error(
        "cannot create the server port of the connect service: {0}. Another server on this host can hold the same key, and a different ipc.name gives this server its own key."
    )]
    Server(ServerCreateError),
    /// iceoryx2 refuses a client port. A full client limit is such a case,
    /// and it ends when another handshake ends.
    #[error("cannot create the client port of the connect service: {0}")]
    Client(ClientCreateError),
    /// iceoryx2 cannot read the files of the service.
    #[error("cannot read whether the connect service exists: {0}")]
    Details(ServiceDetailsError),
}

/// Opens the connect service of `key`, or creates it. The server calls
/// this at boot, after the cleanup of dead nodes.
///
/// # Errors
///
/// Returns an error if iceoryx2 refuses the service. A service of an
/// earlier boot with lower limits is such a case.
pub fn open_or_create<S: Service>(
    node: &Node<S>,
    key: &ServerKey,
) -> Result<ConnectService<S>, ConnectServiceError> {
    builder(node, key)?
        .open_or_create()
        .map_err(ConnectServiceError::OpenOrCreate)
}

/// Tells whether the connect service of `key` exists under `config`. It
/// needs no node and only reads files, so a slot calls it before its
/// process creates a node.
///
/// # Errors
///
/// Returns an error if iceoryx2 cannot read the files of the service.
pub fn exists<S: Service>(config: &Config, key: &ServerKey) -> Result<bool, ConnectServiceError> {
    S::does_exist(
        &service_name(&key.connect())?,
        config,
        MessagingPattern::RequestResponse,
    )
    .map_err(ConnectServiceError::Details)
}

/// Opens the connect service of `key`. A slot calls this after [`exists`]
/// found the service, which can be gone by then.
///
/// # Errors
///
/// Returns an error if the service does not exist or iceoryx2 refuses it.
pub fn open<S: Service>(
    node: &Node<S>,
    key: &ServerKey,
) -> Result<ConnectService<S>, ConnectServiceError> {
    builder(node, key)?
        .open()
        .map_err(ConnectServiceError::Open)
}

/// Creates the one server port. A second live server with the same key
/// gets an error here.
///
/// # Errors
///
/// Returns an error if iceoryx2 refuses the port.
pub fn server<S: Service>(
    service: &ConnectService<S>,
) -> Result<ConnectServer<S>, ConnectServiceError> {
    service
        .server_builder()
        .max_loaned_responses_per_request(1)
        // The default strategy waits for a free slot without a limit.
        .backpressure_strategy(BackpressureStrategy::DiscardData)
        .create()
        .map_err(ConnectServiceError::Server)
}

/// Creates a client port for one handshake.
///
/// # Errors
///
/// Returns an error if iceoryx2 refuses the port. A full client limit is
/// such a case, and it ends when another handshake ends.
pub fn client<S: Service>(
    service: &ConnectService<S>,
) -> Result<ConnectClient<S>, ConnectServiceError> {
    service
        .client_builder()
        .max_active_requests(1)
        .backpressure_strategy(BackpressureStrategy::DiscardData)
        .create()
        .map_err(ConnectServiceError::Client)
}

fn builder<S: Service>(
    node: &Node<S>,
    key: &ServerKey,
) -> Result<Builder<ConnectRequest, (), ConnectReply, (), S>, ConnectServiceError> {
    Ok(node
        .service_builder(&service_name(&key.connect())?)
        .request_response::<ConnectRequest, ConnectReply>()
        // A request goes to every server port, so one port is the limit.
        .max_servers(1)
        .max_clients(IPC_MAX_CLIENT_PROCESSES)
        .max_nodes(IPC_MAX_CLIENT_PROCESSES + 1)
        .max_active_requests_per_client(1)
        .max_loaned_requests(1)
        .max_response_buffer_size(1)
        .max_borrowed_responses_per_pending_response(1)
        .enable_safe_overflow_for_requests(false)
        .enable_safe_overflow_for_responses(false)
        .enable_fire_and_forget_requests(false))
}
