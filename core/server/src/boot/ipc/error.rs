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

//! Why the shared memory link for clients on this host cannot start.
//!
//! `ServerError` wraps this error, and the boot hooks of the link return
//! `ServerError`. So this module uses no other module of the crate, and the
//! module graph of the crate stays free of cycles.

use iggy_ipc::iceoryx2::node::NodeListFailure;
use iggy_ipc::name::NameError;
use iggy_ipc::stream::LimitsError;
use message_bus::client_listener::ipc::IpcListenError;
use message_bus::transports::ipc::IpcEndpointError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum IpcBootError {
    #[error("the key of the shared memory link is invalid: {0}")]
    Name(#[from] NameError),
    #[error(
        "ipc.enabled needs ipc.name when the TCP port is 0, because the port names the link before a listener binds"
    )]
    PortUnknown,
    #[error("ipc.chunk_size of {0} bytes does not fit this target")]
    ChunkSize(u64),
    #[error("ipc.chunk_size gives invalid limits for the shared memory link: {0}")]
    Limits(#[from] LimitsError),
    #[error("cannot list the iceoryx2 nodes: {0}")]
    Nodes(NodeListFailure),
    #[error(transparent)]
    Endpoint(#[from] IpcEndpointError),
    #[error(transparent)]
    Listen(#[from] IpcListenError),
    #[error(
        "the shared memory link stopped its start, because another shard failed before it \
         created its endpoint"
    )]
    StartAborted,
}
