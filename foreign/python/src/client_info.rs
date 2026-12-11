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

use iggy::prelude::{
    ClientInfo as RustClientInfo, ClientInfoDetails as RustClientInfoDetails,
    ConsumerGroupInfo as RustConsumerGroupInfo,
};
use pyo3::prelude::*;
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pymethods};

/// A client connected to the server, as `get_clients` lists it.
///
/// A client is one connection. A user can be logged in on several clients.
#[gen_stub_pyclass]
#[pyclass(frozen)]
pub struct ClientInfo {
    inner: RustClientInfo,
}

impl From<RustClientInfo> for ClientInfo {
    fn from(client: RustClientInfo) -> Self {
        Self { inner: client }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl ClientInfo {
    /// The unique identifier (numeric) of the client.
    #[getter]
    pub const fn client_id(&self) -> u32 {
        self.inner.client_id
    }

    /// The unique identifier (numeric) of the user the client logged in as,
    /// or `None` when the client is not logged in.
    #[getter]
    #[gen_stub(override_return_type(type_repr = "builtins.int | None"))]
    pub const fn user_id(&self) -> Option<u32> {
        self.inner.user_id
    }

    /// The address of the client as the server sees it, for example
    /// `192.0.2.10:52344`.
    #[getter]
    pub fn address(&self) -> &str {
        &self.inner.address
    }

    /// The transport of the client: `"TCP"`, `"QUIC"` or `"WebSocket"`, or
    /// `"Unknown"` for a transport this SDK does not know. A TLS connection
    /// reports its base transport. The server tracks HTTP clients separately,
    /// so `get_client` and `get_clients` never return one.
    #[getter]
    pub fn transport(&self) -> &str {
        &self.inner.transport
    }

    /// The number of consumer groups the client has joined.
    #[getter]
    pub const fn consumer_groups_count(&self) -> u32 {
        self.inner.consumer_groups_count
    }
}

/// A connected client with the consumer groups it has joined, as `get_me`
/// and `get_client` return it.
#[gen_stub_pyclass]
#[pyclass(frozen)]
pub struct ClientInfoDetails {
    inner: RustClientInfoDetails,
}

impl From<RustClientInfoDetails> for ClientInfoDetails {
    fn from(client: RustClientInfoDetails) -> Self {
        Self { inner: client }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl ClientInfoDetails {
    /// The unique identifier (numeric) of the client.
    #[getter]
    pub const fn client_id(&self) -> u32 {
        self.inner.client_id
    }

    /// The unique identifier (numeric) of the user the client logged in as,
    /// or `None` when the client is not logged in.
    #[getter]
    #[gen_stub(override_return_type(type_repr = "builtins.int | None"))]
    pub const fn user_id(&self) -> Option<u32> {
        self.inner.user_id
    }

    /// The address of the client as the server sees it, for example
    /// `192.0.2.10:52344`.
    #[getter]
    pub fn address(&self) -> &str {
        &self.inner.address
    }

    /// The transport of the client: `"TCP"`, `"QUIC"` or `"WebSocket"`, or
    /// `"Unknown"` for a transport this SDK does not know. A TLS connection
    /// reports its base transport. The server tracks HTTP clients separately,
    /// so `get_client` and `get_clients` never return one.
    #[getter]
    pub fn transport(&self) -> &str {
        &self.inner.transport
    }

    /// The number of consumer groups the client has joined.
    #[getter]
    pub const fn consumer_groups_count(&self) -> u32 {
        self.inner.consumer_groups_count
    }

    /// The consumer groups the client has joined.
    ///
    /// Each read builds a new list of new objects. `ConsumerGroupInfo` has no
    /// `__eq__`, so `==` between groups from two reads is `False`. Compare
    /// their ids instead.
    #[getter]
    pub fn consumer_groups(&self) -> Vec<ConsumerGroupInfo> {
        self.inner
            .consumer_groups
            .iter()
            .map(ConsumerGroupInfo::from)
            .collect()
    }
}

/// A consumer group a client has joined.
#[gen_stub_pyclass]
#[pyclass(frozen)]
pub struct ConsumerGroupInfo {
    inner: RustConsumerGroupInfo,
}

impl From<&RustConsumerGroupInfo> for ConsumerGroupInfo {
    fn from(group: &RustConsumerGroupInfo) -> Self {
        Self {
            inner: group.clone(),
        }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl ConsumerGroupInfo {
    /// The unique identifier (numeric) of the stream.
    #[getter]
    pub const fn stream_id(&self) -> u32 {
        self.inner.stream_id
    }

    /// The unique identifier (numeric) of the topic within the stream.
    #[getter]
    pub const fn topic_id(&self) -> u32 {
        self.inner.topic_id
    }

    /// The unique identifier (numeric) of the consumer group within the topic.
    #[getter]
    pub const fn group_id(&self) -> u32 {
        self.inner.group_id
    }
}
