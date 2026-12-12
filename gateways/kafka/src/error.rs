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

//! The error that ends a gateway operation: a configuration the gateway cannot run with, an I/O
//! failure, a failed Iggy call, or a Kafka frame that does not decode.

use iggy_kafka_wire::KafkaWireError;
use thiserror::Error;

use crate::bridge::BridgeError;

/// Why a gateway operation failed. When one ends a connection,
/// [`Disconnect::from_error`](crate::observability::Disconnect::from_error) gives the close cause.
#[derive(Debug, Error)]
pub enum KafkaProtocolError {
    /// A setting that the gateway cannot run with, such as a bad bind address or an unreadable
    /// certificate. The message names the setting.
    #[error("invalid server configuration: {0}")]
    InvalidConfig(String),
    /// A socket or file operation failed.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    /// A call to Iggy failed.
    #[error("Iggy bridge error: {0}")]
    Bridge(#[from] BridgeError),
    /// A Kafka frame or message that breaks the wire format: too large, too short, or
    /// malformed.
    #[error(transparent)]
    Wire(#[from] KafkaWireError),
}

pub(crate) type Result<T> = std::result::Result<T, KafkaProtocolError>;
