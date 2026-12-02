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

//! Kafka wire protocol pieces shared by every Apache Iggy host of the protocol: the pre-decode
//! bounds guard, the codec helpers, the SASL and ACL encoders, and record batch conversion.
//! Nothing here touches a socket or an async runtime, so a separate gateway and an in-process
//! host run the same code.

pub mod acl;
pub mod api;
pub mod api_versions;
pub mod bounds_guard;
pub mod codec;
pub mod consumer_offsets;

pub mod dedup;
pub mod describe_log_dirs;

pub mod error;
pub mod header;
pub mod records;
pub mod sasl;
pub mod wire_len;

pub use error::{KafkaWireError, Result};
