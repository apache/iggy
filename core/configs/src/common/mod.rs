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

//! Config vocabulary shared across the crate: the generic
//! [`crate::server::ServerConfig`], the HTTP section, and the top-level sections
//! that [`crate::server_config::server::ServerConfig`] composes.

pub mod defaults;
pub mod displays;
pub mod http;
pub mod server;
pub mod system;
pub mod validators;

/// Prefix of the error lines that config validation prints to stderr.
pub const COMPONENT: &str = "CONFIG";
