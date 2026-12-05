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

//! Shared wire primitives reused across request and response types.

pub mod ack_level;
pub mod cluster;
pub mod consumer;
pub mod identifier;
pub mod metadata_changes;
pub mod options;
pub mod page;
pub mod partition_assignment;
pub mod partition_history;
pub mod partition_status;
pub mod partitioning;
pub mod permissions;
pub mod polling_strategy;
pub mod user_headers;
