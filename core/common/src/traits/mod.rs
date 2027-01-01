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

pub mod binary_auth;
pub mod binary_client;
mod binary_impls;
pub mod binary_transport;
pub mod client;
pub mod cluster_client;
pub mod consumer_group_client;
pub mod consumer_offset_client;
pub mod message_client;
pub mod partition_client;
pub mod partitioner;
pub mod personal_access_token_client;
pub mod segment_client;
pub mod sizeable;
pub mod stream_client;
pub mod system_client;
pub mod topic_client;
pub mod user_client;
pub mod validatable;

pub use binary_impls::{
    BinarySendPartitioning, SendTransforms, decode_send_confirmations, fetch_binary_messages,
    look_up_partition_count, preferred_send_partitions, select_counted_partition,
    select_send_partition, send_binary_messages,
};
pub use binary_impls::{binary_sign_in, rust_sdk_version_info, sign_in_request};
pub use binary_impls::{group_cache_key, sync_group_assignment};
