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

use crate::{Consumer, PartitionContext};
use serde::{Deserialize, Serialize};

/// The HTTP body of a consumer offset store. The path names the stream and
/// the topic.
#[derive(Debug, Serialize, Deserialize)]
pub struct StoreConsumerOffset {
    /// The consumer whose offset to store.
    #[serde(flatten)]
    pub consumer: Consumer,
    /// The partition of the offset. The server refuses a request without it.
    pub partition_id: Option<u32>,
    /// The offset to store.
    pub offset: u64,
    /// A store captured under this context is refused once the partition is
    /// deleted or recreated. Without one, the server fences the store with the
    /// context current when it receives it.
    #[serde(default)]
    pub context: Option<PartitionContext>,
}
