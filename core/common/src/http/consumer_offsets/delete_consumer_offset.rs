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

use crate::ConsumerKind;
use serde::{Deserialize, Serialize};

/// The HTTP query of a consumer offset delete. The path names the stream, the
/// topic and the consumer.
#[derive(Debug, Serialize, Deserialize)]
pub struct DeleteConsumerOffset {
    /// The kind of the consumer, a single consumer when absent.
    #[serde(default)]
    pub consumer_kind: ConsumerKind,
    /// The partition of the offset. The server refuses a request without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_id: Option<u32>,
}
