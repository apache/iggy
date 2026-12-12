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

use super::consumer_group_id::ConsumerGroupId;
use super::consumer_kind::ConsumerKind;
use std::sync::atomic::{AtomicU64, Ordering};

/// The stored offset of one consumer or consumer group in one partition.
#[derive(Debug)]
pub struct ConsumerOffset {
    /// Whether a consumer or a consumer group stores the offset.
    pub kind: ConsumerKind,
    /// Id of the consumer or the consumer group.
    pub consumer_id: u32,
    /// The stored offset.
    pub offset: AtomicU64,
    /// Path of the file that persists the offset.
    pub path: String,
}

impl Clone for ConsumerOffset {
    fn clone(&self) -> Self {
        Self {
            kind: self.kind,
            consumer_id: self.consumer_id,
            offset: AtomicU64::new(self.offset.load(Ordering::Relaxed)),
            path: self.path.clone(),
        }
    }
}

impl ConsumerOffset {
    /// Offset 0 of the consumer `consumer_id`, persisted in the directory
    /// `path`.
    #[must_use]
    pub fn default_for_consumer(consumer_id: u32, path: &str) -> Self {
        Self {
            kind: ConsumerKind::Consumer,
            consumer_id,
            offset: AtomicU64::new(0),
            path: format!("{path}/{consumer_id}"),
        }
    }

    /// Offset 0 of the consumer group `consumer_group_id`, persisted in the
    /// directory `path`.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "consumer group ids are u32 on the wire, so the usize id fits u32"
    )]
    pub fn default_for_consumer_group(consumer_group_id: ConsumerGroupId, path: &str) -> Self {
        Self {
            kind: ConsumerKind::ConsumerGroup,
            consumer_id: consumer_group_id.0 as u32,
            offset: AtomicU64::new(0),
            path: format!("{path}/{}", consumer_group_id.0),
        }
    }

    /// An offset with every field given.
    #[must_use]
    pub const fn new(kind: ConsumerKind, consumer_id: u32, offset: u64, path: String) -> Self {
        Self {
            kind,
            consumer_id,
            offset: AtomicU64::new(offset),
            path,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clone_preserves_offset_value() {
        let offset = ConsumerOffset::new(ConsumerKind::Consumer, 42, 12345, "path".to_string());
        let cloned = offset.clone();
        assert_eq!(
            offset.offset.load(Ordering::Relaxed),
            cloned.offset.load(Ordering::Relaxed)
        );
    }
}
