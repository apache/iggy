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

//! How this node's partition replicas lose primaries and catch up.

use super::ShardMetrics;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::registry::Registry;

#[derive(Clone, Default)]
pub(super) struct CatchUpMetrics {
    primaries_lost: Counter,
}

impl CatchUpMetrics {
    pub(super) fn register(&self, registry: &mut Registry) {
        registry.register(
            "partition_primaries_lost",
            "partition primaries this shard lost in a view change that the node did not ask \
             for, such as a heartbeat quorum loss",
            self.primaries_lost.clone(),
        );
    }
}

impl ShardMetrics {
    /// Count one partition primary that a view change took from this node
    /// without a transfer it asked for.
    pub(crate) fn record_partition_primary_lost(&self) {
        let _: u64 = self.catch_up.primaries_lost.inc();
    }

    /// Snapshot of `partition_primaries_lost`. Test/simulator accessor.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partition_primaries_lost_value(&self) -> u64 {
        self.catch_up.primaries_lost.get()
    }
}
