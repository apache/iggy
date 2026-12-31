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

//! The prepares and state a backup receives to catch up, and how many of them
//! it already held.

use super::ShardMetrics;
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::registry::Registry;

/// How a partition prepare reached this replica.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrepareDelivery {
    /// Replicated or replayed by the primary.
    Live,
    /// Served by a peer for a pull repair.
    Repair,
}

impl PrepareDelivery {
    const ALL: [Self; 2] = [Self::Live, Self::Repair];

    const fn index(self) -> usize {
        match self {
            Self::Live => 0,
            Self::Repair => 1,
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Repair => "repair",
        }
    }
}

#[derive(Clone, Hash, Eq, PartialEq, EncodeLabelSet, Debug)]
struct DeliveryLabel {
    delivery: &'static str,
}

/// One labelled counter per delivery, resolved once so the per-prepare path
/// takes no family lock.
#[derive(Clone)]
struct ByDelivery {
    family: Family<DeliveryLabel, Counter>,
    counters: [Counter; 2],
}

impl Default for ByDelivery {
    fn default() -> Self {
        let family = Family::<DeliveryLabel, Counter>::default();
        let counters = PrepareDelivery::ALL.map(|delivery| {
            family
                .get_or_create(&DeliveryLabel {
                    delivery: delivery.as_str(),
                })
                .clone()
        });
        Self { family, counters }
    }
}

impl ByDelivery {
    fn inc_by(&self, delivery: PrepareDelivery, value: u64) {
        let _: u64 = self.counters[delivery.index()].inc_by(value);
    }

    #[cfg(any(test, feature = "simulator"))]
    fn get(&self, delivery: PrepareDelivery) -> u64 {
        self.counters[delivery.index()].get()
    }
}

#[derive(Clone, Default)]
pub(super) struct PrepareReceiptMetrics {
    prepares: ByDelivery,
    prepare_bytes: ByDelivery,
    duplicates: ByDelivery,
    duplicate_bytes: ByDelivery,
    state_transfer_bytes: Counter,
}

impl PrepareReceiptMetrics {
    pub(super) fn register(&self, registry: &mut Registry) {
        registry.register(
            "partition_prepares_received",
            "partition prepares this shard received as a backup, by delivery: live from the \
             primary's replication or replay, or repair from a peer's pull repair",
            self.prepares.family.clone(),
        );
        registry.register(
            "partition_prepare_bytes_received",
            "bytes of the partition prepares this shard received as a backup, by delivery",
            self.prepare_bytes.family.clone(),
        );
        registry.register(
            "partition_duplicate_prepares_received",
            "partition prepares this shard received for an op it had already applied or held, \
             by delivery",
            self.duplicates.family.clone(),
        );
        registry.register(
            "partition_duplicate_prepare_bytes_received",
            "bytes of the partition prepares this shard received for an op it had already \
             applied or held, by delivery",
            self.duplicate_bytes.family.clone(),
        );
        registry.register(
            "partition_state_transfer_bytes_received",
            "bytes of partition state transfer chunks this shard received",
            self.state_transfer_bytes.clone(),
        );
    }
}

impl ShardMetrics {
    /// Count one partition prepare of `bytes` that reached this backup by
    /// `delivery`, and whether it already held the op.
    pub(crate) fn record_partition_prepare_received(
        &self,
        delivery: PrepareDelivery,
        bytes: u64,
        duplicate: bool,
    ) {
        let receipts = &self.prepare_receipts;
        receipts.prepares.inc_by(delivery, 1);
        receipts.prepare_bytes.inc_by(delivery, bytes);
        if duplicate {
            receipts.duplicates.inc_by(delivery, 1);
            receipts.duplicate_bytes.inc_by(delivery, bytes);
        }
    }

    pub(crate) fn record_partition_state_chunk_received(&self, bytes: u64) {
        let _: u64 = self.prepare_receipts.state_transfer_bytes.inc_by(bytes);
    }

    /// Prepares and duplicate prepares received by `delivery`.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn partition_prepares_received_value(&self, delivery: PrepareDelivery) -> (u64, u64) {
        let receipts = &self.prepare_receipts;
        (
            receipts.prepares.get(delivery),
            receipts.duplicates.get(delivery),
        )
    }
}
