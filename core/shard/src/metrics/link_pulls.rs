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

//! What the link pulls into each linked shadow partition whose primary is on
//! this shard.

use super::ShardMetrics;
use crate::link_pulls::PullState;
use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::registry::Registry;

/// Label of the metrics of one linked shadow partition: the origin it pulls
/// from and its ids in this cluster.
#[derive(Clone, Hash, Eq, PartialEq, EncodeLabelSet, Debug)]
pub struct LinkedPartitionLabel {
    pub(crate) origin: String,
    pub(crate) stream_id: u32,
    pub(crate) topic_id: u32,
    pub(crate) partition_id: u32,
}

/// Label of the `geo_link_pull_state` gauge: a partition and one state.
#[derive(Clone, Hash, Eq, PartialEq, EncodeLabelSet, Debug)]
struct LinkedPartitionStateLabel {
    origin: String,
    stream_id: u32,
    topic_id: u32,
    partition_id: u32,
    state: &'static str,
}

#[derive(Clone, Default)]
pub(super) struct LinkPullMetrics {
    offset_lag: Family<LinkedPartitionLabel, Gauge>,
    time_lag_ms: Family<LinkedPartitionLabel, Gauge>,
    pulled_bytes: Family<LinkedPartitionLabel, Counter>,
    pulled_batches: Family<LinkedPartitionLabel, Counter>,
    bucket_bytes: Family<LinkedPartitionLabel, Counter>,
    bucket_batches: Family<LinkedPartitionLabel, Counter>,
    skipped_offsets: Family<LinkedPartitionLabel, Counter>,
    refused_position_stores: Family<LinkedPartitionLabel, Counter>,
    state: Family<LinkedPartitionStateLabel, Gauge>,
}

impl LinkPullMetrics {
    pub(super) fn register(&self, registry: &mut Registry) {
        registry.register(
            "geo_link_offset_lag",
            "Offsets that the origin committed and the linked shadow partition does not hold yet",
            self.offset_lag.clone(),
        );
        registry.register(
            "geo_link_time_lag_milliseconds",
            "How long ago the origin stored the last batch that the linked shadow partition appended, \
             0 while it holds all the origin committed",
            self.time_lag_ms.clone(),
        );
        registry.register(
            "geo_link_pulled_bytes",
            "Bytes of batches that the link appended to the linked shadow partition",
            self.pulled_bytes.clone(),
        );
        registry.register(
            "geo_link_pulled_batches",
            "Batches that the link appended to the linked shadow partition",
            self.pulled_batches.clone(),
        );
        registry.register(
            "geo_link_bucket_bytes",
            "Bytes of batches that the linked shadow partition took from the origin's bucket",
            self.bucket_bytes.clone(),
        );
        registry.register(
            "geo_link_bucket_batches",
            "Batches that the linked shadow partition took from the origin's bucket",
            self.bucket_batches.clone(),
        );
        registry.register(
            "geo_link_skipped_offsets",
            "Offsets that the linked shadow partition will never hold: the origin removed them \
             before the link pulled them",
            self.skipped_offsets.clone(),
        );
        registry.register(
            "geo_link_refused_position_stores",
            "Stores of the position of the linked shadow partition that the origin refused, so \
             that its retention does not hold what the link did not pull yet",
            self.refused_position_stores.clone(),
        );
        registry.register(
            "geo_link_pull_state",
            "1 for the state of the pull of the linked shadow partition: pulling, catching_up, \
             waiting_for_link, origin_lost_tail or fenced",
            self.state.clone(),
        );
    }
}

impl ShardMetrics {
    pub(crate) fn set_geo_link_lag(&self, label: &LinkedPartitionLabel, offsets: u64, millis: u64) {
        let _: i64 = self
            .link_pulls
            .offset_lag
            .get_or_create(label)
            .set(i64::try_from(offsets).unwrap_or(i64::MAX));
        let _: i64 = self
            .link_pulls
            .time_lag_ms
            .get_or_create(label)
            .set(i64::try_from(millis).unwrap_or(i64::MAX));
    }

    pub(crate) fn record_geo_link_pulled(
        &self,
        label: &LinkedPartitionLabel,
        batches: u64,
        bytes: u64,
    ) {
        let _: u64 = self
            .link_pulls
            .pulled_batches
            .get_or_create(label)
            .inc_by(batches);
        let _: u64 = self
            .link_pulls
            .pulled_bytes
            .get_or_create(label)
            .inc_by(bytes);
    }

    pub(crate) fn record_geo_link_bucket(
        &self,
        label: &LinkedPartitionLabel,
        batches: u64,
        bytes: u64,
    ) {
        let _: u64 = self
            .link_pulls
            .bucket_batches
            .get_or_create(label)
            .inc_by(batches);
        let _: u64 = self
            .link_pulls
            .bucket_bytes
            .get_or_create(label)
            .inc_by(bytes);
    }

    pub(crate) fn record_geo_link_skipped(&self, label: &LinkedPartitionLabel, offsets: u64) {
        let _: u64 = self
            .link_pulls
            .skipped_offsets
            .get_or_create(label)
            .inc_by(offsets);
    }

    pub(crate) fn record_geo_link_refused_position_store(&self, label: &LinkedPartitionLabel) {
        let _: u64 = self
            .link_pulls
            .refused_position_stores
            .get_or_create(label)
            .inc();
    }

    pub(crate) fn set_geo_link_pull_state(&self, label: &LinkedPartitionLabel, state: PullState) {
        for known in PullState::ALL {
            let _: i64 = self
                .link_pulls
                .state
                .get_or_create(&state_label(label, known))
                .set(i64::from(known == state));
        }
    }

    /// Drop the series of a partition that this shard no longer pulls, so
    /// that a scrape does not report a primary that moved elsewhere.
    pub(crate) fn forget_geo_link_partition(&self, label: &LinkedPartitionLabel) {
        let metrics = &self.link_pulls;
        let _: bool = metrics.offset_lag.remove(label);
        let _: bool = metrics.time_lag_ms.remove(label);
        for known in PullState::ALL {
            let _: bool = metrics.state.remove(&state_label(label, known));
        }
    }

    /// The state that the gauge shows for the partition `label`.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn geo_link_pull_state_value(
        &self,
        label: &LinkedPartitionLabel,
    ) -> Option<PullState> {
        PullState::ALL.into_iter().find(|&state| {
            self.link_pulls
                .state
                .get_or_create(&state_label(label, state))
                .get()
                != 0
        })
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn geo_link_skipped_value(&self, label: &LinkedPartitionLabel) -> u64 {
        self.link_pulls.skipped_offsets.get_or_create(label).get()
    }

    #[cfg(test)]
    #[must_use]
    pub(crate) fn geo_link_refused_position_stores_value(
        &self,
        label: &LinkedPartitionLabel,
    ) -> u64 {
        self.link_pulls
            .refused_position_stores
            .get_or_create(label)
            .get()
    }
}

fn state_label(label: &LinkedPartitionLabel, state: PullState) -> LinkedPartitionStateLabel {
    LinkedPartitionStateLabel {
        origin: label.origin.clone(),
        stream_id: label.stream_id,
        topic_id: label.topic_id,
        partition_id: label.partition_id,
        state: state.label(),
    }
}
