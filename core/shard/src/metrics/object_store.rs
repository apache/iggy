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

use super::{
    FetchRecord, GeoLinkStateLabel, GeoPeerLabel, GeoPeerReasonLabel, GeoPeerRequestLabel,
    POLL_COUNTERS, ShardMetrics, TierStoreCounters,
};
use crate::geo_commits::CommitAnswer;
use crate::peer_links::LinkState;
use prometheus_client::metrics::histogram::Histogram;
use std::time::Duration;

impl ShardMetrics {
    /// Counts a client request by its command `code`. A code that the
    /// command table does not hold counts as `unknown`.
    pub fn record_client_request(&self, code: u32) {
        self.client_requests.record(code);
    }

    /// Counts one answered fetch (109).
    pub fn record_fetch(&self, fetch: &FetchRecord) {
        self.fetches.record(fetch);
    }

    pub(crate) fn record_readiness_push_to_fire(&self, elapsed: Duration) {
        self.readiness_push_to_fire.observe(elapsed.as_secs_f64());
    }

    /// An upload window started its upload `wait` after its first send.
    pub(crate) fn record_fresh_window_wait(&self, wait: Duration) {
        self.fresh_window_wait.observe(wait.as_secs_f64());
    }

    /// The oldest proof row this shard has not stored yet has waited for
    /// `lag`, zero when none waits.
    pub(crate) fn set_fresh_proof_lag(&self, lag: Duration) {
        let _: f64 = self.fresh_proof_lag_seconds.set(lag.as_secs_f64());
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn fresh_proof_lag_value(&self) -> f64 {
        self.fresh_proof_lag_seconds.get()
    }

    /// The shard stored an object of proof rows alone.
    pub(crate) fn record_fresh_confirmation(&self) {
        let _: u64 = self.fresh_confirmations_total.inc();
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn fresh_confirmations_value(&self) -> u64 {
        self.fresh_confirmations_total.get()
    }

    /// The upload of a fresh object of `bytes` ended after `elapsed`, and
    /// the store holds the object or not.
    pub(crate) fn record_fresh_upload(&self, bytes: u64, elapsed: Duration, stored: bool) {
        self.fresh_upload.observe(elapsed.as_secs_f64());
        if stored {
            let _: u64 = self.fresh_uploads_total.inc();
            let _: u64 = self.fresh_upload_bytes_total.inc_by(bytes);
            #[expect(
                clippy::cast_precision_loss,
                reason = "a histogram sample of an object that the shard holds in memory, and every size \
                          below 8 PiB converts exactly"
            )]
            self.fresh_object_size.observe(bytes as f64);
        } else {
            let _: u64 = self.fresh_upload_failures_total.inc();
        }
    }

    /// An attempt at storing a fresh object failed, and another follows.
    pub(crate) fn record_fresh_upload_retry(&self) {
        let _: u64 = self.fresh_upload_retries_total.inc();
    }

    /// A send to a partition that places its batches was answered as not
    /// accepted.
    pub(crate) fn record_fresh_send_denied(&self) {
        let _: u64 = self.fresh_sends_denied_total.inc();
    }

    /// A send was turned away because the waiting sends of its partition
    /// hold the partition's share of the bytes.
    pub(crate) fn record_fresh_send_over_partition_share(&self) {
        let _: u64 = self.fresh_sends_denied_partition_share_total.inc();
    }

    /// A send was turned away because the waiting sends of the shard hold
    /// all the bytes they may.
    pub(crate) fn record_fresh_send_over_shard_cap(&self) {
        let _: u64 = self.fresh_sends_denied_shard_cap_total.inc();
    }

    /// The shard has `in_flight` uploads of fresh objects and holds `staged`
    /// sends for them.
    pub(crate) fn set_fresh_load(&self, in_flight: usize, staged: usize) {
        let _: i64 = self
            .fresh_uploads_in_flight
            .set(i64::try_from(in_flight).unwrap_or(i64::MAX));
        let _: i64 = self
            .fresh_staged_sends
            .set(i64::try_from(staged).unwrap_or(i64::MAX));
    }

    /// The histogram of the time from a stored object to the answer of each
    /// send in it, for the task that waits for the answer.
    pub(crate) fn fresh_commit_latency(&self) -> Histogram {
        self.fresh_commit.clone()
    }

    /// Test-only read, mirroring the siblings.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn fresh_uploads_value(&self) -> (u64, u64, u64) {
        (
            self.fresh_uploads_total.get(),
            self.fresh_upload_failures_total.get(),
            self.fresh_upload_bytes_total.get(),
        )
    }

    /// Test-only read: upload retries, denied sends, uploads in flight and
    /// staged sends.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn fresh_load_value(&self) -> (u64, u64, i64, i64) {
        (
            self.fresh_upload_retries_total.get(),
            self.fresh_sends_denied_total.get(),
            self.fresh_uploads_in_flight.get(),
            self.fresh_staged_sends.get(),
        )
    }

    /// Test-only read: sends turned away at their partition's share and at
    /// the shard's cap.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn fresh_cap_denials_value(&self) -> (u64, u64) {
        (
            self.fresh_sends_denied_partition_share_total.get(),
            self.fresh_sends_denied_shard_cap_total.get(),
        )
    }

    pub(crate) fn record_pump_tick_lateness(&self, lateness: Duration) {
        self.pump_tick_lateness.observe(lateness.as_secs_f64());
    }

    pub(crate) fn record_pump_tick_duration(&self, duration: Duration) {
        self.pump_tick_duration.observe(duration.as_secs_f64());
    }

    pub(crate) fn record_poll_buffers(&self, reserved: u64) {
        let _: i64 = self
            .poll_reply_bytes_in_flight
            .set(i64::try_from(reserved).unwrap_or(i64::MAX));
        for (&(_, _, local), counter) in POLL_COUNTERS.iter().zip(&self.poll_counters) {
            let delta = local.take();
            if delta != 0 {
                let _: u64 = counter.inc_by(delta);
            }
        }
    }

    /// What the read cache of the shard did since the last take, see
    /// [`partitions::ReadCache::take_metrics`].
    pub fn record_remote_reads(&self, reads: &partitions::RemoteReadMetrics) {
        let _: u64 = self
            .local_read_block_hits_total
            .inc_by(reads.local_block_hits);
        let _: u64 = self
            .local_read_block_misses_total
            .inc_by(reads.local_block_misses);
        let _: u64 = self
            .local_read_block_evictions_total
            .inc_by(reads.local_block_evictions);
        let _: u64 = self
            .remote_read_block_evictions_total
            .inc_by(reads.remote_block_evictions);
        let _: u64 = self
            .local_read_ahead_hits_total
            .inc_by(reads.local_read_ahead_hits);
        let _: u64 = self
            .read_ahead_unread_evictions_total
            .inc_by(reads.unread_ahead_evictions);
        let _: u64 = self
            .poll_cache_hit_bytes_total
            .inc_by(reads.cache_hit_bytes);
        let _: u64 = self
            .poll_ahead_hit_bytes_total
            .inc_by(reads.ahead_hit_bytes);
        let _: u64 = self
            .poll_device_read_bytes_total
            .inc_by(reads.local_device_bytes);
        let _: u64 = self
            .poll_bypass_read_bytes_total
            .inc_by(reads.local_bypass_bytes);
        let _: i64 = self
            .local_read_demand_bytes_in_flight
            .set(i64::try_from(reads.local_demand_bytes_in_flight).unwrap_or(i64::MAX));
        let _: i64 = self
            .local_read_ahead_bytes_in_flight
            .set(i64::try_from(reads.local_ahead_bytes_in_flight).unwrap_or(i64::MAX));
        let _: i64 = self
            .read_cache_block_bytes_in_flight
            .set(i64::try_from(reads.block_bytes_in_flight).unwrap_or(i64::MAX));
        let _: i64 = self
            .local_read_leased_bytes
            .set(i64::try_from(reads.local_leased_bytes).unwrap_or(i64::MAX));
        let _: i64 = self
            .local_read_idle_bytes
            .set(i64::try_from(reads.local_idle_bytes).unwrap_or(i64::MAX));
        let _: u64 = self.remote_read_block_hits_total.inc_by(reads.block_hits);
        let _: u64 = self
            .remote_read_block_misses_total
            .inc_by(reads.block_misses);
        let _: u64 = self
            .remote_read_ahead_hits_total
            .inc_by(reads.read_ahead_hits);
        let _: u64 = self
            .remote_read_blocks_fetched_ahead_total
            .inc_by(reads.blocks_fetched_ahead);
        let _: u64 = self
            .remote_read_demand_bytes_total
            .inc_by(reads.demand_bytes);
        let _: u64 = self.remote_read_ahead_bytes_total.inc_by(reads.ahead_bytes);
        let _: i64 = self
            .remote_read_cache_bytes
            .set(i64::try_from(reads.cached_bytes).unwrap_or(i64::MAX));
        let _: i64 = self
            .remote_read_held_bytes
            .set(i64::try_from(reads.held_bytes).unwrap_or(i64::MAX));
        let _: u64 = self
            .remote_read_fresh_releases_total
            .inc_by(reads.fresh_releases);
        let _: u64 = self
            .remote_read_carried_bytes_total
            .inc_by(reads.carried_bytes);
        let _: u64 = self
            .remote_read_limit_evictions_total
            .inc_by(reads.limit_evictions);
    }

    /// Set `object_store_identity_verified`, for every shard that shares it.
    pub fn set_object_store_identity_verified(&self, verified: bool) {
        let _: i64 = self.object_store_identity_verified.set(i64::from(verified));
    }

    /// Set `object_store_unreachable`, for every shard that shares it.
    pub fn set_object_store_unreachable(&self, unreachable: bool) {
        let _: i64 = self.object_store_unreachable.set(i64::from(unreachable));
    }

    /// Set both gauges of the geo peer `origin`, for every shard that shares
    /// them.
    pub fn set_geo_peer_status(&self, origin: &str, verified: bool, unreachable: bool) {
        let label = GeoPeerLabel {
            origin: origin.to_owned(),
        };
        let _: i64 = self
            .geo_peer_identity_verified
            .get_or_create(&label)
            .set(i64::from(verified));
        let _: i64 = self
            .geo_peer_unreachable
            .get_or_create(&label)
            .set(i64::from(unreachable));
    }

    /// Mark the geo peer `origin` retired, for every shard that shares the
    /// gauge.
    pub fn set_geo_peer_retired(&self, origin: &str) {
        let label = GeoPeerLabel {
            origin: origin.to_owned(),
        };
        let _: i64 = self.geo_peer_retired.get_or_create(&label).set(1);
    }

    /// The counters that the tier store of this shard moves.
    #[must_use]
    pub fn tier_store_counters(&self) -> TierStoreCounters {
        self.tier_store.clone()
    }

    /// Export the object store and geo peer gauges of `node` from this shard
    /// as well. Only the boot probe and the identity checks of shard 0 set
    /// them.
    pub fn share_object_store_gauges(&mut self, node: &Self) {
        self.object_store_identity_verified = node.object_store_identity_verified.clone();
        self.object_store_unreachable = node.object_store_unreachable.clone();
        self.geo_peer_identity_verified = node.geo_peer_identity_verified.clone();
        self.geo_peer_unreachable = node.geo_peer_unreachable.clone();
        self.geo_peer_retired = node.geo_peer_retired.clone();
        self.geo_shadow_topics_stale = node.geo_shadow_topics_stale.clone();
        self.geo_link_state = node.geo_link_state.clone();
        self.geo_link_identity_mismatches_total = node.geo_link_identity_mismatches_total.clone();
        self.geo_shadow_topics_unlinked = node.geo_shadow_topics_unlinked.clone();
    }

    /// Set the state of the link to the geo peer `origin` to the one that
    /// `state` labels, for every shard that shares the gauge.
    pub fn set_geo_link_state(&self, origin: &str, state: &'static str) {
        for known in LinkState::ALL {
            let label = GeoLinkStateLabel {
                origin: origin.to_owned(),
                state: known.label(),
            };
            let _: i64 = self
                .geo_link_state
                .get_or_create(&label)
                .set(i64::from(known.label() == state));
        }
    }

    /// The state that the gauge shows for the link to the geo peer `origin`.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn geo_link_state_value(&self, origin: &str) -> Option<&'static str> {
        LinkState::ALL
            .iter()
            .map(|state| state.label())
            .find(|state| {
                self.geo_link_state
                    .get_or_create(&GeoLinkStateLabel {
                        origin: origin.to_owned(),
                        state,
                    })
                    .get()
                    != 0
            })
    }

    /// Count a check in which the link to the geo peer `origin` reached
    /// another cluster.
    pub fn inc_geo_link_identity_mismatches(&self, origin: &str) {
        let _: u64 = self
            .geo_link_identity_mismatches_total
            .get_or_create(&GeoPeerLabel {
                origin: origin.to_owned(),
            })
            .inc();
    }

    /// The count of checks in which the link to the geo peer `origin`
    /// reached another cluster.
    #[cfg(test)]
    #[must_use]
    pub fn geo_link_identity_mismatches_value(&self, origin: &str) -> u64 {
        self.geo_link_identity_mismatches_total
            .get_or_create(&GeoPeerLabel {
                origin: origin.to_owned(),
            })
            .get()
    }

    /// Set the count of shadow topics of the geo peer `origin` that nothing
    /// pulls for want of link settings.
    pub fn set_geo_shadow_topics_unlinked(&self, origin: &str, unlinked: usize) {
        let _: i64 = self
            .geo_shadow_topics_unlinked
            .get_or_create(&GeoPeerLabel {
                origin: origin.to_owned(),
            })
            .set(i64::try_from(unlinked).unwrap_or(i64::MAX));
    }

    /// The count of unlinked shadow topics of the geo peer `origin`.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn geo_shadow_topics_unlinked_value(&self, origin: &str) -> i64 {
        self.geo_shadow_topics_unlinked
            .get_or_create(&GeoPeerLabel {
                origin: origin.to_owned(),
            })
            .get()
    }

    /// Set the count of stale shadow topics of the geo peer `origin`.
    pub fn set_geo_shadow_topics_stale(&self, origin: &str, stale: usize) {
        let label = GeoPeerLabel {
            origin: origin.to_owned(),
        };
        let _: i64 = self
            .geo_shadow_topics_stale
            .get_or_create(&label)
            .set(i64::try_from(stale).unwrap_or(i64::MAX));
    }

    /// A listing of the manifests of a stream of the geo peer `origin`, which
    /// succeeded at the Unix time `listed_at` in seconds or failed.
    pub fn record_peer_manifest_list(&self, origin: &str, listed_at: Option<u64>) {
        let request = GeoPeerRequestLabel {
            origin: origin.to_owned(),
            request: "list",
        };
        let _: u64 = self
            .geo_peer_manifest_requests_total
            .get_or_create(&request)
            .inc();
        match listed_at {
            Some(listed_at) => {
                let _: i64 = self
                    .geo_peer_manifest_listed_seconds
                    .get_or_create(&GeoPeerLabel {
                        origin: origin.to_owned(),
                    })
                    .set(i64::try_from(listed_at).unwrap_or(i64::MAX));
            }
            None => {
                let _: u64 = self
                    .geo_peer_manifest_failures_total
                    .get_or_create(&request)
                    .inc();
            }
        }
    }

    /// A read of a manifest of the geo peer `origin`.
    pub fn record_peer_manifest_read(&self, origin: &str) {
        let _: u64 = self
            .geo_peer_manifest_requests_total
            .get_or_create(&GeoPeerRequestLabel {
                origin: origin.to_owned(),
                request: "get",
            })
            .inc();
    }

    /// A read of a manifest of the geo peer `origin` that failed.
    pub fn record_peer_manifest_read_failure(&self, origin: &str) {
        let _: u64 = self
            .geo_peer_manifest_failures_total
            .get_or_create(&GeoPeerRequestLabel {
                origin: origin.to_owned(),
                request: "get",
            })
            .inc();
    }

    /// A manifest of the geo peer `origin` that a shadow partition refused.
    pub fn record_peer_manifest_refused(&self, origin: &str) {
        let _: u64 = self
            .geo_peer_manifests_refused_total
            .get_or_create(&GeoPeerLabel {
                origin: origin.to_owned(),
            })
            .inc();
    }

    /// `commands` commands proposed to commit a manifest of the geo peer
    /// `origin`.
    pub fn record_peer_manifest_commands(&self, origin: &str, commands: usize) {
        let _: u64 = self
            .geo_peer_manifest_commands_total
            .get_or_create(&GeoPeerLabel {
                origin: origin.to_owned(),
            })
            .inc_by(u64::try_from(commands).unwrap_or(u64::MAX));
    }

    /// What one copy pass of a shadow partition of the geo peer `origin`
    /// did: the segments and bytes it copied and the objects it deleted.
    pub fn record_peer_copy(&self, origin: &str, segments: usize, bytes: u64, deleted: usize) {
        let label = GeoPeerLabel {
            origin: origin.to_owned(),
        };
        let _: u64 = self
            .geo_peer_copied_segments_total
            .get_or_create(&label)
            .inc_by(u64::try_from(segments).unwrap_or(u64::MAX));
        let _: u64 = self
            .geo_peer_copied_bytes_total
            .get_or_create(&label)
            .inc_by(bytes);
        let _: u64 = self
            .geo_peer_copy_deleted_objects_total
            .get_or_create(&label)
            .inc_by(u64::try_from(deleted).unwrap_or(u64::MAX));
    }

    /// A copy pass of a shadow partition of the geo peer `origin` that
    /// stopped early.
    pub fn record_peer_copy_failure(&self, origin: &str) {
        let _: u64 = self
            .geo_peer_copy_failures_total
            .get_or_create(&GeoPeerLabel {
                origin: origin.to_owned(),
            })
            .inc();
    }

    /// A segment of the geo peer `origin` that waited too long for its copy,
    /// which a shadow partition here serves from the peer's store.
    pub fn record_peer_copy_exposed(&self, origin: &str) {
        let _: u64 = self
            .geo_peer_copy_exposed_segments_total
            .get_or_create(&GeoPeerLabel {
                origin: origin.to_owned(),
            })
            .inc();
    }

    /// The objects of the geo peer `origin` that the store copied inside
    /// itself in one copy pass, and their bytes.
    pub fn record_peer_server_side_copies(&self, origin: &str, objects: usize, bytes: u64) {
        if objects == 0 {
            return;
        }
        let label = GeoPeerLabel {
            origin: origin.to_owned(),
        };
        let _: u64 = self
            .geo_peer_server_side_copies_total
            .get_or_create(&label)
            .inc_by(u64::try_from(objects).unwrap_or(u64::MAX));
        let _: u64 = self
            .geo_peer_server_side_copied_bytes_total
            .get_or_create(&label)
            .inc_by(bytes);
    }

    /// The merged segments of the geo peer `origin` whose `.log` one copy
    /// pass joined from the copy inside the store, and their bytes.
    pub fn record_peer_composed(&self, origin: &str, segments: usize, bytes: u64) {
        if segments == 0 {
            return;
        }
        let label = GeoPeerLabel {
            origin: origin.to_owned(),
        };
        let _: u64 = self
            .geo_peer_composed_segments_total
            .get_or_create(&label)
            .inc_by(u64::try_from(segments).unwrap_or(u64::MAX));
        let _: u64 = self
            .geo_peer_composed_bytes_total
            .get_or_create(&label)
            .inc_by(bytes);
    }

    /// A merged segment of the geo peer `origin` that a copy pass copied
    /// from the peer's store for `reason`, although the copy listed segments
    /// it was merged of.
    pub fn record_peer_compose_fallback(&self, origin: &str, reason: &'static str) {
        let _: u64 = self
            .geo_peer_compose_fallbacks_total
            .get_or_create(&GeoPeerReasonLabel {
                origin: origin.to_owned(),
                reason,
            })
            .inc();
    }

    /// The objects of the geo peer `origin` that one copy pass streamed
    /// through the node for `reason`.
    pub fn record_peer_copy_fallbacks(&self, origin: &str, reason: &'static str, objects: usize) {
        let _: u64 = self
            .geo_peer_copy_fallbacks_total
            .get_or_create(&GeoPeerReasonLabel {
                origin: origin.to_owned(),
                reason,
            })
            .inc_by(u64::try_from(objects).unwrap_or(u64::MAX));
    }

    /// A refusal of the store to copy an object of the geo peer `origin`
    /// inside itself, for `reason`.
    pub fn record_peer_server_side_copy_refusals(
        &self,
        origin: &str,
        reason: &'static str,
        refusals: usize,
    ) {
        let _: u64 = self
            .geo_peer_server_side_copy_refusals_total
            .get_or_create(&GeoPeerReasonLabel {
                origin: origin.to_owned(),
                reason,
            })
            .inc_by(refusals as u64);
    }

    /// The segments of the geo peer `origin` that the shadow partitions
    /// here list and their copies do not hold yet.
    pub fn set_peer_copy_behind(&self, origin: &str, behind: usize) {
        let _: i64 = self
            .geo_peer_copy_behind_segments
            .get_or_create(&GeoPeerLabel {
                origin: origin.to_owned(),
            })
            .set(i64::try_from(behind).unwrap_or(i64::MAX));
    }

    /// The shadow partitions of the geo peer `origin` whose primary is here
    /// and that are behind its manifests, and how long the furthest behind
    /// has been, in microseconds.
    pub fn set_shadow_manifest_lag(&self, origin: &str, behind: usize, lag_micros: u64) {
        let label = GeoPeerLabel {
            origin: origin.to_owned(),
        };
        let _: i64 = self
            .geo_shadow_partitions_behind
            .get_or_create(&label)
            .set(i64::try_from(behind).unwrap_or(i64::MAX));
        let _: i64 = self
            .geo_shadow_manifest_lag_seconds
            .get_or_create(&label)
            .set(i64::try_from(lag_micros / 1_000_000).unwrap_or(i64::MAX));
    }

    /// A listing or read, `request`, of the consumer group positions of the
    /// geo peer `origin`, and whether it succeeded.
    pub fn record_peer_position_request(
        &self,
        origin: &str,
        request: &'static str,
        succeeded: bool,
    ) {
        let label = GeoPeerRequestLabel {
            origin: origin.to_owned(),
            request,
        };
        let _: u64 = self
            .geo_peer_position_requests_total
            .get_or_create(&label)
            .inc();
        if !succeeded {
            let _: u64 = self
                .geo_peer_position_failures_total
                .get_or_create(&label)
                .inc();
        }
    }

    /// `positions` positions of the geo peer `origin` proposed for adoption.
    pub fn record_peer_positions_adopted(&self, origin: &str, positions: usize) {
        let _: u64 = self
            .geo_peer_positions_adopted_total
            .get_or_create(&GeoPeerLabel {
                origin: origin.to_owned(),
            })
            .inc_by(u64::try_from(positions).unwrap_or(u64::MAX));
    }

    /// An object of consumer group positions that the store took or refused.
    pub fn record_positions_stored(&self, stored: bool) {
        if stored {
            let _: u64 = self.geo_positions_stored_total.inc();
        } else {
            let _: u64 = self.geo_positions_store_failures_total.inc();
        }
    }

    /// A group offset store whose reply waited for its position, answered.
    pub fn record_geo_commit_answered(&self, answer: CommitAnswer) {
        let _: u64 = match answer {
            CommitAnswer::Committed => self.geo_positions_commits_confirmed_total.inc(),
            CommitAnswer::Uncertain => self.geo_positions_commits_uncertain_total.inc(),
            CommitAnswer::Refused => self.geo_positions_commits_refused_total.inc(),
        };
    }

    /// Whether the group polls here wait for the positions of the geo peers.
    pub fn set_positions_resume_waiting(&self, waiting: bool) {
        let _: i64 = self.geo_positions_resume_waiting.set(i64::from(waiting));
    }

    /// A crowded geo partition stopped waiting for missing peer views after
    /// `positions_resume_timeout` and folded unknown holders anyway.
    pub fn record_positions_crowded_wait_timeout(&self) {
        let _: u64 = self.geo_positions_crowded_wait_timeouts_total.inc();
    }

    /// Number of crowded peer-view wait timeouts recorded on this shard.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn positions_crowded_wait_timeouts(&self) -> u64 {
        self.geo_positions_crowded_wait_timeouts_total.get()
    }

    /// The counts of the manifest requests to the geo peer `origin` and of
    /// its refused manifests: lists, gets, refused.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn peer_manifest_counts(&self, origin: &str) -> (u64, u64, u64) {
        let request = |request| GeoPeerRequestLabel {
            origin: origin.to_owned(),
            request,
        };
        // One guard at a time: a family holds its lock while a guard lives,
        // and creating a series takes it for writing.
        let lists = self
            .geo_peer_manifest_requests_total
            .get_or_create(&request("list"))
            .get();
        let gets = self
            .geo_peer_manifest_requests_total
            .get_or_create(&request("get"))
            .get();
        let refused = self
            .geo_peer_manifests_refused_total
            .get_or_create(&GeoPeerLabel {
                origin: origin.to_owned(),
            })
            .get();
        (lists, gets, refused)
    }

    /// The count of the manifest reads of the geo peer `origin` that failed
    /// or that the pump did not take.
    #[cfg(test)]
    #[must_use]
    pub fn peer_manifest_read_failures(&self, origin: &str) -> u64 {
        self.geo_peer_manifest_failures_total
            .get_or_create(&GeoPeerRequestLabel {
                origin: origin.to_owned(),
                request: "get",
            })
            .get()
    }

    /// Both gauges of the geo peer `origin`: verified, then unreachable.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn geo_peer_status_value(&self, origin: &str) -> (bool, bool) {
        let label = GeoPeerLabel {
            origin: origin.to_owned(),
        };
        (
            self.geo_peer_identity_verified.get_or_create(&label).get() != 0,
            self.geo_peer_unreachable.get_or_create(&label).get() != 0,
        )
    }

    /// Whether the geo peer `origin` is marked retired.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn geo_peer_retired_value(&self, origin: &str) -> bool {
        let label = GeoPeerLabel {
            origin: origin.to_owned(),
        };
        self.geo_peer_retired.get_or_create(&label).get() != 0
    }

    /// Test and simulator read: whether `object_store_identity_verified` is
    /// not 0.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn object_store_identity_verified_value(&self) -> bool {
        self.object_store_identity_verified.get() != 0
    }

    /// Test and simulator read: whether `object_store_unreachable` is not 0.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub fn object_store_unreachable_value(&self) -> bool {
        self.object_store_unreachable.get() != 0
    }
}
