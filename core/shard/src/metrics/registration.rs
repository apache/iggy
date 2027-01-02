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

use super::{POLL_COUNTERS, ShardMetrics};
use prometheus_client::registry::Registry;

impl ShardMetrics {
    /// Register every metric this handle owns with `registry`, which the
    /// server scopes per shard (a `shard`-labelled sub-registry) before the
    /// `[http.metrics]` scrape encodes it. Names are registered without the
    /// `_total` suffix; the prometheus text exposition appends it for
    /// counters.
    pub fn register(&self, registry: &mut Registry) {
        registry.register(
            "client_sockets_delegated",
            "TCP and WebSocket sockets queued for or served by this shard, including TLS and excluding QUIC and HTTP",
            self.placement.delegated_clients.clone(),
        );
        registry.register(
            "replica_links_installed",
            "replica links installed on this shard",
            self.placement.installed_replica_links.clone(),
        );
        self.register_persistence(registry);
        self.register_journal_budget(registry);
        self.register_poll_window(registry);
        self.register_poll_buffers(registry);
        self.register_checkpoints(registry);
        self.deferred_polls.register(registry);
        self.link_pulls.register(registry);
        self.link_holds.register(registry);
        self.catch_up.register(registry);
        self.prepare_receipts.register(registry);
        self.register_partition_io(registry);

        registry.register(
            "frame_drops",
            "frames shed instead of delivered, by frame class and refusal reason",
            self.frame_drops.total.clone(),
        );
        self.register_reconciles(registry);
        self.register_chain_and_verify(registry);
        self.register_partition_states(registry);
        self.register_fresh_objects(registry);
        self.register_orphans(registry);
        self.register_long_term(registry);
        registry.register(
            "retirement_debts_paid",
            "retirement debts this node paid as a partition primary",
            self.retirement_debts_paid_total.clone(),
        );
        self.register_partition_frames(registry);
        self.register_replication(registry);
        self.register_client_requests(registry);
        self.register_fresh_uploads(registry);
        registry.register(
            "pump_tick_lateness_seconds",
            "how late each consensus tick of the message pump ran after its timer was due",
            self.pump_tick_lateness.clone(),
        );
        registry.register(
            "pump_overloaded",
            "1 while the message pump of this shard runs too late for the node to lead partitions",
            self.placement.pump_overloaded.clone(),
        );
        registry.register(
            "pump_tick_duration_seconds",
            "time spent running a consensus tick before rearming the pump timer",
            self.pump_tick_duration.clone(),
        );
        self.register_cache_reads(registry);
        self.register_remote_reads(registry);
        self.register_object_store(registry);
        self.register_geo_manifests(registry);
        self.register_geo_copies(registry);
        self.register_geo_positions(registry);
    }

    fn register_poll_window(&self, registry: &mut Registry) {
        registry.register(
            "partition_poll_window_offsets",
            "message offsets covered by the in-memory poll window",
            self.partition_poll_window_offsets.clone(),
        );
        registry.register(
            "partition_poll_window_bytes",
            "encoded bytes in the in-memory poll window",
            self.partition_poll_window_bytes.clone(),
        );
        registry.register(
            "polls_below_window",
            "direct offset polls starting below the in-memory window",
            self.polls_below_window.clone(),
        );
        registry.register(
            "poll_window_read_bytes",
            "bytes selected from the in-memory poll window",
            self.poll_window_read_bytes.clone(),
        );
    }

    fn register_partition_io(&self, registry: &mut Registry) {
        registry.register(
            "partition_io_capacity",
            "configured partition file-job slots per shard",
            self.partition_io_capacity.clone(),
        );
        registry.register(
            "partition_io_bytes_max",
            "configured allocation ceiling for partition file jobs per shard",
            self.partition_io_bytes_max.clone(),
        );
        registry.register(
            "partition_io_active_jobs",
            "partition file jobs whose physical work has not completed",
            self.partition_io_active_jobs.clone(),
        );
        registry.register(
            "partition_io_queued_results",
            "completed partition file jobs awaiting acceptance by their owner",
            self.partition_io_queued_results.clone(),
        );
        registry.register(
            "partition_io_charged_bytes",
            "bytes reserved for partition file jobs and retained continuations",
            self.partition_io_charged_bytes.clone(),
        );
        registry.register(
            "partition_io_wait_depth",
            "partition continuations ready to run or waiting for file-job capacity",
            self.partition_io_wait_depth.clone(),
        );
        registry.register(
            "partition_io_quarantined_jobs",
            "interrupted partition file jobs retaining their reservation and resource fence",
            self.partition_io_quarantined_jobs.clone(),
        );
        registry.register(
            "partition_io_fenced",
            "partition file jobs fenced after interruption or timeout",
            self.partition_io_fenced.clone(),
        );
        registry.register(
            "partition_io_timeouts",
            "partition file jobs that exceeded their completion deadline",
            self.partition_io_timeouts.clone(),
        );
    }

    fn register_reconciles(&self, registry: &mut Registry) {
        registry.register(
            "partitions_materialised",
            "partitions materialised by the reconciliation loop",
            self.partitions_materialised_total.clone(),
        );
        registry.register(
            "partitions_removed",
            "partitions dropped after their namespace left the committed metadata",
            self.partitions_removed_total.clone(),
        );
        registry.register(
            "partitions_reconcile_failures",
            "partition build or delete attempts the reconciler will retry",
            self.partitions_reconcile_failures_total.clone(),
        );
        registry.register(
            "partitions_duplicate_builds_discarded",
            "duplicate partition builds discarded by the pump; non-zero is a caught anomaly",
            self.partitions_duplicate_builds_discarded_total.clone(),
        );
        registry.register(
            "partitions_reconcile_repairs",
            "partitions the reconciler's repair changed although no change announced them; non-zero is a caught anomaly",
            self.partitions_reconcile_repairs_total.clone(),
        );
        registry.register(
            "partition_transfer_refusals",
            "transient peer refusals, local rejections of stale partition transfer offers and pulls restarted on an offer the donor swapped",
            self.partition_transfer_refusals_total.clone(),
        );
        registry.register(
            "partition_transfer_slot_deferrals",
            "partition transfer requests deferred by receiver capacity or the per-source limit",
            self.partition_transfer_slot_deferrals.clone(),
        );
        registry.register(
            "partition_retention_removals",
            "logical segment removals by retention or DeleteSegments, including failed file cleanup",
            self.partition_retention_removals.clone(),
        );
        registry.register(
            "partition_applied_divergences",
            "adopted views that contradicted an applied partition op; non-zero means committed \
             history diverged",
            self.partition_applied_divergences_total.clone(),
        );
    }

    fn register_chain_and_verify(&self, registry: &mut Registry) {
        registry.register(
            "partition_chain_rebuilds",
            "tiered partitions whose lost segment chain was rebuilt from the object store",
            self.partition_chain_rebuilds_total.clone(),
        );
        registry.register(
            "partition_chain_rebuild_refusals",
            "tiered partitions refused because their segment chain is gone and offsets below              their local log are accounted for neither on disk nor in the object store",
            self.partition_chain_rebuild_refusals_total.clone(),
        );
        registry.register(
            "partitions_awaiting_chain_rebuild",
            "tiered partitions whose segment chain is gone and that wait for the object store",
            self.partitions_awaiting_chain_rebuild.clone(),
        );
        registry.register(
            "partition_segment_verify_passes",
            "verify passes that asked the object store for every segment a tiered partition \
             this shard leads stored; a pass also ends when the store answered no HEAD for \
             some of them, which partition_segment_verify_unanswered counts",
            self.partition_segment_verify_passes_total.clone(),
        );
        registry.register(
            "partition_segment_verify_unanswered",
            "verify jobs that the object store left a HEAD of without an answer, whose segment \
             counts as neither verified nor missing",
            self.partition_segment_verify_unanswered_total.clone(),
        );
        registry.register(
            "partition_stored_segments_verified",
            "stored segments whose objects a verify pass compared with the partition's record",
            self.partition_stored_segments_verified_total.clone(),
        );
        registry.register(
            "partition_stored_segments_missing",
            "stored segments of the partitions this shard leads with an object the object \
             store no longer holds",
            self.partition_stored_segments_missing.clone(),
        );
        registry.register(
            "partition_stored_segments_diverged",
            "stored segments of the partitions this shard leads with an object that differs \
             from the partition's record",
            self.partition_stored_segments_diverged.clone(),
        );
    }

    fn register_partition_states(&self, registry: &mut Registry) {
        registry.register(
            "partitions_untrusted_log",
            "partitions electing on a log that may lack acknowledged ops; a view starts only \
             once a trusted quorum or every replica reports",
            self.partitions_untrusted_log.clone(),
        );
        registry.register(
            "partitions_merge_deadlocked",
            "local partitions in view change whose last merge deadlocked",
            self.partitions_merge_deadlocked.clone(),
        );
        registry.register(
            "partitions_storage_recovering",
            "partitions recovering their storage after a restart or state transfer. A rolling restart waits for \
             zero on every node before it stops the next one",
            self.partitions_storage_recovering.clone(),
        );
        registry.register(
            "partitions_awaiting_load",
            "assigned copies awaiting mount, including refused copies and rebuilds, or -1 until the inventory is known. Wait for \
             zero on every node, together with partitions_storage_recovering",
            self.partitions_awaiting_load.clone(),
        );
        registry.register(
            "partitions_in_view_change",
            "partitions of this shard in view change, counted once per sweep",
            self.partitions_in_view_change.clone(),
        );
        registry.register(
            "partition_view_change_votes_held",
            "backups whose heartbeat timer fired and whose vote waits for the per-shard view \
             change limits; non-zero while a failover is paced",
            self.partition_view_change_votes_held.clone(),
        );
        registry.register(
            "partition_view_change_votes_held_by_sweep",
            "heartbeat votes waiting for a turn in the per-sweep vote budget",
            self.partition_view_change_votes_held_by_sweep.clone(),
        );
        registry.register(
            "partition_view_change_votes_held_by_inflight",
            "heartbeat votes waiting for an in-flight view change to finish",
            self.partition_view_change_votes_held_by_inflight.clone(),
        );
        registry.register(
            "partitions_under_replicated",
            "partitions this shard leads with a member it cannot reach or that has trailed \
             the commit point for longer than the lag window",
            self.partitions_under_replicated.clone(),
        );
        registry.register(
            "partitions_below_write_quorum",
            "partitions this shard leads with too few members in sync to commit a write; \
             on the metadata primary's first shard also partitions with too few members up \
             whose primary is down",
            self.partitions_below_write_quorum.clone(),
        );
        registry.register(
            "partitions_owing_retirement",
            "partitions on this shard refusing sessions until they retire sessions that \
             finalized while the partition lacked a quorum of its members",
            self.partitions_owing_retirement.clone(),
        );
        registry.register(
            "partition_segment_upload_lag_seconds",
            "age of the oldest sealed segment that waits for its upload to the object store, \
             over the tiered partitions this shard leads",
            self.partition_segment_upload_lag_seconds.clone(),
        );
    }

    fn register_fresh_objects(&self, registry: &mut Registry) {
        registry.register(
            "fresh_objects",
            "fresh objects of this replica that its last settled sweep listed, unchanged while \
             fresh_sweeps_held is 1; fewer than the store holds while fresh_listings_truncated \
             is not zero",
            self.fresh_objects.clone(),
        );
        registry.register(
            "fresh_object_bytes",
            "bytes of the fresh objects of this replica that its last settled sweep listed",
            self.fresh_object_bytes.clone(),
        );
        registry.register(
            "fresh_object_oldest_age_seconds",
            "age of the oldest fresh object of this replica when its last sweep settled, \
             unchanged while fresh_sweeps_held is 1",
            self.fresh_object_oldest_age_seconds.clone(),
        );
        registry.register(
            "fresh_objects_unnamed",
            "fresh objects of this replica that no placed batch names and that wait out \
             their grace period",
            self.fresh_objects_unnamed.clone(),
        );
        registry.register(
            "fresh_objects_due",
            "fresh objects of this replica past their grace period that its last sweep left \
             in the object store",
            self.fresh_objects_due.clone(),
        );
        registry.register(
            "fresh_objects_proving",
            "fresh objects of this replica past their grace period that its last sweep kept: \
             until a stored manifest lists their batches and those of their proof rows, pending \
             remote coverage, the grace period after a move or after a failed read; objects in \
             their grace period do not count",
            self.fresh_objects_proving.clone(),
        );
        registry.register(
            "fresh_objects_unreadable",
            "fresh objects of this replica that no placed batch names and whose index a sweep \
             found unreadable, because the store refused the read for good or the index does not \
             decode; an object counts until it is deleted or named again, also after a later \
             read succeeds, so the count can exceed fresh_objects_proving",
            self.fresh_objects_unreadable.clone(),
        );
        registry.register(
            "fresh_listings_truncated",
            "listings of the last sweep of fresh objects that stopped at their share of keys, \
             of one per shard and one for the replica",
            self.fresh_listings_truncated.clone(),
        );
        registry.register(
            "fresh_sweeps_held",
            "1 while the last sweep of fresh objects of this replica deleted nothing because \
             a shard could not tell which objects its partitions need, else 0",
            self.fresh_sweeps_held.clone(),
        );
        registry.register(
            "fresh_objects_deleted",
            "fresh objects this replica deleted",
            self.fresh_objects_deleted_total.clone(),
        );
    }

    fn register_orphans(&self, registry: &mut Registry) {
        registry.register(
            "orphan_sweeps",
            "sweeps of the object store root that listed every key of it for the objects of \
             partition incarnations that committed metadata no longer holds",
            self.orphan_sweeps_total.clone(),
        );
        registry.register(
            "orphan_incarnations",
            "partition incarnations the last sweep of the object store root found with objects \
             and without a partition in committed metadata, which the sweeps delete once they \
             found the same objects for orphan_grace",
            self.orphan_incarnations.clone(),
        );
        registry.register(
            "orphan_incarnations_deleted",
            "orphan partition incarnations whose objects were deleted from the object store",
            self.orphan_incarnations_deleted_total.clone(),
        );
        registry.register(
            "orphan_objects_before_claim",
            "objects of partition incarnations without a partition in committed metadata that \
             are no newer than this cluster's claim of the object store root, which the last \
             sweep left for an operator",
            self.orphan_objects_before_claim.clone(),
        );
        registry.register(
            "orphan_identity_skips",
            "sweeps of the object store root and orphan deletes that deleted nothing because \
             the store identity object was not the claim they expected",
            self.orphan_identity_skips_total.clone(),
        );
    }

    fn register_long_term(&self, registry: &mut Registry) {
        registry.register(
            "partition_long_term_rewrite_lag_messages",
            "most messages one partition this shard leads committed that no long-term \
             segment holds yet, over the partitions that place their batches",
            self.partition_long_term_rewrite_lag_messages.clone(),
        );
        registry.register(
            "partition_long_term_unannounced_objects",
            "objects of long-term segments in the store that no long-term log lists and \
             that no later state of it rules out, over the partitions this shard leads",
            self.partition_long_term_unannounced_objects.clone(),
        );
        registry.register(
            "partition_long_term_merges",
            "merges of small long-term segments that committed, over the partitions this \
             shard leads",
            self.partition_long_term_merges_total.clone(),
        );
        registry.register(
            "partition_long_term_merged_segments",
            "long-term segments that committed merges replaced, each merge by one segment",
            self.partition_long_term_merged_segments_total.clone(),
        );
        registry.register(
            "partition_long_term_segments",
            "most segments the long-term log of one partition this shard leads holds, \
             of the 65536 a log takes",
            self.partition_long_term_segments.clone(),
        );
        registry.register(
            "partition_long_term_dead_objects",
            "objects of long-term segments that no long-term log lists any more and that \
             wait to be deleted, over the partitions this shard leads",
            self.partition_long_term_dead_objects.clone(),
        );
        registry.register(
            "partition_long_term_trims",
            "trims of a long-term log that the partitions this shard leads sent, one for \
             every retention pass until the trim commits",
            self.partition_long_term_trims_total.clone(),
        );
        registry.register(
            "partition_long_term_deleted_objects",
            "objects of long-term segments that the partitions this shard leads deleted \
             from the store, the log and the index of a segment as one",
            self.partition_long_term_deleted_objects_total.clone(),
        );
        registry.register(
            "partition_long_term_backlog_bytes",
            "most bytes of messages one partition this shard leads committed that no \
             long-term segment holds yet, over the partitions that place their batches",
            self.partition_long_term_backlog_bytes.clone(),
        );
        registry.register(
            "partition_long_term_delayed_sends",
            "sends this shard delayed because their partition's long-term backlog passed \
             tiered_storage.long_term_backlog_limit",
            self.partition_long_term_delayed_sends_total.clone(),
        );
    }

    fn register_partition_frames(&self, registry: &mut Registry) {
        registry.register(
            "partition_frames_rejected_stale",
            "parked frames rejected for a dead incarnation; non-zero is a caught anomaly",
            self.partition_frames_rejected_stale_total.clone(),
        );
        registry.register(
            "partition_frames_rejected_ahead",
            "parked frames rejected for an epoch ahead of the materialised one",
            self.partition_frames_rejected_ahead_total.clone(),
        );
        registry.register(
            "partition_frames_incarnation_mismatch",
            "partition control frames dropped for addressing another incarnation of their \
             namespace, by frame command",
            self.partition_frames_incarnation_mismatch_total.clone(),
        );
        registry.register(
            "partition_frames_dropped_unbuilt",
            "partition control frames dropped because their partition is not built here yet",
            self.partition_frames_dropped_unbuilt_total.clone(),
        );
        registry.register(
            "partition_held_reads_expired",
            "held partition reads that reached the end of their hold before their partition \
             could serve",
            self.partition_held_reads_expired_total.clone(),
        );
        registry.register(
            "partition_held_reads_refused",
            "partition reads answered without a hold because a held-read cap was spent",
            self.partition_held_reads_refused_total.clone(),
        );
        registry.register(
            "partition_held_reads",
            "partition reads held on this shard, each read of an offset batch counted",
            self.partition_held_reads.clone(),
        );
        registry.register(
            "partition_requests_denied_transient",
            "partition requests answered with a retriable transient denial",
            self.partition_requests_denied_transient_total.clone(),
        );
        registry.register(
            "partition_prepare_gap_drops",
            "replicated prepares dropped out of order by a backup's gap check",
            self.partition_prepare_gap_drops_total.clone(),
        );
    }

    fn register_replication(&self, registry: &mut Registry) {
        registry.register(
            "replica_socket_reads",
            "completed socket reads on this shard's plaintext replica links",
            self.replica_socket_reads_total.clone(),
        );
        registry.register(
            "replica_inbound_frames",
            "frames decoded off this shard's plaintext replica links",
            self.replica_inbound_frames_total.clone(),
        );
        self.commit_batches.register(registry, "commit", "Commit");
        self.commit_reply_batches
            .register(registry, "commit_reply", "CommitReply");
        registry.register(
            "replica_outbound_drops",
            "replica frames dropped because a peer send queue was full",
            self.replica_outbound_drops_total.clone(),
        );
        registry.register(
            "replication_live_refusals",
            "live prepares that a backup's replication window, replay cursor or busy state refused",
            self.replication_live_refusals_total.clone(),
        );
        registry.register(
            "replication_replayed_prepares",
            "prepares resent to a backup by ordered replay",
            self.replication_replayed_prepares_total.clone(),
        );
        registry.register(
            "replica_bundle_teardowns",
            "replica bundles torn down because a link closed or the bundle stayed incomplete",
            self.replica_bundle_teardowns_total.clone(),
        );
        registry.register(
            "replica_preamble_refusals",
            "inbound replica connections closed for a missing or refused placement preamble",
            self.replica_preamble_refusals_total.clone(),
        );
        registry.register(
            "replica_handshake_failures",
            "delegated replica link handshakes that failed or ran out of handshake_grace",
            self.replica_handshake_failures_total.clone(),
        );
        registry.register(
            "replica_bundles_up",
            "peers whose replica links are all installed, so frames flow to them",
            self.replica_bundles_up.clone(),
        );
        registry.register(
            "metadata_prepare_gap_drops",
            "replicated metadata prepares dropped out of order by a backup's gap check",
            self.metadata_prepare_gap_drops_total.clone(),
        );
        registry.register(
            "partition_applied_log_contradictions",
            "views whose partition log this replica refused for naming another prepare at an op \
             it applied; non-zero is a safety violation",
            self.partition_applied_log_contradictions_total.clone(),
        );
        registry.register(
            "metadata_applied_log_contradictions",
            "views whose metadata log this replica refused for naming another prepare at an op \
             it applied; non-zero is a safety violation",
            self.metadata_applied_log_contradictions_total.clone(),
        );
        registry.register(
            "metadata_read_frontier_refusals",
            "metadata reads refused because this node never applied the caller's committed op",
            self.metadata_read_frontier_refusals_total.clone(),
        );
        registry.register(
            "partition_request_frontier_refusals",
            "partition requests refused because this node did not apply the caller's committed \
             metadata op in time",
            self.partition_request_frontier_refusals_total.clone(),
        );
    }

    fn register_client_requests(&self, registry: &mut Registry) {
        registry.register(
            "client_requests_denied_queue_full",
            "client requests denied retryable because that client's request queue was full",
            self.client_requests_denied_queue_full_total.clone(),
        );
        registry.register(
            "partition_consumer_offsets_denied",
            "consumer offset creations denied at the per-partition admission limit (best effort: \
             explicit client denials and poll-side reservation refusals)",
            self.partition_consumer_offsets_denied_total.clone(),
        );
        registry.register(
            "partition_consumer_offsets_stranded",
            "consumer offset keys whose file could not be loaded or unlinked, still counted \
             against the limit; on the primary of a tiered partition, those of consumers and of \
             consumer groups that are not retired stop its object deletes, while those of \
             external groups and of retired consumer groups do not",
            self.partition_consumer_offsets_stranded.clone(),
        );
        registry.register(
            "client_requests",
            "client requests by command",
            self.client_requests.total.clone(),
        );
        self.fetches.register(registry);
        registry.register(
            "readiness_push_to_fire_seconds",
            "time from applying the pushed partition state that made a parked readiness wait \
             ready to the end of that wait",
            self.readiness_push_to_fire.clone(),
        );
    }

    fn register_fresh_uploads(&self, registry: &mut Registry) {
        registry.register(
            "fresh_uploads",
            "fresh objects this shard stored for the partitions that place their batches",
            self.fresh_uploads_total.clone(),
        );
        registry.register(
            "fresh_upload_failures",
            "fresh objects the object store refused, whose sends were answered as not accepted",
            self.fresh_upload_failures_total.clone(),
        );
        registry.register(
            "fresh_upload_bytes",
            "bytes of the fresh objects this shard stored",
            self.fresh_upload_bytes_total.clone(),
        );
        registry.register(
            "fresh_upload_retries",
            "attempts at storing a fresh object after an attempt that failed",
            self.fresh_upload_retries_total.clone(),
        );
        registry.register(
            "fresh_sends_denied",
            "sends to partitions that place their batches that this shard answered as not \
             accepted",
            self.fresh_sends_denied_total.clone(),
        );
        registry.register(
            "fresh_sends_denied_partition_share",
            "sends turned away because the waiting sends of their partition held \
             tiered_storage.fresh_partition_pending_bytes",
            self.fresh_sends_denied_partition_share_total.clone(),
        );
        registry.register(
            "fresh_sends_denied_shard_cap",
            "sends turned away because the waiting sends of the shard held \
             tiered_storage.fresh_pending_bytes",
            self.fresh_sends_denied_shard_cap_total.clone(),
        );
        registry.register(
            "fresh_uploads_in_flight",
            "fresh objects whose upload holds one of the shard's upload slots",
            self.fresh_uploads_in_flight.clone(),
        );
        registry.register(
            "fresh_staged_sends",
            "sends whose messages this shard holds or stored and whose request has not \
             reached its partition",
            self.fresh_staged_sends.clone(),
        );
        registry.register(
            "fresh_window_wait_seconds",
            "how long an upload window stayed open after its first send",
            self.fresh_window_wait.clone(),
        );
        registry.register(
            "fresh_upload_seconds",
            "how long the upload of a fresh object took",
            self.fresh_upload.clone(),
        );
        registry.register(
            "fresh_commit_seconds",
            "how long a send waited for its answer after its fresh object was stored",
            self.fresh_commit.clone(),
        );
        registry.register(
            "fresh_object_size_bytes",
            "bytes of each fresh object this shard stored",
            self.fresh_object_size.clone(),
        );
        registry.register(
            "fresh_confirmations",
            "fresh objects this shard stored that carry proof rows and no data",
            self.fresh_confirmations_total.clone(),
        );
        registry.register(
            "fresh_proof_lag_seconds",
            "how long the oldest proof row of a committed batch has waited for a stored fresh \
             object to carry it",
            self.fresh_proof_lag_seconds.clone(),
        );
    }

    fn register_poll_buffers(&self, registry: &mut Registry) {
        for (&(name, help, _), counter) in POLL_COUNTERS.iter().zip(&self.poll_counters) {
            registry.register(name, help, counter.clone());
        }
        registry.register(
            "local_read_leased_bytes",
            "payload bytes in live direct read slots, counted once across all views",
            self.local_read_leased_bytes.clone(),
        );
        registry.register(
            "local_read_idle_bytes",
            "payload bytes in reusable direct read slots outside the cache budget",
            self.local_read_idle_bytes.clone(),
        );
        registry.register(
            "poll_reply_bytes_in_flight",
            "bytes reserved in direct I/O mode for immediate polls and deferred HTTP replies until the last write",
            self.poll_reply_bytes_in_flight.clone(),
        );
    }

    fn register_cache_reads(&self, registry: &mut Registry) {
        registry.register(
            "local_read_block_hits",
            "local segment blocks read from the cache",
            self.local_read_block_hits_total.clone(),
        );
        registry.register(
            "local_read_block_misses",
            "local segment blocks read from disk or shared with a concurrent disk read",
            self.local_read_block_misses_total.clone(),
        );
        registry.register(
            "local_read_block_evictions",
            "local segment blocks evicted from the shared read cache",
            self.local_read_block_evictions_total.clone(),
        );
        registry.register(
            "remote_read_block_evictions",
            "remote blocks and objects evicted from the shared read cache",
            self.remote_read_block_evictions_total.clone(),
        );
        registry.register(
            "local_read_ahead_hits",
            "first reads of local blocks fetched ahead",
            self.local_read_ahead_hits_total.clone(),
        );
        registry.register(
            "read_ahead_unread_evictions",
            "blocks evicted from readahead before the first read",
            self.read_ahead_unread_evictions_total.clone(),
        );
        registry.register(
            "poll_cache_hit_bytes",
            "local poll bytes served from previously read blocks",
            self.poll_cache_hit_bytes_total.clone(),
        );
        registry.register(
            "poll_ahead_hit_bytes",
            "local poll bytes served from blocks fetched ahead on their first read",
            self.poll_ahead_hit_bytes_total.clone(),
        );
        registry.register(
            "poll_device_read_bytes",
            "local poll bytes requested on cache misses, including shared and failed reads",
            self.poll_device_read_bytes_total.clone(),
        );
        registry.register(
            "poll_bypass_read_bytes",
            "local poll bytes read without cache admission",
            self.poll_bypass_read_bytes_total.clone(),
        );
        registry.register(
            "local_read_demand_bytes_in_flight",
            "bytes reserved for direct reads serving polls",
            self.local_read_demand_bytes_in_flight.clone(),
        );
        registry.register(
            "local_read_ahead_bytes_in_flight",
            "bytes reserved for direct readahead",
            self.local_read_ahead_bytes_in_flight.clone(),
        );
        registry.register(
            "read_cache_block_bytes_in_flight",
            "bytes reserved by readers retaining local and remote blocks",
            self.read_cache_block_bytes_in_flight.clone(),
        );
    }

    fn register_remote_reads(&self, registry: &mut Registry) {
        registry.register(
            "remote_read_block_hits",
            "blocks of objects in the object store that polls took from the read cache",
            self.remote_read_block_hits_total.clone(),
        );
        registry.register(
            "remote_read_block_misses",
            "blocks of objects in the object store that polls fetched, or waited for while \
             another poll fetched them",
            self.remote_read_block_misses_total.clone(),
        );
        registry.register(
            "remote_read_ahead_hits",
            "first reads of blocks that readahead fetched",
            self.remote_read_ahead_hits_total.clone(),
        );
        registry.register(
            "remote_read_blocks_fetched_ahead",
            "blocks that readahead fetched before any poll asked for them",
            self.remote_read_blocks_fetched_ahead_total.clone(),
        );
        registry.register(
            "remote_read_demand_bytes",
            "bytes of the object store reads that polls waited for",
            self.remote_read_demand_bytes_total.clone(),
        );
        registry.register(
            "remote_read_ahead_bytes",
            "bytes of the object store reads of readahead",
            self.remote_read_ahead_bytes_total.clone(),
        );
        registry.register(
            "remote_read_cache_bytes",
            "allocated bytes of local segments and remote objects in the shared read cache",
            self.remote_read_cache_bytes.clone(),
        );
        registry.register(
            "remote_read_held_bytes",
            "bytes of the fresh objects this shard uploaded that the read cache holds for the \
             polls of their partitions",
            self.remote_read_held_bytes.clone(),
        );
        registry.register(
            "remote_read_fresh_releases",
            "fresh objects the read cache stopped holding: once the long-term floors of their \
             partitions passed them, once every send in them was answered and none committed, \
             or once their partitions left the shard",
            self.remote_read_fresh_releases_total.clone(),
        );
        registry.register(
            "remote_read_carried_bytes",
            "bytes of long-term segments that rewrites handed to the read cache as they stored \
             them",
            self.remote_read_carried_bytes_total.clone(),
        );
        registry.register(
            "remote_read_limit_evictions",
            "blocks and objects that left the read cache because their partition was over its \
             limit",
            self.remote_read_limit_evictions_total.clone(),
        );
    }

    fn register_object_store(&self, registry: &mut Registry) {
        registry.register(
            "object_store_identity_verified",
            "1 while this node passes the store identity check of tiered storage, so it runs uploads and object deletes",
            self.object_store_identity_verified.clone(),
        );
        registry.register(
            "object_store_unreachable",
            "1 while the object store did not answer the last read of its identity object, at boot or in the check every minute",
            self.object_store_unreachable.clone(),
        );
        self.tier_store.register(registry);
    }

    fn register_geo_manifests(&self, registry: &mut Registry) {
        registry.register(
            "geo_peer_identity_verified",
            "1 while this node reads the geo peer: a check verified the cluster that owns its root",
            self.geo_peer_identity_verified.clone(),
        );
        registry.register(
            "geo_peer_unreachable",
            "1 while the store of the geo peer did not answer the last read of its identity object",
            self.geo_peer_unreachable.clone(),
        );
        registry.register(
            "geo_peer_retired",
            "1 once committed metadata retired the geo peer, so this node sends no listing and no check to its store",
            self.geo_peer_retired.clone(),
        );
        registry.register(
            "geo_shadow_topics_stale",
            "Shadow topics of the geo peer that serve what they hold, because its store did not answer the last listing",
            self.geo_shadow_topics_stale.clone(),
        );
        registry.register(
            "geo_link_state",
            "1 for the state that the link to the geo peer is in: not_configured, connecting, connected, unreachable, refused or wrong_cluster",
            self.geo_link_state.clone(),
        );
        registry.register(
            "geo_link_identity_mismatches",
            "Checks in which the cluster that the link to the geo peer reached named another origin or cluster_uid",
            self.geo_link_identity_mismatches_total.clone(),
        );
        registry.register(
            "geo_shadow_topics_unlinked",
            "Shadow topics of geo_link topics of the geo peer that nothing pulls, because the peer has no link settings",
            self.geo_shadow_topics_unlinked.clone(),
        );
        registry.register(
            "geo_peer_manifest_requests",
            "Listings and reads of the geo peer's manifests that this shard sent to its store",
            self.geo_peer_manifest_requests_total.clone(),
        );
        registry.register(
            "geo_peer_manifest_failures",
            "Listings and reads of the geo peer's manifests that failed",
            self.geo_peer_manifest_failures_total.clone(),
        );
        registry.register(
            "geo_peer_manifests_refused",
            "Manifests of the geo peer that a shadow partition refused: they go back, name another incarnation or do not check",
            self.geo_peer_manifests_refused_total.clone(),
        );
        registry.register(
            "geo_peer_manifest_commands",
            "Commands that the shadow partitions here proposed to commit the geo peer's manifests",
            self.geo_peer_manifest_commands_total.clone(),
        );
        registry.register(
            "geo_peer_manifest_listed_seconds",
            "Unix time of the last listing of the geo peer's manifests that succeeded",
            self.geo_peer_manifest_listed_seconds.clone(),
        );
        registry.register(
            "geo_shadow_partitions_behind",
            "Shadow partitions whose primary is on this shard and whose committed manifest is behind the geo peer's",
            self.geo_shadow_partitions_behind.clone(),
        );
        registry.register(
            "geo_shadow_manifest_lag_seconds",
            "How long the furthest behind shadow partition on this shard has been behind the geo peer's manifest",
            self.geo_shadow_manifest_lag_seconds.clone(),
        );
    }

    fn register_geo_copies(&self, registry: &mut Registry) {
        registry.register(
            "geo_peer_copied_segments",
            "Segments of the geo peer that the copies here stored in this cluster's own store",
            self.geo_peer_copied_segments_total.clone(),
        );
        registry.register(
            "geo_peer_copied_bytes",
            "Bytes of the .log and .index objects that the copies here read from the geo peer's store",
            self.geo_peer_copied_bytes_total.clone(),
        );
        registry.register(
            "geo_peer_composed_segments",
            "Merged segments of the geo peer whose .log the copies here joined from their own objects inside the store",
            self.geo_peer_composed_segments_total.clone(),
        );
        registry.register(
            "geo_peer_composed_bytes",
            "Bytes of the .log objects that the copies here joined from their own objects",
            self.geo_peer_composed_bytes_total.clone(),
        );
        registry.register(
            "geo_peer_compose_fallbacks",
            "Merged segments of the geo peer that the copies here copied from the peer's store although they held segments it was merged of, by reason",
            self.geo_peer_compose_fallbacks_total.clone(),
        );
        registry.register(
            "geo_peer_copy_failures",
            "Copy passes of the geo peer's segments that stopped early; the next pass goes on",
            self.geo_peer_copy_failures_total.clone(),
        );
        registry.register(
            "geo_peer_copy_exposed_segments",
            "Segments of the geo peer that waited too long for their copy and that shadow partitions serve from the peer's store",
            self.geo_peer_copy_exposed_segments_total.clone(),
        );
        registry.register(
            "geo_peer_server_side_copies",
            "Objects of the geo peer's segments that the store copied inside itself for the copies here",
            self.geo_peer_server_side_copies_total.clone(),
        );
        registry.register(
            "geo_peer_server_side_copied_bytes",
            "Bytes of the objects of the geo peer that the store copied inside itself",
            self.geo_peer_server_side_copied_bytes_total.clone(),
        );
        registry.register(
            "geo_peer_copy_fallbacks",
            "Objects of the geo peer's segments that the copies here read from the peer's store and wrote, by why the store did not copy them",
            self.geo_peer_copy_fallbacks_total.clone(),
        );
        registry.register(
            "geo_peer_server_side_copy_refusals",
            "Refusals of the store to copy the geo peer's objects inside itself, by reason",
            self.geo_peer_server_side_copy_refusals_total.clone(),
        );
        registry.register(
            "geo_peer_copy_deleted_objects",
            "Objects of the copies of the geo peer's segments that were deleted",
            self.geo_peer_copy_deleted_objects_total.clone(),
        );
        registry.register(
            "geo_peer_copy_behind_segments",
            "Segments that the shadow partitions here list and their copies do not hold yet",
            self.geo_peer_copy_behind_segments.clone(),
        );
    }

    fn register_geo_positions(&self, registry: &mut Registry) {
        registry.register(
            "geo_peer_position_requests",
            "Listings and reads of the geo peer's consumer group positions that this shard sent to its store",
            self.geo_peer_position_requests_total.clone(),
        );
        registry.register(
            "geo_peer_position_failures",
            "Listings and reads of the geo peer's consumer group positions that failed",
            self.geo_peer_position_failures_total.clone(),
        );
        registry.register(
            "geo_peer_positions_adopted",
            "Consumer group positions of the geo peer that the partitions here proposed to take",
            self.geo_peer_positions_adopted_total.clone(),
        );
        registry.register(
            "geo_positions_stored",
            "Objects of consumer group positions that this shard stored in the node's store",
            self.geo_positions_stored_total.clone(),
        );
        registry.register(
            "geo_positions_store_failures",
            "Objects of consumer group positions that the node's store refused",
            self.geo_positions_store_failures_total.clone(),
        );
        registry.register(
            "geo_positions_commits_confirmed",
            "Successful explicit offset stores on geo and shadow partitions, normally after upload or without an upload if the group disappeared or the shadow detached",
            self.geo_positions_commits_confirmed_total.clone(),
        );
        registry.register(
            "geo_positions_commits_uncertain",
            "Offset stores of consumer groups on geo and shadow partitions answered as uncertain, their positions not stored in time or their partitions no longer led here",
            self.geo_positions_commits_uncertain_total.clone(),
        );
        registry.register(
            "geo_positions_commits_refused",
            "Offset stores refused with 3024 because the geo position table was full, including reservation failures before a reply is held",
            self.geo_positions_commits_refused_total.clone(),
        );
        registry.register(
            "geo_positions_resume_waiting",
            "1 while group polls of geo and shadow partitions here wait for every geo peer's positions after a start",
            self.geo_positions_resume_waiting.clone(),
        );
        registry.register(
            "geo_positions_crowded_wait_timeouts",
            "Times a crowded geo partition stopped waiting for missing peer views after positions_resume_timeout and folded unknown holders",
            self.geo_positions_crowded_wait_timeouts_total.clone(),
        );
    }

    /// The text scrape of this handle alone, for the assertions on series
    /// without a value accessor, such as histogram counts.
    #[cfg(test)]
    pub(crate) fn scrape(&self) -> String {
        let mut registry = Registry::default();
        self.register(&mut registry);
        let mut buffer = String::new();
        prometheus_client::encoding::text::encode(&mut buffer, &registry)
            .expect("scrape encoding succeeds");
        buffer
    }
}
