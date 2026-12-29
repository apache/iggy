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

//! Per-shard periodic segment cleaner.
//!
//! A tiered topic is the exception to what follows: its retention covers the
//! segments in the object store too, so only the partition primary decides,
//! and the decision is committed as a `TruncatePartition` that every replica
//! enforces.
//!
//! A topic that places its batches is another: its messages are in the
//! long-term segments of the object store, so the partition primary judges
//! the policy over those and commits what it removes as a trim, which every
//! replica follows.
//!
//! A shadow topic of a retired origin is the last: no manifest of the origin
//! trims it again, so the partition primary judges the retention of the
//! topic in the peer over the manifest it committed, and commits what that
//! removes as one more manifest. Nothing reaches the peer's store.
//!
//! Local and unreplicated: every replica (primary and backup) trims its own
//! expired or over-budget sealed segments. Divergence in physical log start is
//! invisible to clients because reads are served by the partition primary. The
//! timer resolves each owned partition's retention policy from metadata and
//! stamps `now`, then hands a `CleanPartition` request to the shard pump, the
//! single writer of partition state, which performs the deletion serialized
//! with reads. This mirrors the legacy server's `MessagesCleaner` ->
//! message-pump `CleanTopicMessages` path.

use crate::shell::ServerShard;
use consensus::{Consensus, MetadataHandle, PartitionsHandle};
use iggy_binary_protocol::{Command, HEADER_SIZE, Operation, RoutedRequestHeader};
use iggy_common::{IggyDuration, IggyExpiry, IggyTimestamp, MaxTopicSize};
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::stream::Streams;
use partitions::{LONG_TERM_SEGMENT_BYTES, LocalEnvelope};
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::{PartitionSubmitTicket, Receiver};
use std::collections::HashSet;
use std::rc::Rc;
use std::time::Duration;
use tracing::{trace, warn};

/// Disclosure for a `max_topic_size` the server cannot enforce as written,
/// shared by admission (which says it once, when the cap is set) and the
/// cleaner (which says it once per topic, when it floors the budget).
pub const UNENFORCEABLE_TOPIC_SIZE_WARN: &str = concat!(
    "max_topic_size is below what retention can enforce; the segment cleaner keeps at ",
    "least one sealed segment per partition instead, and enforces nothing while disabled"
);

/// Run the cleaner until `stop` fires. Wakes every `interval`; expiry and size
/// are evaluated against wall-clock and resident bytes, so no metadata-commit
/// wake is needed.
pub async fn run_segment_cleaner(shard: Rc<ServerShard>, stop: Receiver<()>, interval: Duration) {
    trace!(
        shard = shard.id,
        interval_ms = interval.as_millis(),
        "segment cleaner started"
    );
    let mut memory = CleanerMemory::default();
    loop {
        // `Ok(_)`: stop signalled -> exit. `Err(_)`: interval elapsed -> pass.
        if compio::time::timeout(interval, stop.recv()).await.is_ok() {
            break;
        }
        stage_owned_partitions(&shard, &mut memory);
    }
    trace!(shard = shard.id, "segment cleaner exited");
}

/// What the cleaner carries from one pass to the next.
#[derive(Debug, Default)]
pub struct CleanerMemory {
    /// The topics already named in a floor-raise log, so the disclosure lands
    /// once per topic instead of once per interval tick. Slab ids are reused
    /// after a delete, so the creation revision is part of the key: a topic
    /// recreated into the same slots discloses again. Only grows, and only for
    /// topics whose configured cap is below what can be enforced, so it stays
    /// far smaller than the topic table.
    reported_floors: HashSet<(usize, usize, u64)>,
    /// The partition whose retention pass or retention start an inbox
    /// refused first in the last pass, where the next pass starts.
    resume: Option<IggyNamespace>,
    /// The inbox refused an upload pass in the last pass, so this pass
    /// stages the upload passes before the retention starts.
    uploads_first: bool,
}

/// Stage a cleaner pass for every partition this shard owns whose topic has a
/// retention policy. Reads config off-pump and hands the resolved decision to
/// the pump. A partition with no policy stages no pass, but a voter still
/// reports the start an earlier policy left when it passed the floor. A
/// migration needs retention off, and the I/O lane finishes a removal after
/// its pass, so without these reports the deletion floor would stay below the
/// last trim.
///
/// The reports share shard 0's bounded inbox, which on shard 0 also takes the
/// retention and upload passes. A pass starts at the partition whose
/// retention pass or report an inbox refused first in the last pass, so the
/// partitions early in the slot order cannot keep the later ones from
/// reporting or from enforcing their retention. After the first refused
/// report the rest wait for the next pass, and a pass after the inbox refused
/// an upload pass reports after its upload passes.
pub fn stage_owned_partitions(shard: &Rc<ServerShard>, memory: &mut CleanerMemory) {
    let now = IggyTimestamp::now();
    let namespaces = memory.pass_order(shard.plane.partitions().namespaces().copied().collect());
    let mut reports = Reports::new(std::mem::take(&mut memory.uploads_first));
    let streams = shard.plane.metadata().mux_stm.streams();
    let tiered_storage_ready = shard
        .plane
        .metadata()
        .applied_frontier()
        .tiered_storage_ready();
    let max_message_size = u64::try_from(shard.bus_max_message_size()).unwrap_or(u64::MAX);
    let mut tiered = Vec::new();
    for namespace in namespaces {
        if let Some(taken) = stage_retired_peer(shard, namespace, now) {
            memory.staged(namespace, taken);
            continue;
        }
        let Some((message_expiry, max_topic_size, partition_count, segment_size)) =
            streams.topic_retention_config(namespace.stream_id(), namespace.topic_id())
        else {
            continue;
        };

        let long_term = placing_incarnation(shard, namespace);

        // `ServerDefault` resolves to "never expire" here, matching the legacy
        // cleaner: a topic created with the server default never expires
        // segments unless an explicit duration was stored.
        let has_expiry = !matches!(
            message_expiry,
            IggyExpiry::NeverExpire | IggyExpiry::ServerDefault
        );
        // A topic that left `segment_size` unset rotates at the node default,
        // which is the same value admission floors its cap against.
        let segment_size = segment_size.map_or(iggy_common::DEFAULT_SEGMENT_SIZE, |segment_size| {
            segment_size.as_bytes_u64()
        });
        // The policy of a partition that places its batches removes
        // long-term segments, so the least it can keep is one of those.
        let sealed_segment_ceiling = if long_term.is_some() {
            LONG_TERM_SEGMENT_BYTES as u64
        } else {
            segment_size.saturating_add(max_message_size)
        };
        let budget = per_partition_size_budget(
            max_topic_size,
            iggy_common::DEFAULT_MAX_TOPIC_SIZE,
            partition_count,
            sealed_segment_ceiling,
        );
        let max_bytes = budget.map(|budget| budget.max_bytes);
        if let Some(created_revision) = long_term {
            let retention = (message_expiry, max_bytes);
            let local = long_term_local_envelope(streams, namespace, partition_count);
            let taken =
                stage_long_term_passes(shard, namespace, created_revision, now, retention, local);
            memory.staged(namespace, taken);
        }

        if let Some((age, size)) =
            streams.topic_local_retention(namespace.stream_id(), namespace.topic_id())
        {
            // An evicted segment is read back from the store, so a node
            // evicts only while it can tier topics: it passes the store
            // identity check and its partitions read remote segments.
            if tiered_storage_ready {
                let envelope = local_envelope(age, size, partition_count);
                let taken = shard.request_evict_partition(namespace, now, envelope);
                memory.staged(namespace, taken);
            }
            let retention = (has_expiry || budget.is_some()).then_some((message_expiry, max_bytes));
            // The upload passes are staged after the loop, where the shard
            // orders them.
            tiered.extend(stage_tiered_passes(
                shard, streams, memory, namespace, now, retention,
            ));
            continue;
        }
        if !has_expiry && budget.is_none() {
            if long_term.is_none() {
                reports.report(shard, memory, namespace);
            }
            continue;
        }
        if let Some(budget) = budget
            && budget.max_bytes > budget.configured_share
            && memory.reported_floors.insert((
                namespace.stream_id(),
                namespace.topic_id(),
                streams
                    .created_revision_for_namespace(namespace)
                    .unwrap_or_default(),
            ))
        {
            report_floored_budget(shard, namespace, partition_count, budget);
        }
        // The long-term passes hold the retention of a partition that
        // places its batches.
        if long_term.is_none() {
            let retention = (message_expiry, max_bytes);
            let taken = stage_local_retention(shard, streams, namespace, now, retention);
            memory.staged(namespace, taken);
        }
    }
    // The timed pass is what retries an upload the store refused and an
    // advance that did not commit. It is also the only upload pass that
    // knows the committed truncation watermark.
    memory.uploads_first = !shard.request_upload_passes(&tiered, now);
    reports.release(shard, memory);
}

/// The retention starts of one cleaner pass, which share shard 0's bounded
/// inbox.
struct Reports {
    /// Hold the reports until the upload passes are staged.
    after_uploads: bool,
    held: Vec<IggyNamespace>,
    /// Shard 0's inbox refused a report of this pass, and would refuse the
    /// rest as well.
    refused: bool,
}

impl Reports {
    const fn new(after_uploads: bool) -> Self {
        Self {
            after_uploads,
            held: Vec::new(),
            refused: false,
        }
    }

    /// Report the retained start of `namespace` now, or after the upload
    /// passes.
    fn report(
        &mut self,
        shard: &ServerShard,
        memory: &mut CleanerMemory,
        namespace: IggyNamespace,
    ) {
        if self.after_uploads {
            self.held.push(namespace);
        } else if !self.refused {
            let taken = shard.report_unretained_start(namespace);
            memory.staged(namespace, taken);
            self.refused = !taken;
        }
    }

    /// Report the starts held for after the upload passes.
    fn release(mut self, shard: &ServerShard, memory: &mut CleanerMemory) {
        self.after_uploads = false;
        for namespace in std::mem::take(&mut self.held) {
            self.report(shard, memory, namespace);
        }
    }
}

impl CleanerMemory {
    /// `namespaces` in the order of this pass, from the one refused first in
    /// the last pass on.
    fn pass_order(&mut self, mut namespaces: Vec<IggyNamespace>) -> Vec<IggyNamespace> {
        if let Some(first) = self
            .resume
            .take()
            .and_then(|resume| namespaces.iter().position(|&namespace| namespace == resume))
        {
            namespaces.rotate_left(first);
        }
        namespaces
    }

    /// Start the next pass at `namespace` when an inbox refused what this
    /// pass staged for it, so `taken` is `false`, unless it refused an
    /// earlier partition of this pass first.
    fn staged(&mut self, namespace: IggyNamespace, taken: bool) {
        if !taken {
            let _: &mut IggyNamespace = self.resume.get_or_insert(namespace);
        }
    }
}

/// Stage the passes of `namespace`, a partition of a tiered topic, for its
/// committed incarnation, and return its timed upload pass. `retention` is
/// the topic's expiry and the partition's byte budget, `None` when the topic
/// has no policy. `None` when no incarnation of the partition is committed.
fn stage_tiered_passes(
    shard: &ServerShard,
    streams: &Streams,
    memory: &mut CleanerMemory,
    namespace: IggyNamespace,
    now: IggyTimestamp,
    retention: Option<(IggyExpiry, Option<u64>)>,
) -> Option<(IggyNamespace, u64, Option<u64>)> {
    // One lookup, so every pass names the incarnation the watermark was
    // read for.
    let (created_revision, committed_up_to) = streams
        .with_committed_partition(namespace, |partition| {
            (partition.created_revision, partition.delete_watermark())
        })?;
    // Staged before the deletes, which wait for a manifest that stopped
    // listing what they remove.
    shard.request_publish_manifest(namespace, created_revision, now);
    // Staged whatever the topic's policy is: a truncation a client asked for
    // leaves objects behind as well. The same frame starts the jobs that
    // verify the stored segments.
    shard.request_delete_objects(namespace, created_revision, now, committed_up_to);
    // Retention of a tiered topic covers its remote segments too, so no
    // replica expires its own: the partition primary decides, and the
    // decision reaches every replica as a committed truncation.
    if let Some((message_expiry, max_bytes)) = retention {
        let taken = shard.request_retain_partition(
            namespace,
            created_revision,
            now,
            message_expiry,
            max_bytes,
            committed_up_to,
        );
        memory.staged(namespace, taken);
    }
    Some((namespace, created_revision, committed_up_to))
}

/// Stage the retention of a partition that expires its own segments by
/// `message_expiry` and `max_bytes`, unless its topic is a `geo_link` topic
/// of this cluster, whose primary decides it. Returns `false` when this
/// shard's inbox refused the pass.
fn stage_local_retention(
    shard: &Rc<ServerShard>,
    streams: &Streams,
    namespace: IggyNamespace,
    now: IggyTimestamp,
    (message_expiry, max_bytes): (IggyExpiry, Option<u64>),
) -> bool {
    stage_active_segment_roll(shard, namespace, now, message_expiry);
    stage_link_origin(shard, streams, namespace, now, (message_expiry, max_bytes))
        .unwrap_or_else(|| shard.request_clean_partition(namespace, now, message_expiry, max_bytes))
}

/// Stage the retention of `namespace` when it is a shadow partition whose
/// origin retired: the topic's expiry in the peer, and its size shared
/// evenly between its partitions. `None` when it is not one, and otherwise
/// whether this shard's inbox took the pass.
fn stage_retired_peer(
    shard: &ServerShard,
    namespace: IggyNamespace,
    now: IggyTimestamp,
) -> Option<bool> {
    let streams = shard.plane.metadata().mux_stm.streams();
    let (created_revision, retention, partition_count) =
        streams.retired_shadow_retention(namespace)?;
    let message_expiry = retention
        .expiry_micros()
        .map_or(IggyExpiry::NeverExpire, |micros| {
            IggyExpiry::ExpireDuration(IggyDuration::from(Duration::from_micros(micros)))
        });
    let max_bytes = retention
        .max_bytes()
        .map(|bytes| bytes / u64::try_from(partition_count.max(1)).unwrap_or(u64::MAX));
    Some(shard.request_retain_retired_peer(
        namespace,
        created_revision,
        now,
        message_expiry,
        max_bytes,
    ))
}

/// The incarnation of the partition of `namespace` when it is on this shard
/// and keeps the long-term log, which is what its long-term passes are
/// staged for.
fn placing_incarnation(shard: &ServerShard, namespace: IggyNamespace) -> Option<u64> {
    if !shard.plane.partitions().keeps_long_term_log(&namespace) {
        return None;
    }
    shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .with_committed_partition(namespace, |partition| partition.created_revision)
}

/// Stage the retention of `namespace` when it is a partition of a `geo_link`
/// topic of this cluster that does not tier. Its peers hold its retention, so
/// its primary decides it, as for a tiered one. `None` when it is not one,
/// and otherwise whether this shard's inbox took the pass.
fn stage_link_origin(
    shard: &ServerShard,
    streams: &Streams,
    namespace: IggyNamespace,
    now: IggyTimestamp,
    (message_expiry, max_bytes): (IggyExpiry, Option<u64>),
) -> Option<bool> {
    let (created_revision, committed_up_to) = link_origin(streams, namespace)?;
    Some(shard.request_retain_partition(
        namespace,
        created_revision,
        now,
        message_expiry,
        max_bytes,
        committed_up_to,
    ))
}

/// The incarnation and the committed truncation watermark of the partition
/// of `namespace` when its topic is a `geo_link` topic of this cluster.
fn link_origin(streams: &Streams, namespace: IggyNamespace) -> Option<(u64, Option<u64>)> {
    streams.read(|inner| {
        let stream = inner.items.get(namespace.stream_id())?;
        let topic = stream.topics.get(namespace.topic_id())?;
        if !topic.resolved.runtime.geo_link_origin {
            return None;
        }
        let partition = inner.committed_partition(namespace)?;
        Some((partition.created_revision, partition.delete_watermark()))
    })
}

/// Say that `budget` enforces more than the topic's cap gives a partition.
fn report_floored_budget(
    shard: &ServerShard,
    namespace: IggyNamespace,
    partition_count: usize,
    budget: PartitionSizeBudget,
) {
    warn!(
        shard = shard.id,
        stream_id = namespace.stream_id(),
        topic_id = namespace.topic_id(),
        max_topic_size = budget.resolved_cap,
        partition_count,
        configured_share = budget.configured_share,
        enforced_per_partition = budget.max_bytes,
        "{UNENFORCEABLE_TOPIC_SIZE_WARN}"
    );
}

/// Stage the passes of a partition that places its batches: it rewrites them
/// into long-term segments, trims the ones that left the topic's `retention`
/// (its expiry and the partition's byte budget), publishes what it stored,
/// and deletes the objects of the segments its long-term log stopped listing.
/// A replica that is not the partition's primary only follows the trim: it
/// removes its own segments below it, and those below the long-term floor
/// that left `local`.
///
/// The retention pass is staged whatever the policy, so a replica follows a
/// trim that committed before the policy was taken away. Returns `false`
/// when this shard's inbox refused the retention pass.
fn stage_long_term_passes(
    shard: &ServerShard,
    namespace: IggyNamespace,
    created_revision: u64,
    now: IggyTimestamp,
    retention: (IggyExpiry, Option<u64>),
    local: Option<LocalEnvelope>,
) -> bool {
    shard.request_rewrite_segments(namespace, created_revision);
    let (message_expiry, max_bytes) = retention;
    let taken = local.map_or_else(
        || {
            shard.request_retain_long_term(
                namespace,
                created_revision,
                now,
                message_expiry,
                max_bytes,
            )
        },
        |local| {
            shard.request_retain_long_term_within(
                namespace,
                created_revision,
                now,
                retention,
                local,
            )
        },
    );
    shard.request_publish_manifest(namespace, created_revision, now);
    // The long-term log alone bounds these deletes, so no watermark.
    shard.request_delete_objects(namespace, created_revision, now, None);
    taken
}

/// What one partition of a topic that keeps the long-term log keeps on local
/// disk of its segments at or below the long-term floor: the topic's
/// `local_retention_age` and its share of `local_retention_size`. `None`
/// when the topic keeps them all.
fn long_term_local_envelope(
    streams: &Streams,
    namespace: IggyNamespace,
    partition_count: usize,
) -> Option<LocalEnvelope> {
    let (age, size) = streams.read(|inner| {
        let resolved = &inner
            .items
            .get(namespace.stream_id())?
            .topics
            .get(namespace.topic_id())?
            .resolved;
        Some((resolved.local_retention_age, resolved.local_retention_size))
    })?;
    let envelope = local_envelope(age, size, partition_count);
    let keeps_all = matches!(
        envelope.age,
        IggyExpiry::NeverExpire | IggyExpiry::ServerDefault
    ) && envelope.size.is_none();
    (!keeps_all).then_some(envelope)
}

/// What one partition of a tiered topic keeps on local disk. The topic's
/// `local_retention_size` is shared evenly between its partitions, as
/// `max_topic_size` is.
fn local_envelope(age: IggyExpiry, size: MaxTopicSize, partition_count: usize) -> LocalEnvelope {
    let size = match size {
        MaxTopicSize::Custom(size) => {
            Some(size.as_bytes_u64() / u64::try_from(partition_count.max(1)).unwrap_or(u64::MAX))
        }
        MaxTopicSize::Unlimited | MaxTopicSize::ServerDefault => None,
    };
    LocalEnvelope { age, size }
}

fn should_roll_active_segment(
    shard: &Rc<ServerShard>,
    namespace: IggyNamespace,
    now: IggyTimestamp,
    message_expiry: IggyExpiry,
) -> Option<u64> {
    shard
        .plane
        .partitions()
        .with_partition(&namespace, |partition| {
            (partition.consensus().is_primary()
                && partition.consensus().is_normal()
                && partition.retention_roll_needed(now, message_expiry)
                && !partition.roll_segment_pending())
            .then_some(partition.created_revision())
        })
        .flatten()
}

fn stage_active_segment_roll(
    shard: &Rc<ServerShard>,
    namespace: IggyNamespace,
    now: IggyTimestamp,
    message_expiry: IggyExpiry,
) {
    let Some(incarnation) = should_roll_active_segment(shard, namespace, now, message_expiry)
    else {
        return;
    };
    let metadata_op = shard.plane.metadata().applied_frontier().get();
    // The pending-state check prevents another auto-commit roll from being
    // staged before this one is consumed.
    let request = roll_segment_request(namespace, metadata_op, incarnation, metadata_op);
    // A refused submit stages no roll, so the next cleaner pass checks the
    // roll again.
    let _: Option<PartitionSubmitTicket> = shard.partition_submit(namespace, request).ok();
}

#[expect(
    clippy::expect_used,
    reason = "`HEADER_SIZE` is the 256 bytes of a consensus header"
)]
fn roll_segment_request(
    namespace: IggyNamespace,
    metadata_op: u64,
    incarnation: u64,
    request_id: u64,
) -> Message<RoutedRequestHeader> {
    let size = HEADER_SIZE;
    let request = Message::<RoutedRequestHeader>::new(size);
    request.transmute_header(|_, header: &mut RoutedRequestHeader| {
        *header = RoutedRequestHeader {
            command: Command::Request,
            operation: Operation::RollSegment,
            size: u32::try_from(size).expect("roll request fits u32"),
            client: message_bus::AUTO_COMMIT_CLIENT_ID,
            session: 1,
            request: request_id,
            group: namespace.inner(),
            partition_incarnation: incarnation,
            minimum_metadata_op: metadata_op,
            metadata_watermark: metadata_op,
            ..Default::default()
        };
    })
}

/// A topic's enforced per-partition budget, next to the share it was derived
/// from. The two differ exactly when the configured cap is too small to be
/// enforceable, which is what the cleaner discloses once per topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PartitionSizeBudget {
    /// Cap on this partition's SEALED bytes.
    max_bytes: u64,
    /// `max_topic_size / partition_count`, before the floor.
    configured_share: u64,
    /// The topic-wide cap the share came from, with `ServerDefault` already
    /// resolved to the node default. The sentinel's own `as_bytes_u64()` is 0,
    /// so this is what a caller has to report.
    resolved_cap: u64,
}

/// Per-partition byte budget for a topic, or `None` for "no cap".
///
/// The cluster has no single owner of a topic-wide total, so each partition
/// keeps an equal share.
///
/// That share is raised to `sealed_segment_ceiling`, the largest a single
/// SEALED segment can be. Admission rejects a cap below one segment TOPIC-wide,
/// so an accepted cap can still divide into a share smaller than one segment,
/// and a share below what one sealed segment reaches retains no history at all:
/// the oldest sealed segment is over budget the moment it seals, every pass,
/// forever. The floor makes the cap mean "keep at least the newest sealed
/// segment", which is the least an enforceable retention policy can say. The
/// raise is disclosed by the caller, since the enforced value then diverges
/// from the one `GetTopic` echoes.
///
/// The ceiling is `segment_size` plus the CONFIGURED bus frame cap, not a
/// compile-time constant: rotation fires after the append that crosses the
/// target, so the crossing batch lands whole and a sealed segment runs up to
/// one maximum bus frame past `segment_size`. An operator who raises that knob
/// grows real sealed segments with it.
///
/// `ServerDefault` is resolved against `DEFAULT_MAX_TOPIC_SIZE` HERE, at
/// enforcement time. Create admission rewrites the sentinel before
/// replication, but an UPDATE to `ServerDefault` leaves it in committed state,
/// and reading that as "no cap" made an updated topic behave differently from
/// an identically configured created one. `DEFAULT_MAX_TOPIC_SIZE` is a
/// compile-time const set to unlimited, so this still yields `None` today.
fn per_partition_size_budget(
    max_topic_size: MaxTopicSize,
    default_max_topic_size: u64,
    partition_count: usize,
    sealed_segment_ceiling: u64,
) -> Option<PartitionSizeBudget> {
    let resolved_cap = max_topic_size.resolve(default_max_topic_size)?;
    let divisor = u64::try_from(partition_count).unwrap_or(1).max(1);
    let configured_share = resolved_cap / divisor;
    Some(PartitionSizeBudget {
        max_bytes: configured_share.max(sealed_segment_ceiling),
        configured_share,
        resolved_cap,
    })
}

#[cfg(test)]
mod tests {
    use super::{PartitionSizeBudget, per_partition_size_budget};

    #[test]
    fn given_local_retention_when_resolving_an_envelope_should_share_the_size_between_partitions() {
        let age = iggy_common::IggyExpiry::NeverExpire;
        let size =
            |bytes: u64| iggy_common::MaxTopicSize::Custom(iggy_common::IggyByteSize::from(bytes));
        assert_eq!(
            crate::segment_cleaner::local_envelope(age, size(900), 3),
            partitions::LocalEnvelope {
                age,
                size: Some(300)
            }
        );
        assert_eq!(
            crate::segment_cleaner::local_envelope(age, size(900), 0).size,
            Some(900)
        );
        assert_eq!(
            crate::segment_cleaner::local_envelope(age, iggy_common::MaxTopicSize::Unlimited, 3)
                .size,
            None
        );
        assert_eq!(
            crate::segment_cleaner::local_envelope(
                age,
                iggy_common::MaxTopicSize::ServerDefault,
                3
            )
            .size,
            None
        );
    }
    use iggy_common::MaxTopicSize;

    /// A ceiling low enough that the share is what the assertion is about.
    const NO_FLOOR: u64 = 1;

    fn budget(max_bytes: u64, configured_share: u64, resolved_cap: u64) -> PartitionSizeBudget {
        PartitionSizeBudget {
            max_bytes,
            configured_share,
            resolved_cap,
        }
    }

    #[test]
    fn server_default_resolves_to_the_node_default_at_enforcement_time() {
        // A topic UPDATED back to `ServerDefault` keeps the sentinel in
        // committed state; the cleaner must enforce the node default anyway, or
        // it diverges from a topic CREATED with the same setting (whose
        // sentinel admission already rewrote).
        assert_eq!(
            per_partition_size_budget(MaxTopicSize::ServerDefault, 4096, 4, NO_FLOOR),
            Some(budget(1024, 1024, 4096)),
            "the node default is resolved and split across partitions"
        );
        // Shipped config: server default is unlimited -> still no cap.
        assert_eq!(
            per_partition_size_budget(MaxTopicSize::ServerDefault, u64::MAX, 4, NO_FLOOR),
            None
        );
        // A zero node default must read as "no cap", never as a zero budget
        // that trims every sealed segment.
        assert_eq!(
            per_partition_size_budget(MaxTopicSize::ServerDefault, 0, 4, NO_FLOOR),
            None
        );
    }

    #[test]
    fn explicit_sizes_ignore_the_node_default() {
        assert_eq!(
            per_partition_size_budget(MaxTopicSize::Custom(4096u64.into()), 64, 2, NO_FLOOR),
            Some(budget(2048, 2048, 4096))
        );
        assert_eq!(
            per_partition_size_budget(MaxTopicSize::Unlimited, 64, 2, NO_FLOOR),
            None
        );
        // Zero partitions must not divide by zero.
        assert_eq!(
            per_partition_size_budget(MaxTopicSize::Custom(4096u64.into()), 64, 0, NO_FLOOR),
            Some(budget(4096, 4096, 4096))
        );
    }

    #[test]
    fn a_share_below_one_sealed_segment_is_raised_to_it() {
        // 8 MiB segments, 1 MiB bus cap: a sealed segment reaches 9 MiB.
        let segment_size = 8 * 1024 * 1024;
        let ceiling = segment_size + 1024 * 1024;

        // The shape admission accepts at the floor: cap == one segment, one
        // partition. The bare share (8 MiB) is under what a sealed segment
        // reaches, so it would delete each segment as it seals.
        assert_eq!(
            per_partition_size_budget(MaxTopicSize::Custom(segment_size.into()), 0, 1, ceiling),
            Some(budget(ceiling, segment_size, segment_size)),
            "an at-floor cap enforces one sealed segment, not zero"
        );

        // The divisor reintroduces the same shape at any accepted cap: 16 x 8
        // MiB passes admission, then splits into 8 MiB per partition.
        assert_eq!(
            per_partition_size_budget(
                MaxTopicSize::Custom((segment_size * 16).into()),
                0,
                16,
                ceiling
            ),
            Some(budget(ceiling, segment_size, segment_size * 16))
        );

        // A cap with room to spare keeps its share untouched, so the floor
        // never loosens a policy that was already enforceable.
        let roomy = ceiling * 10;
        assert_eq!(
            per_partition_size_budget(MaxTopicSize::Custom(roomy.into()), 0, 1, ceiling),
            Some(budget(roomy, roomy, roomy))
        );
    }
}
