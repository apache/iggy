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

//! The share of a topic's `max_topic_size` that retention enforces on each
//! of its partitions.

use crate::LONG_TERM_SEGMENT_BYTES;
use iggy_common::{DEFAULT_MAX_TOPIC_SIZE, DEFAULT_SEGMENT_SIZE, IggyByteSize, MaxTopicSize};

/// A topic's enforced per-partition budget, next to the share it was derived
/// from.
///
/// The two differ exactly when the configured cap is too small to be
/// enforceable, which is what the cleaner discloses once per topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionSizeBudget {
    /// Cap on this partition's SEALED bytes.
    pub max_bytes: u64,
    /// `max_topic_size / partition_count`, before the floor.
    pub configured_share: u64,
    /// The topic-wide cap the share came from, with `ServerDefault` already
    /// resolved to the node default. The sentinel's own `as_bytes_u64()` is 0,
    /// so this is what a caller has to report.
    pub resolved_cap: u64,
}

/// The budget of each of the `partition_count` partitions of a topic capped
/// at `max_topic_size`, or `None` for "no cap".
///
/// The share never goes below one sealed segment, which reaches
/// `segment_size` (the node default when the topic left it unset, the same
/// value admission floors its cap against) plus one bus frame of
/// `max_message_size`. The policy of a partition that places its batches
/// (`long_term`) removes long-term segments, so the least it can keep is one
/// of those.
#[must_use]
pub fn partition_size_budget(
    max_topic_size: MaxTopicSize,
    partition_count: usize,
    segment_size: Option<IggyByteSize>,
    max_message_size: u64,
    long_term: bool,
) -> Option<PartitionSizeBudget> {
    let sealed_segment_ceiling = if long_term {
        LONG_TERM_SEGMENT_BYTES as u64
    } else {
        segment_size
            .map_or(DEFAULT_SEGMENT_SIZE, |segment_size| {
                segment_size.as_bytes_u64()
            })
            .saturating_add(max_message_size)
    };
    per_partition_size_budget(
        max_topic_size,
        DEFAULT_MAX_TOPIC_SIZE,
        partition_count,
        sealed_segment_ceiling,
    )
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
