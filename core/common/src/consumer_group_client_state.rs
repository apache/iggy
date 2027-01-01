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

//! Client-side consumer-group + partitioning state for the VSR transport.
//!
//! The SDK resolves partition operations locally before encoding their namespace:
//! - a consumer-group member reads the assignment synced from the coordinator.
//! - `Balanced` produce round-robins per topic; `MessagesKey` hashes the key.
//!
//! Cursors must persist across calls, so this lives on the long-lived
//! transport. The coordinator fences stale assignments (rebalance), prompting
//! a re-sync.

use crate::{Identifier, IggyError};
use iggy_binary_protocol::primitives::partition_history::PartitionContext;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

#[derive(Debug, Default, Clone)]
struct GroupAssignment {
    partitions: Vec<u32>,
    generation: u64,
}

#[derive(Debug, Default)]
struct TopicPartitions {
    contexts: HashMap<u32, PartitionContext>,
    cursor: usize,
    /// HTTP only: the client may send to the topic but not read its details, the only HTTP
    /// source of send contexts, so its sends there carry none.
    send_contexts_refused: bool,
}

/// The session and assignment generations under which a client read a group
/// assignment.
#[doc(hidden)]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct AssignmentVersion {
    pub session: u64,
    pub generation: u64,
}

/// Per-transport cache of group assignments, producer cursors and send
/// contexts. Topic lookups borrow identifiers without formatting keys.
#[derive(Debug, Default)]
pub struct ConsumerGroupClientState {
    groups: Mutex<GroupState>,
    /// Bumped under the lock before each membership or assignment change.
    assignment_changes: AtomicU64,
    topic_partitions: Mutex<HashMap<Identifier, HashMap<Identifier, TopicPartitions>>>,
}

#[derive(Debug, Default)]
struct GroupState {
    generation: u64,
    assignments: HashMap<String, GroupAssignment>,
    /// Identifiers of the joined groups, so the heartbeat can rebuild a sync
    /// request without re-deriving them from the cache key. Keyed by the same
    /// `stream|topic|group` string as `assignments`.
    joined_groups: HashMap<String, (Identifier, Identifier, Identifier)>,
}

impl GroupState {
    fn set_assignment(&mut self, key: String, generation: u64, partitions: Vec<u32>) {
        let _: Option<GroupAssignment> = self.assignments.insert(
            key,
            GroupAssignment {
                partitions,
                generation,
            },
        );
    }
}

impl ConsumerGroupClientState {
    /// Snapshot of the assignment version and partitions.
    #[doc(hidden)]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the version and the partitions come from one lock, so they belong together"
    )]
    pub fn assignment_snapshot(&self, key: &str) -> (AssignmentVersion, Vec<u32>) {
        let groups = self.groups();
        let assignment = groups.assignments.get(key);
        let version = AssignmentVersion {
            session: groups.generation,
            generation: assignment.map_or(0, |assignment| assignment.generation),
        };
        let partitions =
            assignment.map_or_else(Vec::new, |assignment| assignment.partitions.clone());
        (version, partitions)
    }

    /// Changes before any answer of [`Self::is_current_assignment`] can change,
    /// so a caller that sees the same count can keep its earlier answer.
    #[doc(hidden)]
    pub fn assignment_changes(&self) -> u64 {
        self.assignment_changes.load(Ordering::Acquire)
    }

    /// Validate a buffered batch against the latest locally observed assignment.
    #[doc(hidden)]
    pub fn is_current_assignment(
        &self,
        key: &str,
        version: AssignmentVersion,
        partition: u32,
    ) -> bool {
        let groups = self.groups();
        groups.joined_groups.contains_key(key)
            && groups.generation == version.session
            && groups.assignments.get(key).is_some_and(|assignment| {
                assignment.generation == version.generation
                    && assignment.partitions.contains(&partition)
            })
    }

    /// An empty state: no group, no assignment and no topic.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// True if a non-empty assignment is cached for the group.
    #[must_use]
    pub fn has_assignment(&self, key: &str) -> bool {
        self.groups()
            .assignments
            .get(key)
            .is_some_and(|assignment| !assignment.partitions.is_empty())
    }

    /// Replace the cached assignment for a group.
    pub fn set_assignment(&self, key: String, generation: u64, partitions: Vec<u32>) {
        self.groups_mut()
            .set_assignment(key, generation, partitions);
    }

    /// Drop a group's cached assignment, so it must be synced again.
    pub fn invalidate_assignment(&self, key: &str) {
        let _: Option<GroupAssignment> = self.groups_mut().assignments.remove(key);
    }

    /// The next `Balanced` produce partition for a topic, advancing the cursor.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the cursor is taken modulo a u32 partition count, so the partition fits in u32"
    )]
    pub fn next_balanced_partition(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partitions_count: u32,
    ) -> u32 {
        if partitions_count == 0 {
            return 0;
        }
        (self.advance_cursor(stream_id, topic_id) % partitions_count as usize) as u32
    }

    /// The next `Balanced` produce partition for a topic among `preferred`, advancing the
    /// cursor. Without a preferred partition, the next one of all `partitions_count`.
    #[must_use]
    pub fn next_balanced_partition_among(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partitions_count: u32,
        preferred: &[u32],
    ) -> u32 {
        if preferred.is_empty() {
            return self.next_balanced_partition(stream_id, topic_id, partitions_count);
        }
        preferred[self.advance_cursor(stream_id, topic_id) % preferred.len()]
    }

    /// The balanced cursor of a topic before this call, which then moves on.
    fn advance_cursor(&self, stream_id: &Identifier, topic_id: &Identifier) -> usize {
        let mut map = self
            .topic_partitions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(topic) = map
            .get_mut(stream_id)
            .and_then(|topics| topics.get_mut(topic_id))
        {
            let cursor = topic.cursor;
            topic.cursor = topic.cursor.wrapping_add(1);
            return cursor;
        }
        let _: Option<TopicPartitions> = map.entry(stream_id.clone()).or_default().insert(
            topic_id.clone(),
            TopicPartitions {
                cursor: 1,
                ..Default::default()
            },
        );
        0
    }

    /// Replaces the cached send contexts of a topic with those of `partitions`,
    /// and clears its refused mark. The balanced cursor stays.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the topic entry is a borrow of the locked map, so the lock lives as long as the entry"
    )]
    pub fn set_topic_partitions(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partitions: &[crate::Partition],
    ) {
        let mut map = self
            .topic_partitions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let topic = map
            .entry(stream_id.clone())
            .or_default()
            .entry(topic_id.clone())
            .or_default();
        topic.contexts = partitions
            .iter()
            .map(|partition| (partition.id, partition.context))
            .collect();
        topic.send_contexts_refused = false;
    }

    /// The cached send context of a partition, `None` when the topic details
    /// were not read since the last invalidation.
    #[must_use]
    pub fn partition_context(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partition_id: u32,
    ) -> Option<PartitionContext> {
        self.topic_partitions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(stream_id)?
            .get(topic_id)?
            .contexts
            .get(&partition_id)
            .copied()
    }

    /// Remember that the topic details were refused to this client, so its sends to the topic go
    /// without a context instead of asking for the details again.
    pub fn refuse_send_contexts(&self, stream_id: &Identifier, topic_id: &Identifier) {
        self.topic_partitions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(stream_id.clone())
            .or_default()
            .entry(topic_id.clone())
            .or_default()
            .send_contexts_refused = true;
    }

    /// Whether the topic details were refused to this client, as
    /// [`Self::refuse_send_contexts`] records it.
    #[must_use]
    pub fn send_contexts_refused(&self, stream_id: &Identifier, topic_id: &Identifier) -> bool {
        self.topic_partitions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(stream_id)
            .and_then(|topics| topics.get(topic_id))
            .is_some_and(|topic| topic.send_contexts_refused)
    }

    /// Drops the cached send contexts and the refused mark of one topic, so the
    /// next send reads its details again. The balanced cursor stays.
    pub fn invalidate_topic(&self, stream_id: &Identifier, topic_id: &Identifier) {
        if let Some(topic) = self
            .topic_partitions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_mut(stream_id)
            .and_then(|topics| topics.get_mut(topic_id))
        {
            topic.contexts.clear();
            topic.send_contexts_refused = false;
        }
    }

    /// Names and numeric identifiers can cache the same partition under different keys.
    /// Already captured request contexts are independent of this discovery cache.
    pub fn invalidate_topic_discovery(&self) {
        let mut map = self
            .topic_partitions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for topic in map.values_mut().flat_map(HashMap::values_mut) {
            topic.contexts.clear();
            topic.send_contexts_refused = false;
        }
    }

    /// Record a joined group's identifiers so the heartbeat can re-sync it.
    pub fn register_group(
        &self,
        key: String,
        stream_id: Identifier,
        topic_id: Identifier,
        group_id: Identifier,
    ) {
        let _: Option<(Identifier, Identifier, Identifier)> = self
            .groups_mut()
            .joined_groups
            .insert(key, (stream_id, topic_id, group_id));
    }

    /// Forget a group (after leave / delete) so the heartbeat stops re-syncing.
    pub fn deregister_group(&self, key: &str) {
        let _: Option<(Identifier, Identifier, Identifier)> =
            self.groups_mut().joined_groups.remove(key);
    }

    /// True if the last assignment sync observed this client as a member. A
    /// member mid-rebalance or holding zero partitions is still registered, so
    /// this is a different question than [`Self::has_assignment`].
    #[must_use]
    pub fn is_registered(&self, key: &str) -> bool {
        self.groups().joined_groups.contains_key(key)
    }

    /// Identifiers of every group the client has joined on this transport.
    #[must_use]
    pub fn registered_groups(&self) -> Vec<(Identifier, Identifier, Identifier)> {
        self.groups().joined_groups.values().cloned().collect()
    }

    /// Drop what the consensus session owned. Membership is per connection
    /// and the coordinator fences assignments by a generation it tracks per
    /// session, so nothing synced under the old session holds once it is
    /// reset. The topic state stays: it belongs to a topic, not to a session,
    /// and clearing the balanced cursors would restart the produce round-robin
    /// at partition 0 on every reconnect.
    pub fn clear_session_scoped(&self) {
        let mut groups = self.groups_mut();
        groups.generation += 1;
        groups.assignments.clear();
        groups.joined_groups.clear();
    }

    #[doc(hidden)]
    pub fn session_generation(&self) -> u64 {
        self.groups().generation
    }

    /// Publishes membership and assignment together, only for the session that requested them.
    /// Returns whether the assignment differs from the cached one.
    #[doc(hidden)]
    #[expect(
        clippy::significant_drop_tightening,
        reason = "membership and assignment change under one lock, so no reader sees one without the other"
    )]
    pub fn apply_group_assignment(
        &self,
        generation: u64,
        key: String,
        identifiers: (Identifier, Identifier, Identifier),
        assignment: Option<(u64, Vec<u32>)>,
    ) -> Result<bool, IggyError> {
        let mut groups = self.groups_mut();
        if groups.generation != generation {
            return Err(IggyError::TransientNotAccepted);
        }
        let Some((assignment_generation, partitions)) = assignment else {
            let _: Option<GroupAssignment> = groups.assignments.remove(&key);
            let _: Option<(Identifier, Identifier, Identifier)> = groups.joined_groups.remove(&key);
            return Ok(false);
        };
        let changed = groups.assignments.get(&key).is_none_or(|cached| {
            cached.generation != assignment_generation || cached.partitions != partitions
        });
        let _: Option<(Identifier, Identifier, Identifier)> =
            groups.joined_groups.insert(key.clone(), identifiers);
        groups.set_assignment(key, assignment_generation, partitions);
        Ok(changed)
    }

    fn groups(&self) -> MutexGuard<'_, GroupState> {
        self.groups.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A reader that sees the new count then waits for this lock, so it never
    /// keeps an answer that the change made stale.
    fn groups_mut(&self) -> MutexGuard<'_, GroupState> {
        let groups = self.groups();
        let _: u64 = self.assignment_changes.fetch_add(1, Ordering::AcqRel);
        groups
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each step"
)]
mod tests {
    use super::*;

    fn partitions(count: u32) -> Vec<crate::Partition> {
        (0..count)
            .map(|id| crate::Partition {
                id,
                created_at: crate::IggyTimestamp::default(),
                segments_count: 0,
                current_offset: 0,
                size: crate::IggyByteSize::default(),
                messages_count: 0,
                context: PartitionContext::default(),
                members: Vec::new(),
                in_sync_members: Vec::new(),
            })
            .collect()
    }

    #[test]
    fn topic_identifiers_do_not_alias_and_discovery_refresh_preserves_the_cursor() {
        let state = ConsumerGroupClientState::new();
        let stream = Identifier::numeric(1).unwrap();
        let numeric = Identifier::numeric(2).unwrap();
        let named = Identifier::named("2").unwrap();
        state.set_topic_partitions(&stream, &numeric, &partitions(3));
        assert!(state.partition_context(&stream, &numeric, 0).is_some());
        assert_eq!(state.partition_context(&stream, &named, 0), None);
        assert_eq!(state.next_balanced_partition(&stream, &numeric, 3), 0);
        state.invalidate_topic_discovery();
        assert_eq!(state.partition_context(&stream, &numeric, 0), None);
        state.set_topic_partitions(&stream, &numeric, &partitions(3));
        assert_eq!(state.next_balanced_partition(&stream, &numeric, 3), 1);
    }

    #[test]
    fn given_preferred_partitions_when_balancing_should_cycle_them_on_the_shared_cursor() {
        let state = ConsumerGroupClientState::new();
        let stream = Identifier::numeric(1).unwrap();
        let topic = Identifier::numeric(2).unwrap();
        let picks: Vec<u32> = (0..4)
            .map(|_| state.next_balanced_partition_among(&stream, &topic, 6, &[1, 4]))
            .collect();
        assert_eq!(picks, [1, 4, 1, 4]);
        assert_eq!(
            state.next_balanced_partition_among(&stream, &topic, 6, &[]),
            4
        );
    }

    #[test]
    fn given_a_membership_or_assignment_change_when_counting_changes_should_move_the_count() {
        const KEY: &str = "s|t|g";
        let state = ConsumerGroupClientState::new();
        let identifier = Identifier::numeric(1).unwrap();
        let identifiers = (identifier.clone(), identifier.clone(), identifier.clone());
        let mut count = state.assignment_changes();
        let mut changed = |state: &ConsumerGroupClientState| {
            let next = state.assignment_changes();
            let changed = next != count;
            count = next;
            changed
        };

        state.set_assignment(KEY.to_owned(), 1, vec![0, 1]);
        assert!(changed(&state));
        assert_eq!(state.assignment_snapshot(KEY).1, [0, 1]);
        let version = AssignmentVersion {
            session: 0,
            generation: 1,
        };
        assert!(!state.is_current_assignment(KEY, version, 0));
        assert!(!changed(&state), "reads keep the count");
        state.register_group(
            KEY.to_owned(),
            identifier.clone(),
            identifier.clone(),
            identifier,
        );
        assert!(changed(&state));
        state.invalidate_assignment(KEY);
        assert!(changed(&state));
        state
            .apply_group_assignment(0, KEY.to_owned(), identifiers, Some((2, vec![1])))
            .unwrap();
        assert!(changed(&state));
        state.deregister_group(KEY);
        assert!(changed(&state));
        state.clear_session_scoped();
        assert!(changed(&state));
    }

    #[test]
    fn balanced_round_robins() {
        let state = ConsumerGroupClientState::new();
        let picks: Vec<u32> = (0..4)
            .map(|_| {
                state.next_balanced_partition(
                    &Identifier::named("s").unwrap(),
                    &Identifier::named("t").unwrap(),
                    3,
                )
            })
            .collect();
        assert_eq!(picks, vec![0, 1, 2, 0]);
    }

    #[test]
    fn refused_send_contexts_are_forgotten_with_the_topic_state() {
        let stream = Identifier::named("s").unwrap();
        let topic = Identifier::named("t").unwrap();
        let state = ConsumerGroupClientState::new();
        assert!(!state.send_contexts_refused(&stream, &topic));

        state.refuse_send_contexts(&stream, &topic);
        assert!(state.send_contexts_refused(&stream, &topic));
        state.invalidate_topic(&stream, &topic);
        assert!(!state.send_contexts_refused(&stream, &topic));

        state.refuse_send_contexts(&stream, &topic);
        state.invalidate_topic_discovery();
        assert!(!state.send_contexts_refused(&stream, &topic));

        state.refuse_send_contexts(&stream, &topic);
        state.set_topic_partitions(&stream, &topic, &partitions(1));
        assert!(!state.send_contexts_refused(&stream, &topic));
    }

    #[test]
    fn missing_assignment_yields_none() {
        let state = ConsumerGroupClientState::new();
        assert!(!state.has_assignment("s|t|g"));
        assert_eq!(state.assignment_snapshot("s|t|g").1, Vec::<u32>::new());
    }

    #[test]
    fn member_holding_no_partitions_stays_registered() {
        let state = ConsumerGroupClientState::new();
        let id = Identifier::named("g").unwrap();
        state.register_group("s|t|g".to_owned(), id.clone(), id.clone(), id);
        state.set_assignment("s|t|g".to_owned(), 1, Vec::new());
        // A poll distinguishes "member, nothing assigned" from "not a member"
        // by membership alone, so the two must not track each other.
        assert!(!state.has_assignment("s|t|g"));
        assert!(state.is_registered("s|t|g"));

        state.deregister_group("s|t|g");
        assert!(!state.is_registered("s|t|g"));
    }

    #[test]
    fn session_reset_drops_membership_and_keeps_topic_state() {
        let stream = Identifier::named("s").unwrap();
        let topic = Identifier::named("t").unwrap();
        let state = ConsumerGroupClientState::new();
        let id = Identifier::named("g").unwrap();
        state.register_group("s|t|g".to_owned(), id.clone(), id.clone(), id);
        state.set_assignment("s|t|g".to_owned(), 1, vec![0, 1]);
        assert_eq!(
            state.next_balanced_partition(
                &Identifier::named("s").unwrap(),
                &Identifier::named("t").unwrap(),
                3
            ),
            0
        );
        state.set_topic_partitions(&stream, &topic, &partitions(3));

        let before = state.assignment_snapshot("s|t|g");
        state.clear_session_scoped();
        state.set_assignment("s|t|g".to_owned(), before.0.generation, before.1.clone());
        let after = state.assignment_snapshot("s|t|g");
        assert_ne!(
            before.0, after.0,
            "same group generation in a new session must fence queued batches"
        );
        state.invalidate_assignment("s|t|g");

        assert_eq!(
            state.registered_groups(),
            Vec::<(Identifier, Identifier, Identifier)>::new()
        );
        assert!(!state.is_registered("s|t|g"));
        assert!(!state.has_assignment("s|t|g"));
        // Topic state outlives the session: the produce cursor carries on and
        // the send contexts are still cached.
        assert_eq!(
            state.next_balanced_partition(
                &Identifier::named("s").unwrap(),
                &Identifier::named("t").unwrap(),
                3
            ),
            1
        );
        assert!(state.partition_context(&stream, &topic, 0).is_some());
    }
}
