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

import NIOConcurrencyHelpers

/// Client-side partitioning state, a port of `ConsumerGroupClientState` in
/// `core/common`.
///
/// The server routes explicit partitions only, so the client resolves the
/// rest before it encodes a request: a consumer-group poll takes the next of
/// the member's assigned partitions, round-robin, from the assignment synced
/// from the coordinator; a `balanced` send round-robins per topic, and a
/// messages key is hashed. The cursors outlive single calls, so this lives on
/// the client. The coordinator fences a stale selection after a rebalance,
/// which makes the client sync again and restart the cursor.
final class ConsumerGroupState: Sendable {
    /// How long a cached topic partition count stays fresh before balanced and
    /// keyed sends refresh it once via a shared metadata read.
    static let partitionCountTTL: Duration = .seconds(30)

    struct TopicKey: Hashable, Sendable {
        let stream: Identifier
        let topic: Identifier
    }

    struct GroupKey: Hashable, Sendable {
        let stream: Identifier
        let topic: Identifier
        let group: Identifier
    }

    struct RefreshKey: Hashable, Sendable {
        let topic: TopicKey
        let lineage: UInt64
        let generation: UInt64
    }

    private struct RefreshEntry {
        let flight = SingleFlight<UInt32>()
        var users = 0
    }

    private struct Assignment {
        var partitions: [UInt32] = []
        var generation: UInt64 = 0
        var cursor: UInt = 0
    }

    private struct TopicPartitions {
        var generation: UInt64 = 0
        var count: UInt32?
        var countUpdatedAt: ContinuousClock.Instant?
        var contexts: [UInt32: PartitionContext] = [:]
        var cursor: UInt = 0

        mutating func invalidate() {
            generation &+= 1
            count = nil
            countUpdatedAt = nil
            contexts.removeAll()
        }
    }

    private struct Storage {
        var assignments: [GroupKey: Assignment] = [:]
        var topics: [TopicKey: TopicPartitions] = [:]
        var discoveryGeneration: UInt64 = 0
        var refreshes: [RefreshKey: RefreshEntry] = [:]
        var backgroundRefreshes: Set<RefreshKey> = []
        /// The groups the last sync found this client a member of, so the
        /// heartbeat can sync them again.
        var joinedGroups: Set<GroupKey> = []
        /// Moves on with every session that ends, so a sync answered under a
        /// replaced session is told apart.
        var sessionScope: UInt64 = 0

        func refreshKey(_ key: TopicKey, lineage: UInt64) -> RefreshKey {
            RefreshKey(topic: key, lineage: lineage, generation: topics[key]?.generation ?? discoveryGeneration)
        }
    }

    private let storage = NIOLockedValueBox(Storage())

    // MARK: Group assignments

    /// Whether a non-empty assignment is cached for the group.
    func hasAssignment(_ key: GroupKey) -> Bool {
        storage.withLockedValue { $0.assignments[key].map { !$0.partitions.isEmpty } ?? false }
    }

    /// The session scope a sync reads before it is sent and hands to
    /// ``applySync(_:member:scope:)``.
    var sessionScope: UInt64 {
        storage.withLockedValue { $0.sessionScope }
    }

    /// Records what a sync read under `scope` found: the member's assignment,
    /// or nil for a client that is not a member. A new generation, a
    /// rebalance, restarts the round-robin. A reply of a session that ended
    /// since is dropped, so it cannot repopulate the session that replaced
    /// it. Reports whether the reply cached a new assignment: one where none
    /// was cached, or with another generation or other partitions.
    @discardableResult
    func applySync(_ key: GroupKey, member: (generation: UInt64, partitions: [UInt32])?, scope: UInt64) -> Bool {
        storage.withLockedValue { storage in
            guard storage.sessionScope == scope else {
                return false
            }
            guard let member else {
                storage.assignments.removeValue(forKey: key)
                storage.joinedGroups.remove(key)
                return false
            }
            storage.joinedGroups.insert(key)
            let cached = storage.assignments[key]
            var assignment = cached ?? Assignment()
            if assignment.generation != member.generation {
                assignment.cursor = 0
            }
            assignment.generation = member.generation
            assignment.partitions = member.partitions
            storage.assignments[key] = assignment
            return cached.map { $0.generation != member.generation || $0.partitions != member.partitions } ?? true
        }
    }

    /// Drops the group's assignment, so the next poll syncs it again.
    func invalidateAssignment(_ key: GroupKey) {
        _ = storage.withLockedValue { $0.assignments.removeValue(forKey: key) }
    }

    /// The next assigned partition to poll, or nil when nothing is assigned.
    func nextGroupPartition(_ key: GroupKey) -> UInt32? {
        storage.withLockedValue { storage in
            guard var assignment = storage.assignments[key], !assignment.partitions.isEmpty else {
                return nil
            }
            let partition = assignment.partitions[Int(assignment.cursor % UInt(assignment.partitions.count))]
            assignment.cursor &+= 1
            storage.assignments[key] = assignment
            return partition
        }
    }

    /// The assigned partitions, or nil when nothing is cached for the group.
    func assignedPartitions(_ key: GroupKey) -> [UInt32]? {
        storage.withLockedValue { $0.assignments[key]?.partitions }
    }

    // MARK: Membership

    /// Forgets a group after leaving it.
    func deregisterGroup(_ key: GroupKey) {
        _ = storage.withLockedValue { $0.joinedGroups.remove(key) }
    }

    /// Whether the last sync found the client a member. A member mid-rebalance
    /// or holding no partitions is still one, unlike ``hasAssignment(_:)``.
    func isRegistered(_ key: GroupKey) -> Bool {
        storage.withLockedValue { $0.joinedGroups.contains(key) }
    }

    var registeredGroups: [GroupKey] {
        storage.withLockedValue { Array($0.joinedGroups) }
    }

    // MARK: Topic partitions

    /// The next `balanced` partition of the topic, advancing its cursor. With
    /// `preferred` partitions the cursor goes over those instead of all of
    /// them, as `next_balanced_partition_among` in the Rust SDK.
    func nextBalancedPartition(_ key: TopicKey, partitionCount: UInt32, preferred: [UInt32] = []) -> UInt32 {
        guard partitionCount > 0 else {
            return 0
        }
        return storage.withLockedValue { storage in
            var topic = storage.topics[key] ?? TopicPartitions(generation: storage.discoveryGeneration)
            let partition =
                preferred.isEmpty ? UInt32(topic.cursor % UInt(partitionCount)) : preferred[Int(topic.cursor % UInt(preferred.count))]
            topic.cursor &+= 1
            storage.topics[key] = topic
            return partition
        }
    }

    func partitionCount(_ key: TopicKey, now: ContinuousClock.Instant = .now) -> UInt32? {
        storage.withLockedValue { storage in
            guard let topic = storage.topics[key], let count = topic.count, let updatedAt = topic.countUpdatedAt,
                now - updatedAt < Self.partitionCountTTL
            else {
                return nil
            }
            return count
        }
    }

    /// Returns the cached partition count along with whether its TTL has
    /// expired. Returns nil when missing or explicitly invalidated.
    func cachedPartitionCount(_ key: TopicKey, now: ContinuousClock.Instant = .now) -> (count: UInt32, isStale: Bool)? {
        storage.withLockedValue { storage in
            guard let topic = storage.topics[key], let count = topic.count, let updatedAt = topic.countUpdatedAt else {
                return nil
            }
            return (count, now - updatedAt >= Self.partitionCountTTL)
        }
    }

    func refreshKey(_ key: TopicKey, lineage: UInt64) -> RefreshKey {
        storage.withLockedValue { $0.refreshKey(key, lineage: lineage) }
    }

    /// Claims the one background refresh slot for `(key, lineage)` when a
    /// stale entry expires, so concurrent sends do not spawn duplicate tasks.
    func beginBackgroundRefresh(_ key: TopicKey, lineage: UInt64) -> RefreshKey? {
        storage.withLockedValue { storage in
            let refresh = storage.refreshKey(key, lineage: lineage)
            return storage.backgroundRefreshes.insert(refresh).inserted ? refresh : nil
        }
    }

    func endBackgroundRefresh(_ refreshKey: RefreshKey) {
        storage.withLockedValue { storage in
            _ = storage.backgroundRefreshes.remove(refreshKey)
        }
    }

    /// Coalesces concurrent topic metadata refreshes for the same topic and
    /// lineage so only one metadata read runs when a count is missing or expired.
    func withTopicRefresh(
        _ refreshKey: RefreshKey, _ refresh: @escaping SingleFlight<UInt32>.Work
    ) async throws -> UInt32 {
        let flight = storage.withLockedValue { storage -> SingleFlight<UInt32> in
            var entry = storage.refreshes[refreshKey] ?? RefreshEntry()
            entry.users += 1
            storage.refreshes[refreshKey] = entry
            return entry.flight
        }
        defer {
            storage.withLockedValue { storage in
                guard var entry = storage.refreshes[refreshKey] else { return }
                entry.users -= 1
                if entry.users == 0 {
                    storage.refreshes.removeValue(forKey: refreshKey)
                } else {
                    storage.refreshes[refreshKey] = entry
                }
            }
        }
        return try await flight.run(refresh)
    }

    /// Caches what a topic read reported: the partition count, and each
    /// partition's context for the sends that follow.
    func setTopicPartitions(_ key: TopicKey, partitions: [Partition], generation: UInt64? = nil, now: ContinuousClock.Instant = .now) {
        guard let count = UInt32(exactly: partitions.count) else {
            return
        }
        let contexts = Dictionary(partitions.lazy.map { ($0.id, $0.context) }, uniquingKeysWith: { _, last in last })
        storage.withLockedValue { storage in
            var topic = storage.topics[key] ?? TopicPartitions(generation: storage.discoveryGeneration)
            guard generation == nil || generation == topic.generation else { return }
            topic.count = count
            topic.countUpdatedAt = now
            topic.contexts = contexts
            storage.topics[key] = topic
        }
    }

    func partitionContext(_ key: TopicKey, partitionID: UInt32) -> PartitionContext? {
        storage.withLockedValue { $0.topics[key]?.contexts[partitionID] }
    }

    func setPartitionContext(_ key: TopicKey, partitionID: UInt32, _ context: PartitionContext) {
        storage.withLockedValue { storage in
            var topic = storage.topics[key] ?? TopicPartitions(generation: storage.discoveryGeneration)
            topic.contexts[partitionID] = context
            storage.topics[key] = topic
        }
    }

    /// Drops the topic's partition count and contexts after the server said
    /// they are stale. The cursor stays.
    func invalidateTopic(_ key: TopicKey) {
        storage.withLockedValue { storage in
            let contexts = storage.topics[key]?.contexts ?? [:]
            var matching: [TopicKey] = [key]
            if !contexts.isEmpty {
                for (candidate, cached) in storage.topics where candidate != key && (cached.count != nil || !cached.contexts.isEmpty) {
                    if let stream = key.stream.numericValue, let other = candidate.stream.numericValue, stream != other { continue }
                    if cached.contexts.contains(where: { id, context in
                        context.incarnation != 0 && contexts[id]?.incarnation == context.incarnation
                    }) {
                        matching.append(candidate)
                    }
                }
            }
            for matched in matching {
                storage.topics[matched, default: TopicPartitions(generation: storage.discoveryGeneration)].invalidate()
            }
        }
    }

    /// Drops every topic's partition count and contexts after a change that
    /// can renumber partitions. A name and a numeric id can cache the same
    /// topic under two keys, so no single key can be dropped instead.
    func invalidateTopicDiscovery() {
        storage.withLockedValue { storage in
            storage.discoveryGeneration &+= 1
            let keys = Array(storage.topics.keys)
            for key in keys {
                storage.topics[key]?.invalidate()
            }
        }
    }

    /// Drops what belonged to the consensus session. Membership is per
    /// session and the coordinator fences assignments by a generation it
    /// tracks per session, so nothing synced under a replaced session holds.
    /// The balanced cursors and the partition counts belong to a topic and
    /// stay, so a reconnect neither restarts the round-robin at partition 0
    /// nor costs a topic read per topic.
    func clearSessionScoped() {
        storage.withLockedValue { storage in
            storage.assignments.removeAll()
            storage.joinedGroups.removeAll()
            storage.sessionScope &+= 1
        }
    }
}
