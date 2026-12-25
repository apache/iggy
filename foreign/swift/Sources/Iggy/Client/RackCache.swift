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

/// What a client with a rack knows about the racks of a cluster, as
/// `RackCache` in `core/sdk/src/driver/racks.rs`: the rack of each node, the
/// in-sync replicas of each partition it reads, and the nodes and partitions
/// that read from their primary for a while. Topics are keyed as the caller
/// spelled them.
final class RackCache: Sendable {
    /// How long the racks of the nodes and the in-sync replicas of a topic
    /// stay cached, and how long a balanced send takes a primary it learned
    /// as known.
    static let racksTTL: Duration = .seconds(30)
    /// How long a failed lookup waits before the next one, shorter than
    /// ``racksTTL`` so a transient failure does not keep the reads on the
    /// primaries for the whole cache interval.
    static let racksRetry: Duration = .seconds(1)
    /// How long a fetch or a send waits for the lookups of the racks and of
    /// the primaries, as `RACKS_REFRESH_BUDGET` in the Rust SDK. After it the
    /// call goes on with the last known racks, so a silent metadata primary
    /// delays it by at most this and never fails it.
    static let refreshBudget: Duration = .milliseconds(500)
    /// The most topics the cache holds, as in the other SDKs. A client that
    /// reads more drops a cached topic to make room and looks it up again the
    /// next time it reads it.
    static let topicsMax = 4096
    /// How long a node that failed a read from a replica, or a partition
    /// whose replica refused one, reads from its primary instead.
    static let replicaReadPause: Duration = .seconds(30)
    /// How long the partitions that a balanced send prefers stay computed. A
    /// send learns the primary of its partition, so the set follows the
    /// routes soon.
    static let balancedPartitionsTTL: Duration = .seconds(1)

    typealias TopicKey = ConsumerGroupState.TopicKey

    private struct TopicRacks {
        var inSync: [UInt32: [UInt8]] = [:]
        /// When the in-sync replicas need a new lookup, nil before the first.
        var inSyncDue: ContinuousClock.Instant?
        /// The partitions that read from their primary until the instant.
        var paused: [UInt32: ContinuousClock.Instant] = [:]
        /// Sends go over the coordinator and never fill the routes of the
        /// router, so the primary that the route lookup of a send named is
        /// kept here.
        var sentPrimaries: [UInt32: SentPrimary] = [:]
        /// When the primary lookup of a balanced send to each partition is
        /// due again, while a caller holds it or after it failed.
        var primaryLookupsDue: [UInt32: ContinuousClock.Instant] = [:]
        var balanced: BalancedPartitions?
    }

    private struct SentPrimary {
        let primary: UInt8
        let learnedAt: ContinuousClock.Instant

        /// The primary, or nil once it is older than ``RackCache/racksTTL``.
        func primary(at now: ContinuousClock.Instant) -> UInt8? {
            now - learnedAt <= RackCache.racksTTL ? primary : nil
        }
    }

    private struct BalancedPartitions {
        let count: UInt32
        let due: ContinuousClock.Instant
        let partitions: [UInt32]
    }

    private struct State {
        var nodes: [UInt8: String] = [:]
        /// When the racks of the nodes need a new lookup, nil before the first.
        var nodesDue: ContinuousClock.Instant?
        var topics: [TopicKey: TopicRacks] = [:]
        var pausedNodes: [UInt8: ContinuousClock.Instant] = [:]

        /// Runs `update` on the racks of `key`. A topic the cache does not
        /// hold yet takes the place of another once ``RackCache/topicsMax``
        /// are cached.
        mutating func updateTopic<Result>(_ key: TopicKey, _ update: (inout TopicRacks) -> Result) -> Result {
            if topics[key] == nil, topics.count >= RackCache.topicsMax, let dropped = topics.keys.first {
                topics.removeValue(forKey: dropped)
            }
            return update(&topics[key, default: TopicRacks()])
        }
    }

    private let state = NIOLockedValueBox(State())

    /// Whether the racks of the nodes need a lookup, which the caller then
    /// owes. The claim lasts ``racksTTL``, so concurrent callers do not all
    /// ask.
    func claimNodes(now: ContinuousClock.Instant) -> Bool {
        state.withLockedValue { state in Self.claim(&state.nodesDue, now: now) }
    }

    func setNodes(_ nodes: [UInt8: String]) {
        state.withLockedValue { state in
            state.nodes = nodes
            for key in Array(state.topics.keys) {
                state.topics[key]?.balanced = nil
            }
        }
    }

    /// Keeps the cached racks of the nodes after a failed lookup, and has the
    /// next one due after ``racksRetry``.
    func retryNodes(now: ContinuousClock.Instant) {
        state.withLockedValue { state in state.nodesDue = now + Self.racksRetry }
    }

    /// Drops the claim of the lookup of the node racks, so the next caller
    /// takes it. For a lookup whose caller was cancelled, which tells nothing
    /// about the cluster.
    func releaseNodes() {
        state.withLockedValue { state in state.nodesDue = nil }
    }

    /// Whether a node is in `rack`.
    func hasRack(_ rack: String) -> Bool {
        state.withLockedValue { state in state.nodes.values.contains(rack) }
    }

    /// Whether the in-sync replicas of the topic need a lookup, which the
    /// caller then owes, as ``claimNodes(now:)``.
    func claimTopic(_ key: TopicKey, now: ContinuousClock.Instant) -> Bool {
        state.withLockedValue { state in state.updateTopic(key) { Self.claim(&$0.inSyncDue, now: now) } }
    }

    func setTopic(_ key: TopicKey, inSync: [UInt32: [UInt8]]) {
        state.withLockedValue { state in state.updateTopic(key) { $0.inSync = inSync } }
    }

    /// Keeps the cached in-sync replicas of the topic after a failed lookup,
    /// as ``retryNodes(now:)``.
    func retryTopic(_ key: TopicKey, now: ContinuousClock.Instant) {
        state.withLockedValue { state in state.updateTopic(key) { $0.inSyncDue = now + Self.racksRetry } }
    }

    /// Drops the claim of the lookup of the in-sync replicas of the topic, as
    /// ``releaseNodes()``.
    func releaseTopic(_ key: TopicKey) {
        state.withLockedValue { state in state.topics[key]?.inSyncDue = nil }
    }

    /// The node that a read of the partition goes to: its primary when the
    /// primary is in `rack`, else an in-sync replica in `rack` that is not
    /// paused, else its primary. The partitions of one primary spread over
    /// the replicas in the rack by partition id.
    func readNode(rack: String, key: TopicKey, partitionID: UInt32, primary: UInt8, now: ContinuousClock.Instant) -> UInt8 {
        state.withLockedValue { state in
            Self.readNode(in: state, rack: rack, key: key, partitionID: partitionID, primary: primary, now: now)
        }
    }

    /// ``readNode(rack:key:partitionID:primary:now:)`` of each partition, under
    /// one look at the cache.
    func readNodes(rack: String, key: TopicKey, partitions: [(partitionID: UInt32, primary: UInt8)], now: ContinuousClock.Instant) -> [UInt8] {
        state.withLockedValue { state in
            partitions.map { Self.readNode(in: state, rack: rack, key: key, partitionID: $0.partitionID, primary: $0.primary, now: now) }
        }
    }

    func pauseNode(_ node: UInt8, now: ContinuousClock.Instant) {
        state.withLockedValue { state in
            state.pausedNodes = state.pausedNodes.filter { now < $0.value }
            state.pausedNodes[node] = now + Self.replicaReadPause
        }
    }

    func pausePartitions(_ key: TopicKey, _ partitions: [UInt32], now: ContinuousClock.Instant) {
        state.withLockedValue { state in
            state.updateTopic(key) { topic in
                topic.paused = topic.paused.filter { now < $0.value }
                for partition in partitions {
                    topic.paused[partition] = now + Self.replicaReadPause
                }
            }
        }
    }

    /// Records the primary that the route lookup of a send named, which ends
    /// any claim of its lookup.
    func learnPrimary(_ key: TopicKey, partitionID: UInt32, primary: UInt8, now: ContinuousClock.Instant) {
        state.withLockedValue { state in
            state.updateTopic(key) { topic in
                topic.sentPrimaries[partitionID] = SentPrimary(primary: primary, learnedAt: now)
                topic.primaryLookupsDue[partitionID] = nil
            }
        }
    }

    /// Whether the primary of the partition needs a lookup of a balanced
    /// send, which the caller then owes: no send learned it within
    /// ``racksTTL`` and no other caller looks it up, so concurrent sends ask
    /// once. The claim lasts ``racksTTL``, as ``claimNodes(now:)``.
    func claimPrimary(_ key: TopicKey, partitionID: UInt32, now: ContinuousClock.Instant) -> Bool {
        state.withLockedValue { state in
            if let topic = state.topics[key],
                topic.sentPrimaries[partitionID]?.primary(at: now) != nil || topic.primaryLookupsDue[partitionID].map({ now < $0 }) == true
            {
                return false
            }
            state.updateTopic(key) { $0.primaryLookupsDue[partitionID] = now + Self.racksTTL }
            return true
        }
    }

    /// Has the primary lookup of the partition due again after
    /// ``racksRetry`` once it failed, as ``retryNodes(now:)``.
    func retryPrimary(_ key: TopicKey, partitionID: UInt32, now: ContinuousClock.Instant) {
        state.withLockedValue { state in state.updateTopic(key) { $0.primaryLookupsDue[partitionID] = now + Self.racksRetry } }
    }

    /// Drops the claim of the primary lookup of the partition, as
    /// ``releaseNodes()``.
    func releasePrimary(_ key: TopicKey, partitionID: UInt32) {
        state.withLockedValue { state in state.topics[key]?.primaryLookupsDue[partitionID] = nil }
    }

    /// Whether a send learned the primary of the partition within
    /// ``racksTTL``, so a later send need not look it up again for the
    /// balanced sends that follow.
    func knowsPrimary(_ key: TopicKey, partitionID: UInt32, now: ContinuousClock.Instant) -> Bool {
        state.withLockedValue { state in state.topics[key]?.sentPrimaries[partitionID]?.primary(at: now) != nil }
    }

    /// The partitions of a topic of `count` that a balanced send prefers, as
    /// ``balancedPartitions(count:inRack:)`` picks them from the primaries
    /// that `primaryOf` names, or a send learned within ``racksTTL``.
    /// Recomputed at most every ``balancedPartitionsTTL`` once every primary
    /// is known.
    func balancedPartitions(
        rack: String, key: TopicKey, count: UInt32, now: ContinuousClock.Instant, primaryOf: (UInt32) -> UInt8?
    ) -> [UInt32] {
        let cached = state.withLockedValue { state -> [UInt32]? in
            guard let balanced = state.topics[key]?.balanced, balanced.count == count, now < balanced.due else {
                return nil
            }
            return balanced.partitions
        }
        if let cached {
            return cached
        }
        // Read outside the lock of the cache, as `primaryOf` takes the lock
        // of the router.
        let routed = (0..<count).map(primaryOf)
        return state.withLockedValue { state in
            let nodes = state.nodes
            let learned = state.topics[key]?.sentPrimaries ?? [:]
            let (partitions, everyPrimaryKnown) = Self.balancedPartitions(count: count) { partition in
                (routed[Int(partition)] ?? learned[partition]?.primary(at: now)).map { nodes[$0] == rack }
            }
            // While the sends still learn primaries, each one changes the choice.
            if everyPrimaryKnown {
                state.updateTopic(key) {
                    $0.balanced = BalancedPartitions(count: count, due: now + Self.balancedPartitionsTTL, partitions: partitions)
                }
            }
            return partitions
        }
    }

    /// The partitions below `count` that a balanced send prefers, and whether
    /// every primary was known. It prefers those whose primary `inRack`
    /// places in the rack of the client, and those whose primary is not known
    /// yet, so that a send learns it. None when no known primary is in the
    /// rack, so the sends spread over every partition.
    static func balancedPartitions(count: UInt32, inRack: (UInt32) -> Bool?) -> (partitions: [UInt32], everyPrimaryKnown: Bool) {
        var local = false
        var known = true
        let preferred = (0..<count).filter { partition in
            switch inRack(partition) {
            case true?:
                local = true
                return true
            case false?:
                return false
            case nil:
                known = false
                return true
            }
        }
        return (local ? preferred : [], known)
    }

    private static func readNode(
        in state: State, rack: String, key: TopicKey, partitionID: UInt32, primary: UInt8, now: ContinuousClock.Instant
    ) -> UInt8 {
        guard let topic = state.topics[key] else {
            return primary
        }
        if state.nodes[primary] == rack || topic.paused[partitionID].map({ now < $0 }) == true {
            return primary
        }
        let local = (topic.inSync[partitionID] ?? []).filter { node in
            node != primary && state.nodes[node] == rack && !(state.pausedNodes[node].map { now < $0 } ?? false)
        }
        guard !local.isEmpty else {
            return primary
        }
        return local[Int(partitionID % UInt32(local.count))]
    }

    /// Takes the due lookup of `due`, which is then due again after
    /// ``racksTTL``.
    private static func claim(_ due: inout ContinuousClock.Instant?, now: ContinuousClock.Instant) -> Bool {
        if let next = due, now < next {
            return false
        }
        due = now + racksTTL
        return true
    }
}
