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
    /// stay cached. A failed lookup also waits this long before the next one.
    static let racksTTL: Duration = .seconds(30)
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
        var sentPrimaries: [UInt32: UInt8] = [:]
        var balanced: BalancedPartitions?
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

    /// Whether the in-sync replicas of the topic need a lookup, which the
    /// caller then owes, as ``claimNodes(now:)``.
    func claimTopic(_ key: TopicKey, now: ContinuousClock.Instant) -> Bool {
        state.withLockedValue { state in Self.claim(&state.topics[key, default: TopicRacks()].inSyncDue, now: now) }
    }

    func setTopic(_ key: TopicKey, inSync: [UInt32: [UInt8]]) {
        state.withLockedValue { state in state.topics[key, default: TopicRacks()].inSync = inSync }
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
            var topic = state.topics[key] ?? TopicRacks()
            topic.paused = topic.paused.filter { now < $0.value }
            for partition in partitions {
                topic.paused[partition] = now + Self.replicaReadPause
            }
            state.topics[key] = topic
        }
    }

    /// Records the primary that the route lookup of a send named.
    func learnPrimary(_ key: TopicKey, partitionID: UInt32, primary: UInt8) {
        state.withLockedValue { state in state.topics[key, default: TopicRacks()].sentPrimaries[partitionID] = primary }
    }

    /// Whether a send learned the primary of the partition already, so a later
    /// send need not look it up again for the balanced sends that follow.
    func knowsPrimary(_ key: TopicKey, partitionID: UInt32) -> Bool {
        state.withLockedValue { state in state.topics[key]?.sentPrimaries[partitionID] != nil }
    }

    /// The partitions of a topic of `count` that a balanced send prefers, as
    /// ``balancedPartitions(count:inRack:)`` picks them from the primaries
    /// that `primaryOf` names, or a send learned. Recomputed at most every
    /// ``balancedPartitionsTTL`` once every primary is known.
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
                (routed[Int(partition)] ?? learned[partition]).map { nodes[$0] == rack }
            }
            // While the sends still learn primaries, each one changes the choice.
            if everyPrimaryKnown {
                state.topics[key, default: TopicRacks()].balanced = BalancedPartitions(
                    count: count, due: now + Self.balancedPartitionsTTL, partitions: partitions)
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
