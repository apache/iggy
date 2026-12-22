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

// MARK: - Racks

/// A client with a rack reads from the in-sync replicas in it and prefers
/// the partitions whose primary is in it for balanced sends, as
/// `core/sdk/src/driver/racks.rs` in the Rust SDK.
extension IggyClient {
    /// The rack of the client, nil when it has none. The client never
    /// connects with an empty one.
    var clientRack: String? {
        configuration.clientRack
    }

    /// The node that reads a partition of the topic, given its primary, after
    /// the racks are looked up again when due. Nil without a rack, so every
    /// partition reads from its primary.
    func readNodeOfTopic(streamID: Identifier, topicID: Identifier) async -> (@Sendable (_ partitionID: UInt32, _ primary: UInt8) -> UInt8)? {
        guard let rack = clientRack else {
            return nil
        }
        await refreshRacks(streamID: streamID, topicID: topicID)
        let racks = core.racks
        let key = ConsumerGroupState.TopicKey(stream: streamID, topic: topicID)
        return { partitionID, primary in
            racks.readNode(rack: rack, key: key, partitionID: partitionID, primary: primary, now: .now)
        }
    }

    /// The replica in the rack of the client that reads every one of
    /// `partitions`, unless one of them reads from its primary or has no
    /// cached route. Nil without a rack.
    func readReplica(streamID: Identifier, topicID: Identifier, partitions: [UInt32]) async -> UInt8? {
        guard let rack = clientRack else {
            return nil
        }
        await refreshRacks(streamID: streamID, topicID: topicID)
        let router = core.pollRouter
        var routed: [(partitionID: UInt32, primary: UInt8)] = []
        routed.reserveCapacity(partitions.count)
        for partition in partitions {
            guard let primary = router.cachedPrimary(PollRouter.RouteKey(stream: streamID, topic: topicID, partitionID: partition)) else {
                return nil
            }
            routed.append((partitionID: partition, primary: primary))
        }
        let key = ConsumerGroupState.TopicKey(stream: streamID, topic: topicID)
        let readers = core.racks.readNodes(rack: rack, key: key, partitions: routed, now: .now)
        guard let reader = readers.first, readers.allSatisfy({ $0 == reader }), zip(readers, routed).contains(where: { $0 != $1.primary }) else {
            return nil
        }
        return reader
    }

    /// A fetch read once from `replica`, or nil when the caller reads from
    /// the primaries instead. A section that the replica refuses reads from
    /// its primary for a while, and its route stays, as the primary did not
    /// move. A failure of the whole read, a reply that does not decode
    /// included, has the replica read from the primaries for a while, unless
    /// the replica took no part in it. The caller holds the deferred lease
    /// that `deferred` marks.
    func fetchFromReplica(
        _ replica: UInt8, streamID: Identifier, topicID: Identifier, partitions: [UInt32], deferred: PollRouter.Deferred, lineage: UInt64
    ) async throws -> (body: [UInt8], sections: [FetchSection])? {
        let read = try await core.pollRouter.readOnReplica(
            replica, body: .deferred(deferred), lineage: lineage, coordinator: core, deadline: deferred.deadline)
        let body: [UInt8]
        switch read {
        case .reply(let reply):
            body = reply
        case .notOnReplica(let error):
            logger.debug("A read in the rack of the client goes to the primaries: \(error)", metadata: ["replica": "\(replica)"])
            return nil
        case .failed(let error):
            pauseReplica(replica, after: error)
            return nil
        }
        let sections: [FetchSection]
        do {
            sections = try Responses.fetchSections(body[...])
            let returned = Set(sections.map(\.partitionID))
            guard returned.count == sections.count, returned.isSubset(of: partitions) else {
                throw IggyError(.invalidCommand, context: "a fetch reply repeats or adds a partition")
            }
        } catch {
            pauseReplica(replica, after: error)
            return nil
        }
        let refused = sections.filter { $0.status != 0 }.map(\.partitionID)
        if !refused.isEmpty {
            core.racks.pausePartitions(ConsumerGroupState.TopicKey(stream: streamID, topic: topicID), refused, now: .now)
        }
        return (body, sections)
    }

    /// The partitions of a topic of `count` that a balanced send prefers:
    /// those whose primary, as the client last saw it, is in the rack of the
    /// client, and those whose primary it has not seen yet. Empty without a
    /// rack, or when no primary it saw is in the rack, so the sends spread
    /// over every partition.
    func balancedPartitions(_ key: ConsumerGroupState.TopicKey, count: UInt32) async -> [UInt32] {
        guard let rack = clientRack else {
            return []
        }
        await refreshNodeRacks()
        let router = core.pollRouter
        return core.racks.balancedPartitions(rack: rack, key: key, count: count, now: .now) { partition in
            router.cachedPrimary(PollRouter.RouteKey(stream: key.stream, topic: key.topic, partitionID: partition))
        }
    }

    /// With a rack set, learns the primary of `partitionID` from a route
    /// lookup, so the balanced sends that follow prefer the partitions in the
    /// rack. A send goes over the coordinator and never fills the router's
    /// routes, and a cached partition context skips the lookup of the send, so
    /// the primary is learned here instead, once per partition. Best effort: a
    /// failed lookup leaves the primary for a later send.
    func learnSendPrimary(
        _ key: ConsumerGroupState.TopicKey, partitionID: UInt32, route: PollRouter.RouteKey, lineage: UInt64, deadline: ContinuousClock.Instant
    ) async {
        guard clientRack != nil, core.pollRouter.cachedPrimary(route) == nil, !core.racks.knowsPrimary(key, partitionID: partitionID) else {
            return
        }
        do {
            let looked = try await core.pollRouter.sendContext(route, lineage: lineage, coordinator: core, deadline: deadline)
            core.racks.learnPrimary(key, partitionID: partitionID, primary: looked.primary)
        } catch {
            logger.debug("Failed to learn the primary of partition \(partitionID) in topic \(key.topic) of stream \(key.stream): \(error)")
        }
    }

    /// Looks the racks of the nodes and the in-sync replicas of the topic up
    /// again once their cache expired. A failed lookup leaves them empty
    /// until the next expiry, so the reads meanwhile go to the primaries.
    func refreshRacks(streamID: Identifier, topicID: Identifier) async {
        await refreshNodeRacks()
        let key = ConsumerGroupState.TopicKey(stream: streamID, topic: topicID)
        guard core.racks.claimTopic(key, now: .now) else {
            return
        }
        var inSync: [UInt32: [UInt8]] = [:]
        do {
            let partitions = try await readWholeList(.getPartitions, item: Responses.partition(from:)) {
                try Requests.listPage(streamID, topicID, query: $0)
            }
            for partition in partitions {
                inSync[partition.id] = partition.inSyncMembers
            }
        } catch {
            logger.debug("Failed to read the in-sync replicas of topic \(topicID) in stream \(streamID): \(error)")
        }
        core.racks.setTopic(key, inSync: inSync)
    }

    private func refreshNodeRacks() async {
        guard core.racks.claimNodes(now: .now) else {
            return
        }
        var nodes: [UInt8: String] = [:]
        do {
            nodes = try Responses.nodeRacks(try await send(.getNodeRacks)[...])
        } catch {
            logger.debug("Failed to read the racks of the nodes: \(error)")
        }
        core.racks.setNodes(nodes)
    }

    private func pauseReplica(_ replica: UInt8, after error: any Error) {
        logger.debug(
            "Replica \(replica) failed a read in the rack of the client, so the reads go to the primaries for a while: \(error)")
        core.racks.pauseNode(replica, now: .now)
    }
}
