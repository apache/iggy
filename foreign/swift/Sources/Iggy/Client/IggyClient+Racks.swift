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

import NIOCore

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

    /// When the lookups of the racks and of the primaries of a call that ends
    /// by `deadline` give up: ``RackCache/refreshBudget`` from now, or
    /// `deadline` when that comes first.
    static func rackLookupBudget(within deadline: ContinuousClock.Instant) -> ContinuousClock.Instant {
        min(deadline, .now + RackCache.refreshBudget)
    }

    /// The node that reads a partition of the topic, given its primary, after
    /// the racks are looked up again when due, within the budget of a call
    /// that ends by `deadline`. Nil without a rack, so every partition reads
    /// from its primary.
    func readNodeOfTopic(
        streamID: Identifier, topicID: Identifier, deadline: ContinuousClock.Instant
    ) async -> (@Sendable (_ partitionID: UInt32, _ primary: UInt8) -> UInt8)? {
        guard let rack = clientRack else {
            return nil
        }
        await refreshRacks(streamID: streamID, topicID: topicID, by: Self.rackLookupBudget(within: deadline), deadline: deadline)
        let racks = core.racks
        let key = ConsumerGroupState.TopicKey(stream: streamID, topic: topicID)
        return { partitionID, primary in
            racks.readNode(rack: rack, key: key, partitionID: partitionID, primary: primary, now: .now)
        }
    }

    /// Where the reads of the topic go, as
    /// ``RackCache/destinationsGeneration(_:)`` tells it. A client without a
    /// rack reads every partition from its primary, so the value never
    /// moves.
    func destinationsGeneration(streamID: Identifier, topicID: Identifier) -> UInt64 {
        guard clientRack != nil else {
            return 0
        }
        return core.racks.destinationsGeneration(ConsumerGroupState.TopicKey(stream: streamID, topic: topicID))
    }

    /// The replica in the rack of the client that reads every one of
    /// `partitions`, unless one of them reads from its primary or has no
    /// cached route. Nil without a rack. It goes by the racks as they are:
    /// the caller looks them up first.
    func readReplica(streamID: Identifier, topicID: Identifier, partitions: [UInt32]) -> UInt8? {
        guard let rack = clientRack else {
            return nil
        }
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
        return core.racks.sharedReadNode(rack: rack, key: key, partitions: routed, now: .now)
    }

    /// A fetch read once from `replica`, or nil when the caller reads from
    /// the primaries instead. A section that the replica refuses reads from
    /// its primary for a while, and its route stays, as the primary did not
    /// move. A refusal of the topic or of the user, which the primary answers
    /// the same way, has the partitions of the fetch read from their
    /// primaries for a while. Any other failure of the whole read, a reply
    /// that does not decode included, has the replica read from the
    /// primaries for a while, unless the replica took no part in it. The
    /// caller holds the deferred lease that `deferred` marks.
    func fetchFromReplica(
        _ replica: UInt8, streamID: Identifier, topicID: Identifier, partitions: [UInt32], deferred: PollRouter.Deferred, lineage: UInt64
    ) async throws -> (body: ByteBuffer, sections: [FetchSection])? {
        let read = try await core.pollRouter.readOnReplica(
            replica, body: .deferred(deferred), lineage: lineage, coordinator: core, deadline: deferred.deadline)
        let key = ConsumerGroupState.TopicKey(stream: streamID, topic: topicID)
        let body: ByteBuffer
        switch read {
        case .reply(let reply):
            body = reply
        case .notOnReplica(let error):
            logger.debug("A read in the rack of the client goes to the primaries: \(error)", metadata: ["replica": "\(replica)"])
            return nil
        case .failed(let error) where Self.refusesTopic(error.code):
            logger.debug(
                "Replica \(replica) refused a read of topic \(topicID) in stream \(streamID) in the rack of the client, so its partitions read from their primaries for a while: \(error)"
            )
            core.racks.pausePartitions(key, partitions, now: .now)
            return nil
        case .failed(let error):
            pauseReplica(replica, after: error)
            return nil
        }
        let sections: [FetchSection]
        do {
            sections = try Responses.fetchSections(body)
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
            core.racks.pausePartitions(key, refused, now: .now)
        }
        return (body, sections)
    }

    /// The partitions of a topic of `count` that a balanced send prefers:
    /// those whose primary, as the client saw it in this session within
    /// ``RackCache/racksTTL``, is in the rack of the client, and those whose
    /// primary it has not seen in that time. A route that a request could no
    /// longer go by, such as one that a refusal as not primary marked moved,
    /// counts as not seen until a send learns its primary again. Empty
    /// without a rack, or when no primary it saw is in the rack, so the sends
    /// spread over every partition. The racks are looked up again when due,
    /// until `budget`.
    func balancedPartitions(_ key: ConsumerGroupState.TopicKey, count: UInt32, by budget: ContinuousClock.Instant) async -> [UInt32] {
        guard let rack = clientRack else {
            return []
        }
        await refreshNodeRacks(by: budget, deadline: nil)
        let router = core.pollRouter
        let watermark = await core.metadataWatermark
        let fence = router.sessionFence
        let now = ContinuousClock.now
        return core.racks.balancedPartitions(rack: rack, key: key, count: count, fence: fence, now: now) { partition in
            router.cachedPrimary(
                PollRouter.RouteKey(stream: key.stream, topic: key.topic, partitionID: partition), usableAt: watermark,
                lookedUpWithin: RackCache.racksTTL, now: now)
        }
    }

    /// With a rack set, learns the primary of `partitionID` for a balanced
    /// send from a route lookup, so the balanced sends that follow prefer the
    /// partitions in the rack. A cached partition context skips the lookup
    /// of the send, so the primary is learned here instead, unless the router
    /// holds a route looked up within ``RackCache/racksTTL``, by one caller
    /// at a time, once per partition and ``RackCache/racksTTL``, and again
    /// once the route of the partition in the router became unusable.
    /// Best effort: a lookup that fails, or that does not end by `budget`,
    /// leaves the primary for a send after ``RackCache/racksRetry``. No
    /// request of it outlives `deadline`, the deadline of the send.
    func learnSendPrimary(
        _ key: ConsumerGroupState.TopicKey, partitionID: UInt32, route: PollRouter.RouteKey, lineage: UInt64, by budget: ContinuousClock.Instant,
        deadline: ContinuousClock.Instant
    ) async {
        guard clientRack != nil else {
            return
        }
        let core = self.core
        let router = core.pollRouter
        let watermark = await core.metadataWatermark
        // Read before the lookup: a session that replaces this one during it
        // fails the lookup or leaves a primary that the new session ignores.
        let fence = router.sessionFence
        let now = ContinuousClock.now
        let invalidated: ContinuousClock.Instant?
        switch router.cachedPrimary(route, usableAt: watermark, lookedUpWithin: RackCache.racksTTL, now: now) {
        case .current:
            return
        case .invalidated(let since):
            invalidated = since
        case .absent:
            invalidated = nil
        }
        guard now < budget, core.racks.claimPrimary(key, partitionID: partitionID, fence: fence, learnedAfter: invalidated, now: now) else {
            return
        }
        let learned = await lookUp(by: budget) {
            try await router.sendContext(route, expectedPartitionsCount: nil, lineage: lineage, coordinator: core, deadline: deadline).primary
        }
        switch learned {
        case .found(let primary):
            core.racks.learnPrimary(key, partitionID: partitionID, primary: primary, fence: fence, now: .now)
        case .failed(let error):
            logger.debug("Failed to learn the primary of partition \(partitionID) in topic \(key.topic) of stream \(key.stream): \(error)")
            core.racks.retryPrimary(key, partitionID: partitionID, now: .now)
        case .cancelled:
            core.racks.releasePrimary(key, partitionID: partitionID)
        }
    }

    /// Looks the racks of the nodes and the in-sync replicas of the topic up
    /// again once their cache expired, until `budget`. No request of the
    /// lookups outlives `deadline`, the deadline of the call. A failed
    /// lookup, also one that did not end by `budget`, keeps the last map and
    /// is due again after ``RackCache/racksRetry``, so the calls meanwhile go
    /// on with that map. A refused permission keeps it for the whole
    /// ``RackCache/racksTTL``, and a lookup whose caller was cancelled keeps
    /// it and is due for the next caller. A rack that no node is in reads
    /// every partition from its primary, so its topic is not listed.
    func refreshRacks(streamID: Identifier, topicID: Identifier, by budget: ContinuousClock.Instant, deadline: ContinuousClock.Instant) async {
        guard let rack = clientRack else {
            return
        }
        await refreshNodeRacks(by: budget, deadline: deadline)
        let key = ConsumerGroupState.TopicKey(stream: streamID, topic: topicID)
        guard !Task.isCancelled, ContinuousClock.now < budget, core.racks.hasRack(rack), core.racks.claimTopic(key, now: .now) else {
            return
        }
        let listed = await lookUp(by: budget) { [self] in
            let partitions = try await readWholeList(.getPartitions, deadline: deadline, item: Responses.partition(from:)) {
                try Requests.listPage(streamID, topicID, query: $0)
            }
            var inSync: [UInt32: [UInt8]] = [:]
            inSync.reserveCapacity(partitions.count)
            for partition in partitions {
                inSync[partition.id] = partition.inSyncMembers
            }
            return inSync
        }
        switch listed {
        case .found(let inSync):
            core.racks.setTopic(key, inSync: inSync)
        case .failed(let error as IggyError) where error.code == .unauthorized:
            // A missing permission is not transient, so the next lookup waits
            // for the whole interval.
            logger.warning(
                "A client with a rack cannot list the in-sync replicas of topic \(topicID) in stream \(streamID): \(error). `clientRack` needs the `read_topic` permission, so the reads go to the primaries."
            )
        case .failed(let error):
            logger.debug("Failed to read the in-sync replicas of topic \(topicID) in stream \(streamID), so the last ones stay: \(error)")
            core.racks.retryTopic(key, now: .now)
        case .cancelled:
            core.racks.releaseTopic(key)
        }
    }

    /// Looks the racks of the nodes up again once their cache expired, as
    /// ``refreshRacks(streamID:topicID:by:deadline:)`` does. Nil `deadline`
    /// gives each request the request timeout of the client.
    private func refreshNodeRacks(by budget: ContinuousClock.Instant, deadline: ContinuousClock.Instant?) async {
        guard ContinuousClock.now < budget, core.racks.claimNodes(now: .now) else {
            return
        }
        switch await lookUp(by: budget, { [self] in try Responses.nodeRacks(try await send(.getNodeRacks, deadline: deadline)[...]) }) {
        case .found(let nodes):
            core.racks.setNodes(nodes)
        case .failed(let error):
            logger.debug("Failed to read the racks of the nodes, so the last ones stay: \(error)")
            core.racks.retryNodes(now: .now)
        case .cancelled:
            core.racks.releaseNodes()
        }
    }

    private func pauseReplica(_ replica: UInt8, after error: any Error) {
        logger.debug(
            "Replica \(replica) failed a read in the rack of the client, so the reads go to the primaries for a while: \(error)")
        core.racks.pauseNode(replica, now: .now)
    }

    /// Whether `code` refuses a read for its topic or its user rather than
    /// for the health of the replica, as `refuses_topic` in the Rust SDK.
    private static func refusesTopic(_ code: IggyErrorCode) -> Bool {
        switch code {
        case .unauthorized, .streamIdNotFound, .streamNameNotFound, .topicIdNotFound, .topicNameNotFound:
            true
        default:
            false
        }
    }

    /// What a lookup of the racks or of a primary came to.
    private enum RackLookup<Value: Sendable> {
        case found(Value)
        /// The lookup failed or did not end by its budget.
        case failed(any Error)
        /// The caller was cancelled, which tells nothing about the cluster.
        case cancelled
    }

    /// Runs `body` until `budget`, when it is cancelled and counts as
    /// failed. The cancellation abandons its request without closing the
    /// connection, which a request that ran out its own time would do.
    private func lookUp<Value: Sendable>(by budget: ContinuousClock.Instant, _ body: @escaping @Sendable () async throws -> Value) async -> RackLookup<Value> {
        do {
            guard let value = try await withDeadline(budget, body) else {
                return .failed(IggyError(.transientNotAccepted, context: "the lookup did not end within \(RackCache.refreshBudget)"))
            }
            return .found(value)
        } catch {
            return Task.isCancelled ? .cancelled : .failed(error)
        }
    }
}
