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

import Logging
import Testing

@testable import Iggy

private let rack = "zone-a"
private let primary: UInt8 = 0
private let topic = ConsumerGroupState.TopicKey(stream: 1, topic: 2)
/// The session fence under which the tests of the cache learn primaries.
private let fence: UInt128Value = 1

/// Keeps the level and the message of each record, for a test that checks
/// what the client logged.
private struct RecordingLogHandler: LogHandler {
    let records: Locked<[(level: Logger.Level, message: String)]>
    var metadata: Logger.Metadata = [:]
    var logLevel: Logger.Level = .trace

    subscript(metadataKey key: String) -> Logger.Metadata.Value? {
        get { metadata[key] }
        set { metadata[key] = newValue }
    }

    func log(level: Logger.Level, message: Logger.Message, metadata: Logger.Metadata?, source: String, file: String, function: String, line: UInt) {
        records.withLock { $0.append((level, message.description)) }
    }
}

/// A client of `address` in `clientRack` that signs in on connect.
private func rackClient(_ address: String, rack clientRack: String? = rack, logger: Logger = testLogger) async throws -> IggyClient {
    var configuration = ClientConfiguration(address: address, autoLogin: .usernamePassword(username: "iggy", password: "iggy"))
    configuration.requestTimeout = .seconds(10)
    configuration.connectTimeout = .seconds(2)
    configuration.heartbeatInterval = .seconds(60)
    configuration.clientRack = clientRack
    let client = IggyClient(configuration: configuration, connector: NIOConnector(), logger: logger)
    try await client.connect()
    return client
}

/// Node 0 in `zone-b`, nodes 1 and 2 in `zone-a`, node 3 in `zone-c`, and
/// each partition below four in sync on all of them.
private func makeCache() -> RackCache {
    let racks = RackCache()
    racks.setNodes([0: "zone-b", 1: rack, 2: rack, 3: "zone-c"])
    racks.setTopic(topic, inSync: Dictionary(uniqueKeysWithValues: (UInt32(0)..<4).map { ($0, [0, 1, 2, 3] as [UInt8]) }))
    return racks
}

/// The cached routes of a balanced send that name the primaries of
/// `primaries` and no other.
private func routes(_ primaries: [UInt32: UInt8]) -> (UInt32) -> PollRouter.CachedPrimary {
    { partition in primaries[partition].map(PollRouter.CachedPrimary.current) ?? .absent }
}

private func racksBody(_ racks: [(node: UInt8, rack: String)]) -> [UInt8] {
    var writer = ByteWriter()
    writer.write(UInt8(racks.count))
    for entry in racks {
        writer.write(entry.node)
        writer.write(UInt8(entry.rack.utf8.count))
        writer.write(Array(entry.rack.utf8))
    }
    return writer.bytes
}

/// One item of a `GetPartitions` page, whose members are all in sync.
private func partitionItem(_ id: UInt32, inSync: [UInt8]) -> [UInt8] {
    var writer = ByteWriter()
    writer.write(id)
    writer.write(UInt64(0))
    writer.write(UInt32(1))
    writer.write(UInt64(0))
    writer.write(UInt64(0))
    writer.write(UInt64(0))
    FakeVSRServer.routeContext.encode(into: &writer)
    for _ in 0..<2 {
        writer.write(UInt8(inSync.count))
        writer.write(inSync)
    }
    return writer.bytes
}

/// A section for each target of the fetch that `request` carries.
private func fetchedTargets(
    _ request: FakeVSRServer.Request, _ section: (UInt32) -> FakeVSRServer.FetchedSection
) -> [FakeVSRServer.FetchedSection] {
    ((try? request.fetch)?.targets ?? []).map { section($0.partitionID) }
}

/// A section for each target of the fetch that `request` carries, with one
/// message at the offset the target starts at.
private func echoedTargets(_ request: FakeVSRServer.Request) -> FakeVSRServer.Reply {
    let targets = (try? request.fetch)?.targets ?? []
    return .ok(FakeVSRServer.fetchedBody(targets.map { FakeVSRServer.FetchedSection(partitionID: $0.partitionID, offsets: [$0.value]) }))
}

private func requests(_ server: FakeVSRServer, _ code: CommandCode) async -> [FakeVSRServer.Request] {
    await server.requests.filter { $0.code == code.rawValue }
}

/// The partition a send names: `[metadata_len:4][stream:6][topic:6][kind:1][length:1][partition:4]`
/// with numeric ids.
private func sentPartition(_ request: FakeVSRServer.Request) -> UInt32 {
    UInt32(littleEndianBytes: request.payload[18..<22])
}

/// The partition a route lookup names: `[stream:6][topic:6][partition:4]` with
/// numeric ids.
private func routedPartition(_ request: FakeVSRServer.Request) -> UInt32 {
    UInt32(littleEndianBytes: request.payload[12..<16])
}

/// Whether partition 1 still reads from replica 1, which a pause of the
/// replica moves to the primary.
private func readsOnReplica(_ client: IggyClient) -> Bool {
    client.core.racks.readNode(rack: rack, key: topic, partitionID: 1, primary: primary, now: .now) == 1
}

/// The coordinator, replica 0 in `zone-b` and the primary of every
/// partition unless `primaryOf` names another, and replica 1 in `zone-a`, in
/// sync on the partitions of `inSync`. The replica answers a
/// `FetchMessagesFromReplica` with `replicaFetch`, and refuses its first
/// `refusedBinds` binds as unauthenticated. The coordinator answers a
/// `FetchMessages` with `primaryFetch`. A command that `lookups` names gets
/// its reply there instead.
private struct RackCluster {
    let coordinator: FakeVSRServer
    let replica: FakeVSRServer

    static func started(
        inSync: [UInt32: [UInt8]] = [0: [0, 1], 1: [0, 1], 2: [0, 1]],
        refusedBinds: Int = 0,
        lookups: [CommandCode: FakeVSRServer.Reply] = [:],
        replicaFetch: @escaping FakeVSRServer.Responder = { request in
            .ok(FakeVSRServer.fetchedBody(fetchedTargets(request) { FakeVSRServer.FetchedSection(partitionID: $0, offsets: [5]) }))
        },
        primaryFetch: @escaping FakeVSRServer.Responder = { request in
            .ok(FakeVSRServer.fetchedBody([.init(partitionID: (try? request.fetch)?.targets.first?.partitionID ?? 0, offsets: [9])]))
        },
        primaryOf: @escaping @Sendable (UInt32) -> UInt8 = { _ in primary }
    ) async throws -> RackCluster {
        let cluster = RackCluster(coordinator: try await FakeVSRServer.started(), replica: try await FakeVSRServer.started())
        let roster = FakeVSRServer.rosterBody([cluster.coordinator.address, cluster.replica.address])
        let racks = racksBody([(0, "zone-b"), (1, rack)])
        let partitions = FakeVSRServer.pageBody(items: inSync.keys.sorted().map { partitionItem($0, inSync: inSync[$0] ?? []) })
        let binds = Locked(0)
        for server in [cluster.coordinator, cluster.replica] {
            let address = server.address
            let isReplica = server === cluster.replica
            await server.respond { request in
                let code = request.code.flatMap(CommandCode.init(rawValue:))
                if let code, let reply = lookups[code] {
                    return reply
                }
                switch code {
                case .getClusterMetadata:
                    return .ok(roster)
                case .getPartitionRoute:
                    return .ok(FakeVSRServer.partitionRouteBody(FakeVSRServer.routeContext, primaryReplica: primaryOf(routedPartition(request))))
                case .getNodeRacks:
                    return .ok(racks)
                case .getPartitions:
                    return .ok(partitions)
                case .fetchMessages where !isReplica:
                    return await primaryFetch(request)
                case .fetchMessagesFromReplica where isReplica:
                    return await replicaFetch(request)
                case .bindSession where isReplica:
                    let bind = binds.withLock { binds in
                        binds += 1
                        return binds
                    }
                    return bind <= refusedBinds ? .status(IggyErrorCode.unauthenticated.rawValue) : FakeVSRServer.defaultReply(request, address: address)
                default:
                    return FakeVSRServer.defaultReply(request, address: address)
                }
            }
        }
        return cluster
    }

    func client(rack clientRack: String? = rack, logger: Logger = testLogger) async throws -> IggyClient {
        try await rackClient(coordinator.address, rack: clientRack, logger: logger)
    }

    func stop() async {
        await coordinator.stop()
        await replica.stop()
    }
}

@Suite("Rack-aware clients", .serialized)
struct RackAwareTests {
    private static let options = DeferredPollOptions(maxWait: .zero, requestTimeout: .seconds(5))

    // MARK: Read node

    @Test func inSyncReplicasInTheRackShareThePartitions() {
        let racks = makeCache()
        let nodes = (0..<4).map { racks.readNode(rack: rack, key: topic, partitionID: UInt32($0), primary: primary, now: .now) }
        #expect(nodes == [1, 2, 1, 2])
    }

    @Test func aPrimaryInTheRackReadsFromThePrimary() {
        let racks = makeCache()
        #expect(racks.readNode(rack: rack, key: topic, partitionID: 1, primary: 2, now: .now) == 2)
        #expect(racks.readNode(rack: "zone-c", key: topic, partitionID: 1, primary: primary, now: .now) == 3)
        #expect(racks.readNode(rack: "zone-d", key: topic, partitionID: 1, primary: primary, now: .now) == primary)
    }

    @Test func aReplicaOutOfSyncIsSkipped() {
        let racks = makeCache()
        racks.setTopic(topic, inSync: [0: [0, 2, 3]])
        #expect(racks.readNode(rack: rack, key: topic, partitionID: 0, primary: primary, now: .now) == 2)
        #expect(racks.readNode(rack: rack, key: topic, partitionID: 1, primary: primary, now: .now) == primary)
    }

    @Test func aPausedNodeOrPartitionReadsElsewhereUntilThePauseEnds() {
        let racks = makeCache()
        let now = ContinuousClock.now
        racks.pauseNode(1, now: now)
        #expect(racks.readNode(rack: rack, key: topic, partitionID: 0, primary: primary, now: now) == 2)
        racks.pausePartitions(topic, [1], now: now)
        #expect(racks.readNode(rack: rack, key: topic, partitionID: 1, primary: primary, now: now) == primary)
        let later = now + RackCache.replicaReadPause
        #expect(racks.readNode(rack: rack, key: topic, partitionID: 0, primary: primary, now: later) == 1)
        #expect(racks.readNode(rack: rack, key: topic, partitionID: 1, primary: primary, now: later) == 2)
    }

    @Test func aTopicWithoutReplicasReadsFromThePrimary() {
        let racks = makeCache()
        let other = ConsumerGroupState.TopicKey(stream: 1, topic: 9)
        #expect(racks.readNode(rack: rack, key: other, partitionID: 0, primary: primary, now: .now) == primary)
    }

    @Test func eachLookupGoesToOneCallerPerPeriod() {
        let cache = RackCache()
        let now = ContinuousClock.now
        #expect(cache.claimNodes(now: now))
        #expect(!cache.claimNodes(now: now))
        #expect(cache.claimNodes(now: now + RackCache.racksTTL))
        #expect(cache.claimTopic(topic, now: now))
        #expect(!cache.claimTopic(topic, now: now))
    }

    /// The destinations of a topic move with the racks of the nodes, with
    /// its in-sync replicas, and with a fetch whose partitions no longer read
    /// on one node, and only then, so a reader groups its partitions again
    /// only when a read can go elsewhere.
    @Test func theDestinationsOfATopicMoveOnlyWhenAReadCanGoElsewhere() {
        let racks = makeCache()
        let other = ConsumerGroupState.TopicKey(stream: 1, topic: 9)
        let now = ContinuousClock.now
        // Partitions 0 and 2 of primary 0 both read on replica 1.
        let group: [(partitionID: UInt32, primary: UInt8)] = [(0, primary), (2, primary)]
        let initial = racks.destinationsGeneration(topic)
        let initialOther = racks.destinationsGeneration(other)
        racks.setNodes([0: "zone-b", 1: rack, 2: rack, 3: "zone-c"])
        racks.setTopic(topic, inSync: Dictionary(uniqueKeysWithValues: (UInt32(0)..<4).map { ($0, [0, 1, 2, 3] as [UInt8]) }))
        #expect(racks.sharedReadNode(rack: rack, key: topic, partitions: group, now: now) == 1)
        #expect(racks.destinationsGeneration(topic) == initial)

        racks.pausePartitions(topic, [2], now: now)
        #expect(racks.sharedReadNode(rack: rack, key: topic, partitions: group, now: now) == nil)
        let split = racks.destinationsGeneration(topic)
        #expect(split != initial)
        #expect(racks.destinationsGeneration(other) == initialOther)

        racks.setTopic(topic, inSync: [0: [0, 1], 2: [0, 2]])
        let shrunk = racks.destinationsGeneration(topic)
        #expect(shrunk != split)
        racks.setTopic(topic, inSync: [0: [0, 1], 2: [0, 2]])
        #expect(racks.destinationsGeneration(topic) == shrunk)

        racks.setNodes([0: "zone-b", 1: rack, 2: "zone-c"])
        #expect(racks.destinationsGeneration(topic) != shrunk)
        #expect(racks.destinationsGeneration(other) != initialOther)
    }

    // MARK: Balanced sends

    @Test func aBalancedSendPrefersLocalAndUnknownPrimaries() {
        let placement: [UInt32: Bool] = [0: true, 1: false, 3: true]
        let mixed = RackCache.balancedPartitions(count: 5) { placement[$0] }
        #expect(mixed.partitions == [0, 2, 3, 4] && !mixed.everyPrimaryKnown)
        let remote = RackCache.balancedPartitions(count: 3) { $0 == 1 ? nil : false }
        #expect(remote.partitions.isEmpty && !remote.everyPrimaryKnown)
        let known = RackCache.balancedPartitions(count: 2) { $0 == 1 }
        #expect(known.partitions == [1] && known.everyPrimaryKnown)
        #expect(RackCache.balancedPartitions(count: 0) { _ in true }.partitions.isEmpty)
    }

    @Test func theBalancedChoiceIsKeptOnlyOnceEveryPrimaryIsKnown() {
        let racks = makeCache()
        let now = ContinuousClock.now
        let primaries = routes([0: 1, 1: 0])
        #expect(racks.balancedPartitions(rack: rack, key: topic, count: 3, fence: fence, now: now, primaryOf: primaries) == [0, 2])
        racks.learnPrimary(topic, partitionID: 2, primary: 3, fence: fence, now: now)
        #expect(racks.balancedPartitions(rack: rack, key: topic, count: 3, fence: fence, now: now, primaryOf: primaries) == [0])
        #expect(racks.balancedPartitions(rack: rack, key: topic, count: 3, fence: fence, now: now) { _ in .current(2) } == [0])
        #expect(
            racks.balancedPartitions(rack: rack, key: topic, count: 3, fence: fence, now: now + RackCache.balancedPartitionsTTL) { _ in .current(2) }
                == [0, 1, 2])
    }

    /// A primary learned longer ago than the racks stay cached counts as
    /// unknown, so a balanced send learns it again and follows a partition
    /// that moved into the rack.
    @Test func aPrimaryASendLearnedLongAgoCountsAsUnknown() {
        let racks = makeCache()
        let now = ContinuousClock.now
        let primaries = routes([0: 1, 1: 0])
        racks.learnPrimary(topic, partitionID: 2, primary: 3, fence: fence, now: now)
        #expect(racks.knowsPrimary(topic, partitionID: 2, fence: fence, now: now))
        #expect(racks.balancedPartitions(rack: rack, key: topic, count: 3, fence: fence, now: now, primaryOf: primaries) == [0])
        let later = now + RackCache.racksTTL + .seconds(1)
        #expect(!racks.knowsPrimary(topic, partitionID: 2, fence: fence, now: later))
        #expect(racks.balancedPartitions(rack: rack, key: topic, count: 3, fence: fence, now: later, primaryOf: primaries) == [0, 2])
    }

    /// A primary that a send learned in a session that another one replaced
    /// counts as unknown, so a balanced send of the new session learns it
    /// again.
    @Test func aPrimaryASendLearnedInAnEarlierSessionCountsAsUnknown() {
        let racks = makeCache()
        let now = ContinuousClock.now
        let newSession: UInt128Value = 2
        racks.learnPrimary(topic, partitionID: 2, primary: 3, fence: fence, now: now)
        #expect(racks.knowsPrimary(topic, partitionID: 2, fence: fence, now: now))
        #expect(!racks.knowsPrimary(topic, partitionID: 2, fence: newSession, now: now))
        #expect(racks.balancedPartitions(rack: rack, key: topic, count: 3, fence: newSession, now: now, primaryOf: routes([0: 1, 1: 0])) == [0, 2])
        #expect(racks.claimPrimary(topic, partitionID: 2, fence: newSession, learnedAfter: nil, now: now))
    }

    /// A primary that a send learned before the route of its partition in
    /// the router became unusable counts as unknown, and a balanced send
    /// looks it up again at once. One learned after that counts.
    @Test func aPrimaryASendLearnedBeforeItsRouteWasInvalidatedCountsAsUnknown() {
        let racks = makeCache()
        let now = ContinuousClock.now
        let invalidatedAt = now + .seconds(1)
        let known = routes([0: 1, 1: 0])
        let primaryOf: (UInt32) -> PollRouter.CachedPrimary = { $0 == 2 ? .invalidated(since: invalidatedAt) : known($0) }
        racks.learnPrimary(topic, partitionID: 2, primary: 3, fence: fence, now: now)
        #expect(racks.balancedPartitions(rack: rack, key: topic, count: 3, fence: fence, now: invalidatedAt, primaryOf: primaryOf) == [0, 2])
        #expect(racks.claimPrimary(topic, partitionID: 2, fence: fence, learnedAfter: invalidatedAt, now: invalidatedAt))
        let relearnedAt = invalidatedAt + .seconds(1)
        racks.learnPrimary(topic, partitionID: 2, primary: 3, fence: fence, now: relearnedAt)
        #expect(racks.balancedPartitions(rack: rack, key: topic, count: 3, fence: fence, now: relearnedAt, primaryOf: primaryOf) == [0])
    }

    /// Concurrent balanced sends look the primary of one partition up once.
    /// A failed lookup is due again after the retry interval, a cancelled
    /// one at once, and a learned primary stands for the racks interval.
    @Test func eachPrimaryLookupGoesToOneCallerUntilItEnds() {
        let racks = makeCache()
        let now = ContinuousClock.now
        #expect(racks.claimPrimary(topic, partitionID: 2, fence: fence, learnedAfter: nil, now: now))
        #expect(!racks.claimPrimary(topic, partitionID: 2, fence: fence, learnedAfter: nil, now: now))
        #expect(racks.claimPrimary(topic, partitionID: 1, fence: fence, learnedAfter: nil, now: now))
        racks.retryPrimary(topic, partitionID: 2, now: now)
        #expect(!racks.claimPrimary(topic, partitionID: 2, fence: fence, learnedAfter: nil, now: now))
        #expect(racks.claimPrimary(topic, partitionID: 2, fence: fence, learnedAfter: nil, now: now + RackCache.racksRetry))
        racks.releasePrimary(topic, partitionID: 2)
        #expect(racks.claimPrimary(topic, partitionID: 2, fence: fence, learnedAfter: nil, now: now))
        racks.learnPrimary(topic, partitionID: 2, primary: 3, fence: fence, now: now)
        #expect(!racks.claimPrimary(topic, partitionID: 2, fence: fence, learnedAfter: nil, now: now + RackCache.racksRetry))
        #expect(racks.claimPrimary(topic, partitionID: 2, fence: fence, learnedAfter: nil, now: now + RackCache.racksTTL + .seconds(1)))
    }

    /// A send with a key or a partition id never prefers a partition, so it
    /// looks no primary up for the balanced sends. The topic read of a keyed
    /// send caches every partition context, and a send by partition id looks
    /// its own route up once, for its context.
    @Test(arguments: [(Partitioning.messagesKey("key"), 0), (.partition(1), 1)])
    func aSendThatIsNotBalancedLearnsNoPrimary(partitioning: Partitioning, routeLookups: Int) async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let contexts = (1...3).map { PartitionContext(incarnation: UInt64($0), ownerGeneration: 0, metadataOp: 10) }
        await server.respond { request in
            switch request.code.flatMap(CommandCode.init(rawValue:)) {
            case .getTopic:
                return .ok(FakeVSRServer.topicBody(contexts: contexts))
            case .getNodeRacks:
                return .ok(racksBody([(0, "zone-b"), (1, rack)]))
            case .getPartitionRoute:
                return .ok(FakeVSRServer.partitionRouteBody(FakeVSRServer.routeContext, primaryReplica: 1))
            default:
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
        }
        let client = try await rackClient(server.address)
        for index in 0..<3 {
            try await client.sendBatch(streamID: 1, topicID: 2, partitioning: partitioning, messages: [IggyMessage(stringLiteral: "m\(index)")])
        }
        #expect(await requests(server, .sendMessages).count == 3)
        #expect(await requests(server, .getPartitionRoute).count == routeLookups)
        await client.shutdown()
    }

    /// A route looked up longer ago than the racks stay cached names no
    /// primary for a balanced send, which then learns it again.
    @Test func aRouteLookedUpLongAgoNamesNoPrimaryForABalancedSend() async throws {
        let cluster = try await RackCluster.started()
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client()
        _ = try await client.fetchMessages(streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        let key = PollRouter.RouteKey(stream: 1, topic: 2, partitionID: 1)
        let router = client.core.pollRouter
        let watermark = await client.core.metadataWatermark
        let now = ContinuousClock.now
        #expect(router.cachedPrimary(key, usableAt: watermark, lookedUpWithin: RackCache.racksTTL, now: now) == .current(primary))
        #expect(router.cachedPrimary(key, usableAt: watermark, lookedUpWithin: RackCache.racksTTL, now: now + RackCache.racksTTL + .seconds(1)) == .absent)
        #expect(router.cachedPrimary(key) == primary)
        await client.shutdown()
    }

    /// A refusal as not primary marks the route of its partition moved, so
    /// within the racks interval a balanced send already takes its primary
    /// as unknown and prefers the partition again, to learn where it went. A
    /// primary that a send learned before the refusal does not stand in for
    /// the route, and one learned after it does.
    @Test func aRouteMarkedMovedNamesNoPrimaryForABalancedSend() async throws {
        let refusesPartition1 = Locked(false)
        // Replica 1, in the rack of the client, is the primary of partitions 0
        // and 2. Partition 1 is in sync on its primary only, so its fetches
        // read from the coordinator.
        let cluster = try await RackCluster.started(
            inSync: [0: [0, 1], 1: [0], 2: [0, 1]],
            primaryFetch: { request in
                let refuses = refusesPartition1.withLock { $0 }
                return .ok(
                    FakeVSRServer.fetchedBody(
                        fetchedTargets(request) { partition in
                            partition == 1 && refuses
                                ? FakeVSRServer.FetchedSection(partitionID: partition, status: IggyErrorCode.notPrimary.rawValue)
                                : FakeVSRServer.FetchedSection(partitionID: partition, offsets: [5])
                        }))
            },
            primaryOf: { $0 == 1 ? primary : 1 })
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client()
        for partition in UInt32(0)..<3 {
            _ = try await client.fetchMessages(
                streamID: 1, topicID: 2, targets: [(partition, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        }
        let moved = PollRouter.RouteKey(stream: 1, topic: 2, partitionID: 1)
        let router = client.core.pollRouter
        let watermark = await client.core.metadataWatermark
        #expect(router.cachedPrimary(moved, usableAt: watermark, lookedUpWithin: RackCache.racksTTL, now: .now) == .current(primary))
        client.core.racks.learnPrimary(topic, partitionID: 1, primary: primary, fence: router.sessionFence, now: .now)

        refusesPartition1.withLock { $0 = true }
        let sections = try await client.fetchMessages(
            streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        #expect(sections.map(\.error) == [IggyError(.notPrimary)])
        let afterRefusal = router.cachedPrimary(moved, usableAt: watermark, lookedUpWithin: RackCache.racksTTL, now: .now)
        #expect(afterRefusal != .current(primary) && afterRefusal != .absent, "\(afterRefusal)")
        #expect(router.cachedPrimary(moved) == primary)
        #expect(await client.balancedPartitions(topic, count: 3, by: .now + RackCache.refreshBudget) == [0, 1, 2])

        client.core.racks.learnPrimary(topic, partitionID: 1, primary: primary, fence: router.sessionFence, now: .now)
        #expect(await client.balancedPartitions(topic, count: 3, by: .now + RackCache.refreshBudget) == [0, 2])
        await client.shutdown()
    }

    @Test func theCacheHoldsAtMostTheTopicLimitOfTheOtherSDKs() {
        let racks = makeCache()
        let keys = (UInt32(0)..<4096).map { ConsumerGroupState.TopicKey(stream: 3, topic: Identifier(numeric: $0)) }
        for key in keys {
            racks.setTopic(key, inSync: [1: [0, 1]])
        }
        let cached = ([topic] + keys).filter { racks.readNode(rack: rack, key: $0, partitionID: 1, primary: primary, now: .now) != primary }
        #expect(cached.count == 4096)
        #expect(cached.contains(keys[keys.count - 1]))
    }

    @Test func preferredPartitionsTakeTheSharedBalancedCursor() {
        let state = ConsumerGroupState()
        #expect((0..<4).map { _ in state.nextBalancedPartition(topic, partitionCount: 6, preferred: [1, 4]) } == [1, 4, 1, 4])
        #expect(state.nextBalancedPartition(topic, partitionCount: 6) == 4)
    }

    /// A send over the coordinator never fills the router's routes, and the
    /// topic read caches the contexts without the primaries, so a balanced
    /// send learns the primary of its partition from a route lookup of its
    /// own, once per partition, and then keeps to the rack.
    @Test func balancedSendsLearnThePrimariesAndPreferTheRack() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let contexts = (1...3).map { PartitionContext(incarnation: UInt64($0), ownerGeneration: 0, metadataOp: 10) }
        // Node 0 in zone-b, node 1 in the client's rack. Partitions 0 and 2
        // have their primary in the rack, partition 1 does not.
        let primaryOf: @Sendable (UInt32) -> UInt8 = { $0 == 1 ? 0 : 1 }
        await server.respond { request in
            switch request.code.flatMap(CommandCode.init(rawValue:)) {
            case .getTopic:
                return .ok(FakeVSRServer.topicBody(contexts: contexts))
            case .getNodeRacks:
                return .ok(racksBody([(0, "zone-b"), (1, rack)]))
            case .getPartitionRoute:
                return .ok(FakeVSRServer.partitionRouteBody(FakeVSRServer.routeContext, primaryReplica: primaryOf(routedPartition(request))))
            default:
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
        }
        let client = try await rackClient(server.address)
        for index in 0..<12 {
            try await client.sendBatch(streamID: 1, topicID: 2, messages: [IggyMessage(stringLiteral: "m\(index)")])
        }
        let sends = await requests(server, .sendMessages)
        #expect(sends.count == 12)
        // The topic read happens once, and each primary is learned once.
        #expect(await requests(server, .getTopic).count == 1)
        #expect(Set(await requests(server, .getPartitionRoute).map(routedPartition)) == [0, 1, 2])
        #expect(await requests(server, .getPartitionRoute).count == 3)
        // A send still reaches the remote partition while it learns the primaries.
        #expect(sends.prefix(3).map(sentPartition).contains(1))
        // Once every primary is known, the balanced sends keep to the rack.
        #expect(sends.suffix(6).map(sentPartition).allSatisfy { $0 == 0 || $0 == 2 })
        await client.shutdown()
    }

    // MARK: Wire

    @Test func nodeRacksDecodeInNodeOrder() throws {
        #expect(try Responses.nodeRacks(racksBody([(0, "zone-b"), (3, rack)])[...]) == [0: "zone-b", 3: rack])
        #expect(try Responses.nodeRacks([UInt8(0)][...]).isEmpty)
        #expect(throws: IggyError(.invalidCommand)) { try Responses.nodeRacks(racksBody([(3, rack), (0, "zone-b")])[...]) }
        #expect(throws: IggyError(.invalidCommand)) { try Responses.nodeRacks((racksBody([(0, rack)]) + [0])[...]) }
        #expect(throws: IggyError(.invalidCommand)) { try Responses.nodeRacks(racksBody([(0, "")])[...]) }
    }

    @Test func theRackCommandsCarryTheirCodes() {
        #expect(CommandCode(rawValue: 24) == .getNodeRacks)
        #expect(CommandCode(rawValue: 111) == .fetchMessagesFromReplica)
        #expect(CommandCode.fetchMessagesFromReplica.name == "message.fetch_from_replica")
        #expect(CommandCode.isDeferred(CommandCode.fetchMessagesFromReplica.rawValue))
        #expect(ConsensusOperation.forCode(CommandCode.fetchMessagesFromReplica.rawValue) == .nonReplicated)
        #expect(ConsensusOperation.forCode(CommandCode.getNodeRacks.rawValue) == .nonReplicated)
    }

    // MARK: Fetches

    @Test func aFetchThatStoresNothingReadsFromTheReplicaInTheRack() async throws {
        let cluster = try await RackCluster.started()
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client()
        let sections = try await client.fetchMessages(
            streamID: 1, topicID: 2, targets: [(1, .offset(5)), (2, .offset(5))], count: 10, autoCommit: false, options: Self.options)
        #expect(sections.map(\.partitionID) == [1, 2])
        #expect(try sections[0].decode().messages.map(\.offset) == [5])
        let fetch = try #require(await requests(cluster.replica, .fetchMessagesFromReplica).first)
        #expect(try fetch.fetch.targets.map(\.partitionID) == [1, 2])
        #expect(try fetch.fetch.autoCommit == false)
        #expect(fetch.operation == .nonReplicated)
        #expect(await requests(cluster.coordinator, .fetchMessages).isEmpty)
        #expect(await requests(cluster.coordinator, .getNodeRacks).count == 1)
        #expect(await requests(cluster.coordinator, .getPartitions).count == 1)
        await client.shutdown()
    }

    @Test(arguments: [(PollingStrategy.offset(5), true), (PollingStrategy.next, false)])
    func aFetchThatStoresOrReadsAnOffsetStaysOnThePrimary(strategy: PollingStrategy, autoCommit: Bool) async throws {
        let cluster = try await RackCluster.started()
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client()
        _ = try await client.fetchMessages(streamID: 1, topicID: 2, targets: [(1, strategy)], count: 1, autoCommit: autoCommit, options: Self.options)
        #expect(await requests(cluster.coordinator, .fetchMessages).count == 1)
        #expect(await requests(cluster.replica, .fetchMessagesFromReplica).isEmpty)
        await client.shutdown()
    }

    @Test func aClientWithoutARackAsksNothingAboutRacks() async throws {
        let cluster = try await RackCluster.started()
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client(rack: nil)
        _ = try await client.fetchMessages(streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        #expect(await requests(cluster.coordinator, .fetchMessages).count == 1)
        #expect(await requests(cluster.coordinator, .getNodeRacks).isEmpty)
        #expect(await requests(cluster.coordinator, .getPartitions).isEmpty)
        #expect(await requests(cluster.replica, .fetchMessagesFromReplica).isEmpty)
        await client.shutdown()
    }

    @Test func aFailedReadOnTheReplicaFallsBackToThePrimaryAndPausesTheReplica() async throws {
        let cluster = try await RackCluster.started { _ in .status(IggyErrorCode.invalidCommand.rawValue) }
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client()
        for _ in 0..<2 {
            let sections = try await client.fetchMessages(
                streamID: 1, topicID: 2, targets: [(1, .offset(9))], count: 1, autoCommit: false, options: Self.options)
            #expect(try sections.first?.decode().messages.map(\.offset) == [9])
        }
        #expect(await requests(cluster.replica, .fetchMessagesFromReplica).count == 1)
        #expect(await requests(cluster.coordinator, .fetchMessages).count == 2)
        await client.shutdown()
    }

    @Test func aSessionRefusalOnTheReplicaFallsBackWithoutPausingTheReplica() async throws {
        let refused = Locked(false)
        let cluster = try await RackCluster.started { request in
            guard refused.exchange(true) else {
                return .status(IggyErrorCode.unauthenticated.rawValue)
            }
            return .ok(FakeVSRServer.fetchedBody([.init(partitionID: 1, offsets: [5])]))
        }
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client()
        let fallback = try await client.fetchMessages(
            streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        #expect(try fallback.first?.decode().messages.map(\.offset) == [9])
        let replicated = try await client.fetchMessages(
            streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        #expect(try replicated.first?.decode().messages.map(\.offset) == [5])
        #expect(await requests(cluster.replica, .fetchMessagesFromReplica).count == 2)
        #expect(await requests(cluster.coordinator, .fetchMessages).count == 1)
        await client.shutdown()
    }

    @Test func aSectionTheReplicaRefusesPausesOnlyItsPartition() async throws {
        let cluster = try await RackCluster.started { request in
            .ok(
                FakeVSRServer.fetchedBody(
                    fetchedTargets(request) { partition in
                        partition == 1
                            ? FakeVSRServer.FetchedSection(partitionID: partition, status: IggyErrorCode.notPrimary.rawValue)
                            : FakeVSRServer.FetchedSection(partitionID: partition, offsets: [5])
                    }))
        }
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client()
        let sections = try await client.fetchMessages(
            streamID: 1, topicID: 2, targets: [(1, .offset(5)), (2, .offset(5))], count: 2, autoCommit: false, options: Self.options)
        #expect(sections.map(\.error) == [IggyError(.notPrimary), nil])
        #expect(await requests(cluster.coordinator, .fetchMessages).isEmpty)

        _ = try await client.fetchMessages(streamID: 1, topicID: 2, targets: [(2, .offset(6))], count: 1, autoCommit: false, options: Self.options)
        #expect(await requests(cluster.replica, .fetchMessagesFromReplica).count == 2)
        _ = try await client.fetchMessages(streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        #expect(await requests(cluster.replica, .fetchMessagesFromReplica).count == 2)
        #expect(await requests(cluster.coordinator, .fetchMessages).count == 1)
        await client.shutdown()
    }

    @Test func readinessGroupsSplitByTheNodeThatReads() async throws {
        let cluster = try await RackCluster.started(inSync: [0: [0, 1], 1: [0], 2: [0, 1]])
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client()
        #expect(try await client.readinessGroups(streamID: 1, topicID: 2, partitions: [0, 1, 2]) == [[1], [0, 2]])
        let rackless = try await cluster.client(rack: nil)
        #expect(try await rackless.readinessGroups(streamID: 1, topicID: 2, partitions: [0, 1, 2]) == [[0, 1, 2]])
        await client.shutdown()
        await rackless.shutdown()
    }

    /// One partition of a group that a reader reads on the replica in the
    /// rack loses that replica from its in-sync set, so the fetch of the
    /// group goes to the primary. The reader groups its partitions again,
    /// and the others read on the replica again.
    @Test func aReaderGroupsAgainWhenAPartitionLosesItsReplicaInTheRack() async throws {
        let cluster = try await RackCluster.started(replicaFetch: { echoedTargets($0) }, primaryFetch: { echoedTargets($0) })
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client()
        let reader = try await client.reader(
            streamID: 1, topicID: 2, consumer: .consumer(9),
            configuration: ReaderConfiguration(
                partitions: [0, 1, 2], start: .offset(0), options: PollOptions(count: 3, maxWait: .milliseconds(50), commit: .manual),
                retryInterval: .milliseconds(50)))
        let draining = Task {
            while !Task.isCancelled {
                _ = try? await reader.next()
            }
        }
        let replicaReads = { @Sendable in
            await requests(cluster.replica, .fetchMessagesFromReplica).compactMap { try? Set($0.fetch.targets.map(\.partitionID)) }
        }
        #expect(await eventually { await replicaReads().contains([0, 1, 2]) })

        client.core.racks.setTopic(topic, inSync: [0: [0, 1], 1: [0], 2: [0, 1]])
        #expect(await eventually { await replicaReads().contains([0, 2]) })
        draining.cancel()
        await draining.value
        try await reader.close()
        await client.shutdown()
    }

    @Test func aBindTheReplicaRefusesFallsBackWithoutPausingTheReplica() async throws {
        let cluster = try await RackCluster.started(refusedBinds: 1)
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client()
        let fallback = try await client.fetchMessages(
            streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        #expect(try fallback.first?.decode().messages.map(\.offset) == [9])
        let replicated = try await client.fetchMessages(
            streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        #expect(try replicated.first?.decode().messages.map(\.offset) == [5])
        #expect(await requests(cluster.replica, .bindSession).count == 2)
        #expect(await requests(cluster.replica, .fetchMessagesFromReplica).count == 1)
        await client.shutdown()
    }

    /// The read began with more than the reply margin left, so a replica
    /// that never answered it is silent and stops taking reads in the rack.
    /// The read spent the budget of the fetch, so no read from the primary
    /// follows.
    @Test func aReplicaThatNeverAnswersAReadIsPaused() async throws {
        let cluster = try await RackCluster.started { _ in .stall }
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client()
        await expectCode(.transientNotAccepted) {
            _ = try await client.fetchMessages(
                streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false,
                options: DeferredPollOptions(maxWait: .zero, requestTimeout: .seconds(2)))
        }
        #expect(await requests(cluster.replica, .fetchMessagesFromReplica).count == 1)
        #expect(await requests(cluster.coordinator, .fetchMessages).isEmpty)
        #expect(!readsOnReplica(client))
        await client.shutdown()
    }

    /// The primary refuses such a read the same way, so the replica still
    /// reads the other partitions in the rack.
    @Test(arguments: [IggyErrorCode.unauthorized, .streamIdNotFound, .topicNameNotFound])
    func aReplicaThatRefusesTheTopicPausesOnlyThePartitionsOfTheRead(refusal: IggyErrorCode) async throws {
        let cluster = try await RackCluster.started { _ in .status(refusal.rawValue) }
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client()
        let sections = try await client.fetchMessages(
            streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        #expect(try sections.first?.decode().messages.map(\.offset) == [9])
        #expect(!readsOnReplica(client))
        #expect(client.core.racks.readNode(rack: rack, key: topic, partitionID: 2, primary: primary, now: .now) == 1)
        await client.shutdown()
    }

    /// A replica refuses the fetch of a consumer group, so it never reads one
    /// and is never paused for one.
    @Test func aGroupFetchStaysOnThePrimary() async throws {
        let cluster = try await RackCluster.started { _ in .status(IggyErrorCode.invalidCommand.rawValue) }
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client()
        let sections = try await client.fetchMessages(
            streamID: 1, topicID: 2, targets: [(1, .offset(5))], consumer: .group(7), count: 1, autoCommit: false, options: Self.options)
        #expect(try sections.first?.decode().messages.map(\.offset) == [9])
        #expect(await requests(cluster.replica, .fetchMessagesFromReplica).isEmpty)
        #expect(await requests(cluster.coordinator, .fetchMessages).count == 1)
        // The replica was not paused, so the next fetch of a plain consumer
        // still goes to it.
        _ = try await client.fetchMessages(streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        #expect(await requests(cluster.replica, .fetchMessagesFromReplica).count == 1)
        await client.shutdown()
    }

    @Test func aSessionResetUnderTheReadDoesNotPauseTheReplica() async throws {
        let reply = AsyncSemaphore(permits: 0)
        let cluster = try await RackCluster.started { _ in
            _ = try? await reply.acquire(1)
            return .status(IggyErrorCode.invalidCommand.rawValue)
        }
        defer {
            reply.release(1)
            Task { await cluster.stop() }
        }
        let client = try await cluster.client()
        let read = Task {
            try await client.fetchMessages(streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        }
        #expect(await eventually { await requests(cluster.replica, .fetchMessagesFromReplica).count == 1 })
        // As the client does when it registers a new session.
        client.core.pollRouter.clearSession(fence: UInt128Value(low: 7, high: 7))
        reply.release(1)
        _ = await read.result
        #expect(readsOnReplica(client))
        await client.shutdown()
    }

    @Test func aCancelledReadOnTheReplicaEndsWithoutPausingTheReplica() async throws {
        let cluster = try await RackCluster.started { _ in .stall }
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client()
        let read = Task {
            try await client.fetchMessages(streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        }
        #expect(await eventually { await requests(cluster.replica, .fetchMessagesFromReplica).count == 1 })
        read.cancel()
        await #expect(throws: CancellationError.self) { _ = try await read.value }
        #expect(await requests(cluster.coordinator, .fetchMessages).isEmpty)
        #expect(readsOnReplica(client))
        await client.shutdown()
    }

    @Test func aClosedConnectionToTheReplicaPausesItWithoutADial() async throws {
        let served = Locked(false)
        let cluster = try await RackCluster.started { request in
            let body = FakeVSRServer.fetchedBody(fetchedTargets(request) { FakeVSRServer.FetchedSection(partitionID: $0, offsets: [5]) })
            return served.exchange(true) ? .ok(body) : .okThenClose(body)
        }
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client()
        let replicated = try await client.fetchMessages(
            streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        #expect(try replicated.first?.decode().messages.map(\.offset) == [5])
        #expect(await eventually { await cluster.replica.openConnectionCount == 0 })
        // The client reads the close a moment after the server made it.
        try await Task.sleep(for: .milliseconds(100))

        let fallback = try await client.fetchMessages(
            streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        #expect(try fallback.first?.decode().messages.map(\.offset) == [9])
        #expect(await cluster.replica.connectionCount == 1)
        #expect(!readsOnReplica(client))
        await client.shutdown()
    }

    /// A read waiting for a lease queues before the read on the replica
    /// fails, so a read from the primary that took a lease of its own would
    /// wait behind it until its deadline.
    @Test func theReadFromThePrimaryKeepsTheLeaseOfTheReadOnTheReplica() async throws {
        let reply = AsyncSemaphore(permits: 0)
        let cluster = try await RackCluster.started { _ in
            _ = try? await reply.acquire(1)
            return .status(IggyErrorCode.invalidCommand.rawValue)
        }
        defer {
            reply.release(1)
            Task { await cluster.stop() }
        }
        let client = try await cluster.client()
        let router = client.core.pollRouter
        let deadline = ContinuousClock.now + .seconds(30)
        for _ in 1..<PollRouter.maxDeferredRequests {
            try await router.acquireDeferredLease(deadline: deadline)
        }
        let read = Task {
            try await client.fetchMessages(streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        }
        #expect(await eventually { await requests(cluster.replica, .fetchMessagesFromReplica).count == 1 })
        let waiting = Task { try await router.acquireDeferredLease(deadline: deadline) }
        try await Task.sleep(for: .milliseconds(100))
        reply.release(1)

        #expect(try await read.value.first?.decode().messages.map(\.offset) == [9])
        try await waiting.value
        for _ in 0..<PollRouter.maxDeferredRequests {
            router.releaseDeferredLease()
        }
        await client.shutdown()
    }

    @Test func aRawFetchFromAReplicaGoesAsATypedFetch() async throws {
        let cluster = try await RackCluster.started()
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client()
        let fetch = try Requests.fetchMessages(
            consumer: .consumer(5), streamID: 1, topicID: 2,
            targets: [Requests.FetchTarget(partitionID: 1, strategy: .offset(5), maxBytes: .max, fence: .empty)], count: 1, autoCommit: false,
            options: DeferredPollOptions(maxWait: .zero, maxBytes: .max, requestTimeout: .seconds(5)))
        for code in [CommandCode.fetchMessages, .fetchMessagesFromReplica] {
            let reply = try await client.sendRawRequest(code: code.rawValue, payload: fetch)
            #expect(try Responses.fetchSections(reply[...]).map(\.partitionID) == [1])
        }
        #expect(await requests(cluster.replica, .fetchMessagesFromReplica).count == 2)
        #expect(await requests(cluster.coordinator, .fetchMessages).isEmpty)

        await expectCode(.invalidCommand) {
            _ = try await client.sendRawRequest(code: CommandCode.fetchMessagesFromReplica.rawValue, payload: fetch, replica: 1)
        }
        #expect(await requests(cluster.replica, .fetchMessagesFromReplica).count == 2)
        await client.shutdown()
    }

    // MARK: Rack lookups

    /// The racks a lookup found stay after a failed one, which is due again
    /// a second later rather than after the whole interval.
    @Test(arguments: [CommandCode.getNodeRacks, .getPartitions])
    func aFailedLookupKeepsTheLastRacksAndIsDueAgainSoon(failing: CommandCode) async throws {
        let cluster = try await RackCluster.started(lookups: [failing: .status(IggyErrorCode.invalidCommand.rawValue)])
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client()
        let racks = client.core.racks
        racks.setNodes([0: "zone-b", 1: rack])
        racks.setTopic(topic, inSync: [1: [0, 1]])
        _ = try await client.fetchMessages(streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        let failed = ContinuousClock.now
        #expect(await requests(cluster.coordinator, failing).count == 1)
        #expect(await requests(cluster.replica, .fetchMessagesFromReplica).count == 1)
        let claim = { (now: ContinuousClock.Instant) in failing == .getNodeRacks ? racks.claimNodes(now: now) : racks.claimTopic(topic, now: now) }
        #expect(!claim(failed))
        #expect(claim(failed + RackCache.racksRetry))
        await client.shutdown()
    }

    /// A caller cancelled during a lookup leaves the last racks, and the next
    /// caller looks them up again.
    @Test(arguments: [CommandCode.getNodeRacks, .getPartitions])
    func aCancelledLookupKeepsTheLastRacksAndReleasesItsClaim(silent: CommandCode) async throws {
        let cluster = try await RackCluster.started(lookups: [silent: .stall])
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client()
        let racks = client.core.racks
        racks.setNodes([0: "zone-b", 1: rack])
        racks.setTopic(topic, inSync: [1: [0, 1]])
        // A budget the test outlasts, so the cancellation ends the lookup.
        let deadline = ContinuousClock.now + .seconds(30)
        let refresh = Task { await client.refreshRacks(streamID: 1, topicID: 2, by: deadline, deadline: deadline) }
        #expect(await eventually { await requests(cluster.coordinator, silent).count == 1 })
        refresh.cancel()
        await refresh.value
        #expect(readsOnReplica(client))
        #expect(silent == .getNodeRacks ? racks.claimNodes(now: .now) : racks.claimTopic(topic, now: .now))
        await client.shutdown()
    }

    /// A silent metadata primary costs a fetch at most the budget of the
    /// lookups, after which it reads with the racks it knows.
    @Test(arguments: [CommandCode.getNodeRacks, .getPartitions])
    func aFetchWaitsForASilentLookupOnlyWithinTheBudget(silent: CommandCode) async throws {
        let cluster = try await RackCluster.started(lookups: [silent: .stall])
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client()
        let started = ContinuousClock.now
        let sections = try await client.fetchMessages(
            streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        #expect(try sections.first?.decode().messages.map(\.offset) == [9])
        #expect(ContinuousClock.now - started < .seconds(3))
        await client.shutdown()
    }

    /// A balanced send waits for silent lookups of the racks and of the
    /// primary of its partition only within one budget, then sends.
    @Test(arguments: [[CommandCode.getNodeRacks], [.getPartitionRoute], [.getNodeRacks, .getPartitionRoute]])
    func aBalancedSendWaitsForSilentLookupsOnlyWithinTheBudget(silent: [CommandCode]) async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let contexts = (1...3).map { PartitionContext(incarnation: UInt64($0), ownerGeneration: 0, metadataOp: 10) }
        await server.respond { request in
            let code = request.code.flatMap(CommandCode.init(rawValue:))
            if let code, silent.contains(code) {
                return .stall
            }
            switch code {
            case .getTopic:
                return .ok(FakeVSRServer.topicBody(contexts: contexts))
            case .getNodeRacks:
                return .ok(racksBody([(0, "zone-b"), (1, rack)]))
            case .getPartitionRoute:
                return .ok(FakeVSRServer.partitionRouteBody(FakeVSRServer.routeContext, primaryReplica: 1))
            default:
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
        }
        let client = try await rackClient(server.address)
        let started = ContinuousClock.now
        try await client.sendBatch(streamID: 1, topicID: 2, messages: [IggyMessage(stringLiteral: "m")])
        #expect(ContinuousClock.now - started < .seconds(3))
        #expect(await requests(server, .sendMessages).count == 1)
        await client.shutdown()
    }

    /// Every read of a client whose rack no node is in goes to a primary, so
    /// the in-sync replicas decide nothing.
    @Test func aRackThatNoNodeIsInListsNoPartitions() async throws {
        let cluster = try await RackCluster.started()
        defer { Task { await cluster.stop() } }
        let client = try await cluster.client(rack: "zone-x")
        let sections = try await client.fetchMessages(
            streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        #expect(try sections.first?.decode().messages.map(\.offset) == [9])
        #expect(await requests(cluster.coordinator, .getNodeRacks).count == 1)
        #expect(await requests(cluster.coordinator, .getPartitions).isEmpty)
        await client.shutdown()
    }

    /// A missing permission does not pass by itself, so the user sees it,
    /// and the listing waits the whole interval before it goes again.
    @Test func aRefusedListingOfTheInSyncReplicasWarns() async throws {
        let cluster = try await RackCluster.started(lookups: [.getPartitions: .status(IggyErrorCode.unauthorized.rawValue)])
        defer { Task { await cluster.stop() } }
        let records = Locked<[(level: Logger.Level, message: String)]>([])
        let client = try await cluster.client(logger: Logger(label: "racks") { _ in RecordingLogHandler(records: records) })
        _ = try await client.fetchMessages(streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        #expect(records.withLock { $0.contains { $0.level == .warning && $0.message.contains("read_topic") } })
        #expect(!client.core.racks.claimTopic(topic, now: .now + RackCache.racksRetry))
        await client.shutdown()
    }

    @Test func aBlankRackFailsTheConnect() async throws {
        let cluster = try await RackCluster.started()
        defer { Task { await cluster.stop() } }
        for blank in ["", " ", "   "] {
            await expectCode(.invalidConfiguration) { _ = try await cluster.client(rack: blank) }
        }

        var configuration = ClientConfiguration(address: cluster.coordinator.address, autoLogin: .usernamePassword(username: "iggy", password: "iggy"))
        configuration.clientRack = "   "
        let client = IggyClient(configuration: configuration, connector: NIOConnector(), logger: testLogger)
        await expectCode(.invalidConfiguration) {
            _ = try await client.fetchMessages(streamID: 1, topicID: 2, targets: [(1, .offset(5))], count: 1, autoCommit: false, options: Self.options)
        }
        #expect(await cluster.coordinator.connectionCount == 0)
    }
}
