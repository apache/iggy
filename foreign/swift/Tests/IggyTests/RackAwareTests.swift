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

import Testing

@testable import Iggy

private let rack = "zone-a"
private let primary: UInt8 = 0
private let topic = ConsumerGroupState.TopicKey(stream: 1, topic: 2)

/// Node 0 in `zone-b`, nodes 1 and 2 in `zone-a`, node 3 in `zone-c`, and
/// each partition below four in sync on all of them.
private func makeCache() -> RackCache {
    let racks = RackCache()
    racks.setNodes([0: "zone-b", 1: rack, 2: rack, 3: "zone-c"])
    racks.setTopic(topic, inSync: Dictionary(uniqueKeysWithValues: (UInt32(0)..<4).map { ($0, [0, 1, 2, 3] as [UInt8]) }))
    return racks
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
/// partition, and replica 1 in `zone-a`, in sync on the partitions of
/// `inSync`. The replica answers a `FetchMessagesFromReplica` with
/// `replicaFetch`, and refuses its first `refusedBinds` binds as
/// unauthenticated.
private struct RackCluster {
    let coordinator: FakeVSRServer
    let replica: FakeVSRServer

    static func started(
        inSync: [UInt32: [UInt8]] = [0: [0, 1], 1: [0, 1], 2: [0, 1]],
        replicaFetch: @escaping FakeVSRServer.Responder = { request in
            .ok(FakeVSRServer.fetchedBody(fetchedTargets(request) { FakeVSRServer.FetchedSection(partitionID: $0, offsets: [5]) }))
        },
        refusedBinds: Int = 0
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
                switch request.code.flatMap(CommandCode.init(rawValue:)) {
                case .getClusterMetadata:
                    return .ok(roster)
                case .getPartitionRoute:
                    return .ok(FakeVSRServer.partitionRouteBody(FakeVSRServer.routeContext, primaryReplica: primary))
                case .getNodeRacks:
                    return .ok(racks)
                case .getPartitions:
                    return .ok(partitions)
                case .fetchMessages where !isReplica:
                    return .ok(FakeVSRServer.fetchedBody([.init(partitionID: (try? request.fetch)?.targets.first?.partitionID ?? 0, offsets: [9])]))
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

    func client(rack clientRack: String? = rack) async throws -> IggyClient {
        var configuration = ClientConfiguration(address: coordinator.address, autoLogin: .usernamePassword(username: "iggy", password: "iggy"))
        configuration.requestTimeout = .seconds(10)
        configuration.connectTimeout = .seconds(2)
        configuration.heartbeatInterval = .seconds(60)
        configuration.clientRack = clientRack
        let client = IggyClient(configuration: configuration, connector: NIOConnector(), logger: testLogger)
        try await client.connect()
        return client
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
        let primaries: [UInt32: UInt8] = [0: 1, 1: 0]
        #expect(racks.balancedPartitions(rack: rack, key: topic, count: 3, now: now) { primaries[$0] } == [0, 2])
        racks.learnPrimary(topic, partitionID: 2, primary: 3)
        #expect(racks.balancedPartitions(rack: rack, key: topic, count: 3, now: now) { primaries[$0] } == [0])
        #expect(racks.balancedPartitions(rack: rack, key: topic, count: 3, now: now) { _ in 2 } == [0])
        #expect(racks.balancedPartitions(rack: rack, key: topic, count: 3, now: now + RackCache.balancedPartitionsTTL) { _ in 2 } == [0, 1, 2])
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
        var configuration = ClientConfiguration(address: server.address, autoLogin: .usernamePassword(username: "iggy", password: "iggy"))
        configuration.requestTimeout = .seconds(10)
        configuration.connectTimeout = .seconds(2)
        configuration.heartbeatInterval = .seconds(60)
        configuration.clientRack = rack
        let client = IggyClient(configuration: configuration, connector: NIOConnector(), logger: testLogger)
        try await client.connect()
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

    @Test func aReadOnTheReplicaPastItsDeadlineDoesNotPauseTheReplica() async throws {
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
        #expect(readsOnReplica(client))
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
