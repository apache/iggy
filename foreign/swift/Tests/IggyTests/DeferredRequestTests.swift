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

import Foundation
import Testing

@testable import Iggy

private func signedInClient(
    _ server: FakeVSRServer, requestTimeout: Duration = .seconds(30), reconnection: Bool = true, reestablishAfter: Duration = .zero,
    connector: any IggyConnector = NIOConnector()
) async throws -> IggyClient {
    var configuration = ClientConfiguration(address: server.address, autoLogin: .usernamePassword(username: "iggy", password: "iggy"))
    configuration.reconnection = ReconnectionOptions(
        enabled: reconnection, maxRetries: nil, interval: .milliseconds(20), reestablishAfter: reestablishAfter)
    configuration.requestTimeout = requestTimeout
    configuration.connectTimeout = .seconds(2)
    configuration.heartbeatInterval = .seconds(60)
    let client = IggyClient(configuration: configuration, connector: connector, logger: testLogger)
    try await client.connect()
    return client
}

/// The partition a poll names: `[kind:1][consumer:6][stream:6][topic:6][flag:1][partition:4]`
/// with numeric ids.
private func polledPartition(_ request: FakeVSRServer.Request) -> UInt32 {
    UInt32(littleEndianBytes: request.payload[20..<24])
}

/// How `waiting` ended. One that does not end at once, long before its own
/// timeout, is an issue, and this does not wait for it any longer.
private func promptEnd(of waiting: Task<Void, any Error>, sourceLocation: SourceLocation = #_sourceLocation) async -> Result<Void, any Error>? {
    let outcome = Locked<Result<Void, any Error>?>(nil)
    Task {
        let result = await waiting.result
        outcome.withLock { $0 = result }
    }
    guard await eventually(timeout: .seconds(2), { outcome.withLock { $0 } != nil }) else {
        waiting.cancel()
        Issue.record("the request did not end within 2 seconds", sourceLocation: sourceLocation)
        return nil
    }
    return outcome.withLock { $0 }
}

/// Asserts that `waiting` ends with `code` at once, and not at its own timeout.
private func expectPromptEnd(of waiting: Task<Void, any Error>, _ code: IggyErrorCode, sourceLocation: SourceLocation = #_sourceLocation) async {
    guard let outcome = await promptEnd(of: waiting, sourceLocation: sourceLocation) else {
        return
    }
    await expectCode(code, sourceLocation: sourceLocation) { try outcome.get() }
}

/// A dialer that holds the dials to `slow` until it is released.
private struct HoldingConnector: IggyConnector {
    let slow: Endpoint
    let dials = Locked(0)
    let released = Locked(false)

    func connect(to endpoint: Endpoint, tls: TLSOptions?, timeout: Duration, noDelay: Bool) async throws -> any IggyConnection {
        if endpoint == slow {
            dials.withLock { $0 += 1 }
            while !released.withLock({ $0 }) {
                try await Task.sleep(for: .milliseconds(2))
            }
        }
        return try await NIOConnector().connect(to: endpoint, tls: tls, timeout: timeout, noDelay: noDelay)
    }
}

/// A coordinator, replica 0, and primaries where replica `placement(n)` is
/// the primary of partition `n`, by default replica `n`.
private struct Cluster {
    let coordinator: FakeVSRServer
    let primaries: [FakeVSRServer]
    let placement: @Sendable (UInt32) -> UInt8

    static func started(primaries count: Int, placement: @escaping @Sendable (UInt32) -> UInt8 = { UInt8($0) }) async throws -> Cluster {
        let coordinator = try await FakeVSRServer.started()
        var primaries: [FakeVSRServer] = []
        for _ in 0..<count {
            primaries.append(try await FakeVSRServer.started())
        }
        let cluster = Cluster(coordinator: coordinator, primaries: primaries, placement: placement)
        for server in [coordinator] + primaries {
            await cluster.respond(on: server) { FakeVSRServer.defaultReply($0, address: server.address) }
        }
        return cluster
    }

    /// Answers a roster read, a route lookup, and a fetch with a target of
    /// another primary as every replica of the cluster does, and anything
    /// else with `reply`.
    func respond(on server: FakeVSRServer, _ reply: @escaping FakeVSRServer.Responder) async {
        let replicas = [coordinator] + primaries
        let roster = FakeVSRServer.rosterBody(replicas.map(\.address))
        let replica = UInt8(replicas.firstIndex { $0 === server } ?? 0)
        let placement = placement
        await server.respond { request in
            if let refusal = FakeVSRServer.notPrimaryRefusal(request, replica: replica, primary: placement) {
                return refusal
            }
            switch request.code.flatMap(CommandCode.init(rawValue:)) {
            case .getClusterMetadata:
                return .ok(roster)
            case .getPartitionRoute:
                let partition = UInt32(littleEndianBytes: request.payload.suffix(4))
                return .ok(FakeVSRServer.partitionRouteBody(FakeVSRServer.routeContext, primaryReplica: placement(partition)))
            default:
                return await reply(request)
            }
        }
    }

    func stop() async {
        await coordinator.stop()
        for primary in primaries {
            await primary.stop()
        }
    }
}

@Suite("Deferred requests", .serialized)
struct DeferredRequestTests {
    private static let parkingOptions = DeferredPollOptions(maxWait: .seconds(5), requestTimeout: .seconds(10))

    /// Reads partition 1 from its start with a deferred poll or a fetch.
    private static func read(_ client: IggyClient, by code: CommandCode, options: DeferredPollOptions) async throws {
        if code == .fetchMessages {
            _ = try await client.fetchMessages(streamID: 1, topicID: 2, targets: [(1, .offset(0))], count: 10, autoCommit: false, options: options)
        } else {
            _ = try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: 1, strategy: .offset(0), count: 10, autoCommit: false, options: options)
        }
    }
    /// Longer than `shortOptions` allow, so a call they bound ends well
    /// before a request of the client would.
    private static let clientRequestTimeout: Duration = .seconds(8)
    private static let shortOptions = DeferredPollOptions(maxWait: .seconds(1), requestTimeout: .seconds(2))

    // MARK: Polls

    @Test func aDeferredPollGoesOverTheConnectionOfTheClientWithWhatIsLeftOfItsOptions() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let client = try await signedInClient(server)
        let options = DeferredPollOptions(maxWait: .milliseconds(500), minCount: 2, maxBytes: 4096, requestTimeout: .seconds(3))
        let polled = try await client.pollMessages(
            streamID: 1, topicID: 2, partitionID: 1, consumer: .consumer(5), strategy: .next, count: 10, autoCommit: true, options: options)
        #expect(polled.context == FakeVSRServer.routeContext)

        let poll = try #require(await requests(server, .pollMessagesDeferred).first)
        let body = try Requests.pollMessages(consumer: .consumer(5), streamID: 1, topicID: 2, partitionID: 1, strategy: .next, count: 10, autoCommit: true)
        #expect(poll.payload.starts(with: body))
        #expect(poll.payload.count == body.count + FakeVSRServer.Request.deferredOptionsSize)
        #expect(poll.context == FakeVSRServer.routeContext)
        let sent = poll.deferredOptions
        #expect(sent.minCount == 2)
        #expect(sent.maxBytes == 4096)
        // The time the call spent before the attempt comes off both.
        #expect(sent.wait <= 500_000)
        #expect(sent.timeout <= 3_000_000)
        #expect(sent.timeout >= sent.wait + 1_000_000)
        // As in the other SDKs, the sign-in bound the connection that carries it.
        #expect(await server.connectionCount == 1)
        #expect(await requests(server, .bindSession).isEmpty)
        #expect(await requests(server, .pollMessages).isEmpty)
        await client.shutdown()
    }

    /// The connection goes on while the server holds a progress poll, so a
    /// send of the same client to its partition goes out at once, as the
    /// separate mutation lane of the Rust SDK lets it.
    @Test func aParkedProgressPollOrdersStoresButDoesNotDelaySends() async throws {
        let server = try await FakeVSRServer.started()
        let reply = AsyncSemaphore(permits: 0)
        defer {
            reply.release(1)
            Task { await server.stop() }
        }
        await server.respond { request in
            if request.code == CommandCode.pollMessagesDeferred.rawValue {
                _ = try? await reply.acquire(1)
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = try await signedInClient(server)
        let parked = Task {
            try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: 1, consumer: .consumer(5), strategy: .next, count: 10, autoCommit: true,
                options: Self.parkingOptions)
        }
        #expect(await eventually { await !requests(server, .pollMessagesDeferred).isEmpty })
        let storing = Task { try await client.storeConsumerOffset(streamID: 1, topicID: 2, partitionID: 1, offset: 9) }
        defer { storing.cancel() }
        let started = ContinuousClock.now
        try await client.sendBatch(streamID: 1, topicID: 2, partitioning: .partition(1), messages: ["sent"])
        let elapsed = ContinuousClock.now - started
        #expect(elapsed < .seconds(1), "took \(elapsed)")
        #expect(await requests(server, .sendMessages).count == 1)
        try await Task.sleep(for: .milliseconds(100))
        #expect(await requests(server, .storeConsumerOffset).isEmpty)
        reply.release(1)
        _ = try await parked.value
        try await storing.value
        #expect(await requests(server, .storeConsumerOffset).count == 1)
        #expect(await server.connectionCount == 1)
        await client.shutdown()
    }

    /// A request that lost its reply ends at its timeout and leaves the
    /// connection to the poll that waits on it.
    @Test func aWaitingPollOutlivesARequestThatLostItsReply() async throws {
        let server = try await FakeVSRServer.started()
        let reply = AsyncSemaphore(permits: 0)
        defer {
            reply.release(1)
            Task { await server.stop() }
        }
        let lost = Locked(false)
        await server.respond { request in
            if request.code == CommandCode.pollMessagesDeferred.rawValue {
                _ = try? await reply.acquire(1)
                return .ok(FakeVSRServer.polledBody(partitionID: 1, offsets: [3]))
            }
            if request.code == CommandCode.getStats.rawValue, !lost.exchange(true) {
                return .stall
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = try await signedInClient(server, requestTimeout: .milliseconds(300))
        let waiting = Task {
            try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: 1, strategy: .next, count: 1, autoCommit: true, options: Self.parkingOptions)
        }
        #expect(await eventually { await requests(server, .pollMessagesDeferred).count == 1 })

        await expectCode(.transientNotAccepted) { _ = try await client.getStats() }
        #expect(await client.state == .authenticated)
        try await client.ping()

        reply.release(1)
        #expect(try await waiting.value.messages.map(\.offset) == [3])
        #expect(await server.connectionCount == 1)
        await client.shutdown()
    }

    /// A lost connection ends a waiting poll that commits or reads from
    /// `next`, as in the Rust SDK. Any other goes again as a new request, and
    /// a write as its replay. All of them share the one next connection.
    @Test func aLostConnectionEndsOnlyItsProgressPollsAndTheClientReconnectsOnce() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let lost = Locked(false)
        await server.respond { request in
            if request.code == CommandCode.pollMessagesDeferred.rawValue, !lost.withLock({ $0 }) {
                return .stall
            }
            if request.operation == .deleteStream, !lost.exchange(true) {
                return .close
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = try await signedInClient(server)
        let poll = { @Sendable (partition: UInt32, strategy: PollingStrategy, commits: Bool) in
            _ = try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: partition, strategy: strategy, count: 1, autoCommit: commits, options: Self.parkingOptions)
        }
        let reading = (0..<5).map { _ in Task { try await poll(1, .offset(0), false) } }
        let committing = Task { try await poll(2, .offset(0), true) }
        let next = Task { try await poll(3, .next, false) }
        #expect(await eventually { await requests(server, .pollMessagesDeferred).count == reading.count + 2 })

        try await client.deleteStream(1)

        await expectCode(.fetchProgressUncertain) { try await committing.value }
        await expectCode(.transientNotCommitted) { try await next.value }
        for waiting in reading {
            try await waiting.value
        }
        let writes = await server.requests.filter { $0.operation == .deleteStream }
        #expect(writes.map(\.connection) == [1, 2])
        #expect(Set(writes.map(\.requestID)).count == 1)
        let polls = await requests(server, .pollMessagesDeferred)
        #expect(polls.filter { $0.connection == 2 }.map(polledPartition) == reading.map { _ in 1 })
        #expect(Set(polls.map(\.requestID)).count == 2 * reading.count + 2)
        #expect(await requests(server, .bindSession).map(\.connection) == [2])
        #expect(await server.connectionCount == 2)
        await client.shutdown()
    }

    /// A poll of a client whose connection closed meanwhile brings it back,
    /// as any other request does. The roster of a single node can name an
    /// address that does not reach it, so the client dials the one it was
    /// given again, also while that one owes the pause after its last connect.
    @Test func aDeferredPollReconnectsTheClientToTheAddressItWasGiven() async throws {
        let server = try await FakeVSRServer.started()
        let advertised = try await FakeVSRServer.started()
        defer {
            Task {
                await server.stop()
                await advertised.stop()
            }
        }
        await server.respond { request in
            request.code == CommandCode.getClusterMetadata.rawValue
                ? .ok(FakeVSRServer.rosterBody([advertised.address])) : FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = try await signedInClient(server, reestablishAfter: .milliseconds(500))
        let poll = {
            try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: 1, strategy: .next, count: 1, autoCommit: true, options: Self.parkingOptions)
        }
        _ = try await poll()
        await server.closeAllConnections()
        try await Task.sleep(for: .milliseconds(20))

        _ = try await poll()

        #expect(await advertised.connectionCount == 0)
        let polls = await requests(server, .pollMessagesDeferred)
        #expect(polls.map(\.connection) == [1, 2])
        #expect(Set(polls.map(\.clientID)).count == 1)
        #expect(await requests(server, .bindSession).map(\.connection) == [2])
        #expect(await client.state == .authenticated)
        await client.shutdown()
    }

    /// Without reconnection a poll is no way back either.
    @Test func aDeferredPollFailsOnALostConnectionWithoutReconnection() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let client = try await signedInClient(server, reconnection: false)
        let poll = {
            _ = try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: 1, strategy: .next, count: 1, autoCommit: true, options: Self.parkingOptions)
        }
        try await poll()
        await server.closeAllConnections()
        try await Task.sleep(for: .milliseconds(20))

        await expectCode(.disconnected) { try await poll() }

        #expect(await client.state == .disconnected)
        #expect(await server.connectionCount == 1)
        try await client.connect()
        try await poll()
        await client.shutdown()
    }

    /// The server answers so once it attaches the connection to no session
    /// any more, so the client leaves it and binds the session on the next
    /// one. A stale client refusal ends the poll too, as it ends any call.
    @Test(arguments: [IggyErrorCode.staleClient, .unauthenticated])
    func aRefusalThatDetachesTheConnectionOfAPollReplacesIt(refusal: IggyErrorCode) async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let refused = Locked(false)
        await server.respond { request in
            if request.code == CommandCode.pollMessagesDeferred.rawValue, !refused.exchange(true) {
                return .status(refusal.rawValue)
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = try await signedInClient(server)
        let poll = {
            _ = try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: 1, strategy: .offset(0), count: 1, autoCommit: false, options: Self.parkingOptions)
        }
        if refusal == .staleClient {
            await expectCode(.staleClient) { try await poll() }
            #expect(await client.state == .disconnected)
        }

        try await poll()

        #expect(await requests(server, .pollMessagesDeferred).map(\.connection) == [1, 2])
        #expect(await requests(server, .bindSession).map(\.connection) == [2])
        #expect(await server.requests.filter { $0.operation == .register }.count == 1)
        #expect(await eventually { await server.openConnectionCount == 1 })
        await client.shutdown()
    }

    /// A node that keeps refusing a request is the only one there is, though
    /// its roster names it by another address. The client stays on its
    /// connection, where a poll waits.
    @Test func aSingleNodeUnderAnotherAddressKeepsItsPolls() async throws {
        let server = try await FakeVSRServer.started()
        let reply = AsyncSemaphore(permits: 0)
        defer {
            reply.release(1)
            Task { await server.stop() }
        }
        let refuseUntil = ContinuousClock.now + ClientCore.transientFailoverCheckInterval + .milliseconds(200)
        await server.respond { request in
            switch request.code.flatMap(CommandCode.init(rawValue:)) {
            case .getClusterMetadata:
                return .ok(FakeVSRServer.rosterBody(["192.0.2.1:8090"]))
            case .pollMessagesDeferred:
                _ = try? await reply.acquire(1)
                return .ok(FakeVSRServer.polledBody(partitionID: 1, offsets: [3]))
            case .getStats where ContinuousClock.now < refuseUntil:
                return .status(IggyErrorCode.transientNotAccepted.rawValue)
            case .getStats:
                return .ok([UInt8](repeating: 0, count: 200))
            default:
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
        }
        let client = try await signedInClient(server)
        let waiting = Task {
            try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: 1, strategy: .next, count: 1, autoCommit: true, options: Self.parkingOptions)
        }
        #expect(await eventually { await requests(server, .pollMessagesDeferred).count == 1 })

        _ = try await client.getStats()
        reply.release(1)

        #expect(try await waiting.value.messages.map(\.offset) == [3])
        #expect(await client.serverAddress == server.address)
        #expect(await server.connectionCount == 1)
        await client.shutdown()
    }

    @Test func optionsTheServerWouldRefuseFailBeforeAnythingIsSent() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let client = try await signedInClient(server)
        let before = await server.requests.count
        let refusedPolls: [(DeferredPollOptions, IggyErrorCode)] = [
            (DeferredPollOptions(minCount: 11), .invalidMessagesCount), (DeferredPollOptions(maxWait: .seconds(11)), .invalidCommand),
            (DeferredPollOptions(maxBytes: 100), .invalidSizeBytes),
        ]
        for (options, code) in refusedPolls {
            for partitionID: UInt32? in [1, nil] {
                await expectCode(code) {
                    _ = try await client.pollMessages(
                        streamID: 1, topicID: 2, partitionID: partitionID, consumer: .group(3), strategy: .next, count: 10, autoCommit: false,
                        options: options)
                }
            }
        }
        // A fetch of each readiness group replaces a deferred group poll that
        // names no partition.
        await expectCode(.invalidCommand) {
            _ = try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: nil, consumer: .group(3), strategy: .next, count: 10, autoCommit: false,
                options: Self.parkingOptions)
        }
        #expect(await server.requests.count == before)
        await client.shutdown()
    }

    /// The request timeout bounds the whole call, though the client allows
    /// each request longer. That includes the reconnect of a client that an
    /// outage left disconnected, which the call waits for first. A call the
    /// server would refuse fails before that reconnect.
    @Test func aDeferredPollEndsAReconnectAtItsRequestTimeout() async throws {
        let server = try await FakeVSRServer.started()
        let client = try await signedInClient(server, requestTimeout: Self.clientRequestTimeout)
        await server.stop()
        let poll = { (options: DeferredPollOptions) in
            _ = try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: 1, consumer: .consumer(5), strategy: .next, count: 10, autoCommit: false, options: options)
        }
        // The first poll finds the connection gone and gives up its reconnect
        // at its deadline, which leaves the client disconnected.
        await #expect(throws: IggyError.self) { try await poll(Self.shortOptions) }
        #expect(await eventually { await client.state == .disconnected })
        let elapsed = await ContinuousClock().measure {
            await expectCode(.transientNotAccepted) { try await poll(Self.shortOptions) }
        }
        #expect(elapsed < Self.clientRequestTimeout - Self.shortOptions.requestTimeout, "took \(elapsed)")
        await expectCode(.invalidMessagesCount) { try await poll(DeferredPollOptions(minCount: 11)) }
        await expectCode(.invalidCommand) {
            _ = try await client.fetchMessages(streamID: 1, topicID: 2, targets: [], count: 1, autoCommit: false)
        }
        await client.shutdown()
    }

    /// A rebalance on every attempt ends an immediate group poll empty, so
    /// its caller polls again.
    @Test func aGroupPollThatMeetsARebalanceOnEveryAttemptEndsEmpty() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        await server.respond { request in
            switch request.code.flatMap(CommandCode.init(rawValue:)) {
            case .syncConsumerGroup:
                return .ok(FakeVSRServer.assignmentBody(generation: 1, partitions: [0, 1, 2]))
            case .pollMessages:
                return .status(IggyErrorCode.consumerGroupPartitionNotOwned.rawValue)
            default:
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
        }
        let client = try await signedInClient(server)
        let polled = try await client.pollMessages(
            streamID: 1, topicID: 2, partitionID: nil, consumer: .group(3), strategy: .next, count: 10, autoCommit: true)
        #expect(polled.messages.isEmpty)
        #expect(await requests(server, .syncConsumerGroup).count == 3)
        await client.shutdown()
    }

    // MARK: Cancellation

    @Test func aCancelledRequestIsCancelledOnItsConnection() async throws {
        for code in [CommandCode.pollMessagesDeferred, .fetchMessages] {
            let server = try await FakeVSRServer.started()
            let parked = Locked(true)
            await server.respond { request in
                if request.code == code.rawValue, parked.exchange(false) {
                    return .stall
                }
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
            let client = try await signedInClient(server)
            let send = { @Sendable in
                switch code {
                case .fetchMessages:
                    _ = try await client.fetchMessages(
                        streamID: 1, topicID: 2, targets: [(1, .next)], count: 1, autoCommit: false, options: Self.parkingOptions)
                default:
                    _ = try await client.pollMessages(
                        streamID: 1, topicID: 2, partitionID: 1, strategy: .next, count: 1, autoCommit: false, options: Self.parkingOptions)
                }
            }
            let parkedRequest = Task { try await send() }
            #expect(await eventually { await requests(server, code).count == 1 })
            parkedRequest.cancel()
            await #expect(throws: CancellationError.self, "\(code)") { try await parkedRequest.value }
            #expect(await eventually { await requests(server, .cancelDeferredRequest).count == 1 }, "\(code)")
            let request = try #require(await requests(server, code).first)
            let cancellation = try #require(await requests(server, .cancelDeferredRequest).first)
            #expect(cancellation.connection == request.connection, "\(code)")
            #expect(cancellation.requestID == request.requestID, "\(code)")
            #expect(cancellation.clientID == request.clientID && cancellation.session == request.session, "\(code)")
            #expect(cancellation.operation == .nonReplicated, "\(code)")
            #expect(cancellation.payload.isEmpty && cancellation.context == .empty, "\(code)")

            try await send()
            let next = try #require(await requests(server, code).last)
            #expect(next.connection == request.connection, "\(code)")
            #expect(next.requestID > request.requestID, "\(code)")
            #expect(await server.connectionCount == 1, "\(code)")
            await client.shutdown()
            await server.stop()
        }
    }

    /// A committing request answers its cancellation once: with
    /// `transientNotAccepted` when the cancellation won and nothing was
    /// stored, with its messages when its read committed first. So its
    /// cancelled caller waits for that reply, gets the messages the server
    /// stored, and the connection stays in step.
    @Test(arguments: [CommandCode.pollMessagesDeferred, .fetchMessages])
    func aCancelledCommittingReadWaitsForItsOneReply(code: CommandCode) async throws {
        for cancellationWins in [true, false] {
            let server = try await FakeVSRServer.started()
            let cancelled = Locked(false)
            let answered = Locked(false)
            await server.respond { request in
                switch request.code {
                case CommandCode.cancelDeferredRequest.rawValue:
                    cancelled.withLock { $0 = true }
                    return .stall
                case code.rawValue where !answered.exchange(true):
                    _ = await eventually { cancelled.withLock { $0 } }
                    if cancellationWins {
                        return .status(IggyErrorCode.transientNotAccepted.rawValue)
                    }
                    if code == .fetchMessages {
                        return .ok(FakeVSRServer.fetchedBody([.init(partitionID: 1, offsets: [3])]))
                    }
                    return .ok(FakeVSRServer.polledBody(partitionID: 1, offsets: [3]))
                default:
                    return FakeVSRServer.defaultReply(request, address: server.address)
                }
            }
            let client = try await signedInClient(server)
            let read = { @Sendable () async throws -> [UInt64] in
                switch code {
                case .fetchMessages:
                    let sections = try await client.fetchMessages(
                        streamID: 1, topicID: 2, targets: [(1, .next)], count: 10, autoCommit: true, options: Self.parkingOptions)
                    return try sections.flatMap { try $0.decode().messages.map(\.offset) }
                default:
                    let polled = try await client.pollMessages(
                        streamID: 1, topicID: 2, partitionID: 1, strategy: .next, count: 10, autoCommit: true, options: Self.parkingOptions)
                    return polled.messages.map(\.offset)
                }
            }
            let cancelledRead = Task { try await read() }
            #expect(await eventually { await requests(server, code).count == 1 })
            cancelledRead.cancel()
            if cancellationWins {
                await #expect(throws: CancellationError.self, "\(code)") { try await cancelledRead.value }
            } else {
                #expect(try await cancelledRead.value == [3], "\(code)")
            }
            let request = try #require(await requests(server, code).first)
            let cancellation = try #require(await requests(server, .cancelDeferredRequest).first)
            #expect(cancellation.connection == request.connection && cancellation.requestID == request.requestID, "\(code)")

            _ = try await read()
            let next = try #require(await requests(server, code).last)
            #expect(next.connection == request.connection && next.requestID > request.requestID, "\(code)")
            await client.shutdown()
            await server.stop()
        }
    }

    /// The server can answer a poll before the cancellation reaches it. That
    /// reply does not answer the next request on the connection.
    @Test func aReplyToACancelledPollDoesNotAnswerTheNextOne() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let polls = Locked<UInt64>(0)
        await server.respond { request in
            guard request.code == CommandCode.pollMessagesDeferred.rawValue else {
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
            let poll = polls.withLock { polls in
                polls += 1
                return polls
            }
            // The first reply arrives while the second poll waits for its own.
            try? await Task.sleep(for: poll == 1 ? .milliseconds(300) : .milliseconds(600))
            return .ok(FakeVSRServer.polledBody(partitionID: 1, offsets: [poll]))
        }
        let client = try await signedInClient(server)
        let poll = { @Sendable in
            try await client.pollMessages(streamID: 1, topicID: 2, partitionID: 1, strategy: .next, count: 1, autoCommit: false, options: Self.parkingOptions)
        }
        let cancelled = Task { try await poll() }
        #expect(await eventually { polls.withLock { $0 } == 1 })
        cancelled.cancel()
        await #expect(throws: CancellationError.self) { try await cancelled.value }
        #expect(try await poll().messages.map(\.offset) == [2])
        let sent = await requests(server, .pollMessagesDeferred)
        #expect(Set(sent.map(\.connection)).count == 1)
        await client.shutdown()
    }

    /// A poll or fetch may have committed what it read before losing its
    /// reply, so it does not go again, and its partition takes no progress
    /// until the caller abandons it.
    @Test func aPollOrFetchThatLostItsReplyBlocksItsPartitionUntilAbandoned() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let dropped = Locked<Set<UInt32>>([])
        await server.respond { request in
            if let code = request.code, CommandCode.isDeferred(code), dropped.withLock({ $0.insert(code).inserted }) {
                return .close
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = try await signedInClient(server)
        let options = DeferredPollOptions(maxWait: .milliseconds(200), requestTimeout: .seconds(5))
        let lost = try await reportedError {
            _ = try await client.pollMessages(streamID: 1, topicID: 2, partitionID: 1, strategy: .next, count: 1, autoCommit: true, options: options)
        }
        #expect(lost.code == .fetchProgressUncertain)
        // The poll told the client that its connection closed.
        #expect(await client.state == .disconnected)
        let operation = try #require(lost.operationID)
        #expect(await requests(server, .pollMessagesDeferred).count == 1)
        // As in the other SDKs, the operation id is the request number of the
        // frame that lost its reply.
        #expect(operation == UInt128Value(try #require(await requests(server, .pollMessagesDeferred).first).requestID))

        let blocked = try await reportedError {
            _ = try await client.fetchMessages(streamID: 1, topicID: 2, targets: [(1, .next)], count: 1, autoCommit: true, options: options)
        }
        #expect(blocked.code == .partitionLaneBlocked && blocked.operationID == operation && blocked.partitionID == 1)
        await expectCode(.partitionLaneBlocked) {
            try await client.storeConsumerOffset(streamID: 1, topicID: 2, partitionID: 1, offset: 7)
        }
        #expect(await requests(server, .fetchMessages).isEmpty)
        #expect(await requests(server, .storeConsumerOffset).isEmpty)
        try client.abandonOperation(operation)
        await expectCode(.operationNotRetained) { try client.abandonOperation(operation) }

        let lostFetch = try await reportedError {
            _ = try await client.fetchMessages(streamID: 1, topicID: 2, targets: [(1, .next)], count: 1, autoCommit: true, options: options)
        }
        #expect(lostFetch.code == .fetchProgressUncertain && lostFetch.operationID != operation)
        #expect(await requests(server, .fetchMessages).count == 1)
        #expect(lostFetch.operationID == UInt128Value(try #require(await requests(server, .fetchMessages).first).requestID))
        try client.abandonOperation(try #require(lostFetch.operationID))
        try await client.storeConsumerOffset(streamID: 1, topicID: 2, partitionID: 1, offset: 7)
        _ = try await client.fetchMessages(streamID: 1, topicID: 2, targets: [(1, .next)], count: 1, autoCommit: true, options: options)
        await client.shutdown()
    }

    /// A disconnect by the caller ends a committing poll that waits with an
    /// unknown outcome, and its block outlives the session.
    @Test func aDisconnectEndsAWaitingCommittingPollAsUncertain() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let released = Locked(false)
        await server.respond { request in
            guard request.code == CommandCode.pollMessagesDeferred.rawValue else {
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
            while !released.withLock({ $0 }) {
                try? await Task.sleep(for: .milliseconds(10))
            }
            return .ok(FakeVSRServer.polledBody(partitionID: 1, offsets: []))
        }
        let client = try await signedInClient(server)
        let options = DeferredPollOptions(maxWait: .seconds(10), requestTimeout: .seconds(20))
        let poll = { @Sendable in
            _ = try await client.pollMessages(streamID: 1, topicID: 2, partitionID: 1, strategy: .next, count: 1, autoCommit: true, options: options)
        }
        let waiting = Task { try await poll() }
        #expect(await eventually { await requests(server, .pollMessagesDeferred).count == 1 })

        await client.disconnect()
        let lost = try await reportedError { try await promptEnd(of: waiting)?.get() }

        #expect(lost.code == .fetchProgressUncertain)
        try await client.connect()
        let blocked = try await reportedError { try await poll() }
        #expect(blocked.code == .partitionLaneBlocked && blocked.operationID == lost.operationID)
        released.withLock { $0 = true }
        try client.abandonOperation(try #require(lost.operationID))
        try await poll()
        await client.shutdown()
    }

    /// A committing poll answered after its caller signed in again may have
    /// stored a batch that the caller never gets, so it fails as uncertain.
    @Test func aCommittingPollAnsweredAfterTheCallerSignedInAgainIsUncertain() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let released = Locked(false)
        await server.respond { request in
            guard request.code == CommandCode.pollMessagesDeferred.rawValue else {
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
            while !released.withLock({ $0 }) {
                try? await Task.sleep(for: .milliseconds(10))
            }
            return .ok(FakeVSRServer.polledBody(partitionID: 1, offsets: [0]))
        }
        let client = try await signedInClient(server)
        let options = DeferredPollOptions(maxWait: .seconds(10), requestTimeout: .seconds(20))
        let waiting = Task {
            _ = try await client.pollMessages(streamID: 1, topicID: 2, partitionID: 1, strategy: .next, count: 1, autoCommit: true, options: options)
        }
        #expect(await eventually { await requests(server, .pollMessagesDeferred).count == 1 })
        _ = try await client.login(username: "iggy", password: "iggy")

        released.withLock { $0 = true }
        let lost = try await reportedError { try await waiting.value }

        #expect(lost.code == .fetchProgressUncertain && lost.operationID != nil)
        await client.shutdown()
    }

    @Test(arguments: [false, true])
    func aLateCommittingFetchOnlyBlocksPartitionsThatCouldHaveAdvanced(stored: Bool) async throws {
        let server = try await FakeVSRServer.started()
        let release = AsyncSemaphore(permits: 0)
        defer {
            release.release(1)
            Task { await server.stop() }
        }
        await server.respond { request in
            guard request.code == CommandCode.fetchMessages.rawValue else {
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
            _ = try? await release.acquire(1, deadline: .now + .seconds(10))
            return .ok(
                FakeVSRServer.fetchedBody([
                    .init(partitionID: 1, status: IggyErrorCode.notPrimary.rawValue),
                    .init(partitionID: 2, offsets: stored ? [0] : []),
                    .init(partitionID: 3, status: IggyErrorCode.historyUnavailable.rawValue),
                ]))
        }
        let client = try await signedInClient(server)
        defer { Task { await client.shutdown() } }
        let fetching = Task {
            try await client.fetchMessages(
                streamID: 1, topicID: 2, targets: [(1, .next), (2, .next), (3, .next)], count: 10, autoCommit: true, options: Self.parkingOptions)
        }
        try #require(await eventually { release.hasWaiters })
        _ = try await client.login(username: "iggy", password: "iggy")
        release.release(1)
        let failure = try await reportedError { _ = try await fetching.value }
        #expect(failure.code == (stored ? .fetchProgressUncertain : .unauthenticated))
        try await client.storeConsumerOffset(streamID: 1, topicID: 2, partitionID: 1, offset: 1)
        try await client.storeConsumerOffset(streamID: 1, topicID: 2, partitionID: 3, offset: 1)
        if stored {
            await expectCode(.partitionLaneBlocked) {
                try await client.storeConsumerOffset(streamID: 1, topicID: 2, partitionID: 2, offset: 1)
            }
        } else {
            try await client.storeConsumerOffset(streamID: 1, topicID: 2, partitionID: 2, offset: 1)
        }
    }

    /// A logout makes the server drop the reads that it holds on the
    /// connection. It answers only a committing one, as not accepted, so the
    /// client ends the others. Each ends as any call made before the logout.
    @Test func aLogoutEndsTheReadsThatTheServerHolds() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let loggedOut = Locked(false)
        await server.respond { request in
            if request.operation == .logout {
                loggedOut.withLock { $0 = true }
            }
            guard request.code == CommandCode.pollMessagesDeferred.rawValue, request.session == 1, !loggedOut.withLock({ $0 }) else {
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
            guard polledPartition(request) == 2 else {
                return .stall
            }
            _ = await eventually(timeout: .seconds(10)) { loggedOut.withLock { $0 } }
            return .status(IggyErrorCode.transientNotAccepted.rawValue)
        }
        let client = try await signedInClient(server)
        let poll = { @Sendable (partition: UInt32, commits: Bool) in
            _ = try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: partition, strategy: .next, count: 1, autoCommit: commits, options: Self.parkingOptions)
        }
        let reading = Task { try await poll(1, false) }
        let committing = Task { try await poll(2, true) }
        #expect(await eventually { await requests(server, .pollMessagesDeferred).count == 2 })

        try await client.logout()

        await expectPromptEnd(of: reading, .unauthenticated)
        await expectPromptEnd(of: committing, .unauthenticated)
        _ = try await client.login(username: "iggy", password: "iggy")
        try await poll(1, true)
        try await poll(2, true)
        #expect(await server.connectionCount == 1)
        await client.shutdown()
    }

    /// The server can refuse a read of the session that a logout ends before
    /// it answers the logout. That refusal is about the old session, so the
    /// connection stays, and the logout and a committing read still get their
    /// answers on it.
    @Test(arguments: [false, true])
    func aReadRefusedDuringALogoutLeavesTheConnection(clustered: Bool) async throws {
        let cluster = try await Cluster.started(primaries: clustered ? 1 : 0) { _ in clustered ? 1 : 0 }
        defer { Task { await cluster.stop() } }
        let primary = cluster.primaries.first ?? cluster.coordinator
        let loggingOut = Locked(false)
        let refused = Locked(false)
        for server in [cluster.coordinator] + cluster.primaries {
            await cluster.respond(on: server) { request in
                if request.operation == .logout {
                    loggingOut.withLock { $0 = true }
                } else if request.code == CommandCode.pollMessagesDeferred.rawValue {
                    _ = await eventually { loggingOut.withLock { $0 } }
                    if polledPartition(request) == 1 {
                        refused.withLock { $0 = true }
                        return .status(IggyErrorCode.staleClient.rawValue)
                    }
                } else {
                    return FakeVSRServer.defaultReply(request, address: server.address)
                }
                _ = await eventually { refused.withLock { $0 } }
                try? await Task.sleep(for: .milliseconds(100))
                return request.operation == .logout
                    ? FakeVSRServer.defaultReply(request, address: server.address) : .status(IggyErrorCode.transientNotAccepted.rawValue)
            }
        }
        let client = try await signedInClient(cluster.coordinator)
        let poll = { @Sendable (partition: UInt32, commits: Bool) in
            _ = try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: partition, strategy: .offset(0), count: 1, autoCommit: commits, options: Self.parkingOptions)
        }
        let reading = Task { try await poll(1, false) }
        let committing = Task { try await poll(2, true) }
        #expect(await eventually { await requests(primary, .pollMessagesDeferred).count == 2 })

        try await client.logout()

        await expectPromptEnd(of: reading, .unauthenticated)
        await expectPromptEnd(of: committing, .unauthenticated)
        #expect(await client.state == .connected)
        #expect(await primary.connectionCount == 1)
        #expect(await cluster.coordinator.requests.filter { $0.operation == .register }.count == 1)
        await client.shutdown()
    }

    /// A request waits for a lease within its own deadline, as one that
    /// never left the client. A fetch takes one lease for all its targets.
    @Test func atMostSixtyFourDeferredRequestsAreInFlight() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let stalled = Locked(0)
        await server.respond { request in
            if request.code == CommandCode.pollMessagesDeferred.rawValue || request.code == CommandCode.fetchMessages.rawValue {
                let count = stalled.withLock { stalled in
                    stalled += 1
                    return stalled
                }
                if count <= PollRouter.maxDeferredRequests {
                    return .stall
                }
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = try await signedInClient(server)
        let poll = { @Sendable (timeout: Duration) in
            try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: 1, strategy: .offset(0), count: 1, autoCommit: false,
                options: DeferredPollOptions(maxWait: .zero, requestTimeout: timeout))
        }
        let fetch = { @Sendable in
            _ = try await client.fetchMessages(
                streamID: 1, topicID: 2, targets: [(1, .offset(0)), (2, .offset(0))], count: 1, autoCommit: false,
                options: DeferredPollOptions(maxWait: .seconds(20), requestTimeout: .seconds(30)))
        }
        let parked = (0..<PollRouter.maxDeferredRequests).map { index in
            Task {
                if index.isMultiple(of: 2) {
                    try await fetch()
                } else {
                    _ = try await poll(.seconds(30))
                }
            }
        }
        #expect(await eventually(timeout: .seconds(10)) { stalled.withLock { $0 } == PollRouter.maxDeferredRequests })
        await expectCode(.transientNotAccepted) { _ = try await poll(.milliseconds(300)) }
        #expect(stalled.withLock { $0 } == PollRouter.maxDeferredRequests)

        parked[0].cancel()
        #expect(try await poll(.seconds(5)).messages.isEmpty)
        for request in parked {
            request.cancel()
        }
        for request in parked {
            _ = await request.result
        }
        #expect(await eventually { await requests(server, .cancelDeferredRequest).count == PollRouter.maxDeferredRequests })
        #expect(await server.connectionCount == 1)
        await client.shutdown()
    }

    /// In a cluster all requests to one primary share one connection, also
    /// while the server holds every deferred request that the client may have
    /// in flight. Another primary gets a connection of its own.
    @Test func theRequestsToAPrimaryShareOneConnection() async throws {
        let cluster = try await Cluster.started(primaries: 2)
        defer { Task { await cluster.stop() } }
        let (busy, other) = (cluster.primaries[0], cluster.primaries[1])
        await cluster.respond(on: busy) { request in
            request.code == CommandCode.fetchMessages.rawValue ? .stall : FakeVSRServer.defaultReply(request, address: busy.address)
        }
        let client = try await signedInClient(cluster.coordinator)
        let fetch = { @Sendable (partition: UInt32) in
            try await client.fetchMessages(
                streamID: 1, topicID: 2, targets: [(partition, .offset(0))], count: 1, autoCommit: false, options: Self.parkingOptions)
        }
        let parked = (0..<PollRouter.maxDeferredRequests).map { _ in Task { try await fetch(1) } }
        #expect(await eventually(timeout: .seconds(10)) { await requests(busy, .fetchMessages).count == PollRouter.maxDeferredRequests })

        try await client.storeConsumerOffset(streamID: 1, topicID: 2, partitionID: 1, offset: 4)
        _ = try await client.getConsumerOffset(streamID: 1, topicID: 2, partitionID: 1)
        #expect(await busy.connectionCount == 1)
        #expect(await requests(busy, .bindSession).count == 1)

        for request in parked {
            request.cancel()
        }
        for request in parked {
            _ = await request.result
        }
        #expect(await eventually { await requests(busy, .cancelDeferredRequest).count == PollRouter.maxDeferredRequests })
        #expect(try await fetch(2).isEmpty)
        #expect(await busy.openConnectionCount == 1)
        #expect(await other.connectionCount == 1)
        #expect(await cluster.coordinator.connectionCount == 1)
        await client.shutdown()
    }

    /// A refusal that a bind can lift binds the data connection again, also
    /// after a bind that the server refused. The poll that waits on the
    /// connection goes on.
    @Test func aDataConnectionBindsAgainUnderAWaitingPoll() async throws {
        let cluster = try await Cluster.started(primaries: 1) { _ in 1 }
        let primary = cluster.primaries[0]
        let reply = AsyncSemaphore(permits: 0)
        defer {
            reply.release(1)
            Task { await cluster.stop() }
        }
        let binds = Locked(0)
        await cluster.respond(on: primary) { request in
            let answer = FakeVSRServer.defaultReply(request, address: primary.address)
            let refusal = FakeVSRServer.Reply.status(IggyErrorCode.transientNotAccepted.rawValue)
            switch request.code.flatMap(CommandCode.init(rawValue:)) {
            case .bindSession:
                let bind = binds.withLock { binds in
                    binds += 1
                    return binds
                }
                return bind == 2 ? refusal : answer
            case .pollMessagesDeferred where polledPartition(request) == 1:
                _ = try? await reply.acquire(1)
                return .ok(FakeVSRServer.polledBody(partitionID: 1, offsets: [3]))
            case .pollMessagesDeferred:
                return binds.withLock { $0 } == 1 ? refusal : answer
            default:
                return answer
            }
        }
        let client = try await signedInClient(cluster.coordinator)
        let poll = { @Sendable (partition: UInt32) in
            try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: partition, strategy: .next, count: 1, autoCommit: true, options: Self.parkingOptions)
        }
        let waiting = Task { try await poll(1) }
        #expect(await eventually { await requests(primary, .pollMessagesDeferred).count == 1 })

        _ = try await poll(2)

        #expect(binds.withLock { $0 } == 3)
        reply.release(1)
        #expect(try await waiting.value.messages.map(\.offset) == [3])
        #expect(await primary.connectionCount == 1)
        await client.shutdown()
    }

    /// The server answers so once it attaches a data connection to no session
    /// any more. The client closes it and binds the session on the next one,
    /// where a poll that waited goes on.
    @Test(arguments: [IggyErrorCode.staleClient, .unauthenticated])
    func aRefusalThatDetachesADataConnectionReplacesIt(refusal: IggyErrorCode) async throws {
        let cluster = try await Cluster.started(primaries: 1) { _ in 1 }
        defer { Task { await cluster.stop() } }
        let primary = cluster.primaries[0]
        await cluster.respond(on: primary) { request in
            guard request.code == CommandCode.pollMessagesDeferred.rawValue, request.connection == 1 else {
                return FakeVSRServer.defaultReply(request, address: primary.address)
            }
            return polledPartition(request) == 1 ? .stall : .status(refusal.rawValue)
        }
        let client = try await signedInClient(cluster.coordinator)
        let poll = { @Sendable (partition: UInt32) in
            _ = try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: partition, strategy: .offset(0), count: 1, autoCommit: false, options: Self.parkingOptions)
        }
        let waiting = Task { try await poll(1) }
        #expect(await eventually { await requests(primary, .pollMessagesDeferred).count == 1 })

        if refusal == .staleClient {
            await expectCode(.staleClient) { try await poll(2) }
        } else {
            try await poll(2)
        }

        try await waiting.value
        #expect(await requests(primary, .bindSession).map(\.connection) == [1, 2])
        #expect(await eventually { await primary.openConnectionCount == 1 })
        #expect(await client.state == .authenticated)
        await client.shutdown()
    }

    @Test func aLostDataConnectionEndsOnlyItsProgressPolls() async throws {
        let cluster = try await Cluster.started(primaries: 1) { _ in 1 }
        defer { Task { await cluster.stop() } }
        let primary = cluster.primaries[0]
        await cluster.respond(on: primary) { request in
            request.code == CommandCode.pollMessagesDeferred.rawValue && request.connection == 1
                ? .stall : FakeVSRServer.defaultReply(request, address: primary.address)
        }
        let client = try await signedInClient(cluster.coordinator)
        let poll = { @Sendable (partition: UInt32, strategy: PollingStrategy, commits: Bool) in
            _ = try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: partition, strategy: strategy, count: 1, autoCommit: commits, options: Self.parkingOptions)
        }
        let reading = Task { try await poll(1, .offset(0), false) }
        let committing = Task { try await poll(2, .offset(0), true) }
        let next = Task { try await poll(3, .next, false) }
        #expect(await eventually { await requests(primary, .pollMessagesDeferred).count == 3 })

        await primary.closeAllConnections()

        await expectCode(.fetchProgressUncertain) { try await committing.value }
        await expectCode(.transientNotCommitted) { try await next.value }
        try await reading.value
        let polls = await requests(primary, .pollMessagesDeferred)
        #expect(polls.map(\.connection) == [1, 1, 1, 2])
        #expect(polls.last.map(polledPartition) == 1)
        #expect(await requests(primary, .bindSession).map(\.connection) == [1, 2])
        #expect(await cluster.coordinator.connectionCount == 1)
        await client.shutdown()
    }

    /// A fetch is sent again only when it reads no target from `next`. Another
    /// consumer can move the stored offset between the two attempts, and the
    /// second one would skip what the first one read.
    @Test(arguments: [false, true])
    func aLostConnectionEndsAFetchThatReadsATargetFromNext(clustered: Bool) async throws {
        let cluster = try await Cluster.started(primaries: clustered ? 1 : 0) { _ in clustered ? 1 : 0 }
        defer { Task { await cluster.stop() } }
        let primary = cluster.primaries.first ?? cluster.coordinator
        await cluster.respond(on: primary) { request in
            request.code == CommandCode.fetchMessages.rawValue && request.connection == 1
                ? .stall : FakeVSRServer.defaultReply(request, address: primary.address)
        }
        let client = try await signedInClient(cluster.coordinator)
        let fetch = { @Sendable (targets: [(partitionID: UInt32, strategy: PollingStrategy)]) in
            _ = try await client.fetchMessages(streamID: 1, topicID: 2, targets: targets, count: 1, autoCommit: false, options: Self.parkingOptions)
        }
        let reading = Task { try await fetch([(1, .offset(0)), (2, .offset(0))]) }
        let next = Task { try await fetch([(3, .offset(0)), (4, .next)]) }
        #expect(await eventually { await requests(primary, .fetchMessages).count == 2 })

        await primary.closeAllConnections()

        await expectCode(.transientNotCommitted) { try await next.value }
        try await reading.value
        #expect(await requests(primary, .fetchMessages).map(\.connection) == [1, 1, 2])
        await client.shutdown()
    }

    /// The requests that need a connection open it once. One that waits for
    /// the dial of another still ends at its own request timeout.
    @Test func aDialThatIsHeldDoesNotHoldAnotherPollPastItsTimeout() async throws {
        let cluster = try await Cluster.started(primaries: 1)
        defer { Task { await cluster.stop() } }
        let primary = cluster.primaries[0]
        let connector = HoldingConnector(slow: try Endpoint(parsing: primary.address))
        let client = try await signedInClient(cluster.coordinator, connector: connector)
        let poll = { @Sendable (timeout: Duration) in
            _ = try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: 1, strategy: .offset(0), count: 1, autoCommit: false,
                options: DeferredPollOptions(maxWait: .zero, requestTimeout: timeout))
        }
        let dialing = (0..<5).map { _ in Task { try await poll(.seconds(20)) } }
        #expect(await eventually { connector.dials.withLock { $0 } == 1 })

        let elapsed = await ContinuousClock().measure {
            await expectCode(.transientNotAccepted) { try await poll(.milliseconds(300)) }
        }
        #expect(elapsed < .seconds(5), "took \(elapsed)")
        connector.released.withLock { $0 = true }
        for waiting in dialing {
            try await waiting.value
        }
        #expect(connector.dials.withLock { $0 } == 1)
        #expect(await requests(primary, .bindSession).count == 1)
        #expect(await requests(primary, .pollMessagesDeferred).count == dialing.count)
        await client.shutdown()
    }

    /// The caller of a disconnect waits for no read that the server holds,
    /// wherever it is held, and a write in flight still gets its reply.
    @Test func aDisconnectEndsTheReadsOfAClusterAndWaitsForAWrite() async throws {
        let cluster = try await Cluster.started(primaries: 1)
        defer { Task { await cluster.stop() } }
        let primary = cluster.primaries[0]
        await cluster.respond(on: primary) { request in
            request.code == CommandCode.pollMessagesDeferred.rawValue ? .stall : FakeVSRServer.defaultReply(request, address: primary.address)
        }
        let released = Locked(false)
        await cluster.respond(on: cluster.coordinator) { request in
            while request.operation == .deleteStream, !released.withLock({ $0 }) {
                try? await Task.sleep(for: .milliseconds(5))
            }
            return FakeVSRServer.defaultReply(request, address: cluster.coordinator.address)
        }
        let client = try await signedInClient(cluster.coordinator)
        let poll = { @Sendable (commits: Bool) in
            _ = try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: 1, strategy: .offset(0), count: 1, autoCommit: commits, options: Self.parkingOptions)
        }
        let reading = Task { try await poll(false) }
        let committing = Task { try await poll(true) }
        #expect(await eventually { await requests(primary, .pollMessagesDeferred).count == 2 })
        let writing = Task { try await client.deleteStream(1) }
        #expect(await eventually { await cluster.coordinator.requests.contains { $0.operation == .deleteStream } })

        let disconnecting = Task { await client.disconnect() }

        await expectPromptEnd(of: reading, .unauthenticated)
        await expectPromptEnd(of: committing, .fetchProgressUncertain)
        #expect(await cluster.coordinator.openConnectionCount == 1)
        released.withLock { $0 = true }
        try await writing.value
        await disconnecting.value
        #expect(await eventually { await primary.openConnectionCount + cluster.coordinator.openConnectionCount == 0 })
        await client.shutdown()
    }

    /// The connection of a read that the server holds can go on after a
    /// disconnect until another request on it has its reply. The disconnect
    /// cancels the read on the server at once, so the read cannot store an
    /// offset after the disconnect returns.
    @Test(arguments: [(false, false), (true, false), (true, true)])
    func aDisconnectCancelsTheReadsThatTheServerHoldsBeforeTheirConnectionEnds(clustered: Bool, retired: Bool) async throws {
        let cluster = try await Cluster.started(primaries: clustered ? 1 : 0) { _ in clustered ? 1 : 0 }
        defer { Task { await cluster.stop() } }
        let primary = cluster.primaries.first ?? cluster.coordinator
        let released = Locked(false)
        await cluster.respond(on: primary) { request in
            switch request.code.flatMap(CommandCode.init(rawValue:)) {
            case .pollMessagesDeferred, .cancelDeferredRequest:
                return .stall
            case .getConsumerOffset:
                while !released.withLock({ $0 }) {
                    try? await Task.sleep(for: .milliseconds(5))
                }
                return FakeVSRServer.defaultReply(request, address: primary.address)
            default:
                return FakeVSRServer.defaultReply(request, address: primary.address)
            }
        }
        let client = try await signedInClient(cluster.coordinator)
        let committing = Task {
            _ = try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: 1, strategy: .next, count: 1, autoCommit: true, options: Self.parkingOptions)
        }
        #expect(await eventually { await requests(primary, .pollMessagesDeferred).count == 1 })
        let reading = Task { _ = try await client.getConsumerOffset(streamID: 1, topicID: 2, partitionID: 2) }
        #expect(await eventually { await requests(primary, .getConsumerOffset).count == 1 })

        if retired {
            let roster = FakeVSRServer.rosterBody([cluster.coordinator.address])
            client.core.pollRouter.learnRoster(try Responses.clusterMetadata(roster[...]))
        }
        let disconnecting = Task { await client.disconnect() }

        let poll = try #require(await requests(primary, .pollMessagesDeferred).first)
        #expect(await eventually { await requests(primary, .cancelDeferredRequest).map(\.requestID) == [poll.requestID] })
        #expect(await requests(primary, .cancelDeferredRequest).first?.connection == poll.connection)
        await expectPromptEnd(of: committing, .fetchProgressUncertain)
        released.withLock { $0 = true }
        _ = await reading.result
        await disconnecting.value
        #expect(await eventually { await primary.openConnectionCount + cluster.coordinator.openConnectionCount == 0 })
        await client.shutdown()
    }

    /// An eviction that ends the session or the binding of a connection
    /// reaches every read that the server holds there, though no read causes
    /// one. A committing read may have stored its offset before, so it ends
    /// as uncertain, and a read from `next` does not go again, as on a lost
    /// connection. Any other read goes again on the next connection.
    @Test(arguments: [false, true], FakeVSRServer.sessionEndingEvictions)
    func anEvictionEndsTheReadsThatWaitOnTheConnectionAsLost(clustered: Bool, reason: VSRFrame.EvictionReason) async throws {
        let cluster = try await Cluster.started(primaries: clustered ? 1 : 0) { _ in clustered ? 1 : 0 }
        defer { Task { await cluster.stop() } }
        let primary = cluster.primaries.first ?? cluster.coordinator
        let evicted = Locked(false)
        await cluster.respond(on: primary) { request in
            switch request.code.flatMap(CommandCode.init(rawValue:)) {
            case .pollMessagesDeferred where !evicted.withLock({ $0 }):
                return .stall
            case .getConsumerOffset where !evicted.exchange(true):
                return .eviction(reason)
            default:
                return FakeVSRServer.defaultReply(request, address: primary.address)
            }
        }
        let client = try await signedInClient(cluster.coordinator)
        let poll = { @Sendable (partition: UInt32, strategy: PollingStrategy, commits: Bool) in
            _ = try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: partition, strategy: strategy, count: 1, autoCommit: commits, options: Self.parkingOptions)
        }
        let committing = Task { try await poll(1, .offset(0), true) }
        let next = Task { try await poll(2, .next, false) }
        let reading = Task { try await poll(3, .offset(0), false) }
        #expect(await eventually { await requests(primary, .pollMessagesDeferred).count == 3 })

        _ = try? await client.getConsumerOffset(streamID: 1, topicID: 2, partitionID: 4)

        await expectPromptEnd(of: committing, .fetchProgressUncertain)
        await expectPromptEnd(of: next, .transientNotCommitted)
        try await reading.value
        #expect(await requests(primary, .pollMessagesDeferred).map(polledPartition).sorted() == [1, 2, 3, 3])
        await client.shutdown()
    }

    /// Without automatic reconnection the client dials no connection in place
    /// of a lost one, as a link of the Rust SDK stays down then, also not for
    /// a read that goes again. A request to that primary is refused until its
    /// deadline, and the next connect of the caller dials it again.
    @Test func aLostDataConnectionIsNotReplacedWithoutReconnection() async throws {
        let cluster = try await Cluster.started(primaries: 1) { _ in 1 }
        defer { Task { await cluster.stop() } }
        let primary = cluster.primaries[0]
        await cluster.respond(on: primary) { request in
            request.code == CommandCode.pollMessagesDeferred.rawValue && request.connection == 1
                ? .stall : FakeVSRServer.defaultReply(request, address: primary.address)
        }
        let client = try await signedInClient(cluster.coordinator, reconnection: false)
        let poll = { @Sendable in
            _ = try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: 1, strategy: .offset(0), count: 1, autoCommit: false, options: Self.shortOptions)
        }
        let reading = Task { try await poll() }
        #expect(await eventually { await requests(primary, .pollMessagesDeferred).count == 1 })

        await primary.closeAllConnections()

        await expectCode(.transientNotAccepted) { try await reading.value }
        #expect(await primary.connectionCount == 1)
        #expect(await client.state == .authenticated)
        try await client.connect()
        try await poll()
        #expect(await requests(primary, .pollMessagesDeferred).map(\.connection) == [1, 2])
        #expect(await primary.connectionCount == 2)
        await client.shutdown()
    }

    /// A shutdown also ends a request that the server keeps refusing.
    @Test(arguments: [false, true])
    func aShutdownEndsTheReadsThatTheServerHolds(clustered: Bool) async throws {
        let cluster = try await Cluster.started(primaries: clustered ? 1 : 0) { _ in clustered ? 1 : 0 }
        defer { Task { await cluster.stop() } }
        let primary = cluster.primaries.first ?? cluster.coordinator
        let refusedStore = Locked(false)
        await cluster.respond(on: primary) { request in
            switch request.code.flatMap(CommandCode.init(rawValue:)) {
            case .pollMessagesDeferred: .stall
            case .storeConsumerOffset where !clustered && refusedStore.exchange(true): .stall
            case .storeConsumerOffset: .status(IggyErrorCode.transientNotAccepted.rawValue)
            default: FakeVSRServer.defaultReply(request, address: primary.address)
            }
        }
        let client = try await signedInClient(cluster.coordinator)
        let poll = { @Sendable (commits: Bool) in
            _ = try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: 1, strategy: .offset(0), count: 1, autoCommit: commits, options: Self.parkingOptions)
        }
        let reading = Task { try await poll(false) }
        let committing = Task { try await poll(true) }
        #expect(await eventually { await requests(primary, .pollMessagesDeferred).count == 2 })
        let storing = Task { try await client.storeConsumerOffset(streamID: 1, topicID: 2, partitionID: 2, offset: 4) }
        #expect(await eventually { await requests(primary, .storeConsumerOffset).count >= 2 })

        await client.shutdown()

        await expectPromptEnd(of: reading, .clientShutdown)
        await expectPromptEnd(of: committing, .fetchProgressUncertain)
        await expectPromptEnd(of: storing, clustered ? .clientShutdown : .transientNotCommitted)
        #expect(await eventually { await primary.openConnectionCount == 0 })
    }

    // MARK: Fetches

    @Test(arguments: [false, true], [false, true])
    func progressFetchesOrderEveryTargetAcrossAliasesAndRequestForms(raw: Bool, autoCommit: Bool) async throws {
        let server = try await FakeVSRServer.started()
        let reply = AsyncSemaphore(permits: 0)
        defer {
            reply.release(1)
            Task { await server.stop() }
        }
        let first = Locked(true)
        await server.respond { request in
            if request.code == CommandCode.fetchMessages.rawValue, first.exchange(false) {
                _ = try? await reply.acquire(1)
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = try await signedInClient(server)
        let parked = Task {
            let strategy: PollingStrategy = autoCommit ? .offset(0) : .next
            if raw {
                let payload = try Requests.fetchMessages(
                    consumer: .default, streamID: 1, topicID: 2,
                    targets: [2, 1].map { .init(partitionID: $0, strategy: strategy, maxBytes: Self.parkingOptions.maxBytes, fence: .empty) },
                    count: 10, autoCommit: autoCommit, options: Self.parkingOptions)
                _ = try await client.sendRawRequest(code: CommandCode.fetchMessages.rawValue, payload: payload)
            } else {
                _ = try await client.fetchMessages(
                    streamID: 1, topicID: 2, targets: [(2, strategy), (1, strategy)], count: 10, autoCommit: autoCommit, options: Self.parkingOptions)
            }
        }
        defer { parked.cancel() }
        #expect(await eventually { await requests(server, .fetchMessages).count == 1 })
        let sent = try #require(await requests(server, .fetchMessages).first)
        #expect(try sent.fetch.targets.allSatisfy { $0.incarnation == FakeVSRServer.routeContext.incarnation })

        let started = AsyncSemaphore(permits: 0)
        let operations: [@Sendable () async throws -> Void] = [
            {
                try await client.storeConsumerOffset(streamID: "stream", topicID: "topic", partitionID: 1, offset: 7)
            },
            {
                let payload = try Requests.deleteConsumerOffset(consumer: .default, streamID: 1, topicID: 2, partitionID: 1, ack: .quorum)
                _ = try await client.sendRawRequest(code: CommandCode.deleteConsumerOffset.rawValue, payload: payload)
            },
            {
                let payload = try Requests.pollMessages(
                    consumer: .default, streamID: 1, topicID: 2, partitionID: 1, strategy: .next, count: 1, autoCommit: false)
                _ = try await client.sendRawRequest(code: CommandCode.pollMessages.rawValue, payload: payload)
            },
            {
                _ = try await client.pollMessages(
                    streamID: "stream", topicID: "topic", partitionID: 1, strategy: .offset(0), count: 1, autoCommit: true, options: Self.parkingOptions)
            },
            {
                _ = try await client.fetchMessages(
                    streamID: 1, topicID: 2, targets: [(1, .next), (2, .next)], count: 1, autoCommit: false, options: Self.parkingOptions)
            },
        ]
        let waiting = operations.map { operation in
            Task {
                started.release(1)
                try await operation()
            }
        }
        defer { waiting.forEach { $0.cancel() } }
        #expect(try await started.acquire(waiting.count, deadline: .now + .seconds(2)))
        _ = try await client.getConsumerOffset(streamID: 1, topicID: 2, partitionID: 1)
        _ = try await client.pollMessages(streamID: 1, topicID: 2, partitionID: 1, strategy: .offset(0), count: 1, autoCommit: false)
        _ = try await client.fetchMessages(streamID: 1, topicID: 2, targets: [(1, .offset(0))], count: 1, autoCommit: false, options: Self.parkingOptions)
        try await client.storeConsumerOffset(streamID: 1, topicID: 2, partitionID: 3, offset: 4)
        try await client.sendBatch(streamID: 1, topicID: 2, partitioning: .partition(1), messages: ["independent"])
        try await Task.sleep(for: .milliseconds(100))
        #expect(await requests(server, .fetchMessages).count == 2)
        #expect(await requests(server, .storeConsumerOffset).map(polledPartition) == [3])
        #expect(await requests(server, .deleteConsumerOffset).isEmpty)
        #expect(await requests(server, .pollMessages).count == 1)
        #expect(await requests(server, .pollMessagesDeferred).isEmpty)

        reply.release(1)
        try await parked.value
        for operation in waiting {
            try await operation.value
        }
        #expect(await requests(server, .fetchMessages).count == 3)
        #expect(await requests(server, .storeConsumerOffset).count == 2)
        #expect(await requests(server, .deleteConsumerOffset).count == 1)
        #expect(await requests(server, .pollMessages).count == 2)
        #expect(await requests(server, .pollMessagesDeferred).count == 1)
        await client.shutdown()
    }

    @Test(arguments: [false, true])
    func aPartlyAcquiredProgressRequestReleasesItsEarlierTargets(cancelled: Bool) async throws {
        let router = PollRouter(fence: 1)
        let first = PollRouter.ProgressKey(partitionID: 1, incarnation: 1)
        let second = PollRouter.ProgressKey(partitionID: 2, incarnation: 1)
        let entered = AsyncSemaphore(permits: 0)
        let release = AsyncSemaphore(permits: 0)
        let holder = Task {
            try await router.withProgress([second], deadline: .now + .seconds(5)) {
                entered.release(1)
                _ = try await release.acquire(1)
            }
        }
        defer {
            release.release(1)
            holder.cancel()
        }
        #expect(try await entered.acquire(1, deadline: .now + .seconds(1)))
        let called = Locked(false)
        let waiter = Task {
            try await router.withProgress([second, first, first], deadline: .now + .seconds(1)) {
                called.exchange(true)
            }
        }
        defer { waiter.cancel() }
        #expect(
            await eventually(timeout: .milliseconds(500)) {
                do {
                    try await router.withProgress([first], deadline: .now + .milliseconds(50)) {}
                    return false
                } catch let error as IggyError {
                    return error.code == .transientNotAccepted
                } catch {
                    return false
                }
            })
        if cancelled {
            waiter.cancel()
            await #expect(throws: CancellationError.self) { try await waiter.value }
        } else {
            await expectCode(.transientNotAccepted) { _ = try await waiter.value }
        }
        #expect(!called.withLock { $0 })
        try await router.withProgress([first], deadline: .now + .seconds(1)) {}
        // A recreated partition is independent of the still-held old history.
        try await router.withProgress([.init(partitionID: 2, incarnation: 2)], deadline: .now + .seconds(1)) {}
        release.release(1)
        try await holder.value
        try await router.withProgress([second, first], deadline: .now + .seconds(1)) {}
        await expectCode(.transientNotAccepted) {
            try await router.withProgress([.init(partitionID: 1, incarnation: 0)], deadline: .now + .seconds(1)) {}
        }
        await expectCode(.transientNotAccepted) {
            try await router.withProgress(
                (0...PollRouter.maxProgressLanes).map { .init(partitionID: UInt32($0), incarnation: 1) }, deadline: .now + .seconds(1)
            ) {}
        }
        try await router.withProgress([first], deadline: .now + .seconds(1)) {}
    }

    @Test(arguments: [false, true])
    func aCommittingFetchCanBeCancelledOrExpireWhileWaitingForProgress(cancelled: Bool) async throws {
        let server = try await FakeVSRServer.started()
        let reply = AsyncSemaphore(permits: 0)
        defer {
            reply.release(1)
            Task { await server.stop() }
        }
        let first = Locked(true)
        await server.respond { request in
            if request.code == CommandCode.fetchMessages.rawValue, first.exchange(false) {
                _ = try? await reply.acquire(1)
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = try await signedInClient(server)
        let parked = Task {
            try await client.fetchMessages(
                streamID: 1, topicID: 2, targets: [(2, .next)], count: 1, autoCommit: true, options: Self.parkingOptions)
        }
        defer { parked.cancel() }
        #expect(await eventually { await requests(server, .fetchMessages).count == 1 })
        let waiter = Task {
            try await client.fetchMessages(
                streamID: 1, topicID: 2, targets: [(1, .next), (2, .next)], count: 1, autoCommit: true,
                options: DeferredPollOptions(maxWait: .zero, requestTimeout: .seconds(2)))
        }
        defer { waiter.cancel() }
        if cancelled {
            try await Task.sleep(for: .milliseconds(100))
            waiter.cancel()
            await #expect(throws: CancellationError.self) { try await waiter.value }
        } else {
            await expectCode(.transientNotAccepted) { _ = try await waiter.value }
        }
        #expect(await requests(server, .fetchMessages).count == 1)
        #expect(await requests(server, .cancelDeferredRequest).isEmpty)
        // The waiting fetch released partition1 before partition2 replied.
        try await client.storeConsumerOffset(streamID: 1, topicID: 2, partitionID: 1, offset: 9)
        reply.release(1)
        _ = try await parked.value
        try await client.deleteConsumerOffset(streamID: 1, topicID: 2, partitionID: 2)
        await client.shutdown()
    }

    /// A fetch goes over the connection of the client with what is left of
    /// its options. Each target carries its own fence, from the context of its
    /// start point or the incarnation of its route. The header names only the
    /// metadata watermark of the session, which is older than the route here.
    @Test func aFetchFencesEachTargetAndCarriesTheMetadataWatermark() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let commit: UInt64 = 5
        await server.respond { request in
            if request.operation == .deleteStream {
                return .committed([], commit: commit)
            }
            guard request.code == CommandCode.fetchMessages.rawValue else {
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
            return .ok(
                FakeVSRServer.fetchedBody([.init(partitionID: 2, offsets: [5, 6]), .init(partitionID: 1, status: IggyErrorCode.notPrimary.rawValue)]))
        }
        let client = try await signedInClient(server)
        try await client.deleteStream(1)
        #expect(await client.core.metadataWatermark == commit)
        let carried = PartitionContext(incarnation: 4, ownerGeneration: 2, metadataOp: 1)
        let unfenced = PartitionContext(incarnation: 0, ownerGeneration: 6, metadataOp: 0)
        let options = DeferredPollOptions(maxWait: .milliseconds(500), minCount: 2, maxBytes: 4096, requestTimeout: .seconds(3))
        let sections = try await client.fetchMessages(
            streamID: 1, topicID: 2,
            targets: [
                (2, PollingStrategy(kind: .offset, value: 5, context: carried)), (1, .next), (3, PollingStrategy(kind: .offset, value: 9, context: unfenced)),
            ], consumer: .group(3),
            count: 10, autoCommit: true, options: options)
        #expect(sections.map(\.partitionID) == [2, 1])
        #expect(try sections[0].decode().messages.map(\.offset) == [5, 6])
        #expect(sections[0].nextOffset == 7)
        #expect(sections[1].error == IggyError(.notPrimary))

        let request = try #require(await requests(server, .fetchMessages).first)
        #expect(request.context == PartitionContext(incarnation: 0, ownerGeneration: 0, metadataOp: commit))
        #expect(request.operation == .nonReplicated)
        let fetch = try request.fetch
        let route = FakeVSRServer.routeContext
        #expect(
            fetch.targets == [
                .init(partitionID: 2, kind: .offset, value: 5, maxBytes: 4096, incarnation: 4, ownerGeneration: 2),
                .init(partitionID: 1, kind: .next, value: 0, maxBytes: 4096, incarnation: route.incarnation, ownerGeneration: 0),
                .init(partitionID: 3, kind: .offset, value: 9, maxBytes: 4096, incarnation: route.incarnation, ownerGeneration: 6),
            ])
        #expect(fetch.count == 10 && fetch.minCount == 2 && fetch.maxBytes == 4096 && fetch.autoCommit)
        // The time the call spent before the attempt comes off both.
        #expect(fetch.wait <= 500_000)
        #expect(fetch.timeout <= 3_000_000)
        #expect(fetch.timeout >= fetch.wait + 1_000_000)
        #expect(await server.connectionCount == 1)
        await client.shutdown()
    }

    /// A sync reply names the commit its node read the assignment at, which
    /// covers the handovers that installed the owners. A sync that finds a new
    /// assignment raises the watermark of the next fetch to that commit. One
    /// that finds the same assignment again raises nothing, even at a newer
    /// commit.
    @Test func aSyncRaisesTheFetchWatermarkOnlyWhenTheAssignmentChanges() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        // Both stay below the op of the route, so a raise shows in the header instead of refusing the route.
        let commits: [UInt64] = [5, 8]
        let syncs = Locked(0)
        await server.respond { request in
            guard request.code == CommandCode.syncConsumerGroup.rawValue else {
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
            let sync = syncs.withLock { count in
                count += 1
                return count
            }
            return .committed(FakeVSRServer.assignmentBody(generation: 1, partitions: [1]), commit: commits[min(sync, commits.count) - 1])
        }
        let client = try await signedInClient(server)
        for _ in commits {
            try await client.syncGroupAssignment(streamID: 1, topicID: 2, groupID: 3, lineage: nil)
            _ = try await client.fetchMessages(streamID: 1, topicID: 2, targets: [(1, .offset(0))], consumer: .group(3), count: 1, autoCommit: false)
        }
        #expect(await requests(server, .syncConsumerGroup).count == commits.count)
        #expect(await requests(server, .fetchMessages).map(\.context.metadataOp) == [commits[0], commits[0]])
        await client.shutdown()
    }

    /// A fetch keeps the reply margin without a wait too, which a deferred
    /// poll does not need.
    @Test func fetchesTheServerWouldRefuseFailBeforeAnythingIsSent() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let client = try await signedInClient(server)
        let before = await server.requests.count
        let next: [(partitionID: UInt32, strategy: PollingStrategy)] = [(1, .next)]
        let noMargin = DeferredPollOptions(maxWait: .zero, requestTimeout: .milliseconds(999))
        let refused: [(targets: [(partitionID: UInt32, strategy: PollingStrategy)], count: UInt32, options: DeferredPollOptions, code: IggyErrorCode)] =
            [
                ([], 10, Self.parkingOptions, .invalidCommand), ([(1, .next), (1, .offset(3))], 10, Self.parkingOptions, .invalidCommand),
                ((0..<1001).map { ($0, .next) }, 10, Self.parkingOptions, .invalidCommand), ([(1, .first)], 10, Self.parkingOptions, .invalidCommand),
                ([(1, .last)], 10, Self.parkingOptions, .invalidCommand),
                ([(1, .timestamp(IggyTimestamp(microseconds: 1)))], 10, Self.parkingOptions, .invalidCommand),
                (next, 0, Self.parkingOptions, .invalidMessagesCount), (next, 10, DeferredPollOptions(minCount: 11), .invalidMessagesCount),
                (next, 10, DeferredPollOptions(maxBytes: 343), .invalidSizeBytes), (next, 10, DeferredPollOptions(maxWait: .seconds(11)), .invalidCommand),
                (next, 10, noMargin, .invalidCommand),
                (next, 10, DeferredPollOptions(maxWait: .zero, requestTimeout: .seconds(1)), .invalidCommand),
                (next, 10, DeferredPollOptions(maxWait: .zero, requestTimeout: .seconds(1) + .nanoseconds(999)), .invalidCommand),
            ]
        for scenario in refused {
            await expectCode(scenario.code) {
                _ = try await client.fetchMessages(
                    streamID: 1, topicID: 2, targets: scenario.targets, count: scenario.count, autoCommit: false, options: scenario.options)
            }
        }
        let exactlyOneSecond = DeferredPollOptions(maxWait: .zero, requestTimeout: .seconds(1))
        let raw = try Requests.fetchMessages(
            consumer: .default, streamID: 1, topicID: 2,
            targets: [.init(partitionID: 1, strategy: .next, maxBytes: exactlyOneSecond.maxBytes, fence: .empty)],
            count: 10, autoCommit: false, options: exactlyOneSecond)
        await expectCode(.invalidCommand) { _ = try await client.sendRawRequest(code: CommandCode.fetchMessages.rawValue, payload: raw) }
        #expect(await server.requests.count == before)
        _ = try await client.pollMessages(streamID: 1, topicID: 2, partitionID: 1, strategy: .next, count: 10, autoCommit: false, options: noMargin)
        await client.shutdown()
    }

    @Test func aFetchNeedsItsReplyMarginAfterRouting() async throws {
        for routingDelay in [Duration.milliseconds(100), .milliseconds(1100)] {
            let server = try await FakeVSRServer.started()
            let delayed = Locked(false)
            await server.respond { request in
                if request.code == CommandCode.getPartitionRoute.rawValue, !delayed.exchange(true) {
                    try? await Task.sleep(for: routingDelay)
                }
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
            let client = try await signedInClient(server)
            let options = DeferredPollOptions(maxWait: .zero, requestTimeout: .seconds(2))
            let fetch = {
                try await client.fetchMessages(streamID: 1, topicID: 2, targets: [(1, .next)], count: 10, autoCommit: false, options: options)
            }
            if routingDelay < .seconds(1) {
                #expect(try await fetch().isEmpty)
                let request = try #require(await requests(server, .fetchMessages).first)
                let budget = try request.fetch
                #expect(budget.wait == 0)
                #expect(budget.timeout >= DeferredPollOptions.replyMarginMicroseconds && budget.timeout < 2_000_000)
            } else {
                await expectCode(.transientNotAccepted) { _ = try await fetch() }
                #expect(await requests(server, .fetchMessages).isEmpty)
                #expect(await requests(server, .getPartitionRoute).count == 1, "the fetch was routed again with less than its reply margin left")
            }
            #expect(delayed.withLock { $0 })
            await client.shutdown()
            await server.stop()
        }
    }

    /// A refused read looks its route up again. A lookup without a reply must
    /// not replace the refusal, and none starts within the reply margin.
    @Test(arguments: [CommandCode.pollMessagesDeferred, .fetchMessages], [false, true])
    func aRefusedReadKeepsItsRefusalWhenItsNextLookupGetsNoReply(code: CommandCode, refusedInItsReplyMargin: Bool) async throws {
        let server = try await FakeVSRServer.started()
        let routed = Locked(false)
        await server.respond { request in
            if request.code == CommandCode.getPartitionRoute.rawValue, routed.exchange(true) {
                try? await Task.sleep(for: .seconds(3))
            }
            guard request.code == code.rawValue else {
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
            if refusedInItsReplyMargin {
                try? await Task.sleep(for: .milliseconds(1500))
            }
            return .status(IggyErrorCode.deferredPollCapacityExceeded.rawValue)
        }
        let client = try await signedInClient(server)
        await expectCode(.deferredPollCapacityExceeded) {
            try await Self.read(client, by: code, options: DeferredPollOptions(maxWait: .zero, requestTimeout: .seconds(2)))
        }
        #expect(await requests(server, code).count == 1)
        #expect(await requests(server, .getPartitionRoute).count == (refusedInItsReplyMargin ? 1 : 2))
        await client.shutdown()
        await server.stop()
    }

    /// A refused read whose next lookup loses its connection goes on.
    @Test(arguments: [CommandCode.pollMessagesDeferred, .fetchMessages])
    func aRefusedReadGoesAgainAfterItsNextLookupLostTheConnection(code: CommandCode) async throws {
        let server = try await FakeVSRServer.started()
        let refused = Locked(false)
        let lost = Locked(0)
        await server.respond { request in
            if request.code == code.rawValue, !refused.exchange(true) {
                return .status(IggyErrorCode.deferredPollCapacityExceeded.rawValue)
            }
            // The client repeats a lost lookup once by itself.
            if request.code == CommandCode.getPartitionRoute.rawValue, refused.withLock({ $0 }) {
                let lookup = lost.withLock { count in
                    count += 1
                    return count
                }
                if lookup <= 2 {
                    return .close
                }
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = try await signedInClient(server)
        try await Self.read(client, by: code, options: DeferredPollOptions(maxWait: .zero, requestTimeout: .seconds(10)))
        #expect(await requests(server, code).count == 2)
        #expect(lost.withLock { $0 } == 3)
        await client.shutdown()
        await server.stop()
    }

    /// A reply larger than a frame fails the connection that reads it, so the
    /// limit of a fetch and of each target leaves room for its section table.
    @Test func aFetchLeavesRoomInItsReplyFrameForTheSectionTable() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let client = try await signedInClient(server)
        _ = try await client.fetchMessages(
            streamID: 1, topicID: 2, targets: [(1, .next), (2, .offset(3))], count: 10, autoCommit: false,
            options: DeferredPollOptions(maxWait: .zero, maxBytes: .max, requestTimeout: .seconds(5)))
        let request = try #require(await requests(server, .fetchMessages).first)
        let fetch = try request.fetch
        let limit = DeferredPollOptions.maxReplyBytes - UInt32(Responses.fetchHeadSize(2))
        #expect(fetch.maxBytes == limit)
        #expect(fetch.targets.map(\.maxBytes) == [limit, limit])
        await client.shutdown()
    }

    /// A group holds the partitions of one primary in the order the caller
    /// names them, at most 1000 of them, the most one fetch names. The groups
    /// come in replica order.
    @Test func readinessGroupsSplitThePartitionsByPrimary() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let client = try await signedInClient(server)
        #expect(try await client.readinessGroups(streamID: 1, topicID: 2, partitions: [5, 3, 4]) == [[5, 3, 4]])
        #expect(try await client.readinessGroups(streamID: 1, topicID: 2, partitions: Array(0..<1001)) == [Array(0..<1000), [1000]])
        await client.shutdown()

        let cluster = try await Cluster.started(primaries: 2)
        defer { Task { await cluster.stop() } }
        let clustered = try await signedInClient(cluster.coordinator)
        #expect(try await clustered.readinessGroups(streamID: 1, topicID: 2, partitions: [2, 0, 1]) == [[0], [1], [2]])
        await clustered.shutdown()
    }

    /// A fetch refused as not primary is not sent again. The refusal names no
    /// partition, so the routes of all its targets are marked moved, and the
    /// next grouping looks each of them up again, first on the primary of its
    /// route. A section refused so marks the route of its partition alone.
    @Test func aFetchRefusedAsNotPrimaryMarksItsRoutesMoved() async throws {
        // Partition 3 shares the first primary with partition 1.
        let cluster = try await Cluster.started(primaries: 2) { partition in partition == 3 ? 1 : UInt8(partition) }
        defer { Task { await cluster.stop() } }
        let (first, second) = (cluster.primaries[0], cluster.primaries[1])
        let refused = Locked(false)
        await cluster.respond(on: first) { request in
            guard request.code == CommandCode.fetchMessages.rawValue else {
                return FakeVSRServer.defaultReply(request, address: first.address)
            }
            guard refused.exchange(true) else {
                return .status(IggyErrorCode.notPrimary.rawValue)
            }
            return .ok(
                FakeVSRServer.fetchedBody([.init(partitionID: 1, offsets: [4]), .init(partitionID: 3, status: IggyErrorCode.notPrimary.rawValue)]))
        }
        let client = try await signedInClient(cluster.coordinator)
        let group = { try await client.readinessGroups(streamID: 1, topicID: 2, partitions: [3, 2, 1]) }
        let fetch = { (targets: [UInt32]) in
            try await client.fetchMessages(
                streamID: 1, topicID: 2, targets: targets.map { ($0, .next) }, count: 10, autoCommit: false, options: Self.parkingOptions)
        }
        #expect(try await group() == [[3, 1], [2]])
        await expectCode(.notPrimary) { _ = try await fetch([1]) }
        #expect(await requests(first, .fetchMessages).count == 1)
        #expect(try await group() == [[3, 1], [2]])
        #expect(await requests(first, .getPartitionRoute).count == 1)
        #expect(await requests(second, .getPartitionRoute).isEmpty)

        #expect(try await fetch([1, 3]).map(\.error) == [nil, IggyError(.notPrimary)])
        #expect(try await group() == [[3, 1], [2]])
        #expect(await requests(first, .getPartitionRoute).count == 2)
        #expect(await requests(second, .getPartitionRoute).isEmpty)
        await client.shutdown()
    }

    /// A section refused for a gone history or a lost owner drops the route of
    /// its partition, so the next fetch fences it with a fresh context. The
    /// other targets keep theirs.
    @Test func aFencedSectionDropsTheRouteOfItsPartition() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let lookups = Locked<[UInt32: UInt64]>([:])
        await server.respond { request in
            switch request.code.flatMap(CommandCode.init(rawValue:)) {
            case .getPartitionRoute:
                let partition = UInt32(littleEndianBytes: request.payload.suffix(4))
                let lookup = lookups.withLock { lookups in
                    lookups[partition, default: 0] += 1
                    return lookups[partition, default: 0]
                }
                let route = FakeVSRServer.routeContext
                let context = PartitionContext(incarnation: route.incarnation + lookup - 1, ownerGeneration: 0, metadataOp: route.metadataOp)
                return .ok(FakeVSRServer.partitionRouteBody(context))
            case .fetchMessages:
                return .ok(
                    FakeVSRServer.fetchedBody([
                        .init(partitionID: 1, status: IggyErrorCode.historyUnavailable.rawValue),
                        .init(partitionID: 2, status: IggyErrorCode.consumerGroupPartitionNotOwned.rawValue), .init(partitionID: 3, offsets: [0]),
                    ]))
            default:
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
        }
        let client = try await signedInClient(server)
        for _ in 0..<2 {
            _ = try await client.fetchMessages(
                streamID: 1, topicID: 2, targets: [(1, .next), (2, .next), (3, .next)], count: 10, autoCommit: false, options: Self.parkingOptions)
        }
        let route = FakeVSRServer.routeContext.incarnation
        let fenced = try await requests(server, .fetchMessages).map { try $0.fetch.targets.map(\.incarnation) }
        #expect(fenced == [[route, route, route], [route + 1, route + 1, route]])
        await client.shutdown()
    }

    // MARK: Raw requests

    @Test func rawDeferredRequestsTakeTheRouteOfTheirTypedCalls() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let client = try await signedInClient(server)
        let options = DeferredPollOptions(maxWait: .milliseconds(200), requestTimeout: .seconds(5))
        let poll = try Requests.pollMessages(
            consumer: .consumer(5), streamID: 1, topicID: 2, partitionID: 1, strategy: .first, count: 10, autoCommit: false, options: options)
        let polled = try await client.sendRawRequest(code: CommandCode.pollMessagesDeferred.rawValue, payload: poll)
        #expect(try Responses.polledMessages(polled[...]).context == FakeVSRServer.routeContext)
        let sent = try #require(await requests(server, .pollMessagesDeferred).first)
        #expect(sent.context == FakeVSRServer.routeContext)
        #expect(sent.payload.dropLast(FakeVSRServer.Request.deferredOptionsSize) == poll.dropLast(FakeVSRServer.Request.deferredOptionsSize))
        #expect(sent.deferredOptions.timeout <= 5_000_000)
        #expect(await server.connectionCount == 1)

        let fence = PartitionContext(incarnation: 3, ownerGeneration: 9, metadataOp: 0)
        let fetch = try Requests.fetchMessages(
            consumer: .consumer(5), streamID: 1, topicID: 2, targets: [Requests.FetchTarget(partitionID: 1, strategy: .next, maxBytes: .max, fence: fence)],
            count: 10, autoCommit: false, options: DeferredPollOptions(maxWait: .milliseconds(200), maxBytes: .max, requestTimeout: .seconds(5)))
        #expect(try await client.sendRawRequest(code: CommandCode.fetchMessages.rawValue, payload: fetch) == FakeVSRServer.fetchedBody([]))
        let fetched = try #require(await requests(server, .fetchMessages).first)
        #expect(fetched.context == .empty)
        let limit = DeferredPollOptions.maxReplyBytes - UInt32(Responses.fetchHeadSize(1))
        #expect(try fetched.fetch.maxBytes == limit)
        #expect(try fetched.fetch.targets == [.init(partitionID: 1, kind: .next, value: 0, maxBytes: limit, incarnation: 3, ownerGeneration: 9)])

        let before = await server.requests.count
        let tooFew = try Requests.pollMessages(
            consumer: .consumer(5), streamID: 1, topicID: 2, partitionID: 1, strategy: .first, count: 10, autoCommit: false,
            options: DeferredPollOptions(minCount: 11))
        // 52 bytes come before the first target with numeric ids, which is
        // `[partition_id:4][kind:1][value:8][max_bytes:4]` and its fence.
        let fetchedKind = 52 + 4
        let fetchedLimit = fetchedKind + 9
        var unknownStrategy = fetch
        unknownStrategy[fetchedKind] = 9
        var unknownConsumer = fetch
        unknownConsumer[0] = 3
        var firstTarget = fetch
        firstTarget[fetchedKind] = PollingStrategy.Kind.first.rawValue
        var smallTarget = fetch
        smallTarget.replaceSubrange(fetchedLimit..<fetchedLimit + 4, with: (DeferredPollOptions.minMaxBytes - 1).littleEndianBytes)
        let refused: [(CommandCode, [UInt8])] = [
            (.pollMessagesDeferred, poll + [0]), (.pollMessagesDeferred, Array(poll.dropLast())), (.pollMessagesDeferred, tooFew),
            (.fetchMessages, unknownStrategy), (.fetchMessages, unknownConsumer), (.cancelDeferredRequest, []), (.fetchMessages, fetch + [0]),
            (.fetchMessages, Array(fetch.dropLast())),
            (.fetchMessages, firstTarget), (.fetchMessages, smallTarget),
        ]
        for (code, payload) in refused {
            await expectCode(.invalidCommand) { _ = try await client.sendRawRequest(code: code.rawValue, payload: payload) }
        }
        // A group poll must name its partition.
        let groupPoll = try Requests.pollMessages(
            consumer: .group(3), streamID: 1, topicID: 2, partitionID: nil, strategy: .next, count: 1, autoCommit: true, options: options)
        await expectCode(.invalidIdentifier) { _ = try await client.sendRawRequest(code: CommandCode.pollMessagesDeferred.rawValue, payload: groupPoll) }
        #expect(await server.requests.count == before)
        await client.shutdown()
    }
}
