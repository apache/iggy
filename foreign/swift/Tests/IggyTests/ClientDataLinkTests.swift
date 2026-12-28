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
import NIOCore
import NIOPosix
import Testing

@testable import Iggy

private let linkRootLogin = Credentials.usernamePassword(username: "iggy", password: "iggy")

private func makeLinkClient(
    _ address: String,
    autoLogin: Credentials? = linkRootLogin,
    reconnection: Bool = true,
    requestTimeout: Duration = .milliseconds(800),
    connectTimeout: Duration = .seconds(2),
    heartbeatInterval: Duration = .zero
) -> IggyClient {
    var configuration = ClientConfiguration(address: address, autoLogin: autoLogin)
    configuration.reconnection = ReconnectionOptions(
        enabled: reconnection, maxRetries: nil, interval: .milliseconds(20), reestablishAfter: .zero)
    configuration.connectTimeout = connectTimeout
    configuration.requestTimeout = requestTimeout
    configuration.heartbeatInterval = heartbeatInterval
    return IggyClient(configuration: configuration, connector: NIOConnector(), logger: testLogger)
}

@Suite("Client data links and roster")
struct ClientDataLinkTests {
    /// Waiting deferred polls on a data connection must end and
    /// close their connection when the session is replaced after a lost
    /// coordinator connection and when `shutdown()` runs.
    @Test(arguments: [false, true])
    func waitingPollsOnDataConnectionEndOnNewLoginAndShutdown(shutdown: Bool) async throws {
        let coordinator = try await FakeVSRServer.started()
        let primary = try await FakeVSRServer.started()
        defer {
            Task {
                await coordinator.stop()
                await primary.stop()
            }
        }
        let roster = FakeVSRServer.rosterBody([coordinator.address, primary.address], leaderIndex: 0)
        await coordinator.respond { request in
            switch request.code.flatMap(CommandCode.init(rawValue:)) {
            case .getClusterMetadata: return .ok(roster)
            case .getPartitionRoute: return .ok(FakeVSRServer.partitionRouteBody(FakeVSRServer.routeContext, primaryReplica: 1))
            default: return FakeVSRServer.defaultReply(request, address: coordinator.address)
            }
        }
        let pollParked = Locked(false)
        await primary.respond { request in
            if request.code == CommandCode.pollMessagesDeferred.rawValue {
                pollParked.withLock { $0 = true }
                return .stall
            }
            return FakeVSRServer.defaultReply(request, address: primary.address)
        }

        let client = makeLinkClient(coordinator.address, requestTimeout: .seconds(2))
        try await client.connect()
        let parked = Task {
            try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: 0, strategy: .offset(0),
                options: PollOptions(count: 1, maxWait: .seconds(30)))
        }
        #expect(await eventually { pollParked.withLock { $0 } })

        if shutdown {
            await client.shutdown()
        } else {
            await coordinator.closeAllConnections()
            #expect(await eventually { await coordinator.openConnectionCount == 0 })
            _ = try await client.login(username: "iggy", password: "iggy")
        }
        let ended = await eventually(timeout: .seconds(2)) { await primary.openConnectionCount == 0 }
        #expect(ended)
        if shutdown {
            _ = await parked.result
        } else {
            await expectCode(.unauthenticated) { _ = try await parked.value }
            await client.shutdown()
        }
    }

    /// When a partition primary refuses `BindSession` with 40
    /// (`unauthenticated`) on either a fresh or an already-open data
    /// connection, the call must fail with `unauthenticated` at once and close
    /// the connection instead of looping until timeout with 58.
    @Test func refusedBindWithUnauthenticatedFailsImmediatelyAndClosesDataConnection() async throws {
        // 1. Fresh data connection refused with 40 on BindSession.
        do {
            let coordinator = try await FakeVSRServer.started()
            let primary = try await FakeVSRServer.started()
            defer {
                Task {
                    await coordinator.stop()
                    await primary.stop()
                }
            }
            let roster = FakeVSRServer.rosterBody([coordinator.address, primary.address], leaderIndex: 0)
            await coordinator.respond { request in
                switch request.code.flatMap(CommandCode.init(rawValue:)) {
                case .getClusterMetadata: return .ok(roster)
                case .getPartitionRoute: return .ok(FakeVSRServer.partitionRouteBody(FakeVSRServer.routeContext, primaryReplica: 1))
                default: return FakeVSRServer.defaultReply(request, address: coordinator.address)
                }
            }
            await primary.respond { request in
                if request.code == CommandCode.bindSession.rawValue {
                    return .status(IggyErrorCode.unauthenticated.rawValue)
                }
                return FakeVSRServer.defaultReply(request, address: primary.address)
            }
            let client = makeLinkClient(coordinator.address, requestTimeout: .seconds(2))
            defer { Task { await client.shutdown() } }
            try await client.connect()

            await expectCode(.unauthenticated) {
                _ = try await client.sendRawRequest(code: CommandCode.getStats.rawValue, payload: [], replica: 1)
            }
            #expect(await primary.requests.filter { $0.code == CommandCode.bindSession.rawValue }.count == 1)
            #expect(await eventually { await primary.openConnectionCount == 0 })
        }

        // 2. Already-open data connection re-binding after watermark advance refused with 40.
        do {
            let coordinator = try await FakeVSRServer.started()
            let primary = try await FakeVSRServer.started()
            defer {
                Task {
                    await coordinator.stop()
                    await primary.stop()
                }
            }
            let roster = FakeVSRServer.rosterBody([coordinator.address, primary.address], leaderIndex: 0)
            await coordinator.respond { request in
                switch request.code.flatMap(CommandCode.init(rawValue:)) {
                case .getClusterMetadata: return .ok(roster)
                case .deleteStream: return .committed([], commit: 100)
                default: return FakeVSRServer.defaultReply(request, address: coordinator.address)
                }
            }
            let bindCount = Locked(0)
            await primary.respond { request in
                if request.code == CommandCode.bindSession.rawValue {
                    let count = bindCount.withLock {
                        $0 += 1
                        return $0
                    }
                    if count >= 2 {
                        return .status(IggyErrorCode.unauthenticated.rawValue)
                    }
                }
                return FakeVSRServer.defaultReply(request, address: primary.address)
            }
            let client = makeLinkClient(coordinator.address, requestTimeout: .seconds(2))
            defer { Task { await client.shutdown() } }
            try await client.connect()
            // First call opens and binds the data connection to primary.
            _ = try await client.sendRawRequest(code: CommandCode.getStats.rawValue, payload: [], replica: 1)
            #expect(await primary.openConnectionCount == 1)
            // Raise metadata watermark so the next call must re-bind on the open data connection.
            try await client.deleteStream(1)

            await expectCode(.unauthenticated) {
                _ = try await client.sendRawRequest(code: CommandCode.getStats.rawValue, payload: [], replica: 1)
            }
            #expect(bindCount.withLock { $0 } == 2)
            #expect(await eventually { await primary.openConnectionCount == 0 })
        }
    }

    @Test func cancellationClosesAPendingTCPConnect() async throws {
        final class PendingConnect: ChannelOutboundHandler, Sendable {
            typealias OutboundIn = ByteBuffer
            let started = AsyncSemaphore(permits: 0)
            let closed = AsyncSemaphore(permits: 0)

            func connect(context: ChannelHandlerContext, to address: SocketAddress, promise: EventLoopPromise<Void>?) {
                context.channel.closeFuture.whenComplete { [closed] _ in
                    closed.release(1)
                    promise?.fail(ChannelError.ioOnClosedChannel)
                }
                started.release(1)
            }
        }

        let pending = PendingConnect()
        let endpoint = try Endpoint(parsing: "127.0.0.1:8090")
        let dialing = Task {
            try await TCPConnection.connect(to: endpoint, tls: nil, timeout: .seconds(30), noDelay: true) { channel in
                try channel.pipeline.syncOperations.addHandler(pending)
            }
        }
        defer { dialing.cancel() }
        try #require(await pending.started.acquire(1, deadline: .now + .seconds(5)))
        dialing.cancel()
        try #require(await pending.closed.acquire(1, deadline: .now + .seconds(3)))
        await #expect(throws: CancellationError.self) { _ = try await dialing.value }
    }

    /// Cancelling a TCP connection attempt or TLS handshake must
    /// return `CancellationError` promptly instead of waiting for the full
    /// connect timeout.
    @Test func cancelledTCPConnectAndTLSHandshakeReturnPromptly() async throws {
        // 1. Cancelled TLS handshake against a silent TCP listener that accepts
        //    the socket and never sends a ServerHello.
        let group = MultiThreadedEventLoopGroup.singleton
        let accepted = AsyncSemaphore(permits: 0)
        let listener = try await ServerBootstrap(group: group)
            .serverChannelOption(.socketOption(.so_reuseaddr), value: 1)
            .childChannelInitializer { channel in
                accepted.release(1)
                return channel.eventLoop.makeSucceededVoidFuture()
            }
            .bind(host: "127.0.0.1", port: 0)
            .get()
        defer { Task { try? await listener.close().get() } }
        let port = try #require(listener.localAddress?.port)
        let endpoint = try Endpoint(parsing: "127.0.0.1:\(port)")

        let started = ContinuousClock.now
        let cancelled = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await TCPConnection.connect(to: endpoint, tls: nil, timeout: .seconds(10), noDelay: true)
        }
        await #expect(throws: CancellationError.self) { _ = try await cancelled.value }
        let tlsDial = Task {
            try await TCPConnection.connect(to: endpoint, tls: TLSOptions(), timeout: .seconds(10), noDelay: true)
        }
        try #require(await accepted.acquire(1, deadline: .now + .seconds(2)))
        tlsDial.cancel()
        await #expect(throws: CancellationError.self) {
            _ = try await tlsDial.value
        }
        #expect(ContinuousClock.now - started < .seconds(2))
    }

    /// With `heartbeatInterval == .zero`, clustered polls must not
    /// send a coordinator ping before every request.
    @Test func zeroHeartbeatIntervalSendsNoPingsOnClusteredPolls() async throws {
        let coordinator = try await FakeVSRServer.started()
        let primary = try await FakeVSRServer.started()
        defer {
            Task {
                await coordinator.stop()
                await primary.stop()
            }
        }
        let roster = FakeVSRServer.rosterBody([coordinator.address, primary.address], leaderIndex: 0)
        await coordinator.respond { request in
            switch request.code.flatMap(CommandCode.init(rawValue:)) {
            case .getClusterMetadata: return .ok(roster)
            case .getPartitionRoute: return .ok(FakeVSRServer.partitionRouteBody(FakeVSRServer.routeContext, primaryReplica: 1))
            default: return FakeVSRServer.defaultReply(request, address: coordinator.address)
            }
        }
        await primary.respond { request in
            FakeVSRServer.defaultReply(request, address: primary.address)
        }
        let client = makeLinkClient(coordinator.address, heartbeatInterval: .zero)
        defer { Task { await client.shutdown() } }
        try await client.connect()

        for _ in 0..<5 {
            _ = try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: 0, strategy: .offset(0), options: PollOptions(count: 1, maxWait: .zero))
        }
        #expect(await coordinator.requests.filter { $0.code == CommandCode.ping.rawValue }.isEmpty)
    }

    /// A send pinned to an older login lineage must fail immediately
    /// with `unauthenticated` without opening a new connection when the client
    /// disconnected after a newer login.
    @Test func sendOfOldLineageFailsUnauthenticatedWithoutReconnecting() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let client = makeLinkClient(server.address)
        defer { Task { await client.shutdown() } }
        try await client.connect()
        let oldLineage = await client.operationLineage

        // Newer login advances lineage. Then lose connection.
        _ = try await client.login(username: "iggy", password: "iggy")
        await server.closeAllConnections()
        #expect(await eventually { await server.openConnectionCount == 0 })
        // Wait for client to notice disconnect on a probe or force transport drop.
        await client.core.disconnectTransport()
        let connectionsBefore = await server.connectionCount

        var batch: [IggyMessage] = ["stale"]
        await expectCode(.unauthenticated) {
            _ = try await client.sendMessages(streamID: 1, topicID: 2, partitioning: .partition(0), messages: &batch, lineage: oldLineage)
        }
        #expect(await server.connectionCount == connectionsBefore)
    }

    /// When two cluster nodes share the same port on `127.0.0.1`
    /// and `[::1]`, stopping the first node must fail over to the second one
    /// instead of deduplicating them as the same loopback host.
    @Test func loopbackFailoverDialsOtherLoopbackFamilyOnSamePort() async throws {
        let v4 = try await FakeVSRServer.started()
        let v6 = FakeVSRServer()
        try await v6.startOn(host: "::1", port: v4.port)
        defer {
            Task {
                await v4.stop()
                await v6.stop()
            }
        }
        let roster = FakeVSRServer.rosterBody([v4.address, v6.address], leaderIndex: 0)
        await v4.respond { request in
            if request.code == CommandCode.getClusterMetadata.rawValue { return .ok(roster) }
            return FakeVSRServer.defaultReply(request, address: v4.address)
        }
        await v6.respond { request in
            if request.code == CommandCode.getClusterMetadata.rawValue { return .ok(roster) }
            return FakeVSRServer.defaultReply(request, address: v6.address)
        }
        let client = makeLinkClient(v4.address, requestTimeout: .seconds(1))
        defer { Task { await client.shutdown() } }
        try await client.connect()
        await v4.stop()

        try await client.ping()
        #expect(await v6.connectionCount >= 1)
    }

    /// `getClusterMetadata()` must reconnect after an outage like
    /// every other authenticated call, and refuse before signing in without
    /// sending a request to the server.
    @Test func getClusterMetadataReconnectsAfterOutageAndRequiresSignIn() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        await server.respond { request in
            if request.code == CommandCode.getClusterMetadata.rawValue {
                return .ok(FakeVSRServer.rosterBody([server.address]))
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }

        // 1. Without signing in, getClusterMetadata() throws unauthenticated without hitting server.
        do {
            let unauth = makeLinkClient(server.address, autoLogin: nil)
            defer { Task { await unauth.shutdown() } }
            try await unauth.connect()
            let before = await server.requests.filter { $0.code == CommandCode.getClusterMetadata.rawValue }.count
            await expectCode(.unauthenticated) {
                _ = try await unauth.getClusterMetadata()
            }
            let after = await server.requests.filter { $0.code == CommandCode.getClusterMetadata.rawValue }.count
            #expect(after == before)
        }

        // 2. After an outage, getClusterMetadata() reconnects and succeeds.
        do {
            let client = makeLinkClient(server.address)
            defer { Task { await client.shutdown() } }
            try await client.connect()
            await server.closeAllConnections()
            let metadata = try await client.getClusterMetadata()
            #expect(metadata.nodes.count == 1)
            #expect(await client.state == .authenticated)
        }
    }

    /// A coordinator-reuse clustered send replaying `transientNotCommitted` must
    /// release its reuse slot between replay attempts so `disconnect()` and
    /// pings do not stall behind `exchangeLock` until `requestTimeout`.
    @Test func coordinatorReuseSendReleasesSlotBetweenReplaysSoDisconnectDoesNotStall() async throws {
        let node0 = try await FakeVSRServer.started()
        let node1 = try await FakeVSRServer.started()
        defer {
            Task {
                await node0.stop()
                await node1.stop()
            }
        }
        let roster = FakeVSRServer.rosterBody([node0.address, node1.address], leaderIndex: 0)
        let route = FakeVSRServer.partitionRouteBody(FakeVSRServer.routeContext, partitionsCount: 1, primaryReplica: 0)
        let sendSawFirstAttempt = AsyncSemaphore(permits: 0)
        await node0.respond { request in
            switch request.code {
            case CommandCode.getClusterMetadata.rawValue:
                return .ok(roster)
            case CommandCode.getPartitionRoute.rawValue:
                return .ok(route)
            case CommandCode.sendMessages.rawValue:
                sendSawFirstAttempt.release(1)
                return .status(IggyErrorCode.transientNotCommitted.rawValue)
            default:
                return FakeVSRServer.defaultReply(request, address: node0.address)
            }
        }
        await node1.respond { request in
            if request.code == CommandCode.getClusterMetadata.rawValue { return .ok(roster) }
            return FakeVSRServer.defaultReply(request, address: node1.address)
        }
        let client = makeLinkClient(node0.address, requestTimeout: .seconds(5))
        defer { Task { await client.shutdown() } }
        try await client.connect()

        let sendTask = Task {
            var batch: [IggyMessage] = ["payload"]
            _ = try await client.sendMessages(streamID: 1, topicID: 2, partitioning: .partition(0), messages: &batch)
        }
        try #require(await sendSawFirstAttempt.acquire(1, deadline: .now + .seconds(2)))

        let started = ContinuousClock.now
        await client.disconnect()
        let elapsed = ContinuousClock.now - started
        _ = try? await sendTask.value

        #expect(elapsed < .seconds(1), "disconnect() stalled \(elapsed) waiting for coordinator reuse send replay loop")
    }

    /// When coordinator teardown drains while a coordinator-reuse send is
    /// replaying `transientNotCommitted` (with the session still alive), the
    /// send must yield its reuse slot and replay the same request ID on a data
    /// connection so the server deduplicates it.
    @Test func coordinatorReuseSendYieldsToTeardownAndReplaysSameRequestIDOnDataConnection() async throws {
        let node0 = try await FakeVSRServer.started()
        let node1 = try await FakeVSRServer.started()
        defer {
            Task {
                await node0.stop()
                await node1.stop()
            }
        }
        let roster = FakeVSRServer.rosterBody([node0.address, node1.address], leaderIndex: 0)
        let route = FakeVSRServer.partitionRouteBody(FakeVSRServer.routeContext, partitionsCount: 1, primaryReplica: 0)
        let seenRequestIDs = Locked<[UInt64]>([])
        let sendSawFirstAttempt = AsyncSemaphore(permits: 0)
        let allowSuccess = Locked(false)
        await node0.respond { request in
            switch request.code {
            case CommandCode.getClusterMetadata.rawValue:
                return .ok(roster)
            case CommandCode.getPartitionRoute.rawValue:
                return .ok(route)
            case CommandCode.sendMessages.rawValue:
                seenRequestIDs.withLock { $0.append(request.requestID) }
                sendSawFirstAttempt.release(1)
                if allowSuccess.withLock({ $0 }) {
                    return .ok([])
                }
                return .status(IggyErrorCode.transientNotCommitted.rawValue)
            default:
                return FakeVSRServer.defaultReply(request, address: node0.address)
            }
        }
        await node1.respond { request in
            if request.code == CommandCode.getClusterMetadata.rawValue { return .ok(roster) }
            return FakeVSRServer.defaultReply(request, address: node1.address)
        }
        let client = makeLinkClient(node0.address, requestTimeout: .seconds(5))
        defer { Task { await client.shutdown() } }
        try await client.connect()

        let sendTask = Task {
            var batch: [IggyMessage] = ["payload"]
            try await client.sendMessages(streamID: 1, topicID: 2, partitioning: .partition(0), messages: &batch)
        }
        try #require(await sendSawFirstAttempt.acquire(1, deadline: .now + .seconds(2)))

        // Tear down the coordinator transport without resetting the session.
        let started = ContinuousClock.now
        await client.core.disconnectTransport(resettingSession: false)
        let teardownElapsed = ContinuousClock.now - started
        #expect(teardownElapsed < .seconds(1), "disconnectTransport stalled \(teardownElapsed) on coordinator reuse replay")

        allowSuccess.withLock { $0 = true }
        try await sendTask.value

        let ids = seenRequestIDs.withLock { $0 }
        #expect(ids.count >= 2)
        #expect(Set(ids).count == 1, "replay after yielding coordinator reuse slot minted a new request ID: \(ids)")
    }
}
