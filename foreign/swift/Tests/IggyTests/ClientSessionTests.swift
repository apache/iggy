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

private let sessionRootLogin = Credentials.usernamePassword(username: "iggy", password: "iggy")
private let sessionShortTimeout: Duration = .milliseconds(500)

private func makeSessionClient(
    _ server: FakeVSRServer,
    autoLogin: Credentials? = sessionRootLogin,
    reconnection: Bool = true,
    maxRetries: UInt32? = nil,
    retryInterval: Duration = .milliseconds(20),
    requestTimeout: Duration = sessionShortTimeout,
    heartbeatInterval: Duration = .zero,
    connector: any IggyConnector = NIOConnector()
) -> IggyClient {
    var configuration = ClientConfiguration(address: server.address, autoLogin: autoLogin)
    configuration.reconnection = ReconnectionOptions(
        enabled: reconnection, maxRetries: maxRetries, interval: retryInterval, reestablishAfter: .zero)
    configuration.connectTimeout = .seconds(2)
    configuration.requestTimeout = requestTimeout
    configuration.heartbeatInterval = heartbeatInterval
    return IggyClient(configuration: configuration, connector: connector, logger: testLogger)
}

private struct SessionGatedCloseConnector: IggyConnector {
    let closed = Locked(false)
    let released = Locked(false)

    private final class Connection: IggyConnection, @unchecked Sendable {
        let base: any IggyConnection
        let closed: Locked<Bool>
        let released: Locked<Bool>

        init(base: any IggyConnection, closed: Locked<Bool>, released: Locked<Bool>) {
            self.base = base
            self.closed = closed
            self.released = released
        }

        var localAddress: String? { base.localAddress }
        var remoteAddress: String? { base.remoteAddress }
        var isOpen: Bool { base.isOpen }

        func exchange(_ frame: [UInt8], timeout: Duration, cancellation: DeferredCancellation?) async throws -> RawFrame {
            try await base.exchange(frame, timeout: timeout, cancellation: cancellation)
        }

        func endDeferredRequests(committing: Bool) {
            base.endDeferredRequests(committing: committing)
        }

        func close() async {
            if !closed.exchange(true) {
                _ = await eventually(timeout: .seconds(5)) { released.withLock { $0 } }
            }
            await base.close()
        }
    }

    func connect(to endpoint: Endpoint, tls: TLSOptions?, timeout: Duration, noDelay: Bool) async throws -> any IggyConnection {
        let base = try await TCPConnection.connect(to: endpoint, tls: tls, timeout: timeout, noDelay: noDelay)
        return Connection(base: base, closed: closed, released: released)
    }
}

/// Delays returning the logout reply until `releaseLogoutReply` turns true, so
/// a parked deferred request can observe the server close and drop the
/// connection before `logout()` resumes.
private struct SessionDelayedLogoutReplyConnector: IggyConnector {
    let releaseLogoutReply = Locked(false)

    private final class Connection: IggyConnection, @unchecked Sendable {
        let base: any IggyConnection
        let releaseLogoutReply: Locked<Bool>

        init(base: any IggyConnection, releaseLogoutReply: Locked<Bool>) {
            self.base = base
            self.releaseLogoutReply = releaseLogoutReply
        }

        var localAddress: String? { base.localAddress }
        var remoteAddress: String? { base.remoteAddress }
        var isOpen: Bool { base.isOpen }

        func exchange(_ frame: [UInt8], timeout: Duration, cancellation: DeferredCancellation?) async throws -> RawFrame {
            let reply = try await base.exchange(frame, timeout: timeout, cancellation: cancellation)
            if frame.count >= VSRFrame.headerSize, VSRFrame.readRequestOperation(frame[..<VSRFrame.headerSize]) == .logout {
                _ = await eventually(timeout: .seconds(5)) { releaseLogoutReply.withLock { $0 } }
            }
            return reply
        }

        func endDeferredRequests(committing: Bool) {
            base.endDeferredRequests(committing: committing)
        }

        func close() async {
            await base.close()
        }
    }

    func connect(to endpoint: Endpoint, tls: TLSOptions?, timeout: Duration, noDelay: Bool) async throws -> any IggyConnection {
        let base = try await TCPConnection.connect(to: endpoint, tls: tls, timeout: timeout, noDelay: noDelay)
        return Connection(base: base, releaseLogoutReply: releaseLogoutReply)
    }
}

@Suite("Client session lifecycle")
struct ClientSessionTests {
    @Test func aLaterLoginEndsThePreviousRegistration() async throws {
        let server = try await FakeVSRServer.started()
        let roster = AsyncSemaphore(permits: 0)
        let first = Locked(true)
        await server.respond { request in
            if request.code == CommandCode.getClusterMetadata.rawValue, first.exchange(false) {
                _ = try? await roster.acquire(1, deadline: .now + .seconds(3))
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = makeSessionClient(server, autoLogin: nil, requestTimeout: .seconds(4))
        try await client.connect()
        let firstLogin = Task { try await client.login(username: "first", password: "pass") }
        #expect(await eventually { roster.hasWaiters })
        let before = await client.operationLineage
        let second = Task { try await client.login(username: "second", password: "pass") }
        #expect(await eventually { await client.operationLineage != before })
        roster.release(1)
        _ = try? await firstLogin.value
        _ = try await second.value
        let operations = await server.requests.map(\.operation).filter { $0 == .register || $0 == .logout }
        #expect(operations == [.register, .logout, .register])
        await client.shutdown()
        await server.stop()
    }

    @Test func aConnectThatSharesLogoutRecoveryFinishesConnected() async throws {
        let server = try await FakeVSRServer.started()
        let ended = Locked(false)
        let binding = AsyncSemaphore(permits: 0)
        await server.respond { request in
            if request.operation == .logout {
                ended.withLock { $0 = true }
                return .close
            }
            if request.code == CommandCode.bindSession.rawValue, ended.withLock({ $0 }) {
                _ = try? await binding.acquire(1, deadline: .now + .seconds(3))
                return .status(IggyErrorCode.unauthenticated.rawValue)
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = makeSessionClient(server, requestTimeout: .seconds(4))
        try await client.connect()
        let logout = Task { try await client.logout() }
        #expect(await eventually { binding.hasWaiters })
        let connecting = Task { try await client.connect() }
        #expect(await eventually { await client.core.connectGate.callerCount == 2 })
        binding.release(1)
        try await logout.value
        try await connecting.value
        #expect(await client.state == .connected)
        await client.shutdown()
        await server.stop()
    }

    /// When the server refuses automatic sign-in credentials on a
    /// multi-node cluster, `connect()` must throw the refusal immediately
    /// without dialing the second node and without leaking an open connection.
    @Test func connectThrowsCredentialRefusalWithoutDialingSecondNodeAndClosesConnection() async throws {
        let node1 = try await FakeVSRServer.started()
        let node2 = try await FakeVSRServer.started()
        defer {
            Task {
                await node1.stop()
                await node2.stop()
            }
        }
        let roster = FakeVSRServer.rosterBody([node1.address, node2.address], leaderIndex: 0)
        let refusing = Locked(false)
        await node1.respond { request in
            if request.code == CommandCode.getClusterMetadata.rawValue { return .ok(roster) }
            if request.code == CommandCode.bindSession.rawValue { return .status(IggyErrorCode.unauthenticated.rawValue) }
            if request.operation == .register, refusing.withLock({ $0 }) {
                return .status(IggyErrorCode.invalidCredentials.rawValue)
            }
            return FakeVSRServer.defaultReply(request, address: node1.address)
        }
        await node2.respond { request in
            if request.code == CommandCode.getClusterMetadata.rawValue { return .ok(roster) }
            return FakeVSRServer.defaultReply(request, address: node2.address)
        }

        let client = makeSessionClient(node1)
        defer { Task { await client.shutdown() } }
        try await client.connect()
        // Reconnect after losing the connection with now-invalid credentials.
        refusing.withLock { $0 = true }
        await client.disconnect()

        await expectCode(.invalidCredentials) {
            try await client.connect()
        }
        #expect(await client.state == .disconnected)
        #expect(await node2.connectionCount == 0)
        #expect(await eventually { await node1.openConnectionCount == 0 })
        refusing.withLock { $0 = false }
        await client.disconnect()
        try await client.connect()
        #expect(await client.state == .connected)
        _ = try await client.login(username: "iggy", password: "iggy")
        #expect(await client.state == .authenticated)
    }

    /// When a node refuses automatic sign-in with
    /// `transientNotAccepted` (58) for an entire request timeout, `connect()`
    /// must keep retrying according to reconnection policy and succeed once
    /// the server accepts sign-ins.
    @Test func connectRetriesAfterTransientNotAcceptedDuringAutomaticSignIn() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let firstConnection = Locked<Int?>(nil)
        await server.respond { request in
            if request.operation == .register {
                let first = firstConnection.withLock { existing -> Int in
                    if let existing { return existing }
                    existing = request.connection
                    return request.connection
                }
                if request.connection == first {
                    return .status(IggyErrorCode.transientNotAccepted.rawValue)
                }
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }

        let client = makeSessionClient(server, maxRetries: 5, retryInterval: .milliseconds(20), requestTimeout: .milliseconds(160))
        defer { Task { await client.shutdown() } }
        try await client.connect()
        #expect(await client.state == .authenticated)
        #expect(await server.connectionCount >= 2)
    }

    /// A `SessionError` eviction on automatic sign-in or a 40
    /// refusal on `BindSession` after register succeeded must not wipe
    /// credentials. The client must retry and succeed once the server recovers.
    @Test func automaticSignInKeepsCredentialsAfterSessionErrorOrRefusedBind() async throws {
        // 1. SessionError eviction during automatic sign-in.
        do {
            let server = try await FakeVSRServer.started()
            defer { Task { await server.stop() } }
            let failedOnce = Locked(false)
            await server.respond { request in
                if request.operation == .register, !failedOnce.exchange(true) {
                    return .eviction(.sessionError)
                }
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
            let client = makeSessionClient(server)
            defer { Task { await client.shutdown() } }
            try await client.connect()
            _ = try await client.getStreams()
            #expect(await client.state == .authenticated)
            #expect(await server.requests.filter { $0.operation == .register }.count == 2)
        }

        // 2. BindSession refused with 40 right after register succeeded.
        do {
            let server = try await FakeVSRServer.started()
            defer { Task { await server.stop() } }
            let failedBindOnce = Locked(false)
            await server.respond { request in
                if request.operation == .register {
                    return .ok(FakeVSRServer.registerBody(protocolVersion: .current))
                }
                if request.code == CommandCode.bindSession.rawValue, !failedBindOnce.exchange(true) {
                    return .status(IggyErrorCode.unauthenticated.rawValue)
                }
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
            let client = makeSessionClient(server)
            defer { Task { await client.shutdown() } }
            try await client.connect()
            _ = try await client.getStreams()
            #expect(await client.state == .authenticated)
            #expect(await server.requests.filter { $0.operation == .register }.count == 2)
        }
    }

    /// When the connection closes after the server processed
    /// `logout()` and before the reply arrives, the client must not open a new
    /// session via automatic sign-in.
    @Test func logoutWhoseReplyIsLostDoesNotSignInAgain() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let sessionEnded = Locked(false)
        await server.respond { request in
            if request.operation == .logout {
                sessionEnded.withLock { $0 = true }
                return .close
            }
            if request.code == CommandCode.bindSession.rawValue, sessionEnded.withLock({ $0 }) {
                return .status(IggyErrorCode.unauthenticated.rawValue)
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = makeSessionClient(server)
        defer { Task { await client.shutdown() } }
        try await client.connect()

        try await client.logout()

        #expect(await server.requests.filter { $0.operation == .register }.count == 1)
        #expect(await server.requests.filter { $0.operation == .logout }.count == 1)
        #expect(await client.state != .authenticated)
    }

    /// When a second login overtakes a held logout, the completed
    /// logout reply must still clear the old session so the newer login
    /// succeeds cleanly instead of seeing a phantom authenticated session.
    @Test func overtakenLogoutStillClearsOldSessionSoNewerLoginSucceeds() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let releaseLogout = Locked(false)
        let sawFirstLogout = Locked(false)
        let activeSession = Locked<UInt64?>(nil)
        await server.respond { request in
            if request.operation == .register {
                let id: UInt64 = activeSession.withLock { current in
                    let next = (current ?? 0) + 1
                    current = next
                    return next
                }
                return .ok(FakeVSRServer.registerBody(session: id))
            }
            if request.operation == .logout {
                if !sawFirstLogout.exchange(true) {
                    _ = await eventually(timeout: .seconds(5)) { releaseLogout.withLock { $0 } }
                    activeSession.withLock { $0 = nil }
                    return .ok([])
                }
                if activeSession.withLock({ $0 }) == nil {
                    return .eviction(.noSession)
                }
                activeSession.withLock { $0 = nil }
                return .ok([])
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = makeSessionClient(server, reconnection: false)
        defer { Task { await client.shutdown() } }
        try await client.connect()

        let firstLogin = Task { try await client.login(username: "user1", password: "secret1") }
        #expect(await eventually { sawFirstLogout.withLock { $0 } })
        let secondLogin = Task { try await client.login(username: "user2", password: "secret2") }
        #expect(await eventually { await client.core.lineage >= 2 })
        releaseLogout.withLock { $0 = true }

        _ = try? await firstLogin.value
        _ = try await secondLogin.value
        #expect(await client.state == .authenticated)
    }

    /// If the connection closes right after the logout reply while
    /// a deferred poll observes the close, `logout()` must leave the client
    /// `.disconnected` rather than `.connected` without a transport.
    @Test func logoutSetsDisconnectedWhenConnectionClosedBeforeItFinishes() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let pollParked = Locked(false)
        let connector = SessionDelayedLogoutReplyConnector()
        defer { connector.releaseLogoutReply.withLock { $0 = true } }
        await server.respond { request in
            if request.code == CommandCode.pollMessagesDeferred.rawValue {
                pollParked.withLock { $0 = true }
                return .stall
            }
            if request.operation == .logout {
                return .okThenClose([])
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = makeSessionClient(server, reconnection: false, connector: connector)
        defer { Task { await client.shutdown() } }
        try await client.connect()
        let poll = Task {
            try await client.pollMessages(
                streamID: 1, topicID: 2, partitionID: 0, strategy: .first, options: PollOptions(maxWait: .seconds(5)))
        }
        #expect(await eventually { pollParked.withLock { $0 } })

        let loggingOut = Task { try await client.logout() }
        // Wait for the server close to fail the parked poll and drop the
        // connection before logout resumes with its reply.
        _ = try? await poll.value
        #expect(await eventually { await client.state == .disconnected })
        connector.releaseLogoutReply.withLock { $0 = true }

        try await loggingOut.value
        #expect(await client.state == .disconnected)
        try await client.connect()
        try await client.ping()
        #expect(await server.connectionCount == 2)
    }

    /// A `disconnect()` whose transport close is still waiting must
    /// not wipe the session of a concurrent `connect()` + `login()`.
    @Test func lateDisconnectDoesNotResetSessionOfConcurrentLogin() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let connector = SessionGatedCloseConnector()
        defer { connector.released.withLock { $0 = true } }
        let client = makeSessionClient(server, autoLogin: nil, connector: connector)
        defer { Task { await client.shutdown() } }
        try await client.connect()
        _ = try await client.login(username: "old", password: "secret")

        let previousSession = client.core.groupState.sessionScope
        let disconnecting = Task { await client.disconnect() }
        #expect(await eventually { connector.closed.withLock { $0 } })
        #expect(client.core.groupState.sessionScope != previousSession)

        let reconnecting = Task {
            try await client.connect()
            return try await client.login(username: "new", password: "secret")
        }
        connector.released.withLock { $0 = true }
        await disconnecting.value
        _ = try await reconnecting.value

        #expect(await client.state == .authenticated)
        try await client.deleteStream(1)
    }

    /// A `connect()` called while `disconnect()` waits for an
    /// in-flight request must wait for that teardown to complete and then dial,
    /// leaving the client connected when `connect()` returns.
    @Test func connectWaitsForRunningDisconnectBeforeDialing() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let sawDelete = Locked(false)
        let releaseDelete = Locked(false)
        await server.respond { request in
            if request.operation == .deleteStream {
                sawDelete.withLock { $0 = true }
                _ = await eventually(timeout: .seconds(5)) { releaseDelete.withLock { $0 } }
                return .ok([])
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = makeSessionClient(server, reconnection: false)
        defer { Task { await client.shutdown() } }
        try await client.connect()

        let inFlight = Task { try await client.deleteStream(1) }
        #expect(await eventually { sawDelete.withLock { $0 } })

        let disconnecting = Task { await client.disconnect() }
        #expect(await eventually { await client.core.lineage >= 1 })

        let reconnecting = Task { try await client.connect() }
        #expect(await eventually { await client.core.hasTeardownWaiters })
        releaseDelete.withLock { $0 = true }

        _ = try? await inFlight.value
        await disconnecting.value
        try await reconnecting.value

        #expect(await client.state == .authenticated)
        try await client.ping()
    }

    /// When the first `connect()` fails and the client signs in
    /// later via a normal API call or via `login()`, the heartbeat must start
    /// and send periodic pings.
    @Test func heartbeatStartsAfterFailedFirstConnectWhenSignedInLater() async throws {
        // 1. First connect fails (refused credentials), then explicit login succeeds.
        do {
            let server = try await FakeVSRServer.started()
            defer { Task { await server.stop() } }
            let rejectAuto = Locked(true)
            await server.respond { request in
                if request.operation == .register, rejectAuto.withLock({ $0 }) {
                    return .status(IggyErrorCode.invalidCredentials.rawValue)
                }
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
            let client = makeSessionClient(server, maxRetries: 0, requestTimeout: .seconds(5), heartbeatInterval: .milliseconds(25))
            defer { Task { await client.shutdown() } }
            await expectCode(.invalidCredentials) { try await client.connect() }
            rejectAuto.withLock { $0 = false }
            _ = try await client.login(username: "iggy", password: "iggy")
            #expect(await client.state == .authenticated)
            #expect(await eventually { await requests(server, .ping).count >= 2 })
        }

        do {
            let server = try await FakeVSRServer.started()
            defer { Task { await server.stop() } }
            let dropFirstRegister = Locked(true)
            await server.respond { request in
                if request.operation == .register, dropFirstRegister.exchange(false) {
                    return .close
                }
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
            let client = makeSessionClient(server, maxRetries: 0, requestTimeout: .seconds(5), heartbeatInterval: .milliseconds(25))
            defer { Task { await client.shutdown() } }
            await expectCode(.disconnected) { try await client.connect() }
            #expect(await client.state == .disconnected)
            _ = try await client.getStreams()
            #expect(await client.state == .authenticated)
            #expect(await server.connectionCount == 2)
            #expect(await eventually { await requests(server, .ping).count >= 2 })
        }
    }

    /// If `disconnect()` or `shutdown()` runs while `connect()` or
    /// `login()` waits for cluster metadata in `checkLeader`, the call must
    /// fail with `notConnected` or `clientShutdown` instead of reporting success.
    @Test func connectAndLoginFailWhenClientStoppedDuringLeaderCheck() async throws {
        // 1. shutdown() during connect()'s leader check.
        do {
            let server = try await FakeVSRServer.started()
            defer { Task { await server.stop() } }
            let inRoster = Locked(false)
            let releaseRoster = Locked(false)
            await server.respond { request in
                if request.code == CommandCode.getClusterMetadata.rawValue {
                    inRoster.withLock { $0 = true }
                    _ = await eventually(timeout: .seconds(5)) { releaseRoster.withLock { $0 } }
                    return .ok(FakeVSRServer.rosterBody([server.address]))
                }
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
            let client = makeSessionClient(server)
            let connecting = Task { try await client.connect() }
            #expect(await eventually { inRoster.withLock { $0 } })
            await client.shutdown()
            releaseRoster.withLock { $0 = true }
            await expectCode(.clientShutdown) { try await connecting.value }
        }

        // 2. disconnect() during connect()'s leader check.
        do {
            let server = try await FakeVSRServer.started()
            defer { Task { await server.stop() } }
            let inRoster = Locked(false)
            let releaseRoster = Locked(false)
            await server.respond { request in
                if request.code == CommandCode.getClusterMetadata.rawValue {
                    inRoster.withLock { $0 = true }
                    _ = await eventually(timeout: .seconds(5)) { releaseRoster.withLock { $0 } }
                    return .ok(FakeVSRServer.rosterBody([server.address]))
                }
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
            let client = makeSessionClient(server, heartbeatInterval: .milliseconds(30))
            defer { Task { await client.shutdown() } }
            let connecting = Task { try await client.connect() }
            #expect(await eventually { inRoster.withLock { $0 } })
            let disconnecting = Task { await client.disconnect() }
            #expect(await eventually { await client.core.lineage > 0 })
            releaseRoster.withLock { $0 = true }
            await disconnecting.value
            await expectCode(.notConnected) { try await connecting.value }
            #expect(await client.state == .disconnected)
        }

        // 3. shutdown() during login()'s leader check.
        do {
            let server = try await FakeVSRServer.started()
            defer { Task { await server.stop() } }
            let inRoster = Locked(false)
            let releaseRoster = Locked(false)
            await server.respond { request in
                if request.code == CommandCode.getClusterMetadata.rawValue {
                    inRoster.withLock { $0 = true }
                    _ = await eventually(timeout: .seconds(5)) { releaseRoster.withLock { $0 } }
                    return .ok(FakeVSRServer.rosterBody([server.address]))
                }
                return FakeVSRServer.defaultReply(request, address: server.address)
            }
            let client = makeSessionClient(server, autoLogin: nil)
            try await client.connect()
            let loggingIn = Task { try await client.login(username: "user1", password: "secret1") }
            #expect(await eventually { inRoster.withLock { $0 } })
            await client.shutdown()
            releaseRoster.withLock { $0 = true }
            await expectCode(.clientShutdown) { _ = try await loggingIn.value }
        }
    }

    /// `login()` must bound leader redirection and the follow-up
    /// `connect()` by its `requestTimeout` deadline instead of looping forever.
    @Test func loginEnforcesRequestTimeoutDuringLeaderRedirection() async throws {
        let follower = try await FakeVSRServer.started()
        let leader = try await FakeVSRServer.started()
        defer {
            Task {
                await follower.stop()
                await leader.stop()
            }
        }
        let roster = FakeVSRServer.rosterBody([follower.address, leader.address], leaderIndex: 1)
        await follower.respond { request in
            if request.code == CommandCode.getClusterMetadata.rawValue { return .ok(roster) }
            if request.code == CommandCode.bindSession.rawValue { return .close }
            return FakeVSRServer.defaultReply(request, address: follower.address)
        }
        await leader.respond { request in
            if request.code == CommandCode.bindSession.rawValue { return .close }
            return .close
        }
        let timeout: Duration = .milliseconds(300)
        let client = makeSessionClient(follower, autoLogin: nil, reconnection: true, maxRetries: nil, retryInterval: .milliseconds(10), requestTimeout: timeout)
        defer { Task { await client.shutdown() } }
        try await client.connect()

        let started = ContinuousClock.now
        await expectCode(.transientNotAccepted) {
            _ = try await client.login(username: "caller", password: "secret")
        }
        #expect(ContinuousClock.now - started < .seconds(2))
    }

    /// `login()` must not publish `.signedIn` or `.authenticated`
    /// while the leader check is still running, and a concurrent API call must
    /// wait until settlement finishes instead of running early or failing.
    @Test func loginPublishesSignedInOnlyAfterLeaderCheckAndHoldsConcurrentCalls() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let inRoster = Locked(false)
        let releaseRoster = Locked(false)
        await server.respond { request in
            if request.code == CommandCode.getClusterMetadata.rawValue {
                inRoster.withLock { $0 = true }
                _ = await eventually(timeout: .seconds(5)) { releaseRoster.withLock { $0 } }
                return .ok(FakeVSRServer.rosterBody([server.address]))
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = makeSessionClient(server, autoLogin: nil, requestTimeout: .seconds(3))
        defer { Task { await client.shutdown() } }
        try await client.connect()

        let signedInCount = Locked(0)
        let events = await client.events
        let watcher = Task {
            for await event in events {
                if event == .signedIn {
                    signedInCount.withLock { $0 += 1 }
                }
            }
        }
        defer { watcher.cancel() }

        let login = Task { try await client.login(username: "caller", password: "secret") }
        #expect(await eventually { inRoster.withLock { $0 } })

        // While the leader check is held, neither .signedIn nor .authenticated may appear.
        #expect(signedInCount.withLock { $0 } == 0)
        #expect(await client.state == .authenticating)

        // A concurrent call waits for the running login rather than executing early or failing.
        let concurrentCall = Task { try await client.getStreams() }
        #expect(await eventually { await client.core.hasSignInWaiters })
        #expect(await server.requests.filter { $0.code == CommandCode.getStreams.rawValue }.isEmpty)

        releaseRoster.withLock { $0 = true }
        _ = try await login.value
        _ = try await concurrentCall.value

        #expect(await eventually { signedInCount.withLock { $0 } == 1 })
        #expect(await client.state == .authenticated)
    }

    /// When a logout frame is written, its reply is lost, and reconnection
    /// times out, the client must withdraw automatic sign-in so later calls or
    /// `connect()` do not sign back in.
    @Test func lostLogoutReplyWithTimedOutReconnectDoesNotSignInLater() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let blockBind = Locked(true)
        await server.respond { request in
            if request.operation == .logout {
                return .close
            }
            if request.code == CommandCode.bindSession.rawValue {
                return blockBind.withLock({ $0 }) ? .stall : .status(IggyErrorCode.unauthenticated.rawValue)
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = makeSessionClient(server, reconnection: true, maxRetries: nil, retryInterval: .milliseconds(20), requestTimeout: .milliseconds(150))
        defer { Task { await client.shutdown() } }
        try await client.connect()

        await #expect(throws: IggyError.self) {
            try await client.logout()
        }
        blockBind.withLock { $0 = false }
        try await client.connect()

        #expect(await server.requests.filter { $0.operation == .register }.count == 1)
        #expect(await client.state == .connected)
    }

    /// When automatic reconnection is disabled and a logout reply is lost,
    /// calling `connect()` afterwards must connect without signing back in.
    @Test func lostLogoutReplyWithoutReconnectionThenConnectDoesNotSignIn() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        await server.respond { request in
            if request.operation == .logout {
                return .close
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = makeSessionClient(server, reconnection: false, requestTimeout: .seconds(1))
        defer { Task { await client.shutdown() } }
        try await client.connect()

        await expectCode(.disconnected) {
            try await client.logout()
        }
        try await client.connect()

        #expect(await server.requests.filter { $0.operation == .register }.count == 1)
        #expect(await client.state == .connected)
    }

    /// If a session reset happens while a logout is reconnecting (e.g. a data
    /// connection bind refused as unauthenticated), `establishSession` must
    /// confirm the logout instead of falling through to automatic sign-in.
    @Test func sessionResetDuringLogoutDoesNotTriggerAutoSignIn() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let inLogout = Locked(false)
        let releaseLogoutClose = AsyncSemaphore(permits: 0)
        await server.respond { request in
            if request.operation == .logout {
                inLogout.withLock { $0 = true }
                _ = try? await releaseLogoutClose.acquire(1, deadline: .now + .seconds(3))
                return .close
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = makeSessionClient(server, reconnection: true, maxRetries: nil, retryInterval: .milliseconds(20), requestTimeout: .seconds(2))
        defer { Task { await client.shutdown() } }
        try await client.connect()
        let identity = try #require(await client.core.sessionIdentity(at: 0))

        let loggingOut = Task { try await client.logout() }
        #expect(await eventually { inLogout.withLock { $0 } })
        await client.core.dataConnectionSessionEnded(for: identity)
        releaseLogoutClose.release(1)

        try await loggingOut.value
        #expect(await server.requests.filter { $0.operation == .register }.count == 1)
        #expect(await client.state != .authenticated)
    }

    /// When an explicit `login()` supersedes an in-flight automatic sign-in on
    /// `connectGate`, the live socket must be kept instead of closed so the
    /// explicit login does not pay another dial and handshake.
    @Test func concurrentExplicitLoginDuringAutoSignInReusesConnection() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let autoRegisterInFlight = Locked(false)
        let releaseAutoRegister = AsyncSemaphore(permits: 0)
        await server.respond { request in
            if request.operation == .register, !autoRegisterInFlight.exchange(true) {
                _ = try? await releaseAutoRegister.acquire(1, deadline: .now + .seconds(3))
                return .status(IggyErrorCode.transientNotAccepted.rawValue)
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = makeSessionClient(server, reconnection: true, maxRetries: 2, retryInterval: .milliseconds(20), requestTimeout: .seconds(2))
        defer { Task { await client.shutdown() } }

        let connecting = Task { try await client.connect() }
        #expect(await eventually { autoRegisterInFlight.withLock { $0 } })
        let loggingIn = Task { try await client.login(username: "caller", password: "secret") }
        #expect(await eventually { await client.core.connectGate.callerCount == 2 })
        releaseAutoRegister.release(1)

        _ = try? await connecting.value
        _ = try await loggingIn.value
        #expect(await client.state == .authenticated)
        #expect(await server.connectionCount == 1, "superseded auto sign-in closed the live socket and forced a second dial")
    }

    /// A failed logout that withdraws sign-in while keeping the connection open
    /// must publish `.signedOut` so subscribers and readers observe the sign-out.
    @Test func failedLogoutWithOpenConnectionPublishesSignedOut() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let dropFirstLogout = Locked(true)
        await server.respond { request in
            if request.operation == .logout {
                if dropFirstLogout.exchange(false) {
                    return .close
                }
                // After reconnecting and resuming the session on an open socket,
                // keep answering transiently until the logout deadline expires.
                return .status(IggyErrorCode.transientNotAccepted.rawValue)
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = makeSessionClient(server, reconnection: true, maxRetries: nil, retryInterval: .milliseconds(10), requestTimeout: .milliseconds(150))
        defer { Task { await client.shutdown() } }
        let events = Locked<[DiagnosticEvent]>([])
        let collector = Task {
            for await event in await client.events {
                events.withLock { $0.append(event) }
            }
        }
        defer { collector.cancel() }
        try await client.connect()

        await expectCode(.transientNotAccepted) {
            try await client.logout()
        }
        #expect(await client.state == .connected)
        #expect(await eventually { events.withLock { $0.contains(.signedOut) } }, "failed logout did not publish .signedOut")
    }

    /// A decoded refusal reply to logout (such as `invalidCommand` or
    /// `requestTooOld`) proves the server never ended the session, so the
    /// client must keep its local session and credentials intact.
    @Test func decodedLogoutRefusalKeepsLocalSession() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        await server.respond { request in
            if request.operation == .logout {
                return .status(IggyErrorCode.invalidCommand.rawValue)
            }
            return FakeVSRServer.defaultReply(request, address: server.address)
        }
        let client = makeSessionClient(server, reconnection: true, requestTimeout: .seconds(1))
        defer { Task { await client.shutdown() } }
        try await client.connect()

        await expectCode(.invalidCommand) {
            try await client.logout()
        }
        #expect(await client.state == .authenticated, "decoded logout refusal wrongly signed the client out locally")
        try await client.ping()
    }
}
