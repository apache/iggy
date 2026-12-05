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
import NIOPosix
import Testing

@testable import Iggy

/// One connection to a fake server and the session that its frames name.
private struct Link {
    let server: FakeVSRServer
    let connection: any IggyConnection
    private let session: Locked<ConsensusSession>

    init(_ server: FakeVSRServer, signedIn: Bool = true) async throws {
        self.server = server
        var session = ConsensusSession()
        if signedIn {
            try session.bind(1)
        }
        self.session = Locked(session)
        connection = try await NIOConnector().connect(
            to: try Endpoint(parsing: server.address), tls: nil, timeout: .seconds(2), noDelay: true)
    }

    /// The frame of the next request. Its payload names it to the script.
    func request(_ code: CommandCode = .getStats, _ name: String = "") throws -> VSRFrame.EncodedRequest {
        try session.withLock { session in
            try VSRFrame.encodeRequest(session: &session, code: code.rawValue, payload: Array(name.utf8))
        }
    }

    /// Sends a request and returns the body of its reply as text.
    func send(
        _ name: String, code: CommandCode = .getStats, timeout: Duration = .seconds(10), commits: Bool = false
    ) async throws -> String {
        try await send(request(code, name), timeout: timeout, commits: commits)
    }

    func send(_ request: VSRFrame.EncodedRequest, timeout: Duration = .seconds(10), commits: Bool = false) async throws -> String {
        let reply = try await connection.exchange(
            request.bytes, timeout: timeout, cancellation: request.deferredCancellation.map { DeferredCancellation(frame: $0, isAnswered: commits) })
        return String(decoding: try VSRFrame.decodeReply(header: reply.header[...], body: reply.body[...]), as: UTF8.self)
    }

    /// Whether the server got `count` requests.
    func received(_ count: Int) async -> Bool {
        await eventually { await server.requests.count == count }
    }
}

extension FakeVSRServer.Request {
    fileprivate var name: String { String(decoding: payload, as: UTF8.self) }
}

/// A peer that takes connections and reads nothing from them, so what a
/// client writes backs up in the sockets and then in the client.
private final class SilentPeer: Sendable {
    private let listener: any Channel
    private let accepted: Locked<[any Channel]>

    var address: String { "127.0.0.1:\(listener.localAddress?.port ?? 0)" }

    private init(listener: any Channel, accepted: Locked<[any Channel]>) {
        self.listener = listener
        self.accepted = accepted
    }

    static func started() async throws -> SilentPeer {
        let accepted = Locked<[any Channel]>([])
        let listener = try await ServerBootstrap(group: MultiThreadedEventLoopGroup.singleton)
            .serverChannelOption(.socketOption(.so_reuseaddr), value: 1)
            .childChannelOption(.autoRead, value: false)
            .childChannelInitializer { channel in
                accepted.withLock { $0.append(channel) }
                return channel.eventLoop.makeSucceededVoidFuture()
            }
            .bind(host: "127.0.0.1", port: 0).get()
        return SilentPeer(listener: listener, accepted: accepted)
    }

    func stop() async {
        try? await listener.close().get()
        for channel in accepted.withLock({ $0 }) {
            try? await channel.close().get()
        }
    }
}

/// The requests of one connection overlap, and what ends one of them leaves
/// the others alone. Mirrors the tests of `core/sdk/src/links/mux.rs`.
@Suite("Multiplexed connection", .serialized)
struct MultiplexingTests {
    /// Answers each request with its own name, but for those named in
    /// `unanswered`, until the test opens the gate of their name.
    private static func started(holding unanswered: Set<String> = []) async throws -> (link: Link, gates: Locked<Set<String>>) {
        let server = try await FakeVSRServer.started()
        let opened = Locked<Set<String>>([])
        await server.respond { request in
            let name = request.name
            if request.code == CommandCode.cancelDeferredRequest.rawValue {
                return .stall
            }
            while unanswered.contains(name), !opened.withLock({ $0.contains(name) }) {
                try? await Task.sleep(for: .milliseconds(2))
                // A test can end without opening every gate.
                if await server.openConnectionCount == 0 { return .stall }
            }
            return .ok(request.payload)
        }
        return (try await Link(server), opened)
    }

    @Test func repliesReachTheirRequestsInAnyOrder() async throws {
        let (link, gates) = try await Self.started(holding: ["first", "second"])
        defer { Task { await link.server.stop() } }
        let first = Task { try await link.send("first") }
        #expect(await link.received(1))
        let second = Task { try await link.send("second") }
        #expect(await link.received(2))

        #expect(try await link.send("third") == "third")
        gates.withLock { _ = $0.insert("second") }
        #expect(try await second.value == "second")
        gates.withLock { _ = $0.insert("first") }
        #expect(try await first.value == "first")
        #expect(await link.server.connectionCount == 1)
    }

    /// The caller that went away gets no reply, and neither does the next
    /// request get the reply that comes for it.
    @Test func aCancelledRequestEndsAlone() async throws {
        let (link, gates) = try await Self.started(holding: ["cancelled", "waiting"])
        defer { Task { await link.server.stop() } }
        let waiting = Task { try await link.send("waiting") }
        let cancelled = Task { try await link.send("cancelled") }
        #expect(await link.received(2))

        cancelled.cancel()
        await #expect(throws: CancellationError.self) { _ = try await cancelled.value }
        gates.withLock { _ = $0.insert("cancelled") }

        #expect(try await link.send("next") == "next")
        gates.withLock { _ = $0.insert("waiting") }
        #expect(try await waiting.value == "waiting")
        #expect(link.connection.isOpen)
    }

    @Test func aRequestCancelledBeforeItWasWrittenIsNotWritten() async throws {
        let (link, _) = try await Self.started()
        defer { Task { await link.server.stop() } }
        let cancelled = Task {
            withUnsafeCurrentTask { $0?.cancel() }
            return try await link.send("cancelled")
        }
        await #expect(throws: CancellationError.self) { _ = try await cancelled.value }
        #expect(try await link.send("next") == "next")
        #expect(await link.server.requests.map(\.name) == ["next"])
    }

    /// The peer answered another request meanwhile, so it lost one reply and
    /// is not gone.
    @Test func aRequestThatRanOutOfTimeEndsAlone() async throws {
        let (link, gates) = try await Self.started(holding: ["late", "waiting"])
        defer { Task { await link.server.stop() } }
        let waiting = Task { try await link.send("waiting") }
        #expect(await link.received(1))
        let late = Task { try await link.send("late", timeout: .milliseconds(200)) }
        #expect(await link.received(2))
        #expect(try await link.send("answered") == "answered")

        await expectCode(.disconnected) { _ = try await late.value }
        #expect(link.connection.isOpen)
        gates.withLock { _ = $0.insert("late") }
        #expect(try await link.send("next") == "next")
        gates.withLock { _ = $0.insert("waiting") }
        #expect(try await waiting.value == "waiting")
    }

    /// Nothing else waits on the connection, so nothing is lost with it, and
    /// the next request dials instead of waiting on a peer that is gone.
    @Test func aSilentPeerLosesTheConnectionWithItsOnlyRequest() async throws {
        let (link, _) = try await Self.started(holding: ["unanswered"])
        defer { Task { await link.server.stop() } }
        await expectCode(.disconnected) { _ = try await link.send("unanswered", timeout: .milliseconds(100)) }
        #expect(!link.connection.isOpen)
        await expectCode(.notConnected) { _ = try await link.send("next") }
        #expect(await link.server.requests.count == 1)
    }

    /// One lost reply does not end a poll that waits, but a silence that also
    /// ends a request written after it does: the peer is gone, and the poll
    /// must not hold the connection open for the rest of its wait.
    @Test func aSecondTimeoutInTheSameSilenceClosesTheConnection() async throws {
        let (link, _) = try await Self.started(holding: ["waiting", "lost", "lost too"])
        defer { Task { await link.server.stop() } }
        let waiting = Task { try await link.send("waiting") }
        #expect(await link.received(1))

        await expectCode(.disconnected) { _ = try await link.send("lost", timeout: .milliseconds(100)) }
        #expect(link.connection.isOpen)
        await expectCode(.disconnected) { _ = try await link.send("lost too", timeout: .milliseconds(100)) }
        #expect(!link.connection.isOpen)
        await expectCode(.disconnected) { _ = try await waiting.value }
    }

    /// A reply between two timeouts ends the silence, so neither closes the
    /// connection.
    @Test func aReplyEndsTheSilence() async throws {
        let (link, gates) = try await Self.started(holding: ["waiting", "lost", "lost too"])
        defer { Task { await link.server.stop() } }
        let waiting = Task { try await link.send("waiting") }
        #expect(await link.received(1))

        await expectCode(.disconnected) { _ = try await link.send("lost", timeout: .milliseconds(100)) }
        #expect(try await link.send("answered") == "answered")
        await expectCode(.disconnected) { _ = try await link.send("lost too", timeout: .milliseconds(100)) }

        #expect(link.connection.isOpen)
        gates.withLock { _ = $0.insert("waiting") }
        #expect(try await waiting.value == "waiting")
    }

    @Test func aLostConnectionFailsEveryRequestAtOnce() async throws {
        let (link, _) = try await Self.started(holding: ["first", "second"])
        defer { Task { await link.server.stop() } }
        let first = Task { try await link.send("first") }
        let second = Task { try await link.send("second") }
        #expect(await link.received(2))

        await link.server.closeAllConnections()

        await expectCode(.disconnected) { _ = try await first.value }
        await expectCode(.disconnected) { _ = try await second.value }
        #expect(!link.connection.isOpen)
        await expectCode(.notConnected) { _ = try await link.send("next") }
    }

    /// The server attaches an evicted connection to no session, so no request
    /// on it gets another answer.
    @Test func anEvictionAnswersEveryRequestAndClosesTheConnection() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        await server.respond { request in
            request.name == "evicted" ? .eviction(.staleClient) : .stall
        }
        let link = try await Link(server)
        let waiting = Task { try await link.send("waiting") }
        #expect(await link.received(1))

        await expectCode(.staleClient) { _ = try await link.send("evicted") }

        await expectCode(.staleClient) { _ = try await waiting.value }
        #expect(!link.connection.isOpen)
        #expect(await eventually { await server.openConnectionCount == 0 })
    }

    /// The server refuses a read with a reply, so a deferred request that
    /// waits on the connection did not cause an eviction that ends the
    /// session or the binding of it. The request only loses the connection,
    /// and a committing one may have stored its offset before.
    @Test(arguments: FakeVSRServer.sessionEndingEvictions + [.staleClient])
    func anEvictionOnlyTakesTheConnectionFromTheDeferredRequestsThatWaitOnIt(_ reason: VSRFrame.EvictionReason) async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        await server.respond { request in
            request.name == "evicted" ? .eviction(reason) : .stall
        }
        let link = try await Link(server)
        let read = Task { try await link.send("read", code: .pollMessagesDeferred) }
        let committing = Task { try await link.send("committing read", code: .fetchMessages, commits: true) }
        let waiting = Task { try await link.send("waiting") }
        #expect(await link.received(3))
        let refusal: IggyErrorCode = reason == .staleClient ? .staleClient : .unauthenticated

        await expectCode(refusal) { _ = try await link.send("evicted") }

        await expectCode(refusal) { _ = try await waiting.value }
        await expectCode(.disconnected) { _ = try await read.value }
        await expectCode(.disconnected) { _ = try await committing.value }
        #expect(!link.connection.isOpen)
    }

    /// Request ids repeat until a session is bound, so the late reply of a
    /// request without a session would answer the next one.
    @Test(arguments: [false, true])
    func aRequestWithoutASessionThatEndsWithoutItsReplyClosesTheConnection(cancelled: Bool) async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        await server.respond { _ in .stall }
        let link = try await Link(server, signedIn: false)
        let first = try link.request(.ping)
        #expect(try link.request(.ping).requestID == first.requestID)

        let abandoned = Task { try await link.send(first, timeout: cancelled ? .seconds(10) : .milliseconds(100)) }
        #expect(await link.received(1))
        if cancelled {
            abandoned.cancel()
            await #expect(throws: CancellationError.self) { _ = try await abandoned.value }
        } else {
            await expectCode(.disconnected) { _ = try await abandoned.value }
        }
        #expect(!link.connection.isOpen)
        await expectCode(.notConnected) { _ = try await link.send(first) }
    }

    /// The server can end the session of the connection as soon as it reads
    /// a logout. A logout that ends without its reply leaves the session of
    /// the connection unknown, so no other request may go over it. A request
    /// that waits keeps the timeout from reading as a silent peer.
    @Test(arguments: [false, true])
    func aLogoutThatEndsWithoutItsReplyClosesTheConnection(cancelled: Bool) async throws {
        let (link, _) = try await Self.started(holding: ["waiting", ""])
        defer { Task { await link.server.stop() } }
        let waiting = Task { try await link.send("waiting") }
        #expect(await link.received(1))

        let logout = Task { try await link.send("", code: .logoutUser, timeout: cancelled ? .seconds(10) : .milliseconds(200)) }
        #expect(await link.received(2))
        if cancelled {
            logout.cancel()
            await #expect(throws: CancellationError.self) { _ = try await logout.value }
        } else {
            await expectCode(.disconnected) { _ = try await logout.value }
        }

        #expect(!link.connection.isOpen)
        await expectCode(.disconnected) { _ = try await waiting.value }
        await expectCode(.notConnected) { _ = try await link.send("next") }
    }

    /// The server runs this many requests of one connection at once. One more
    /// waits for room, at most until its deadline, and is not written before.
    @Test func aRequestPastTheOnesTheServerRunsWaitsForRoom() async throws {
        let server = try await FakeVSRServer.started()
        defer { Task { await server.stop() } }
        let released = Locked(false)
        await server.respond { request in
            while !released.withLock({ $0 }) {
                try? await Task.sleep(for: .milliseconds(5))
                if await server.openConnectionCount == 0 { return .stall }
            }
            return .ok(request.payload)
        }
        let link = try await Link(server)
        let full = (0..<TCPConnection.maxRequestsInFlight).map { index in
            Task { try await link.send("\(index)", timeout: .seconds(30)) }
        }
        #expect(await link.received(full.count))

        await expectCode(.notConnected) { _ = try await link.send("refused", timeout: .milliseconds(100)) }
        let queued = Task { try await link.send("queued") }
        try await Task.sleep(for: .milliseconds(100))
        #expect(await server.requests.count == full.count)
        #expect(link.connection.isOpen)

        released.withLock { $0 = true }
        for (index, request) in full.enumerated() {
            #expect(try await request.value == "\(index)")
        }
        #expect(try await queued.value == "queued")
        #expect(await server.requests.last?.name == "queued")
    }

    /// A caller that leaves does not take its frame back, so the frames that
    /// wait to be written keep their room until they are written, as the
    /// write queue of the Rust SDK keeps it. A peer that reads nothing then
    /// holds the bytes of the connection at a bound: a request past it waits
    /// for room, at most until its deadline, and is not written.
    @Test func framesOfCallersThatLeftKeepTheirRoomUntilTheyAreWritten() async throws {
        let peer = try await SilentPeer.started()
        defer { Task { await peer.stop() } }
        let connection = try await NIOConnector().connect(
            to: try Endpoint(parsing: peer.address), tls: nil, timeout: .seconds(2), noDelay: true)
        defer { Task { await connection.close() } }
        var session = ConsensusSession()
        try session.bind(1)
        let payload = [UInt8](repeating: 0, count: 1 << 20)
        // Far more than the sockets of both ends take in.
        for _ in 0..<(2 * TCPConnection.maxQueuedWrites) {
            let frame = try VSRFrame.encodeRequest(session: &session, code: CommandCode.getStats.rawValue, payload: payload).bytes
            let caller = Task { try await connection.exchange(frame, timeout: .seconds(30)) }
            try await Task.sleep(for: .milliseconds(5))
            caller.cancel()
            _ = await caller.result
        }

        let frame = try VSRFrame.encodeRequest(session: &session, code: CommandCode.getStats.rawValue, payload: []).bytes
        await expectCode(.notConnected) { _ = try await connection.exchange(frame, timeout: .milliseconds(300)) }
        #expect(connection.isOpen)
    }

    /// The connection goes on without it, so the server must drop the request
    /// that nobody waits for, which otherwise could still store an offset.
    @Test(arguments: [false, true])
    func aDeferredRequestThatRanOutOfTimeIsCancelledOnTheServer(commits: Bool) async throws {
        let (link, _) = try await Self.started(holding: ["parked", "waiting"])
        defer { Task { await link.server.stop() } }
        let waiting = Task { try await link.send("waiting") }
        defer { waiting.cancel() }
        #expect(await link.received(1))

        await expectCode(.disconnected) {
            _ = try await link.send("parked", code: .pollMessagesDeferred, timeout: .milliseconds(100), commits: commits)
        }

        #expect(await link.received(3))
        let requests = await link.server.requests.dropFirst()
        #expect(requests.map(\.code) == [.pollMessagesDeferred, .cancelDeferredRequest].map(\CommandCode.rawValue))
        #expect(Set(requests.map(\.requestID)).count == 1)
        #expect(link.connection.isOpen)
    }

    /// A committing request gets one answer also when its session ended, so
    /// it goes on unless the caller ends it too. Other requests always do.
    @Test func theEndOfASessionEndsItsDeferredRequests() async throws {
        let (link, gates) = try await Self.started(holding: ["read", "committing read", "lost read", "other"])
        defer { Task { await link.server.stop() } }
        let other = Task { try await link.send("other") }
        let read = Task { try await link.send("read", code: .pollMessagesDeferred) }
        let committing = Task { try await link.send("committing read", code: .pollMessagesDeferred, commits: true) }
        #expect(await link.received(3))

        link.connection.endDeferredRequests(committing: false)
        await expectCode(.disconnected) { _ = try await read.value }
        gates.withLock { _ = $0.insert("committing read") }
        #expect(try await committing.value == "committing read")

        let lost = Task { try await link.send("lost read", code: .fetchMessages, commits: true) }
        #expect(await link.received(4))
        link.connection.endDeferredRequests(committing: true)
        await expectCode(.disconnected) { _ = try await lost.value }
        gates.withLock { _ = $0.insert("other") }
        #expect(try await other.value == "other")
        #expect(link.connection.isOpen)
    }

    /// The client ends the session of its deferred requests itself with a
    /// disconnect, and the server still holds them. Each one is cancelled on
    /// the server at once, so none can store an offset while the connection
    /// goes on with another request, and no deferred request goes out on the
    /// connection after it. The end of a session that the server ended
    /// cancels nothing, as the server dropped the reads itself.
    @Test func aSessionThatTheClientEndsCancelsItsDeferredRequestsOnTheServer() async throws {
        let (link, gates) = try await Self.started(holding: ["read", "committing read", "other"])
        defer { Task { await link.server.stop() } }
        let other = Task { try await link.send("other") }
        let read = Task { try await link.send("read", code: .pollMessagesDeferred) }
        #expect(await link.received(2))
        link.connection.endDeferredRequests(committing: false)
        await expectCode(.disconnected) { _ = try await read.value }
        let committing = Task { try await link.send("committing read", code: .fetchMessages, commits: true) }
        #expect(await link.received(3))
        #expect(await link.server.requests.filter { $0.code == CommandCode.cancelDeferredRequest.rawValue }.isEmpty)

        link.connection.endDeferredRequests(committing: true)

        await expectCode(.disconnected) { _ = try await committing.value }
        #expect(await link.received(4))
        let requests = await link.server.requests
        #expect(requests.last?.code == CommandCode.cancelDeferredRequest.rawValue)
        #expect(requests.last?.requestID == requests.first { $0.name == "committing read" }?.requestID)
        await expectCode(.notConnected) { _ = try await link.send("late", code: .pollMessagesDeferred) }
        gates.withLock { _ = $0.insert("other") }
        #expect(try await other.value == "other")
        #expect(await !link.server.requests.contains { $0.name == "late" })
        #expect(link.connection.isOpen)
    }
}
