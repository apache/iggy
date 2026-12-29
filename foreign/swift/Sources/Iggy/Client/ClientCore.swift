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
import Logging
import NIOConcurrencyHelpers
import NIOCore

/// The connection state machine behind ``IggyClient``: one connection, its
/// consensus session, the credentials to restore it with, and the cluster
/// roster to fail over to. Modelled on the Rust `TcpClient` and
/// `leader_aware`.
///
/// A reconnect binds the new connection to the session the lost one carried,
/// so a replicated write whose outcome is unknown goes again under its own
/// request id. When the server no longer holds the session, the client signs
/// in under a new one, and such a write ends with
/// ``IggyErrorCode/transientNotCommitted``.
///
/// One deliberate difference: the client reconnects lazily. Once a connection
/// is lost, or the server attaches it to no session any more, the client
/// reports itself disconnected, and the next request or heartbeat dials
/// again, then binds the session or signs in. The Rust SDK does that right
/// away. Either way no request goes out on the ended session, and every later
/// request waits for the new one.
actor ClientCore {
    typealias ExchangeReply = (body: [UInt8], commit: UInt64, version: ProtocolVersion)
    typealias ExchangeBufferReply = (body: ByteBuffer, commit: UInt64, version: ProtocolVersion)

    @inline(__always)
    static func copyBytes(_ buffer: ByteBuffer) -> [UInt8] {
        guard buffer.readableBytes > 0 else { return [] }
        return buffer.getBytes(at: buffer.readerIndex, length: buffer.readableBytes) ?? []
    }

    /// Backoff before replaying a request the server answered with an explicit
    /// transient frame. The reply arrives promptly, so a short pause keeps the
    /// replay from spinning while the primary catches up.
    static let notReadyRetryInterval: Duration = .milliseconds(50)
    /// How long a request replays "not accepted" on the same connection before
    /// the client re-checks cluster leadership.
    static let transientFailoverCheckInterval: Duration = .seconds(2)
    /// Bound on one dial while other endpoints are queued behind it.
    static let failoverDialTimeout: Duration = .seconds(2)
    /// How long to wait for a transiently leaderless cluster to elect.
    static let leaderlessWaitBudget: Duration = .seconds(5)
    static let leaderlessPollInterval: Duration = .milliseconds(250)
    static let maxLeaderRedirects = 3

    let configuration: ClientConfiguration
    let connector: any IggyConnector
    let logger: Logger

    /// Shutdown is final: a teardown or a dial that finishes afterwards must
    /// not make the client usable again, so no later write replaces it.
    private(set) var state: ClientState = .disconnected {
        didSet {
            if oldValue == .shutdown {
                state = .shutdown
            }
        }
    }
    private var connection: (any IggyConnection)?
    /// Counts the connections installed so far, so a request that failed on
    /// an old one does not tear down the one that replaced it.
    private var connectionEpoch: UInt64 = 0
    /// The address the connection was dialed at. A redirect can name the
    /// next address in `currentAddress` while a connection still stands.
    private var connectionAddress = ""
    /// Cached parsed socket address for the standing connection so coordinator
    /// reuse checks do not re-parse endpoint strings on every clustered send.
    private var connectionSocketAddress: SocketAddress?
    private var session: ConsensusSession
    private(set) var negotiatedProtocol: ProtocolVersion = .minimum
    private var currentAddress: String
    private var rosterEndpoints: [String] = []
    private var rememberedSignIn: (credentials: Credentials, userID: UInt32)?
    /// Withdraws configured auto-login after a logout or failed sign-in.
    /// A successful explicit sign-in supplies remembered credentials instead.
    private var signInWithdrawn = false
    /// A failed caller sign-in cannot be undone by disconnect and connect.
    private var explicitSignInRequired = false
    /// The password a committed change gave the configured auto-login user;
    /// the configuration cannot be rewritten and the old password is dead.
    private var configuredPassword: String?
    /// The name a committed rename gave the configured auto-login user.
    private var configuredUsername: String?
    private var connectedAt: ContinuousClock.Instant?
    private var redirects = 0
    /// Set by an explicit ``disconnect()`` and cleared by the caller's next
    /// ``connectByCaller()``: in between, nothing may bring the client back.
    private var disconnectedByCaller = false
    /// Active explicit `disconnect()` teardowns that `connectByCaller()` must
    /// wait for before clearing `disconnectedByCaller` and dialing.
    private var callerTeardownDepth = 0
    private var teardownWaiters: [UUID: CheckedContinuation<Void, Error>] = [:]
    var hasTeardownWaiters: Bool { !teardownWaiters.isEmpty }
    /// Active explicit `login()` calls settling on the leader, so concurrent
    /// calls wait instead of failing with `.disconnected` while `.authenticating`.
    private var explicitSignInCount = 0
    private var signInWaiters: [UUID: CheckedContinuation<Void, Error>] = [:]
    var hasSignInWaiters: Bool { !signInWaiters.isEmpty }
    /// In-flight clustered sends reusing the coordinator connection without
    /// taking `exchangeLock`. `disconnectTransport` waits for these to finish
    /// before closing the socket so teardown never cuts an active write.
    private var coordinatorReuseWrites = 0
    private var coordinatorReuseDraining = false
    private var coordinatorReuseDrainWaiters: [CheckedContinuation<Void, Never>] = []
    /// The session currently being logged out, so a lost logout reply only
    /// resumes that session and never triggers a fresh automatic sign-in.
    private var loggingOutSession: (clientID: UInt128Value, session: UInt64)?
    /// Raised by every sign-in and sign-out of the caller: a login, a logout
    /// or a disconnect. A call keeps the value it started under and ends once
    /// it changes, so no frame of it is written under a session the caller
    /// opened after it started.
    private(set) var lineage: UInt64 = 0
    private var eventSubscribers: [UUID: AsyncStream<DiagnosticEvent>.Continuation] = [:]
    /// Held by each request on the connection but a deferred one until its
    /// reply, so a sign-in, a bind and a teardown run alone and the writes of
    /// the session follow each other.
    private let exchangeLock = AsyncMutex()
    /// A register reply can bind the server connection before its caller
    /// resumes, so a second sign-in must wait for the first to settle it.
    private let signInLock = AsyncMutex()
    private let routingLock = AsyncMutex()
    let connectGate = SingleFlight<Void>()
    private let heartbeatHandler = NIOLockedValueBox<(@Sendable () async -> Bool)?>(nil)
    private var heartbeatTask: Task<Void, Never>?
    /// The highest metadata commit a reply reported. A route read before it
    /// may predate a change the client already saw, so it is read again.
    /// A session reset keeps it.
    private(set) var metadataWatermark: UInt64 = 0
    private nonisolated let metadataWatermarkBox = NIOLockedValueBox<UInt64>(0)
    nonisolated var currentMetadataWatermark: UInt64 { metadataWatermarkBox.withLockedValue { $0 } }
    /// Partitioning and consumer-group state that the typed calls share.
    nonisolated let groupState = ConsumerGroupState()
    nonisolated let pollRouter: PollRouter
    /// The racks of the nodes and the in-sync replicas that a client with a
    /// rack reads from. A client without one leaves it empty.
    nonisolated let racks = RackCache()
    /// The lanes of the replicated writes, with the writes whose outcome is
    /// unknown. Each of those blocks its lane until the caller resolves or
    /// abandons it.
    nonisolated let retainedWrites: RetainedWrites
    /// Bounded pool of reusable send frame buffers to avoid repeated large
    /// allocations and page faults on batches above the malloc mmap threshold.
    nonisolated let sendBufferPool = SendBufferPool()

    init(configuration: ClientConfiguration, connector: any IggyConnector, logger: Logger) {
        self.configuration = configuration
        self.connector = connector
        self.logger = logger
        currentAddress = configuration.address
        let session = ConsensusSession()
        self.session = session
        pollRouter = PollRouter(fence: session.clientID)
        retainedWrites = RetainedWrites(limits: configuration.pendingOperations)
    }

    // MARK: State and events

    var clientAddress: String? { connection?.localAddress }
    var serverAddress: String { currentAddress }

    func subscribeEvents() -> AsyncStream<DiagnosticEvent> {
        let id = UUID()
        let (stream, continuation) = AsyncStream<DiagnosticEvent>.makeStream(bufferingPolicy: .bufferingNewest(256))
        guard state != .shutdown else {
            // Nothing is published after shutdown, so the stream ends here
            // instead of leaving its reader waiting for a first event.
            continuation.finish()
            return stream
        }
        eventSubscribers[id] = continuation
        continuation.onTermination = { [weak self] _ in
            guard let self else { return }
            Task { await self.removeSubscriber(id) }
        }
        return stream
    }

    private func removeSubscriber(_ id: UUID) {
        eventSubscribers[id] = nil
    }

    private func publish(_ event: DiagnosticEvent) {
        for continuation in eventSubscribers.values {
            continuation.yield(event)
        }
    }

    // MARK: Exchange

    /// Sends a request and returns its reply body, reconnecting and replaying
    /// when the failure is one a fresh connection recovers from. One deadline,
    /// `requestTimeout` from now, covers the request and every reconnect,
    /// sign-in, leader check, and replay.
    ///
    /// A replicated write that may have reached the log before the connection
    /// was lost, or before an eviction ended its session, is replayed only
    /// under the same session. A lane takes one write at a time, so a write
    /// waits until the one before it has its outcome. A write of a lane whose
    /// outcome stays unknown is kept with its frame and fails with
    /// ``IggyErrorCode/operationUncertain``, as in the Rust SDK. Its lane
    /// refuses every later write with ``IggyErrorCode/laneBlocked`` until
    /// ``resolveOperation(_:deadline:)`` or an abandon. A write of a session
    /// that ended fails with ``IggyErrorCode/transientNotCommitted``, as no
    /// replay can prove its outcome. Either way it is never mistaken for a
    /// request that was not sent. A write of a lane first takes its place
    /// among the pending writes of ``ClientConfiguration/pendingOperations``.
    ///
    /// A cancelled caller gets `CancellationError`. The connection drops the
    /// reply of a request it already wrote, and goes on. A write of a lane
    /// that it may have sent stays in its lane as one with an unknown outcome.
    ///
    /// A request of a call made before the caller signed in or out ends with
    /// ``IggyErrorCode/unauthenticated``, or with
    /// ``IggyErrorCode/transientNotCommitted`` once it may have committed.
    ///
    /// `context` is the partition context a partition request carries; every
    /// replay keeps it. A read without one carries the metadata watermark.
    /// `limit` caps the request timeout for a caller with a budget of its
    /// own. `lineage` is the one the call started under; nil takes the
    /// current one, for a call of this one request. `partition` is the lane
    /// of a partition write. A metadata write takes the metadata lane.
    func exchange(
        code: UInt32, payload: [UInt8], context: PartitionContext = .empty, deadline limit: ContinuousClock.Instant? = nil,
        lineage captured: UInt64? = nil, lane partition: RetainedWrites.Lane? = nil,
        mayHaveWritten: NIOLockedValueBox<Bool>? = nil
    ) async throws -> [UInt8] {
        try await exchangeWithCommit(
            code: code, payload: payload, context: context, deadline: limit, lineage: captured, lane: partition, mayHaveWritten: mayHaveWritten
        ).body
    }

    /// ``exchange(code:payload:context:deadline:lineage:lane:)`` with the
    /// metadata commit that its reply names.
    func exchangeWithCommit(
        code: UInt32, payload: [UInt8], context: PartitionContext = .empty, deadline limit: ContinuousClock.Instant? = nil,
        lineage captured: UInt64? = nil, lane partition: RetainedWrites.Lane? = nil,
        mayHaveWritten: NIOLockedValueBox<Bool>? = nil
    ) async throws -> ExchangeReply {
        let lineage = captured ?? lineage
        let deadline = requestDeadline(within: limit)
        let reply: ExchangeBufferReply
        if let lane = RetainedWrites.lane(of: code, partition: partition) {
            reply = try await exchangeAdmitted(code: code, body: .encoded(payload), context: context, deadline: deadline, lineage: lineage, lane: lane)
        } else {
            reply = try await exchangeInLane(
                code: code, encoded: .bytes(payload), context: context, deadline: deadline, lineage: lineage, admission: .none,
                mayHaveWritten: mayHaveWritten)
        }
        return (body: Self.copyBytes(reply.body), commit: reply.commit, version: reply.version)
    }

    /// A write of `lane` that the call started under `lineage`, as
    /// ``exchange(code:payload:context:deadline:lineage:lane:)`` sends it.
    /// A ``WriteBody/deferred(size:encode:)`` or ``WriteBody/preframed(size:beforeWrite:encode:)``
    /// body is encoded only once the lane admits the write and its place among
    /// the pending writes is reserved, and outside the actor.
    nonisolated func exchangeWrite(
        code: UInt32, body: WriteBody, context: PartitionContext, deadline limit: ContinuousClock.Instant, lineage: UInt64, lane: RetainedWrites.Lane
    ) async throws -> [UInt8] {
        Self.copyBytes(try await exchangeWriteBuffer(code: code, body: body, context: context, deadline: limit, lineage: lineage, lane: lane))
    }

    nonisolated func exchangeWriteBuffer(
        code: UInt32, body: WriteBody, context: PartitionContext, deadline limit: ContinuousClock.Instant, lineage: UInt64, lane: RetainedWrites.Lane
    ) async throws -> ByteBuffer {
        try await exchangeAdmitted(code: code, body: body, context: context, deadline: requestDeadline(within: limit), lineage: lineage, lane: lane).body
    }

    /// Takes the turn of `lane`, then the place of the write among the
    /// pending writes, then encodes its body and exchanges it. A write that
    /// its lane refuses, or that waits, costs no encoding.
    private nonisolated func exchangeAdmitted(
        code: UInt32, body: WriteBody, context: PartitionContext, deadline: ContinuousClock.Instant, lineage: UInt64, lane: RetainedWrites.Lane
    ) async throws -> ExchangeBufferReply {
        try await checkCallGoesOn(lineage, code: code)
        try await retainedWrites.enter(lane, deadline: deadline)
        defer { retainedWrites.leave(lane) }
        let reservation = try await retainedWrites.reserve(bytes: VSRFrame.headerSize + body.size, deadline: deadline)
        let encoded: EncodedPayload
        do {
            encoded = try body.preparePayload()
        } catch {
            retainedWrites.free(reservation)
            throw error
        }
        return try await exchangeInLane(
            code: code, encoded: encoded, context: context, deadline: deadline, lineage: lineage, admission: .write(lane, reservation),
            beforeWrite: body.beforeWrite)
    }

    /// Replays the retained write `id` under its own request id until its
    /// final answer or `deadline`, as `resolve_operation` in the Rust SDK,
    /// which also bounds every replay and the wait for the connection. A
    /// write that committed, or that the server refused once it committed
    /// the refusal, leaves the client and frees its lane, and the refusal
    /// comes back as it is. A later resolution of it returns the same outcome
    /// and sends nothing. A write whose outcome is still unknown stays and
    /// fails with ``IggyErrorCode/operationUncertain`` again. A write of a
    /// session that ended can no longer be replayed, so it leaves the client
    /// and fails with ``IggyErrorCode/operationNotRetained``.
    func resolveOperation(_ id: UInt128Value, deadline: ContinuousClock.Instant) async throws {
        guard let write = try await retainedWrites.resume(id, deadline: deadline) else {
            return
        }
        defer { retainedWrites.leave(write.lane) }
        do {
            if let route = write.route, pollRouter.hasSeenCluster {
                try await pollRouter.resolveSend(write, route: route, deadline: deadline, lineage: lineage, coordinator: self)
            } else {
                _ = try await exchangeInLane(
                    code: write.code, encoded: .bytes(write.payload), context: write.context, deadline: deadline, lineage: lineage,
                    admission: .resolution(write))
            }
        } catch let error as IggyError {
            switch error.code {
            case .operationUncertain, .clientShutdown, .notConnected, .unauthenticated, .staleClient:
                // No answer of the server to the write came back, so its
                // outcome is still unknown.
                throw error
            case .transientNotCommitted:
                retainedWrites.release(id)
                throw IggyError(.operationNotRetained, context: "the session of the operation ended, so its outcome stays unknown: \(error)", operationID: id)
            default:
                retainedWrites.prove(write, refusal: error)
                throw error
            }
        }
        retainedWrites.prove(write, refusal: nil)
    }

    func checkCallGoesOn(_ lineage: UInt64, code: UInt32) throws {
        if state == .shutdown { throw IggyError(.clientShutdown) }
        if let refusal = lineageRefusal(lineage, code: code) { throw refusal }
        if disconnectedByCaller { throw IggyError(.notConnected) }
    }

    func finishClusterWrite(
        _ error: any Error, mayHaveCommitted: Bool, request: VSRFrame.EncodedRequest?, code: UInt32, context: PartitionContext,
        route: PollRouter.RouteKey, lane: RetainedWrites.Lane, reservation: RetainedWrites.Reservation
    ) -> any Error {
        ending(
            error, mayHaveCommitted: mayHaveCommitted, request: request, code: code, context: context, route: route,
            admission: .write(lane, reservation))
    }

    func isBoundToFrame(_ frame: VSRFrame.EncodedRequest) -> Bool {
        isOfBoundSession(frame)
    }

    func restampRequest(
        _ frame: inout VSRFrame.EncodedRequest, for identity: Responses.SessionIdentity, lineage captured: UInt64
    ) throws {
        guard isBound(to: identity) else {
            throw IggyError(.transientNotAccepted, context: "the route belongs to a replaced session")
        }
        guard identity.metadataWatermark >= metadataWatermark else {
            throw IggyError(.transientNotAccepted, context: "the route predates metadata commit \(metadataWatermark)")
        }
        if let refusal = lineageRefusal(captured, code: CommandCode.sendMessages.rawValue) {
            throw refusal
        }
        try frame.restamp(session: &session)
    }

    /// How a request holds its lane.
    private enum Admission {
        /// A read, a sign-in or a sign-out, which takes no lane.
        case none
        /// A new write, which holds the turn of its lane and its place among
        /// the pending writes.
        case write(RetainedWrites.Lane, RetainedWrites.Reservation)
        /// The replay of a kept write by its resolution, which holds the turn
        /// of its lane.
        case resolution(RetainedWrites.Write)
    }

    /// The exchange of a request with its `admission`. A new write whose
    /// outcome is unknown at its end, also after its caller was cancelled, is
    /// kept with its frame and its place before its lane takes the next
    /// write, as in the Rust SDK. Any other write gives its place back.
    private func exchangeInLane(
        code: UInt32, encoded: EncodedPayload, context: PartitionContext, deadline: ContinuousClock.Instant, lineage: UInt64, admission: Admission,
        beforeWrite: PreWriteFence? = nil, mayHaveWritten: NIOLockedValueBox<Bool>? = nil
    ) async throws -> ExchangeBufferReply {
        var outcome = RetryOutcome(beforeWrite: beforeWrite)
        var backoff = PollRouter.Backoff()
        let reads = context == .empty && ConsensusOperation.forCode(code) == .nonReplicated
        let context = reads ? Self.readContext(metadataWatermark) : context
        var failedEpoch = connectionEpoch
        var request: VSRFrame.EncodedRequest?
        if case .resolution(let retained) = admission {
            request = retained.request
            outcome.markUncertain()
        }
        do {
            try checkCallGoesOn(lineage, code: code)
            let reply = try await exchangeLoop(
                code: code, encoded: encoded, context: context, lineage: lineage, deadline: deadline, request: &request, failedEpoch: &failedEpoch,
                outcome: &outcome, backoff: &backoff, mayHaveWritten: mayHaveWritten)
            if case .write(_, let reservation) = admission {
                retainedWrites.free(reservation)
            }
            if case .preframed = encoded, let buffer = request?.buffer {
                request = nil
                sendBufferPool.release(buffer)
            }
            return reply
        } catch {
            throw ending(
                error, mayHaveCommitted: outcome.isUncertain || (error as? IggyError)?.code == .transientNotCommitted, request: request, code: code,
                context: context, admission: admission)
        }
    }

    /// What a request with `admission` ends with after `error`. A write of a
    /// lane that may have committed, stamped under the session that is still
    /// bound, is kept with its frame, as in the Rust SDK, and fails with
    /// ``IggyErrorCode/operationUncertain``, unless its caller was cancelled.
    /// A write of a session that ended can never be replayed.
    private func ending(
        _ error: any Error, mayHaveCommitted: Bool, request: VSRFrame.EncodedRequest?, code: UInt32, context: PartitionContext,
        route: PollRouter.RouteKey? = nil, admission: Admission
    ) -> any Error {
        if mayHaveCommitted {
            refreshTopicDiscovery(afterChanging: code)
        }
        let replayable = request.map { $0.clientID == session.clientID && $0.session == session.session } ?? false
        switch admission {
        case .none:
            return error
        case .resolution(let retained):
            // The client keeps it already, unless the caller abandoned it
            // during this replay.
            guard let failure = error as? IggyError, failure.code == .transientNotCommitted, replayable else {
                return error
            }
            return RetainedWrites.uncertain(retained, cause: "\(failure)")
        case .write(let lane, let reservation):
            guard mayHaveCommitted, replayable, let request else {
                retainedWrites.free(reservation)
                return error
            }
            let uncertain = retainedWrites.retain(
                RetainedWrites.Write(
                    request: request, code: code, context: context, lane: lane, reservation: reservation, route: route), cause: error)
            return error is IggyError ? uncertain : error
        }
    }

    /// Drops the cached partition counts once a change that can renumber
    /// partitions committed or may have committed, whether a typed, a raw or
    /// a resolved call sent it. A name and a numeric id can cache the same
    /// topic under two keys, so every topic goes.
    private func refreshTopicDiscovery(afterChanging code: UInt32) {
        switch CommandCode(rawValue: code) {
        case .createStream, .deleteStream, .createTopic, .deleteTopic, .createPartitions, .deletePartitions, .updateResource:
            groupState.invalidateTopicDiscovery()
        default:
            break
        }
    }

    /// Sends a request, and reconnects and replays it while the deadline lasts.
    private func exchangeLoop(
        code: UInt32, encoded: EncodedPayload, context: PartitionContext, lineage: UInt64, deadline: ContinuousClock.Instant,
        request: inout VSRFrame.EncodedRequest?, failedEpoch: inout UInt64, outcome: inout RetryOutcome, backoff: inout PollRouter.Backoff,
        mayHaveWritten: NIOLockedValueBox<Bool>? = nil
    ) async throws -> ExchangeBufferReply {
        // As in the Rust SDK, every lost connection is reconnected until the
        // deadline, so a write whose outcome is unknown keeps going under its
        // own session and request id.
        while true {
            do {
                return try await sendRaw(
                    code: code, encoded: encoded, context: context, lineage: lineage, deadline: deadline, request: &request, epoch: &failedEpoch,
                    outcome: &outcome, mayHaveWritten: mayHaveWritten)
            } catch let error as IggyError {
                // A cancelled caller cannot use a new connection: every exchange
                // it starts is abandoned at once. A write that it may have sent
                // keeps its outcome unknown, so its lane keeps it.
                if Task.isCancelled {
                    if error.code == .transientNotCommitted
                        || (error.isReconnectable && error.code != .staleClient && !replayAfterSessionResetIsSafe(code: code, error: error, outcome: outcome))
                    {
                        outcome.markUncertain()
                    }
                    throw CancellationError()
                }
                // A reply refused the request as a stale client before admission:
                // as in the Rust SDK the call ends with the refusal, read or
                // write, and the next request binds the session again or signs in.
                guard error.isReconnectable, error.code != .staleClient else {
                    throw error
                }
                // The server deduplicates by (client, request). A replay under a
                // new session gets a new identity, so it is safe only for what
                // provably never reached the log.
                let replay = replayAfterSessionResetIsSafe(code: code, error: error, outcome: outcome)
                let failure = replay ? error : IggyError(.transientNotCommitted, context: "command \(code) may have committed before: \(error)")
                if let refusal = lineageRefusal(lineage, code: code) {
                    throw replay ? refusal : failure
                }
                if code == CommandCode.getClusterMetadata.rawValue, !error.isConnectionLoss {
                    // An unauthenticated roster read cannot be repaired by a
                    // reconnect; it would re-issue the same read forever.
                    throw error
                }
                guard configuration.reconnection.enabled else {
                    throw replay ? IggyError(.disconnected, context: "automatic reconnection is disabled") : failure
                }
                let isLogin = CommandCode.isRegister(code)
                if !isLogin, loggingOutSession == nil, signInCredentials() == nil {
                    // With no credentials a reconnect cannot restore the session, so
                    // anything but a sign-in fails instead of replaying
                    // unauthenticated. The sign-in itself is the exception: the
                    // server stays silent on a transient register failure and
                    // relies on the client replaying it.
                    throw failure
                }
                if isLogin, connectGate.isActive {
                    // The sign-in ran inside a connect sweep, which owns the
                    // endpoint walk; the sweep reports the failure itself.
                    throw error
                }
                guard ContinuousClock.now < deadline else {
                    // Nothing is left of the deadline to reconnect in; the next
                    // request does it. As after a reconnect that outlasts the
                    // deadline, a request that can go again is not accepted.
                    throw replay ? IggyError(.transientNotAccepted, context: "the request deadline passed after: \(error)") : failure
                }
                if !replay {
                    // The request was written and lost, as the Rust SDK marks a
                    // call uncertain once a sent attempt lost its link: no later
                    // answer proves it never committed, so a refused replay is not
                    // stamped afresh.
                    outcome.markUncertain()
                }
                if ConsensusOperation.forCode(code) == .nonReplicated {
                    try await backoff.pause(after: failure, before: deadline)
                }
                let epoch = failedEpoch
                let reconnected: Void?
                do {
                    reconnected = try await withDeadline(deadline) { [self] in
                        // The retried sign-in is the sign-in: the reconnect must not
                        // run another one ahead of it.
                        try await self.reconnect(failedEpoch: epoch, code: code, cause: error)
                    }
                } catch let reconnectError as IggyError {
                    if !replay {
                        throw IggyError(.transientNotCommitted, context: "command \(code) may have committed before the reconnect failed: \(reconnectError)")
                    }
                    if let refusal = lineageRefusal(lineage, code: code) {
                        throw refusal
                    }
                    if reconnectError.isCredentialRejection {
                        throw Self.signInRefused(reconnectError)
                    }
                    throw outcome.observe(reconnectError)
                }
                if let refusal = lineageRefusal(lineage, code: code) {
                    throw replay ? refusal : failure
                }
                guard reconnected != nil else {
                    // A request that was not sent is refused as not accepted: the
                    // reconnect may still finish, so a retry can succeed.
                    throw IggyError(
                        replay ? .transientNotAccepted : failure.code, context: "the request deadline passed while reconnecting after: \(error)")
                }
                if let retained = request, retained.clientID == session.clientID,
                    retained.session == (session.session ?? 0) || retained.operation == .register
                {
                    // The session was resumed: the request goes again as it was
                    // stamped, and the server answers it from its reply cache if
                    // it committed.
                } else if replay {
                    if let frame = request {
                        encoded.recycle(frame.buffer)
                    }
                    request = nil
                } else {
                    logger.warning("Reconnected under a new session, but the outcome of command \(code) is unknown: replaying it could apply it twice")
                    throw failure
                }
            }
        }
    }

    /// One attempt on the current connection with no reconnect, failover, or
    /// replay, for the route lookups and the polls that `PollRouter` retries
    /// itself, bounded by `limit` when the caller has a budget. `notPrimary`
    /// is graded as on the retried path.
    func exchangeOnce(
        code: UInt32, payload: [UInt8], context: PartitionContext, deadline limit: ContinuousClock.Instant? = nil, lineage captured: UInt64? = nil
    ) async throws -> [UInt8] {
        Self.copyBytes(try await exchangeOnceBuffer(code: code, payload: payload, context: context, deadline: limit, lineage: captured))
    }

    func exchangeOnceBuffer(
        code: UInt32, payload: [UInt8], context: PartitionContext, deadline limit: ContinuousClock.Instant? = nil, lineage captured: UInt64? = nil
    ) async throws -> ByteBuffer {
        if state == .shutdown { throw IggyError(.clientShutdown) }
        if let refusal = lineageRefusal(captured ?? lineage, code: code) { throw refusal }
        if disconnectedByCaller { throw IggyError(.notConnected) }
        var request: VSRFrame.EncodedRequest?
        var epoch = connectionEpoch
        var outcome = RetryOutcome()
        let now = ContinuousClock.now
        let attempted = try await attempt(
            code: code, encoded: .bytes(payload), context: context, lineage: captured ?? lineage, request: &request, epoch: &epoch, outcome: &outcome,
            transientDeadline: now, readDeadline: requestDeadline(within: limit), replaysUncommitted: false)
        switch attempted {
        case .success(let reply):
            return reply.body
        case .failure(let error):
            dropConnection(after: error, epoch: epoch)
            try Task.checkCancellation()
            throw Self.graded(error)
        }
    }

    func exchangeBuffer(
        code: UInt32, payload: [UInt8], context: PartitionContext = .empty, deadline limit: ContinuousClock.Instant? = nil,
        lineage captured: UInt64? = nil, lane partition: RetainedWrites.Lane? = nil
    ) async throws -> ByteBuffer {
        let lineage = captured ?? lineage
        let deadline = requestDeadline(within: limit)
        if let lane = RetainedWrites.lane(of: code, partition: partition) {
            return try await exchangeAdmitted(code: code, body: .encoded(payload), context: context, deadline: deadline, lineage: lineage, lane: lane).body
        }
        return try await exchangeInLane(
            code: code, encoded: .bytes(payload), context: context, deadline: deadline, lineage: lineage, admission: .none
        ).body
    }

    private nonisolated func requestDeadline(within limit: ContinuousClock.Instant?) -> ContinuousClock.Instant {
        let full = ContinuousClock.now + configuration.requestTimeout
        return limit.map { min($0, full) } ?? full
    }

    var bindSecret: [UInt8] { session.bindSecret }

    /// The connection that stands now, by the epoch it was installed at, the
    /// address it was dialed at and the address it reached; nil while none
    /// stands. Requests made between two reads that agree all ran on that
    /// connection.
    var standingConnection: (epoch: UInt64, address: String, reached: String?)? {
        connection.map { (connectionEpoch, connectionAddress, $0.remoteAddress) }
    }

    /// The bound session as a data connection binds to it, at the metadata
    /// watermark `metadataOp`. Nil while no session is bound.
    func sessionIdentity(at metadataOp: UInt64) -> Responses.SessionIdentity? {
        session.session.map { Responses.SessionIdentity(clientID: session.clientID, session: $0, metadataWatermark: metadataOp) }
    }

    /// The connection for a deferred request of the session `identity` names,
    /// with the epoch it was installed at. The request does not wait for the
    /// exchange lock, so there is none before the connection is bound to that
    /// session: the request could overtake the bind.
    func signedInConnection(for identity: Responses.SessionIdentity) -> (connection: any IggyConnection, epoch: UInt64)? {
        guard state == .authenticated, let connection, isBound(to: identity) else {
            return nil
        }
        return (connection, connectionEpoch)
    }

    /// Acquires a reuse slot on the bound coordinator connection when it
    /// already stands at `endpoint`, so a clustered send whose partition
    /// primary is the coordinator node reuses it without serializing on
    /// `exchangeLock` while still keeping teardown from closing the socket
    /// under an active write. Every non-nil return must pair with
    /// ``endCoordinatorReuseWrite()``.
    var isCoordinatorReuseDraining: Bool {
        coordinatorReuseDraining
    }

    func beginCoordinatorReuseWrite(
        for identity: Responses.SessionIdentity, at endpoint: String, socket: SocketAddress? = nil
    ) -> (connection: any IggyConnection, epoch: UInt64)? {
        guard !coordinatorReuseDraining,
            let signedIn = signedInConnection(for: identity),
            standsAt(endpoint: endpoint, socket: socket, reached: signedIn.connection.remoteAddress)
        else {
            return nil
        }
        coordinatorReuseWrites += 1
        return signedIn
    }

    func reacquireCoordinatorReuseWrite(for identity: Responses.SessionIdentity, epoch: UInt64) -> Bool {
        guard !coordinatorReuseDraining,
            connectionEpoch == epoch,
            signedInConnection(for: identity) != nil
        else {
            return false
        }
        coordinatorReuseWrites += 1
        return true
    }

    func endCoordinatorReuseWrite() {
        coordinatorReuseWrites -= 1
        if coordinatorReuseWrites == 0, !coordinatorReuseDrainWaiters.isEmpty {
            let waiters = coordinatorReuseDrainWaiters
            coordinatorReuseDrainWaiters.removeAll()
            for waiter in waiters {
                waiter.resume()
            }
        }
    }

    private func waitForCoordinatorReuseWrites() async {
        guard coordinatorReuseWrites > 0 else {
            return
        }
        await withCheckedContinuation { continuation in
            if coordinatorReuseWrites == 0 {
                continuation.resume()
            } else {
                coordinatorReuseDrainWaiters.append(continuation)
            }
        }
    }

    private func standsAt(endpoint: String, socket: SocketAddress?, reached: String?) -> Bool {
        if let socket, let connectionSocketAddress {
            return socket == connectionSocketAddress
        }
        return stands(at: endpoint, dialed: connectionAddress, reached: reached)
    }

    /// What `error` of a deferred request of the session `identity` names
    /// tells about the connection of `epoch` that carried it. A connection
    /// that closed is dropped. So is one that the server attaches to that
    /// session no more, unless the caller ends the session: it signed in or
    /// out since the request started under `started`.
    func deferredRequestFailed(
        with error: IggyError, on epoch: UInt64, for identity: Responses.SessionIdentity, lineage started: UInt64
    ) async {
        guard epoch == connectionEpoch, let connection else {
            return
        }
        let refused = error.code == .staleClient || error.code == .unauthenticated
        let detached = refused && started == lineage && state == .authenticated && isBound(to: identity)
        guard detached || !connection.isOpen else {
            return
        }
        dropConnection(epoch: epoch)
        await connection.retire()
    }

    /// Drops the coordinator connection and session when a data connection
    /// bind for `identity` was refused with `unauthenticated`, so later calls
    /// sign in under a fresh session instead of retrying the dead one.
    func dataConnectionSessionEnded(for identity: Responses.SessionIdentity) async {
        guard isBound(to: identity), state != .shutdown else {
            return
        }
        let old = connection
        dropConnection(epoch: connectionEpoch)
        resetSession(endDeferred: true)
        await old?.retire()
    }

    private func isBound(to identity: Responses.SessionIdentity) -> Bool {
        session.clientID == identity.clientID && session.session == identity.session
    }

    /// Stamps a frame that does not take the exchange lock, for the session
    /// `identity` names. Every request takes the next id of the session's
    /// counter, so no two on one connection share an id. A session that was
    /// replaced or is not bound, or a route older than the newest metadata
    /// commit, is refused as not accepted, since nothing was written. A call
    /// that started under an older `lineage` is refused as unauthenticated.
    func stampRequest(
        code: UInt32, payload: [UInt8], context: PartitionContext, for identity: Responses.SessionIdentity, lineage captured: UInt64
    ) throws -> VSRFrame.EncodedRequest {
        try stampRequest(code: code, encoded: .bytes(payload), context: context, for: identity, lineage: captured)
    }

    func stampRequest(
        code: UInt32, encoded: EncodedPayload, context: PartitionContext, for identity: Responses.SessionIdentity, lineage captured: UInt64
    ) throws -> VSRFrame.EncodedRequest {
        guard isBound(to: identity) else {
            throw IggyError(.transientNotAccepted, context: "the route belongs to a replaced session")
        }
        guard identity.metadataWatermark >= metadataWatermark else {
            throw IggyError(.transientNotAccepted, context: "the route predates metadata commit \(metadataWatermark)")
        }
        if let refusal = lineageRefusal(captured, code: code) {
            throw refusal
        }
        return try stamp(code: code, encoded: encoded, context: context)
    }

    func stampFrameBuffer(
        code: UInt32, frame: ByteBuffer, context: PartitionContext, for identity: Responses.SessionIdentity, lineage captured: UInt64
    ) throws -> VSRFrame.EncodedRequest {
        guard isBound(to: identity) else {
            throw IggyError(.transientNotAccepted, context: "the route belongs to a replaced session")
        }
        guard identity.metadataWatermark >= metadataWatermark else {
            throw IggyError(.transientNotAccepted, context: "the route predates metadata commit \(metadataWatermark)")
        }
        if let refusal = lineageRefusal(captured, code: code) {
            throw refusal
        }
        return try VSRFrame.stampFrame(session: &session, code: code, frame: frame, partitionContext: sentContext(context, code: code, payload: nil))
    }

    /// The context of a read without a partition context, as `read_context`
    /// in the Rust SDK: a replica answers it only once it has applied the
    /// metadata commits up to `watermark`, which the client already saw.
    static func readContext(_ watermark: UInt64) -> PartitionContext {
        PartitionContext(incarnation: 0, ownerGeneration: 0, metadataOp: watermark)
    }

    private func stamp(code: UInt32, encoded: EncodedPayload, context: PartitionContext) throws -> VSRFrame.EncodedRequest {
        switch encoded {
        case .bytes(let payload):
            return try VSRFrame.encodeRequest(
                session: &session, code: code, payload: payload, partitionContext: sentContext(context, code: code, payload: payload))
        case .preframed(let slot):
            let frame = try slot.take()
            do {
                return try VSRFrame.stampFrame(
                    session: &session, code: code, frame: frame, partitionContext: sentContext(context, code: code, payload: nil))
            } catch {
                slot.put(frame)
                throw error
            }
        }
    }

    /// The context that `code` goes out with. The server binds a group offset
    /// write with owner generation 0 to the owner of the session only when it
    /// installed that owner at or before the metadata op of the write. The
    /// register or the join that installs it raises the watermark with its
    /// reply, and no frame of a session is stamped before its register reply,
    /// so such a write takes the newer of its op and the watermark. The
    /// incarnation stays, so a write of an earlier history is still refused.
    ///
    /// A fetch names only the watermark, read at each stamp, so every attempt
    /// names the commits the session saw before it.
    private func sentContext(_ context: PartitionContext, code: UInt32, payload: [UInt8]?) -> PartitionContext {
        if code == CommandCode.fetchMessages.rawValue || code == CommandCode.fetchMessagesFromReplica.rawValue {
            return Self.readContext(metadataWatermark)
        }
        let writesOffset = code == CommandCode.storeConsumerOffset.rawValue || code == CommandCode.deleteConsumerOffset.rawValue
        guard writesOffset, context.ownerGeneration == 0, let payload,
            (try? RawRequest.consumerTarget(payload))?.consumerKind == Consumer.Kind.consumerGroup.rawValue
        else {
            return context
        }
        return PartitionContext(incarnation: context.incarnation, ownerGeneration: 0, metadataOp: max(context.metadataOp, metadataWatermark))
    }

    /// Whether the client comes back on its own: it is signed in, or a
    /// request or the heartbeat reconnects and signs it in again. A client
    /// that is shut down, that the caller disconnected, or that has no
    /// reconnection or no credentials only comes back when the caller acts.
    var canRecover: Bool {
        switch state {
        case .shutdown: false
        case .authenticated: true
        case .disconnected, .connecting, .connected, .authenticating:
            !disconnectedByCaller && configuration.reconnection.enabled && signInCredentials() != nil
        }
    }

    /// The refusal of a call that started under `captured` once the caller
    /// signed in or out since: nothing of it may be written any more.
    func lineageRefusal(_ captured: UInt64, code: UInt32? = nil) -> IggyError? {
        guard captured != lineage else {
            return nil
        }
        let context = code.map { "after command \($0) was issued" } ?? "while the call was waiting"
        return IggyError(.unauthenticated, context: "the caller signed in or out \(context)")
    }

    /// The refusal that ends the retries of a call that started under
    /// `captured`: that of ``lineageRefusal(_:code:)``, or the shutdown of the
    /// client.
    func callRefusal(_ captured: UInt64, code: UInt32) -> IggyError? {
        state == .shutdown ? IggyError(.clientShutdown) : lineageRefusal(captured, code: code)
    }

    /// Dials `address` with the client's TLS, for a data connection. A host
    /// that drops the dial without a reset holds it until the timeout, so
    /// the dial gets no longer than is left before `deadline`, which the
    /// call that needs the connection sets. Nil when nothing is left.
    func dial(_ address: String, deadline: ContinuousClock.Instant) async throws -> (any IggyConnection)? {
        let timeout = min(configuration.connectTimeout, deadline - .now)
        guard timeout > .zero else {
            return nil
        }
        return try await connector.connect(
            to: try Endpoint(parsing: address), tls: configuration.tls, timeout: timeout, noDelay: configuration.noDelay)
    }

    /// Fails fast with the error the Rust SDK raises for the state, after
    /// bringing back a connection that dropped on its own. A reply timeout, a
    /// cancelled request, or an outage longer than the request timeout leaves
    /// the client disconnected, and with credentials to sign in again the
    /// next typed call reconnects instead of failing until ``connect()``. A
    /// reconnect that outlasts the request timeout, or `limit` of a caller
    /// with a budget of its own, refuses the call as not accepted, since
    /// nothing was sent, and one whose sign-in the server refused ends it as
    /// unauthenticated.
    ///
    /// Returns the lineage the call started under, read before the reconnect
    /// can wait for a sign-in of the caller, so that no request of the call
    /// is written under the session that sign-in opens.
    func requireAuthenticated(under captured: UInt64? = nil, within limit: ContinuousClock.Instant? = nil) async throws -> UInt64 {
        if let captured, let refusal = lineageRefusal(captured) {
            throw refusal
        }
        let started = captured ?? lineage
        let deadline = requestDeadline(within: limit)
        if explicitSignInCount > 0 {
            let finished: Void? = try await withDeadline(deadline) { [self] in
                try await self.waitForExplicitSignIn()
            }
            if let refusal = lineageRefusal(started) { throw refusal }
            if finished == nil {
                throw IggyError(.transientNotAccepted, context: "the request deadline passed while waiting for sign-in")
            }
        }
        switch state {
        case .disconnected, .connecting, .authenticating:
            if !disconnectedByCaller, configuration.reconnection.enabled, signInCredentials() != nil {
                let reconnected: Void?
                do {
                    reconnected = try await withDeadline(deadline) { [self] in
                        try await self.connect()
                    }
                } catch {
                    if let refusal = lineageRefusal(started) { throw refusal }
                    if let refusal = error as? IggyError, refusal.isCredentialRejection {
                        throw Self.signInRefused(refusal)
                    }
                    throw error
                }
                if let refusal = lineageRefusal(started) { throw refusal }
                if reconnected == nil {
                    throw IggyError(.transientNotAccepted, context: "could not reconnect within the request timeout")
                }
            }
        default:
            break
        }
        if let refusal = lineageRefusal(started) { throw refusal }
        switch state {
        case .shutdown:
            throw IggyError(.clientShutdown)
        case .disconnected, .connecting, .authenticating:
            throw IggyError(disconnectedByCaller ? .notConnected : .disconnected)
        case .connected:
            throw IggyError(.unauthenticated)
        case .authenticated:
            return started
        }
    }

    private func waitForExplicitSignIn() async throws {
        while explicitSignInCount > 0 && state != .shutdown {
            let id = UUID()
            try await withTaskCancellationHandler {
                try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
                    if explicitSignInCount == 0 || state == .shutdown {
                        continuation.resume()
                    } else {
                        signInWaiters[id] = continuation
                    }
                }
            } onCancel: {
                Task { await self.cancelSignInWaiter(id) }
            }
        }
    }

    private func cancelSignInWaiter(_ id: UUID) {
        if let waiter = signInWaiters.removeValue(forKey: id) {
            waiter.resume(throwing: CancellationError())
        }
    }

    private func resumeSignInWaiters() {
        let waiters = signInWaiters.values
        signInWaiters.removeAll()
        for waiter in waiters {
            waiter.resume()
        }
    }

    /// Replaces the connection a request failed on. Serialized, so callers
    /// that failed together reconnect once.
    private func reconnect(failedEpoch: UInt64, code: UInt32, cause: IggyError) async throws {
        try await routingLock.lock()
        defer { routingLock.unlock() }
        // Another caller may have reconnected while this one waited for the
        // lock; its connection is not the one that failed.
        if failedEpoch == connectionEpoch {
            await disconnectTransport()
        }
        logger.info("Reconnecting to the server", metadata: ["server_address": "\(currentAddress)", "error": "\(cause)"])
        try await connect(skipAutoLogin: CommandCode.isRegister(code), forLogout: code == CommandCode.logoutUser.rawValue)
    }

    /// The end of a call that waited for a reconnect whose sign-in the server
    /// refused: no session comes back until the caller signs in, so the call
    /// is unauthenticated, with the refusal as its cause.
    private static func signInRefused(_ refusal: IggyError) -> IggyError {
        IggyError(.unauthenticated, context: "the automatic sign-in was refused: \(refusal)")
    }

    /// Whether replaying `code` after reconnecting with a new session cannot
    /// apply it twice. A write can be replayed only while no earlier attempt
    /// may have committed and `error` proves that this one was not written.
    private func replayAfterSessionResetIsSafe(code: UInt32, error: IggyError, outcome: RetryOutcome) -> Bool {
        if CommandCode.isRegister(code) {
            return true
        }
        let operation = ConsensusOperation.forCode(code)
        if operation == .nonReplicated || operation == .logout {
            return true
        }
        guard !outcome.isUncertain else {
            return false
        }
        switch error.code {
        case .notConnected, .cannotEstablishConnection, .unauthenticated:
            return true
        default:
            return false
        }
    }

    /// One request against the current connection, bounded by `deadline`
    /// across every same-connection replay and every leader failover. `epoch`
    /// reports the connection the last attempt ran on.
    private func sendRaw(
        code: UInt32, encoded: EncodedPayload, context: PartitionContext, lineage: UInt64, deadline: ContinuousClock.Instant,
        request: inout VSRFrame.EncodedRequest?, epoch: inout UInt64, outcome: inout RetryOutcome,
        mayHaveWritten: NIOLockedValueBox<Bool>? = nil
    ) async throws -> ExchangeBufferReply {
        switch state {
        case .shutdown:
            throw IggyError(.clientShutdown)
        case .disconnected, .connecting:
            throw IggyError(.notConnected)
        default:
            break
        }
        let clock = ContinuousClock()
        let isLogin = CommandCode.isRegister(code)
        var walk = RosterWalk()
        var refused: IggyError?
        var reserveBackoff = PollRouter.Backoff()
        while true {
            if let refused, deadline - clock.now < Self.notReadyRetryInterval {
                // An attempt sent with a sliver of the budget would time out
                // and prove less than the refusal does.
                throw refused
            }
            let transientDeadline = isLogin ? deadline : min(deadline, clock.now + Self.transientFailoverCheckInterval)
            let attempted = try await attempt(
                code: code, encoded: encoded, context: context, lineage: lineage, request: &request, epoch: &epoch, outcome: &outcome,
                transientDeadline: transientDeadline,
                readDeadline: deadline, replaysUncommitted: true, refused: refused, mayHaveWritten: mayHaveWritten)
            switch attempted {
            case .success(let reply):
                if (code == CommandCode.changePassword.rawValue || code == CommandCode.updateResource.rawValue),
                    case .bytes(let payload) = encoded
                {
                    refreshCredentials(afterCommitting: code, payload: payload)
                }
                refreshTopicDiscovery(afterChanging: code)
                return reply
            case .failure(let failure):
                let error = outcome.observe(Self.graded(failure))
                if error.code == .freeSpaceReserveReached, clock.now < deadline {
                    // The primary has no room on its data disk and stored
                    // nothing. It is still the primary, so the request goes
                    // out again without a failover. The pause runs outside the
                    // exchange lock, so other calls of the client go on. The
                    // frame takes new ids under the lock before it goes out
                    // again, as a queued caller may have spent a later id
                    // meanwhile. The mark stays on the frame, so a reconnect
                    // that resends it also stamps it afresh.
                    refused = error
                    request?.needsRestamp = true
                    try await reserveBackoff.pause(after: error, before: deadline)
                    continue
                }
                guard error.code == .transientNotAccepted || failure.code == .notPrimary, !isLogin, clock.now < deadline else {
                    dropConnection(after: failure, epoch: epoch)
                    // A lost connection goes back as it is, so the caller
                    // reconnects even once the outcome is unknown.
                    throw failure.isConnectionLoss ? failure : error
                }
                if code == CommandCode.getClusterMetadata.rawValue {
                    throw error
                }
                try Task.checkCancellation()
                refused = error
                let from = walk
                let refusedEpoch = epoch
                let moved: (moved: Bool, walk: RosterWalk)?
                do {
                    moved = try await withDeadline(deadline, { [self] in try await self.failOver(from, refusedEpoch: refusedEpoch) })
                } catch let failed as IggyError where outcome.isUncertain && !failed.isReconnectable {
                    // A failover that ends in a refusal, such as every node
                    // refusing the sign-in mid view change, proves nothing
                    // about the attempt that may have committed. A lost
                    // connection goes back as it is, for the reconnect.
                    throw outcome.observe(failed)
                }
                guard let step = moved else {
                    throw error
                }
                walk = step.walk
                guard step.moved || rosterEndpoints.count <= 1 else {
                    throw error
                }
                if outcome.isUncertain {
                    guard let retained = request, retained.clientID == session.clientID, retained.session == session.session else {
                        throw error
                    }
                } else {
                    // A queued caller may have spent a later id during failover.
                    // Only a request proved unaccepted can be stamped afresh.
                    if let frame = request {
                        encoded.recycle(frame.buffer)
                    }
                    request = nil
                }
                if !step.moved {
                    // A single node: partition materialisation can outlast the
                    // short retry window, so keep replaying until the budget ends.
                    try? await Task.sleep(until: min(clock.now + Self.notReadyRetryInterval, deadline), clock: clock)
                    try Task.checkCancellation()
                }
            }
        }
    }

    /// Drops the connection of `epoch` if it closed, so the next request
    /// dials. One that a request left without a reply goes on.
    private func dropConnection(after error: IggyError, epoch: UInt64) {
        if error.code == .disconnected || error.code == .notConnected, connection?.isOpen == false {
            dropConnection(epoch: epoch)
        }
    }

    /// Drops the connection of `epoch` unless another one replaced it, and
    /// reports the client disconnected.
    private func dropConnection(epoch: UInt64) {
        guard epoch == connectionEpoch, connection != nil, state != .shutdown else {
            return
        }
        connection = nil
        connectionSocketAddress = nil
        state = .disconnected
        publish(.disconnected)
    }

    /// `notPrimary` takes the `transientNotAccepted` path, as in the Rust SDK:
    /// neither was admitted, and the primary is found by moving to another
    /// node. Unlike a not-accepted refusal it is not replayed on the same node
    /// first, since a backup keeps refusing until the view changes.
    static func graded(_ failure: IggyError) -> IggyError {
        guard failure.code == .notPrimary else {
            return failure
        }
        return IggyError(.transientNotAccepted, context: "\(failure)")
    }

    /// Whether an eviction read as `answer` ends the session of a replicated
    /// write, as `noSession`, `sessionTooLow`, `sessionReleaseMismatch`,
    /// `userInactive` and `sessionError` do. Every replicated operation is a
    /// write here, also a segment deletion, which is neither a metadata nor a
    /// partition operation.
    static func endsSessionOfWrite(_ answer: IggyError, _ operation: ConsensusOperation) -> Bool {
        answer.code == .unauthenticated && ![.nonReplicated, .register, .logout].contains(operation)
    }

    /// The cluster nodes one request has already been refused on.
    struct RosterWalk: Sendable {
        /// Each node by the spelling it was dialed at and the address its
        /// connection reached, nil while that is not known.
        private var visited: [(dialed: String, reached: String?)] = []
        var checkedLeader = false

        mutating func visit(dialed: String, reached: String?) {
            visited.append((dialed, reached))
        }

        /// The first entry of `roster` that names none of the visited nodes.
        func next(in roster: [String]) -> String? {
            roster.first { entry in !visited.contains { stands(at: entry, dialed: $0.dialed, reached: $0.reached) } }
        }
    }

    /// Moves the connection for a request the current node keeps refusing to
    /// admit: to the metadata leader once, then along the roster. Reports
    /// whether the client moved.
    private func failOver(_ from: RosterWalk, refusedEpoch: UInt64) async throws -> (moved: Bool, walk: RosterWalk) {
        var walk = from
        try await routingLock.lock()
        defer { routingLock.unlock() }
        if connectionEpoch != refusedEpoch {
            // Another request already moved or replaced the connection since
            // this one was refused. Retry on it without tearing it down.
            return (true, walk)
        }
        if !walk.checkedLeader {
            walk.checkedLeader = true
            walk.visit(dialed: currentAddress, reached: connection?.remoteAddress)
            if try await handleLeaderRedirection() {
                try await connect()
                return (true, walk)
            }
        }
        guard let next = walk.next(in: rosterEndpoints) else {
            return (false, walk)
        }
        // The roster names this node as the metadata leader, yet it keeps
        // refusing: its replica of the target partition group is not that
        // group's primary. Walk the roster instead of replaying into the same
        // refusal.
        walk.visit(dialed: next, reached: nil)
        try await settle(on: next)
        try await connect(settleOffLeader: true)
        return (true, walk)
    }

    /// Holds the exchange lock for one request. Throws only for a caller
    /// cancelled before its turn, which leaves the connection untouched. A
    /// request that waits for the lock until `readDeadline` is refused as not
    /// accepted.
    private func attempt(
        code: UInt32, encoded: EncodedPayload, context: PartitionContext, lineage: UInt64, request: inout VSRFrame.EncodedRequest?, epoch: inout UInt64,
        outcome: inout RetryOutcome, transientDeadline: ContinuousClock.Instant, readDeadline: ContinuousClock.Instant, replaysUncommitted: Bool,
        refused: IggyError? = nil, mayHaveWritten: NIOLockedValueBox<Bool>? = nil
    ) async throws -> Result<ExchangeBufferReply, IggyError> {
        guard try await exchangeLock.lock(deadline: readDeadline) else {
            // Nothing went out, so the last refusal of the request still holds.
            return .failure(
                refused
                    ?? IggyError(.transientNotAccepted, context: "the request deadline passed waiting for the connection before command \(code) was sent"))
        }
        defer { exchangeLock.unlock() }
        return try await exchangeLocked(
            code: code, encoded: encoded, context: context, lineage: lineage, request: &request, epoch: &epoch, outcome: &outcome,
            transientDeadline: transientDeadline, readDeadline: readDeadline, replaysUncommitted: replaysUncommitted,
            mayHaveWritten: mayHaveWritten)
    }

    /// Stamps the request if it is not stamped yet and exchanges it, replaying
    /// in place while the server answers transiently: "not accepted" until
    /// `transientDeadline`, and "not committed" until `readDeadline` when
    /// `replaysUncommitted` is set. Once the outcome is unknown, any other
    /// answer ends the replay, as in the Rust SDK: the same request id gets
    /// the same answer again. Nothing is written once the caller signed in or
    /// out after `lineage`. A request marked with `needsRestamp` gets new ids
    /// and keeps its encoded body.
    private func exchangeLocked(
        code: UInt32, encoded: EncodedPayload, context: PartitionContext, lineage: UInt64, request: inout VSRFrame.EncodedRequest?, epoch: inout UInt64,
        outcome: inout RetryOutcome, transientDeadline: ContinuousClock.Instant, readDeadline: ContinuousClock.Instant, replaysUncommitted: Bool,
        mayHaveWritten: NIOLockedValueBox<Bool>? = nil
    ) async throws -> Result<ExchangeBufferReply, IggyError> {
        if let refusal = lineageRefusal(lineage, code: code) {
            return .failure(refusal)
        }
        guard let connection else {
            return .failure(IggyError(.notConnected))
        }
        epoch = connectionEpoch
        if let frame = request, !isOfBoundSession(frame) {
            if outcome.isUncertain {
                return .failure(Self.sessionEnded(frame, code: code))
            }
            // The request provably never committed, so it goes again as a new one.
            encoded.recycle(frame.buffer)
            request = nil
        }
        let stamped: VSRFrame.EncodedRequest
        do {
            if request?.needsRestamp == true {
                try request?.restamp(session: &session)
            }
            if let request {
                stamped = request
            } else {
                stamped = try stamp(code: code, encoded: encoded, context: context)
                request = stamped
            }
        } catch let error as IggyError {
            return .failure(error)
        } catch {
            return .failure(IggyError(.invalidConfiguration, context: "\(error)"))
        }
        let clock = ContinuousClock()
        // The answer to the last attempt. At the deadline it is the error, as
        // in the Rust SDK, and with no attempt written the request was never
        // admitted.
        var refusal: IggyError?
        while true {
            let remaining = readDeadline - clock.now
            // A replay sent with a sliver of the budget would time out and prove
            // less than the refusal, which stands instead.
            guard remaining > .zero, refusal == nil || remaining >= Self.notReadyRetryInterval else {
                return .failure(refusal ?? IggyError(.transientNotAccepted, context: "the request deadline passed before command \(code) was sent"))
            }
            if let ended = lineageRefusal(lineage, code: code) {
                // The caller signed in or out during the pause before a replay.
                return .failure(ended)
            }
            guard isOfBoundSession(stamped) else {
                return .failure(outcome.isUncertain ? Self.sessionEnded(stamped, code: code) : IggyError(.transientNotAccepted, context: "the session ended"))
            }
            let raw: RawFrame
            let version = negotiatedProtocol
            do {
                raw = try await connection.exchange(
                    stamped.buffer, requestID: stamped.requestID, hasSession: stamped.session != 0,
                    isLogout: stamped.operation == .logout, timeout: remaining, cancellation: nil, beforeWrite: outcome.preWriteFence)
            } catch is CancelledBeforeWriteError {
                throw CancellationError()
            } catch let refusal as PreWriteRefusalError {
                return .failure(refusal.error)
            } catch is CancellationError {
                mayHaveWritten?.withLockedValue { $0 = true }
                if connection.isOpen == false {
                    dropConnection(epoch: epoch)
                }
                if stamped.operation != .nonReplicated && stamped.operation != .register && stamped.operation != .logout {
                    outcome.markUncertain()
                }
                throw CancellationError()
            } catch let error as IggyError {
                if error.code != .notConnected && error.code != .cannotEstablishConnection {
                    mayHaveWritten?.withLockedValue { $0 = true }
                }
                logger.error("Request failed", metadata: ["code": "\(code)", "error": "\(error)"])
                switch error.code {
                case .disconnected, .tcpError, .notConnected:
                    return .failure(error)
                default:
                    return .failure(IggyError(.disconnected, context: "\(error)"))
                }
            } catch {
                mayHaveWritten?.withLockedValue { $0 = true }
                return .failure(IggyError(.disconnected, context: "\(error)"))
            }
            let frameBuf = raw.buffer
            observeMetadataReply(frameBuf)
            do {
                let body = try VSRFrame.decodeReply(raw)
                mayHaveWritten?.withLockedValue { $0 = true }
                if outcome.isUncertain && stamped.operation != .nonReplicated && stamped.operation != .register && stamped.operation != .logout
                    && !VSRFrame.hasCommittedResult(frameBuf)
                {
                    throw IggyError(.transientNotCommitted, context: "the reply does not prove the earlier attempt committed")
                }
                return .success((body: body, commit: VSRFrame.readReplyCommit(frameBuf) ?? 0, version: version))
            } catch let answer as IggyError {
                let evicted = VSRFrame.peekCommand(frameBuf) == .eviction
                let decodedRefusal = !evicted && VSRFrame.peekCommand(frameBuf) == .reply && VSRFrame.readReplyStatus(frameBuf) == answer.rawCode
                if stamped.operation == .logout {
                    if !decodedRefusal {
                        mayHaveWritten?.withLockedValue { $0 = true }
                    }
                } else if evicted || !CommitErrorScope.request.provesNothingStored(answer.code) {
                    mayHaveWritten?.withLockedValue { $0 = true }
                }
                if evicted, stamped.operation == .register, let eviction = VSRFrame.readEviction(frameBuf),
                    eviction.error.code == .unauthenticated, eviction.reason != .userInactive
                {
                    // Session-level eviction (such as SessionError on a lagging
                    // node) does not invalidate the credentials.
                    dropConnection(epoch: epoch)
                    await connection.retire()
                    throw NonCredentialSignInError(error: answer)
                }
                if evicted, answer.code == .staleClient || Self.endsSessionOfWrite(answer, stamped.operation) {
                    // As in the Rust SDK, a stale client eviction ends only the
                    // binding of the connection and the session goes on over a
                    // new one, and a write can commit before an eviction ends
                    // its session. Either way the request is lost with the
                    // connection, not refused: only its own session replays it.
                    dropConnection(epoch: epoch)
                    await connection.retire()
                    return .failure(IggyError(.disconnected, context: "\(answer)"))
                }
                // After a stale client refusal or a session-ending eviction the
                // server attaches this connection to no session, so it refuses
                // every replay on it.
                let endsSession = answer.code == .staleClient || (answer.code == .unauthenticated && evicted)
                let transient =
                    answer.code == .transientNotCommitted || answer.code == .transientNotAccepted || answer.code == .notPrimary
                    || answer.code == .freeSpaceReserveReached
                // Once one attempt left the outcome unknown, a later refusal
                // of the same request no longer proves it never committed.
                let error = outcome.observe(answer, committed: VSRFrame.hasCommittedResult(frameBuf))
                refusal = error
                logger.debug(
                    "The server refused the request",
                    metadata: [
                        "code": "\(code)", "request_id": "\(stamped.requestID)", "error": "\(answer)", "server_address": "\(currentAddress)",
                        "metadata_watermark": "\(metadataWatermark)",
                    ])
                if answer.code == .notPrimary, !VSRFrame.hasCommittedResult(frameBuf) {
                    return .failure(answer)
                }
                switch error.code {
                case .transientNotCommitted where replaysUncommitted && transient && clock.now < readDeadline:
                    // The outcome is unknown; only a same-session replay of the
                    // same request id is safe, which the client table answers
                    // from its reply cache if it did commit.
                    try? await Task.sleep(for: min(Self.notReadyRetryInterval, readDeadline - clock.now))
                    try Task.checkCancellation()
                case .transientNotAccepted where clock.now < transientDeadline:
                    try? await Task.sleep(for: min(Self.notReadyRetryInterval, transientDeadline - clock.now))
                    try Task.checkCancellation()
                default:
                    if endsSession {
                        // The connection goes as a lost one does: the next
                        // request or heartbeat dials again, then binds the
                        // session or signs in.
                        dropConnection(epoch: epoch)
                        await connection.retire()
                    }
                    return .failure(error)
                }
            } catch {
                return .failure(IggyError(.invalidCommand, context: "\(error)"))
            }
        }
    }

    /// Whether `frame` names the session that the client holds now. The
    /// server deduplicates a write only within its own session, so a frame of
    /// a replaced session must not go out on a connection of the new one,
    /// and the check runs under the exchange lock before every send. A
    /// register frame names no session.
    private func isOfBoundSession(_ frame: VSRFrame.EncodedRequest) -> Bool {
        frame.operation == .register || (frame.clientID == session.clientID && frame.session == (session.session ?? 0))
    }

    /// The end of a request with an unknown outcome whose session ended, so
    /// no replay can prove that outcome.
    private static func sessionEnded(_ frame: VSRFrame.EncodedRequest, code: UInt32) -> IggyError {
        IggyError(.transientNotCommitted, context: "command \(code) may have committed under session \(frame.session), which the client no longer holds")
    }

    /// Raises the metadata watermark to the commit of a metadata reply, as
    /// `observe_metadata_reply` in the Rust SDK. A read reply names the commit
    /// of the node that answered it, which only a changed group assignment
    /// takes, in ``applyGroupSync(_:member:scope:commit:)``.
    private func observeMetadataReply(_ buffer: ByteBuffer) {
        guard VSRFrame.peekCommand(buffer) == .reply, let operation = VSRFrame.readReplyOperation(buffer),
            operation != .nonReplicated, !operation.isPartition, let commit = VSRFrame.readReplyCommit(buffer)
        else {
            return
        }
        observeMetadataCommit(commit)
    }

    /// Records the assignment that a sync read under `scope` found at
    /// `commit`, as `synced_group_assignment` in the Rust SDK. A handover
    /// installs the owner of a partition in a later op than the join, and a
    /// primary that has not applied it refuses a read as not owned. So a
    /// changed assignment raises the watermark to `commit` in the same turn
    /// of the actor that publishes it: stamps run on this actor too, so no
    /// read of a partition it added is stamped under the older watermark.
    func applyGroupSync(_ key: ConsumerGroupState.GroupKey, member: (generation: UInt64, partitions: [UInt32]), scope: UInt64, commit: UInt64) {
        if groupState.applySync(key, member: member, scope: scope) {
            observeMetadataCommit(commit)
        }
    }

    private func observeMetadataCommit(_ commit: UInt64) {
        let updated = max(metadataWatermark, commit)
        metadataWatermark = updated
        metadataWatermarkBox.withLockedValue { $0 = updated }
    }

    // MARK: Connecting

    /// The connect a caller asked for, which also lifts an earlier explicit
    /// disconnect after any in-flight `disconnect()` teardown finishes.
    func connectByCaller() async throws {
        while callerTeardownDepth > 0 && state != .shutdown {
            try await waitForCallerTeardown()
        }
        if state == .shutdown {
            throw IggyError(.clientShutdown)
        }
        if disconnectedByCaller, !explicitSignInRequired {
            // The connect starts over, unless a caller sign-in failed.
            signInWithdrawn = false
        }
        disconnectedByCaller = false
        try await connect()
    }

    private func waitForCallerTeardown() async throws {
        let id = UUID()
        try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { (continuation: CheckedContinuation<Void, Error>) in
                if callerTeardownDepth == 0 || state == .shutdown {
                    continuation.resume()
                } else {
                    teardownWaiters[id] = continuation
                }
            }
        } onCancel: {
            Task { await self.cancelTeardownWaiter(id) }
        }
    }

    private func cancelTeardownWaiter(_ id: UUID) {
        if let waiter = teardownWaiters.removeValue(forKey: id) {
            waiter.resume(throwing: CancellationError())
        }
    }

    private func resumeTeardownWaiters() {
        let waiters = teardownWaiters.values
        teardownWaiters.removeAll()
        for waiter in waiters {
            waiter.resume()
        }
    }

    /// Connects unless a connection stands. Callers share one sweep; a caller
    /// that is cancelled leaves it, and the sweep ends when none is left.
    ///
    /// `skipAutoLogin` belongs to the caller whose own request is the sign-in.
    func connect(skipAutoLogin: Bool = false, settleOffLeader: Bool = false, forLogout: Bool = false) async throws {
        // The initializers do not throw, and a call before the first connect
        // reconnects through here too.
        try configuration.validate()
        do {
            try await connectGate.run { [self] in
                try await self.connectInner(skipAutoLogin: skipAutoLogin, settleOffLeader: settleOffLeader)
            }
        } catch is LogoutConfirmedByServerError where !forLogout {
            if state == .shutdown { throw IggyError(.clientShutdown) }
            guard connection?.isOpen == true else { throw IggyError(.disconnected) }
        }
    }

    private func connectInner(skipAutoLogin: Bool, settleOffLeader: Bool) async throws {
        do {
            try await sweep(skipAutoLogin: skipAutoLogin, settleOffLeader: settleOffLeader)
        } catch {
            // A sweep that ends early must not leave a half-open state behind.
            // `.connecting` would make the next connect return at the top
            // without dialing, and a connection whose sign-in was abandoned
            // with its last caller is closed already.
            switch state {
            case .connecting:
                await failConnect()
            case .connected, .authenticating:
                if error is CancellationError {
                    await disconnectTransport()
                }
            default:
                break
            }
            throw error
        }
    }

    private func sweep(skipAutoLogin: Bool, settleOffLeader: Bool) async throws {
        while true {
            switch state {
            case .shutdown:
                throw IggyError(.clientShutdown)
            case .connected, .authenticating, .authenticated:
                return
            case .connecting:
                return
            case .disconnected:
                try checkNotDisconnectedByCaller()
                state = .connecting
            }

            var candidates = dialCandidates()
            let pacedEndpoint = currentAddress
            if candidates.count > 1, reestablishWait() != nil {
                // The paced endpoint goes last; the others owe no cooldown.
                candidates.append(candidates.removeFirst())
            }
            var retries: UInt32 = 0
            var candidateIndex = 0
            var configurationFault: IggyError?
            var signInFailure: IggyError?
            var dialFailure: IggyError?
            var shouldRedirect = false
            sweep: while true {
                try endSweepIfStopped()
                let address = candidates[candidateIndex]
                if address == pacedEndpoint, let remaining = reestablishWait() {
                    logger.info("Trying to connect to the server \(address) in \(remaining)")
                    try await Task.sleep(for: remaining)
                }
                try endSweepIfStopped()
                logger.info("Connecting to server \(address)")
                let established: (any IggyConnection)?
                do {
                    established = try await establishBounded(address, candidates: candidates)
                } catch let error as IggyError where error.code == .cannotEstablishConnection {
                    logger.warning("Cannot connect to \(address): \(error)")
                    dialFailure = error
                    established = nil
                } catch let error as IggyError {
                    configurationFault = error
                    established = nil
                }
                if let established {
                    if state == .shutdown || disconnectedByCaller || Task.isCancelled {
                        // The client was stopped while this was being dialed:
                        // the connection is dropped before it is installed,
                        // and the check at the top of the sweep ends it.
                        await established.close()
                        continue sweep
                    }
                    currentAddress = address
                    connection = established
                    connectionAddress = address
                    connectionSocketAddress = established.remoteAddress.flatMap(socketAddress) ?? socketAddress(address)
                    connectionEpoch += 1
                    state = .connected
                    connectedAt = ContinuousClock().now
                    publish(.connected)
                    logger.info(
                        "Connected to server", metadata: ["server_address": "\(address)", "client_address": "\(established.localAddress ?? "unknown")"])
                    do {
                        shouldRedirect = try await establishSession(skipAutoLogin: skipAutoLogin, settleOffLeader: settleOffLeader)
                        break sweep
                    } catch let failure as SignInFailure {
                        if failure.connectionLost {
                            logger.warning("The sign-in on \(address) did not complete: \(failure.error)")
                            signInFailure = failure.error
                            state = .connecting
                        } else if failure.fatal {
                            if failure.closeConnection {
                                await failConnect()
                            }
                            throw failure.error
                        } else {
                            await disconnectTransport()
                            state = .connecting
                            configurationFault = failure.error
                        }
                    }
                }

                candidateIndex += 1
                if candidateIndex < candidates.count {
                    continue
                }
                candidateIndex = 0

                if let configurationFault {
                    await failConnect()
                    throw configurationFault
                }
                guard configuration.reconnection.enabled else {
                    logger.warning("Automatic reconnection is disabled")
                    await failConnect()
                    throw signInFailure ?? dialFailure ?? IggyError(.cannotEstablishConnection, context: currentAddress)
                }
                let maxRetries = configuration.reconnection.maxRetries
                if maxRetries.map({ retries < $0 }) ?? true {
                    retries += 1
                    let limit = maxRetries.map(String.init) ?? "unlimited"
                    logger.info("Retrying to connect (\(retries)/\(limit)), \(candidates.count) endpoint(s) in \(configuration.reconnection.interval)")
                    try await Task.sleep(for: configuration.reconnection.interval)
                    continue
                }
                await failConnect()
                throw signInFailure ?? dialFailure ?? IggyError(.cannotEstablishConnection, context: currentAddress)
            }
            if shouldRedirect {
                continue
            }
            return
        }
    }

    private struct SignInFailure: Error {
        let error: IggyError
        let connectionLost: Bool
        var fatal: Bool = false
        var closeConnection: Bool = true
    }

    private struct NonCredentialSignInError: Error {
        let error: IggyError
    }

    private struct LogoutConfirmedByServerError: Error {}

    /// Re-establishes the session on a connection that just came up and
    /// settles it on the leader. Reports whether the leader check asks for a
    /// redirect.
    private func establishSession(skipAutoLogin: Bool, settleOffLeader: Bool) async throws -> Bool {
        let started = lineage
        if let target = loggingOutSession {
            guard session.isBound, session.clientID == target.clientID, session.session == target.session else {
                // The session being logged out has already ended; never fall
                // through to automatic sign-in while a logout is in progress.
                if connection?.isOpen == false {
                    connection = nil
                    connectionSocketAddress = nil
                    state = .disconnected
                } else if state == .authenticating {
                    state = .connected
                }
                throw LogoutConfirmedByServerError()
            }
            do {
                try await resumeSession()
                // Re-authenticated for the logout replay without publishing `.signedIn`.
                state = .authenticated
                return false
            } catch let error as IggyError where error.code == .unauthenticated {
                if let refusal = lineageRefusal(started, code: CommandCode.bindSession.rawValue) {
                    throw SignInFailure(error: refusal, connectionLost: false, fatal: true, closeConnection: false)
                }
                if connection?.isOpen == false {
                    connection = nil
                    connectionSocketAddress = nil
                    state = .disconnected
                } else if state == .authenticating {
                    state = .connected
                }
                throw LogoutConfirmedByServerError()
            } catch let error as IggyError {
                let connectionLost = error.isConnectionLoss || error.code == .transientNotAccepted
                await disconnectTransport()
                throw SignInFailure(error: error, connectionLost: connectionLost, fatal: !connectionLost)
            }
        }
        guard let credentials = signInCredentials() else {
            logger.info("No credentials to sign in with")
            return false
        }
        if skipAutoLogin {
            logger.info("Skipping automatic sign-in for a retried login request")
            return false
        }
        if session.isBound {
            var resumed = false
            do {
                try await resumeSession()
                resumed = true
            } catch let error as IggyError where error.code == .unauthenticated || error.code == .transientNotCommitted {
                if let refusal = lineageRefusal(started, code: CommandCode.bindSession.rawValue) {
                    throw SignInFailure(error: refusal, connectionLost: false, fatal: true)
                }
                // The server no longer holds the session, or cannot tell yet:
                // the client signs in under a new one.
                logger.info("Cannot resume the session, signing in again: \(error)")
                resetSession()
            } catch let error as IggyError {
                let connectionLost = error.isConnectionLoss || error.code == .transientNotAccepted
                await disconnectTransport()
                let fatal = error.code == .clientShutdown || (disconnectedByCaller && error.code == .notConnected)
                throw SignInFailure(error: error, connectionLost: connectionLost, fatal: fatal)
            }
            if resumed {
                let redirect = settleOffLeader ? false : try await settleAfterSignIn()
                if !redirect, explicitSignInCount == 0 {
                    try finishAuthenticated(started: started)
                }
                return redirect
            }
        }
        state = .authenticating
        do {
            _ = try await signIn(credentials, byCaller: false, lineage: started)
            logger.info("Signed in with \(credentials)")
        } catch let sessionLoss as NonCredentialSignInError {
            await disconnectTransport()
            throw SignInFailure(error: sessionLoss.error, connectionLost: true)
        } catch let error as IggyError {
            throw await failSignIn(error, refusedByServer: started == lineage)
        }
        let redirect = settleOffLeader ? false : try await settleAfterSignIn()
        if !redirect, explicitSignInCount == 0 {
            try finishAuthenticated(started: started)
        }
        return redirect
    }

    private func finishAuthenticated(started: UInt64) throws {
        if state == .shutdown {
            throw SignInFailure(error: IggyError(.clientShutdown), connectionLost: false, fatal: true)
        }
        if disconnectedByCaller {
            throw SignInFailure(error: IggyError(.notConnected), connectionLost: false, fatal: true)
        }
        if let refusal = lineageRefusal(started) {
            throw SignInFailure(error: refusal, connectionLost: false, fatal: true, closeConnection: false)
        }
        guard connection?.isOpen == true, session.isBound else {
            throw SignInFailure(error: IggyError(.disconnected, context: "the connection closed before sign-in finished"), connectionLost: true)
        }
        state = .authenticated
        publish(.signedIn)
        ensureHeartbeatRunning()
    }

    private func settleAfterSignIn() async throws -> Bool {
        do {
            return try await handleLeaderRedirection()
        } catch let error as IggyError {
            let connectionLost = error.isConnectionLoss
            if connectionLost {
                await disconnectTransport()
            }
            let fatal = error.code == .clientShutdown || (disconnectedByCaller && error.code == .notConnected)
            throw SignInFailure(error: error, connectionLost: connectionLost, fatal: fatal)
        }
    }

    /// Binds a new connection to the session the lost one carried, as
    /// `resume_vsr_session` in the Rust SDK, so the session keeps its group
    /// memberships, routes, and request ids.
    private func resumeSession() async throws {
        guard let bound = session.session else {
            return
        }
        let clientID = session.clientID
        let started = lineage
        state = .authenticating
        try await negotiateBinding(clientID: clientID, bound: bound, started: started, initial: .minimum)
        // An explicit disconnect or a shutdown while the bind was in flight
        // replaced the session, and the reply must not revive it.
        guard session.clientID == clientID, !disconnectedByCaller, state == .authenticating else {
            throw IggyError(.notConnected, context: "the session was ended while it was being resumed")
        }
        logger.info("Resumed session \(bound)")
    }

    func refreshProtocol(lineage started: UInt64, deadline: ContinuousClock.Instant) async throws {
        guard let bound = session.session, state == .authenticated else {
            throw IggyError(.unauthenticated)
        }
        try await negotiateBinding(clientID: session.clientID, bound: bound, started: started, initial: .minimum, deadline: deadline)
    }

    private func negotiateBinding(
        clientID: UInt128Value, bound: UInt64, started: UInt64, initial: ProtocolVersion, deadline: ContinuousClock.Instant? = nil
    ) async throws {
        let epoch = connectionEpoch
        let code = CommandCode.bindSession.rawValue
        func checkBinding() throws {
            if let refusal = lineageRefusal(started, code: code) { throw refusal }
            guard connectionEpoch == epoch, session.clientID == clientID, !disconnectedByCaller else {
                throw IggyError(.notConnected)
            }
        }
        do {
            let version = try await ProtocolVersion.negotiateBinding(session: bound, initial: initial) { version in
                try checkBinding()
                let payload = try Requests.bindSession(
                    clientID: clientID, session: bound, metadataWatermark: metadataWatermark, bindSecret: session.bindSecret, version: version)
                return try await exchangeOnce(code: code, payload: payload, context: .empty, deadline: deadline, lineage: started)
            }
            try checkBinding()
            negotiatedProtocol = version
        } catch {
            if connectionEpoch == epoch, started != lineage || session.clientID != clientID {
                await disconnectTransport()
            }
            throw error
        }
    }

    /// `refusedByServer` is false when the caller signed in or out during
    /// the sign-in, so its refusal came from the client and says nothing
    /// about the credential.
    private func failSignIn(_ error: IggyError, refusedByServer: Bool) async -> SignInFailure {
        let connectionLost = error.isConnectionLoss || error.code == .transientNotAccepted
        if connectionLost {
            await disconnectTransport()
        } else if state == .authenticating {
            state = .connected
        }
        let credentialRejected = refusedByServer && error.isCredentialRejection
        if credentialRejected {
            // A rejected credential does not become valid on the next reconnect
            // and replaying it costs an argon2 on the server every time. The
            // configured auto-login is no fallback: the caller may have signed
            // in as another user, and it can be the refused one.
            logger.warning("The server refused the automatic sign-in, the client stays signed out until the next login: \(error)")
            rememberedSignIn = nil
            signInWithdrawn = true
            explicitSignInRequired = true
        }
        let fatal =
            credentialRejected || !refusedByServer || error.code == .clientShutdown || (disconnectedByCaller && error.code == .notConnected)
        // A concurrent caller login or logout that superseded automatic sign-in
        // can reuse the already-open connection without paying another dial and
        // TLS handshake.
        let closeConnection = credentialRejected || error.code == .clientShutdown || disconnectedByCaller || refusedByServer
        return SignInFailure(error: error, connectionLost: connectionLost, fatal: fatal, closeConnection: closeConnection)
    }

    private func failConnect() async {
        let old = connection
        connection = nil
        connectionSocketAddress = nil
        state = .disconnected
        await old?.close()
        publish(.disconnected)
    }

    private func checkNotDisconnectedByCaller() throws {
        if disconnectedByCaller {
            throw IggyError(.notConnected, context: "the client was disconnected by its caller")
        }
    }

    /// A sweep checks this before each dial: once the client is shut down,
    /// disconnected by its caller, or left without a caller waiting for it,
    /// the sweep must not bring it back.
    private func endSweepIfStopped() throws {
        if state == .shutdown {
            throw IggyError(.clientShutdown)
        }
        try checkNotDisconnectedByCaller()
        try Task.checkCancellation()
    }

    /// Endpoints to dial for one connect, likeliest first: where the client
    /// currently is, the configured address, then the roster it learned.
    private func dialCandidates() -> [String] {
        var candidates = [currentAddress]
        for endpoint in [configuration.address] + rosterEndpoints
        where !candidates.contains(where: { Self.isSameDialCandidate($0, endpoint) }) {
            candidates.append(endpoint)
        }
        return candidates
    }

    private static func isSameDialCandidate(_ lhs: String, _ rhs: String) -> Bool {
        guard let left = try? Endpoint(parsing: lhs), let right = try? Endpoint(parsing: rhs) else {
            return lhs == rhs
        }
        if left.isIPLiteral || right.isIPLiteral {
            return isSameSocket(lhs, rhs)
        }
        return left.port == right.port && left.host.lowercased() == right.host.lowercased()
    }

    private func establishBounded(_ address: String, candidates: [String]) async throws -> any IggyConnection {
        let endpoint = try Endpoint(parsing: address)
        let timeout = candidates.count > 1 ? min(Self.failoverDialTimeout, configuration.connectTimeout) : configuration.connectTimeout
        return try await connector.connect(to: endpoint, tls: configuration.tls, timeout: timeout, noDelay: configuration.noDelay)
    }

    private func reestablishWait() -> Duration? {
        guard let connectedAt else {
            return nil
        }
        let elapsed = ContinuousClock().now - connectedAt
        let interval = configuration.reconnection.reestablishAfter
        return elapsed < interval ? interval - elapsed : nil
    }

    /// Tears the connection down without touching the remembered sign-in or
    /// the session, so a reconnect can resume it.
    ///
    /// A frame another caller already wrote keeps the connection until its
    /// reply, as the Rust client's teardown waits on the link: cutting it would
    /// leave a request that may commit with an unknown outcome, and its replay
    /// on the next node could apply it twice. A deferred request can wait for
    /// minutes, so it does not keep the connection and ends with it.
    func disconnectTransport(resettingSession: Bool = false) async {
        guard canTearDown else {
            if resettingSession {
                resetSession()
            }
            return
        }
        let epoch = connectionEpoch
        let holdsExchange = connection != nil
        if holdsExchange {
            await waitForExchange()
            guard canTearDown, epoch == connectionEpoch else {
                if resettingSession, epoch == connectionEpoch {
                    resetSession()
                }
                // The caller in flight dropped the connection, or a reconnect
                // replaced it, while this waited.
                exchangeLock.unlock()
                return
            }
            coordinatorReuseDraining = true
            await waitForCoordinatorReuseWrites()
            coordinatorReuseDraining = false
            guard canTearDown, epoch == connectionEpoch else {
                if resettingSession, epoch == connectionEpoch {
                    resetSession()
                }
                exchangeLock.unlock()
                return
            }
        }
        logger.info("Disconnecting from server \(connectionAddress)")
        state = .disconnected
        let old = connection
        connection = nil
        connectionSocketAddress = nil
        if resettingSession {
            resetSession()
        }
        await old?.close()
        if holdsExchange {
            exchangeLock.unlock()
        }
        publish(.disconnected)
    }

    private var canTearDown: Bool {
        switch state {
        case .disconnected, .shutdown:
            false
        case .connecting:
            // A connect is already sweeping; tearing down under it would take
            // the stream it just installed.
            false
        default:
            true
        }
    }

    /// Takes the exchange lock once the exchange in flight has its reply. A
    /// teardown must happen even when the task that asked for it was
    /// cancelled, so the wait runs outside that task and cannot be abandoned.
    private func waitForExchange() async {
        let lock = exchangeLock
        _ = try? await Task { try await lock.lock() }.value
    }

    /// An explicit disconnect ends the session on purpose: the remembered
    /// sign-in and the session go with it so the next connect does not
    /// resurrect it.
    func disconnect() async {
        disconnectedByCaller = true
        lineage += 1
        rememberedSignIn = nil
        stopHeartbeat()
        // A read that the server holds ends now, a committing one with an
        // unknown outcome, before the server can answer it for the session.
        endDeferredRequests(committing: true)
        callerTeardownDepth += 1
        defer {
            callerTeardownDepth -= 1
            if callerTeardownDepth == 0 {
                resumeTeardownWaiters()
            }
        }
        await disconnectTransport(resettingSession: true)
    }

    func shutdown() async {
        guard state != .shutdown else {
            return
        }
        stopHeartbeat()
        endDeferredRequests(committing: true)
        let old = connection
        connection = nil
        connectionSocketAddress = nil
        resetSession()
        state = .shutdown
        resumeTeardownWaiters()
        resumeSignInWaiters()
        await old?.close()
        publish(.shutdown)
        for continuation in eventSubscribers.values {
            continuation.finish()
        }
        eventSubscribers.removeAll()
    }

    // MARK: Session

    /// Credentials to sign in with after connecting: the ones a sign-in on this
    /// client last succeeded with, else the configured ones with any committed
    /// password change applied, unless the sign-in was withdrawn.
    private func signInCredentials() -> Credentials? {
        if let rememberedSignIn {
            return rememberedSignIn.credentials
        }
        if signInWithdrawn {
            return nil
        }
        switch configuration.autoLogin {
        case .usernamePassword(let username, let password):
            return .usernamePassword(username: configuredUsername ?? username, password: configuredPassword ?? password)
        case .personalAccessToken(let token):
            return .personalAccessToken(token)
        case nil:
            return nil
        }
    }

    func login(username: String, password: String) async throws -> IdentityInfo {
        try await signIn(.usernamePassword(username: username, password: password), byCaller: true)
    }

    func login(personalAccessToken token: String) async throws -> IdentityInfo {
        try await signIn(.personalAccessToken(token), byCaller: true)
    }

    /// Registers a session with `credentials`, which the client signs in
    /// with again after a reconnect. A sign-in by the caller ends every call
    /// made before it.
    private func signIn(_ credentials: Credentials, byCaller: Bool, lineage captured: UInt64? = nil) async throws -> IdentityInfo {
        if byCaller {
            lineage += 1
            rememberedSignIn = nil
            signInWithdrawn = true
            explicitSignInRequired = true
            explicitSignInCount += 1
        }
        defer {
            if byCaller {
                explicitSignInCount -= 1
                if explicitSignInCount == 0 {
                    resumeSignInWaiters()
                }
            }
        }
        let started = captured ?? lineage
        let deadline = ContinuousClock.now + configuration.requestTimeout
        do {
            let code: CommandCode
            let makePayload: (_ bindSecret: [UInt8]) throws -> [UInt8]
            switch credentials {
            case .usernamePassword(let username, let password):
                try Requests.validateUsername(username)
                try Requests.validatePassword(password)
                code = .loginRegister
                makePayload = { try Requests.loginRegister(username: username, password: password, bindSecret: $0) }
            case .personalAccessToken(let token):
                try Requests.validatePersonalAccessToken(token)
                code = .loginRegisterWithPersonalAccessToken
                makePayload = { try Requests.loginRegisterWithPersonalAccessToken(token: token, bindSecret: $0) }
            }
            if byCaller, connectGate.isActive {
                // Join only the transport sweep. Its obsolete sign-in cannot
                // supply the caller's identity or prevent their own register.
                do {
                    guard try await withDeadline(deadline, { [self] in try await self.connect(skipAutoLogin: true) }) != nil else {
                        throw IggyError(.transientNotAccepted, context: "the sign-in deadline passed while waiting for the connection")
                    }
                } catch let error as IggyError {
                    if ContinuousClock.now >= deadline { throw error }
                }
            }
            let response = try await register(code: code.rawValue, payload: makePayload, lineage: started, byCaller: byCaller, deadline: deadline)
            if state == .shutdown { throw IggyError(.clientShutdown) }
            if disconnectedByCaller { throw IggyError(.notConnected) }
            if let refusal = lineageRefusal(started, code: code.rawValue) { throw refusal }
            rememberSignIn(credentials, userID: response.userID)
            if byCaller {
                let settled: Void? = try await withDeadline(deadline) { [self] in
                    if try await self.handleLeaderRedirection() {
                        try await self.connect()
                    }
                }
                guard settled != nil else {
                    throw IggyError(
                        configuration.reconnection.enabled ? .transientNotAccepted : .disconnected,
                        context: "the sign-in deadline passed while moving to the cluster leader")
                }
                try Task.checkCancellation()
                if state == .shutdown { throw IggyError(.clientShutdown) }
                if disconnectedByCaller { throw IggyError(.notConnected) }
                if let refusal = lineageRefusal(started, code: code.rawValue) { throw refusal }
                guard connection?.isOpen == true, session.isBound else {
                    throw IggyError(.disconnected, context: "the connection closed before sign-in finished")
                }
                explicitSignInRequired = false
                state = .authenticated
                publish(.signedIn)
                ensureHeartbeatRunning()
            }
            return IdentityInfo(userID: response.userID)
        } catch {
            if byCaller, started == lineage, state != .shutdown {
                // Recovery started during this attempt must not restore its
                // credentials after the caller has already seen it fail.
                lineage += 1
                rememberedSignIn = nil
                signInWithdrawn = true
                // Detach before awaiting close so a later sign-in owns its transport.
                let abandoned = connection
                dropConnection(epoch: connectionEpoch)
                resetSession()
                await abandoned?.close()
            }
            if byCaller, let sessionLoss = error as? NonCredentialSignInError {
                throw sessionLoss.error
            }
            throw error
        }
    }

    private func register(
        code: UInt32, payload makePayload: (_ bindSecret: [UInt8]) throws -> [UInt8], lineage started: UInt64, byCaller: Bool,
        deadline: ContinuousClock.Instant
    ) async throws -> Responses.LoginRegister {
        try await signInLock.lock()
        defer { signInLock.unlock() }
        if state == .shutdown { throw IggyError(.clientShutdown) }
        if let refusal = lineageRefusal(started, code: code) { throw refusal }
        // The server binds a connection to one session and a re-login on a
        // bound connection is served as an idempotent replay of the old
        // identity, so switching users needs a logout first.
        if state == .authenticated || (byCaller && state == .authenticating && session.isBound) {
            try await logout(lineage: started, deadline: deadline)
        }
        if state == .shutdown { throw IggyError(.clientShutdown) }
        if let refusal = lineageRefusal(started, code: code) { throw refusal }
        // An explicit sign-in cannot replay an earlier register's identity,
        // even if its reply was superseded before the local session was bound.
        if byCaller || session.isBound {
            resetSession()
        }
        if connection != nil {
            state = .authenticating
        }
        // The login body carries the bind secret of the session the frame
        // encoder registers, and both survive a retry on a new connection.
        let payload = try makePayload(session.bindSecret)
        let body: [UInt8]
        do {
            body = try await exchange(code: code, payload: payload, deadline: deadline, lineage: started)
        } catch {
            if started == lineage { resetSession() }
            throw error
        }
        if state == .shutdown { throw IggyError(.clientShutdown) }
        if let refusal = lineageRefusal(started, code: code) {
            await disconnectTransport()
            throw refusal
        }
        if connection != nil {
            state = .authenticating
        }
        let response: Responses.LoginRegister
        do {
            response = try Responses.loginRegister(body[...])
            try session.bind(response.session)
            let version = response.serverProtocolVersion.negotiated
            if version != .minimum {
                do {
                    try await negotiateBinding(clientID: session.clientID, bound: response.session, started: started, initial: version, deadline: deadline)
                } catch let error as IggyError where error.code == .unauthenticated && started == lineage {
                    // Register already accepted the credentials. The session
                    // ended before BindSession completed.
                    throw NonCredentialSignInError(error: error)
                }
            }
        } catch {
            if started == lineage { resetSession() }
            throw error
        }
        // Nothing synced or routed before the bind belongs to this session.
        endSessionScope()
        logger.debug(
            "Authenticated against iggy server",
            metadata: ["server_version": "\(response.serverVersion)", "server_protocol_version": "\(response.serverProtocolVersion)"])
        return response
    }

    func logout(lineage captured: UInt64? = nil, deadline: ContinuousClock.Instant? = nil) async throws {
        if captured == nil { lineage += 1 }
        let started = captured ?? lineage
        guard state == .authenticated || (captured != nil && state == .authenticating && session.isBound) else {
            // No connection carries the session to end it on the server, so
            // it is dropped here: no reconnect binds it or signs in again.
            rememberedSignIn = nil
            signInWithdrawn = true
            resetSession()
            throw IggyError(.unauthenticated)
        }
        let targetSession = session.session.map { (clientID: session.clientID, session: $0) }
        let targetEpoch = connectionEpoch
        loggingOutSession = targetSession
        defer {
            if let target = targetSession, loggingOutSession?.clientID == target.clientID, loggingOutSession?.session == target.session {
                loggingOutSession = nil
            }
        }
        let mayHaveWritten = NIOLockedValueBox(false)
        do {
            _ = try await exchange(
                code: CommandCode.logoutUser.rawValue, payload: [], deadline: deadline, lineage: started, mayHaveWritten: mayHaveWritten)
        } catch is LogoutConfirmedByServerError {
            // The connection dropped after the server ended the session. The
            // resume refusal confirmed the logout without opening a new session.
        } catch {
            // Once the logout frame may have been written and the exchange
            // failed (such as a lost reply with timed-out or disabled
            // reconnection), withdraw automatic sign-in so a later ping, call
            // or connect cannot sign back in. A client-local refusal before
            // the write, or a caller cancellation, keeps the credentials.
            if !(error is CancellationError), mayHaveWritten.withLockedValue({ $0 }), started == lineage {
                rememberedSignIn = nil
                signInWithdrawn = true
                let sameSession = targetSession.map { session.clientID == $0.clientID && session.session == $0.session } ?? false
                if sameSession {
                    endDeferredRequests(committing: false)
                    resetSession(endDeferred: false)
                    if state == .authenticated {
                        if connection?.isOpen == true {
                            state = .connected
                        } else {
                            dropConnection(epoch: connectionEpoch)
                            if state != .shutdown {
                                state = .disconnected
                            }
                        }
                    }
                }
                publish(.signedOut)
            }
            throw error
        }
        // The server dropped the reads that it held for the session on this
        // connection, and it answers only the committing ones.
        endDeferredRequests(committing: false)
        let sameSession = targetSession.map { session.clientID == $0.clientID && session.session == $0.session } ?? false
        let current = started == lineage
        if sameSession {
            resetSession(endDeferred: false)
            if state == .authenticated && (connectionEpoch == targetEpoch || current) {
                if connection?.isOpen == true {
                    state = .connected
                } else {
                    dropConnection(epoch: connectionEpoch)
                    if state != .shutdown {
                        state = .disconnected
                    }
                }
            }
        }
        if let refusal = lineageRefusal(started, code: CommandCode.logoutUser.rawValue) { throw refusal }
        rememberedSignIn = nil
        signInWithdrawn = true
        if !sameSession, state == .authenticated {
            if connection?.isOpen == true {
                state = .connected
            } else {
                dropConnection(epoch: connectionEpoch)
                if state != .shutdown {
                    state = .disconnected
                }
            }
        }
        publish(.signedOut)
    }

    private func endDeferredRequests(committing: Bool) {
        connection?.endDeferredRequests(committing: committing)
        pollRouter.endDeferredRequests(committing: committing)
    }

    /// Starts a new consensus session. What was synced or routed under the
    /// old one goes with it, and so do the writes with an unknown outcome,
    /// which only their own session can replay.
    private func resetSession(endDeferred: Bool = true) {
        if endDeferred {
            // Only end deferred requests on data connections of the replaced
            // session. A new login can reuse the coordinator connection.
            pollRouter.endDeferredRequests(committing: true)
        }
        session.reset()
        negotiatedProtocol = .minimum
        retainedWrites.releaseAll()
        sendBufferPool.clear()
        endSessionScope()
    }

    private func endSessionScope() {
        groupState.clearSessionScoped()
        pollRouter.clearSession(fence: session.clientID)
    }

    private func rememberSignIn(_ credentials: Credentials, userID: UInt32) {
        rememberedSignIn = (credentials, userID)
    }

    /// Keeps the credentials a reconnect signs in with in step with a
    /// committed password change or rename, whether a typed call or a raw
    /// request sent it.
    private func refreshCredentials(afterCommitting code: UInt32, payload: [UInt8]) {
        do {
            switch CommandCode(rawValue: code) {
            case .changePassword:
                let change = try Requests.changedPassword(payload)
                refreshSessionPassword(user: change.userID, newPassword: change.newPassword)
            case .updateResource:
                if let rename = try Requests.renamedUser(payload) {
                    refreshSessionUsername(user: rename.userID, newUsername: rename.username)
                }
            default:
                break
            }
        } catch {
            logger.warning("Cannot read committed command \(code) to refresh the sign-in credentials: \(error)")
        }
    }

    /// A committed password change for `user`: when it is the signed-in user
    /// or the configured auto-login user, the credentials the next reconnect
    /// signs in with switch to the new password.
    private func refreshSessionPassword(user: Identifier, newPassword: String) {
        var rememberedUsername: (name: String, isSessionUser: Bool)?
        if let remembered = rememberedSignIn, case .usernamePassword(let username, _) = remembered.credentials {
            let targetsSessionUser: Bool
            switch user.kind {
            case .numeric(let id): targetsSessionUser = id == remembered.userID
            case .named(let name): targetsSessionUser = name == username
            }
            if targetsSessionUser {
                rememberedSignIn = (.usernamePassword(username: username, password: newPassword), remembered.userID)
            }
            rememberedUsername = (username, targetsSessionUser)
        }
        guard case .usernamePassword(let configuredAtStart, _) = configuration.autoLogin else {
            return
        }
        let configured = configuredUsername ?? configuredAtStart
        let targetsConfiguredUser: Bool
        switch user.kind {
        case .named(let name): targetsConfiguredUser = name == configured
        case .numeric: targetsConfiguredUser = rememberedUsername.map { $0.isSessionUser && $0.name == configured } ?? false
        }
        if targetsConfiguredUser {
            configuredPassword = newPassword
        }
    }

    /// A committed rename of `user`: the credentials the next reconnect signs
    /// in with follow the new name when it is the signed-in user or the
    /// configured auto-login user, so a rename does not strand the session.
    private func refreshSessionUsername(user: Identifier, newUsername: String) {
        var renamed: String?
        if let remembered = rememberedSignIn, case .usernamePassword(let username, let password) = remembered.credentials {
            let targetsSessionUser: Bool
            switch user.kind {
            case .numeric(let id): targetsSessionUser = id == remembered.userID
            case .named(let name): targetsSessionUser = name == username
            }
            if targetsSessionUser {
                rememberedSignIn = (.usernamePassword(username: newUsername, password: password), remembered.userID)
                renamed = username
            }
        }
        guard case .usernamePassword(let configuredAtStart, _) = configuration.autoLogin else {
            return
        }
        let configured = configuredUsername ?? configuredAtStart
        if renamed == configured || user.name == configured {
            configuredUsername = newUsername
        }
    }

    // MARK: Cluster awareness

    /// The endpoints to fail over to, nil when the roster names no node. A
    /// single node advertises its own view of its address, such as a bind
    /// address or a container name. As in the Rust SDK, a client of one node
    /// keeps to the address it was given, the one that is known to reach it.
    private static func transportEndpoints(_ metadata: ClusterMetadata) -> [String]? {
        guard !metadata.nodes.isEmpty else {
            return nil
        }
        let endpoints = metadata.nodes.filter { $0.endpoints.tcp != 0 }.map(\.tcpAddress)
        return endpoints.count > 1 ? endpoints : []
    }

    /// Checks cluster metadata and moves off a non-leader node. Returns true
    /// when the client disconnected and the caller must reconnect.
    func handleLeaderRedirection() async throws -> Bool {
        let check = try await checkLeader()
        if let endpoints = check.endpoints {
            rosterEndpoints = endpoints
        }
        guard let leader = check.redirect else {
            redirects = 0
            return false
        }
        guard redirects < Self.maxLeaderRedirects else {
            logger.warning("Maximum leader redirections reached, continuing with the current connection")
            return false
        }
        redirects += 1
        logger.info("Current node is not the leader, redirecting to \(leader)")
        connectedAt = nil
        currentAddress = leader
        await disconnectTransport()
        return true
    }

    private struct LeaderCheck {
        var redirect: String?
        var endpoints: [String]?
    }

    private func checkLeader() async throws -> LeaderCheck {
        let clock = ContinuousClock()
        let deadline = clock.now + Self.leaderlessWaitBudget
        while true {
            if state == .shutdown {
                throw IggyError(.clientShutdown)
            }
            if disconnectedByCaller {
                throw IggyError(.notConnected, context: "the client was disconnected by its caller")
            }
            try Task.checkCancellation()
            let metadata: ClusterMetadata
            do {
                let body = try await exchangeOnce(code: CommandCode.getClusterMetadata.rawValue, payload: [], context: .empty)
                metadata = try Responses.clusterMetadata(body[...])
            } catch is CancellationError {
                throw CancellationError()
            } catch let error as IggyError {
                if state == .shutdown {
                    throw IggyError(.clientShutdown)
                }
                if disconnectedByCaller {
                    throw IggyError(.notConnected, context: "the client was disconnected by its caller")
                }
                if error.code == .clientShutdown || error.isConnectionLoss {
                    throw error
                }
                logger.debug("Failed to get cluster metadata: \(error), continuing on \(currentAddress)")
                return LeaderCheck(redirect: nil, endpoints: nil)
            } catch {
                logger.debug("Failed to get cluster metadata: \(error), continuing on \(currentAddress)")
                return LeaderCheck(redirect: nil, endpoints: nil)
            }
            if state == .shutdown {
                throw IggyError(.clientShutdown)
            }
            if disconnectedByCaller {
                throw IggyError(.notConnected, context: "the client was disconnected by its caller")
            }
            try Task.checkCancellation()
            pollRouter.learnRoster(metadata)
            let endpoints = Self.transportEndpoints(metadata)
            if metadata.nodes.isEmpty || (metadata.nodes.count == 1 && !pollRouter.hasSeenCluster) {
                return LeaderCheck(redirect: nil, endpoints: endpoints)
            }
            guard let leader = metadata.nodes.first(where: { $0.role == .leader && $0.status == .healthy }) else {
                if clock.now >= deadline {
                    logger.warning("No active leader in the cluster roster, continuing on \(currentAddress)")
                    return LeaderCheck(redirect: nil, endpoints: endpoints)
                }
                try await Task.sleep(for: Self.leaderlessPollInterval)
                continue
            }
            let leaderAddress = leader.tcpAddress
            let onLeader: Bool
            if let peer = connection?.remoteAddress {
                onLeader = await isPeer(peer, of: leaderAddress)
            } else {
                onLeader = await isSameAddress(currentAddress, leaderAddress)
            }
            return LeaderCheck(redirect: onLeader ? nil : leaderAddress, endpoints: endpoints)
        }
    }

    /// Moves the connection to another roster endpoint for a request the
    /// current node keeps refusing to admit.
    private func settle(on next: String) async throws {
        logger.info("The request keeps being refused on \(currentAddress); trying the next cluster node at \(next)")
        connectedAt = nil
        currentAddress = next
        await disconnectTransport()
    }

    // MARK: Heartbeat

    nonisolated func setHeartbeatHandler(_ body: @escaping @Sendable () async -> Bool) {
        heartbeatHandler.withLockedValue { $0 = body }
    }

    /// Starts the heartbeat using the registered handler if it is not already
    /// running and the client has neither shut down nor been disconnected.
    func ensureHeartbeatRunning() {
        guard !disconnectedByCaller, let handler = heartbeatHandler.withLockedValue({ $0 }) else {
            return
        }
        startHeartbeat(handler)
    }

    /// Runs `body` every heartbeat interval until it returns false, which is
    /// how a client that was dropped without a shutdown ends its heartbeat.
    /// A heartbeat already running is kept, with its ping in flight.
    func startHeartbeat(_ body: @escaping @Sendable () async -> Bool) {
        let interval = configuration.heartbeatInterval
        guard heartbeatTask == nil, interval > .zero, state != .shutdown, !disconnectedByCaller else {
            return
        }
        heartbeatTask = Task {
            while !Task.isCancelled {
                try? await Task.sleep(for: interval)
                if Task.isCancelled {
                    return
                }
                guard await body() else {
                    return
                }
            }
        }
    }

    func stopHeartbeat() {
        heartbeatTask?.cancel()
        heartbeatTask = nil
    }
}

/// Whether an earlier attempt of a request may have committed, as the Rust
/// SDK marks a call `uncertain` in `core/sdk/src/driver.rs`.
///
/// `transientNotCommitted` leaves the outcome unknown. A later refusal of the
/// same request, on this node or the next, cannot establish that the earlier
/// attempt did not commit, so it is reported as unknown too instead of as
/// proof that re-issuing the request under a new session is safe.
struct RetryOutcome: Sendable {
    var beforeWrite: PreWriteFence?

    /// The fence that still applies before a write goes out. Once an attempt
    /// may have committed, replays keep going so the outcome can be proved.
    var preWriteFence: PreWriteFence? {
        isUncertain ? nil : beforeWrite
    }

    private(set) var isUncertain = false

    /// Records an attempt that was written and lost with its connection.
    mutating func markUncertain() {
        isUncertain = true
    }

    mutating func observe(_ error: IggyError, committed: Bool = false) -> IggyError {
        if committed {
            isUncertain = false
            return error
        }
        if error.code == .requestTooOld {
            // The server took a later request id of this session first, which
            // a replay or a data connection can cause. An earlier attempt of
            // this one may have committed.
            isUncertain = true
            return IggyError(.transientNotCommitted, context: "the server already took a later request: \(error)")
        }
        if error.code == .transientNotCommitted {
            isUncertain = true
        }
        guard isUncertain else {
            return error
        }
        return IggyError(.transientNotCommitted, context: "an earlier attempt may have committed, then: \(error)")
    }
}
