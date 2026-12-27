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

/// A client for an Apache Iggy server over TCP, with or without TLS.
///
/// The client speaks the consensus wire protocol, the only protocol the
/// server accepts. You can share one client across tasks. Polls can wait
/// for messages while other requests use the connection. In a cluster,
/// sends, polls and offset writes go to the partition primary. A send
/// reuses the coordinator connection if the primary and session match.
/// Otherwise it uses a data connection bound to the same session.
/// Writes to one partition stay in order. Writes to different partitions
/// can overlap on the same connection.
///
/// ```swift
/// let client = IggyClient(address: "localhost:8090", autoLogin: .usernamePassword(username: "iggy", password: "iggy"))
/// try await client.connect()
/// let stream = try await client.createStream(name: "orders")
/// let topic = try await client.createTopic(streamID: "orders", name: "created", options: .init(partitionsCount: 3))
/// try await client.shutdown()
/// ```
///
/// Lifecycle: construct, ``connect()``, use, ``shutdown()``. With
/// ``ClientConfiguration/autoLogin`` set, `connect()` also signs in and every
/// reconnect restores the session; otherwise call ``login(username:password:)``
/// after connecting. ``disconnect()`` closes the connection but keeps the
/// client usable; a client that was shut down cannot reconnect.
///
/// Every operation throws ``IggyError``, or `CancellationError` when its
/// task is cancelled. A request that hits a dropped connection goes again
/// over a fresh one when it provably never reached the log, or under its own
/// request id when the reconnect binds the same session. Otherwise a
/// replicated write whose outcome is unknown fails with
/// ``IggyErrorCode/operationUncertain``, as in the other SDKs. The client keeps
/// the write with its frame under the request number of the frame, and every
/// later write of its lane fails with ``IggyErrorCode/laneBlocked`` until
/// ``resolveOperation(_:timeout:)`` or ``abandonOperation(_:)``. The metadata
/// writes share one lane, and the sends and offset writes of one partition
/// share another. A caller cancelled after its write went out gets
/// `CancellationError`, and the client keeps the write in the same way. A
/// write of a session that ended fails with
/// ``IggyErrorCode/transientNotCommitted``, as no replay can prove its
/// outcome, and so does an offset store or delete, which the client does not
/// keep. The writes in flight and the kept writes share the limits of
/// ``ClientConfiguration/pendingOperations``. A read with
/// ``CommitPolicy/onRead`` that lost its reply fails with
/// ``IggyErrorCode/fetchProgressUncertain`` and blocks the progress of its
/// partitions until ``abandonOperation(_:)``. A ``PartitionReader`` repairs
/// such a read by itself.
///
/// A request that was not sent before its deadline fails with
/// ``IggyErrorCode/transientNotAccepted``, and a retry can succeed. A call
/// that waited for an automatic sign-in whose credentials the server
/// refused, such as an invalid or expired personal access token, fails with
/// ``IggyErrorCode/unauthenticated``. So does a call made before the caller
/// signed in or out, at its next request, so that no request of the call
/// runs under a session opened after the call started. A send with balanced
/// or key partitioning reads the topic first, and a consumer-group poll
/// syncs the assignment first: a sign-in between the two ends the call
/// before the second request.
public final class IggyClient: Sendable {
    /// The configuration the client was created with.
    public let configuration: ClientConfiguration
    let core: ClientCore
    let logger: Logger

    /// Creates a client that dials `configuration.address` on ``connect()``.
    public convenience init(configuration: ClientConfiguration = ClientConfiguration(), logger: Logger = Logger(label: "org.apache.iggy")) {
        self.init(configuration: configuration, connector: NIOConnector(), logger: logger)
    }

    /// Creates a client for `address` (`host:port`).
    public convenience init(address: String, autoLogin: Credentials? = nil, tls: TLSOptions? = nil) {
        self.init(configuration: ClientConfiguration(address: address, tls: tls, autoLogin: autoLogin))
    }

    /// Creates a client from a connection string such as
    /// `iggy://iggy:iggy@localhost:8090?tls=true`, whose credentials become the
    /// auto-login. See ``ClientConfiguration/init(connectionString:)``.
    public convenience init(connectionString: String, logger: Logger = Logger(label: "org.apache.iggy")) throws {
        self.init(configuration: try ClientConfiguration(connectionString: connectionString), logger: logger)
    }

    init(configuration: ClientConfiguration, connector: any IggyConnector, logger: Logger) {
        self.configuration = configuration
        self.logger = logger
        core = ClientCore(configuration: configuration, connector: connector, logger: logger)
        core.setHeartbeatHandler { [weak self] in
            guard let self else {
                return false
            }
            await self.heartbeat()
            return true
        }
    }

    // MARK: Lifecycle

    /// Connects to the server, signing in when auto-login is configured and
    /// settling on the cluster leader. Does nothing when already connected,
    /// but lets the client dial again the connections to the primaries of a
    /// cluster that closed while automatic reconnection was disabled.
    /// If the server refuses automatic sign-in credentials, the client closes
    /// the connection and throws the refusal. Only an explicit sign-in can
    /// restore automatic sign-in. Call `connect()` first when reconnection
    /// is disabled, then sign in with `login`.
    public func connect() async throws {
        try await core.connectByCaller()
        core.pollRouter.forgetLostConnections()
        await core.ensureHeartbeatRunning()
    }

    /// Closes the connection and forgets the session. A call made before it
    /// ends as after ``logout()``. Later requests fail with
    /// ``IggyErrorCode/notConnected`` until ``connect()`` is called again; no
    /// reconnect brings the client back on its own.
    public func disconnect() async {
        await core.disconnect()
    }

    /// Closes the connection and releases every resource. The client cannot
    /// be used afterwards.
    public func shutdown() async {
        await core.shutdown()
    }

    /// Where the client is in its lifecycle.
    public var state: ClientState {
        get async { await core.state }
    }

    /// A new subscription to lifecycle events. Each access creates an
    /// independent stream that ends when the client shuts down.
    public var events: AsyncStream<DiagnosticEvent> {
        get async { await core.subscribeEvents() }
    }

    /// Local address of the current connection.
    public var clientAddress: String? {
        get async { await core.clientAddress }
    }

    /// The endpoint the client is connected to, or will dial next.
    public var serverAddress: String {
        get async { await core.serverAddress }
    }

    /// Pings in every state but shutdown, as the Rust SDK does: a ping on a
    /// client whose connection dropped is what reconnects it between calls.
    /// After a ping that went through, the joined consumer groups are synced.
    private func heartbeat() async {
        guard await core.state != .shutdown else {
            return
        }
        do {
            try await ping()
        } catch {
            logger.debug("Heartbeat ping failed: \(error)")
            return
        }
        await refreshConsumerGroupAssignments()
    }

    // MARK: Authentication

    /// Signs in with a username and password. Any existing session on this
    /// connection is ended first, with every call made before the sign-in,
    /// as ``logout()`` ends them. Supersedes automatic sign-in and uses these
    /// credentials. A failure, including invalid input or a timeout, discards
    /// any session registered by the attempt and disables automatic sign-in
    /// until another explicit sign-in succeeds.
    public func login(username: String, password: String) async throws -> IdentityInfo {
        try await core.login(username: username, password: password)
    }

    /// Signs in with a personal access token, as
    /// ``login(username:password:)`` does.
    public func login(personalAccessToken token: String) async throws -> IdentityInfo {
        try await core.login(personalAccessToken: token)
    }

    /// Ends the session. A call made before it ends at its next request or
    /// attempt with ``IggyErrorCode/unauthenticated``, or with
    /// ``IggyErrorCode/transientNotCommitted`` when it may have committed,
    /// so it never runs under a session signed in after it. The client does
    /// not sign in by itself again, not even with the configured auto-login,
    /// until the next ``login(username:password:)``, or the first
    /// ``connect()`` after a ``disconnect()``. A logout while the client is
    /// not signed in, such as after a lost connection, fails with
    /// ``IggyErrorCode/unauthenticated`` and still signs out.
    public func logout() async throws {
        try await core.logout()
    }

    /// Lifts the block that an operation with an unknown outcome left, and
    /// accepts that outcome as unknown. It sends nothing. Pass the
    /// `operationID` of ``IggyErrorCode/operationUncertain`` or
    /// ``IggyErrorCode/laneBlocked`` for a write, whose lane then takes writes
    /// again. Pass the `operationID` of
    /// ``IggyErrorCode/fetchProgressUncertain`` or
    /// ``IggyErrorCode/partitionLaneBlocked`` for a committing poll or fetch,
    /// which is not read again: a poll with `next` then reads on from whatever
    /// the server stored. An operation the client does not block under fails
    /// with ``IggyErrorCode/operationNotRetained``.
    public func abandonOperation(_ operationID: UInt128Value) throws {
        if core.retainedWrites.release(operationID) {
            return
        }
        try core.pollRouter.abandonFetch(operationID)
    }

    /// Replays a write whose outcome is unknown under its own request id until
    /// its final answer, as `resolve_operation` in the Rust SDK. Pass the
    /// `operationID` of ``IggyErrorCode/operationUncertain`` or
    /// ``IggyErrorCode/laneBlocked``. The server answers the replay from its
    /// reply cache if the write committed, so the write takes effect once. The
    /// call returns once the write committed, and throws the answer of the
    /// server when it refused the write for good. Either way the lane of the
    /// write takes writes again, and a later call for the same write gives the
    /// same result without a replay.
    ///
    /// The resolution runs until `timeout` as the Rust SDK does, also past the
    /// request timeout of the client: every replay, reconnect and wait for the
    /// connection ends by then. A write whose outcome is still unknown after
    /// `timeout` stays, and the call fails with
    /// ``IggyErrorCode/operationUncertain`` again. An operation
    /// that the client does not keep, such as a write of a session that ended
    /// or a committing read, fails with ``IggyErrorCode/operationNotRetained``.
    /// A `timeout` that is not positive fails with
    /// ``IggyErrorCode/invalidConfiguration``.
    public func resolveOperation(_ operationID: UInt128Value, timeout: Duration = .seconds(30)) async throws {
        guard timeout > .zero else {
            throw IggyError(.invalidConfiguration, context: "the timeout of a resolution must be positive")
        }
        try await core.resolveOperation(operationID, deadline: .now + timeout)
    }

    // MARK: Raw requests

    /// Sends a command code with an already-encoded payload and returns the
    /// raw reply body. For commands without a typed method; the caller owns
    /// the wire format. Session-control codes, `BindSession` among them, are
    /// rejected because they must go through ``login(username:password:)``
    /// and ``logout()``. A committed `ChangePassword` or `UpdateUser` moves
    /// the credentials reconnects sign in with, as the typed calls do.
    ///
    /// Partition requests carry the partition context their typed call
    /// sends: `SendMessages` with an explicit partition id, `PollMessages`,
    /// `GetConsumerOffset`, `StoreConsumerOffset`, and `DeleteConsumerOffset`
    /// take the route of
    /// ``sendMessages(streamID:topicID:partitioning:messages:)``,
    /// ``pollMessages(streamID:topicID:partitionID:consumer:strategy:options:)``,
    /// and the offset calls. A raw send with balanced or key partitioning
    /// fails with ``IggyErrorCode/featureUnavailable``. A group poll, a store,
    /// or a delete that names no partition fails with
    /// ``IggyErrorCode/invalidIdentifier``, and a partition payload that does
    /// not decode fails with ``IggyErrorCode/invalidCommand``. Each fails
    /// before anything is sent. A deferred poll (106) takes the route of a
    /// poll, and a fetch (109) the route of its first target, with the fences
    /// and target limits of its payload.
    /// Options or targets the wire refuses fail with
    /// ``IggyErrorCode/invalidCommand``, and so does a cancellation (108):
    /// cancel the task of the deferred request instead.
    public func sendRawRequest(code: UInt32, payload: [UInt8]) async throws -> [UInt8] {
        guard !CommandCode.isSessionControl(code) else {
            throw IggyError(.invalidCommand, context: "code \(code) controls the session; use login and logout")
        }
        // A cancellation names a parked request by its id, and the server
        // answers none, so a raw one could only wait for its deadline.
        guard code != CommandCode.cancelDeferredRequest.rawValue else {
            throw IggyError(.invalidCommand, context: "command \(code) cancels a deferred request; cancel the task of that request instead")
        }
        let lineage = await core.lineage
        if let routed = try await sendRawPartitionRequest(code: code, payload: payload, lineage: lineage) {
            return routed
        }
        return try await core.exchange(code: code, payload: payload, lineage: lineage)
    }

    /// Sends a command code with an already-encoded payload to the replica
    /// with id `replica`, as the cluster roster names it, and returns its raw
    /// reply body. Every node answers non-replicated commands such as
    /// `GetStats` from its own state, so this reads the state of the chosen
    /// node. The request carries the session's metadata watermark, so the
    /// replica answers once it applied the metadata this client saw.
    ///
    /// Replicated commands, `PollMessages`, `GetConsumerOffset`, the deferred
    /// commands 106 to 108, and session-control codes fail with
    /// ``IggyErrorCode/invalidCommand`` before anything is sent. A
    /// replica the roster does not list after one more roster read fails with
    /// ``IggyErrorCode/invalidIdentifier``. A replica that cannot be reached,
    /// or that answers ``IggyErrorCode/transientNotAccepted``, is asked again
    /// until the request timeout. Any other refusal,
    /// ``IggyErrorCode/notPrimary`` included, is returned and never sent to
    /// another replica.
    public func sendRawRequest(code: UInt32, payload: [UInt8], replica: UInt8) async throws -> [UInt8] {
        guard !CommandCode.isSessionControl(code), !CommandCode.isDeferred(code), code != CommandCode.cancelDeferredRequest.rawValue,
            code != CommandCode.pollMessages.rawValue, code != CommandCode.getConsumerOffset.rawValue, ConsensusOperation.forCode(code) == .nonReplicated
        else {
            throw IggyError(.invalidCommand, context: "command \(code) cannot be sent to a chosen replica")
        }
        let lineage = try await requireAuthenticated()
        return try await core.pollRouter.sendToReplica(
            replica, code: code, payload: payload, lineage: lineage, coordinator: core,
            deadline: ContinuousClock.now + core.configuration.requestTimeout)
    }

    // MARK: Internals shared by the domain extensions

    /// One request of a call that started under `lineage`, or, for a call
    /// of this one request, under the lineage it is sent in. `deadline` caps
    /// the request timeout for a call with a budget of its own.
    func send(_ code: CommandCode, _ payload: [UInt8] = [], lineage: UInt64? = nil, deadline: ContinuousClock.Instant? = nil) async throws -> [UInt8] {
        try await core.exchange(code: code.rawValue, payload: payload, deadline: deadline, lineage: lineage)
    }

    /// Fails unless the client is signed in, and returns the lineage the
    /// call started under, which every request of the call carries. A
    /// reconnect on the way ends by `limit` if it comes before the request
    /// timeout.
    func requireAuthenticated(within limit: ContinuousClock.Instant? = nil) async throws -> UInt64 {
        try await core.requireAuthenticated(within: limit)
    }

    /// As ``requireAuthenticated(within:)`` for a call pinned to
    /// `captured`, such as a producer send: once the caller signed in or out
    /// since, the call is refused as unauthenticated before anything of it is
    /// written.
    func requireAuthenticated(under captured: UInt64?, within limit: ContinuousClock.Instant? = nil) async throws -> UInt64 {
        if let captured, let refusal = await core.lineageRefusal(captured) {
            throw refusal
        }
        let started: UInt64
        do {
            started = try await requireAuthenticated(within: limit)
        } catch {
            if let captured, let refusal = await core.lineageRefusal(captured) {
                throw refusal
            }
            throw error
        }
        guard let captured else {
            return started
        }
        if let refusal = await core.lineageRefusal(captured) {
            throw refusal
        }
        return captured
    }

    /// Whether the client comes back on its own after an outage.
    var canRecover: Bool {
        get async { await core.canRecover }
    }

    /// The lineage a call that starts now runs under.
    var operationLineage: UInt64 {
        get async { await core.lineage }
    }

    /// The refusal of a call pinned to `captured`, nil while it may go on.
    func lineageRefusal(_ captured: UInt64) async -> IggyError? {
        await core.lineageRefusal(captured)
    }
}

// MARK: - System

extension IggyClient {
    /// Checks that the server is alive. Works before signing in.
    public func ping() async throws {
        _ = try await send(.ping)
    }

    /// Server statistics: process, memory, disk, counts.
    public func getStats() async throws -> Stats {
        try Responses.stats(try await send(.getStats)[...])
    }

    /// The server's view of this client.
    public func getMe() async throws -> ClientInfoDetails {
        let lineage = try await requireAuthenticated()
        return try Responses.clientDetails(try await send(.getMe, lineage: lineage)[...])
    }

    /// A connected client by its server-assigned id, or nil if unknown.
    public func getClient(id: UInt32) async throws -> ClientInfoDetails? {
        let lineage = try await requireAuthenticated()
        let body = try await send(.getClient, Requests.getClient(clientID: id), lineage: lineage)
        return body.isEmpty ? nil : try Responses.clientDetails(body[...])
    }

    /// Every connected client.
    public func getClients() async throws -> [ClientInfo] {
        let lineage = try await requireAuthenticated()
        let body = try await send(.getClients, lineage: lineage)
        return body.isEmpty ? [] : try Responses.clients(body[...])
    }

    /// The option catalog of a resource scope: every key a client can name,
    /// its kind, what an update may do with it, and this server's default.
    public func describeOptions(scope: OptionsScope) async throws -> [OptionSpec] {
        let lineage = try await requireAuthenticated()
        return try Responses.optionSpecs(try await send(.describeOptions, Requests.describeOptions(scope: scope), lineage: lineage)[...])
    }

    /// Reads one page of the metadata change log or of the current state.
    ///
    /// The node records one change per public result of a committed metadata
    /// operation, such as a stream created, a topic renamed, a user's
    /// permissions changed, or a session closed. A mirror keeps a cursor,
    /// reads the records after it, and stores the returned
    /// ``MetadataChanges/next``. Records carry options as the read routes
    /// return them and never key material. Needs root or the global
    /// `manageServers` permission, and fails with
    /// ``IggyErrorCode/unauthorized`` otherwise. An invalid query fails with
    /// ``IggyErrorCode/invalidCommand`` before anything is sent.
    public func getMetadataChanges(_ query: MetadataChangesQuery = MetadataChangesQuery()) async throws -> MetadataChanges {
        let lineage = try await requireAuthenticated()
        try query.validate()
        return try Responses.metadataChanges(try await send(.getMetadataChanges, Requests.getMetadataChanges(query), lineage: lineage)[...])
    }

    /// Captures a snapshot archive of the server state.
    public func snapshot(compression: SnapshotCompression = .deflated, types: [SystemSnapshotType] = [.all]) async throws -> Snapshot {
        let lineage = try await requireAuthenticated()
        return Snapshot(data: try await send(.getSnapshotFile, try Requests.getSnapshot(compression: compression, types: types), lineage: lineage))
    }

    /// The cluster roster: every node, its role, and its endpoints. Requires
    /// a signed-in session.
    public func getClusterMetadata() async throws -> ClusterMetadata {
        let lineage = try await requireAuthenticated()
        return try Responses.clusterMetadata(try await send(.getClusterMetadata, lineage: lineage)[...])
    }

    /// What tells this cluster apart from every other one: its name, its geo
    /// origin and its ``ClusterIdentity/clusterUID``. Any node answers, from
    /// its configuration and the id of the metadata change log, so the answer
    /// of one cluster never differs between its nodes. Requires a signed-in
    /// session, and no permission.
    public func getClusterIdentity() async throws -> ClusterIdentity {
        let lineage = try await requireAuthenticated()
        return try Responses.clusterIdentity(try await send(.getClusterIdentity, lineage: lineage)[...])
    }

    /// Retires the geo peer `origin`, a datacenter that never returns. The
    /// cluster then follows nothing of it again: its shadow topics serve
    /// what they hold until their retention removes it, and a client may
    /// delete them. A datacenter that comes back needs another origin name.
    /// Needs root or the global `manageServers` permission. An origin that
    /// is not 1 to 255 bytes fails with ``IggyErrorCode/invalidFormat``
    /// before anything is sent.
    public func retireGeoOrigin(origin: String) async throws {
        let payload = try Requests.retireGeoOrigin(origin: origin)
        let lineage = try await requireAuthenticated()
        _ = try await send(.retireGeoOrigin, payload, lineage: lineage)
    }
}
