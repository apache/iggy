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

import NIOConcurrencyHelpers
import NIOCore

/// Routes polls and consumer-offset requests to the primary of their
/// partition, as `OperationDriver` in `core/sdk/src/driver.rs` routes its
/// partition calls.
///
/// A request first looks up the route of its partition (`GetPartitionRoute`):
/// the partition context the request carries and the replica id of the
/// partition primary, which the cluster roster maps to an endpoint. On a
/// single node the lookup and the request go over the coordinator, the
/// connection the client signed in on. In a cluster both go over data
/// connections, bound to the client's session with `BindSession` so
/// consumer-group membership stays with that session: the lookup to the
/// metadata primary, the request to the partition primary. There is one data
/// connection to a primary, which carries all the requests to it at once. A
/// lookup takes the coordinator instead when it stands at the metadata
/// primary. Routes are cached until a request on them fails or the session
/// is replaced.
///
/// A backup can miss a stream, topic, or partition that the metadata primary
/// already committed, so only the metadata primary's miss is final. A miss
/// from a backup partition primary drops the route and looks it up again.
/// Sends use the coordinator connection when it already serves the primary
/// under the same session. Other primaries use bound data connections.
final class PollRouter: Sendable {
    /// Bounds one routed request across its lookups, attempts, and pauses.
    static let pollTimeout: Duration = .seconds(30)
    static let retryInterval: Duration = .milliseconds(50)
    static let maxRetryInterval: Duration = .seconds(1)
    static let rosterReadTimeout: Duration = .seconds(5)
    static let maxCachedRoutes = 4096
    static let maxDataConnections = 256
    /// `MAX_DEFERRED_REQUESTS` in the Rust SDK: the deferred requests one
    /// client keeps in flight. The server refuses more than it parks for one
    /// client with `deferredPollCapacityExceeded`.
    static let maxDeferredRequests = 64
    static let maxProgressLanes = maxDeferredRequests * Requests.maxPartitionsPerRequest + maxDataConnections

    /// A partition as its caller spelled it. A stream or topic named by
    /// number and the same one named by name are two keys.
    struct RouteKey: Hashable, Sendable {
        let stream: Identifier
        let topic: Identifier
        let partitionID: UInt32

        var usesName: Bool { stream.name != nil || topic.name != nil }
    }

    struct ProgressKey: Hashable, Sendable {
        let partitionID: UInt32
        let incarnation: UInt64
    }

    /// What the cached route of a partition tells a balanced send, which
    /// takes only a current primary, as `fresh_primary` in the Rust SDK.
    enum CachedPrimary: Equatable {
        /// The primary of a route that a request could go by, looked up
        /// within the age that the caller allows.
        case current(UInt8)
        /// A route that a request could no longer go by since the instant: a
        /// fetch found it out of date, a refusal as not primary marked it
        /// moved, or the session or the metadata it saw moved past it. Its
        /// primary counts as unknown, and so does one that a send learned
        /// before that instant.
        case invalidated(since: ContinuousClock.Instant)
        /// No route, or one looked up longer ago than the caller allows.
        case absent
    }

    private struct ProgressLane {
        let semaphore = AsyncSemaphore(permits: 1)
        var users = 0
    }

    /// A committing poll or fetch, as a fetch block in the Rust SDK. Once its
    /// frame may have reached the server, an unknown outcome blocks the
    /// progress of its partitions until the caller abandons it. The block
    /// takes the request number of that frame as its operation id, as in the
    /// other SDKs.
    final class FetchAttempt: Sendable {
        /// The key of the attempt while it is in flight. Its high half is
        /// never zero, so it never equals the request number of a frame.
        let token: UInt128Value
        /// The request number of the last frame that may have reached the
        /// server.
        private let possibleSend = NIOLockedValueBox<UInt64?>(nil)

        init(token: UInt128Value) {
            self.token = token
        }

        var mayHaveCommitted: Bool { possibleSend.withLockedValue { $0 != nil } }

        /// The id that a block of the attempt takes.
        var operationID: UInt128Value { possibleSend.withLockedValue { $0.map { UInt128Value($0) } } ?? token }

        func sent(_ requestID: UInt64) { possibleSend.withLockedValue { $0 = requestID } }
        func refused() { possibleSend.withLockedValue { $0 = nil } }
    }

    private struct FetchRetention {
        var keys: [ProgressKey]
        var blocked = false
    }

    /// What a routed request carries.
    enum Body: Sendable {
        case fixed([UInt8])
        case preframed(PreframedBuffer)
        case deferred(Deferred)

        var isDeferred: Bool {
            if case .deferred = self { true } else { false }
        }

        /// Whether the request takes one of ``maxDeferredRequests`` leases
        /// itself, as a deferred one does unless its caller holds the lease.
        var takesLease: Bool {
            if case .deferred(let deferred) = self { !deferred.leased } else { false }
        }

        var commits: Bool {
            if case .deferred(let deferred) = self { deferred.commits } else { false }
        }

        /// Whether the request goes again when its outcome is unknown, as a
        /// read that changes no progress.
        var repeats: Bool {
            if case .deferred(let deferred) = self { !deferred.commits && !deferred.changesProgress } else { false }
        }

        var fetchAttempt: FetchAttempt? {
            if case .deferred(let deferred) = self { deferred.fetchAttempt } else { nil }
        }

        /// The body of one attempt. A deferred request carries what is left
        /// of its wait and its timeout, as `deferred_payload` in the Rust SDK,
        /// so no attempt waits past the deadline of its call.
        func payload() throws -> [UInt8] {
            switch self {
            case .fixed(let payload):
                return payload
            case .preframed(let slot):
                let frame = try slot.take()
                let length = frame.readableBytes - VSRFrame.headerSize
                let bytes = length > 0 ? (frame.getBytes(at: frame.readerIndex + VSRFrame.headerSize, length: length) ?? []) : []
                slot.put(frame)
                return bytes
            case .deferred(let deferred):
                return try deferred.encode(deferred.options.remaining(after: .now - deferred.started))
            }
        }

        func encodedPayload() throws -> EncodedPayload {
            switch self {
            case .fixed(let payload):
                return .bytes(payload)
            case .preframed(let slot):
                return .preframed(slot)
            case .deferred(let deferred):
                return .bytes(try deferred.encode(deferred.options.remaining(after: .now - deferred.started)))
            }
        }

        func recycle(_ buffer: ByteBuffer) {
            if case .preframed(let slot) = self {
                slot.put(buffer)
            }
        }
    }

    /// A deferred poll or fetch: its options, when its call started,
    /// and its body under the options left for an attempt.
    struct Deferred: Sendable {
        let options: DeferredPollOptions
        let started: ContinuousClock.Instant
        /// The server stores the offsets of what it reads, so a cancellation
        /// waits for the one reply that says whether it did.
        var commits = false
        /// A poll or fetch that commits or reads a target from `next`, as
        /// `progress_poll` in the Rust SDK. It is never sent again once its
        /// outcome is unknown.
        var changesProgress = false
        var fetchAttempt: FetchAttempt? = nil
        /// The caller holds the lease of the request, as a fetch does across
        /// its read on a replica and the read from the primary that replaces
        /// it.
        var leased = false
        let encode: @Sendable (DeferredPollOptions) throws -> [UInt8]

        /// The request timeout bounds the whole call, routing and retries
        /// included, not each attempt.
        var deadline: ContinuousClock.Instant { started + options.requestTimeout }
    }

    private struct Route: Sendable {
        /// The fence of the session the route was read under.
        let fence: UInt128Value
        let primaryReplica: UInt8
        /// The client's session, with the route's metadata op as the
        /// watermark a data connection binds at.
        let consumerSession: Responses.SessionIdentity
        let context: PartitionContext
        let version: (epoch: UInt64, view: UInt32)
        var floor: Responses.PartitionRoute
        var refusedAt: UInt64 = 0
        var sequence: UInt64 = 0
        var stale = false
        var askFirst: UInt8?
        let lookedUpAt = ContinuousClock.now
        /// When a fetch or a refusal as not primary last made the route
        /// unusable, nil before.
        var invalidatedAt: ContinuousClock.Instant?

        /// Whether a request of the session of `fence` that saw metadata
        /// commit `watermark` can go by the route: no fetch found it out of
        /// date, no refusal as not primary marked it moved, and neither the
        /// session nor the metadata it saw is newer than the route.
        func isUsable(fence: UInt128Value, watermark: UInt64) -> Bool {
            self.fence == fence && !stale && askFirst == nil && refusedAt == 0 && context.metadataOp >= watermark
        }

        func accepts(_ response: Responses.PartitionRoute, from source: UInt8?, started: UInt64) -> Bool {
            let candidate = (response.configurationEpoch, response.view)
            let minimum = (floor.configurationEpoch, floor.view)
            guard response.context.metadataOp >= floor.context.metadataOp, candidate >= minimum else {
                return false
            }
            if candidate != minimum { return true }
            return response.primaryReplica == floor.primaryReplica
                && (refusedAt == 0 || (started >= refusedAt && response.configurationEpoch != 0 && source == floor.primaryReplica))
        }
    }

    private typealias BoundConnection = (connection: any IggyConnection, version: ProtocolVersion)

    /// The one data connection to a primary.
    private final class Slot: Sendable {
        private struct DataConnection {
            let connection: any IggyConnection
            /// The session the connection is bound to. Nil before its first
            /// bind, and after a refusal that another bind can lift.
            var session: Responses.SessionIdentity?
            var version: ProtocolVersion = .minimum
        }

        /// Held by the request that dials or binds the connection. The requests
        /// go over a bound connection together.
        let opening = AsyncSemaphore(permits: 1)
        private let data = NIOLockedValueBox<DataConnection?>(nil)

        deinit {
            if let connection {
                Task { await connection.close() }
            }
        }

        /// The connection, nil once it closed.
        var connection: (any IggyConnection)? {
            data.withLockedValue { data in data.flatMap { $0.connection.isOpen ? $0.connection : nil } }
        }

        /// Whether the connection closed, so the next one would replace it.
        var lostConnection: Bool {
            data.withLockedValue { data in data.map { !$0.connection.isOpen } ?? false }
        }

        /// The connection, if it is bound to a session that covers `identity`.
        func connection(boundTo identity: Responses.SessionIdentity) -> BoundConnection? {
            data.withLockedValue { data in
                guard let data, data.connection.isOpen, data.session.map({ PollRouter.covers($0, identity) }) ?? false else {
                    return nil
                }
                return (data.connection, data.version)
            }
        }

        func install(_ connection: any IggyConnection) {
            data.withLockedValue { $0 = DataConnection(connection: connection) }
        }

        /// Records what `connection` is bound to. Nil has the next request
        /// bind it again.
        func mark(_ connection: any IggyConnection, boundTo identity: Responses.SessionIdentity?, version: ProtocolVersion = .minimum) {
            data.withLockedValue { data in
                if data?.connection === connection {
                    data?.session = identity
                    data?.version = version
                }
            }
        }

        /// Forgets a connection that closed, so the next request dials one
        /// as the first.
        func forgetLostConnection() {
            data.withLockedValue { data in
                if data?.connection.isOpen == false {
                    data = nil
                }
            }
        }
    }

    private struct RetiredSlot {
        weak var slot: Slot?
    }

    private struct State {
        /// The client id of the current session. A reset replaces it, so a
        /// route or a connection of a replaced session is never published
        /// or used.
        var fence: UInt128Value
        /// The roster by replica id; empty until a roster read succeeded.
        var nodes: [UInt8: ClusterNode] = [:]
        /// Pre-parsed socket addresses for IP-literal roster entries so
        /// coordinator reuse checks avoid parsing strings per send.
        var nodeSockets: [UInt8: SocketAddress] = [:]
        var clustered = false
        /// The replica the roster names as the healthy leader. Nil until a
        /// roster names one, and after the replica failed a lookup, so the
        /// next lookup reads the roster again.
        var metadataPrimary: UInt8?
        var routes: [RouteKey: Route] = [:]
        var routeOrder = CircularBuffer<(key: RouteKey, sequence: UInt64)>()
        var aliases: [ProgressKey: Set<RouteKey>] = [:]
        var sequence: UInt64 = 0
        var slots: [String: Slot] = [:]
        var retired: [RetiredSlot] = []
        // A session reset must not release progress still held by an older call.
        var progressLanes: [ProgressKey: ProgressLane] = [:]
        /// The committing polls and fetches in flight, and those whose
        /// outcome is unknown. A session reset keeps both, so a block
        /// survives a reconnect and a new session.
        var fetches: [UInt128Value: FetchRetention] = [:]
        var blockedProgress: [ProgressKey: UInt128Value] = [:]
        var nextHeartbeat: ContinuousClock.Instant?

        mutating func remove(_ key: RouteKey) {
            guard let route = routes.removeValue(forKey: key) else { return }
            let history = ProgressKey(partitionID: key.partitionID, incarnation: route.context.incarnation)
            aliases[history]?.remove(key)
            if aliases[history]?.isEmpty == true { aliases.removeValue(forKey: history) }
        }

        mutating func cache(_ route: Route, for key: RouteKey, history: ProgressKey) {
            remove(key)
            while routes.count >= PollRouter.maxCachedRoutes, let oldest = routeOrder.popFirst() {
                if routes[oldest.key]?.sequence == oldest.sequence { remove(oldest.key) }
            }
            if routeOrder.count >= 2 * PollRouter.maxCachedRoutes {
                for _ in 0..<routeOrder.count {
                    let entry = routeOrder.removeFirst()
                    if routes[entry.key]?.sequence == entry.sequence { routeOrder.append(entry) }
                }
            }
            aliases[history, default: []].insert(key)
            sequence &+= 1
            var stored = route
            stored.sequence = sequence
            routes[key] = stored
            routeOrder.append((key, sequence))
        }
    }

    private let state: NIOLockedValueBox<State>
    private let deferredLeases = AsyncSemaphore(permits: PollRouter.maxDeferredRequests)

    init(fence: UInt128Value) {
        state = NIOLockedValueBox(State(fence: fence))
    }

    /// Records the roster a leader check or a roster read reported, which
    /// tells whether requests go to data connections and where each replica
    /// listens. An empty roster says nothing about the cluster, so the router
    /// keeps asking. A replica id the roster repeats keeps its first node. A
    /// leader the roster does not report healthy is not taken for the
    /// metadata primary, as the leader check does not move to it either.
    var hasSeenCluster: Bool { state.withLockedValue { $0.clustered } }

    func learnRoster(_ metadata: ClusterMetadata) {
        guard !metadata.nodes.isEmpty else {
            return
        }
        let nodes = Dictionary(metadata.nodes.map { ($0.replicaID, $0) }, uniquingKeysWith: { first, _ in first })
        var nodeSockets: [UInt8: SocketAddress] = [:]
        for (replicaID, node) in nodes where node.endpoints.tcp != 0 {
            if let socket = socketAddress(node.tcpAddress) {
                nodeSockets[replicaID] = socket
            }
        }
        let metadataPrimary = metadata.nodes.first { $0.role == .leader && $0.status == .healthy }?.replicaID
        state.withLockedValue { state in
            if nodes.count > 1 || (!state.nodes.isEmpty && state.nodes.keys.first != nodes.keys.first) {
                state.clustered = true
            }
            let endpoints = Set(nodes.values.map(\.tcpAddress))
            state.retired.removeAll { $0.slot == nil }
            for endpoint in state.slots.keys where !endpoints.contains(endpoint) {
                let slot = state.slots.removeValue(forKey: endpoint)
                state.retired.append(RetiredSlot(slot: slot))
            }
            state.nodes = nodes
            state.nodeSockets = nodeSockets
            state.metadataPrimary = metadataPrimary
        }
    }

    /// Drops every route and data connection of the session that ended and
    /// moves to the fence of the one that replaced it. Existing slots move to
    /// `retired` so `endDeferredRequests` still finds and ends any waiting
    /// polls on them. A route or a connection is published only under the lock
    /// after a fence check, so nothing of the replaced session survives.
    func clearSession(fence: UInt128Value) {
        state.withLockedValue { state in
            state.fence = fence
            state.routes.removeAll()
            state.routeOrder.removeAll()
            state.aliases.removeAll()
            state.retired.removeAll { $0.slot == nil }
            for slot in state.slots.values {
                state.retired.append(RetiredSlot(slot: slot))
            }
            state.slots.removeAll()
            state.nextHeartbeat = nil
        }
    }

    /// Orders progress across connections and aliases of the same partition
    /// history. Sorted acquisition prevents overlapping fetches from deadlocking.
    /// Entries exist only while a holder or waiter references them. A
    /// partition whose committing read has an unknown outcome fails with
    /// ``IggyErrorCode/partitionLaneBlocked`` until that read is abandoned.
    func withProgress<Value: Sendable>(
        _ keys: [ProgressKey], deadline: ContinuousClock.Instant, _ operation: () async throws -> Value
    ) async throws -> Value {
        guard !keys.isEmpty else {
            return try await operation()
        }
        let keys = Set(keys).sorted {
            ($0.partitionID, $0.incarnation) < ($1.partitionID, $1.incarnation)
        }
        guard keys.allSatisfy({ $0.incarnation != 0 }) else {
            throw IggyError(.transientNotAccepted, context: "progress requires a resolved partition incarnation")
        }
        let semaphores = try state.withLockedValue { state in
            if let blocked = Self.blockedProgress(keys, in: state) {
                throw blocked
            }
            let added = keys.reduce(0) { $0 + (state.progressLanes[$1] == nil ? 1 : 0) }
            guard added <= Self.maxProgressLanes - state.progressLanes.count else {
                throw IggyError(.transientNotAccepted, context: "the concurrent progress partition limit was reached")
            }
            return keys.map { key in
                var lane = state.progressLanes[key] ?? ProgressLane()
                lane.users += 1
                state.progressLanes[key] = lane
                return lane.semaphore
            }
        }
        var acquired = 0
        defer {
            for semaphore in semaphores.prefix(acquired) {
                semaphore.release(1)
            }
            state.withLockedValue { state in
                for key in keys {
                    state.progressLanes[key]?.users -= 1
                    if state.progressLanes[key]?.users == 0 {
                        state.progressLanes.removeValue(forKey: key)
                    }
                }
            }
        }
        for semaphore in semaphores {
            guard try await semaphore.acquire(1, deadline: deadline) else {
                throw IggyError(.transientNotAccepted, context: "the request deadline passed waiting for partition progress")
            }
            acquired += 1
        }
        // The call that held the lane can have left its outcome unknown.
        if let blocked = state.withLockedValue({ Self.blockedProgress(keys, in: $0) }) {
            throw blocked
        }
        try Task.checkCancellation()
        guard ContinuousClock.now < deadline else {
            throw IggyError(.transientNotAccepted, context: "the request deadline passed before partition progress")
        }
        return try await operation()
    }

    /// Registers a committing poll or fetch before it is sent. At most
    /// ``maxDeferredRequests`` are in flight or blocked at once.
    func reserveFetch(_ keys: [ProgressKey]) throws -> FetchAttempt {
        try state.withLockedValue { state in
            guard state.fetches.count < Self.maxDeferredRequests else {
                throw IggyError(.transientNotAccepted, context: "\(Self.maxDeferredRequests) committing reads are in flight or blocked")
            }
            var token = Self.attemptToken()
            while state.fetches[token] != nil {
                token = Self.attemptToken()
            }
            state.fetches[token] = FetchRetention(keys: keys)
            return FetchAttempt(token: token)
        }
    }

    /// A random key of an attempt in flight, with a high half that is never
    /// zero.
    private static func attemptToken() -> UInt128Value {
        UInt128Value(low: .random(in: .min ... .max), high: .random(in: 1 ... .max))
    }

    /// Forgets an attempt that ended with a known outcome.
    func releaseFetch(_ attempt: FetchAttempt) {
        state.withLockedValue { state in
            if state.fetches[attempt.token]?.blocked == false {
                state.fetches.removeValue(forKey: attempt.token)
            }
        }
    }

    /// Blocks the progress of `keys` under the operation id of the attempt
    /// and returns ``IggyErrorCode/fetchProgressUncertain`` naming it.
    func retainFetch(_ attempt: FetchAttempt, keys: [ProgressKey], cause: String? = nil) -> IggyError {
        let id = attempt.operationID
        state.withLockedValue { state in
            state.fetches.removeValue(forKey: attempt.token)
            state.fetches[id] = FetchRetention(keys: keys, blocked: true)
            for key in keys {
                state.blockedProgress[key] = id
            }
        }
        return IggyError(.fetchProgressUncertain, context: cause, operationID: id)
    }

    /// Whether the client still blocks progress under `id`.
    func retainsFetch(_ id: UInt128Value) -> Bool {
        state.withLockedValue { $0.fetches[id]?.blocked == true }
    }

    /// Lifts the blocks of an attempt whose outcome stays unknown, or throws
    /// ``IggyErrorCode/operationNotRetained``.
    func abandonFetch(_ id: UInt128Value) throws {
        try state.withLockedValue { state in
            guard let retained = state.fetches[id], retained.blocked else {
                throw IggyError(.operationNotRetained, operationID: id)
            }
            for key in retained.keys where state.blockedProgress[key] == id {
                state.blockedProgress.removeValue(forKey: key)
            }
            state.fetches.removeValue(forKey: id)
        }
    }

    private static func blockedProgress(_ keys: [ProgressKey], in state: State) -> IggyError? {
        for key in keys {
            if let operationID = state.blockedProgress[key] {
                return IggyError(
                    .partitionLaneBlocked, context: "a committing read of partition \(key.partitionID) has an unknown outcome",
                    operationID: operationID, partitionID: key.partitionID)
            }
        }
        return nil
    }

    /// Ends the deferred requests in flight on the data connections, as
    /// ``IggyConnection/endDeferredRequests(committing:)`` tells.
    func endDeferredRequests(committing: Bool) {
        let slots = state.withLockedValue { Array($0.slots.values) + $0.retired.compactMap(\.slot) }
        for slot in slots {
            slot.connection?.endDeferredRequests(committing: committing)
        }
    }

    /// Lets the next request to a primary whose data connection closed dial
    /// it again, as a connect of the caller restarts the links that stayed
    /// down in the Rust SDK.
    func forgetLostConnections() {
        let slots = state.withLockedValue { Array($0.slots.values) }
        for slot in slots {
            slot.forgetLostConnection()
        }
    }

    /// The context that a request on the route of `key` names. The server
    /// refuses a poll, a store, a delete and a lookup with incarnation 0 as
    /// `historyUnavailable`. So a context without an incarnation takes the
    /// one of the route and keeps its owner and op, which the server still
    /// checks. A fully zero context carries nothing and takes the route
    /// context, as nil does. A route without an incarnation is not ready,
    /// which is a transient refusal.
    func historyContext(
        _ key: RouteKey, context: PartitionContext?, lineage: UInt64, coordinator: ClientCore, deadline: ContinuousClock.Instant
    ) async throws -> PartitionContext {
        if let context, context.incarnation != 0 {
            return context
        }
        return try await retryingLookups(lineage: lineage, coordinator: coordinator, deadline: deadline) { clustered in
            let route = try await route(key, clustered: clustered, lineage: lineage, coordinator: coordinator, deadline: deadline)
            guard route.context.incarnation != 0 else {
                throw IggyError(.transientNotAccepted, context: "the route has no partition incarnation")
            }
            guard let context, context != .empty else {
                return route.context
            }
            return PartitionContext(
                incarnation: route.context.incarnation, ownerGeneration: context.ownerGeneration, metadataOp: context.metadataOp)
        }
    }

    /// Takes one of ``maxDeferredRequests`` leases, waiting for it until
    /// `deadline`, for a caller that holds it across several requests and
    /// marks them ``Deferred/leased``. ``releaseDeferredLease()`` gives it
    /// back.
    func acquireDeferredLease(deadline: ContinuousClock.Instant) async throws {
        guard try await deferredLeases.acquire(1, deadline: deadline) else {
            throw IggyError(.transientNotAccepted, context: "\(Self.maxDeferredRequests) deferred requests were in flight until the deadline")
        }
    }

    func releaseDeferredLease() {
        deferredLeases.release(1)
    }

    /// Sends a poll or an offset request on its route. Every attempt names
    /// `context`.
    ///
    /// `deadline` is checked between attempts and caps each exchange. A
    /// request still refused at the deadline fails with the refusal,
    /// `transientNotAccepted`. No attempt of a fetch, and no retry of a
    /// deferred poll, starts once less than its reply margin is left, as
    /// `attempt_deadline` in the Rust SDK. After a refusal, a lost route lookup
    /// does not hide it: the request goes again while the client can recover.
    /// `lineage` is the one the call started under:
    /// once the caller signed in or out since, the request fails with
    /// `unauthenticated`, as nothing of the call goes out under a session the
    /// caller opened after the call started.
    ///
    /// The server can hold a deferred request for its whole wait. It goes
    /// over the same connection as the other requests of the client, which
    /// overlap with it, and holds one of ``maxDeferredRequests`` leases across
    /// its attempts, waited for until `deadline`, unless its caller holds it.
    /// A cancelled caller sends command 108 after a request that is parked,
    /// so the server drops it. A committing request answers the cancellation
    /// once, so its caller waits for that reply. One that changes no progress
    /// goes again after it lost its reply, as in the Rust SDK, with what is
    /// left of its wait.
    func send(
        _ code: CommandCode, body: Body, key: RouteKey, context: PartitionContext, lineage: UInt64, coordinator: ClientCore,
        deadline: ContinuousClock.Instant
    ) async throws -> [UInt8] {
        ClientCore.copyBytes(
            try await sendBuffer(code, body: body, key: key, context: context, lineage: lineage, coordinator: coordinator, deadline: deadline))
    }

    func sendBuffer(
        _ code: CommandCode, body: Body, key: RouteKey, context: PartitionContext, lineage: UInt64, coordinator: ClientCore,
        deadline: ContinuousClock.Instant
    ) async throws -> ByteBuffer {
        let takesLease = body.takesLease
        if takesLease {
            try await acquireDeferredLease(deadline: deadline)
        }
        defer {
            if takesLease {
                releaseDeferredLease()
            }
        }
        let clock = ContinuousClock()
        let now = clock.now
        let clustered = try await isClustered(coordinator, lineage: lineage, deadline: deadline)
        if clustered, heartbeatDue(at: now, interval: coordinator.configuration.heartbeatInterval) {
            // The requests leave the coordinator connection idle, so it is
            // pinged here once per heartbeat interval too.
            _ = try await control(.ping, [], lineage: lineage, coordinator: coordinator, deadline: deadline)
        }
        let request = Request(code: code, body: body, key: key, lineage: lineage, deadline: deadline)
        let retryDeadline = body.isDeferred ? deadline - .microseconds(DeferredPollOptions.replyMarginMicroseconds) : deadline
        var backoff = Backoff()
        var replay = Replay()
        var refusal: IggyError?
        while clock.now < (code == .fetchMessages || refusal != nil ? retryDeadline : deadline) {
            if let ended = await coordinator.callRefusal(lineage, code: code.rawValue) {
                throw replay.outcome.observe(ended)
            }
            do {
                if state.withLockedValue({ $0.clustered }) {
                    return try await sendOnPrimary(request, context: context, replay: &replay, coordinator: coordinator)
                }
                return try await sendOnCoordinator(request, context: context, replay: &replay, coordinator: coordinator)
            } catch let error as IggyError {
                if body.fetchAttempt?.mayHaveCommitted == true {
                    // A committing read that may have stored is never sent again.
                    throw error
                }
                if body.isDeferred, let ended = await coordinator.callRefusal(lineage, code: code.rawValue) {
                    // The end of the session ended the read, which stored nothing.
                    throw ended
                }
                if body.repeats, error.code == .transientNotCommitted {
                    replay = Replay()
                    refusal = error
                    try await backoff.pause(after: error, before: retryDeadline)
                    continue
                }
                if let refusal, !replay.outcome.isUncertain, error.isConnectionLoss, error.code != .staleClient, await coordinator.canRecover {
                    // An exchange that lost its connection is graded or uncertain, so this was a lookup before it.
                    try await backoff.pause(after: refusal, before: retryDeadline)
                    continue
                }
                let reconnects =
                    replay.outcome.isUncertain && error.isConnectionLoss && error.code != .staleClient
                    && coordinator.configuration.reconnection.enabled
                guard error.code == .transientNotAccepted || error.code == .deferredPollCapacityExceeded || reconnects else {
                    throw replay.outcome.observe(error)
                }
                let refused = replay.outcome.observe(error)
                refusal = refused
                if !replay.outcome.isUncertain {
                    if let frame = replay.frame {
                        body.recycle(frame.buffer)
                    }
                    replay.frame = nil
                }
                try await backoff.pause(after: refused, before: retryDeadline)
            }
        }
        throw refusal ?? IggyError(.transientNotAccepted, context: "the budget ran out before command \(code.rawValue) was sent")
    }

    /// The route context and partition count of `key` for a send, and the
    /// primary that route names. In a cluster the route is cached here so the
    /// send reuses it without a second lookup.
    func sendContext(
        _ key: RouteKey, expectedPartitionsCount: UInt32?, lineage: UInt64, coordinator: ClientCore, deadline: ContinuousClock.Instant
    ) async throws -> (context: PartitionContext, partitionsCount: UInt32, primary: UInt8) {
        let clustered = try await isClustered(coordinator, lineage: lineage, deadline: deadline)
        if clustered {
            let resolved = try await route(
                key, clustered: true, lineage: lineage, coordinator: coordinator, deadline: deadline, expectedPartitionsCount: expectedPartitionsCount)
            return (resolved.context, resolved.floor.partitionsCount, resolved.primaryReplica)
        }
        let watermark = await coordinator.metadataWatermark
        let fence = state.withLockedValue { $0.fence }
        let answer = try await lookUp(
            key, clustered: false, fence: fence, watermark: watermark, lineage: lineage, coordinator: coordinator, deadline: deadline)
        let current = await coordinator.metadataWatermark
        try state.withLockedValue { try Self.checkFence(fence, in: $0) }
        guard answer.route.context.metadataOp >= current else {
            throw IggyError(.transientNotAccepted, context: "send route predates the metadata watermark")
        }
        return (answer.route.context, answer.route.partitionsCount, answer.route.primaryReplica)
    }

    /// Thrown before a clustered balanced/keyed send is written when the
    /// partition route reports a different partition count than the caller
    /// resolved against.
    struct PartitionCountChangedError: Error {}

    /// Thrown when a coordinator-reuse clustered write releases its reuse slot
    /// between replay attempts because the coordinator connection is draining
    /// or closed, so `sendClusteredWrite` continues replaying the same frame on
    /// a data connection.
    private struct CoordinatorReuseYieldedError: Error {
        let slept: Bool
    }

    /// Sends a batch under `context` to the partition primary. A matching
    /// coordinator connection can serve the primary directly.
    /// The batch takes the lane of `key.partitionID` in the history of
    /// `context`, reserves pending-write capacity, encodes once admitted, and
    /// retains an uncertain write for resolution on the current primary.
    func sendMessages(
        _ batch: WriteBody, key: RouteKey, context: PartitionContext, expectedPartitionsCount: UInt32? = nil, lineage: UInt64,
        coordinator: ClientCore, deadline: ContinuousClock.Instant
    ) async throws -> ByteBuffer {
        let code = CommandCode.sendMessages.rawValue
        let lane = RetainedWrites.Lane.partition(incarnation: context.incarnation, partitionID: key.partitionID)
        let clustered = try await isClustered(coordinator, lineage: lineage, deadline: deadline)
        guard clustered else {
            return try await coordinator.exchangeWriteBuffer(
                code: code, body: batch, context: context, deadline: deadline, lineage: lineage, lane: lane)
        }
        try await coordinator.retainedWrites.enter(lane, deadline: deadline)
        defer { coordinator.retainedWrites.leave(lane) }
        let reservation = try await coordinator.retainedWrites.reserve(bytes: VSRFrame.headerSize + batch.size, deadline: deadline)
        let encoded: EncodedPayload
        do {
            encoded = try batch.preparePayload()
        } catch {
            coordinator.retainedWrites.free(reservation)
            throw error
        }
        let body: Body =
            switch encoded {
            case .bytes(let bytes): .fixed(bytes)
            case .preframed(let slot): .preframed(slot)
            }
        var replay = Replay(outcome: RetryOutcome(beforeWrite: batch.beforeWrite))
        do {
            let reply = try await sendClusteredWrite(
                code: .sendMessages, body: body, key: key, context: context, expectedPartitionsCount: expectedPartitionsCount,
                lineage: lineage, coordinator: coordinator, deadline: deadline, replay: &replay)
            coordinator.retainedWrites.free(reservation)
            if case .preframed = body, let buffer = replay.frame?.buffer {
                replay.frame = nil
                coordinator.sendBufferPool.release(buffer)
            }
            return reply
        } catch {
            throw await coordinator.finishClusterWrite(
                error, mayHaveCommitted: replay.outcome.isUncertain || (error as? IggyError)?.code == .transientNotCommitted,
                request: replay.frame, code: code, context: context, route: key, lane: lane, reservation: reservation)
        }
    }

    /// Replays a retained cluster send under its own request id to the current
    /// partition primary until its outcome is proved or `deadline` passes.
    func resolveSend(
        _ write: RetainedWrites.Write, route: RouteKey, deadline: ContinuousClock.Instant, lineage: UInt64, coordinator: ClientCore
    ) async throws {
        var replay = Replay()
        replay.frame = write.request
        replay.outcome.markUncertain()
        do {
            _ = try await sendClusteredWrite(
                code: .sendMessages, body: .fixed(write.payload), key: route, context: write.context, lineage: lineage,
                coordinator: coordinator, deadline: deadline, replay: &replay)
        } catch let error as IggyError where error.code == .transientNotCommitted {
            if await coordinator.isBoundToFrame(write.request) {
                throw RetainedWrites.uncertain(write, cause: "\(error)")
            }
            throw error
        }
    }

    private func sendClusteredWrite(
        code: CommandCode, body: Body, key: RouteKey, context: PartitionContext, expectedPartitionsCount: UInt32? = nil, lineage: UInt64,
        coordinator: ClientCore, deadline: ContinuousClock.Instant, replay: inout Replay
    ) async throws -> ByteBuffer {
        let clock = ContinuousClock()
        if heartbeatDue(at: clock.now, interval: coordinator.configuration.heartbeatInterval) {
            Task { [weak self, weak coordinator] in
                guard let self, let coordinator else { return }
                _ = try? await self.control(.ping, [], lineage: lineage, coordinator: coordinator, deadline: deadline)
            }
        }
        let request = Request(code: code, body: body, key: key, lineage: lineage, deadline: deadline)
        var backoff = Backoff()
        var reserveBackoff = Backoff()
        var refusal = IggyError(.transientNotAccepted, context: "the budget ran out before command \(code.rawValue) was sent")
        while clock.now < deadline {
            if let ended = await coordinator.callRefusal(lineage, code: code.rawValue) {
                throw replay.outcome.observe(ended)
            }
            if replay.outcome.isUncertain, let frame = replay.frame, !(await coordinator.isBoundToFrame(frame)) {
                throw IggyError(
                    .transientNotCommitted,
                    context: "command \(code.rawValue) may have committed under session \(frame.session), which the client no longer holds")
            }
            do {
                return try await sendOnPrimary(
                    request, context: context, expectedPartitionsCount: replay.outcome.isUncertain ? nil : expectedPartitionsCount,
                    replay: &replay, coordinator: coordinator)
            } catch let yielded as CoordinatorReuseYieldedError {
                if !yielded.slept {
                    let remaining = deadline - clock.now
                    if remaining > .zero {
                        try await Task.sleep(for: min(ClientCore.notReadyRetryInterval, remaining))
                    }
                }
                continue
            } catch let error as IggyError {
                if error.code == .freeSpaceReserveReached, !replay.outcome.isUncertain, clock.now < deadline {
                    replay.frame?.needsRestamp = true
                    refusal = error
                    try await reserveBackoff.pause(after: error, before: deadline)
                    continue
                }
                if replay.outcome.isUncertain, let frame = replay.frame, !(await coordinator.isBoundToFrame(frame)) {
                    throw IggyError(
                        .transientNotCommitted,
                        context: "command \(code.rawValue) may have committed under session \(frame.session), which the client no longer holds")
                }
                let reconnects =
                    replay.outcome.isUncertain && error.isConnectionLoss
                    && error.code != .staleClient && coordinator.configuration.reconnection.enabled
                guard error.code == .transientNotAccepted || error.code == .deferredPollCapacityExceeded || reconnects else {
                    throw replay.outcome.observe(error)
                }
                refusal = replay.outcome.observe(error)
                if !replay.outcome.isUncertain {
                    if let frame = replay.frame {
                        body.recycle(frame.buffer)
                    }
                    replay.frame = nil
                }
                try await backoff.pause(after: refusal, before: deadline)
            }
        }
        throw replay.outcome.observe(refusal)
    }

    /// Sends a non-replicated request to `replica` and returns its answer.
    /// The request carries the session's metadata watermark. On a single node
    /// it goes over the coordinator, in a cluster over a data connection to
    /// the replica, bound to the client's session. A replica the roster does
    /// not list after one more roster read fails with `invalidIdentifier`. A
    /// lost connection or a `transientNotAccepted` refusal sends the request
    /// to the same replica again until `deadline`, which ends the call with
    /// the last refusal. Any other answer, `notPrimary` included, is the
    /// caller's, as the caller chose the replica.
    func sendToReplica(
        _ replica: UInt8, code: UInt32, payload: [UInt8], lineage: UInt64, coordinator: ClientCore, deadline: ContinuousClock.Instant
    ) async throws -> [UInt8] {
        _ = try await isClustered(coordinator, lineage: lineage, deadline: deadline)
        if state.withLockedValue({ $0.nodes[replica] }) == nil {
            try await readRoster(coordinator, lineage: lineage, deadline: deadline)
        }
        let (listed, clustered) = state.withLockedValue { ($0.nodes[replica] != nil, $0.clustered) }
        guard listed else {
            throw IggyError(.invalidIdentifier, context: "the cluster roster does not list replica \(replica)")
        }
        guard clustered else {
            return try await coordinator.exchange(code: code, payload: payload, deadline: deadline, lineage: lineage)
        }
        let clock = ContinuousClock()
        var backoff = Backoff()
        var refusal = IggyError(.transientNotAccepted, context: "the budget ran out before command \(code) reached replica \(replica)")
        while clock.now < deadline {
            let watermark = await coordinator.metadataWatermark
            guard let identity = await coordinator.sessionIdentity(at: watermark) else {
                throw IggyError(.unauthenticated, context: "no session is bound to send command \(code) to replica \(replica)")
            }
            let fence = state.withLockedValue { $0.fence }
            do {
                return try await exchange(
                    onReplica: replica, code: code, payload: payload, context: ClientCore.readContext(watermark), identity: identity,
                    lineage: lineage, fence: fence, coordinator: coordinator, deadline: deadline,
                    dialDeadline: min(deadline, .now + ClientCore.failoverDialTimeout))
            } catch let unsent as UnsentRequest {
                guard unsent.refusal.code == .transientNotAccepted else {
                    throw unsent.refusal
                }
                refusal = unsent.refusal
            } catch let error as IggyError where error.code == .transientNotAccepted || error.code == .transientNotCommitted {
                refusal = error
            }
            try await backoff.pause(after: refusal, before: deadline)
        }
        throw refusal
    }

    /// What a read on a replica in the rack of the client came to.
    enum ReplicaRead: Sendable {
        case reply(ByteBuffer)
        /// The replica took no part in the failure: the client wrote nothing,
        /// the server refused the session, which the primary path recovers,
        /// the read began with less than the reply margin left before
        /// `deadline`, or the session changed under the read.
        case notOnReplica(IggyError)
        /// The replica failed the read, or took it and never answered.
        case failed(IggyError)
    }

    /// Sends a fetch once to `replica`, a backup in the rack of the client,
    /// as `FetchMessagesFromReplica`, over the data connection to it, bound to
    /// the session. No attempt goes again, as the caller reads from the
    /// primary instead, under the deferred lease that the caller holds for
    /// both reads. A connection to the replica that closed fails the read at
    /// once. The shutdown of the client, a sign-in or sign-out of the caller
    /// since `lineage`, and a cancellation end the call.
    func readOnReplica(
        _ replica: UInt8, body: Body, lineage: UInt64, coordinator: ClientCore, deadline: ContinuousClock.Instant
    ) async throws -> ReplicaRead {
        // The server answers a deferred read by its deadline less the reply
        // margin, so a read that began before that and got no reply by the
        // deadline was taken by a silent replica.
        let lastAttempt = deadline - .microseconds(DeferredPollOptions.replyMarginMicroseconds)
        let code = CommandCode.fetchMessagesFromReplica.rawValue
        if let ended = await coordinator.callRefusal(lineage, code: code) {
            throw ended
        }
        guard hasSeenCluster else {
            return .notOnReplica(IggyError(.featureUnavailable, context: "a single node has no replica to read from"))
        }
        let watermark = await coordinator.metadataWatermark
        guard let identity = await coordinator.sessionIdentity(at: watermark) else {
            return .notOnReplica(IggyError(.unauthenticated, context: "no session is bound to read from replica \(replica)"))
        }
        let fence = state.withLockedValue { $0.fence }
        let reconnects = coordinator.configuration.reconnection.enabled
        var opened: Slot?
        let started = ContinuousClock.now
        do {
            let endpoint = try await endpoint(of: replica, lineage: lineage, coordinator: coordinator, deadline: deadline)
            let slot = try slot(fence: fence, at: endpoint)
            defer { withExtendedLifetime(slot) {} }
            opened = slot
            if slot.lostConnection {
                // Waiting for a new connection would spend the budget of the
                // read from the primary. The first read after the pause dials
                // the replica again.
                if reconnects {
                    slot.forgetLostConnection()
                }
                return .failed(IggyError(.disconnected, context: "the connection to replica \(replica) closed"))
            }
            let (connection, _) = try await boundConnection(
                in: slot, at: endpoint, to: identity, lineage: lineage, coordinator: coordinator, deadline: deadline,
                dialDeadline: min(deadline, .now + ClientCore.failoverDialTimeout))
            do {
                var replay = Replay()
                return .reply(
                    try await exchange(
                        on: connection, code: code, body: body, context: ClientCore.readContext(watermark), identity: identity, lineage: lineage,
                        coordinator: coordinator, deadline: deadline, replay: &replay))
            } catch let error as IggyError {
                // As on the primary path: the server attaches the connection
                // to no session any more, or the bind needs to run again.
                switch error.code {
                case .staleClient, .unauthenticated:
                    if await coordinator.callRefusal(lineage, code: code) == nil {
                        await connection.close()
                    }
                case .transientNotAccepted:
                    slot.mark(connection, boundTo: nil)
                default:
                    break
                }
                throw error
            }
        } catch let unsent as UnsentRequest {
            if let ended = await coordinator.callRefusal(lineage, code: code) {
                throw ended
            }
            return .notOnReplica(unsent.refusal)
        } catch let error as IggyError {
            // A cancellation can reach the read as a failure of its connection.
            try Task.checkCancellation()
            if let ended = await coordinator.callRefusal(lineage, code: code) {
                throw ended
            }
            let refusesSession = [IggyErrorCode.staleClient, .unauthenticated, .invalidSession, .sessionMismatch].contains(error.code)
            if refusesSession, reconnects {
                // The client closed the connection after the refusal, which
                // says nothing about the link to the replica.
                opened?.forgetLostConnection()
            }
            guard !refusesSession, started < lastAttempt, await sessionStands(identity, fence: fence, coordinator: coordinator) else {
                return .notOnReplica(error)
            }
            return .failed(error)
        }
    }

    /// Whether the session that `identity` names, read under `fence`, is
    /// still the client's, so that a failure under it tells about the replica
    /// that served it.
    private func sessionStands(_ identity: Responses.SessionIdentity, fence: UInt128Value, coordinator: ClientCore) async -> Bool {
        guard state.withLockedValue({ $0.fence == fence }), let current = await coordinator.sessionIdentity(at: identity.metadataWatermark) else {
            return false
        }
        return Self.covers(current, identity)
    }

    func clusterOperationOnPrimary(
        _ payload: [UInt8], lineage: UInt64, coordinator: ClientCore, deadline: ContinuousClock.Instant
    ) async throws -> ClusterOperation {
        try await readRoster(coordinator, lineage: lineage, deadline: deadline)
        let (primary, fence) = state.withLockedValue { ($0.metadataPrimary, $0.fence) }
        guard let primary else { throw IggyError(.transientNotAccepted, context: "the roster has no healthy metadata primary") }
        let watermark = await coordinator.metadataWatermark
        guard let identity = await coordinator.sessionIdentity(at: watermark) else { throw IggyError(.unauthenticated) }
        let endpoint = try await endpoint(of: primary, lineage: lineage, coordinator: coordinator, deadline: deadline)
        var replay = Replay()
        do {
            let reply = try await exchange(
                at: endpoint, code: CommandCode.getClusterOperation.rawValue, body: .fixed(payload), context: ClientCore.readContext(watermark),
                identity: identity, lineage: lineage, fence: fence, coordinator: coordinator, deadline: deadline,
                dialDeadline: min(deadline, .now + ClientCore.failoverDialTimeout), replay: &replay)
            return try Responses.clusterOperation(ClientCore.copyBytes(reply.body)[...], version: reply.version)
        } catch let unsent as UnsentRequest {
            throw unsent.refusal
        }
    }

    /// The pauses between the refused attempts of one request: from
    /// `retryInterval`, doubling up to `maxRetryInterval`.
    struct Backoff {
        private var interval = PollRouter.retryInterval

        /// Waits before the next attempt, or throws `refusal` when that
        /// attempt would start past `deadline`.
        mutating func pause(after refusal: IggyError, before deadline: ContinuousClock.Instant) async throws {
            guard ContinuousClock.now + interval < deadline else {
                throw refusal
            }
            try await Task.sleep(for: interval)
            lengthen()
        }

        /// Doubles the next pause without waiting, for a caller that hands a
        /// copy to an attempt that runs beside others.
        mutating func lengthen() {
            interval = min(interval * 2, PollRouter.maxRetryInterval)
        }
    }

    /// The coordinator connection, by its epoch, while it stands at the
    /// metadata primary `replica`.
    private struct CoordinatorPin {
        let replica: UInt8
        let epoch: UInt64
    }

    private struct Request {
        let code: CommandCode
        let body: Body
        let key: RouteKey
        let lineage: UInt64
        let deadline: ContinuousClock.Instant
    }

    private struct Replay {
        var frame: VSRFrame.EncodedRequest?
        var outcome = RetryOutcome()
    }

    /// A frame the client refused to write: the session it was for was
    /// replaced, the client saw a newer metadata commit since, the caller
    /// signed in or out after the request started, or the budget ran out
    /// before the frame was dialed or sent. The replica took no part in the
    /// refusal, so it says nothing about that replica.
    private struct UnsentRequest: Error {
        let refusal: IggyError
    }

    /// Whether the roster has more than one node, reading it once when no
    /// leader check reported it yet.
    private func isClustered(_ coordinator: ClientCore, lineage: UInt64, deadline: ContinuousClock.Instant) async throws -> Bool {
        if state.withLockedValue({ $0.nodes.isEmpty }) {
            try await readRoster(coordinator, lineage: lineage, deadline: deadline)
        }
        return hasSeenCluster
    }

    private func readRoster(_ coordinator: ClientCore, lineage: UInt64, deadline: ContinuousClock.Instant) async throws {
        let readDeadline = min(deadline, ContinuousClock.now + Self.rosterReadTimeout)
        try learnRoster(body: try await control(.getClusterMetadata, [], lineage: lineage, coordinator: coordinator, deadline: readDeadline))
    }

    /// Records the roster of a roster reply. An empty one is refused.
    private func learnRoster(body: [UInt8]) throws {
        let metadata = try Responses.clusterMetadata(body[...])
        guard !metadata.nodes.isEmpty else {
            throw IggyError(.transientNotAccepted, context: "the cluster roster is empty")
        }
        learnRoster(metadata)
    }

    /// The TCP address of `replica`. A roster that does not list it is read
    /// once more before the route is refused.
    private func endpoint(of replica: UInt8, lineage: UInt64, coordinator: ClientCore, deadline: ContinuousClock.Instant) async throws -> String {
        var node = state.withLockedValue { $0.nodes[replica] }
        if node == nil {
            try await readRoster(coordinator, lineage: lineage, deadline: deadline)
            node = state.withLockedValue { $0.nodes[replica] }
        }
        guard let node else {
            throw IggyError(.transientNotAccepted, context: "the cluster roster does not list replica \(replica)")
        }
        guard node.endpoints.tcp != 0 else {
            coordinator.logger.error("The cluster node \(node.name) does not expose TCP")
            throw IggyError(.featureUnavailable, context: "the cluster node \(node.name) does not expose TCP")
        }
        return node.tcpAddress
    }

    /// Advances the idle-coordinator ping window after the background
    /// heartbeat pings the coordinator so clustered sends do not repeat it.
    func recordCoordinatorPing(interval: Duration) {
        guard interval > .zero else {
            return
        }
        state.withLockedValue { state in
            state.nextHeartbeat = ContinuousClock.now + interval
        }
    }

    private func endpointWithSocket(
        of replica: UInt8, lineage: UInt64, coordinator: ClientCore, deadline: ContinuousClock.Instant
    ) async throws -> (address: String, socket: SocketAddress?) {
        let address = try await endpoint(of: replica, lineage: lineage, coordinator: coordinator, deadline: deadline)
        let socket = state.withLockedValue { $0.nodeSockets[replica] }
        return (address, socket)
    }

    private func heartbeatDue(at now: ContinuousClock.Instant, interval: Duration) -> Bool {
        guard interval > .zero else {
            return false
        }
        return state.withLockedValue { state in
            let due = state.nextHeartbeat.map { now >= $0 } ?? false
            if state.nextHeartbeat == nil || due {
                state.nextHeartbeat = now + interval
            }
            return due
        }
    }

    /// One exchange on the coordinator connection. A connection that is gone
    /// is brought back by a ping, which reconnects, and the exchange runs
    /// once more. A stale client refusal ends the exchange, as it ends any
    /// call. `lineage` is the one of the call the exchange serves, also for
    /// a roster read or a ping on its way.
    private func control(
        _ code: CommandCode, _ payload: [UInt8], context: PartitionContext = .empty, lineage: UInt64, coordinator: ClientCore,
        deadline: ContinuousClock.Instant
    ) async throws -> [UInt8] {
        do {
            return try await coordinator.exchangeOnce(code: code.rawValue, payload: payload, context: context, deadline: deadline, lineage: lineage)
        } catch let error as IggyError where error.isReconnectable && error.code != .staleClient && ContinuousClock.now < deadline {
            try Task.checkCancellation()
            _ = try await coordinator.exchange(code: CommandCode.ping.rawValue, payload: [], deadline: deadline, lineage: lineage)
            return try await coordinator.exchangeOnce(code: code.rawValue, payload: payload, context: context, deadline: deadline, lineage: lineage)
        }
    }

    /// The single-node path: the request goes over the coordinator.
    private func sendOnCoordinator(
        _ request: Request, context: PartitionContext, replay: inout Replay, coordinator: ClientCore
    ) async throws -> ByteBuffer {
        let route = try await route(request.key, clustered: false, lineage: request.lineage, coordinator: coordinator, deadline: request.deadline)
        if state.withLockedValue({ $0.nodes[route.primaryReplica] == nil }) {
            try await readRoster(coordinator, lineage: request.lineage, deadline: request.deadline)
            guard state.withLockedValue({ $0.nodes[route.primaryReplica] != nil }) else {
                dropRoutes([request.key])
                throw IggyError(.transientNotAccepted, context: "the partition primary is absent from the roster")
            }
        }
        if state.withLockedValue({ $0.clustered }) {
            return try await sendOnPrimary(request, context: context, replay: &replay, coordinator: coordinator)
        }
        do {
            if request.body.isDeferred || request.code == .getConsumerOffset {
                return try await exchangeOnCoordinator(request, context: context, identity: route.consumerSession, replay: &replay, coordinator: coordinator)
            }
            let payload = try request.body.payload()
            if request.code == .pollMessages {
                return try await coordinator.exchangeOnceBuffer(
                    code: request.code.rawValue, payload: payload, context: context, deadline: request.deadline, lineage: request.lineage)
            }
            return try await coordinator.exchangeBuffer(
                code: request.code.rawValue, payload: payload, context: context, deadline: request.deadline, lineage: request.lineage)
        } catch let unsent as UnsentRequest {
            dropRoutes([request.key])
            throw unsent.refusal
        } catch let error as IggyError {
            dropRoutes([request.key])
            if request.code == .getConsumerOffset, error.isReconnectable, error.code != .staleClient {
                if coordinator.configuration.reconnection.enabled {
                    throw IggyError(.transientNotAccepted, context: "the coordinator connection failed: \(error)")
                }
                throw error
            }
            throw Self.gradedLoss(error, on: "the coordinator")
        }
    }

    /// A deferred request over the coordinator, where the other requests of
    /// the client overlap with it. A client that lost the connection
    /// reconnects first, as for any call.
    private func exchangeOnCoordinator(
        _ request: Request, context: PartitionContext, identity: Responses.SessionIdentity, replay: inout Replay, coordinator: ClientCore
    ) async throws -> ByteBuffer {
        do {
            _ = try await coordinator.requireAuthenticated(within: request.deadline)
        } catch let refusal as IggyError {
            throw UnsentRequest(refusal: refusal)
        }
        guard let signedIn = await coordinator.signedInConnection(for: identity) else {
            throw UnsentRequest(refusal: IggyError(.transientNotAccepted, context: "the coordinator is not bound to the session of the route"))
        }
        do {
            return try await exchange(
                on: signedIn.connection, code: request.code.rawValue, body: request.body, context: context, identity: identity,
                lineage: request.lineage, coordinator: coordinator, deadline: request.deadline, replay: &replay)
        } catch let error as IggyError {
            await coordinator.deferredRequestFailed(with: error, on: signedIn.epoch, for: identity, lineage: request.lineage)
            throw error
        }
    }

    /// The cluster path: the request goes over the data connection to the
    /// partition primary.
    private func sendOnPrimary(
        _ request: Request, context: PartitionContext, expectedPartitionsCount: UInt32? = nil, replay: inout Replay, coordinator: ClientCore
    ) async throws -> ByteBuffer {
        let route = try await route(
            request.key, clustered: true, lineage: request.lineage, coordinator: coordinator, deadline: request.deadline,
            expectedPartitionsCount: expectedPartitionsCount)
        if let expected = expectedPartitionsCount, route.floor.partitionsCount > 0, route.floor.partitionsCount != expected {
            throw PartitionCountChangedError()
        }
        var source = MissSource.replica(identity: route.consumerSession, lineage: request.lineage, fence: route.fence)
        do {
            let primaryTarget = try await endpointWithSocket(
                of: route.primaryReplica, lineage: request.lineage, coordinator: coordinator, deadline: request.deadline)
            let primaryEndpoint = primaryTarget.address
            if request.code == .sendMessages,
                let signedIn = await coordinator.beginCoordinatorReuseWrite(
                    for: route.consumerSession, at: primaryEndpoint, socket: primaryTarget.socket)
            {
                source = .coordinator(epoch: signedIn.epoch, lineage: request.lineage)
                var holdingReuseSlot = true
                do {
                    let reply = try await exchange(
                        on: signedIn.connection, code: request.code.rawValue, body: request.body, context: context,
                        identity: route.consumerSession, lineage: request.lineage, coordinator: coordinator, deadline: request.deadline,
                        replay: &replay, coordinatorReuseEpoch: signedIn.epoch, holdingReuseSlot: &holdingReuseSlot)
                    if holdingReuseSlot {
                        holdingReuseSlot = false
                        await coordinator.endCoordinatorReuseWrite()
                    }
                    return reply
                } catch let yielded as CoordinatorReuseYieldedError {
                    if holdingReuseSlot {
                        holdingReuseSlot = false
                        await coordinator.endCoordinatorReuseWrite()
                    }
                    throw yielded
                } catch let error as IggyError {
                    if holdingReuseSlot {
                        holdingReuseSlot = false
                        await coordinator.endCoordinatorReuseWrite()
                    }
                    await coordinator.deferredRequestFailed(
                        with: error, on: signedIn.epoch, for: route.consumerSession, lineage: request.lineage)
                    if error.code == .notPrimary { throw error }
                    if error.isConnectionLoss, error.code != .staleClient {
                        if replay.frame?.operation.isPartition == true, error.code != .notConnected, error.code != .cannotEstablishConnection {
                            replay.outcome.markUncertain()
                        }
                        if replay.outcome.isUncertain { throw error }
                    }
                    throw Self.gradedLoss(ClientCore.graded(error), on: primaryEndpoint)
                } catch {
                    if holdingReuseSlot {
                        holdingReuseSlot = false
                        await coordinator.endCoordinatorReuseWrite()
                    }
                    throw error
                }
            }
            return try await exchange(
                at: primaryEndpoint, code: request.code.rawValue, body: request.body, context: context,
                identity: route.consumerSession, lineage: request.lineage, fence: route.fence, coordinator: coordinator, deadline: request.deadline,
                dialDeadline: request.deadline, replay: &replay
            ).body
        } catch let unsent as UnsentRequest {
            dropRoutes([request.key])
            throw unsent.refusal
        } catch let error as IggyError {
            if error.code == .notPrimary {
                // A fetch names several partitions and the refusal
                // does not name the one that moved, so its caller looks up
                // every route again.
                guard request.code != .fetchMessages else {
                    throw error
                }
                markNotPrimary(route, partitionID: request.key.partitionID)
                throw ClientCore.graded(error)
            }
            if error.code == .freeSpaceReserveReached {
                throw error
            }
            dropRoutes([request.key])
            if error.isNamespaceMiss, await !isMetadataPrimary(route.primaryReplica, answeredOn: source, coordinator: coordinator, deadline: request.deadline) {
                throw IggyError(.transientNotAccepted, context: "replica \(route.primaryReplica) is not the metadata primary: \(error)")
            }
            throw error
        }
    }

    /// One request over the data connection to `replica`, bound to
    /// `identity` first. Every frame is stamped under a check that the
    /// session is still the client's and the caller did not sign in or out
    /// after `lineage`, so nothing is written for a session that was
    /// replaced. A new connection is dialed until `dialDeadline`.
    private func exchange(
        onReplica replica: UInt8, code: UInt32, payload: [UInt8], context: PartitionContext, identity: Responses.SessionIdentity, lineage: UInt64,
        fence: UInt128Value, coordinator: ClientCore, deadline: ContinuousClock.Instant, dialDeadline: ContinuousClock.Instant
    ) async throws -> [UInt8] {
        var replay = Replay()
        return try await exchange(
            onReplica: replica, code: code, body: .fixed(payload), context: context, identity: identity, lineage: lineage, fence: fence,
            coordinator: coordinator, deadline: deadline, dialDeadline: dialDeadline, replay: &replay)
    }

    private func exchange(
        onReplica replica: UInt8, code: UInt32, body: Body, context: PartitionContext, identity: Responses.SessionIdentity, lineage: UInt64,
        fence: UInt128Value, coordinator: ClientCore, deadline: ContinuousClock.Instant, dialDeadline: ContinuousClock.Instant, replay: inout Replay
    ) async throws -> [UInt8] {
        let endpoint = try await endpoint(of: replica, lineage: lineage, coordinator: coordinator, deadline: deadline)
        return ClientCore.copyBytes(
            try await exchange(
                at: endpoint, code: code, body: body, context: context, identity: identity, lineage: lineage, fence: fence, coordinator: coordinator,
                deadline: deadline, dialDeadline: dialDeadline, replay: &replay
            ).body)
    }

    private func exchange(
        at endpoint: String, code: UInt32, body: Body, context: PartitionContext, identity: Responses.SessionIdentity, lineage: UInt64,
        fence: UInt128Value, coordinator: ClientCore, deadline: ContinuousClock.Instant, dialDeadline: ContinuousClock.Instant, replay: inout Replay
    ) async throws -> (body: ByteBuffer, version: ProtocolVersion) {
        let slot = try slot(fence: fence, at: endpoint)
        defer { withExtendedLifetime(slot) {} }
        let bound: BoundConnection
        do {
            bound = try await boundConnection(
                in: slot, at: endpoint, to: identity, lineage: lineage, coordinator: coordinator, deadline: deadline, dialDeadline: dialDeadline)
        } catch let error as IggyError where error.isReconnectable {
            // Only a bind fails this way. Another connection or sign-in can
            // lift it, so the request is routed again.
            throw IggyError(.transientNotAccepted, context: "binding the session on \(endpoint) failed: \(error)")
        }
        let (connection, version) = bound
        do {
            let response = try await exchange(
                on: connection, code: code, body: body, context: context, identity: identity, lineage: lineage, coordinator: coordinator,
                deadline: deadline, replay: &replay)
            return (response, version)
        } catch let error as IggyError {
            switch error.code {
            case .staleClient, .unauthenticated:
                // The server attaches the connection to no session any more.
                // It closes with all that it carries, as in the Rust SDK,
                // unless the caller ends the session: the server still answers
                // the committing reads then.
                if await coordinator.callRefusal(lineage, code: code) == nil {
                    await connection.close()
                }
            case .transientNotAccepted:
                slot.mark(connection, boundTo: nil)
            default:
                break
            }
            if error.code == .notPrimary { throw error }
            if code == CommandCode.getConsumerOffset.rawValue, error.isReconnectable, error.code != .staleClient {
                if coordinator.configuration.reconnection.enabled {
                    throw IggyError(.transientNotAccepted, context: "the connection to \(endpoint) failed: \(error)")
                }
                throw error
            }
            if error.isConnectionLoss, error.code != .staleClient {
                if replay.frame?.operation.isPartition == true, error.code != .notConnected, error.code != .cannotEstablishConnection {
                    replay.outcome.markUncertain()
                }
                if replay.outcome.isUncertain { throw error }
            }
            throw Self.gradedLoss(ClientCore.graded(error), on: endpoint)
        }
    }

    /// The connection of `slot`, bound to `identity`. If it is not, one
    /// request dials it, until `dialDeadline`, and binds it, and the others
    /// wait for that until their own `deadline`. The requests in flight on a
    /// connection that binds again go on, also when the server refuses the
    /// bind. Without automatic reconnection a connection that closed is not
    /// dialed again, as a link of the Rust SDK stays down, and the request is
    /// refused until the caller connects. A bind that fails throws what
    /// failed it, for the caller to grade.
    private func boundConnection(
        in slot: Slot, at endpoint: String, to identity: Responses.SessionIdentity, lineage: UInt64, coordinator: ClientCore,
        deadline: ContinuousClock.Instant, dialDeadline: ContinuousClock.Instant
    ) async throws -> BoundConnection {
        if let bound = slot.connection(boundTo: identity) {
            return bound
        }
        guard try await slot.opening.acquire(1, deadline: deadline) else {
            throw UnsentRequest(
                refusal: IggyError(.transientNotAccepted, context: "the budget ran out while another request opened the connection to \(endpoint)"))
        }
        defer { slot.opening.release(1) }
        if let bound = slot.connection(boundTo: identity) {
            return bound
        }
        let open = slot.connection
        let connection: any IggyConnection
        if let open {
            connection = open
        } else {
            guard coordinator.configuration.reconnection.enabled || !slot.lostConnection else {
                throw IggyError(.transientNotAccepted, context: "the connection to \(endpoint) closed and automatic reconnection is disabled")
            }
            let dialed: (any IggyConnection)?
            do {
                dialed = try await coordinator.dial(endpoint, deadline: dialDeadline)
            } catch let error as IggyError where error.isReconnectable {
                try? await readRoster(coordinator, lineage: lineage, deadline: deadline)
                throw IggyError(.transientNotAccepted, context: "cannot reach \(endpoint): \(error)")
            }
            guard let dialed else {
                throw UnsentRequest(refusal: IggyError(.transientNotAccepted, context: "the budget ran out before \(endpoint) was dialed"))
            }
            connection = dialed
            slot.install(connection)
        }
        let version: ProtocolVersion
        do {
            version = try await bind(connection, to: identity, lineage: lineage, coordinator: coordinator, deadline: deadline)
        } catch let error as IggyError {
            if error.code == .unauthenticated || error.code == .staleClient {
                slot.mark(connection, boundTo: nil)
                let ended = await coordinator.callRefusal(lineage, code: CommandCode.bindSession.rawValue)
                if open == nil || ended == nil {
                    await connection.close()
                }
                if let ended {
                    throw UnsentRequest(refusal: ended)
                }
                if error.code == .unauthenticated {
                    await coordinator.dataConnectionSessionEnded(for: identity)
                }
                throw UnsentRequest(refusal: error)
            }
            if open == nil {
                await connection.close()
            }
            throw error
        }
        slot.mark(connection, boundTo: identity, version: version)
        return (connection, version)
    }

    /// A request that lost its connection after it was written may have been
    /// applied, so its outcome is unknown on either path. One that found no
    /// connection or no session was not written and is routed again. A reply
    /// that refused it as a stale client ends it with that refusal.
    private static func gradedLoss(_ error: IggyError, on endpoint: String) -> IggyError {
        switch error.code {
        case .notConnected, .cannotEstablishConnection, .unauthenticated:
            return IggyError(.transientNotAccepted, context: "\(endpoint) took no request: \(error)")
        case .staleClient:
            return error
        default:
            guard error.isReconnectable else {
                return error
            }
            return IggyError(.transientNotCommitted, context: "the connection to \(endpoint) failed: \(error)")
        }
    }

    /// Whether a connection bound to `bound` serves `wanted` too.
    private static func covers(_ bound: Responses.SessionIdentity, _ wanted: Responses.SessionIdentity) -> Bool {
        bound.clientID == wanted.clientID && bound.session == wanted.session && bound.metadataWatermark >= wanted.metadataWatermark
    }

    private func bind(
        _ connection: any IggyConnection, to identity: Responses.SessionIdentity, lineage: UInt64, coordinator: ClientCore,
        deadline: ContinuousClock.Instant
    ) async throws -> ProtocolVersion {
        let secret = await coordinator.bindSecret
        let initial = await coordinator.negotiatedProtocol
        return try await ProtocolVersion.negotiateBinding(session: identity.session, initial: initial) { version in
            let payload = try Requests.bindSession(
                clientID: identity.clientID, session: identity.session, metadataWatermark: identity.metadataWatermark,
                bindSecret: secret, version: version)
            var replay = Replay()
            return ClientCore.copyBytes(
                try await exchange(
                    on: connection, code: CommandCode.bindSession.rawValue, body: .fixed(payload), context: .empty, identity: identity, lineage: lineage,
                    coordinator: coordinator, deadline: deadline, replay: &replay))
        }
    }

    /// One exchange that does not take the exchange lock of the coordinator,
    /// stamped from the shared session for `identity`. `notPrimary` is graded
    /// as on the coordinator.
    /// A stamp refused for a stale `identity` or `lineage`, or a budget that
    /// ran out first, throws ``UnsentRequest``, since nothing was written.
    /// An offset write answered "not committed" goes again under its request
    /// id, as on the coordinator, until `requestTimeout` from the first
    /// attempt or `deadline` passes: the server answers the replay from its
    /// reply cache if the write committed. The retained frame also survives a
    /// route refresh or a lost connection, while the same session is bound.
    /// A deferred request waits until `deadline`, which its own request
    /// timeout set.
    private func exchange(
        on connection: any IggyConnection, code: UInt32, body: Body, context: PartitionContext, identity: Responses.SessionIdentity,
        lineage: UInt64, coordinator: ClientCore, deadline: ContinuousClock.Instant, replay: inout Replay,
        coordinatorReuseEpoch: UInt64? = nil
    ) async throws -> ByteBuffer {
        var unusedHolding = false
        return try await exchange(
            on: connection, code: code, body: body, context: context, identity: identity, lineage: lineage,
            coordinator: coordinator, deadline: deadline, replay: &replay,
            coordinatorReuseEpoch: coordinatorReuseEpoch, holdingReuseSlot: &unusedHolding)
    }

    private func exchange(
        on connection: any IggyConnection, code: UInt32, body: Body, context: PartitionContext, identity: Responses.SessionIdentity,
        lineage: UInt64, coordinator: ClientCore, deadline: ContinuousClock.Instant, replay: inout Replay,
        coordinatorReuseEpoch: UInt64?, holdingReuseSlot: inout Bool
    ) async throws -> ByteBuffer {
        let replayDeadline =
            body.isDeferred || code == CommandCode.sendMessages.rawValue ? deadline : min(deadline, .now + coordinator.configuration.requestTimeout)
        guard replayDeadline > .now else {
            throw UnsentRequest(refusal: IggyError(.transientNotAccepted, context: "the budget ran out before command \(code) was sent"))
        }
        let request: VSRFrame.EncodedRequest
        if var retained = replay.frame {
            if retained.needsRestamp {
                replay.frame = nil
                do {
                    if retained.clientID == identity.clientID, retained.session == identity.session {
                        try await coordinator.restampRequest(&retained, for: identity, lineage: lineage)
                    } else if case .preframed = body {
                        retained = try await coordinator.stampFrameBuffer(
                            code: code, frame: retained.buffer, context: context, for: identity, lineage: lineage)
                    } else {
                        retained = try await coordinator.stampRequest(
                            code: code, encoded: try body.encodedPayload(), context: context, for: identity, lineage: lineage)
                    }
                } catch let refusal as IggyError where refusal.code == .transientNotAccepted || refusal.code == .unauthenticated {
                    body.recycle(retained.buffer)
                    throw UnsentRequest(refusal: refusal)
                }
                replay.frame = retained
                request = retained
            } else {
                guard retained.clientID == identity.clientID, retained.session == identity.session else {
                    throw UnsentRequest(refusal: IggyError(.unauthenticated, context: "the retained request belongs to a replaced session"))
                }
                if let ended = await coordinator.lineageRefusal(lineage, code: code) {
                    throw UnsentRequest(refusal: ended)
                }
                request = retained
            }
        } else {
            do {
                request = try await coordinator.stampRequest(
                    code: code, encoded: try body.encodedPayload(), context: context, for: identity, lineage: lineage)
            } catch let refusal as IggyError where refusal.code == .transientNotAccepted || refusal.code == .unauthenticated {
                throw UnsentRequest(refusal: refusal)
            }
            replay.frame = request
        }
        while true {
            let raw: RawFrame
            do {
                body.fetchAttempt?.sent(request.requestID)
                raw = try await connection.exchange(
                    request.buffer, requestID: request.requestID, hasSession: request.session != 0,
                    isLogout: request.operation == .logout, timeout: replayDeadline - .now,
                    cancellation: request.deferredCancellationBuffer.map { DeferredCancellation(frame: $0, isAnswered: body.commits) },
                    beforeWrite: replay.outcome.preWriteFence)
            } catch is CancelledBeforeWriteError {
                body.fetchAttempt?.refused()
                throw CancellationError()
            } catch let refusal as PreWriteRefusalError {
                body.fetchAttempt?.refused()
                throw refusal.error
            } catch is CancellationError {
                if request.operation.isPartition {
                    replay.outcome.markUncertain()
                }
                throw CancellationError()
            } catch let lost as IggyError {
                if lost.code == .notConnected || lost.code == .cannotEstablishConnection {
                    body.fetchAttempt?.refused()
                }
                guard replay.outcome.isUncertain else {
                    throw lost
                }
                // A replay that found the connection closed wrote nothing, but
                // `notConnected` would route the write again under a new id.
                throw IggyError(.disconnected, context: "an earlier attempt may have committed, then: \(lost)")
            }
            let frameBuf = raw.buffer
            let answer: IggyError
            do {
                let body = try VSRFrame.decodeReply(raw)
                guard replay.outcome.isUncertain, !VSRFrame.hasCommittedResult(frameBuf) else {
                    return body
                }
                answer = IggyError(.transientNotCommitted, context: "the reply does not prove the earlier attempt committed")
            } catch let refusal as IggyError {
                if VSRFrame.peekCommand(frameBuf) == .reply, VSRFrame.readReplyStatus(frameBuf) == refusal.rawCode,
                    CommitErrorScope.request.provesNothingStored(refusal.code)
                {
                    body.fetchAttempt?.refused()
                }
                if body.commits, refusal.code == .transientNotAccepted, Task.isCancelled {
                    // The cancellation won, so the server stored nothing.
                    throw CancellationError()
                }
                if VSRFrame.peekCommand(frameBuf) == .eviction, refusal.code == .staleClient {
                    // As on the coordinator, a stale client eviction ends only
                    // the binding of the connection, so the request is lost with
                    // it and a new connection binds the same session again.
                    await connection.retire()
                    throw IggyError(.disconnected, context: "\(refusal)")
                }
                if VSRFrame.peekCommand(frameBuf) == .eviction, ClientCore.endsSessionOfWrite(refusal, request.operation) {
                    // A write can commit before an eviction ends its session.
                    await connection.retire()
                    throw IggyError(.transientNotCommitted, context: "\(refusal)")
                }
                answer = refusal
            }
            coordinator.logger.debug(
                "The server refused the request",
                metadata: [
                    "code": "\(code)", "request_id": "\(request.requestID)", "error": "\(answer)", "metadata_watermark": "\(identity.metadataWatermark)",
                ])
            if answer.code == .notPrimary, !VSRFrame.hasCommittedResult(frameBuf) {
                throw answer
            }
            guard request.operation.isPartition, replay.outcome.isUncertain || answer.code == .transientNotCommitted else {
                throw ClientCore.graded(answer)
            }
            let error = replay.outcome.observe(ClientCore.graded(answer), committed: VSRFrame.hasCommittedResult(frameBuf))
            // Once the outcome is unknown, any answer but a transient one ends
            // the replay, as the same request id gets the same answer again.
            // So does a budget that leaves a replay no time for its reply.
            let transient =
                answer.code == .transientNotCommitted || answer.code == .transientNotAccepted || answer.code == .notPrimary
                || answer.code == .freeSpaceReserveReached
            let pause = ClientCore.notReadyRetryInterval
            guard error.code == .transientNotCommitted, transient, replayDeadline - .now >= pause + pause else {
                throw error
            }
            if let reuseEpoch = coordinatorReuseEpoch {
                if holdingReuseSlot {
                    holdingReuseSlot = false
                    await coordinator.endCoordinatorReuseWrite()
                }
                if await coordinator.isCoordinatorReuseDraining {
                    throw CoordinatorReuseYieldedError(slept: false)
                }
                try await Task.sleep(for: pause)
                if let ended = await coordinator.lineageRefusal(lineage, code: code) {
                    throw replay.outcome.observe(ended)
                }
                guard await coordinator.reacquireCoordinatorReuseWrite(for: identity, epoch: reuseEpoch) else {
                    throw CoordinatorReuseYieldedError(slept: true)
                }
                holdingReuseSlot = true
            } else {
                try await Task.sleep(for: pause)
                if let ended = await coordinator.lineageRefusal(lineage, code: code) {
                    throw replay.outcome.observe(ended)
                }
            }
        }
    }

    /// The cached route of `key` if the session still holds it, else a new
    /// lookup.
    private func route(
        _ key: RouteKey, clustered: Bool, lineage: UInt64, coordinator: ClientCore, deadline: ContinuousClock.Instant,
        expectedPartitionsCount: UInt32? = nil
    ) async throws -> Route {
        let watermark = coordinator.currentMetadataWatermark
        let (fence, cached, started) = state.withLockedValue { ($0.fence, $0.routes[key], $0.sequence) }
        if let cached, cached.isUsable(fence: fence, watermark: watermark),
            expectedPartitionsCount == nil || cached.floor.partitionsCount == 0 || cached.floor.partitionsCount == expectedPartitionsCount
        {
            return cached
        }
        var preferred = cached
        while true {
            let (response, source) = try await lookUp(
                key, clustered: clustered, fence: fence, watermark: watermark, lineage: lineage, coordinator: coordinator,
                deadline: deadline, preferred: preferred)
            guard let session = await coordinator.sessionIdentity(at: response.context.metadataOp) else {
                throw IggyError(.transientNotAccepted, context: "no session is bound to route partition \(key.partitionID)")
            }
            let version = (epoch: response.configurationEpoch, view: response.view)
            let route = Route(
                fence: fence, primaryReplica: response.primaryReplica, consumerSession: session, context: response.context, version: version, floor: response)
            try await validate(route, coordinator: coordinator)
            let confirmation = try state.withLockedValue { state -> Route? in
                try Self.checkFence(route.fence, in: state)
                if let previous = state.routes[key],
                    route.context.metadataOp < previous.context.metadataOp
                        || route.context.incarnation < previous.context.incarnation
                            && (!key.usesName || route.context.metadataOp == previous.context.metadataOp)
                {
                    throw IggyError(.transientNotAccepted, context: "the partition route predates the cached history")
                }
                let history = ProgressKey(partitionID: key.partitionID, incarnation: route.context.incarnation)
                let aliases = state.aliases[history] ?? []
                for alias in aliases {
                    guard let known = state.routes[alias] else { continue }
                    if !known.accepts(response, from: source, started: started) {
                        if clustered, source == nil, preferred?.askFirst == nil, known.askFirst == response.primaryReplica,
                            known.accepts(response, from: response.primaryReplica, started: started)
                        {
                            return known
                        }
                        throw IggyError(.transientNotAccepted, context: "stale or conflicting partition route")
                    }
                }
                for alias in aliases {
                    if var known = state.routes[alias] {
                        known.floor = response
                        known.refusedAt = 0
                        if !known.stale, known.version < version {
                            known.stale = true
                            known.invalidatedAt = ContinuousClock.now
                        }
                        state.routes[alias] = known
                    }
                }
                state.cache(route, for: key, history: history)
                return nil
            }
            guard let confirmation else { return route }
            preferred = confirmation
        }
    }

    /// Looks up the route of `key`: on the metadata primary in a cluster, on
    /// the coordinator on a single node.
    private func lookUp(
        _ key: RouteKey, clustered: Bool, fence: UInt128Value, watermark: UInt64, lineage: UInt64, coordinator: ClientCore,
        deadline: ContinuousClock.Instant, preferred: Route? = nil
    ) async throws -> (route: Responses.PartitionRoute, source: UInt8?) {
        let code = await coordinator.negotiatedProtocol.routeCommand
        do {
            return try await resolve(
                key, code: code, clustered: clustered, fence: fence, watermark: watermark, lineage: lineage, coordinator: coordinator,
                deadline: deadline, preferred: preferred)
        } catch let error as IggyError where error.code == .epochRoutesRequired && code == .getPartitionRoute {
            try await coordinator.refreshProtocol(lineage: lineage, deadline: deadline)
            guard await coordinator.negotiatedProtocol.routeCommand == .getPartitionEpochRoute else { throw error }
            return try await resolve(
                key, code: .getPartitionEpochRoute, clustered: clustered, fence: fence, watermark: watermark, lineage: lineage,
                coordinator: coordinator, deadline: deadline, preferred: preferred)
        }
    }

    private func resolve(
        _ key: RouteKey, code: CommandCode, clustered: Bool, fence: UInt128Value, watermark: UInt64, lineage: UInt64, coordinator: ClientCore,
        deadline: ContinuousClock.Instant, preferred: Route?
    ) async throws -> (route: Responses.PartitionRoute, source: UInt8?) {
        let payload = try Requests.partitionRoute(streamID: key.stream, topicID: key.topic, partitionID: key.partitionID)
        let context = ClientCore.readContext(watermark)
        if clustered, let preferred, let replica = preferred.askFirst,
            let identity = await coordinator.sessionIdentity(at: watermark)
        {
            do {
                let body = try await exchange(
                    onReplica: replica, code: code.rawValue, payload: payload, context: context,
                    identity: identity, lineage: lineage, fence: fence, coordinator: coordinator, deadline: deadline,
                    dialDeadline: min(deadline, .now + ClientCore.failoverDialTimeout))
                let response = try Responses.partitionRoute(body[...], byEpoch: code == .getPartitionEpochRoute)
                if response.context.incarnation > preferred.context.incarnation
                    || response.context.incarnation == preferred.context.incarnation
                        && preferred.accepts(response, from: replica, started: preferred.refusedAt)
                {
                    return (response, replica)
                }
            } catch let unsent as UnsentRequest {
                throw unsent.refusal
            } catch let error as IggyError
                where error.code == .transientNotAccepted || error.code == .transientNotCommitted || error.isNamespaceMiss || error.isConnectionLoss
            {
                // A failed hint leaves the metadata primary as the fallback.
            }
        }
        let body =
            clustered
            ? try await lookUpInCluster(payload, code: code, context: context, fence: fence, lineage: lineage, coordinator: coordinator, deadline: deadline)
            : try await control(code, payload, context: context, lineage: lineage, coordinator: coordinator, deadline: deadline)
        return (try Responses.partitionRoute(body[...], byEpoch: code == .getPartitionEpochRoute), nil)
    }

    /// Looks up a route on the metadata primary, whose miss is final: over
    /// the coordinator when it stands there, so the session needs no second
    /// connection to it, else over a data connection. When the roster names
    /// none, or the one it names does not answer, the coordinator answers
    /// instead, and since it can be a backup its miss is a refusal. A
    /// metadata primary that does not answer is forgotten, so the next
    /// lookup reads the roster again and finds the one a view change elected.
    /// One the client refused to write to, for a stale session or watermark
    /// or a budget that ran out, is kept, and the refusal routes the lookup
    /// again.
    private func lookUpInCluster(
        _ payload: [UInt8], code: CommandCode, context: PartitionContext, fence: UInt128Value, lineage: UInt64, coordinator: ClientCore,
        deadline: ContinuousClock.Instant
    ) async throws -> [UInt8] {
        if state.withLockedValue({ $0.metadataPrimary == nil }) {
            try await readRoster(coordinator, lineage: lineage, deadline: deadline)
        }
        if let pinned = await coordinatorAtMetadataPrimary(coordinator) {
            do {
                return try await control(code, payload, context: context, lineage: lineage, coordinator: coordinator, deadline: deadline)
            } catch let error as IggyError where error.isNamespaceMiss {
                throw await coordinatorMiss(error, pinned: pinned, lineage: lineage, coordinator: coordinator, deadline: deadline)
            }
        }
        if let metadataPrimary = state.withLockedValue({ $0.metadataPrimary }) {
            guard let identity = await coordinator.sessionIdentity(at: context.metadataOp) else {
                throw IggyError(.transientNotAccepted, context: "no session is bound to look up a route")
            }
            do {
                // The coordinator is queued behind this dial, so a metadata
                // primary that drops it must not spend the whole budget.
                return try await exchange(
                    onReplica: metadataPrimary, code: code.rawValue, payload: payload, context: context,
                    identity: identity, lineage: lineage, fence: fence, coordinator: coordinator, deadline: deadline,
                    dialDeadline: min(deadline, .now + ClientCore.failoverDialTimeout))
            } catch let unsent as UnsentRequest {
                throw unsent.refusal
            } catch let error as IggyError where error.code == .transientNotAccepted || error.code == .transientNotCommitted {
                // A lookup reads, so one lost in flight changed nothing.
                state.withLockedValue { $0.metadataPrimary = nil }
                coordinator.logger.debug("The metadata primary did not answer the route lookup: \(error)")
            } catch let error as IggyError where error.isNamespaceMiss {
                let source = MissSource.replica(identity: identity, lineage: lineage, fence: fence)
                guard await isMetadataPrimary(metadataPrimary, answeredOn: source, coordinator: coordinator, deadline: deadline) else {
                    throw IggyError(.transientNotAccepted, context: "replica \(metadataPrimary) is no longer the metadata primary: \(error)")
                }
                throw error
            }
        }
        do {
            return try await control(code, payload, context: context, lineage: lineage, coordinator: coordinator, deadline: deadline)
        } catch let error as IggyError where error.isNamespaceMiss {
            throw IggyError(.transientNotAccepted, context: "the coordinator answered the route lookup in place of the metadata primary: \(error)")
        }
    }

    /// The connection a namespace miss came back on: the coordinator
    /// connection of `epoch`, or the data connection to the replica, bound
    /// as for the request that missed.
    private enum MissSource {
        case coordinator(epoch: UInt64, lineage: UInt64)
        case replica(identity: Responses.SessionIdentity, lineage: UInt64, fence: UInt128Value)
    }

    /// Whether `replica` is the metadata primary. The roster the client holds
    /// can predate a view change, so, as in the Rust SDK, the roster is read
    /// again on the connection that answered the miss before the miss counts
    /// as final. A miss from the coordinator counts only while its connection
    /// stands, so the miss and the roster read came from the same replica.
    private func isMetadataPrimary(
        _ replica: UInt8, answeredOn source: MissSource, coordinator: ClientCore, deadline: ContinuousClock.Instant
    ) async -> Bool {
        guard state.withLockedValue({ $0.metadataPrimary }) == replica else {
            return false
        }
        do {
            switch source {
            case .coordinator(let epoch, let lineage):
                try await readRoster(coordinator, lineage: lineage, deadline: deadline)
                guard await coordinator.standingConnection?.epoch == epoch else {
                    return false
                }
            case .replica(let identity, let lineage, let fence):
                let readDeadline = min(deadline, ContinuousClock.now + Self.rosterReadTimeout)
                let body = try await exchange(
                    onReplica: replica, code: CommandCode.getClusterMetadata.rawValue, payload: [], context: .empty, identity: identity,
                    lineage: lineage, fence: fence, coordinator: coordinator, deadline: readDeadline, dialDeadline: readDeadline)
                try learnRoster(body: body)
            }
        } catch {
            return false
        }
        return state.withLockedValue({ $0.metadataPrimary }) == replica
    }

    /// The coordinator connection while it stands at the address the roster
    /// lists for the metadata primary. A literal address in the roster is
    /// compared with the address the connection reached, as a host name with
    /// an address for each node reaches any of them. A host name in the
    /// roster is compared with the spelling the connection was dialed at: a
    /// lookup on every send costs too much. A coordinator dialed at an
    /// address of that name is therefore not taken for the metadata primary.
    private func coordinatorAtMetadataPrimary(_ coordinator: ClientCore) async -> CoordinatorPin? {
        guard let standing = await coordinator.standingConnection else {
            return nil
        }
        return state.withLockedValue { state in
            guard let replica = state.metadataPrimary, let node = state.nodes[replica],
                stands(at: node.tcpAddress, dialed: standing.address, reached: standing.reached)
            else {
                return nil
            }
            return CoordinatorPin(replica: replica, epoch: standing.epoch)
        }
    }

    /// `miss`, which the coordinator answered, when `pinned` stood at the
    /// metadata primary and still does, as a roster read confirms. Else the
    /// refusal that routes the request again.
    private func coordinatorMiss(
        _ miss: IggyError, pinned: CoordinatorPin?, lineage: UInt64, coordinator: ClientCore, deadline: ContinuousClock.Instant
    ) async -> IggyError {
        guard let pinned,
            await isMetadataPrimary(
                pinned.replica, answeredOn: .coordinator(epoch: pinned.epoch, lineage: lineage), coordinator: coordinator, deadline: deadline)
        else {
            return IggyError(.transientNotAccepted, context: "the coordinator is not the confirmed metadata primary: \(miss)")
        }
        return miss
    }

    /// Refuses a route the session moved past: a reset replaced it, or a
    /// metadata commit newer than the route was seen since.
    private func validate(_ route: Route, coordinator: ClientCore) async throws {
        let watermark = await coordinator.metadataWatermark
        try state.withLockedValue { try Self.checkFence(route.fence, in: $0) }
        guard route.context.metadataOp >= watermark else {
            throw IggyError(.transientNotAccepted, context: "the route predates metadata commit \(watermark)")
        }
    }

    private static func checkFence(_ fence: UInt128Value, in state: State) throws {
        guard fence == state.fence else {
            throw IggyError(.transientNotAccepted, context: "the route belongs to a replaced session")
        }
    }

    /// The slot of the data connection to `endpoint`. A session replaced
    /// since `fence` throws ``UnsentRequest``, since nothing was written.
    private func slot(fence: UInt128Value, at endpoint: String) throws -> Slot {
        try state.withLockedValue { state in
            do {
                try Self.checkFence(fence, in: state)
            } catch let refusal as IggyError {
                throw UnsentRequest(refusal: refusal)
            }
            if let slot = state.slots[endpoint] {
                return slot
            }
            guard state.nodes.values.contains(where: { $0.tcpAddress == endpoint }) else {
                throw UnsentRequest(refusal: IggyError(.transientNotAccepted, context: "the endpoint left the roster"))
            }
            guard state.slots.count < Self.maxDataConnections else {
                throw IggyError(.invalidConfiguration, context: "the pool of \(Self.maxDataConnections) primary connections is full")
            }
            let slot = Slot()
            state.slots[endpoint] = slot
            return slot
        }
    }

    private func markNotPrimary(_ route: Route, partitionID: UInt32) {
        let now = ContinuousClock.now
        state.withLockedValue { state in
            guard state.fence == route.fence else { return }
            state.sequence &+= 1
            for key in Self.aliases(of: route, partitionID: partitionID, in: state) {
                guard let known = state.routes[key], (known.floor.configurationEpoch, known.floor.view) == route.version,
                    known.floor.primaryReplica == route.primaryReplica
                else { continue }
                state.routes[key]?.refusedAt = state.sequence
                state.routes[key]?.askFirst = route.primaryReplica
                state.routes[key]?.invalidatedAt = now
            }
        }
    }

    /// Drops the routes of `keys`, whose contexts a fetch found out of date,
    /// so the next request looks each of them up again.
    func dropRoutes(_ keys: [RouteKey]) {
        updateAliases(keys) { route, _ in
            route.stale = true
            if route.refusedAt == 0 { route.askFirst = nil }
        }
    }

    /// Marks the routes of `keys` stale after a primary answered a wait or a
    /// fetch that it is not the primary of one of them, as `may_have_moved`
    /// in the Rust SDK. A refusal of a whole request does not name that
    /// partition, so every view floor stays, and each next lookup asks the
    /// primary of its route first.
    func mayHaveMoved(_ keys: [RouteKey]) {
        updateAliases(keys) { route, replica in
            if route.refusedAt == 0 { route.askFirst = replica }
        }
    }

    /// Runs `update`, which leaves a route unusable, on every alias of the
    /// histories of `keys`, with the primary of the route of the key.
    private func updateAliases(_ keys: [RouteKey], update: (inout Route, UInt8) -> Void) {
        guard !keys.isEmpty else { return }
        let now = ContinuousClock.now
        state.withLockedValue { state in
            var primaries: [ProgressKey: UInt8] = [:]
            primaries.reserveCapacity(keys.count)
            for key in keys {
                guard let route = state.routes[key] else { continue }
                primaries[ProgressKey(partitionID: key.partitionID, incarnation: route.context.incarnation)] = route.primaryReplica
            }
            for (history, primary) in primaries {
                for key in state.aliases[history] ?? [] {
                    guard var route = state.routes[key] else { continue }
                    update(&route, primary)
                    route.invalidatedAt = now
                    state.routes[key] = route
                }
            }
        }
    }

    /// Every spelling of the partition history that `route` belongs to.
    private static func aliases(of route: Route, partitionID: UInt32, in state: State) -> Set<RouteKey> {
        state.aliases[ProgressKey(partitionID: partitionID, incarnation: route.context.incarnation)] ?? []
    }

    /// The primary of the cached route of `key`, also of a stale one, as
    /// `cached_primary` in the Rust SDK. A read in the rack of the client and
    /// a balanced send take it only as a hint: the call routes by its own
    /// lookup.
    func cachedPrimary(_ key: RouteKey) -> UInt8? {
        state.withLockedValue { $0.routes[key]?.primaryReplica }
    }

    /// The fence of the current session, which a primary that a send learns
    /// is kept with.
    var sessionFence: UInt128Value {
        state.withLockedValue { $0.fence }
    }

    /// The cached route of `key` for a balanced send of the session at
    /// metadata `watermark`: its primary while a routed request could go by
    /// it and it was looked up at most `maxAge` before `now`. A balanced send
    /// takes any other primary as unknown, so it learns the primary again
    /// and follows a partition that moved into the rack of the client, also
    /// one whose route a refusal as not primary marked moved. A route that
    /// became unusable without a fetch or a refusal counts as unusable since
    /// its lookup.
    func cachedPrimary(_ key: RouteKey, usableAt watermark: UInt64, lookedUpWithin maxAge: Duration, now: ContinuousClock.Instant) -> CachedPrimary {
        state.withLockedValue { state in
            guard let route = state.routes[key] else {
                return .absent
            }
            guard route.isUsable(fence: state.fence, watermark: watermark) else {
                return .invalidated(since: route.invalidatedAt ?? route.lookedUpAt)
            }
            return now - route.lookedUpAt <= maxAge ? .current(route.primaryReplica) : .absent
        }
    }

    /// The primary of a readiness group and the node that reads it.
    private struct ReadGroup: Hashable, Comparable {
        let primary: UInt8
        let reader: UInt8

        static func < (lhs: ReadGroup, rhs: ReadGroup) -> Bool {
            (lhs.primary, lhs.reader) < (rhs.primary, rhs.reader)
        }
    }

    /// `partitions` grouped by the replica that is their primary and by the
    /// node `readNode` picks to read each one from its primary, in replica
    /// order, as `readiness_groups` in the Rust SDK: each group keeps the
    /// order of `partitions` and is split into groups of at most the
    /// partitions one request names. Without `readNode` that node is the
    /// primary. On a single node they form one group.
    func primaryGroups(
        stream: Identifier, topic: Identifier, partitions: [UInt32], lineage: UInt64, coordinator: ClientCore, deadline: ContinuousClock.Instant,
        readNode: (@Sendable (_ partitionID: UInt32, _ primary: UInt8) -> UInt8)? = nil
    ) async throws -> [[UInt32]] {
        let primaries = try await retryingLookups(lineage: lineage, coordinator: coordinator, deadline: deadline) { clustered in
            var primaries: [UInt8] = []
            primaries.reserveCapacity(partitions.count)
            for partition in partitions {
                let key = RouteKey(stream: stream, topic: topic, partitionID: partition)
                let route = try await route(key, clustered: clustered, lineage: lineage, coordinator: coordinator, deadline: deadline)
                primaries.append(route.primaryReplica)
            }
            return primaries
        }
        var groups: [ReadGroup: [UInt32]] = [:]
        for (partition, primary) in zip(partitions, primaries) {
            groups[ReadGroup(primary: primary, reader: readNode?(partition, primary) ?? primary), default: []].append(partition)
        }
        return groups.sorted { $0.key < $1.key }.flatMap { group in
            stride(from: 0, to: group.value.count, by: Requests.maxPartitionsPerRequest).map {
                Array(group.value[$0..<min($0 + Requests.maxPartitionsPerRequest, group.value.count)])
            }
        }
    }

    /// The fence of each fetch target: the context it carries, where one
    /// without an incarnation takes the incarnation of its route, as
    /// `fence_targets` in the Rust SDK fills it.
    func fences(
        _ targets: [(key: RouteKey, context: PartitionContext?)], lineage: UInt64, coordinator: ClientCore, deadline: ContinuousClock.Instant
    ) async throws -> [PartitionContext] {
        try await retryingLookups(lineage: lineage, coordinator: coordinator, deadline: deadline) { clustered in
            var fences: [PartitionContext] = []
            fences.reserveCapacity(targets.count)
            for target in targets {
                let fence = target.context ?? .empty
                guard fence.incarnation == 0 else {
                    fences.append(fence)
                    continue
                }
                let route = try await route(target.key, clustered: clustered, lineage: lineage, coordinator: coordinator, deadline: deadline)
                guard route.context.incarnation != 0 else {
                    throw IggyError(.transientNotAccepted, context: "the route has no partition incarnation")
                }
                fences.append(PartitionContext(incarnation: route.context.incarnation, ownerGeneration: fence.ownerGeneration, metadataOp: fence.metadataOp))
            }
            return fences
        }
    }

    /// Runs route lookups, one by one. A lookup refused, answered "not
    /// primary" or lost with its connection runs them again until `deadline`,
    /// as `retries_lookup` in the Rust SDK allows.
    private func retryingLookups<Value>(
        lineage: UInt64, coordinator: ClientCore, deadline: ContinuousClock.Instant, _ lookUps: (_ clustered: Bool) async throws -> Value
    ) async throws -> Value {
        let clustered = try await isClustered(coordinator, lineage: lineage, deadline: deadline)
        var backoff = Backoff()
        while true {
            do {
                return try await lookUps(clustered)
            } catch let error as IggyError
                where [.transientNotAccepted, .notPrimary, .disconnected, .emptyResponse, .notConnected].contains(error.code)
            {
                try await backoff.pause(after: IggyError(.transientNotAccepted, context: "\(error)"), before: deadline)
            }
        }
    }
}
