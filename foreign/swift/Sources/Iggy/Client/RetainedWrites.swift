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

/// The lanes of the replicated writes, as the operation lanes of the Rust
/// SDK. A lane admits one write at a time, in arrival order. A write whose
/// outcome stays unknown is kept with its frame, and its lane admits nothing
/// else until the caller resolves or abandons it. So a kept write is always
/// the newest of its lane: a resolution replays it under its own request id,
/// and the server answers it from its reply cache if it committed. A write is
/// named by the request number of its frame, which the session counter never
/// gives out twice in the life of a client.
///
/// A write that the client can keep reserves its place among the pending
/// writes before it takes a request id, as `PendingOperations` in the Rust
/// SDK: one of ``PendingOperationsOptions/maxOperations`` and the bytes of its
/// frame out of ``PendingOperationsOptions/maxBytes``. It gives them back when
/// it ends with a known outcome, or once it leaves the client after its
/// outcome stayed unknown. An offset write shares the lane of the sends of its
/// partition, but the client does not keep one, so it takes no place.
final class RetainedWrites: Sendable {
    /// How many outcomes of resolved writes stay known.
    private static let maxProvedOutcomes = 256

    /// A lane of replicated writes, as `LaneKey` in the Rust SDK. The
    /// metadata writes share one, and the sends and offset writes of one
    /// history of a partition share another.
    enum Lane: Hashable, Sendable {
        case metadata
        case partition(incarnation: UInt64, partitionID: UInt32)
    }

    struct Write: Sendable {
        let request: VSRFrame.EncodedRequest
        let code: UInt32
        let context: PartitionContext
        let lane: Lane
        /// What the write holds of the capacity until it leaves the client.
        let reservation: Reservation
        /// Partition route for a cluster send, so resolution replays it to the
        /// current partition primary instead of the coordinator.
        var route: PollRouter.RouteKey? = nil

        /// Extracts the request payload from the retained frame without holding
        /// a second copy of the batch bytes in memory.
        var payload: [UInt8] {
            let length = request.buffer.readableBytes - VSRFrame.headerSize
            guard length > 0 else { return [] }
            return request.buffer.getBytes(at: request.buffer.readerIndex + VSRFrame.headerSize, length: length) ?? []
        }
    }

    /// The place of one write among the pending writes: one operation and
    /// the bytes of its frame.
    struct Reservation: Sendable {
        let bytes: Int
    }

    private struct Gate {
        /// The writes that hold the turn or wait for it.
        var users = 1
        /// The waiting writes, in arrival order. The first write that has to
        /// wait makes it, and the turn passes through it from then on.
        var queue: AsyncSemaphore?
    }

    private struct State {
        var writes: [UInt64: Write] = [:]
        var blocked: [Lane: UInt64] = [:]
        /// Entries exist only while a write holds the lane or waits for it.
        var gates: [Lane: Gate] = [:]
        /// What resolutions proved, oldest first.
        var proved: [(id: UInt64, refusal: IggyError?)] = []
    }

    private let state = NIOLockedValueBox(State())
    private let maxBytes: Int
    private let operations: AsyncSemaphore
    var hasWaitingOperations: Bool { operations.hasWaiters }
    private let bytes: AsyncSemaphore

    init(limits: PendingOperationsOptions = PendingOperationsOptions()) {
        maxBytes = max(1, limits.maxBytes)
        operations = AsyncSemaphore(permits: max(1, limits.maxOperations))
        bytes = AsyncSemaphore(permits: maxBytes)
    }

    /// The lane of `code`, as `LaneKey::of` in the Rust SDK. A partition write
    /// takes the lane that its caller names, so a partition write without one
    /// is not retained. Reads, Register and Logout take no lane.
    static func lane(of code: UInt32, partition: Lane?) -> Lane? {
        let operation = ConsensusOperation.forCode(code)
        switch operation {
        case .nonReplicated, .register, .logout:
            return nil
        default:
            return operation.isPartition ? partition : .metadata
        }
    }

    /// Waits for the turn of a new write in `lane`, which ends with
    /// ``leave(_:)``. A lane that keeps a write fails at once with
    /// ``IggyErrorCode/laneBlocked``, and one that is still busy at `deadline`
    /// with ``IggyErrorCode/transientNotAccepted``. Neither takes a request id.
    func enter(_ lane: Lane, deadline: ContinuousClock.Instant) async throws {
        switch try takeTurn(in: lane, unlessBlocked: true) {
        case .taken:
            return
        case .queued(let queue):
            guard try await wait(in: queue, of: lane, deadline: deadline) else {
                throw IggyError(.transientNotAccepted, context: "the request deadline passed waiting for the write before it in its lane")
            }
            // The write that held the lane can have left its outcome unknown.
            if let refusal = state.withLockedValue({ Self.refusal(lane, in: $0) }) {
                leave(lane)
                throw refusal
            }
        }
    }

    /// Waits for the turn to replay the write named `id` and returns it. The
    /// caller ends the turn with ``leave(_:)``. When an earlier resolution
    /// proved the outcome, there is no turn: a write that committed returns
    /// nil, and one that the server refused throws its refusal. Any other
    /// write that the client does not keep fails with
    /// ``IggyErrorCode/operationNotRetained``, and one that is still being
    /// resolved at `deadline` with ``IggyErrorCode/operationUncertain``.
    func resume(_ id: UInt128Value, deadline: ContinuousClock.Instant) async throws -> Write? {
        guard let write = try kept(id) else {
            return nil
        }
        if case .queued(let queue) = try takeTurn(in: write.lane, unlessBlocked: false) {
            guard try await wait(in: queue, of: write.lane, deadline: deadline) else {
                throw Self.uncertain(write, cause: "another resolution of it ran until the deadline")
            }
        }
        do {
            guard let current = try kept(id) else {
                leave(write.lane)
                return nil
            }
            return current
        } catch {
            leave(write.lane)
            throw error
        }
    }

    /// Ends a turn that ``enter(_:deadline:)`` or ``resume(_:deadline:)``
    /// gave, and hands it to the write that waits longest.
    func leave(_ lane: Lane) {
        let queue = state.withLockedValue { state -> AsyncSemaphore? in
            guard var gate = state.gates[lane] else {
                return nil
            }
            gate.users -= 1
            guard gate.users > 0 else {
                state.gates.removeValue(forKey: lane)
                return nil
            }
            state.gates[lane] = gate
            return gate.queue
        }
        queue?.release(1)
    }

    /// Reserves the capacity of a write whose frame takes `size` bytes, its
    /// header included, before the write takes a request id, as
    /// `LaneTicket::reserve` in the Rust SDK. A write that cannot fit fails
    /// at once with ``IggyErrorCode/invalidSizeBytes``, and one that finds no
    /// capacity until `deadline` with ``IggyErrorCode/transientNotAccepted``.
    func reserve(bytes size: Int, deadline: ContinuousClock.Instant) async throws -> Reservation {
        guard size <= maxBytes else {
            throw IggyError(.invalidSizeBytes, context: "a write of \(size) bytes exceeds the \(maxBytes) bytes of the pending writes")
        }
        try await Self.take(1, from: operations, deadline: deadline)
        do {
            try await Self.take(size, from: bytes, deadline: deadline)
        } catch {
            operations.release(1)
            throw error
        }
        return Reservation(bytes: size)
    }

    /// Gives back the capacity of a write that ends without being kept.
    func free(_ reservation: Reservation) {
        bytes.release(reservation.bytes)
        operations.release(1)
    }

    /// Keeps `write`, blocks its lane under its request number and returns
    /// ``IggyErrorCode/operationUncertain`` naming it. The write keeps its
    /// capacity until it leaves the client.
    func retain(_ write: Write, cause: any Error) -> IggyError {
        let id = write.request.requestID
        state.withLockedValue { state in
            state.writes[id] = write
            state.blocked[write.lane] = id
        }
        return Self.uncertain(write, cause: "\(cause)")
    }

    static func uncertain(_ write: Write, cause: String) -> IggyError {
        IggyError(
            .operationUncertain, context: "command \(write.code) may have committed: \(cause)", operationID: UInt128Value(write.request.requestID))
    }

    /// Records what a replay proved about `write`, nil when it committed and
    /// the refusal otherwise, and lifts the block of its lane. Under one lock,
    /// so a resolution that no longer finds the write finds its outcome. An
    /// abandon during the replay does not discard what the replay proved.
    func prove(_ write: Write, refusal: IggyError?) {
        let id = write.request.requestID
        let left = state.withLockedValue { state -> Write? in
            let left = Self.remove(id, from: &state)
            if state.proved.count == Self.maxProvedOutcomes {
                state.proved.removeFirst()
            }
            state.proved.append((id, refusal))
            return left
        }
        if let left {
            free(left.reservation)
        }
    }

    /// Forgets the write named `id` and lifts the block of its lane. Returns
    /// false for a write the client does not keep.
    @discardableResult
    func release(_ id: UInt128Value) -> Bool {
        guard id.high == 0, let left = state.withLockedValue({ Self.remove(id.low, from: &$0) }) else {
            return false
        }
        free(left.reservation)
        return true
    }

    /// Forgets every kept write. A new session can replay none of them, as the
    /// server deduplicates by session and request id. The writes in flight
    /// keep their turns.
    func releaseAll() {
        let left = state.withLockedValue { state -> [Write] in
            let left = Array(state.writes.values)
            state.writes.removeAll()
            state.blocked.removeAll()
            return left
        }
        for write in left {
            free(write.reservation)
        }
    }

    private static func remove(_ id: UInt64, from state: inout State) -> Write? {
        guard let write = state.writes.removeValue(forKey: id) else {
            return nil
        }
        if state.blocked[write.lane] == id {
            state.blocked.removeValue(forKey: write.lane)
        }
        return write
    }

    /// ``IggyErrorCode/laneBlocked`` naming the write that blocks `lane`, or
    /// nil while nothing blocks it.
    private static func refusal(_ lane: Lane, in state: State) -> IggyError? {
        state.blocked[lane].map { id in
            IggyError(.laneBlocked, context: "write \(id) of the same lane has an unknown outcome", operationID: UInt128Value(id))
        }
    }

    /// The write named `id` while the client keeps it, else nil once a
    /// resolution proved that it committed. Throws the refusal that a
    /// resolution proved, and ``IggyErrorCode/operationNotRetained`` for a
    /// write that the client neither keeps nor resolved.
    private func kept(_ id: UInt128Value) throws -> Write? {
        let found = state.withLockedValue { state -> (write: Write?, proved: (id: UInt64, refusal: IggyError?)?) in
            guard id.high == 0 else {
                return (nil, nil)
            }
            if let write = state.writes[id.low] {
                return (write, nil)
            }
            return (nil, state.proved.first { $0.id == id.low })
        }
        if let write = found.write {
            return write
        }
        guard let proved = found.proved else {
            throw IggyError(.operationNotRetained, context: "the client keeps no write with an unknown outcome as operation \(id)", operationID: id)
        }
        if let refusal = proved.refusal {
            throw refusal
        }
        return nil
    }

    private enum Turn {
        case taken
        case queued(AsyncSemaphore)
    }

    /// Takes the turn of `lane` if it is free, or joins its queue. Only a
    /// lane that already has a waiting write allocates its queue, so a write
    /// that finds its lane free costs no allocation. With `unlessBlocked` a
    /// lane that keeps a write refuses.
    private func takeTurn(in lane: Lane, unlessBlocked: Bool) throws -> Turn {
        try state.withLockedValue { state in
            if unlessBlocked, let refusal = Self.refusal(lane, in: state) {
                throw refusal
            }
            guard var gate = state.gates[lane] else {
                state.gates[lane] = Gate()
                return .taken
            }
            gate.users += 1
            let queue = gate.queue ?? AsyncSemaphore(permits: 0)
            gate.queue = queue
            state.gates[lane] = gate
            return .queued(queue)
        }
    }

    /// False at `deadline`, or when the caller is cancelled, without the turn.
    private func wait(in queue: AsyncSemaphore, of lane: Lane, deadline: ContinuousClock.Instant) async throws -> Bool {
        var taken = false
        defer {
            if !taken { forget(lane) }
        }
        taken = try await queue.acquire(1, deadline: deadline)
        return taken
    }

    /// Takes a waiting write that gave up out of the count of its lane.
    private func forget(_ lane: Lane) {
        state.withLockedValue { state in
            guard var gate = state.gates[lane] else {
                return
            }
            gate.users -= 1
            if gate.users == 0 {
                state.gates.removeValue(forKey: lane)
            } else {
                state.gates[lane] = gate
            }
        }
    }

    private static func take(_ count: Int, from semaphore: AsyncSemaphore, deadline: ContinuousClock.Instant) async throws {
        if semaphore.tryAcquire(count) {
            return
        }
        guard try await semaphore.acquire(count, deadline: deadline) else {
            throw IggyError(.transientNotAccepted, context: "the request deadline passed waiting for room among the pending writes")
        }
    }
}

/// Transfers ownership of a pre-framed `ByteBuffer` (with a leading 256-byte
/// VSR header slot) so `VSRFrame.stampFrame` sees a uniquely referenced buffer
/// and stamps the header in place without copy-on-write payload duplication.
final class PreframedBuffer: @unchecked Sendable {
    private let box: NIOLockedValueBox<ByteBuffer?>
    private let encode: @Sendable () throws -> ByteBuffer

    init(buffer: ByteBuffer? = nil, encode: @escaping @Sendable () throws -> ByteBuffer) {
        self.box = NIOLockedValueBox(buffer)
        self.encode = encode
    }

    func take() throws -> ByteBuffer {
        let existing = box.withLockedValue { slot -> ByteBuffer? in
            let value = slot
            slot = nil
            return value
        }
        if let existing {
            return existing
        }
        return try encode()
    }

    func put(_ buffer: ByteBuffer) {
        box.withLockedValue { slot in
            slot = buffer
        }
    }
}

/// Request payload ready for VSR framing: either raw payload bytes or a
/// pre-framed `ByteBuffer` whose leading 256 bytes will be stamped in place.
enum EncodedPayload: Sendable {
    case bytes([UInt8])
    case preframed(PreframedBuffer)

    func recycle(_ buffer: ByteBuffer) {
        if case .preframed(let slot) = self {
            slot.put(buffer)
        }
    }
}

/// The body of a replicated write and its size. Encoding a batch copies and
/// hashes every message, so a send encodes it only once its lane admits it.
enum WriteBody: Sendable {
    case encoded([UInt8], beforeWrite: PreWriteFence? = nil)
    case deferred(size: Int, beforeWrite: PreWriteFence? = nil, encode: @Sendable () throws -> [UInt8])
    case preframed(size: Int, beforeWrite: PreWriteFence? = nil, encode: @Sendable () throws -> ByteBuffer)

    /// A body that `encode` makes when a lane first admits it. A send that
    /// starts over in another lane sends the same bytes.
    static func encodedOnce(size: Int, beforeWrite: PreWriteFence? = nil, _ encode: @escaping @Sendable () throws -> [UInt8]) -> WriteBody {
        let encoded = NIOLockedValueBox<[UInt8]?>(nil)
        return .deferred(size: size, beforeWrite: beforeWrite) {
            if let bytes = encoded.withLockedValue({ $0 }) {
                return bytes
            }
            let bytes = try encode()
            encoded.withLockedValue { $0 = bytes }
            return bytes
        }
    }

    var size: Int {
        switch self {
        case .encoded(let bytes, _): bytes.count
        case .deferred(let size, _, _), .preframed(let size, _, _): size
        }
    }

    var beforeWrite: PreWriteFence? {
        switch self {
        case .encoded(_, let fence), .deferred(_, let fence, _), .preframed(_, let fence, _): fence
        }
    }

    func bytes() throws -> [UInt8] {
        switch self {
        case .encoded(let bytes, _):
            return bytes
        case .deferred(_, _, let encode):
            return try encode()
        case .preframed(_, _, let encode):
            let frame = try encode()
            let length = frame.readableBytes - VSRFrame.headerSize
            guard length > 0 else { return [] }
            return frame.getBytes(at: frame.readerIndex + VSRFrame.headerSize, length: length) ?? []
        }
    }

    func preparePayload() throws -> EncodedPayload {
        switch self {
        case .encoded(let bytes, _):
            return .bytes(bytes)
        case .deferred(_, _, let encode):
            return .bytes(try encode())
        case .preframed(_, _, let encode):
            let frame = try encode()
            return .preframed(PreframedBuffer(buffer: frame, encode: encode))
        }
    }
}
