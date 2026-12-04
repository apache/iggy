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

/// The lanes of the replicated writes, as the operation lanes of the Rust
/// SDK. A lane admits one write at a time, in arrival order. A write whose
/// outcome stays unknown is kept with its frame, and its lane admits nothing
/// else until the caller resolves or abandons it. So a kept write is always
/// the newest of its lane: a resolution replays it under its own request id,
/// and the server answers it from its reply cache if it committed. A write is
/// named by the request number of its frame, which the session counter never
/// gives out twice in the life of a client.
final class RetainedWrites: Sendable {
    /// How many outcomes of resolved writes stay known.
    private static let maxProvedOutcomes = 256

    /// A lane of replicated writes, as `LaneKey` in the Rust SDK. The
    /// metadata writes share one, and the writes of one history of a
    /// partition share another.
    enum Lane: Hashable, Sendable {
        case metadata
        case partition(incarnation: UInt64, partitionID: UInt32)
    }

    struct Write: Sendable {
        let request: VSRFrame.EncodedRequest
        let code: UInt32
        let payload: [UInt8]
        let context: PartitionContext
        let lane: Lane
    }

    private struct Gate {
        let turn = AsyncSemaphore(permits: 1)
        /// The writes that hold the turn or wait for it.
        var users = 0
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
        if let refusal = refusal(lane) {
            throw refusal
        }
        guard try await takeTurn(in: lane, deadline: deadline) else {
            throw IggyError(.transientNotAccepted, context: "the request deadline passed waiting for the write before it in its lane")
        }
        // The write that held the lane can have left its outcome unknown.
        if let refusal = refusal(lane) {
            leave(lane)
            throw refusal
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
        guard let write = write(id) else {
            try checkProved(id)
            return nil
        }
        guard try await takeTurn(in: write.lane, deadline: deadline) else {
            throw Self.uncertain(write, cause: "another resolution of it ran until the deadline")
        }
        guard self.write(id) != nil else {
            leave(write.lane)
            try checkProved(id)
            return nil
        }
        return write
    }

    /// Ends a turn that ``enter(_:deadline:)`` or ``resume(_:deadline:)``
    /// gave, and hands it to the write that waits longest.
    func leave(_ lane: Lane) {
        let turn = state.withLockedValue { $0.gates[lane]?.turn }
        turn?.release(1)
        forget(lane)
    }

    /// Keeps `write`, blocks its lane under its request number and returns
    /// ``IggyErrorCode/operationUncertain`` naming it.
    func retain(_ write: Write, cause: IggyError) -> IggyError {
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
    /// the refusal otherwise, and lifts the block of its lane.
    func prove(_ write: Write, refusal: IggyError?) {
        let id = write.request.requestID
        release(UInt128Value(id))
        state.withLockedValue { state in
            if state.proved.count == Self.maxProvedOutcomes {
                state.proved.removeFirst()
            }
            state.proved.append((id, refusal))
        }
    }

    /// Forgets the write named `id` and lifts the block of its lane. Returns
    /// false for a write the client does not keep.
    @discardableResult
    func release(_ id: UInt128Value) -> Bool {
        guard id.high == 0 else {
            return false
        }
        return state.withLockedValue { state in
            guard let write = state.writes.removeValue(forKey: id.low) else {
                return false
            }
            if state.blocked[write.lane] == id.low {
                state.blocked.removeValue(forKey: write.lane)
            }
            return true
        }
    }

    /// Forgets every kept write. A new session can replay none of them, as the
    /// server deduplicates by session and request id. The writes in flight
    /// keep their turns.
    func releaseAll() {
        state.withLockedValue { state in
            state.writes.removeAll()
            state.blocked.removeAll()
        }
    }

    /// ``IggyErrorCode/laneBlocked`` naming the write that blocks `lane`, or
    /// nil while nothing blocks it.
    private func refusal(_ lane: Lane) -> IggyError? {
        state.withLockedValue { state in
            state.blocked[lane].map { id in
                IggyError(.laneBlocked, context: "write \(id) of the same lane has an unknown outcome", operationID: UInt128Value(id))
            }
        }
    }

    /// The write named `id`, while the client keeps it.
    private func write(_ id: UInt128Value) -> Write? {
        guard id.high == 0 else {
            return nil
        }
        return state.withLockedValue { $0.writes[id.low] }
    }

    /// Returns when a resolution proved that the write named `id` committed.
    private func checkProved(_ id: UInt128Value) throws {
        let proved = state.withLockedValue { state in
            state.proved.first { UInt128Value($0.id) == id }
        }
        guard let proved else {
            throw IggyError(.operationNotRetained, context: "the client keeps no write with an unknown outcome as operation \(id)", operationID: id)
        }
        if let refusal = proved.refusal {
            throw refusal
        }
    }

    /// False at `deadline`, or when the caller is cancelled, without the turn.
    private func takeTurn(in lane: Lane, deadline: ContinuousClock.Instant) async throws -> Bool {
        let turn = state.withLockedValue { state in
            var gate = state.gates[lane] ?? Gate()
            gate.users += 1
            state.gates[lane] = gate
            return gate.turn
        }
        // Most writes find their lane free, so they set no timer.
        if turn.tryAcquire(1) {
            return true
        }
        var taken = false
        defer {
            if !taken { forget(lane) }
        }
        taken = try await turn.acquire(1, deadline: deadline)
        return taken
    }

    private func forget(_ lane: Lane) {
        state.withLockedValue { state in
            state.gates[lane]?.users -= 1
            if state.gates[lane]?.users == 0 {
                state.gates.removeValue(forKey: lane)
            }
        }
    }
}
