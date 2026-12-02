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

/// The replicated writes whose outcome is unknown, as the retained operations
/// of the Rust SDK. Each one keeps its frame, so a resolution replays it under
/// its own request id and the server answers it from its reply cache if it
/// committed. Until the caller resolves or abandons it, it blocks its lane. A
/// write is named by the request number of its frame, which the session
/// counter never gives out twice in the life of a client.
final class RetainedWrites: Sendable {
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

    private struct State {
        var writes: [UInt64: Write] = [:]
        var blocked: [Lane: UInt64] = [:]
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

    /// Keeps `write`, blocks its lane under its request number and returns
    /// ``IggyErrorCode/operationUncertain`` naming it.
    func retain(_ write: Write, cause: IggyError) -> IggyError {
        let id = write.request.requestID
        state.withLockedValue { state in
            state.writes[id] = write
            state.blocked[write.lane] = id
        }
        return IggyError(.operationUncertain, context: "command \(write.code) may have committed: \(cause)", operationID: UInt128Value(id))
    }

    /// ``IggyErrorCode/laneBlocked`` naming the write that blocks `lane`, or
    /// nil while nothing blocks it.
    func refusal(_ lane: Lane) -> IggyError? {
        state.withLockedValue { state in
            state.blocked[lane].map { id in
                IggyError(.laneBlocked, context: "write \(id) of the same lane has an unknown outcome", operationID: UInt128Value(id))
            }
        }
    }

    /// The write named `id`, while the client keeps it.
    func write(_ id: UInt128Value) -> Write? {
        guard id.high == 0 else {
            return nil
        }
        return state.withLockedValue { $0.writes[id.low] }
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

    /// Forgets every write. A new session can replay none of them, as the
    /// server deduplicates by session and request id.
    func releaseAll() {
        state.withLockedValue { $0 = State() }
    }
}
