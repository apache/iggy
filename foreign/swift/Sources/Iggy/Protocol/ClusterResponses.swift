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

extension Responses {
    static func clusterMutation(_ body: ArraySlice<UInt8>) throws -> ClusterMutation {
        guard body.count == 18 else { throw IggyError(.invalidFormat) }
        return try decode(body) { reader in
            try ClusterMutation(
                operationID: reader.readUInt64(), revision: reader.readUInt64(), nodeID: reader.node(), existing: reader.flag())
        }
    }

    static func clusterMembers(_ body: ArraySlice<UInt8>) throws -> ClusterMembers {
        try decode(body) { reader in
            let id = try reader.readUInt128()
            let revision = try reader.readUInt64()
            let observation = try reader.clusterObservation()
            let active = try reader.readUInt64()
            let members = try page(body[reader.offset...]) { try $0.clusterMember() }
            return ClusterMembers(
                clusterID: id, revision: revision, observation: observation, activeOperation: active == 0 ? nil : active, members: members)
        }
    }

    static func clusterOperation(_ body: ArraySlice<UInt8>, version: ProtocolVersion) throws -> ClusterOperation {
        try decode(body) { reader in
            let operationID = try reader.readUInt64()
            let requestID = try reader.readUInt128()
            let kind = try reader.operationKind(version: version)
            let state: ClusterOperationState = try reader.code()
            let revision = try reader.readUInt64()
            let node = try reader.node()
            let created = try reader.readUInt64()
            let expires = try reader.readUInt64()
            let updated = try reader.readUInt64()
            let bound = try reader.readUInt128()
            let blocker: ClusterOperationBlocker = try reader.code()
            let observation = try reader.clusterObservation()
            let extended = version >= .placement
            let activating = kind == .releaseActivation
            guard !requestID.isZero, !activating || version >= .releaseActivation,
                extended || (kind == .admission && state.rawValue <= ClusterOperationState.expired.rawValue && blocker.rawValue <= 2)
            else {
                throw IggyError(.invalidFormat)
            }
            let placement = try extended && reader.flag() ? reader.placementStatus() : nil
            let metadata = try extended && reader.flag() ? reader.metadataTransition(version: version) : nil
            let activation = activating ? try reader.activationStatus() : nil
            if kind == .unknown { try reader.skipMigrationStatus() }
            let groups = try page(body[reader.offset...]) { try $0.groupProgress(extended: extended, activating: activating) }
            return ClusterOperation(
                operationID: operationID, requestID: requestID, kind: kind, state: state, revision: revision, nodeID: node, createdAt: created,
                expiresAt: expires, updatedOp: updated, boundIncarnation: bound, blocker: blocker, observation: observation, placement: placement,
                metadata: metadata, activation: activation, groups: groups)
        }
    }

    /// The reply to `GetNodeRacks`, `[count:u8]` then
    /// `[node_id:u8][rack_len:u8][rack]` per node with a rack, in strictly
    /// ascending node id order.
    static func nodeRacks(_ body: ArraySlice<UInt8>) throws -> [UInt8: String] {
        try decode(body) { reader in
            let count = try reader.readUInt8()
            var racks: [UInt8: String] = [:]
            var previous: UInt8?
            for _ in 0..<count {
                let node = try reader.readUInt8()
                guard previous.map({ node > $0 }) ?? true else {
                    throw WireError.validation("node \(node) of the racks does not follow node \(previous ?? 0)")
                }
                previous = node
                racks[node] = try reader.readName()
            }
            guard reader.isAtEnd else {
                throw WireError.validation("\(reader.remaining) trailing bytes after the racks")
            }
            return racks
        }
    }
}

private extension ByteReader {
    mutating func flag() throws -> Bool {
        let value = try readUInt8()
        guard value <= 1 else { throw IggyError(.invalidFormat) }
        return value != 0
    }

    mutating func code<Value: RawRepresentable>() throws -> Value where Value.RawValue == UInt8 {
        guard let value = Value(rawValue: try readUInt8()) else { throw IggyError(.invalidFormat) }
        return value
    }

    mutating func operationKind(version: ProtocolVersion) throws -> ClusterOperationKind {
        let code = try readUInt8()
        if version >= .migration, (19...20).contains(code) { return .unknown }
        guard let kind = ClusterOperationKind(rawValue: code), kind != .unknown else { throw IggyError(.invalidFormat) }
        return kind
    }

    // Skipped by its layout, so a phase, decision or blocker code this SDK does not know never fails the read.
    mutating func skipMigrationStatus() throws {
        try skip(185)
        if try flag() { try skip(57) }
        if try flag() { try skip(42) }
    }

    mutating func optionalNode() throws -> UInt8? {
        let slot = try readUInt8()
        guard slot < 32 || slot == .max else { throw IggyError(.invalidFormat) }
        return slot == .max ? nil : slot
    }

    mutating func node() throws -> UInt8 {
        guard let slot = try optionalNode() else { throw IggyError(.invalidFormat) }
        return slot
    }

    mutating func nodes() throws -> [UInt8] {
        var mask = try readUInt32()
        var slots: [UInt8] = []
        slots.reserveCapacity(mask.nonzeroBitCount)
        while mask != 0 {
            slots.append(UInt8(mask.trailingZeroBitCount))
            mask &= mask - 1
        }
        return slots
    }

    mutating func clusterObservation() throws -> ClusterObservation {
        let view = try readUInt32()
        let epoch = try readUInt64()
        return try ClusterObservation(observer: node(), observerRole: code(), metadataView: view, configurationEpoch: epoch, servedAt: readUInt64())
    }

    mutating func clusterMember() throws -> ClusterMember {
        let slot = try node()
        let endpoint = try ClusterNodeEndpoint(
            name: readName(), ip: readName(), tcp: readUInt16(), quic: readUInt16(), http: readUInt16(), websocket: readUInt16(), replica: readUInt16())
        let length = Int(try readUInt8())
        let rack = length == 0 ? nil : try readString(length)
        let intent: ClusterMemberIntent = try code()
        let role: ClusterCommittedRole = try code()
        let storage = try readUInt128()
        let reachability: ClusterReachability = try code()
        let ready = try flag()
        let age = try readUInt64()
        return ClusterMember(
            nodeID: slot, endpoint: endpoint, rack: rack, intent: intent, committedRole: role, storageIncarnation: storage,
            observation: MemberObservation(reachability: reachability, ready: ready, answerAge: age == .max ? nil : age))
    }

    mutating func placementStatus() throws -> ClusterPlacementStatus {
        let phase: ClusterPlacementPhase = try code()
        let revision = try readUInt64()
        let subjects = try nodes()
        let awaiting = try nodes()
        let remaining = try readUInt64()
        let inFlight = try readUInt32()
        let started = try readUInt64()
        let completed = try readUInt64()
        let abandoned = try readUInt64()
        let progress = try readUInt64()
        let blocked = try flag()
        let group = try readUInt64()
        let blockedNode = try optionalNode()
        let choices = try readUInt8()
        guard choices <= 15 else { throw IggyError(.invalidFormat) }
        return try ClusterPlacementStatus(
            phase: phase, operationRevision: revision, subjectNodes: subjects, awaitingVoters: awaiting, groupsRemaining: remaining,
            movesInFlight: inFlight, movesStarted: started, movesCompleted: completed, movesAbandoned: abandoned, lastProgressOp: progress,
            blockedGroup: blocked ? group : nil, blockedNode: blockedNode, choices: ClusterOperationChoice.allCases.filter { choices & $0.rawValue != 0 },
            cancellable: flag(), stop: stopVerdict())
    }

    mutating func stopVerdict() throws -> ClusterNodeStop? {
        let kind = try readUInt8()
        let slot = try optionalNode()
        let safe = try flag()
        let disk = try readUInt128()
        let primaries = try readUInt32()
        let revision = try readUInt64()
        switch (kind, slot) {
        case (0, _): return nil
        case (1, let node?): return .removed(nodeID: node, incarnation: disk, decidedOp: revision)
        case (2, let node?): return .assessed(nodeID: node, safe: safe, primaries: primaries, revision: revision)
        default: throw IggyError(.invalidFormat)
        }
    }

    mutating func metadataTransition(version: ProtocolVersion) throws -> ClusterMetadataTransition {
        let phase: ClusterGroupMovePhase = try code()
        let targetEpoch = try readUInt64()
        let sourceVoters = try nodes()
        let targetVoters = try nodes()
        let primaryNode = try node()
        let stagedNodes = try nodes()
        let cutOp = try readUInt64()
        let confirmOp = try readUInt64()
        let requiredVoters: UInt8
        let missingVoters: [UInt8]
        if version >= .supervisedMigration {
            requiredVoters = try readUInt8()
            missingVoters = try nodes()
        } else {
            requiredVoters = 0
            missingVoters = []
        }
        return ClusterMetadataTransition(
            phase: phase, targetEpoch: targetEpoch, sourceVoters: sourceVoters, targetVoters: targetVoters, primaryNode: primaryNode,
            stagedNodes: stagedNodes, cutOp: cutOp, confirmOp: confirmOp, requiredVoters: requiredVoters, missingVoters: missingVoters)
    }

    mutating func activationStatus() throws -> ClusterActivationStatus {
        let source = try readUInt32()
        let target = try readUInt32()
        let total = try readUInt64()
        let crossed = try readUInt64()
        let usedEntries = try readUInt64()
        let reservedEntries = try readUInt64()
        let remainingEntries = try readUInt64()
        let usedBytes = try readUInt64()
        let reservedBytes = try readUInt64()
        let remainingBytes = try readUInt64()
        var blocker: ClusterActivationBlocker?
        if try flag() {
            let value = try ClusterActivationBlocker(
                reason: code(), namespace: readUInt64(), incarnation: readUInt64(), configurationEpoch: readUInt64(),
                nodeID: node(), storageIncarnation: readUInt128())
            guard !value.storageIncarnation.isZero, crossed < total else { throw IggyError(.invalidFormat) }
            blocker = value
        }
        guard source > 0, target > source, total > 0, crossed <= total else { throw IggyError(.invalidFormat) }
        return ClusterActivationStatus(
            sourceLevel: source, targetLevel: target, groupsTotal: total, groupsCrossed: crossed, usedEntries: usedEntries, reservedEntries: reservedEntries,
            remainingEntries: remainingEntries, usedBytes: usedBytes, reservedBytes: reservedBytes, remainingBytes: remainingBytes, blocker: blocker)
    }

    mutating func groupProgress(extended: Bool, activating: Bool) throws -> ClusterGroupProgress {
        let namespace = try readUInt64()
        let revision = try readUInt64()
        let view = try readUInt32()
        let commit = try readUInt64()
        let age = try readUInt64()
        let stale = try flag()
        let movement = extended ? try groupMovement() : nil
        var activation: ClusterGroupActivation?
        if activating {
            let barrier = try readUInt64()
            let crossed = try flag()
            guard !crossed || barrier != 0 else { throw IggyError(.invalidFormat) }
            activation = ClusterGroupActivation(barrierOp: barrier, crossed: crossed)
        }
        return ClusterGroupProgress(
            namespace: namespace, createdRevision: revision, view: view, commit: commit, age: age, stale: stale, movement: movement, activation: activation)
    }

    mutating func groupMovement() throws -> ClusterGroupMovement? {
        let phase = try readUInt8()
        let operation = try readUInt64()
        let epoch = try readUInt64()
        let targets = try nodes()
        let primary = try optionalNode()
        let cut = try readUInt64()
        let confirm = try readUInt64()
        let needed = try readUInt8()
        let present = try nodes()
        let missing = try nodes()
        let released = try nodes()
        let reporter = try optionalNode()
        let kind = try readUInt8()
        let offset = try readUInt64()
        let blocker: ClusterStoreBlocker?
        switch (reporter, kind, offset) {
        case (nil, 0, 0): blocker = nil
        case (let slot?, 1, 0): blocker = ClusterStoreBlocker(node: slot, reason: .unverifiedRoot)
        case (let slot?, 2, _): blocker = ClusterStoreBlocker(node: slot, reason: .unreadableSegment(startOffset: offset))
        default: throw IggyError(.invalidFormat)
        }
        if phase == 0 { return nil }
        guard let movement = ClusterGroupMovePhase(rawValue: phase) else { throw IggyError(.invalidFormat) }
        return ClusterGroupMovement(
            phase: movement, operationID: operation, targetEpoch: epoch, targetNodes: targets, primaryNode: primary, cutOp: cut, confirmOp: confirm,
            witnessesNeeded: needed, witnessesPresent: present, missingNodes: missing, releasedNodes: released, storeBlocker: blocker)
    }
}
