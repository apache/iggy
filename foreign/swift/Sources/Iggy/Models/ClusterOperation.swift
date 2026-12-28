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

public enum ClusterMemberIntent: UInt8, Sendable, Hashable, CaseIterable {
    case voter = 1
    case learner = 2
}

public enum ClusterCommittedRole: UInt8, Sendable, Hashable, CaseIterable {
    case none = 0
    case voter = 1
    case learner = 2
}

public enum ClusterReachability: UInt8, Sendable, Hashable, CaseIterable {
    case unknown = 0
    case reachable = 1
    case unreachable = 2
}

public enum ClusterObserverRole: UInt8, Sendable, Hashable, CaseIterable {
    case unknown = 0
    case primary = 1
    case backup = 2
    case learner = 3
}

public enum ClusterOperationKind: UInt8, Sendable, Hashable, CaseIterable {
    /// A kind this SDK does not model, such as a migration export or import.
    case unknown = 0
    case admission = 1
    case partitionMove = 8
    case evacuation = 9
    case redistribution = 10
    case replacement = 11
    case maintenance = 12
    case metadataMembership = 16
    case releaseActivation = 18
}

public enum ClusterOperationState: UInt8, Sendable, Hashable, CaseIterable {
    case pending = 1
    case bound = 2
    case cancelled = 3
    case expired = 4
    case inProgress = 8
    case completed = 9
    case abandoned = 10
}

public enum ClusterOperationBlocker: UInt8, Sendable, Hashable, CaseIterable {
    case none = 0
    case awaitingJoiner = 1
    case expired = 2
    case noEligibleDestination = 8
    case failureBudget = 9
    case groupBusy = 10
    case awaitingMetadataMembership = 11
    case awaitingMoves = 12
    case storageUnknown = 13
    case historyFull = 14
    case primaryDuties = 15
    case unavailableVoter = 16
    case rackLoss = 17
    case uniqueRepairSource = 18
    case storeDuty = 19
    case configurationEpochExhausted = 20
}

public enum ClusterPlacementPhase: UInt8, Sendable, Hashable, CaseIterable {
    case awaitingMetadataMembership = 1
    case moving = 2
    case completed = 3
    case cancelled = 4
    case maintaining = 5
}

public enum ClusterGroupMovePhase: UInt8, Sendable, Hashable, CaseIterable {
    case planned = 1
    case staging = 2
    case cutCommitted = 3
    case confirmed = 4
    case completed = 5
    case abandoned = 6
}

public enum ClusterOperationChoice: UInt8, Sendable, Hashable, CaseIterable {
    case cancel = 1
    case wait = 2
    case addNode = 4
    case restoreNode = 8
}

public enum ClusterActivationBlockerReason: UInt8, Sendable, Hashable, CaseIterable {
    case readiness = 1
    case durableCrossing = 2
}

public enum ClusterOperationSelector: Sendable, Hashable {
    case active
    case operation(UInt64)
    case request(UInt128Value)
}

public enum ClusterNodeStop: Sendable, Hashable {
    case removed(nodeID: UInt8, incarnation: UInt128Value, decidedOp: UInt64)
    case assessed(nodeID: UInt8, safe: Bool, primaries: UInt32, revision: UInt64)
}

public enum PartitionStoreBlocker: Sendable, Hashable {
    case unverifiedRoot
    case unreadableSegment(startOffset: UInt64)
}

public struct ClusterMembers: Sendable, Hashable {
    public let clusterID: UInt128Value
    public let revision: UInt64
    public let observation: ClusterObservation
    public let activeOperation: UInt64?
    public let members: Page<ClusterMember>
}

public struct ClusterObservation: Sendable, Hashable {
    public let observer: UInt8
    public let observerRole: ClusterObserverRole
    public let metadataView: UInt32
    public let configurationEpoch: UInt64
    public let servedAt: UInt64
}

public struct ClusterMember: Sendable, Hashable {
    public let nodeID: UInt8
    public let endpoint: ClusterNodeEndpoint
    public let rack: String?
    public let intent: ClusterMemberIntent
    public let committedRole: ClusterCommittedRole
    public let storageIncarnation: UInt128Value
    public let observation: MemberObservation
}

public struct ClusterNodeEndpoint: Sendable, Hashable {
    public let name: String
    public let ip: String
    public let tcp: UInt16
    public let quic: UInt16
    public let http: UInt16
    public let websocket: UInt16
    public let replica: UInt16

    public init(name: String, ip: String, tcp: UInt16 = 0, quic: UInt16 = 0, http: UInt16 = 0, websocket: UInt16 = 0, replica: UInt16) {
        self.name = name
        self.ip = ip
        self.tcp = tcp
        self.quic = quic
        self.http = http
        self.websocket = websocket
        self.replica = replica
    }
}

public struct MemberObservation: Sendable, Hashable {
    public let reachability: ClusterReachability
    public let ready: Bool
    public let answerAge: UInt64?
}

public struct ClusterMutation: Sendable, Hashable {
    public let operationID: UInt64
    public let revision: UInt64
    public let nodeID: UInt8
    public let existing: Bool
}

public struct ClusterOperation: Sendable, Hashable {
    public let operationID: UInt64
    public let requestID: UInt128Value
    public let kind: ClusterOperationKind
    public let state: ClusterOperationState
    public let revision: UInt64
    public let nodeID: UInt8
    public let createdAt: UInt64
    public let expiresAt: UInt64
    public let updatedOp: UInt64
    public let boundIncarnation: UInt128Value
    public let blocker: ClusterOperationBlocker
    public let observation: ClusterObservation
    public let placement: ClusterPlacementStatus?
    public let metadata: ClusterMetadataTransition?
    public let activation: ClusterActivationStatus?
    public let groups: Page<ClusterGroupProgress>
}

public struct ClusterActivationStatus: Sendable, Hashable {
    public let sourceLevel: UInt32
    public let targetLevel: UInt32
    public let groupsTotal: UInt64
    public let groupsCrossed: UInt64
    public let usedEntries: UInt64
    public let reservedEntries: UInt64
    public let remainingEntries: UInt64
    public let usedBytes: UInt64
    public let reservedBytes: UInt64
    public let remainingBytes: UInt64
    public let blocker: ClusterActivationBlocker?
}

public struct ClusterActivationBlocker: Sendable, Hashable {
    public let reason: ClusterActivationBlockerReason
    public let namespace: UInt64
    public let incarnation: UInt64
    public let configurationEpoch: UInt64
    public let nodeID: UInt8
    public let storageIncarnation: UInt128Value
}

public struct ClusterPlacementStatus: Sendable, Hashable {
    public let phase: ClusterPlacementPhase
    public let operationRevision: UInt64
    public let subjectNodes: [UInt8]
    public let awaitingVoters: [UInt8]
    public let groupsRemaining: UInt64
    public let movesInFlight: UInt32
    public let movesStarted: UInt64
    public let movesCompleted: UInt64
    public let movesAbandoned: UInt64
    public let lastProgressOp: UInt64
    public let blockedGroup: UInt64?
    public let blockedNode: UInt8?
    public let choices: [ClusterOperationChoice]
    public let cancellable: Bool
    public let stop: ClusterNodeStop?
}

public struct ClusterMetadataTransition: Sendable, Hashable {
    public let phase: ClusterGroupMovePhase
    public let targetEpoch: UInt64
    public let sourceVoters: [UInt8]
    public let targetVoters: [UInt8]
    public let primaryNode: UInt8
    public let stagedNodes: [UInt8]
    public let cutOp: UInt64
    public let confirmOp: UInt64
    public let requiredVoters: UInt8
    public let missingVoters: [UInt8]
}

public struct ClusterGroupProgress: Sendable, Hashable {
    public let namespace: UInt64
    public let createdRevision: UInt64
    public let view: UInt32
    public let commit: UInt64
    public let age: UInt64
    public let stale: Bool
    public let movement: ClusterGroupMovement?
    public let activation: ClusterGroupActivation?
}

public struct ClusterGroupActivation: Sendable, Hashable {
    public let barrierOp: UInt64
    public let crossed: Bool
}

public struct ClusterGroupMovement: Sendable, Hashable {
    public let phase: ClusterGroupMovePhase
    public let operationID: UInt64
    public let targetEpoch: UInt64
    public let targetNodes: [UInt8]
    public let primaryNode: UInt8?
    public let cutOp: UInt64
    public let confirmOp: UInt64
    public let witnessesNeeded: UInt8
    public let witnessesPresent: [UInt8]
    public let missingNodes: [UInt8]
    public let releasedNodes: [UInt8]
    public let storeBlocker: ClusterStoreBlocker?
}

public struct ClusterStoreBlocker: Sendable, Hashable {
    public let node: UInt8
    public let reason: PartitionStoreBlocker
}
