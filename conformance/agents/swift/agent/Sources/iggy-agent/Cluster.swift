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

import Iggy

extension UInt16: ArgumentForm {}

extension Arguments {
    mutating func clusterRequestID() throws -> UInt128Value {
        let request: String = try required("request_id")
        guard let id = ClusterUID(request) else { throw IggyError(.invalidFormat) }
        return id.value
    }

    mutating func clusterPage() throws -> PageQuery {
        let order: String = try optional("order") ?? "id"
        guard order == "id" || order == "created" else { throw Fault("unknown cluster page order") }
        let cursor: String? = try optional("cursor")
        return try PageQuery(
            order: order == "id" ? .id : .created, descending: optional("descending") ?? false,
            limit: optional("limit") ?? PageQuery.defaultLimit, cursor: cursor.map { try PageCursor(text: $0) })
    }
}

extension ClusterNodeEndpoint: ArgumentForm {
    init(argument: JSON) throws {
        var args = try Arguments(argument)
        try self.init(
            name: args.required("name"), ip: args.required("ip"), tcp: args.optional("tcp") ?? 0, quic: args.optional("quic") ?? 0,
            http: args.optional("http") ?? 0, websocket: args.optional("websocket") ?? 0, replica: args.required("replica"))
        try args.finish()
    }
}

extension ClusterOperationSelector: ArgumentForm {
    init(argument: JSON) throws {
        switch try argument.keyed() {
        case ("active", nil):
            self = .active
        case ("operation", let id?):
            self = .operation(try UInt64(argument: id))
        case ("request", let value?):
            guard let id = ClusterUID(try String(argument: value)) else { throw IggyError(.invalidFormat) }
            self = .request(id.value)
        default:
            throw Fault("unknown cluster operation selector")
        }
    }
}

private func clusterPage<Item: Sendable & Hashable>(_ page: Page<Item>, render: (Item) -> JSON) -> JSON {
    var result: [String: JSON] = ["items": .array(page.items.map(render))]
    if let next = page.next { result["next"] = .string(next.description) }
    return .object(result)
}

private extension ClusterNodeStop {
    func canonical() -> JSON {
        switch self {
        case .removed(let node, let incarnation, let op):
            .object([
                "kind": .string("removed"), "node_id": JSON(node), "incarnation": .string(ClusterUID(incarnation).description),
                "decided_op": .decimal(op),
            ])
        case .assessed(let node, let safe, let primaries, let revision):
            .object([
                "kind": .string("assessed"), "node_id": JSON(node), "safe": .bool(safe), "primaries": JSON(primaries),
                "revision": .decimal(revision),
            ])
        }
    }
}

private extension PartitionStoreBlocker {
    func canonical() -> JSON {
        switch self {
        case .unverifiedRoot: .string("unverified_root")
        case .unreadableSegment(let offset): .object(["unreadable_segment": .object(["start_offset": .decimal(offset)])])
        }
    }
}

private extension ClusterMemberIntent {
    func canonical() -> JSON {
        switch self {
        case .voter: .string("voter")
        case .learner: .string("learner")
        }
    }
}

private extension ClusterCommittedRole {
    func canonical() -> JSON {
        switch self {
        case .none: .string("none")
        case .voter: .string("voter")
        case .learner: .string("learner")
        }
    }
}

private extension ClusterReachability {
    func canonical() -> JSON {
        switch self {
        case .unknown: .string("unknown")
        case .reachable: .string("reachable")
        case .unreachable: .string("unreachable")
        }
    }
}

private extension ClusterObserverRole {
    func canonical() -> JSON {
        switch self {
        case .unknown: .string("unknown")
        case .primary: .string("primary")
        case .backup: .string("backup")
        case .learner: .string("learner")
        }
    }
}

private extension ClusterOperationKind {
    func canonical() -> JSON {
        switch self {
        case .unknown: .string("unknown")
        case .admission: .string("admission")
        case .partitionMove: .string("partition_move")
        case .evacuation: .string("evacuation")
        case .redistribution: .string("redistribution")
        case .replacement: .string("replacement")
        case .maintenance: .string("maintenance")
        case .metadataMembership: .string("metadata_membership")
        case .releaseActivation: .string("release_activation")
        }
    }
}

private extension ClusterOperationState {
    func canonical() -> JSON {
        switch self {
        case .pending: .string("pending")
        case .bound: .string("bound")
        case .cancelled: .string("cancelled")
        case .expired: .string("expired")
        case .inProgress: .string("in_progress")
        case .completed: .string("completed")
        case .abandoned: .string("abandoned")
        }
    }
}

private extension ClusterOperationBlocker {
    func canonical() -> JSON {
        switch self {
        case .none: .string("none")
        case .awaitingJoiner: .string("awaiting_joiner")
        case .expired: .string("expired")
        case .noEligibleDestination: .string("no_eligible_destination")
        case .failureBudget: .string("failure_budget")
        case .groupBusy: .string("group_busy")
        case .awaitingMetadataMembership: .string("awaiting_metadata_membership")
        case .awaitingMoves: .string("awaiting_moves")
        case .storageUnknown: .string("storage_unknown")
        case .historyFull: .string("history_full")
        case .primaryDuties: .string("primary_duties")
        case .unavailableVoter: .string("unavailable_voter")
        case .rackLoss: .string("rack_loss")
        case .uniqueRepairSource: .string("unique_repair_source")
        case .storeDuty: .string("store_duty")
        case .configurationEpochExhausted: .string("configuration_epoch_exhausted")
        }
    }
}

private extension ClusterPlacementPhase {
    func canonical() -> JSON {
        switch self {
        case .awaitingMetadataMembership: .string("awaiting_metadata_membership")
        case .moving: .string("moving")
        case .completed: .string("completed")
        case .cancelled: .string("cancelled")
        case .maintaining: .string("maintaining")
        }
    }
}

private extension ClusterGroupMovePhase {
    func canonical() -> JSON {
        switch self {
        case .planned: .string("planned")
        case .staging: .string("staging")
        case .cutCommitted: .string("cut_committed")
        case .confirmed: .string("confirmed")
        case .completed: .string("completed")
        case .abandoned: .string("abandoned")
        }
    }
}

private extension ClusterOperationChoice {
    func canonical() -> JSON {
        switch self {
        case .cancel: .string("cancel")
        case .wait: .string("wait")
        case .addNode: .string("add_node")
        case .restoreNode: .string("restore_node")
        }
    }
}

private extension ClusterActivationBlockerReason {
    func canonical() -> JSON {
        switch self {
        case .readiness: .string("readiness")
        case .durableCrossing: .string("durable_crossing")
        }
    }
}

extension ClusterMembers {
    func canonical() -> JSON {
        .object([
            "cluster_id": .string(ClusterUID(clusterID).description),
            "revision": .decimal(revision),
            "observation": observation.canonical(),
            "active_operation": activeOperation.map { .decimal($0) } ?? .null,
            "members": clusterPage(members) { $0.canonical() },
        ])
    }
}

private extension ClusterObservation {
    func canonical() -> JSON {
        .object([
            "observer": JSON(observer),
            "observer_role": observerRole.canonical(),
            "metadata_view": JSON(metadataView),
            "configuration_epoch": .decimal(configurationEpoch),
            "served_at": .decimal(servedAt),
        ])
    }
}

private extension ClusterMember {
    func canonical() -> JSON {
        .object([
            "node_id": JSON(nodeID),
            "endpoint": endpoint.canonical(),
            "rack": rack.map { .string($0) } ?? .null,
            "intent": intent.canonical(),
            "committed_role": committedRole.canonical(),
            "storage_incarnation": .string(ClusterUID(storageIncarnation).description),
            "observation": observation.canonical(),
        ])
    }
}

private extension ClusterNodeEndpoint {
    func canonical() -> JSON {
        .object([
            "name": .string(name),
            "ip": .string(ip),
            "tcp": JSON(tcp),
            "quic": JSON(quic),
            "http": JSON(http),
            "websocket": JSON(websocket),
            "replica": JSON(replica),
        ])
    }
}

private extension MemberObservation {
    func canonical() -> JSON {
        .object([
            "reachability": reachability.canonical(),
            "ready": .bool(ready),
            "answer_age": answerAge.map { .decimal($0) } ?? .null,
        ])
    }
}

extension ClusterMutation {
    func canonical() -> JSON {
        .object([
            "operation_id": .decimal(operationID),
            "revision": .decimal(revision),
            "node_id": JSON(nodeID),
            "existing": .bool(existing),
        ])
    }
}

extension ClusterOperation {
    func canonical() -> JSON {
        var result: [String: JSON] = [
            "operation_id": .decimal(operationID),
            "request_id": .string(ClusterUID(requestID).description),
            "kind": kind.canonical(),
            "state": state.canonical(),
            "revision": .decimal(revision),
            "node_id": JSON(nodeID),
            "created_at": .decimal(createdAt),
            "expires_at": .decimal(expiresAt),
            "updated_op": .decimal(updatedOp),
            "bound_incarnation": .string(ClusterUID(boundIncarnation).description),
            "blocker": blocker.canonical(),
            "observation": observation.canonical(),
            "placement": placement.map { $0.canonical() } ?? .null,
            "metadata": metadata.map { $0.canonical() } ?? .null,
            "groups": clusterPage(groups) { $0.canonical() },
        ]
        if let activation { result["activation"] = activation.canonical() }
        return .object(result)
    }
}

private extension ClusterActivationStatus {
    func canonical() -> JSON {
        var result: [String: JSON] = [
            "source_level": JSON(sourceLevel),
            "target_level": JSON(targetLevel),
            "groups_total": .decimal(groupsTotal),
            "groups_crossed": .decimal(groupsCrossed),
            "used_entries": .decimal(usedEntries),
            "reserved_entries": .decimal(reservedEntries),
            "remaining_entries": .decimal(remainingEntries),
            "used_bytes": .decimal(usedBytes),
            "reserved_bytes": .decimal(reservedBytes),
            "remaining_bytes": .decimal(remainingBytes),
        ]
        if let blocker { result["blocker"] = blocker.canonical() }
        return .object(result)
    }
}

private extension ClusterActivationBlocker {
    func canonical() -> JSON {
        .object([
            "reason": reason.canonical(),
            "namespace": .decimal(namespace),
            "incarnation": .decimal(incarnation),
            "configuration_epoch": .decimal(configurationEpoch),
            "node_id": JSON(nodeID),
            "storage_incarnation": .string(ClusterUID(storageIncarnation).description),
        ])
    }
}

private extension ClusterPlacementStatus {
    func canonical() -> JSON {
        .object([
            "phase": phase.canonical(),
            "operation_revision": .decimal(operationRevision),
            "subject_nodes": .array(subjectNodes.map { JSON($0) }),
            "awaiting_voters": .array(awaitingVoters.map { JSON($0) }),
            "groups_remaining": .decimal(groupsRemaining),
            "moves_in_flight": JSON(movesInFlight),
            "moves_started": .decimal(movesStarted),
            "moves_completed": .decimal(movesCompleted),
            "moves_abandoned": .decimal(movesAbandoned),
            "last_progress_op": .decimal(lastProgressOp),
            "blocked_group": blockedGroup.map { .decimal($0) } ?? .null,
            "blocked_node": blockedNode.map { JSON($0) } ?? .null,
            "choices": .array(choices.map { $0.canonical() }),
            "cancellable": .bool(cancellable),
            "stop": stop.map { $0.canonical() } ?? .null,
        ])
    }
}

private extension ClusterMetadataTransition {
    func canonical() -> JSON {
        .object([
            "phase": phase.canonical(),
            "target_epoch": .decimal(targetEpoch),
            "source_voters": .array(sourceVoters.map { JSON($0) }),
            "target_voters": .array(targetVoters.map { JSON($0) }),
            "primary_node": JSON(primaryNode),
            "staged_nodes": .array(stagedNodes.map { JSON($0) }),
            "cut_op": .decimal(cutOp),
            "confirm_op": .decimal(confirmOp),
        ])
    }
}

private extension ClusterGroupProgress {
    func canonical() -> JSON {
        var result: [String: JSON] = [
            "namespace": .decimal(namespace),
            "created_revision": .decimal(createdRevision),
            "view": JSON(view),
            "commit": .decimal(commit),
            "age": .decimal(age),
            "stale": .bool(stale),
            "movement": movement.map { $0.canonical() } ?? .null,
        ]
        if let activation { result["activation"] = activation.canonical() }
        return .object(result)
    }
}

private extension ClusterGroupActivation {
    func canonical() -> JSON {
        .object([
            "barrier_op": .decimal(barrierOp),
            "crossed": .bool(crossed),
        ])
    }
}

private extension ClusterGroupMovement {
    func canonical() -> JSON {
        var result: [String: JSON] = [
            "phase": phase.canonical(),
            "operation_id": .decimal(operationID),
            "target_epoch": .decimal(targetEpoch),
            "target_nodes": .array(targetNodes.map { JSON($0) }),
            "primary_node": primaryNode.map { JSON($0) } ?? .null,
            "cut_op": .decimal(cutOp),
            "confirm_op": .decimal(confirmOp),
            "witnesses_needed": JSON(witnessesNeeded),
            "witnesses_present": .array(witnessesPresent.map { JSON($0) }),
            "missing_nodes": .array(missingNodes.map { JSON($0) }),
            "released_nodes": .array(releasedNodes.map { JSON($0) }),
        ]
        if let storeBlocker { result["store_blocker"] = storeBlocker.canonical() }
        return .object(result)
    }
}

private extension ClusterStoreBlocker {
    func canonical() -> JSON {
        .object([
            "node": JSON(node),
            "reason": reason.canonical(),
        ])
    }
}
