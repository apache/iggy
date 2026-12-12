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

extension IggyClient {
    public func getClusterMembersPage(query: PageQuery = PageQuery()) async throws -> ClusterMembers {
        let lineage = try await requireAuthenticated()
        let body = try await send(.getClusterMembers, Requests.listPage(query: query), lineage: lineage)
        return try Responses.clusterMembers(body[...])
    }

    public func getClusterOperation(selector: ClusterOperationSelector, query: PageQuery = PageQuery()) async throws -> ClusterOperation {
        let deadline = ContinuousClock.now + core.configuration.requestTimeout
        let lineage = try await requireAuthenticated(within: deadline)
        let payload = try Requests.clusterOperation(selector: selector, query: query)
        let reply = try await core.exchangeWithCommit(code: CommandCode.getClusterOperation.rawValue, payload: payload, deadline: deadline, lineage: lineage)
        let operation = try Responses.clusterOperation(reply.body[...], version: reply.version)
        guard operation.kind == .maintenance, operation.observation.observerRole == .backup else { return operation }
        return try await core.pollRouter.clusterOperationOnPrimary(payload, lineage: lineage, coordinator: core, deadline: deadline)
    }

    public func admitClusterNode(
        requestID: UInt128Value, expectedRevision: UInt64,
        requestedSlot: UInt8? = nil, endpoint: ClusterNodeEndpoint, rack: String? = nil, grantVerifier: [UInt8], expiresAt: UInt64
    ) async throws -> ClusterMutation {
        try await manageCluster(
            requestID: requestID, expectedRevision: expectedRevision,
            action: .admitClusterNode(requestedSlot: requestedSlot, endpoint: endpoint, rack: rack, grantVerifier: grantVerifier, expiresAt: expiresAt))
    }

    public func cancelClusterOperation(requestID: UInt128Value, expectedRevision: UInt64, operationID: UInt64) async throws -> ClusterMutation {
        try await manageCluster(
            requestID: requestID, expectedRevision: expectedRevision,
            action: .cancelClusterOperation(operationID: operationID))
    }

    public func moveClusterPartition(
        requestID: UInt128Value, expectedRevision: UInt64,
        streamID: UInt32, topicID: UInt32, partitionID: UInt32, targetNodes: [UInt8], primaryNode: UInt8
    ) async throws -> ClusterMutation {
        try await manageCluster(
            requestID: requestID, expectedRevision: expectedRevision,
            action: .moveClusterPartition(streamID: streamID, topicID: topicID, partitionID: partitionID, targetNodes: targetNodes, primaryNode: primaryNode))
    }

    public func evacuateClusterNode(requestID: UInt128Value, expectedRevision: UInt64, nodeID: UInt8) async throws -> ClusterMutation {
        try await manageCluster(
            requestID: requestID, expectedRevision: expectedRevision,
            action: .evacuateClusterNode(nodeID: nodeID))
    }

    public func redistributeClusterNodes(requestID: UInt128Value, expectedRevision: UInt64, nodeIDs: [UInt8]) async throws -> ClusterMutation {
        try await manageCluster(
            requestID: requestID, expectedRevision: expectedRevision,
            action: .redistributeClusterNodes(nodeIDs: nodeIDs))
    }

    public func replaceClusterNode(requestID: UInt128Value, expectedRevision: UInt64, nodeID: UInt8, spareNodeID: UInt8) async throws -> ClusterMutation {
        try await manageCluster(
            requestID: requestID, expectedRevision: expectedRevision,
            action: .replaceClusterNode(nodeID: nodeID, spareNodeID: spareNodeID))
    }

    public func maintainClusterNode(requestID: UInt128Value, expectedRevision: UInt64, nodeID: UInt8) async throws -> ClusterMutation {
        try await manageCluster(
            requestID: requestID, expectedRevision: expectedRevision,
            action: .maintainClusterNode(nodeID: nodeID))
    }

    public func promoteMetadataVoters(requestID: UInt128Value, expectedRevision: UInt64, nodes: [UInt8], primaryNode: UInt8) async throws -> ClusterMutation {
        try await manageCluster(
            requestID: requestID, expectedRevision: expectedRevision,
            action: .promoteMetadataVoters(nodes: nodes, primaryNode: primaryNode))
    }

    public func removeMetadataVoter(requestID: UInt128Value, expectedRevision: UInt64, node: UInt8, primaryNode: UInt8) async throws -> ClusterMutation {
        try await manageCluster(
            requestID: requestID, expectedRevision: expectedRevision,
            action: .removeMetadataVoter(node: node, primaryNode: primaryNode))
    }

    public func activateRelease(requestID: UInt128Value, expectedRevision: UInt64, sourceLevel: UInt32, targetLevel: UInt32) async throws -> ClusterMutation {
        try await manageCluster(
            requestID: requestID, expectedRevision: expectedRevision,
            action: .activateRelease(sourceLevel: sourceLevel, targetLevel: targetLevel))
    }

    private func manageCluster(requestID: UInt128Value, expectedRevision: UInt64, action: ClusterAction) async throws -> ClusterMutation {
        let lineage = try await requireAuthenticated()
        let payload = try Requests.manageCluster(requestID: requestID, expectedRevision: expectedRevision, action: action)
        let body = try await send(.manageCluster, payload, lineage: lineage)
        return try Responses.clusterMutation(body[...])
    }
}
